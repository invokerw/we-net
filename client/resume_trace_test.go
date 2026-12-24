package client

import (
	"context"
	"crypto/ed25519"
	"sync"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

func isCloseRecord(record []byte) bool {
	p, err := wire.DecodePacket(record)
	return err == nil && p.Type == wire.TypeSession && p.MsgID == wire.Close
}

// 测试使用自己的签名密钥。TCP 中继只修改测试场景选定的帧，不记录恢复令牌。
type traceFrame struct {
	link       int
	up         bool // 从客户端发往服务端
	packetType wire.PacketType
	msgID      uint16
	flags      byte
	seq, ack   uint64
	reason     session.Reason
}
type frameRelay struct {
	endpoint string
	mu       sync.Mutex
	frames   []traceFrame
	cuts     map[int]context.CancelFunc
	// 返回 false 表示丢弃该记录。测试也可以暂缓转发或修改记录。
	filter func(context.Context, traceFrame, []byte) bool
}

func startRelay(t *testing.T, serverEP string, key ed25519.PrivateKey, filter func(context.Context, traceFrame, []byte) bool) *frameRelay {
	t.Helper()
	pool, err := secure.NewKeyPool(key, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := tcp.New()
	ln, err := d.Listen(ctx, "tcp://127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	r := &frameRelay{endpoint: "tcp://" + ln.Addr().String(), cuts: make(map[int]context.CancelFunc), filter: filter}
	var loops sync.WaitGroup
	loops.Go(func() {
		for index := 1; ; index++ {
			local, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			loops.Go(func() { r.bridge(ctx, index, local, serverEP, key.Public().(ed25519.PublicKey), pool) })
		}
	})
	t.Cleanup(func() { cancel(); ln.Close(); loops.Wait() })
	return r
}
func (r *frameRelay) bridge(parent context.Context, index int, local transport.Link, ep string, pub ed25519.PublicKey, pool *secure.KeyPool) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	defer local.Close()
	remote, err := tcp.New().Dial(ctx, ep)
	if err != nil {
		return
	}
	defer remote.Close()
	closeLinks := context.AfterFunc(ctx, func() { local.Close(); remote.Close() })
	defer closeLinks()
	r.mu.Lock()
	r.cuts[index] = cancel
	r.mu.Unlock()
	policy := secure.ClientPolicy{Pinned: pub}
	serverSide, offer, err := policy.Handshake(ctx, remote)
	if err != nil {
		return
	}
	clientSide, err := secure.Server(ctx, local, pool, offer)
	if err != nil {
		return
	}
	var pipes sync.WaitGroup
	pump := func(from, to secure.RecordLink, up bool) {
		defer cancel()
		for {
			p, err := from.ReadRecord(ctx)
			if err != nil {
				return
			}
			packet, err := wire.DecodePacket(p)
			if err != nil {
				return
			}
			f := traceFrame{link: index, up: up, packetType: packet.Type, msgID: packet.MsgID, flags: packet.Flags, seq: packet.Seq, ack: packet.Ack}
			if packet.Type == wire.TypeSession && packet.MsgID == wire.Reject {
				f.reason = packet.Reason()
			}
			r.mu.Lock()
			r.frames = append(r.frames, f)
			r.mu.Unlock()
			if r.filter != nil && !r.filter(ctx, f, p) {
				continue
			}
			if err := to.WriteRecord(ctx, p); err != nil {
				return
			}
		}
	}
	pipes.Go(func() { pump(clientSide, serverSide, true) })
	pump(serverSide, clientSide, false)
	pipes.Wait()
}
func (r *frameRelay) cut(index int) {
	r.mu.Lock()
	cut := r.cuts[index]
	r.mu.Unlock()
	cut()
}
func (r *frameRelay) observed(link int, up bool, msgID uint16) []traceFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	var got []traceFrame
	for _, f := range r.frames {
		if f.link == link && f.up == up && f.msgID == msgID {
			got = append(got, f)
		}
	}
	return got
}
func (r *frameRelay) data(link int, up bool) []uint64 {
	var seqs []uint64
	for _, f := range r.observed(link, up, wire.Data) {
		seqs = append(seqs, f.seq)
	}
	return seqs
}
func waitTrace(t *testing.T, ctx context.Context, name string, ready func() bool) {
	t.Helper()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", name, ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
