package protocol

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

type recordingLink struct {
	transport.Link
	records chan<- []byte
}

func (l recordingLink) WriteRecord(ctx context.Context, p []byte) error {
	if err := l.Link.WriteRecord(ctx, p); err != nil {
		return err
	}
	select {
	case l.records <- bytes.Clone(p):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 使用真实的传输适配器和 AES-GCM 加密记录。
// 只有在 ReadActive 完成整帧认证和解码后，测试才能注入故障。
func tcpBindings(t testing.TB, ctx context.Context, key ed25519.PrivateKey, capture chan<- []byte) (*Binding, *Binding) {
	t.Helper()
	pool, err := secure.NewKeyPool(key, 1)
	if err != nil {
		t.Fatal(err)
	}
	d := tcp.New()
	ln, err := d.Listen(ctx, "tcp://127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type result struct {
		binding *Binding
		err     error
	}
	accepted := make(chan result, 1)
	go func() {
		link, err := ln.Accept(ctx)
		if err != nil {
			accepted <- result{err: err}
			return
		}
		b, err := ServerBinding(ctx, link, "tcp", pool, secure.Hello{MaxPlain: wire.DefaultMaxPlain, Compression: 1})
		accepted <- result{b, err}
	}()
	link, err := d.Dial(ctx, "tcp://"+ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if capture != nil {
		link = recordingLink{link, capture}
	}
	client, err := ClientBinding(ctx, link, "tcp", &secure.ClientPolicy{Pinned: key.Public().(ed25519.PublicKey)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server := <-accepted
	if server.err != nil {
		t.Fatal(server.err)
	}
	t.Cleanup(func() { server.binding.Close() })
	return client, server.binding
}

type faultBinding struct {
	*Binding
	duplicated, lostACK bool
	next                ActiveFrame
}

func (b *faultBinding) ReadActive(ctx context.Context, c *wire.DataCodec) (ActiveFrame, error) {
	if b.next.Control.Kind != 0 {
		f := b.next
		b.next = ActiveFrame{}
		return f, nil
	}
	f, err := b.Binding.ReadActive(ctx, c)
	if err != nil {
		return ActiveFrame{}, err
	}
	// 只抹去首次捎带的确认，仍交付同帧的 DATA 或心跳。
	if f.Control.Ack > 0 && !b.lostACK {
		b.lostACK = true
		f.Control.Ack = 0
	}
	if f.Control.Kind == wire.Data && f.Message.Seq == 1 && !b.duplicated {
		b.next = f
		b.duplicated = true
	}
	return f, nil
}

func TestEncryptedBidirectionalFaults(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca, sb := tcpBindings(t, ctx, key, nil)
	l := session.DefaultLimits()
	const count = 96
	l.SendMessages, l.ReceiveMessages = count, count
	a, b := testEngine(t, l, wire.LZ4), testEngine(t, l, wire.LZ4)
	defer a.Close(ctx)
	defer b.Close(ctx)
	ac, bc := &faultBinding{Binding: ca}, &faultBinding{Binding: sb}
	var sent [2][][]byte
	for side, s := range []*Engine{a, b} {
		for i := range count {
			id := uint32(side*count + i + 1)
			sent[side] = append(sent[side], bytes.Repeat([]byte{byte(id)}, 511+i%7))
		}
		if seq, err := s.SendBatch(ctx, sent[side]); seq != 1 || err != nil {
			t.Fatal(seq, err)
		}
	}
	commitTestLink(t, a, ac, 1, Cursors{})
	commitTestLink(t, b, bc, 1, Cursors{})
	drained := make(chan error, 2)
	for side, dst := range []*Engine{b, a} {
		go func() {
			buf := make([]wire.Received, 7)
			received := 0
			for received < count {
				n, err := dst.RecvBatch(ctx, buf)
				if err != nil {
					drained <- err
					return
				}
				for _, m := range buf[:n] {
					if received >= count || m.Seq != uint64(received+1) || !bytes.Equal(m.Payload, sent[side][received]) {
						drained <- fmt.Errorf("direction %d index %d received seq=%d", side, received, m.Seq)
						return
					}
					received++
				}
			}
			drained <- nil
		}()
	}
	for range 2 {
		if err := <-drained; err != nil {
			t.Fatal(err, a.Cursors(), b.Cursors())
		}
	}
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for _, s := range []*Engine{a, b} {
		stats := s.Stats()
		for stats.Acked < count && stats.State != session.StateClosed {
			select {
			case <-poll.C:
				stats = s.Stats()
			case <-ctx.Done():
				t.Fatal(ctx.Err(), stats)
			}
		}
		if stats.State != session.StateActive || stats.Received != count || stats.Acked != count || stats.Inflight != 0 || stats.RecvBufBytes != 0 || stats.Retransmits != 0 || stats.Duplicates == 0 {
			t.Fatal(stats)
		}
	}
	if err = a.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, f := range []*faultBinding{ac, bc} {
		if !f.duplicated || !f.lostACK {
			t.Fatalf("fault coverage: duplicate=%v ack=%v", f.duplicated, f.lostACK)
		}
	}
}

func TestEncryptedRetryAndRebind(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	e := testEngine(t, session.DefaultLimits(), wire.LZ4)
	defer e.Close(ctx)
	payload := bytes.Repeat([]byte("snapshot"), 256)
	if seq, err := e.Send(ctx, payload); seq != 1 || err != nil {
		t.Fatal(seq, err)
	}
	var ciphertexts [][]byte
	for round := range 2 {
		capture := make(chan []byte, 16)
		local, peer := tcpBindings(t, ctx, key, capture)
		epoch := uint64(round + 1)
		if _, err := e.Prepare(epoch, Cursors{Rx: 2}); !errors.Is(err, session.CursorMismatch) {
			t.Fatal(err)
		}
		commitTestLink(t, e, local, epoch, Cursors{})
		<-capture // 跳过握手时的 KEY_REQ
		f, err := peer.ReadActive(ctx, e.codec)
		if err != nil || f.Message.Seq != 1 || !bytes.Equal(payload, f.Message.Payload) {
			t.Fatal(round, f.Control, err)
		}
		select {
		case record := <-capture:
			if len(record) >= len(payload) {
				t.Fatal("DATA was not compressed")
			}
			for _, old := range ciphertexts {
				if bytes.Equal(record, old) {
					t.Fatal("ciphertext reused on retry or fresh binding")
				}
			}
			ciphertexts = append(ciphertexts, record)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if round == 1 {
			done, err := peer.ReadActive(ctx, e.codec)
			if err != nil || done.Control.Kind != wire.ResumeDone || done.Control.Epoch != epoch {
				t.Fatal(done.Control, err)
			}
			if err := peer.WriteControl(ctx, wire.Control{Kind: wire.ResumeDone, Epoch: epoch, Ack: 1}); err != nil {
				t.Fatal(err)
			}
		}
		// 对端可能在 DATA 写协程更新统计之前就收到记录。
		// 等观察到后续控制帧写出后，再解除绑定。
		if err := peer.WriteControl(ctx, wire.Control{Kind: wire.Ping, PingID: 7, Ack: uint64(round)}); err != nil {
			t.Fatal(err)
		}
		if reply, err := peer.ReadActive(ctx, e.codec); err != nil || reply.Control.Kind != wire.Pong || reply.Control.PingID != 7 {
			t.Fatal(reply.Control, err)
		}
		if round == 0 {
			e.Detach()
			peer.Close()
		}
	}
	if s := e.Stats(); s.Retransmits != 1 || s.Acked != 1 {
		t.Fatal(s)
	}
}
