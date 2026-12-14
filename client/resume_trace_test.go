package client

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

// The test owns the test signing key. This TCP relay changes only frames
// selected by the scenario, and records no credentials or resume tokens.
type traceFrame struct {
	link     int
	up       bool // client to server
	kind     wire.Kind
	flags    byte
	seq, ack uint64
	reason   session.Reason
}
type frameRelay struct {
	endpoint string
	mu       sync.Mutex
	frames   []traceFrame
	cuts     map[int]context.CancelFunc
	// Return false to drop a record. Tests may also gate or edit that record.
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
			if err != nil || len(p) < 18 {
				return
			}
			f := traceFrame{link: index, up: up, kind: wire.Kind(p[0]), flags: p[1], seq: binary.BigEndian.Uint64(p[2:10]), ack: binary.BigEndian.Uint64(p[10:18])}
			if f.kind == wire.Reject {
				c, err := wire.DecodeControl(p)
				if err != nil {
					return
				}
				f.reason = c.Reason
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
func (r *frameRelay) observed(link int, up bool, kind wire.Kind) []traceFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	var got []traceFrame
	for _, f := range r.frames {
		if f.link == link && f.up == up && f.kind == kind {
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
