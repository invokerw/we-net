package protocol

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"fmt"
	mathrand "math/rand"
	"testing"
	"time"

	"go.uber.org/goleak"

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

// Use the real adapter and Noise records. Tests can inject faults only after
// ReadActive has authenticated and decoded a complete frame.
func tcpBindings(t testing.TB, ctx context.Context, key *ecdh.PrivateKey, capture chan<- []byte) (*Binding, *Binding) {
	t.Helper()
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
		b, err := ServerBinding(ctx, link, key)
		accepted <- result{b, err}
	}()
	link, err := d.Dial(ctx, "tcp://"+ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if capture != nil {
		link = recordingLink{link, capture}
	}
	client, err := ClientBinding(ctx, link, key.PublicKey())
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
	dropSeq, holdSeq                        uint64
	dropped, reordered, duplicated, lostACK bool
	held, next                              ActiveFrame
}

func injectFaults(b *Binding, seed int64) *faultBinding {
	r := mathrand.New(mathrand.NewSource(seed))
	return &faultBinding{Binding: b, holdSeq: uint64(3 + r.Intn(3)), dropSeq: uint64(9 + r.Intn(3))}
}
func (b *faultBinding) ReadActive(ctx context.Context, c *wire.DataCodec) (ActiveFrame, error) {
	if b.next.Control.Kind != 0 {
		f := b.next
		b.next = ActiveFrame{}
		return f, nil
	}
	for {
		f, err := b.Binding.ReadActive(ctx, c)
		if err != nil {
			return ActiveFrame{}, err
		}
		if f.Control.Kind == wire.ACK && f.Control.Ack > 0 && !b.lostACK {
			b.lostACK = true
			continue
		}
		if f.Control.Kind != wire.Data {
			return f, nil
		}
		switch {
		case b.held.Control.Kind != 0:
			b.next, b.held = b.held, ActiveFrame{}
			b.reordered = true
		case f.Message.Seq == 1 && !b.duplicated:
			b.next = f
			b.duplicated = true
		case f.Message.Seq == b.holdSeq && !b.reordered:
			b.held = f
			continue
		case f.Message.Seq == b.dropSeq && !b.dropped:
			b.dropped = true
			continue
		}
		return f, nil
	}
}

func TestEncryptedBidirectionalFaults(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca, sb := tcpBindings(t, ctx, key, nil)
	l := session.DefaultLimits()
	l.MaxPlain, l.ReceiveMessages, l.ReceiveBytes, l.InflightMessages = 1024, 5, 4096, 12
	a, b := testEngine(t, l, wire.Deflate, nil, nil), testEngine(t, l, wire.Deflate, nil, nil)
	defer a.Close(ctx)
	defer b.Close(ctx)
	ac, bc := injectFaults(ca, 42), injectFaults(sb, 43)
	const count = 96
	var sent [2][]session.Message
	for side, s := range []*Engine{a, b} {
		for i := range count {
			id := uint32(side*count + i + 1)
			sent[side] = append(sent[side], session.Message{ID: id, Payload: bytes.Repeat([]byte{byte(id)}, 511+i%7), NoCompress: i%5 == 0})
		}
		if seq, err := s.SendBatch(ctx, sent[side]); seq != 1 || err != nil {
			t.Fatal(seq, err)
		}
	}
	if err = a.Activate(ac, 0); err != nil {
		t.Fatal(err)
	}
	if err = b.Activate(bc, 0); err != nil {
		t.Fatal(err)
	}
	drained := make(chan error, 2)
	for side, dst := range []*Engine{b, a} {
		go func() {
			buf := make([]session.Received, 7)
			received := 0
			for received < count {
				n, err := dst.RecvBatch(ctx, buf)
				if err != nil {
					drained <- err
					return
				}
				for _, m := range buf[:n] {
					if received >= count || m.Seq != uint64(received+1) || m.ID != sent[side][received].ID || !bytes.Equal(m.Payload, sent[side][received].Payload) {
						drained <- fmt.Errorf("direction %d index %d received seq=%d id=%d", side, received, m.Seq, m.ID)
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
	for _, s := range []*Engine{a, b} {
		if err := s.WaitAck(ctx, count); err != nil {
			t.Fatal(err)
		}
		if stats := s.Stats(); stats.Received != count || stats.Acked != count || stats.Inflight != 0 || stats.RecvBufBytes != 0 || stats.Retransmits == 0 || stats.Duplicates == 0 {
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
		if !f.dropped || !f.reordered || !f.duplicated || !f.lostACK {
			t.Fatalf("fault coverage: drop=%v reorder=%v duplicate=%v ack=%v", f.dropped, f.reordered, f.duplicated, f.lostACK)
		}
	}
}

func TestEncryptedRetryAndRebind(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	e := testEngine(t, session.DefaultLimits(), wire.Deflate, nil, nil)
	defer e.Close(ctx)
	payload := bytes.Repeat([]byte("snapshot"), 256)
	if seq, err := e.Send(ctx, session.Message{ID: 7, Payload: payload}); seq != 1 || err != nil {
		t.Fatal(seq, err)
	}
	var ciphertexts [][]byte
	for round := range 2 {
		capture := make(chan []byte, 16)
		local, peer := tcpBindings(t, ctx, key, capture)
		if err := e.Activate(local, 2); !errors.Is(err, session.CursorMismatch) {
			t.Fatal(err)
		}
		if err := e.Activate(local, 0); err != nil {
			t.Fatal(err)
		}
		if f, err := peer.ReadActive(ctx, e.codec); err != nil || f.Control.Kind != wire.ACK {
			t.Fatal(f, err)
		}
		<-capture // Noise initiator hello
		<-capture // initial flow advertisement
		for attempt := range 2 {
			var flags byte
			if attempt > 0 {
				flags = wire.Gap
			}
			if err := peer.WriteControl(ctx, wire.Control{Kind: wire.ACK, Flags: flags}); err != nil {
				t.Fatal(err)
			}
			f, err := peer.ReadActive(ctx, e.codec)
			if err != nil || f.Message.Seq != 1 || f.Message.ID != 7 || !bytes.Equal(payload, f.Message.Payload) {
				t.Fatal(round, attempt, f.Control, err)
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
		}
		// Observe a subsequent control write before retiring the binding. The
		// record may reach the peer before the DATA writer publishes its stats.
		if err := peer.WriteControl(ctx, wire.Control{Kind: wire.Ping, PingID: 7}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := peer.ReadActive(ctx, e.codec); err != nil {
				t.Fatal(err)
			}
		}
		if round == 0 {
			e.Detach()
			peer.Close()
		} else {
			if err := peer.WriteControl(ctx, wire.Control{Kind: wire.ACK, Ack: 1}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := e.WaitAck(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if s := e.Stats(); s.Retransmits != 3 || s.Acked != 1 {
		t.Fatal(s)
	}
}
