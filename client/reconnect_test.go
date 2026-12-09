package client

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/tcp"
)

// A record pipe keeps the real Noise and candidate protocol inside the fake
// clock bubble. An unbuffered write completes when the peer reads the record.
type recordPipe struct {
	transport.Link
	in, out chan []byte
	done    chan struct{}
	close   func()
}

func pair() (*recordPipe, *recordPipe) {
	a, b := make(chan []byte), make(chan []byte)
	done := make(chan struct{})
	stop := sync.OnceFunc(func() { close(done) })
	return &recordPipe{in: a, out: b, done: done, close: stop}, &recordPipe{in: b, out: a, done: done, close: stop}
}
func (p *recordPipe) Close() error { p.close(); return nil }
func (p *recordPipe) ReadRecord(ctx context.Context) ([]byte, error) {
	select {
	case <-p.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case b := <-p.in:
		return b, nil
	}
}
func (p *recordPipe) WriteRecord(ctx context.Context, b []byte) error {
	select {
	case <-p.done:
		return net.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case p.out <- bytes.Clone(b):
		return nil
	}
}

type scriptDriver struct {
	transport.Driver
	dial func(context.Context, string) (transport.Link, error)
}

func (d scriptDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	return d.dial(ctx, ep)
}

func TestRetryTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key, err := ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		endpoints := []string{"tcp://first:1", "tcp://second:2"}
		states := make(chan session.State, 32)
		c, err := New(WithEndpoints(endpoints...), WithServerPublicKey(key.PublicKey()), WithStateHandler(func(_ session.Session, _, to session.State, _ error) { states <- to }))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		defer c.Close(ctx)
		type attempt struct {
			ep   string
			at   time.Time
			link *recordPipe
		}
		trace := make(chan attempt, 32)
		count := 0
		c.registry, err = drivers.NewRegistry(scriptDriver{tcp.New(), func(_ context.Context, ep string) (transport.Link, error) {
			count++
			n := count
			local, remote := pair()
			trace <- attempt{ep, time.Now(), local}
			go func() {
				defer remote.Close()
				b, err := protocol.ServerBinding(ctx, remote, key)
				if err != nil {
					return
				}
				req, err := b.ReadCandidate(ctx, wire.Open, wire.Resume)
				if err != nil {
					return
				}
				if n <= 2 {
					reason := session.Incompatible
					if n == 2 {
						reason = session.Busy
					}
					_ = b.WriteControl(ctx, wire.Control{Kind: wire.Reject, Reason: reason})
					return
				}
				ok := wire.Control{Kind: wire.OpenOK, Epoch: uint64(n), SID: session.ID{1}, MaxPlain: 1024, GraceMS: 120000}
				if req.Kind == wire.Resume {
					ok.Kind = wire.ResumeOK
				}
				if b.WriteControl(ctx, ok) != nil {
					return
				}
				r, err := b.ReadCandidate(ctx, wire.Ready)
				if err != nil {
					return
				}
				if b.WriteControl(ctx, wire.Control{Kind: wire.ReadyOK, Epoch: r.Epoch}) != nil {
					return
				}
				// Consume ACK/PING/CLOSE so both the flow and graceful close can progress.
				for {
					f, err := b.ReadActive(ctx, nil)
					if err != nil || f.Control.Kind == wire.Close {
						return
					}
					if f.Control.Kind == wire.Ping {
						if b.WriteControl(ctx, wire.Control{Kind: wire.Pong, PingID: f.Control.PingID}) != nil {
							return
						}
					}
				}
			}()
			return local, nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		s, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		waitEvent(t, ctx, states, session.StateActive)
		first, second, last := <-trace, <-trace, <-trace
		if first.ep != endpoints[0] || second.ep != endpoints[1] || !first.at.Equal(start) || !first.at.Equal(second.at) {
			t.Fatal("delayed endpoint rotation")
		}
		checkDelay := func(elapsed, base time.Duration) {
			t.Helper()
			if elapsed < base/2 || elapsed > base {
				t.Fatalf("delay %v outside [%v,%v]", elapsed, base/2, base)
			}
		}
		checkDelay(last.at.Sub(start), 100*time.Millisecond)
		for _, base := range []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 0, 100 * time.Millisecond} {
			if base == 0 {
				time.Sleep(c.policy.StableAfter)
			}
			at := time.Now()
			last.link.Close()
			waitEvent(t, ctx, states, session.StateDetached)
			last = <-trace
			checkDelay(last.at.Sub(at), base)
			waitEvent(t, ctx, states, session.StateResuming)
			waitEvent(t, ctx, states, session.StateActive)
			if last.ep != endpoints[0] {
				t.Fatal("did not prefer successful endpoint")
			}
			synctest.Wait()
		}
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if c.Stats().DialAttempts != 7 {
			t.Fatal(c.Stats())
		}
	})
}

func TestCanceledConnectStopsSingleDialWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key, _ := ecdh.X25519().GenerateKey(rand.Reader)
		c, _ := New(WithEndpoints("tcp://first:1"), WithServerPublicKey(key.PublicKey()))
		defer c.Close(t.Context())
		c.registry, _ = drivers.NewRegistry(scriptDriver{tcp.New(), func(ctx context.Context, ep string) (transport.Link, error) { <-ctx.Done(); return nil, ctx.Err() }})
		ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
		defer cancel()
		results := make(chan error, 8)
		for range 8 {
			go func() { _, err := c.Connect(ctx); results <- err }()
		}
		for range 8 {
			if err := <-results; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if c.Stats().DialAttempts != 2 || c.current != nil || c.engine != nil {
			t.Fatal("dial or candidate still live", c.Stats())
		}
	})
}
