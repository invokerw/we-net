package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

// A record pipe keeps the real AES-GCM and candidate protocol inside the fake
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

func TestSecurityModeMismatchBeforeOpen(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, wrong, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := secure.NewKeyPool(key, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		pinned ed25519.PublicKey
		server *secure.KeyPool
	}{
		{"plaintext server", key.Public().(ed25519.PublicKey), nil},
		{"wrong public key", wrong.Public().(ed25519.PublicKey), pool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			local, remote := pair()
			defer local.Close()
			driver := scriptDriver{tcp.New(), func(context.Context, string) (transport.Link, error) { return local, nil }}
			opts := []Option{WithDriver(driver), WithServerPublicKey(tc.pinned)}
			c, err := New("tcp://test:1", BuiltinHandler{}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			done := make(chan error, 1)
			go func() {
				_, err := protocol.ServerBinding(ctx, remote, "tcp", tc.server, secure.Hello{MaxPlain: 1024})
				remote.Close()
				done <- err
			}()
			_, clientErr := c.Connect(ctx)
			if serverErr := <-done; !errors.Is(clientErr, session.EncryptionMismatch) || (tc.server != nil && serverErr == nil) || c.Stats().DialAttempts != 1 {
				t.Fatalf("mode mismatch: client %v, server %v, context %v", clientErr, serverErr, ctx.Err())
			}
		})
	}
}

func TestRetryTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		pool, err := secure.NewKeyPool(key, 1)
		if err != nil {
			t.Fatal(err)
		}
		const endpoint = "tcp://test:1"
		events := make(chan string, 32)
		h := &observations{events: events}
		ctx := t.Context()
		type attempt struct {
			at   time.Time
			link *recordPipe
		}
		trace := make(chan attempt, 32)
		count := 0
		driver := scriptDriver{tcp.New(), func(_ context.Context, ep string) (transport.Link, error) {
			if ep != endpoint {
				t.Errorf("dialed %q, want %q", ep, endpoint)
			}
			count++
			n := count
			local, remote := pair()
			trace <- attempt{time.Now(), local}
			go func() {
				defer remote.Close()
				b, err := protocol.ServerBinding(ctx, remote, "tcp", pool, secure.Hello{MaxPlain: 1024, GraceMS: 120000})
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
				ok := wire.Control{Kind: wire.OpenOK, Epoch: uint64(n - 2), SID: session.ID{1}}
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
				// Consume control frames so probes and graceful close can progress.
				for {
					f, err := b.ReadActive(ctx, nil)
					if err != nil || f.Control.Kind == wire.Close {
						return
					}
					if f.Control.Kind == wire.ResumeDone {
						if b.WriteControl(ctx, wire.Control{Kind: wire.ResumeDone, Epoch: r.Epoch}) != nil {
							return
						}
					}
					if f.Control.Kind == wire.Ping {
						if b.WriteControl(ctx, wire.Control{Kind: wire.Pong, PingID: f.Control.PingID}) != nil {
							return
						}
					}
				}
			}()
			return local, nil
		}}
		c, err := New(endpoint, h, WithServerPublicKey(key.Public().(ed25519.PublicKey)), WithDriver(driver))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(ctx)
		start := time.Now()
		initial, cancel := context.WithCancel(ctx)
		defer cancel()
		owner := make(chan session.Session, 1)
		go func() {
			s, err := c.Connect(initial)
			if err != nil {
				t.Error(err)
			}
			owner <- s
		}()
		synctest.Wait() // Join the login while the first caller is in backoff.
		s, err := c.Connect(ctx)
		if err != nil || s == nil || s != <-owner {
			t.Fatal("concurrent Connect did not share the login", err)
		}
		cancel() // Recovery must outlive the first caller's context.
		waitEvent(t, ctx, events, "OnOpen")
		first, second, last := <-trace, <-trace, <-trace
		if !first.at.Equal(start) {
			t.Fatal("delayed first dial")
		}
		checkDelay := func(elapsed, base time.Duration) {
			t.Helper()
			if elapsed < base/2 || elapsed > base {
				t.Fatalf("delay %v outside [%v,%v]", elapsed, base/2, base)
			}
		}
		checkDelay(second.at.Sub(first.at), 100*time.Millisecond)
		checkDelay(last.at.Sub(second.at), 200*time.Millisecond)
		for _, base := range []time.Duration{400 * time.Millisecond, 800 * time.Millisecond, 0, 100 * time.Millisecond} {
			if base == 0 {
				time.Sleep(c.policy.StableAfter)
			}
			at := time.Now()
			last.link.Close()
			waitEvent(t, ctx, events, "OnDisconnect")
			last = <-trace
			checkDelay(last.at.Sub(at), base)
			waitEvent(t, ctx, events, "OnReconnect")
			waitEvent(t, ctx, events, "OnResumeComplete")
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
		driver := scriptDriver{tcp.New(), func(ctx context.Context, _ string) (transport.Link, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(driver))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(t.Context())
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
		if c.Stats().DialAttempts != 2 || c.current != nil {
			t.Fatal("dial or candidate still live", c.Stats())
		}
	})
}

type doneHookContext struct {
	context.Context
	onDone func()
}

func (ctx doneHookContext) Done() <-chan struct{} {
	ctx.onDone()
	return ctx.Context.Done()
}

func TestConnectContextReentry(t *testing.T) {
	for _, tc := range []struct {
		action  string
		wantErr error
		dials   uint64
	}{
		{"Close", net.ErrClosed, 0},
		{"Connect", session.AuthDenied, 1},
	} {
		t.Run(tc.action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				driver := scriptDriver{tcp.New(), func(context.Context, string) (transport.Link, error) {
					time.Sleep(time.Second) // Keep the other login pending until this caller joins it.
					return nil, session.AuthDenied
				}}
				c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(driver))
				if err != nil {
					t.Fatal(err)
				}
				ctx := doneHookContext{t.Context(), sync.OnceFunc(func() {
					// Fail immediately instead of deadlocking on reentry.
					if !c.mu.TryLock() {
						t.Error("client mutex held while deriving login context")
						return
					}
					c.mu.Unlock()
					if tc.action == "Close" {
						if err := c.Close(t.Context()); err != nil {
							t.Error(err)
						}
						return
					}
					go func() {
						if _, err := c.Connect(t.Context()); err != session.AuthDenied {
							t.Error("other login", err)
						}
					}()
					synctest.Wait()
				})}
				_, err = c.Connect(ctx)
				if dials := c.Stats().DialAttempts; !errors.Is(err, tc.wantErr) || dials != tc.dials {
					t.Fatalf("Connect returned %v with %d dials, want %v with %d", err, dials, tc.wantErr, tc.dials)
				}
			})
		})
	}
}

func TestConnectWaiterAndClientClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		driver := scriptDriver{tcp.New(), func(ctx context.Context, _ string) (transport.Link, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(driver))
		if err != nil {
			t.Fatal(err)
		}
		owner := make(chan error, 1)
		go func() { _, err := c.Connect(t.Context()); owner <- err }()
		synctest.Wait()

		wait, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := c.Connect(wait); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("waiter", err)
		}
		synctest.Wait()
		if len(owner) != 0 || c.Stats().DialAttempts != 1 {
			t.Fatal("waiter affected the shared login", c.Stats())
		}
		// The dial is blocked until cancellation. A custom parent context can
		// run its own cleanup synchronously when the login is canceled.
		c.mu.Lock()
		cancelLogin := c.current.cancel
		c.current.cancel = func() {
			if c.mu.TryLock() {
				c.mu.Unlock()
			} else {
				t.Error("client mutex held while canceling login")
			}
			cancelLogin()
		}
		c.mu.Unlock()
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-owner; !errors.Is(err, net.ErrClosed) || c.current != nil || c.Stats().DialAttempts != 1 {
			t.Fatalf("Close did not stop the pending dial: %v, %+v", err, c.Stats())
		}
	})
}

func TestInitialResumeGoneReopens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		const grace = 20 * time.Millisecond
		start := time.Now()
		dials := 0
		driver := scriptDriver{tcp.New(), func(dial context.Context, _ string) (transport.Link, error) {
			dials++
			n := dials
			if n > 3 {
				return nil, session.ProtocolError
			}
			if n == 3 {
				// The new OPEN must outlive the rejected SID's grace period,
				// but remain bounded by the original Connect caller.
				deadline, _ := dial.Deadline()
				want, _ := ctx.Deadline()
				if !deadline.Equal(want) || time.Since(start) <= grace {
					t.Errorf("new OPEN at %v with deadline %v, want %v", time.Since(start), deadline, want)
				}
			}
			local, remote := pair()
			go func() {
				defer remote.Close()
				b, err := protocol.ServerBinding(ctx, remote, "tcp", nil, secure.Hello{MaxPlain: 1024, GraceMS: uint32(grace.Milliseconds())})
				if err != nil {
					t.Error(err)
					return
				}
				if n == 2 {
					req, err := b.ReadCandidate(ctx, wire.Resume)
					if err != nil || req.SID != (session.ID{1}) || req.Token != ([32]byte{1}) {
						t.Error("expected RESUME with the first OPEN_OK credentials", err)
						return
					}
					b.Reject(ctx, session.SessionGone)
					return
				}
				if _, err := b.ReadCandidate(ctx, wire.Open); err != nil {
					t.Error(err)
					return
				}
				ok := wire.Control{Kind: wire.OpenOK, Epoch: 1, SID: session.ID{byte(n)}, Token: [32]byte{byte(n)}}
				if err := b.WriteControl(ctx, ok); err != nil {
					t.Error(err)
					return
				}
				if _, err := b.ReadCandidate(ctx, wire.Ready); err != nil {
					t.Error(err)
					return
				}
				if n == 1 {
					return // Lose READY_OK before the first Connect completes.
				}
				if err := b.WriteControl(ctx, wire.Control{Kind: wire.ReadyOK, Epoch: 1}); err != nil {
					t.Error(err)
					return
				}
				_, _ = b.ReadActive(ctx, nil)
			}()
			return local, nil
		}}
		events := make(chan string, 4)
		c, err := New("tcp://test:1", &observations{events: events}, WithDriver(driver))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(ctx)
		s, err := c.Connect(ctx)
		if err != nil || s.ID() != (session.ID{3}) || c.current.token != ([32]byte{3}) {
			t.Fatal("failed to publish the fresh session", err)
		}
		waitEvent(t, ctx, events, "OnOpen")
		if st := c.Stats(); st.DialAttempts != 3 || st.ResumeAttempts != 1 || st.ResumeFailures != 1 || st.ResumeSuccesses != 0 {
			t.Fatal(st)
		}
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, ctx, events, "OnClose")
	})
}

func TestLostReadyUsesOriginalGraceDeadline(t *testing.T) {
	for _, tc := range []struct {
		grace time.Duration
		dials int
	}{
		{0, 1},
		{20 * time.Millisecond, 2}, // Only the first retry fits within grace.
		{time.Second, 3},
	} {
		grace := tc.grace
		t.Run(grace.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				local, remote := pair()
				go func() {
					defer remote.Close()
					b, err := protocol.ServerBinding(ctx, remote, "tcp", nil, secure.Hello{MaxPlain: 1024, GraceMS: uint32(grace.Milliseconds())})
					if err != nil {
						t.Error(err)
						return
					}
					if _, err := b.ReadCandidate(ctx, wire.Open); err != nil {
						t.Error(err)
						return
					}
					ok := wire.Control{Kind: wire.OpenOK, SID: session.ID{1}, Epoch: 1}
					if err := b.WriteControl(ctx, ok); err != nil {
						t.Error(err)
						return
					}
					// Drop the link after READY, before the session is published.
					if _, err := b.ReadCandidate(ctx, wire.Ready); err != nil {
						t.Error(err)
					}
				}()
				start := time.Now()
				dials := 0
				driver := scriptDriver{tcp.New(), func(dial context.Context, _ string) (transport.Link, error) {
					dials++
					if dials == 1 {
						return local, nil
					}
					if deadline, ok := dial.Deadline(); !ok || !deadline.Equal(start.Add(grace)) {
						t.Errorf("dial %d reset the grace deadline to %v", dials, deadline)
					}
					if dials == 2 {
						if elapsed := time.Since(start); elapsed > grace/2 {
							t.Errorf("first RESUME after %v consumed over half of %v", elapsed, grace)
						}
						return nil, net.ErrClosed
					}
					<-dial.Done()
					return nil, dial.Err()
				}}
				c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(driver))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close(ctx)
				s, err := c.Connect(ctx)
				if s != nil || !errors.Is(err, session.SessionGone) || time.Since(start) != grace || c.current != nil {
					t.Fatalf("Connect returned %v, %v after %v", s, err, time.Since(start))
				}
				if dials != tc.dials {
					t.Fatalf("got %d dials, want %d", dials, tc.dials)
				}
			})
		})
	}
}
