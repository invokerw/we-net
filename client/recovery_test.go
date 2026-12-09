package client

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/kcp"
	"github.com/invokerw/we-net/transport/tcp"
	"github.com/invokerw/we-net/transport/ws"
	"go.uber.org/goleak"
)

type listenDriver struct {
	transport.Driver
	endpoint string
}

func (d *listenDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.endpoint = strings.Replace(ep, "127.0.0.1:0", ln.Addr().String(), 1)
	}
	return ln, err
}

type callbacks struct {
	server.BuiltinHandler
	boot, shutdown chan struct{}
	sessions       chan session.Session
	mu             sync.Mutex
	events         map[session.ID][]session.State
	calls          atomic.Int32
}

func (h *callbacks) OnBoot(*server.Server)     { close(h.boot) }
func (h *callbacks) OnShutdown(*server.Server) { close(h.shutdown) }
func (h *callbacks) OnStateChange(s session.Session, from, to session.State, cause error) {
	h.mu.Lock()
	h.events[s.ID()] = append(h.events[s.ID()], to)
	h.mu.Unlock()
}
func (h *callbacks) OnSession(ctx context.Context, p server.Principal, s session.Session) {
	h.calls.Add(1)
	h.sessions <- s
}

type service struct {
	s         *server.Server
	h         *callbacks
	endpoints map[string]string
	pub       *ecdh.PublicKey
	auth      atomic.Int32
}

func startService(t *testing.T, ds ...transport.Driver) *service {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return startKeyedService(t, key, ds...)
}
func startKeyedService(t *testing.T, key *ecdh.PrivateKey, ds ...transport.Driver) *service {
	t.Helper()
	return startServiceWithOptions(t, key, nil, ds...)
}
func startServiceWithOptions(t *testing.T, key *ecdh.PrivateKey, options []server.Option, ds ...transport.Driver) *service {
	t.Helper()
	var err error
	h := &callbacks{boot: make(chan struct{}), shutdown: make(chan struct{}), sessions: make(chan session.Session, 16), events: make(map[session.ID][]session.State)}
	svc := &service{h: h, pub: key.PublicKey(), endpoints: make(map[string]string)}
	opts := []server.Option{server.WithHandler(h), server.WithServerKey(key), server.WithAuthenticator(func(ctx context.Context, c []byte) (server.Principal, error) {
		svc.auth.Add(1)
		return server.Principal{PlayerID: string(c)}, nil
	})}
	var eps []string
	var observers []*listenDriver
	for _, d := range ds {
		ep := d.Scheme() + "://127.0.0.1:0"
		if d.Scheme() == "ws" {
			ep += "/game"
		}
		eps = append(eps, ep)
		o := &listenDriver{Driver: d}
		observers = append(observers, o)
		opts = append(opts, server.WithDriver(o))
	}
	opts = append(opts, options...)
	opts = append(opts, server.WithListen(eps...))
	svc.s, err = server.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- svc.s.Serve(context.Background()) }()
	select {
	case <-h.boot:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(4 * time.Second):
		t.Fatal("boot timeout")
	}
	for _, d := range observers {
		svc.endpoints[d.Scheme()] = d.endpoint
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := svc.s.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error("Serve did not exit")
		}
	})
	return svc
}

type dialDriver struct {
	transport.Driver
	off   atomic.Bool
	mu    sync.Mutex
	last  transport.Link
	wrap  func(int, transport.Link) transport.Link
	count int
}

func (d *dialDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	if d.off.Load() {
		return nil, net.ErrClosed
	}
	l, err := d.Driver.Dial(ctx, ep)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.count++
	if d.wrap != nil {
		l = d.wrap(d.count, l)
	}
	d.last = l
	return l, nil
}
func (d *dialDriver) cut() {
	d.mu.Lock()
	l := d.last
	d.mu.Unlock()
	l.Close()
}

func newPeer(t *testing.T, svc *service, ds ...*dialDriver) (*Client, chan session.State) {
	t.Helper()
	var eps []string
	var overrides []transport.Driver
	for _, d := range ds {
		eps = append(eps, svc.endpoints[d.Scheme()])
		overrides = append(overrides, d)
	}
	events := make(chan session.State, 64)
	c, err := New(WithEndpoints(eps...), WithServerPublicKey(svc.pub), WithCredentials(func(context.Context) ([]byte, error) { return []byte("player"), nil }), WithStateHandler(func(_ session.Session, _, to session.State, _ error) { events <- to }), WithReconnect(ReconnectPolicy{time.Millisecond, 8 * time.Millisecond, time.Second}))
	if err != nil {
		t.Fatal(err)
	}
	c.registry, err = drivers.NewRegistry(overrides...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return c, events
}

func waitEvent(t *testing.T, ctx context.Context, events <-chan session.State, want session.State) {
	t.Helper()
	select {
	case got := <-events:
		if got != want {
			t.Fatalf("state %v, want %v", got, want)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
func receiveSession(t *testing.T, ctx context.Context, h *callbacks) session.Session {
	t.Helper()
	select {
	case s := <-h.sessions:
		return s
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}
func exchange(t *testing.T, ctx context.Context, from, to session.Session, seq uint64) {
	t.Helper()
	p := bytes.Repeat([]byte{byte(seq)}, 96)
	n, err := from.Send(ctx, session.Message{ID: 8, Payload: p})
	if err != nil || n != seq {
		t.Fatalf("send %d: %d %v", seq, n, err)
	}
	msg, err := to.Recv(ctx)
	if err != nil || msg.Seq != seq || msg.ID != 8 || !bytes.Equal(msg.Payload, p) {
		t.Fatalf("recv %d: %+v %v", seq, msg, err)
	}
	if err = from.WaitAck(ctx, n); err != nil {
		t.Fatal(err)
	}
}

func TestTransportRecoveryMatrix(t *testing.T) {
	svc := startService(t, tcp.New(), ws.New(), kcp.New())
	ds := []transport.Driver{tcp.New(), ws.New(), kcp.New()}
	for _, from := range ds {
		for _, to := range ds {
			if from.Scheme() == to.Scheme() {
				continue
			}
			t.Run(from.Scheme()+"-to-"+to.Scheme(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				a, b := &dialDriver{Driver: from}, &dialDriver{Driver: to}
				c, events := newPeer(t, svc, a, b)
				originalCalls := svc.h.calls.Load()
				s, err := c.Connect(ctx)
				if err != nil {
					t.Fatal(err)
				}
				peer := receiveSession(t, ctx, svc.h)
				waitEvent(t, ctx, events, session.StateActive)
				if peer.ID() != s.ID() {
					t.Fatal("different session IDs")
				}
				exchange(t, ctx, s, peer, 1)
				exchange(t, ctx, peer, s, 1)
				a.off.Store(true)
				a.cut()
				waitEvent(t, ctx, events, session.StateDetached)
				waitEvent(t, ctx, events, session.StateResuming)
				waitEvent(t, ctx, events, session.StateActive)
				st := c.Stats()
				if st.ResumeSuccesses != 1 || st.EndpointSwitches != 1 {
					t.Fatal(st)
				}
				exchange(t, ctx, s, peer, 2)
				exchange(t, ctx, peer, s, 2)
				again, err := c.Connect(ctx)
				if err != nil || again != s || svc.h.calls.Load() != originalCalls+1 {
					t.Fatal("logical session replaced", err)
				}
				if err := s.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = peer.Recv(ctx); !errors.Is(err, session.Normal) {
					t.Fatal("peer close", err)
				}
			})
		}
	}
	if err := svc.s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	svc.h.mu.Lock()
	want := []session.State{session.StateActive, session.StateDetached, session.StateResuming, session.StateActive, session.StateClosed}
	for _, states := range svc.h.events {
		if !slices.Equal(states, want) {
			t.Errorf("server callback order %v", states)
		}
	}
	svc.h.mu.Unlock()
	if st := svc.s.Stats(); st.ResumeSuccesses != 6 || st.ResumeFailures != 0 || svc.auth.Load() != 12 {
		t.Fatal(st, svc.auth.Load())
	}
}

// Drop one encrypted record at a known position on a single TCP connection.
// The Noise handshake, OPEN/RESUME exchange and READY each consume one record
// per direction, so the fault can be placed on either side of each commit.
type cutRecord struct {
	transport.Link
	read, write int
	dir         string
	n           int
	after       bool
}

func (l *cutRecord) ReadRecord(ctx context.Context) ([]byte, error) {
	l.read++
	cut := l.dir == "read" && l.read == l.n
	if cut && !l.after {
		l.Close()
		return nil, net.ErrClosed
	}
	p, err := l.Link.ReadRecord(ctx)
	if cut {
		l.Close()
		return nil, net.ErrClosed
	}
	return p, err
}
func (l *cutRecord) WriteRecord(ctx context.Context, p []byte) error {
	l.write++
	cut := l.dir == "write" && l.write == l.n
	if cut && !l.after {
		l.Close()
		return net.ErrClosed
	}
	err := l.Link.WriteRecord(ctx, p)
	if cut {
		l.Close()
		return net.ErrClosed
	}
	return err
}
func TestCandidateDisconnects(t *testing.T) {
	svc := startService(t, tcp.New())
	for _, opening := range []bool{true, false} {
		for _, point := range []struct {
			dir string
			n   int
		}{{"read", 2}, {"write", 3}, {"read", 3}} {
			for _, after := range []bool{false, true} {
				t.Run(fmt.Sprintf("opening=%t/%s%d/after=%t", opening, point.dir, point.n, after), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					d := &dialDriver{Driver: tcp.New()}
					d.wrap = func(attempt int, l transport.Link) transport.Link {
						if (opening && attempt == 1) || (!opening && attempt == 2) {
							return &cutRecord{Link: l, dir: point.dir, n: point.n, after: after}
						}
						return l
					}
					c, _ := newPeer(t, svc, d)
					n := svc.h.calls.Load()
					s, err := c.Connect(ctx)
					if err != nil {
						t.Fatal(err)
					}
					peer := receiveSession(t, ctx, svc.h)
					if s.ID() != peer.ID() {
						t.Fatal("changed identity after OPEN_OK")
					}
					if !opening {
						d.cut()
					}
					exchange(t, ctx, s, peer, 1)
					exchange(t, ctx, peer, s, 1)
					st := c.Stats()
					minDials := uint64(2)
					if !opening {
						minDials = 3
					}
					if st.DialAttempts < minDials || svc.h.calls.Load() != n+1 {
						t.Fatal(st, svc.h.calls.Load(), n)
					}
					if !(opening && point.dir == "read" && point.n == 2) && st.ResumeSuccesses != 1 {
						t.Fatal(st)
					}
				})
			}
		}
	}
}

func TestLifecycleShutdownAndNewLogin(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	t.Run("boot to shutdown", func(t *testing.T) {
		key, err := ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		a, b := startKeyedService(t, key, tcp.New()), startKeyedService(t, key, tcp.New())
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		d := &dialDriver{Driver: tcp.New()}
		c, ev := newPeer(t, a, d)
		c.endpoints = append(c.endpoints, b.endpoints["tcp"])
		s, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		peer := receiveSession(t, ctx, a.h)
		waitEvent(t, ctx, ev, session.StateActive)
		msgs := make([]session.Message, 30)
		for i := range msgs {
			msgs[i] = session.Message{ID: uint32(i + 1)}
		}
		if _, err := peer.SendBatch(ctx, msgs); err != nil {
			t.Fatal(err)
		}
		if err = a.s.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, ctx, ev, session.StateClosed)
		if s.Stats().Received != 30 {
			t.Fatal("shutdown lost messages", s.Stats())
		}
		if _, err := s.Recv(ctx); !errors.Is(err, session.Shutdown) {
			t.Fatal(err)
		}
		select {
		case <-a.h.shutdown:
		default:
			t.Fatal("missing OnShutdown")
		}
		if st := a.s.Stats(); st.ActiveSessions+st.DetachedSessions+st.SendBufBytes+st.HandshakesInFlight != 0 {
			t.Fatal(st)
		}
		attempts := c.Stats().DialAttempts
		fresh, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		other := receiveSession(t, ctx, b.h)
		if fresh.ID() == s.ID() || fresh.ID() != other.ID() || c.Stats().DialAttempts != attempts+1 {
			t.Fatal("new OPEN did not prefer the remaining endpoint", c.Stats())
		}
		exchange(t, ctx, fresh, other, 1)
		if err = fresh.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err = other.Recv(ctx); !errors.Is(err, session.Normal) {
			t.Fatal(err)
		}
		if c.Stats().ResumeAttempts != 0 {
			t.Fatal(c.Stats())
		}
	})
}

func TestReplacedServerEndsOldSession(t *testing.T) {
	key, _ := ecdh.X25519().GenerateKey(rand.Reader)
	a, b := startKeyedService(t, key, tcp.New()), startKeyedService(t, key, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	d := &dialDriver{Driver: tcp.New()}
	c, events := newPeer(t, a, d)
	c.endpoints = append(c.endpoints, b.endpoints["tcp"])
	// Keep recovery paused until the original in-memory registry is gone.
	c.policy = ReconnectPolicy{200 * time.Millisecond, 200 * time.Millisecond, time.Second}
	old, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitEvent(t, ctx, events, session.StateActive)
	d.cut()
	waitEvent(t, ctx, events, session.StateDetached)
	if err := a.s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, ctx, events, session.StateClosed)
	if _, err := old.Recv(ctx); !errors.Is(err, session.SessionGone) {
		t.Fatal(err)
	}
	if b.h.calls.Load() != 0 {
		t.Fatal("recovery started a new login")
	}
	fresh, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ID() == old.ID() {
		t.Fatal("reused missing ID")
	}
	peer := receiveSession(t, ctx, b.h)
	exchange(t, ctx, fresh, peer, 1)
}

func TestShutdownBeforeConnectReturns(t *testing.T) {
	key, _ := ecdh.X25519().GenerateKey(rand.Reader)
	a, b := startKeyedService(t, key, tcp.New()), startKeyedService(t, key, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	c, _ := newPeer(t, a, &dialDriver{Driver: tcp.New()})
	c.endpoints = append(c.endpoints, b.endpoints["tcp"])
	entered, release := make(chan session.Session, 1), make(chan struct{})
	var first sync.Once
	c.state = func(s session.Session, _, to session.State, _ error) {
		if to == session.StateActive {
			first.Do(func() {
				entered <- s
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	}
	type result struct {
		s   session.Session
		err error
	}
	done := make(chan result, 1)
	go func() { s, err := c.Connect(ctx); done <- result{s, err} }()
	var original session.Session
	select {
	case original = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-done:
		t.Fatal("Connect returned before first Active callback")
	default:
	}
	if err := a.s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		remote := receiveSession(t, ctx, b.h)
		if r.s.ID() == original.ID() || r.s.ID() != remote.ID() || c.Stats().ResumeAttempts != 0 {
			t.Fatal("shutdown before publication did not start a fresh OPEN")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestKCPDeliversCandidateRejection(t *testing.T) {
	s := startService(t, kcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	link, err := kcp.New().Dial(ctx, s.endpoints["kcp"])
	if err != nil {
		t.Fatal(err)
	}
	defer link.Close()
	b, err := protocol.ClientBinding(ctx, link, s.pub)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.WriteControl(ctx, wire.Control{Kind: wire.Resume, SID: session.ID{1}}); err != nil {
		t.Fatal(err)
	}
	reply, err := b.ReadCandidate(ctx, wire.Reject)
	if err != nil || reply.Reason != session.SessionGone {
		t.Fatal(reply.Reason, err)
	}
}
