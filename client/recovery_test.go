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
	sessions       chan *observedSession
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

type observedSession struct {
	session.Session
	messages chan []byte
	closed   chan error
}

func (s *observedSession) Stats() session.Stats { return s.Session.(session.Diagnostics).Stats() }
func (s *observedSession) SendBatch(ctx context.Context, msgs [][]byte) error {
	return s.Session.(session.BatchSender).SendBatch(ctx, msgs)
}

func awaitAck(t *testing.T, ctx context.Context, s session.Diagnostics, count uint64) {
	t.Helper()
	waitTrace(t, ctx, "cumulative ACK", func() bool { return s.Stats().Acked >= count })
}

type observations struct{ sessions sync.Map }

func (o *observations) get(s session.Session) *observedSession {
	if v, ok := o.sessions.Load(s); ok {
		return v.(*observedSession)
	}
	v, _ := o.sessions.LoadOrStore(s, &observedSession{s, make(chan []byte), make(chan error, 1)})
	return v.(*observedSession)
}

func (o *observations) callbacks(open func(*observedSession)) session.Callbacks {
	return session.Callbacks{
		OnOpen: func(_ context.Context, s session.Session) {
			if open != nil {
				open(o.get(s))
			}
		},
		OnMessage: func(ctx context.Context, s session.Session, payload []byte) error {
			select {
			case o.get(s).messages <- payload:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		OnClose: func(s session.Session, cause error) { o.get(s).closed <- cause },
	}
}

func (s *observedSession) receive(ctx context.Context) ([]byte, error) {
	select {
	case m := <-s.messages:
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *observedSession) closeCause(ctx context.Context) error {
	select {
	case err := <-s.closed:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *callbacks) factory(server.Principal) session.Callbacks {
	return new(observations).callbacks(func(s *observedSession) {
		h.calls.Add(1)
		h.sessions <- s
	})
}

type service struct {
	s         *server.Server
	h         *callbacks
	endpoints map[string]string
	pub       *ecdh.PublicKey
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
	auth := server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
		return server.Principal{PlayerID: string(credential)}, nil
	})
	return startServiceWithOptions(t, key, nil, []server.Option{auth}, ds...)
}
func startServiceWithOptions(t *testing.T, key *ecdh.PrivateKey, factory server.CallbackFactory, options []server.Option, ds ...transport.Driver) *service {
	t.Helper()
	var err error
	h := &callbacks{boot: make(chan struct{}), shutdown: make(chan struct{}), sessions: make(chan *observedSession, 16), events: make(map[session.ID][]session.State)}
	svc := &service{h: h, endpoints: make(map[string]string)}
	if factory == nil {
		factory = h.factory
	}
	opts := []server.Option{server.WithHandler(h)}
	if key != nil {
		svc.pub = key.PublicKey()
		opts = append(opts, server.WithServerKey(key))
	}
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
	svc.s, err = server.New(eps, factory, append(opts, options...)...)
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

func newPeer(t *testing.T, svc *service, ds ...*dialDriver) (*Client, chan session.State, *observations) {
	t.Helper()
	events := make(chan session.State, 64)
	observed := new(observations)
	opts := []Option{
		WithCredentials(func(context.Context) ([]byte, error) { return []byte("player"), nil }),
		WithStateHandler(func(_ session.Session, _, to session.State, _ error) { events <- to }),
		WithReconnect(ReconnectPolicy{time.Millisecond, 8 * time.Millisecond, time.Second}),
	}
	if svc.pub != nil {
		opts = append(opts, WithServerPublicKey(svc.pub))
	}
	var eps []string
	for _, d := range ds {
		eps = append(eps, svc.endpoints[d.Scheme()])
		opts = append(opts, WithDriver(d))
	}
	c, err := New(eps, observed.callbacks(nil), opts...)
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
	return c, events, observed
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
func receiveSession(t *testing.T, ctx context.Context, h *callbacks) *observedSession {
	t.Helper()
	select {
	case s := <-h.sessions:
		return s
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}
func exchange(t *testing.T, ctx context.Context, from session.Session, to *observedSession, seq uint64) {
	t.Helper()
	p := bytes.Repeat([]byte{byte(seq)}, 96)
	if err := from.Send(ctx, p); err != nil {
		t.Fatalf("send %d: %v", seq, err)
	}
	msg, err := to.receive(ctx)
	if err != nil || !bytes.Equal(msg, p) {
		t.Fatalf("recv %d: %+v %v", seq, msg, err)
	}
	awaitAck(t, ctx, from.(session.Diagnostics), seq)
}

func TestApplicationMessageCallbacks(t *testing.T) {
	svc := startService(t, tcp.New())
	c, _, _ := newPeer(t, svc, &dialDriver{Driver: tcp.New()})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	want := [][]byte{nil, {0, 0xff, 7}, bytes.Repeat([]byte{0, 0xfe}, 512)}
	rejected := errors.New("application rejected final payload")
	closed := make(chan error, 1)
	var opened session.Session
	var lifetime context.Context
	var received [][]byte
	c.callbacks = session.Callbacks{
		OnOpen: func(ctx context.Context, s session.Session) { opened, lifetime = s, ctx },
		OnMessage: func(ctx context.Context, s session.Session, payload []byte) error {
			if s != opened || ctx != lifetime {
				return errors.New("message outside the opened session")
			}
			received = append(received, payload)
			if len(received) == len(want) {
				return rejected
			}
			return nil
		},
		OnClose: func(_ session.Session, cause error) { closed <- cause },
	}
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peer := receiveSession(t, ctx, svc.h)
	if err := peer.SendBatch(ctx, want); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-closed:
		if cause != rejected || opened != s || lifetime.Err() != context.Canceled {
			t.Fatalf("OnClose cause %v for session %v", cause, s.ID())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !slices.EqualFunc(received, want, bytes.Equal) {
		t.Fatal("retained callback payloads differ from the sent batch")
	}
	if err := peer.closeCause(ctx); err != nil {
		t.Fatal("peer close", err)
	}
}

func TestCloseFromCallback(t *testing.T) {
	svc := startService(t, tcp.New())
	for _, name := range []string{"session", "client"} {
		t.Run(name, func(t *testing.T) {
			c, _, observed := newPeer(t, svc, &dialDriver{Driver: tcp.New()})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			returned := make(chan error, 1)
			c.callbacks.OnMessage = func(ctx context.Context, s session.Session, _ []byte) error {
				var err error
				if name == "client" {
					child, stop := context.WithTimeout(ctx, time.Second)
					defer stop()
					err = c.Close(child)
				} else {
					err = s.Close(ctx)
				}
				returned <- err
				return err
			}
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			peer := receiveSession(t, ctx, svc.h)
			if err := peer.Send(ctx, nil); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-returned:
				if err != nil {
					t.Fatal("close from callback", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := observed.get(s).closeCause(ctx); err != nil {
				t.Fatal("client close", err)
			}
			if err := peer.closeCause(ctx); err != nil {
				t.Fatal("peer close", err)
			}
		})
	}
}

func TestTransportRecoveryMatrix(t *testing.T) {
	ds := []transport.Driver{tcp.New(), ws.New(), kcp.New()}
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  *ecdh.PrivateKey
	}{{"Noise", key}, {"plaintext", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			auth := server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
				calls.Add(1)
				if string(credential) != "player" {
					return server.Principal{}, session.AuthDenied
				}
				return server.Principal{PlayerID: "player"}, nil
			})
			svc := startServiceWithOptions(t, tc.key, nil, []server.Option{auth}, ds...)
			testTransportRecovery(t, svc, ds)
			if calls.Load() != 12 {
				t.Fatalf("authenticated %d times across 6 logins and 6 resumes", calls.Load())
			}
		})
	}
}

func testTransportRecovery(t *testing.T, svc *service, ds []transport.Driver) {
	t.Helper()
	for _, from := range ds {
		for _, to := range ds {
			if from.Scheme() == to.Scheme() {
				continue
			}
			t.Run(from.Scheme()+"-to-"+to.Scheme(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				a, b := &dialDriver{Driver: from}, &dialDriver{Driver: to}
				c, events, observed := newPeer(t, svc, a, b)
				var opens atomic.Int32
				c.callbacks.OnOpen = func(context.Context, session.Session) { opens.Add(1) }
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
				exchange(t, ctx, peer, observed.get(s), 1)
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
				exchange(t, ctx, peer, observed.get(s), 2)
				again, err := c.Connect(ctx)
				if err != nil || again != s || opens.Load() != 1 || svc.h.calls.Load() != originalCalls+1 {
					t.Fatal("logical session replaced", err)
				}
				if err := s.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err = peer.closeCause(ctx); err != nil {
					t.Fatal("peer close", err)
				}
				if err = observed.get(s).closeCause(ctx); err != nil {
					t.Fatal("client close", err)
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
	if st := svc.s.Stats(); st.ResumeSuccesses != 6 || st.ResumeFailures != 0 {
		t.Fatal(st)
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
					c, _, observed := newPeer(t, svc, d)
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
					exchange(t, ctx, peer, observed.get(s), 1)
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
		c, ev, observed := newPeer(t, a, d)
		c.endpoints = append(c.endpoints, b.endpoints["tcp"])
		s, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		peer := receiveSession(t, ctx, a.h)
		waitEvent(t, ctx, ev, session.StateActive)
		msgs := make([][]byte, 30)
		if err := peer.SendBatch(ctx, msgs); err != nil {
			t.Fatal(err)
		}
		if err = a.s.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, ctx, ev, session.StateClosed)
		if stats := s.(session.Diagnostics).Stats(); stats.Received != 30 {
			t.Fatal("shutdown lost messages", stats)
		}
		if err := observed.get(s).closeCause(ctx); !errors.Is(err, session.Shutdown) {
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
		if err = other.closeCause(ctx); err != nil {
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
	c, events, observed := newPeer(t, a, d)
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
	if err := observed.get(old).closeCause(ctx); !errors.Is(err, session.SessionGone) {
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
	c, _, _ := newPeer(t, a, &dialDriver{Driver: tcp.New()})
	c.endpoints = append(c.endpoints, b.endpoints["tcp"])
	opened := make(chan session.Session, 2)
	c.callbacks.OnOpen = func(_ context.Context, s session.Session) { opened <- s }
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
		select {
		case got := <-opened:
			if got != r.s {
				t.Fatal("OnOpen delivered an unpublished session")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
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

func TestEncryptionMismatchAcrossEndpoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	plain := startServiceWithOptions(t, nil, nil, nil, tcp.New())
	encrypted := startService(t, kcp.New(), tcp.New())
	var redirect atomic.Bool
	tcpDriver := tcp.New()
	d := &dialDriver{Driver: scriptDriver{tcpDriver, func(ctx context.Context, ep string) (transport.Link, error) {
		if redirect.Load() {
			ep = encrypted.endpoints["tcp"]
		}
		return tcpDriver.Dial(ctx, ep)
	}}}
	o := new(observations)
	c, err := New([]string{encrypted.endpoints["kcp"], plain.endpoints["tcp"]}, o.callbacks(nil), WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	s, err := c.Connect(ctx)
	if err != nil || c.Stats().DialAttempts != 2 {
		t.Fatalf("fallback to plaintext endpoint: %v, stats %+v", err, c.Stats())
	}
	redirect.Store(true)
	d.cut()
	if err := o.get(s).closeCause(ctx); !errors.Is(err, session.EncryptionMismatch) || c.Stats().DialAttempts != 4 {
		t.Fatalf("resume with two incompatible endpoints: %v, stats %+v", err, c.Stats())
	}
}

func TestAnonymousOpenAndResume(t *testing.T) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  *ecdh.PrivateKey
	}{{"plaintext", nil}, {"Noise", key}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			principals := make(chan server.Principal, 1)
			svc := startServiceWithOptions(t, tc.key, func(p server.Principal) session.Callbacks {
				principals <- p
				return session.Callbacks{}
			}, nil, tcp.New())
			d := &dialDriver{Driver: tcp.New()}
			opts := []Option{WithDriver(d), WithCredentials(func(context.Context) ([]byte, error) {
				t.Error("anonymous server requested credentials")
				return nil, session.AuthDenied
			})}
			if svc.pub != nil {
				opts = append(opts, WithServerPublicKey(svc.pub))
			}
			c, err := New([]string{svc.endpoints["tcp"]}, session.Callbacks{}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case p := <-principals:
				if p != (server.Principal{}) {
					t.Fatalf("anonymous principal %+v", p)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			d.cut()
			waitTrace(t, ctx, "anonymous resume", func() bool { return c.Stats().ResumeSuccesses == 1 })
			if again, err := c.Connect(ctx); err != nil || again != s {
				t.Fatal("anonymous session changed", err)
			}
		})
	}
}

func TestAuthDeniedOnOpenAndResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	auth := server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
		if string(credential) != "valid" {
			return server.Principal{}, session.AuthDenied
		}
		return server.Principal{PlayerID: "player"}, nil
	})
	svc := startServiceWithOptions(t, nil, nil, []server.Option{auth}, tcp.New())
	eps := []string{svc.endpoints["tcp"]}
	anonymous, err := New(eps, session.Callbacks{})
	if err != nil {
		t.Fatal(err)
	}
	defer anonymous.Close(ctx)
	if _, err := anonymous.Connect(ctx); !errors.Is(err, session.AuthDenied) || anonymous.Stats().DialAttempts != 1 {
		t.Fatalf("missing credential: %v, stats %+v", err, anonymous.Stats())
	}
	d := &dialDriver{Driver: tcp.New()}
	o := new(observations)
	var revoked atomic.Bool
	c, err := New(eps, o.callbacks(nil), WithDriver(d), WithCredentials(func(context.Context) ([]byte, error) {
		if revoked.Load() {
			return []byte("expired"), nil
		}
		return []byte("valid"), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	d.cut()
	if err := o.get(s).closeCause(ctx); !errors.Is(err, session.AuthDenied) {
		t.Fatalf("revoked credential on resume: %v", err)
	}
}

func TestCloseDeliversQueuedCallbacks(t *testing.T) {
	for _, entry := range []string{"Session.Close", "Client.Close"} {
		t.Run(entry, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			closed := make(chan error, 1)
			var received [][]byte
			key, err := ecdh.X25519().GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			factory := func(server.Principal) session.Callbacks {
				return session.Callbacks{
					OnOpen: func(context.Context, session.Session) { <-release },
					OnMessage: func(_ context.Context, _ session.Session, payload []byte) error {
						received = append(received, payload)
						return nil
					},
					OnClose: func(_ session.Session, cause error) { closed <- cause },
				}
			}
			svc := startServiceWithOptions(t, key, factory, nil, tcp.New())
			c, _, _ := newPeer(t, svc, &dialDriver{Driver: tcp.New()})
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := [][]byte{[]byte("one"), {}, []byte("last")}
			for _, msg := range want {
				if err := s.Send(ctx, msg); err != nil {
					t.Fatal(err)
				}
			}
			closeSession := s.Close
			if entry == "Client.Close" {
				closeSession = c.Close
			}
			if err := closeSession(ctx); err != nil {
				t.Fatal(err)
			}
			if n := svc.s.Stats().RecvBufBytes; n == 0 {
				t.Fatal("peer released pending callbacks")
			}
			unblock()
			select {
			case cause := <-closed:
				if cause != nil || !slices.EqualFunc(want, received, bytes.Equal) {
					t.Fatalf("OnClose %v after messages %q", cause, received)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if n := svc.s.Stats().RecvBufBytes; n != 0 {
				t.Fatalf("peer kept %d bytes after OnClose", n)
			}
		})
	}
}

func TestEndpointCompressionNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		serverOpts []server.Option
		clientOpts []Option
		compressed bool
	}{
		{name: "defaults"},
		{name: "server enabled", serverOpts: []server.Option{server.WithCompression(true)}, compressed: true},
		{name: "client opts out", serverOpts: []server.Option{server.WithCompression(true)}, clientOpts: []Option{WithCompression(false)}},
		{name: "client only", clientOpts: []Option{WithCompression(true)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			svc := startServiceWithOptions(t, nil, nil, tc.serverOpts, tcp.New())
			o := new(observations)
			c, err := New([]string{svc.endpoints["tcp"]}, o.callbacks(nil), tc.clientOpts...)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			handle, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			local, remote := o.get(handle), receiveSession(t, ctx, svc.h)
			payload := bytes.Repeat([]byte{'x'}, 1024)
			for _, endpoints := range [][2]*observedSession{{local, remote}, {remote, local}} {
				from, to := endpoints[0], endpoints[1]
				if err := from.Send(ctx, payload); err != nil {
					t.Fatal(err)
				}
				got, err := to.receive(ctx)
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("OnMessage length %d, error %v", len(got), err)
				}
				awaitAck(t, ctx, from, 1)
				// Replay history retains the exact DATA body transmitted on this binding.
				n := from.Stats().SendBufBytes
				if n == 0 || n > uint64(len(payload)) || (n < uint64(len(payload))) != tc.compressed {
					t.Fatalf("retained DATA body has %d bytes for %d-byte payload", n, len(payload))
				}
			}
		})
	}
}
