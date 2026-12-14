package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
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

type serviceHandler struct {
	*observations
	open           func(context.Context, session.Session, server.Principal)
	boot, shutdown chan struct{}
	sessions       chan *observedSession
	mu             sync.Mutex
	events         map[session.ID][]string
	calls          atomic.Int32
}

func (h *serviceHandler) OnBoot(*server.Server)     { close(h.boot) }
func (h *serviceHandler) OnShutdown(*server.Server) { close(h.shutdown) }
func (h *serviceHandler) OnOpen(ctx context.Context, s session.Session, p server.Principal) {
	h.calls.Add(1)
	h.record(s, "OnOpen")
	if h.open != nil {
		h.open(ctx, s, p)
	}
	h.sessions <- h.get(s)
}
func (h *serviceHandler) OnDisconnect(s session.Session, _ error) { h.record(s, "OnDisconnect") }
func (h *serviceHandler) OnReconnect(s session.Session)           { h.record(s, "OnReconnect") }
func (h *serviceHandler) OnResumeComplete(s session.Session)      { h.record(s, "OnResumeComplete") }
func (h *serviceHandler) OnClose(s session.Session, cause error) {
	h.record(s, "OnClose")
	h.observations.OnClose(s, cause)
}

func (h *serviceHandler) record(s session.Session, name string) {
	h.mu.Lock()
	h.events[s.ID()] = append(h.events[s.ID()], name)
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

type observations struct {
	sessions  sync.Map
	onOpen    func(context.Context, session.Session)
	onMessage func(context.Context, session.Session, []byte) error
	onClose   func(session.Session, error)
	events    chan string
}

func (o *observations) get(s session.Session) *observedSession {
	if v, ok := o.sessions.Load(s); ok {
		return v.(*observedSession)
	}
	v, _ := o.sessions.LoadOrStore(s, &observedSession{s, make(chan []byte), make(chan error, 1)})
	return v.(*observedSession)
}

func (o *observations) OnOpen(ctx context.Context, s session.Session) {
	if o.onOpen != nil {
		o.onOpen(ctx, s)
	}
	o.record("OnOpen")
}

func (o *observations) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
	if o.onMessage != nil {
		return o.onMessage(ctx, s, payload)
	}
	select {
	case o.get(s).messages <- payload:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *observations) OnClose(s session.Session, cause error) {
	o.record("OnClose")
	if o.onClose != nil {
		o.onClose(s, cause)
		return
	}
	o.get(s).closed <- cause
}

func (o *observations) OnDisconnect(session.Session, error) { o.record("OnDisconnect") }
func (o *observations) OnReconnect(session.Session)         { o.record("OnReconnect") }
func (o *observations) OnResumeComplete(session.Session)    { o.record("OnResumeComplete") }

func (o *observations) record(name string) {
	if o.events != nil {
		o.events <- name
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

type service struct {
	s         *server.Server
	h         *serviceHandler
	endpoints map[string]string
	pub       ed25519.PublicKey
}

func startService(t *testing.T, ds ...transport.Driver) *service {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return startKeyedService(t, key, ds...)
}
func startKeyedService(t *testing.T, key ed25519.PrivateKey, ds ...transport.Driver) *service {
	t.Helper()
	auth := server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
		return server.Principal{PlayerID: string(credential)}, nil
	})
	return startServiceWithOptions(t, key, nil, []server.Option{auth}, ds...)
}
func startServiceWithOptions(t *testing.T, key ed25519.PrivateKey, configure func(*serviceHandler), options []server.Option, ds ...transport.Driver) *service {
	t.Helper()
	var err error
	h := &serviceHandler{
		observations: new(observations),
		boot:         make(chan struct{}), shutdown: make(chan struct{}),
		sessions: make(chan *observedSession, 16), events: make(map[session.ID][]string),
	}
	svc := &service{h: h, endpoints: make(map[string]string)}
	if configure != nil {
		configure(h)
	}
	var opts []server.Option
	if key != nil {
		svc.pub = key.Public().(ed25519.PublicKey)
		opts = append(opts, server.WithServerKey(key))
	}
	var eps []string
	var observers []*listenDriver
	for _, d := range ds {
		ep := d.Scheme() + "://127.0.0.1:0"
		if d.Scheme() == "ws" || d.Scheme() == "wss" {
			ep += "/game"
		}
		eps = append(eps, ep)
		o := &listenDriver{Driver: d}
		observers = append(observers, o)
		opts = append(opts, server.WithDriver(o))
	}
	svc.s, err = server.New(eps, h, append(opts, options...)...)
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
	mu    sync.Mutex
	last  transport.Link
	wrap  func(int, transport.Link) transport.Link
	count int
}

func (d *dialDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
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

func newPeer(t *testing.T, svc *service, d *dialDriver, extra ...Option) (*Client, chan string, *observations) {
	t.Helper()
	events := make(chan string, 64)
	observed := &observations{events: events}
	opts := []Option{
		WithDriver(d),
		WithCredentials(func(context.Context) ([]byte, error) { return []byte("player"), nil }),
		WithReconnect(ReconnectPolicy{time.Millisecond, 8 * time.Millisecond, time.Second}),
	}
	c, err := New(svc.endpoints[d.Scheme()], observed, append(opts, extra...)...)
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

func waitEvent(t *testing.T, ctx context.Context, events <-chan string, want string) {
	t.Helper()
	select {
	case got := <-events:
		if got != want {
			t.Fatalf("event %s, want %s", got, want)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
func receiveSession(t *testing.T, ctx context.Context, h *serviceHandler) *observedSession {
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

func TestApplicationMessageEvents(t *testing.T) {
	svc := startService(t, tcp.New())
	c, _, observed := newPeer(t, svc, &dialDriver{Driver: tcp.New()})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	want := [][]byte{nil, {0, 0xff, 7}, bytes.Repeat([]byte{0, 0xfe}, 512)}
	rejected := errors.New("application rejected final payload")
	closed := make(chan error, 1)
	var opened session.Session
	var lifetime context.Context
	var received [][]byte
	observed.onOpen = func(ctx context.Context, s session.Session) { opened, lifetime = s, ctx }
	observed.onMessage = func(ctx context.Context, s session.Session, payload []byte) error {
		if s != opened || ctx != lifetime {
			return errors.New("message outside the opened session")
		}
		received = append(received, payload)
		if len(received) == len(want) {
			return rejected
		}
		return nil
	}
	observed.onClose = func(_ session.Session, cause error) { closed <- cause }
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

func TestReplayCallbackClientClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	svc := startService(t, tcp.New())
	d := &dialDriver{Driver: tcp.New()}
	c, events, observed := newPeer(t, svc, d)
	started, release := make(chan struct{}), make(chan struct{})
	returned := make(chan error, 1)
	observed.onMessage = func(callback context.Context, s session.Session, msg []byte) error {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := s.Send(callback, msg); err != nil {
			return err
		}
		returned <- c.Close(callback)
		return nil
	}
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peer := receiveSession(t, ctx, svc.h)
	waitEvent(t, ctx, events, "OnOpen")
	if err := peer.Send(ctx, []byte("last reply")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	d.cut()
	waitEvent(t, ctx, events, "OnDisconnect")
	waitEvent(t, ctx, events, "OnReconnect")
	close(release)
	select {
	case err := <-returned:
		if err != session.ErrWouldBlock {
			t.Fatalf("unexpected close result %v", err)
		}
	case <-ctx.Done():
		t.Fatal("client joined its own callback", ctx.Err())
	}
	waitEvent(t, ctx, events, "OnResumeComplete")
	if msg, err := peer.receive(ctx); err != nil || string(msg) != "last reply" {
		t.Fatal("lost the reply on close", msg, err)
	}
	waitEvent(t, ctx, events, "OnClose")
	if st := observed.get(s).Stats(); st.Acked != 1 || st.CloseReason != session.Normal {
		t.Fatal(st)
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
			observed.onMessage = func(ctx context.Context, s session.Session, _ []byte) error {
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
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	roots := x509.NewCertPool()
	roots.AddCert(cert.Certificate())
	wss := ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: cert.TLS.Certificates, RootCAs: roots}))
	ds := []transport.Driver{tcp.New(), ws.New(), wss, kcp.New()}
	for _, tc := range []struct {
		name          string
		encrypt, auth bool
	}{
		{"AES-GCM/auth", true, true}, {"plaintext/auth", false, true},
		{"AES-GCM/anonymous", true, false}, {"plaintext/anonymous", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			options := []server.Option{server.WithEncryption(tc.encrypt), server.WithCompression(true)}
			if tc.auth {
				options = append(options, server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
					calls.Add(1)
					if string(credential) != "player" {
						return server.Principal{}, session.AuthDenied
					}
					return server.Principal{PlayerID: "player"}, nil
				}))
			}
			svc := startServiceWithOptions(t, nil, nil, options, ds...)
			testTransportRecovery(t, svc, ds, tc.encrypt, tc.auth)
			if tc.auth && int(calls.Load()) != 2*len(ds) {
				t.Fatalf("authenticated %d times across %d logins and resumes", calls.Load(), len(ds))
			}
		})
	}
}

func testTransportRecovery(t *testing.T, svc *service, ds []transport.Driver, encrypt, auth bool) {
	t.Helper()
	var identity ed25519.PublicKey
	for _, driver := range ds {
		t.Run(driver.Scheme(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			d := &dialDriver{Driver: driver}
			// Exercise both LZ4 and an explicit opt-out on every transport.
			compression := !auth
			opts := []Option{WithCompression(compression)}
			if !auth {
				opts = append(opts, WithCredentials(func(context.Context) ([]byte, error) {
					t.Error("anonymous handshake requested credentials")
					return nil, session.AuthDenied
				}))
			}
			c, events, observed := newPeer(t, svc, d, opts...)
			var opens atomic.Int32
			observed.onOpen = func(context.Context, session.Session) { opens.Add(1) }
			originalCalls := svc.h.calls.Load()
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			c.mu.Lock()
			encrypted, pub := c.current.offer.Encrypted, c.current.security.Pinned
			c.mu.Unlock()
			if encrypted != encrypt || (pub != nil) != encrypt {
				t.Fatalf("expected encryption %t, got encrypted %t, pinned %t", encrypt, encrypted, pub != nil)
			}
			if identity != nil && !identity.Equal(pub) {
				t.Fatal("server identity changed across listeners")
			}
			identity = pub
			peer := receiveSession(t, ctx, svc.h)
			waitEvent(t, ctx, events, "OnOpen")
			if peer.ID() != s.ID() {
				t.Fatal("different session IDs")
			}
			exchange(t, ctx, s, peer, 1)
			exchange(t, ctx, peer, observed.get(s), 1)
			d.cut()
			waitEvent(t, ctx, events, "OnDisconnect")
			waitEvent(t, ctx, events, "OnReconnect")
			waitEvent(t, ctx, events, "OnResumeComplete")
			st := c.Stats()
			if st.ResumeSuccesses != 1 || st.DialAttempts != 2 {
				t.Fatal(st)
			}
			exchange(t, ctx, s, peer, 2)
			exchange(t, ctx, peer, observed.get(s), 2)
			payload := bytes.Repeat([]byte("x"), 2048)
			if err := s.Send(ctx, payload); err != nil {
				t.Fatal(err)
			}
			if msg, err := peer.receive(ctx); err != nil || !bytes.Equal(msg, payload) {
				t.Fatal("payload after recovery", err)
			}
			awaitAck(t, ctx, s.(session.Diagnostics), 3)
			if retained := s.(session.Diagnostics).Stats().SendBufBytes; (retained < uint64(len(payload))) != compression {
				t.Fatalf("compression %t after recovery, retained %d", compression, retained)
			}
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
			waitEvent(t, ctx, events, "OnClose")
		})
	}
	if err := svc.s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	svc.h.mu.Lock()
	want := []string{"OnOpen", "OnDisconnect", "OnReconnect", "OnResumeComplete", "OnClose"}
	for id, events := range svc.h.events {
		if !slices.Equal(events, want) {
			t.Errorf("server session %x events %v", id, events)
		}
	}
	svc.h.mu.Unlock()
	if st := svc.s.Stats(); st.ResumeSuccesses != uint64(len(ds)) || st.ResumeFailures != 0 {
		t.Fatal(st)
	}
}

// Drop one encrypted record at a known position on a single TCP connection.
// Reads are HELLO, KEY_ACK, OPEN_OK/RESUME_OK, READY_OK.
// Writes are KEY_REQ, OPEN/RESUME, READY.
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
		}{{"read", 1}, {"write", 1}, {"read", 2}, {"write", 2}, {"read", 3}, {"write", 3}, {"read", 4}} {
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
					c, events, observed := newPeer(t, svc, d)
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
					if wantResume := !opening || (point.dir == "write" && point.n == 3) || (point.dir == "read" && point.n == 4); (st.ResumeSuccesses == 1) != wantResume {
						t.Fatal(st)
					}
					if err := s.Close(ctx); err != nil {
						t.Fatal(err)
					}
					waitEvent(t, ctx, events, "OnOpen")
					if !opening {
						waitEvent(t, ctx, events, "OnDisconnect")
						waitEvent(t, ctx, events, "OnReconnect")
						waitEvent(t, ctx, events, "OnResumeComplete")
					}
					waitEvent(t, ctx, events, "OnClose")
				})
			}
		}
	}
}

func TestLifecycleShutdownAndNewLogin(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	t.Run("boot to shutdown", func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		a, b := startKeyedService(t, key, tcp.New()), startKeyedService(t, key, tcp.New())
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		d := &dialDriver{Driver: tcp.New()}
		c, ev, observed := newPeer(t, a, d)
		s, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		peer := receiveSession(t, ctx, a.h)
		waitEvent(t, ctx, ev, "OnOpen")
		msgs := make([][]byte, 30)
		if err := peer.SendBatch(ctx, msgs); err != nil {
			t.Fatal(err)
		}
		if err = a.s.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		waitEvent(t, ctx, ev, "OnClose")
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
		// Changing endpoints is an explicit application login with a new client.
		next, _, _ := newPeer(t, b, &dialDriver{Driver: tcp.New()})
		fresh, err := next.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		other := receiveSession(t, ctx, b.h)
		if fresh.ID() == s.ID() || fresh.ID() != other.ID() || c.Stats().DialAttempts != 1 || next.Stats().DialAttempts != 1 {
			t.Fatal("unexpected login after shutdown", c.Stats(), next.Stats())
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
	_, key, _ := ed25519.GenerateKey(rand.Reader)
	a, b := startKeyedService(t, key, tcp.New()), startKeyedService(t, key, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	// Simulate a new process behind the same advertised endpoint.
	var replaced atomic.Bool
	d := &dialDriver{Driver: scriptDriver{tcp.New(), func(ctx context.Context, ep string) (transport.Link, error) {
		if ep != a.endpoints["tcp"] {
			t.Errorf("unexpected endpoint %q", ep)
		}
		if replaced.Load() {
			ep = b.endpoints["tcp"]
		}
		return tcp.New().Dial(ctx, ep)
	}}}
	c, events, observed := newPeer(t, a, d)
	old, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitEvent(t, ctx, events, "OnOpen")
	replaced.Store(true)
	d.cut()
	waitEvent(t, ctx, events, "OnDisconnect")
	if err := a.s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, ctx, events, "OnClose")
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
	_, key, _ := ed25519.GenerateKey(rand.Reader)
	a := startKeyedService(t, key, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	atReady, sendReady := make(chan struct{}), make(chan struct{})
	relay := startRelay(t, a.endpoints["tcp"], key, func(linkCtx context.Context, f traceFrame, _ []byte) bool {
		if f.link == 1 && f.up && f.kind == wire.Ready {
			close(atReady)
			select {
			case <-sendReady:
			case <-linkCtx.Done():
				return false
			}
		}
		return true
	})
	events := make(chan string, 4)
	c, err := New(relay.endpoint, &observations{events: events}, WithServerPublicKey(key.Public().(ed25519.PublicKey)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	type result struct {
		s   session.Session
		err error
	}
	done := make(chan result, 1)
	go func() { s, err := c.Connect(ctx); done <- result{s, err} }()
	select {
	case <-atReady:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Hold publication after the first READY. The peer can shut down while
	// Connect still owns this candidate and no application handler exists.
	c.mu.Lock()
	l := c.current
	c.mu.Unlock()
	release := make(chan struct{})
	l.engine.Observe(func() {
		select {
		case <-release:
		case <-ctx.Done():
		}
		close(l.notified)
	}, nil, nil, nil)
	close(sendReady)
	receiveSession(t, ctx, a.h)
	if err := a.s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	waitTrace(t, ctx, "shutdown before publication", func() bool { return l.engine.State() == session.StateClosed })
	close(release)
	select {
	case r := <-done:
		if r.s != nil || !errors.Is(r.err, session.Shutdown) || c.Stats().DialAttempts != 1 || len(events) != 0 {
			t.Fatalf("unexpected session, event or retry after shutdown: %+v, %+v", r, c.Stats())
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
	b, err := protocol.ClientBinding(ctx, link, transport.SchemeKCP, &secure.ClientPolicy{Pinned: s.pub})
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

func TestEncryptionMismatchOnResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	plain := startServiceWithOptions(t, nil, nil, nil, tcp.New())
	encrypted := startService(t, tcp.New())
	var redirect atomic.Bool
	tcpDriver := tcp.New()
	d := &dialDriver{Driver: scriptDriver{tcpDriver, func(ctx context.Context, ep string) (transport.Link, error) {
		if redirect.Load() {
			ep = encrypted.endpoints["tcp"]
		}
		return tcpDriver.Dial(ctx, ep)
	}}}
	o := new(observations)
	c, err := New(plain.endpoints["tcp"], o, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	s, err := c.Connect(ctx)
	if err != nil || c.Stats().DialAttempts != 1 {
		t.Fatalf("initial connection: %v, stats %+v", err, c.Stats())
	}
	redirect.Store(true)
	d.cut()
	if err := o.get(s).closeCause(ctx); !errors.Is(err, session.EncryptionMismatch) || c.Stats().DialAttempts != 2 {
		t.Fatalf("resume after encryption mode changed: %v, stats %+v", err, c.Stats())
	}
}

func TestAnonymousOpenAndResume(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		key  ed25519.PrivateKey
	}{{"plaintext", nil}, {"AES-GCM", key}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			principals := make(chan server.Principal, 1)
			svc := startServiceWithOptions(t, tc.key, func(h *serviceHandler) {
				h.open = func(_ context.Context, _ session.Session, p server.Principal) { principals <- p }
			}, nil, tcp.New())
			d := &dialDriver{Driver: tcp.New()}
			opts := []Option{WithDriver(d), WithCredentials(func(context.Context) ([]byte, error) {
				t.Error("anonymous server requested credentials")
				return nil, session.AuthDenied
			})}
			if svc.pub != nil {
				opts = append(opts, WithServerPublicKey(svc.pub))
			}
			c, err := New(svc.endpoints["tcp"], BuiltinHandler{}, opts...)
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
	ep := svc.endpoints["tcp"]
	anonymous, err := New(ep, BuiltinHandler{})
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
	c, err := New(ep, o, WithDriver(d), WithCredentials(func(context.Context) ([]byte, error) {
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

func TestSharedHandlerKeepsPlayerContextAcrossResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	auth := server.WithAuthenticator(func(_ context.Context, credential []byte) (server.Principal, error) {
		return server.Principal{PlayerID: string(credential)}, nil
	})
	svc := startServiceWithOptions(t, nil, func(h *serviceHandler) {
		h.open = func(_ context.Context, s session.Session, p server.Principal) {
			s.SetContext(p)
		}
		h.onMessage = func(ctx context.Context, s session.Session, _ []byte) error {
			p, ok := s.Context().(server.Principal)
			if !ok {
				return errors.New("missing player context")
			}
			return s.Send(ctx, []byte(p.PlayerID))
		}
	}, []server.Option{auth}, tcp.New())

	first := &dialDriver{Driver: tcp.New()}
	players := make(map[string]*observedSession)
	for name, d := range map[string]*dialDriver{"alice": first, "bob": {Driver: tcp.New()}} {
		h := &observations{onOpen: func(_ context.Context, s session.Session) {
			if s.Context() != nil {
				t.Error("new client session already has application data")
			}
			s.SetContext(name)
		}}
		c, err := New(svc.endpoints["tcp"], h, WithDriver(d), WithCredentials(func(context.Context) ([]byte, error) {
			return []byte(name), nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(ctx)
		s, err := c.Connect(ctx)
		if err != nil {
			t.Fatal(err)
		}
		players[name] = h.get(s)
	}
	check := func() {
		t.Helper()
		for name, s := range players {
			if err := s.Send(ctx, nil); err != nil {
				t.Fatal(err)
			}
			reply, err := s.receive(ctx)
			if err != nil || string(reply) != name || s.Context() != name {
				t.Fatalf("player %s: server replied %q, client context %v, error %v", name, reply, s.Context(), err)
			}
		}
	}
	check()
	first.cut()
	waitTrace(t, ctx, "player resumed", func() bool { return svc.s.Stats().ResumeSuccesses == 1 })
	check()
	if n := svc.h.calls.Load(); n != 2 {
		t.Fatalf("OnOpen ran %d times for two players", n)
	}
}

func TestCloseDeliversQueuedMessages(t *testing.T) {
	for _, entry := range []string{"Session.Close", "Client.Close"} {
		t.Run(entry, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			closed := make(chan error, 1)
			var received [][]byte
			_, key, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			svc := startServiceWithOptions(t, key, func(h *serviceHandler) {
				h.open = func(context.Context, session.Session, server.Principal) { <-release }
				h.onMessage = func(_ context.Context, _ session.Session, payload []byte) error {
					received = append(received, payload)
					return nil
				}
				h.onClose = func(_ session.Session, cause error) { closed <- cause }
			}, nil, tcp.New())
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
			c, err := New(svc.endpoints["tcp"], o, tc.clientOpts...)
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
