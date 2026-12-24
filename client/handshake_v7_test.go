package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
	"github.com/invokerw/we-net/transport/ws"
)

func TestOpenRejectsInvalidReply(t *testing.T) {
	for _, field := range []string{"legacy fields", "truncated", "epoch", "READY_OK epoch"} {
		t.Run(field, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			local, remote := pair()
			defer remote.Close()
			d := scriptDriver{tcp.New(), func(context.Context, string) (transport.Link, error) { return local, nil }}
			c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(d))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			done := make(chan error, 1)
			go func() { _, err := c.Connect(ctx); done <- err }()
			h := secure.Hello{MaxPlain: 1024, GraceMS: 1000, Compression: 1}
			b, err := protocol.ServerBinding(ctx, remote, "tcp", nil, h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = b.ReadCandidate(ctx, wire.Open); err != nil {
				t.Fatal(err)
			}
			reply, err := wire.NewOpenOKPacket(session.ID{}, [32]byte{}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			switch field {
			case "legacy fields":
				reply = append(reply, 1, 0, 0, 4, 0, 0, 0, 3, 232)
			case "truncated":
				reply = reply[:len(reply)-1]
			case "epoch":
				reply[wire.HeaderSize+7] = 2
			case "READY_OK epoch":
				if err := remote.WriteRecord(ctx, reply); err != nil {
					t.Fatal(err)
				}
				ready, err := b.ReadCandidate(ctx, wire.Ready)
				if err != nil || ready.Epoch() != 1 || ready.Ack != 0 {
					t.Fatal(ready, err)
				}
				// 帧本身合法，但恢复代次不能用于首次绑定。
				reply, err = wire.NewReadyOKPacket(2, 0).Encode()
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := remote.WriteRecord(ctx, reply); err != nil {
				t.Fatal(err)
			}
			err = <-done
			if st := c.Stats(); !errors.Is(err, session.ProtocolError) || st.DialAttempts != 1 || st.ResumeAttempts != 0 {
				t.Fatal("accepted or retried invalid OPEN handshake", err, st)
			}
		})
	}
}

func TestRecoveryRejectsDowngradeBeforeResume(t *testing.T) {
	encrypted := startService(t, tcp.New())
	plain := startServiceWithOptions(t, nil, nil, nil, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var redirect atomic.Bool
	d := &dialDriver{Driver: scriptDriver{tcp.New(), func(ctx context.Context, ep string) (transport.Link, error) {
		if redirect.Load() {
			ep = plain.endpoints["tcp"]
		}
		return tcp.New().Dial(ctx, ep)
	}}}
	c, _, o := newPeer(t, encrypted, d)
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	redirect.Store(true)
	d.cut()
	if cause := o.get(s).closeCause(ctx); !errors.Is(cause, session.EncryptionMismatch) || plain.s.Stats().ResumeAttempts != 0 || c.Stats().ResumeAttempts != 0 {
		t.Fatalf("cause %v, peer attempts %d", cause, plain.s.Stats().ResumeAttempts)
	}
}

func TestServerEncryptionIdentity(t *testing.T) {
	identity := func(opts ...server.Option) ed25519.PublicKey {
		t.Helper()
		svc := startServiceWithOptions(t, nil, nil, opts, tcp.New())
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		link, err := tcp.New().Dial(ctx, svc.endpoints["tcp"])
		if err != nil {
			t.Fatal(err)
		}
		var policy secure.ClientPolicy
		b, err := protocol.ClientBinding(ctx, link, "tcp", &policy)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		if !b.Encrypted || len(policy.Pinned) != ed25519.PublicKeySize {
			t.Fatal("expected a signed encryption offer")
		}
		return policy.Pinned
	}
	enable := server.WithEncryption(true)
	if identity(enable).Equal(identity(enable)) {
		t.Fatal("servers sharing an option reused the generated identity")
	}
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	fixed := server.WithServerKey(key)
	if !pub.Equal(identity(enable, fixed)) || !pub.Equal(identity(fixed, enable)) {
		t.Fatal("WithEncryption replaced the configured identity")
	}
}

func TestGatewayIdentityAcrossSessions(t *testing.T) {
	first, replacement := startService(t, tcp.New()), startService(t, tcp.New())
	for _, mode := range []string{"auto", "strict"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var redirect atomic.Bool
			d := &dialDriver{Driver: scriptDriver{tcp.New(), func(ctx context.Context, ep string) (transport.Link, error) {
				if redirect.Load() {
					ep = replacement.endpoints["tcp"]
				}
				return tcp.New().Dial(ctx, ep)
			}}}
			var opts []Option
			if mode == "strict" {
				opts = append(opts, WithServerPublicKey(first.pub))
			}
			c, _, observed := newPeer(t, first, d, opts...)
			old, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			redirect.Store(true)
			d.cut()
			if cause := observed.get(old).closeCause(ctx); !errors.Is(cause, session.EncryptionMismatch) || replacement.s.Stats().ResumeAttempts != 0 {
				t.Fatal("changed gateway on resume", cause)
			}
			// 只有显式创建新会话，客户端才能接受新的签名身份。
			fresh, err := c.Connect(ctx)
			if mode == "strict" {
				if !errors.Is(err, session.EncryptionMismatch) {
					t.Fatal("configured key lost on new session", err)
				}
				return
			}
			if err != nil || fresh.ID() == old.ID() {
				t.Fatal("new session retained old identity", err)
			}
			exchange(t, ctx, fresh, receiveSession(t, ctx, replacement.h), 1)
		})
	}
}

// 破坏密钥轮换后首个 DATA 帧的认证标签。该帧不能交给业务处理器。
// 重试时必须更换链路，按原序号补发这条消息。
type dataProbe struct {
	transport.Link
	records chan []byte
	corrupt bool
}

func (l dataProbe) WriteRecord(ctx context.Context, b []byte) error {
	if len(b) == wire.HeaderSize+96+16 {
		select {
		case l.records <- bytes.Clone(b):
		default:
		}
		if l.corrupt {
			b = bytes.Clone(b)
			b[len(b)-1] ^= 1
		}
	}
	return l.Link.WriteRecord(ctx, b)
}

func TestRekeyAndReplayAfterInvalidTag(t *testing.T) {
	svc := startServiceWithOptions(t, nil, nil, []server.Option{
		server.WithEncryption(true), server.WithRSAKeyPoolSize(2),
	}, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	first, second := make(chan []byte, 1), make(chan []byte, 1)
	d := &dialDriver{Driver: tcp.New(), wrap: func(n int, l transport.Link) transport.Link {
		if n == 1 {
			return dataProbe{l, first, true}
		}
		return dataProbe{l, second, false}
	}}
	c, events, _ := newPeer(t, svc, d)
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peer := receiveSession(t, ctx, svc.h)
	waitEvent(t, ctx, events, "OnOpen")
	if err := svc.s.RotateRSAKeys(); err != nil {
		t.Fatal(err)
	}
	exchange(t, ctx, s, peer, 1)
	waitEvent(t, ctx, events, "OnDisconnect")
	waitEvent(t, ctx, events, "OnReconnect")
	waitEvent(t, ctx, events, "OnResumeComplete")
	if len(first) != 1 || len(second) != 1 || bytes.Equal(<-first, <-second) {
		t.Fatal("expected two distinct encrypted copies")
	}
	if st := c.Stats(); st.ResumeSuccesses != 1 || st.Retransmits != 1 || svc.h.calls.Load() != 1 || s.ID() != peer.ID() {
		t.Fatal(st)
	}
	exchange(t, ctx, s, peer, 2)
}

func TestWSSSessionResumesOverPlainTCP(t *testing.T) {
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	roots := x509.NewCertPool()
	roots.AddCert(cert.Certificate())
	wss := ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: cert.TLS.Certificates}))
	svc := startServiceWithOptions(t, nil, nil, nil, wss, tcp.New())
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	tlsOption := WithTLSConfig(&tls.Config{RootCAs: roots})
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	strict, err := New(svc.endpoints["wss"], BuiltinHandler{}, tlsOption, WithTrustedWSS(), WithServerPublicKey(pub))
	if err != nil {
		t.Fatal(err)
	}
	defer strict.Close(ctx)
	if _, err := strict.Connect(ctx); !errors.Is(err, session.EncryptionMismatch) {
		t.Fatal("verified TLS bypassed strict mode", err)
	}
	// 分别执行 WSS 的 OPEN 和 TCP 的 RESUME，共用同一个逻辑会话，避免自动重拨原地址。
	observed := &observations{events: make(chan string, 8)}
	first, err := New(svc.endpoints["wss"], observed, tlsOption)
	if err != nil {
		t.Fatal(err)
	}
	next, err := New(svc.endpoints["tcp"], observed)
	if err != nil {
		t.Fatal(err)
	}
	l := new(logicalSession)
	if err := first.attempt(ctx, l); err != nil {
		t.Fatal(err)
	}
	defer l.engine.Close(ctx)
	s := l.engine.Session()
	id := s.ID()
	go l.events.Run(s, observed)
	peer := receiveSession(t, ctx, svc.h)
	waitEvent(t, ctx, observed.events, "OnOpen")
	exchange(t, ctx, s, peer, 1)
	exchange(t, ctx, peer, observed.get(s), 1)

	l.engine.Detach()
	waitEvent(t, ctx, observed.events, "OnDisconnect")
	if err := next.attempt(ctx, l); err != nil {
		t.Fatal(err)
	}
	waitEvent(t, ctx, observed.events, "OnReconnect")
	waitEvent(t, ctx, observed.events, "OnResumeComplete")
	if l.engine.Session() != s || s.ID() != id || peer.ID() != id || svc.h.calls.Load() != 1 {
		t.Fatal("TCP resume replaced the original session")
	}
	exchange(t, ctx, s, peer, 2)
	exchange(t, ctx, peer, observed.get(s), 2)
}

func TestChangedHelloBeforeResumeToken(t *testing.T) {
	original := secure.Hello{MaxPlain: 8192, GraceMS: 120000}
	for _, field := range []string{"compression", "maxPlain", "grace"} {
		t.Run(field, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			local, remote := pair()
			defer remote.Close()
			d := scriptDriver{tcp.New(), func(context.Context, string) (transport.Link, error) { return local, nil }}
			c, err := New("tcp://test:1", BuiltinHandler{}, WithDriver(d))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			l := &logicalSession{offer: protocol.Offer{Hello: original}}
			codec, err := l.offer.DataCodec()
			if err != nil {
				t.Fatal(err)
			}
			l.engine, err = protocol.NewEngine(session.ID{1}, session.DefaultLimits(), codec)
			if err != nil {
				t.Fatal(err)
			}
			defer l.engine.Close(ctx)
			l.engine.Detach()
			before := l.engine.Status().Offline
			next := original
			switch field {
			case "compression":
				next.Compression = 1
			case "maxPlain":
				next.MaxPlain--
			case "grace":
				next.GraceMS++
			}
			done := make(chan error, 1)
			go func() { done <- c.attempt(ctx, l) }()
			if _, err := protocol.ServerBinding(ctx, remote, "tcp", nil, next); err != nil {
				t.Fatal(err)
			}
			if _, err := remote.ReadRecord(ctx); err == nil {
				t.Fatal("sent a token on incompatible link")
			}
			if err := <-done; !errors.Is(err, session.Incompatible) || c.Stats().ResumeAttempts != 0 || !before.Equal(l.engine.Status().Offline) {
				t.Fatal(err, c.Stats())
			}
		})
	}
}
