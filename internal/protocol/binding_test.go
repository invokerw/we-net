package protocol_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

func TestEncryptedBindings(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	testBindings(t, key)
}

func TestPlaintextBindings(t *testing.T) {
	testBindings(t, nil)
}

func testBindings(t *testing.T, key ed25519.PrivateKey) {
	t.Helper()
	tlsFixture := httptest.NewTLSServer(nil)
	defer tlsFixture.Close()
	servers, err := drivers.NewRegistry(ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: tlsFixture.TLS.Certificates})))
	if err != nil {
		t.Fatal(err)
	}
	clients, err := drivers.NewRegistry(ws.NewTLS(ws.WithHTTPClient(tlsFixture.Client())))
	if err != nil {
		t.Fatal(err)
	}
	var pool *secure.KeyPool
	if key != nil {
		pool, err = secure.NewKeyPool(key, 1)
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, scheme := range []string{"tcp", "ws", "wss", "kcp"} {
		t.Run(scheme, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			path := ""
			if scheme == "ws" || scheme == "wss" {
				path = "/game"
			}
			prefix := scheme + "://"
			listen := prefix + "127.0.0.1:0" + path
			sd, err := servers.Lookup(listen)
			if err != nil {
				t.Fatal(err)
			}
			ln, err := sd.Listen(ctx, listen)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			ep := prefix + ln.Addr().String() + path
			if scheme == "wss" {
				if untrusted, err := ws.NewTLS().Dial(ctx, ep); err == nil {
					untrusted.Close()
					t.Fatal("untrusted certificate accepted")
				}
			}
			cb, sb, first := connect(t, ctx, clients, ln, ep, key, pool)
			open := wire.Control{Kind: wire.Open, Mask: wire.AllowNone | wire.AllowLZ4, MaxPlain: 60 * 1024, Credential: []byte("test-player")}
			if err = cb.WriteControl(ctx, open); err != nil {
				t.Fatal(err)
			}
			frame, err := open.AppendFrame(nil)
			if err != nil {
				t.Fatal(err)
			}
			writes := first.writes
			if scheme == "kcp" {
				if len(writes) == 0 || len(writes[0]) != 576 || !bytes.HasPrefix(writes[0], []byte{'W', 'N', 3, 4}) {
					t.Fatal("missing KCP START")
				}
				writes = writes[1:]
			}
			if key == nil {
				if len(first.hello) != 51 || len(writes) != 1 || !bytes.Equal(writes[0], frame) {
					t.Fatal("expected only a plaintext OPEN")
				}
			} else if len(first.hello) != 569 || len(writes) != 2 || len(writes[0]) != 388 || !bytes.HasPrefix(writes[0], []byte{'W', 'N', 3, 2}) || len(writes[1]) != len(frame)+16 || bytes.Contains(writes[1], open.Credential) {
				t.Fatal("expected KEY_REQ followed by encrypted OPEN")
			}
			offer, err := sb.ReadCandidate(ctx, wire.Open, wire.Resume)
			if err != nil || !bytes.Equal(open.Credential, offer.Credential) {
				t.Fatal("OPEN", err)
			}
			compression, err := wire.SelectCompression(offer.Mask, wire.AllowNone|wire.AllowLZ4)
			if err != nil {
				t.Fatal(err)
			}
			ok := wire.Control{Kind: wire.OpenOK, Epoch: 1, SID: session.ID{15: 1}, Token: [32]byte{31: 1}, MaxPlain: 8 * 1024, Compression: compression}
			if err = sb.WriteControl(ctx, ok); err != nil {
				t.Fatal(err)
			}
			reply, err := cb.ReadCandidate(ctx, wire.OpenOK, wire.Reject)
			if err != nil {
				t.Fatal(err)
			}
			clientData, err := wire.NegotiatedData(open, reply, true)
			if err != nil {
				t.Fatal(err)
			}
			serverData, err := wire.NegotiatedData(offer, ok, false)
			if err != nil {
				t.Fatal(err)
			}
			ready(t, ctx, cb, sb, 1, 0)
			transfer(t, ctx, cb, sb, clientData, serverData, 1)
			cb.Close()
			sb.Close()
			cb, sb, second := connect(t, ctx, clients, ln, ep, key, pool)
			if bytes.Equal(first.hello[15:47], second.hello[15:47]) {
				t.Fatal("fresh link reused serverRandom")
			}
			exchange(t, ctx, cb, sb, wire.Control{Kind: wire.Resume, SID: reply.SID, Token: reply.Token, Ack: 3, TxAck: 3, TxTried: 3})
			exchange(t, ctx, sb, cb, wire.Control{Kind: wire.ResumeOK, Epoch: 2, Ack: 3, TxAck: 3, TxTried: 3})
			ready(t, ctx, cb, sb, 2, 3)
			transfer(t, ctx, cb, sb, clientData, serverData, 4)
			if err := cb.WriteControl(ctx, wire.Control{Kind: wire.Ready, Epoch: 1}); err != nil {
				t.Fatal(err)
			}
			if f, err := sb.ReadActive(ctx, serverData); !errors.Is(err, wire.ErrInvalidFrame) || f.Control.Ack != 0 {
				t.Fatal("candidate in active state", err)
			}
			if err := sb.WriteControl(ctx, wire.Control{Kind: wire.ACK, Ack: 10}); err != nil {
				t.Fatal(err)
			}
			if f, err := cb.ReadCandidate(ctx, wire.ReadyOK); !errors.Is(err, wire.ErrInvalidFrame) || f.Ack != 0 {
				t.Fatal("active frame in handshake", err)
			}
			// CLOSE carries the terminal reason even on KCP, which has no FIN.
			if err := sb.WriteControl(ctx, wire.Control{Kind: wire.Close, Reason: session.ProtocolError, Ack: 6}); err != nil {
				t.Fatal(err)
			}
			terminal, err := cb.ReadActive(ctx, clientData)
			if err != nil || terminal.Control.Kind != wire.Close || terminal.Control.Reason != session.ProtocolError || terminal.Control.Ack != 6 {
				t.Fatal("terminal control", err)
			}
		})
	}
}

func connect(t *testing.T, ctx context.Context, clients *transport.Registry, ln transport.Listener, ep string, key ed25519.PrivateKey, pool *secure.KeyPool) (*protocol.Binding, *protocol.Binding, *handshakeRecorder) {
	t.Helper()
	type accepted struct {
		b   *protocol.Binding
		err error
	}
	cd, err := clients.Lookup(ep)
	if err != nil {
		t.Fatal(err)
	}
	server := make(chan accepted, 1)
	go func() {
		l, err := ln.Accept(ctx)
		if err != nil {
			server <- accepted{err: err}
			return
		}
		b, err := protocol.ServerBinding(ctx, l, cd.Scheme(), pool, secure.Hello{CompressionMask: 3, MaxPlain: 8192, RequestsCredentials: true})
		server <- accepted{b, err}
	}()
	l, err := cd.Dial(ctx, ep)
	if err != nil {
		t.Fatal(err)
	}
	observed := &handshakeRecorder{Link: l}
	var pinned ed25519.PublicKey
	if key != nil {
		pinned = key.Public().(ed25519.PublicKey)
	}
	cb, err := protocol.ClientBinding(ctx, observed, cd.Scheme(), &secure.ClientPolicy{Pinned: pinned})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cb.Close() })
	s := <-server
	if s.err != nil {
		t.Fatal(s.err)
	}
	sb := s.b
	t.Cleanup(func() { sb.Close() })
	return cb, sb, observed
}

func exchange(t *testing.T, ctx context.Context, from, to *protocol.Binding, f wire.Control) {
	t.Helper()
	if err := from.WriteControl(ctx, f); err != nil {
		t.Fatal(err)
	}
	got, err := to.ReadCandidate(ctx, f.Kind)
	if err != nil || !reflect.DeepEqual(got, f) {
		t.Fatalf("control %x: %v", f.Kind, err)
	}
}

func ready(t *testing.T, ctx context.Context, c, s *protocol.Binding, epoch, ack uint64) {
	t.Helper()
	exchange(t, ctx, c, s, wire.Control{Kind: wire.Ready, Epoch: epoch, Ack: ack})
	exchange(t, ctx, s, c, wire.Control{Kind: wire.ReadyOK, Epoch: epoch, Ack: ack})
}

func transfer(t *testing.T, ctx context.Context, cb, sb *protocol.Binding, clientData, serverData *wire.DataCodec, firstSeq uint64) {
	t.Helper()
	for _, dir := range []struct {
		from, to *protocol.Binding
		tx, rx   *wire.DataCodec
		max      int
	}{{cb, sb, clientData, serverData, 8192}, {sb, cb, serverData, clientData, 61440}} {
		for i, msg := range [][]byte{nil, bytes.Repeat([]byte{'a'}, dir.max), bytes.Repeat([]byte{'b'}, dir.max)} {
			seq := firstSeq + uint64(i)
			data, err := dir.tx.Prepare(msg)
			if err != nil {
				t.Fatal(err)
			}
			if err = dir.from.WriteData(ctx, data, seq, firstSeq-1); err != nil {
				t.Fatal(err)
			}
			got, err := dir.to.ReadActive(ctx, dir.rx)
			if err != nil || got.Control.Ack != firstSeq-1 || got.Message.Seq != seq || !bytes.Equal(got.Message.Payload, msg) {
				t.Fatalf("DATA %d: %v", seq, err)
			}
		}
		if _, err := dir.tx.Prepare(make([]byte, dir.max+1)); !errors.Is(err, session.ErrTooLarge) {
			t.Fatal("send limit", err)
		}
	}
}

type handshakeRecorder struct {
	transport.Link
	hello  []byte
	writes [][]byte
}

func (r *handshakeRecorder) ReadRecord(ctx context.Context) ([]byte, error) {
	p, err := r.Link.ReadRecord(ctx)
	if r.hello == nil {
		r.hello = bytes.Clone(p)
	}
	return p, err
}

func (r *handshakeRecorder) WriteRecord(ctx context.Context, p []byte) error {
	if len(r.writes) < 3 {
		r.writes = append(r.writes, bytes.Clone(p))
	}
	return r.Link.WriteRecord(ctx, p)
}

func TestResumeKeepsNegotiatedParameters(t *testing.T) {
	original := protocol.Offer{Hello: secure.Hello{CompressionMask: 1, MaxPlain: 1024, GraceMS: 5000}}
	extended := original
	extended.CompressionMask = 3
	if err := original.CheckResume(extended, wire.None); err != nil {
		t.Fatalf("new LZ4 support should allow the old uncompressed codec: %v", err)
	}
	if err := extended.CheckResume(original, wire.LZ4); !errors.Is(err, session.Incompatible) {
		t.Fatal("lost LZ4 support", err)
	}
	changed := original
	changed.GraceMS++
	if err := original.CheckResume(changed, wire.None); !errors.Is(err, session.Incompatible) {
		t.Fatal("changed grace period", err)
	}
	changed = original
	changed.MaxPlain--
	if err := original.CheckResume(changed, wire.None); !errors.Is(err, session.Incompatible) {
		t.Fatal("changed receive limit", err)
	}
}
