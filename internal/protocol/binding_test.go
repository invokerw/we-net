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
			open := wire.NewOpenPacket()
			if err = cb.WritePacket(ctx, open); err != nil {
				t.Fatal(err)
			}
			frame, err := open.Encode()
			if err != nil {
				t.Fatal(err)
			}
			writes := first.writes
			if scheme == "kcp" {
				if len(writes) == 0 || len(writes[0]) != 576 || !bytes.HasPrefix(writes[0], []byte{'W', 'N', 11, 4}) {
					t.Fatal("missing KCP START")
				}
				writes = writes[1:]
			}
			if key == nil {
				if len(first.hello) != 50 || len(writes) != 1 || !bytes.Equal(writes[0], frame) {
					t.Fatal("expected only a plaintext OPEN")
				}
			} else if len(first.hello) != 568 || len(writes) != 2 || len(writes[0]) != 388 || !bytes.HasPrefix(writes[0], []byte{'W', 'N', 11, 2}) || len(writes[1]) != len(frame)+16 || bytes.Contains(writes[1], frame) {
				t.Fatal("expected KEY_REQ followed by encrypted OPEN")
			}
			offer, err := sb.ReadCandidate(ctx, wire.Open, wire.Resume)
			if err != nil || !reflect.DeepEqual(open, offer) {
				t.Fatal("OPEN", err)
			}
			ok := wire.NewOpenOKPacket(session.ID{15: 1}, [32]byte{31: 1})
			if err = sb.WritePacket(ctx, ok); err != nil {
				t.Fatal(err)
			}
			reply, err := cb.ReadCandidate(ctx, wire.OpenOK, wire.Reject)
			if err != nil {
				t.Fatal(err)
			}
			clientData, err := cb.Offer.DataCodec()
			if err != nil {
				t.Fatal(err)
			}
			serverData, err := sb.Offer.DataCodec()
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
			sid, token := reply.Credentials()
			exchange(t, ctx, cb, sb, wire.NewResumePacket(sid, token, 3, 3, 3))
			exchange(t, ctx, sb, cb, wire.NewResumeOKPacket(2, 3, 3, 3))
			ready(t, ctx, cb, sb, 2, 3)
			transfer(t, ctx, cb, sb, clientData, serverData, 4)
			if err := cb.WritePacket(ctx, wire.NewReadyPacket(1, 0)); err != nil {
				t.Fatal(err)
			}
			if f, err := sb.ReadActive(ctx, serverData); !errors.Is(err, wire.ErrInvalidFrame) || f.Ack != 0 {
				t.Fatal("candidate in active state", err)
			}
			if err := sb.WritePacket(ctx, wire.NewPingPacket(1, 10)); err != nil {
				t.Fatal(err)
			}
			if f, err := cb.ReadCandidate(ctx, wire.ReadyOK); !errors.Is(err, wire.ErrInvalidFrame) || f.Ack != 0 {
				t.Fatal("active frame in handshake", err)
			}
			// 即使 KCP 没有 FIN，CLOSE 帧也能传递会话最终关闭的原因。
			if err := sb.WritePacket(ctx, wire.NewClosePacket(session.ProtocolError, 6)); err != nil {
				t.Fatal(err)
			}
			terminal, err := cb.ReadActive(ctx, clientData)
			if err != nil || terminal.MsgID != wire.Close || terminal.Reason() != session.ProtocolError || terminal.Ack != 6 {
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
		b, err := protocol.ServerBinding(ctx, l, cd.Scheme(), pool, secure.Hello{Compression: 1, MaxPlain: 8192})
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

func exchange(t *testing.T, ctx context.Context, from, to *protocol.Binding, f wire.Packet) {
	t.Helper()
	if err := from.WritePacket(ctx, f); err != nil {
		t.Fatal(err)
	}
	got, err := to.ReadCandidate(ctx, f.MsgID)
	if err != nil || !reflect.DeepEqual(got, f) {
		t.Fatalf("control %x: %v", f.MsgID, err)
	}
}

func ready(t *testing.T, ctx context.Context, c, s *protocol.Binding, epoch, ack uint64) {
	t.Helper()
	exchange(t, ctx, c, s, wire.NewReadyPacket(epoch, ack))
	exchange(t, ctx, s, c, wire.NewReadyOKPacket(epoch, ack))
}

func transfer(t *testing.T, ctx context.Context, cb, sb *protocol.Binding, clientData, serverData *wire.DataCodec, firstSeq uint64) {
	t.Helper()
	for _, dir := range []struct {
		from, to *protocol.Binding
		tx, rx   *wire.DataCodec
		max      int
	}{{cb, sb, clientData, serverData, 8192}, {sb, cb, serverData, clientData, 8192}} {
		for i, msg := range [][]byte{nil, bytes.Repeat([]byte{'a'}, dir.max), bytes.Repeat([]byte{'b'}, dir.max)} {
			seq := firstSeq + uint64(i)
			data, err := dir.tx.NewDataPacket(seq, firstSeq-1, msg)
			if err != nil {
				t.Fatal(err)
			}
			if err = dir.from.WritePacket(ctx, data); err != nil {
				t.Fatal(err)
			}
			got, err := dir.to.ReadActive(ctx, dir.rx)
			if err != nil || got.Ack != firstSeq-1 || got.Seq != seq || !bytes.Equal(got.Payload, msg) {
				t.Fatalf("DATA %d: %v", seq, err)
			}
		}
		if _, err := dir.tx.NewDataPacket(1, 0, make([]byte, dir.max+1)); !errors.Is(err, session.ErrTooLarge) {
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

func TestResumeKeepsServerParameters(t *testing.T) {
	original := protocol.Offer{Hello: secure.Hello{Compression: 0, MaxPlain: 1024, GraceMS: 5000}}
	extended := original
	extended.Compression = 1
	if err := original.CheckResume(extended); !errors.Is(err, session.Incompatible) {
		t.Fatalf("unexpected compression change: %v", err)
	}
	if err := extended.CheckResume(original); !errors.Is(err, session.Incompatible) {
		t.Fatal("lost LZ4 support", err)
	}
	changed := original
	changed.GraceMS++
	if err := original.CheckResume(changed); !errors.Is(err, session.Incompatible) {
		t.Fatal("changed grace period", err)
	}
	changed = original
	changed.MaxPlain--
	if err := original.CheckResume(changed); !errors.Is(err, session.Incompatible) {
		t.Fatal("changed receive limit", err)
	}
}
