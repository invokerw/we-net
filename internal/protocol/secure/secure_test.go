package secure

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"testing"

	"github.com/flynn/noise"
)

type vector struct {
	Protocol, Prologue, Plaintext string
	ServerPrivate                 string   `json:"server_private"`
	ServerPublic                  string   `json:"server_public"`
	ClientE                       string   `json:"client_ephemeral_private"`
	ServerE                       string   `json:"server_ephemeral_private"`
	ClientHello                   string   `json:"client_handshake"`
	ServerHello                   string   `json:"server_handshake"`
	ClientRecords                 []string `json:"client_records"`
	ServerRecords                 []string `json:"server_records"`
}

func fixture(t *testing.T, version string) vector {
	t.Helper()
	b, err := os.ReadFile("testdata/noise-nk-" + version + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var v vector
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type script struct {
	reads, writes [][]byte
	closed        bool
	writeErr      error
}

func (s *script) ReadRecord(ctx context.Context) ([]byte, error) {
	if s.closed {
		return nil, net.ErrClosed
	}
	if len(s.reads) == 0 {
		return nil, io.EOF
	}
	b := s.reads[0]
	s.reads = s.reads[1:]
	return b, ctx.Err()
}

func (s *script) WriteRecord(_ context.Context, b []byte) error {
	if s.closed {
		return net.ErrClosed
	}
	s.writes = append(s.writes, bytes.Clone(b))
	return s.writeErr
}

func (s *script) Close() error { s.closed = true; return nil }

func vectorSide(t *testing.T, v vector, initiator bool) (*Conn, *script) {
	t.Helper()
	cfg := noise.Config{Initiator: initiator}
	incoming, outgoing := v.ClientHello, v.ServerHello
	if initiator {
		cfg.PeerStatic = unhex(t, v.ServerPublic)
		cfg.Random = bytes.NewReader(unhex(t, v.ClientE))
		incoming, outgoing = outgoing, incoming
	} else {
		cfg.StaticKeypair = noise.DHKey{Private: unhex(t, v.ServerPrivate), Public: unhex(t, v.ServerPublic)}
		cfg.Random = bytes.NewReader(unhex(t, v.ServerE))
	}
	s := &script{reads: [][]byte{unhex(t, incoming)}}
	c, err := handshake(t.Context(), s, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.writes) != 1 || !bytes.Equal(s.writes[0], unhex(t, outgoing)) {
		t.Fatal("handshake vector mismatch")
	}
	return c, s
}

func TestNoiseInterop(t *testing.T) {
	v := fixture(t, "v2")
	if v.Prologue != prologue || v.Protocol != "Noise_NK_25519_ChaChaPoly_SHA256" {
		t.Fatal("vector protocol")
	}
	for _, init := range []bool{true, false} {
		c, s := vectorSide(t, v, init)
		out, in := v.ServerRecords, v.ClientRecords
		if init {
			out, in = in, out
		}
		for n := range 2 {
			if err := c.WriteRecord(t.Context(), unhex(t, v.Plaintext)); err != nil || !bytes.Equal(s.writes[n+1], unhex(t, out[n])) {
				t.Fatalf("write nonce %d: %v", n, err)
			}
			s.reads = append(s.reads, unhex(t, in[n]))
			b, err := c.ReadRecord(t.Context())
			if err != nil || !bytes.Equal(b, unhex(t, v.Plaintext)) {
				t.Fatalf("read nonce %d: %v", n, err)
			}
		}
	}
}

func TestTerminalRecordFailures(t *testing.T) {
	v := fixture(t, "v2")
	for _, name := range []string{"modified", "skipped", "replayed", "short", "write failure", "counter limit", "read counter limit"} {
		t.Run(name, func(t *testing.T) {
			c, s := vectorSide(t, v, true)
			var err error
			var want error = ErrAuthentication
			switch name {
			case "write failure":
				s.writeErr = context.Canceled
				want = context.Canceled
				err = c.WriteRecord(t.Context(), []byte{1})
				if c.tx.Nonce() != 1 {
					t.Fatal("missing consumed nonce")
				}
			case "counter limit":
				c.tx.SetNonce(noise.MaxNonce - 1)
				want = ErrRekey
				err = c.WriteRecord(t.Context(), []byte{1})
			case "read counter limit":
				c.rx.SetNonce(noise.MaxNonce - 1)
				want = ErrRekey
				_, err = c.ReadRecord(t.Context())
			default:
				b := unhex(t, v.ServerRecords[0])
				switch name {
				case "modified":
					b[0] ^= 1
				case "skipped":
					b = unhex(t, v.ServerRecords[1])
				case "short":
					b = b[:1]
				case "replayed":
					s.reads = append(s.reads, b)
					if _, err := c.ReadRecord(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				s.reads = append(s.reads, b)
				var p []byte
				p, err = c.ReadRecord(t.Context())
				if p != nil {
					t.Fatal("unauthenticated plaintext returned")
				}
			}
			if !errors.Is(err, want) || !s.closed {
				t.Fatalf("terminal error = %v, closed=%t", err, s.closed)
			}
			if err := c.WriteRecord(t.Context(), []byte{1}); !errors.Is(err, net.ErrClosed) {
				t.Fatal("binding survived failure")
			}
		})
	}
}

func TestHandshakeRejectsInvalidInput(t *testing.T) {
	v := fixture(t, "v2")
	key, err := ecdh.X25519().NewPrivateKey(unhex(t, v.ServerPrivate))
	if err != nil {
		t.Fatal(err)
	}
	for _, hello := range [][]byte{nil, append(unhex(t, v.ClientHello), 0), make([]byte, 48)} {
		s := &script{reads: [][]byte{hello}}
		if c, err := Server(t.Context(), s, key, true); c != nil || !errors.Is(err, ErrHandshake) || !s.closed {
			t.Fatalf("invalid handshake: %v", err)
		}
	}
	wrong, err := ecdh.X25519().NewPrivateKey(unhex(t, v.ServerE))
	if err != nil {
		t.Fatal(err)
	}
	s := &script{reads: [][]byte{unhex(t, v.ClientHello)}}
	if _, err := Server(t.Context(), s, wrong, true); !errors.Is(err, ErrHandshake) {
		t.Fatalf("wrong identity: %v", err)
	}
	legacy := fixture(t, "v1")
	s = &script{reads: [][]byte{unhex(t, legacy.ClientHello)}}
	if _, err := Server(t.Context(), s, key, true); !errors.Is(err, ErrHandshake) || !s.closed {
		t.Fatalf("accepted v1 client handshake: %v", err)
	}
	cfg := noise.Config{Initiator: true, PeerStatic: key.PublicKey().Bytes(), Random: bytes.NewReader(unhex(t, legacy.ClientE))}
	s = &script{reads: [][]byte{unhex(t, legacy.ServerHello)}}
	if _, err := handshake(t.Context(), s, cfg, true); !errors.Is(err, ErrHandshake) || !s.closed {
		t.Fatalf("accepted v1 server handshake: %v", err)
	}
}

func TestToken(t *testing.T) {
	a, da := NewToken()
	b, _ := NewToken()
	if !da.Matches(a) || da.Matches(b) || bytes.Equal(da[:], a[:]) {
		t.Fatal("token digest validation")
	}
}
