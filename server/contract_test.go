package server_test

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport/tcp"
)

// These consumer-side assertions pin the section 8 method signatures independently of implementations.
var _ interface {
	Serve(context.Context) error
	Shutdown(context.Context) error
	Stats() server.Stats
} = (*server.Server)(nil)
var _ interface {
	Connect(context.Context) (session.Session, error)
	Close(context.Context) error
	Stats() client.Stats
} = (*client.Client)(nil)
var _ server.Handler = server.BuiltinHandler{}

func TestPublicContract(t *testing.T) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s, err := server.New(server.WithListen("tcp://127.0.0.1:0", "ws://127.0.0.1:0/game"), server.WithDriver(tcp.New()), server.WithHandler(server.BuiltinHandler{}), server.WithAuthenticator(func(context.Context, []byte) (server.Principal, error) { return server.Principal{}, nil }), server.WithServerKey(key), server.WithGracePeriod(time.Minute), server.WithLimits(server.DefaultLimits()), server.WithLogger(slog.Default()))
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.WithEndpoints("wss://localhost:7001/game", "kcp://localhost:7002"), client.WithServerPublicKey(key.PublicKey()), client.WithCredentials(func(context.Context) ([]byte, error) { return nil, nil }), client.WithReconnect(client.ReconnectPolicy{Initial: time.Millisecond, Maximum: time.Second, StableAfter: time.Minute}), client.WithLimits(session.DefaultLimits()), client.WithTLSConfig(&tls.Config{}), client.WithStateHandler(func(session.Session, session.State, session.State, error) {}), client.WithLogger(slog.Default()))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatal("closed server", err)
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Connect(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatal("closed client", err)
	}
	if _, err := server.New(server.WithListen("unavailable://localhost:80")); err == nil {
		t.Fatal("accepted unknown listener")
	}
	if _, err := client.New(client.WithServerPublicKey(nil)); err == nil {
		t.Fatal("accepted missing public key")
	}
}
