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
var _ server.EventHandler = server.BuiltinHandler{}
var _ client.EventHandler = client.BuiltinHandler{}
var _ func(string, client.EventHandler, ...client.Option) (*client.Client, error) = client.New

func TestPublicContract(t *testing.T) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	listen := []string{"tcp://127.0.0.1:0", "ws://127.0.0.1:0/game"}
	serverHandler := server.BuiltinHandler{}
	clientHandler := client.BuiltinHandler{}
	authenticate := func(context.Context, []byte) (server.Principal, error) { return server.Principal{}, nil }
	s, err := server.New(listen, serverHandler, server.WithAuthenticator(authenticate), server.WithServerKey(key),
		server.WithDriver(tcp.New()),
		server.WithGracePeriod(time.Minute), server.WithLimits(server.DefaultLimits()), server.WithLogger(slog.Default()),
	)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "wss://localhost:7001/game"
	c, err := client.New(endpoint, clientHandler, client.WithServerPublicKey(key.PublicKey()),
		client.WithCredentials(func(context.Context) ([]byte, error) { return nil, nil }),
		client.WithReconnect(client.ReconnectPolicy{Initial: time.Millisecond, Maximum: time.Second, StableAfter: time.Minute}),
		client.WithLimits(session.DefaultLimits()), client.WithTLSConfig(&tls.Config{}),
		client.WithLogger(slog.Default()),
	)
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
	for _, invalid := range [][]string{nil, {}, {listen[0], ""}, {listen[0], "unavailable://localhost:80"}} {
		if _, err := server.New(invalid, serverHandler); err == nil {
			t.Errorf("server.New accepted endpoints %q", invalid)
		}
	}
	for _, invalid := range []string{"", "localhost:80", "tcp://localhost", "unavailable://localhost:80", endpoint + ",kcp://localhost:7002"} {
		if _, err := client.New(invalid, clientHandler); err == nil {
			t.Errorf("client.New accepted endpoint %q", invalid)
		}
	}
	for _, h := range []server.EventHandler{nil, (*server.BuiltinHandler)(nil)} {
		if _, err := server.New(listen, h); err == nil {
			t.Errorf("server.New accepted nil event handler %T", h)
		}
	}
	for _, h := range []client.EventHandler{nil, (*client.BuiltinHandler)(nil)} {
		if _, err := client.New(endpoint, h); err == nil {
			t.Errorf("client.New accepted nil event handler %T", h)
		}
	}
	if _, err := server.New(listen, serverHandler, server.WithAuthenticator(nil)); err == nil {
		t.Error("server.New accepted a nil authenticator")
	}
	p256, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []*ecdh.PrivateKey{nil, p256} {
		if _, err := server.New(listen, serverHandler, server.WithServerKey(invalid)); err == nil {
			t.Error("server.New accepted an invalid private key")
		}
	}
	for _, invalid := range []*ecdh.PublicKey{nil, p256.PublicKey()} {
		if _, err := client.New(endpoint, clientHandler, client.WithServerPublicKey(invalid)); err == nil {
			t.Error("client.New accepted an invalid public key")
		}
	}
	for _, opts := range [][]server.Option{
		{server.WithPlaintext(), server.WithServerKey(key)},
		{server.WithServerKey(key), server.WithPlaintext()},
	} {
		if _, err := server.New(listen, serverHandler, opts...); err == nil {
			t.Error("server.New accepted conflicting security modes")
		}
	}
	for _, opts := range [][]client.Option{
		{client.WithPlaintext(), client.WithServerPublicKey(key.PublicKey())},
		{client.WithServerPublicKey(key.PublicKey()), client.WithPlaintext()},
	} {
		if _, err := client.New(endpoint, clientHandler, opts...); err == nil {
			t.Error("client.New accepted conflicting security modes")
		}
	}
}
