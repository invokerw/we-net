package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport/ws"
)

// 混合监听时，只有 KCP 应等待客户端发 START。WSS 的 TLS 与记录加密分别配置。
func TestHandshakeOnAllTransports(t *testing.T) {
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	schemes := []string{"tcp", "ws", "wss", "kcp"}
	var endpoints []string
	for _, scheme := range schemes {
		endpoints = append(endpoints, scheme+"://127.0.0.1:0")
	}
	limits := DefaultLimits()
	limits.MaxPlain = 2048
	for _, mode := range []string{"plain", "encrypted"} {
		t.Run(mode, func(t *testing.T) {
			serverOpts := []Option{
				WithLimits(limits), WithCompression(true),
				WithDriver(ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: cert.TLS.Certificates}))),
				WithCallbacks(ServerCallbacks{
					OnMessage: func(s session.Session, id uint16, payload []byte) {
						if err := s.Send(id, payload); err != nil {
							t.Error(err)
						}
					},
				}),
			}
			clientOpts := []client.Option{client.WithDriver(ws.NewTLS(ws.WithHTTPClient(cert.Client())))}
			if mode == "encrypted" {
				public, private, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				serverOpts = append(serverOpts, WithServerKey(private))
				clientOpts = append(clientOpts, client.WithServerPublicKey(public))
			}
			srv, err := New(endpoints, serverOpts...)
			if err != nil {
				t.Fatal(err)
			}
			if err := srv.Start(); err != nil {
				t.Fatal(err)
			}
			defer srv.Shutdown(context.Background())
			for i, addr := range srv.ListenAddrs() {
				t.Run(schemes[i], func(t *testing.T) {
					checkHandshakeEcho(t, schemes[i]+"://"+addr, limits.MaxPlain, clientOpts...)
				})
			}
		})
	}
}

func checkHandshakeEcho(t *testing.T, endpoint string, maxPlain int, opts ...client.Option) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	replies := make(chan message, 1)
	opts = append(opts, client.WithCallbacks(client.ClientCallbacks{
		OnMessage: func(_ session.Session, id uint16, payload []byte) { replies <- message{id, payload} },
	}))
	c, err := client.New(endpoint, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	s, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(1, make([]byte, maxPlain+1)); !errors.Is(err, session.ErrTooLarge) {
		t.Fatal("client ignored ServerHello.max_plain_bytes", err)
	}
	for _, want := range []message{{0, nil}, {0x1234, []byte{0xff, 0}}, {65535, bytes.Repeat([]byte{7}, maxPlain)}} {
		if err := s.Send(want.id, want.payload); err != nil {
			t.Fatal(err)
		}
		if got := wait(t, replies); got.id != want.id || !bytes.Equal(got.payload, want.payload) {
			t.Fatalf("echo id=%d len=%d, want id=%d len=%d", got.id, len(got.payload), want.id, len(want.payload))
		}
	}
}
