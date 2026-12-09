// Run with go run ./examples/echo. Both endpoints live in this process.
package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
)

type echo struct {
	server.BuiltinHandler
	ready chan struct{}
}

func (h echo) OnBoot(*server.Server) { close(h.ready) }
func (echo) OnSession(ctx context.Context, _ server.Principal, s session.Session) {
	for {
		m, err := s.Recv(ctx)
		if err != nil {
			return
		}
		if _, err = s.Send(ctx, session.Message{ID: m.ID, Payload: m.Payload}); err != nil {
			return
		}
	}
}
func run(endpoint, text string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	h := echo{ready: make(chan struct{})}
	srv, err := server.New(server.WithListen(endpoint), server.WithServerKey(key), server.WithHandler(h), server.WithAuthenticator(func(_ context.Context, token []byte) (server.Principal, error) {
		if string(token) != "echo-demo" {
			return server.Principal{}, session.AuthDenied
		}
		return server.Principal{TenantID: "example", PlayerID: "one"}, nil
	}))
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	select {
	case err := <-done:
		return err
	case <-h.ready:
	}
	defer func() { cancel(); <-done }()
	c, err := client.New(client.WithEndpoints(endpoint), client.WithServerPublicKey(key.PublicKey()), client.WithCredentials(func(context.Context) ([]byte, error) { return []byte("echo-demo"), nil }))
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	s, err := c.Connect(ctx)
	if err != nil {
		return err
	}
	seq, err := s.Send(ctx, session.Message{ID: 1, Payload: []byte(text)})
	if err != nil {
		return err
	}
	if err = s.WaitAck(ctx, seq); err != nil {
		return err
	}
	m, err := s.Recv(ctx)
	if err != nil {
		return err
	}
	if m.ID != 1 || !bytes.Equal(m.Payload, []byte(text)) {
		return errors.New("echo mismatch")
	}
	fmt.Println(string(m.Payload))
	return nil
}
func main() {
	ep := flag.String("endpoint", "tcp://127.0.0.1:7111", "server and client endpoint")
	text := flag.String("message", "hello, we-net", "message to echo")
	flag.Parse()
	if err := run(*ep, *text); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
