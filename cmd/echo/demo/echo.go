// Package demo implements the single-process echo example.
package demo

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

const credential = "echo-demo"

type echoHandler struct {
	server.BuiltinHandler
	ready chan struct{}
}

func (h echoHandler) OnBoot(*server.Server) {
	close(h.ready)
}

func (echoHandler) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
	return s.Send(ctx, payload)
}

func authenticate(_ context.Context, token []byte) (server.Principal, error) {
	if string(token) != credential {
		return server.Principal{}, session.AuthDenied
	}
	return server.Principal{TenantID: "example", PlayerID: "one"}, nil
}

type features struct{ auth, compress, encrypt bool }

func run(endpoint, text string, enable features) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	handler := echoHandler{ready: make(chan struct{})}
	serverOpts := []server.Option{server.WithCompression(enable.compress)}
	var clientOpts []client.Option
	if enable.auth {
		serverOpts = append(serverOpts, server.WithAuthenticator(authenticate))
		clientOpts = append(clientOpts, client.WithCredentials(func(context.Context) ([]byte, error) { return []byte(credential), nil }))
	}
	if enable.encrypt {
		key, err := ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		serverOpts = append(serverOpts, server.WithServerKey(key))
		clientOpts = append(clientOpts, client.WithServerPublicKey(key.PublicKey()))
	}
	srv, err := server.New([]string{endpoint}, handler, serverOpts...)
	if err != nil {
		return err
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()
	select {
	case err := <-serveDone:
		return err
	case <-handler.ready:
	}

	clientErr := runClient(ctx, endpoint, text, clientOpts...)
	shutdownErr := srv.Shutdown(ctx)
	return errors.Join(clientErr, shutdownErr, <-serveDone)
}

type echoClientHandler struct {
	client.BuiltinHandler
	request []byte
	result  chan error
	echoErr error
}

func (h *echoClientHandler) OnOpen(ctx context.Context, s session.Session) {
	if err := s.Send(ctx, h.request); err != nil {
		h.echoErr = err
		s.Close(ctx)
	}
}

func (h *echoClientHandler) OnMessage(ctx context.Context, s session.Session, reply []byte) error {
	if !bytes.Equal(reply, h.request) {
		return fmt.Errorf("unexpected echo %q", reply)
	}
	_, h.echoErr = fmt.Println(string(reply))
	return s.Close(ctx)
}

func (h *echoClientHandler) OnClose(_ session.Session, cause error) {
	if cause == nil {
		cause = h.echoErr
	}
	h.result <- cause
}

func runClient(ctx context.Context, endpoint, text string, opts ...client.Option) error {
	h := &echoClientHandler{request: []byte(text), result: make(chan error, 1), echoErr: errors.New("session closed before echo")}
	c, err := client.New([]string{endpoint}, h, opts...)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	if _, err := c.Connect(ctx); err != nil {
		return err
	}
	select {
	case err := <-h.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Main runs the echo command with the endpoint and message given on the command line.
func Main() {
	endpoint := flag.String("endpoint", "tcp://127.0.0.1:7111", "server and client endpoint")
	text := flag.String("message", "hello, we-net", "message to echo")
	var enable features
	flag.BoolVar(&enable.auth, "auth", false, "verify player credentials")
	flag.BoolVar(&enable.compress, "compress", false, "enable negotiated DEFLATE compression")
	flag.BoolVar(&enable.encrypt, "encrypt", false, "enable Noise encryption on both endpoints")
	plaintext := flag.Bool("plaintext", false, "explicitly select the default plaintext mode")
	flag.Parse()
	if *plaintext && enable.encrypt {
		fmt.Fprintln(os.Stderr, "-plaintext conflicts with -encrypt")
		os.Exit(2)
	}
	if err := run(*endpoint, *text, enable); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
