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

func echoCallbacks(_ server.Principal) session.Callbacks {
	return session.Callbacks{
		OnMessage: func(ctx context.Context, s session.Session, payload []byte) error {
			return s.Send(ctx, payload)
		},
	}
}

func authenticate(_ context.Context, token []byte) (server.Principal, error) {
	if string(token) != credential {
		return server.Principal{}, session.AuthDenied
	}
	return server.Principal{TenantID: "example", PlayerID: "one"}, nil
}

func run(endpoint, text string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	handler := echoHandler{ready: make(chan struct{})}
	srv, err := server.New(
		server.WithListen(endpoint),
		server.WithServerKey(key),
		server.WithAuthenticator(authenticate),
		server.WithHandler(handler),
		server.WithCallbacks(echoCallbacks),
	)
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

	clientErr := runClient(ctx, endpoint, key.PublicKey(), text)
	shutdownErr := srv.Shutdown(ctx)
	return errors.Join(clientErr, shutdownErr, <-serveDone)
}

func runClient(ctx context.Context, endpoint string, key *ecdh.PublicKey, text string) error {
	request := []byte(text)
	result := make(chan error, 1)
	echoErr := errors.New("session closed before echo")
	callbacks := session.Callbacks{
		OnOpen: func(ctx context.Context, s session.Session) {
			if err := s.Send(ctx, request); err != nil {
				echoErr = err
				s.Close(ctx)
			}
		},
		OnMessage: func(ctx context.Context, s session.Session, reply []byte) error {
			if !bytes.Equal(reply, request) {
				return fmt.Errorf("unexpected echo %q", reply)
			}
			_, echoErr = fmt.Println(string(reply))
			return s.Close(ctx)
		},
		OnClose: func(_ session.Session, cause error) {
			if cause == nil {
				cause = echoErr
			}
			result <- cause
		},
	}
	c, err := client.New(
		client.WithEndpoints(endpoint),
		client.WithCallbacks(callbacks),
		client.WithServerPublicKey(key),
		client.WithCredentials(func(context.Context) ([]byte, error) { return []byte(credential), nil }),
	)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	if _, err := c.Connect(ctx); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Main runs the echo command with the endpoint and message given on the command line.
func Main() {
	endpoint := flag.String("endpoint", "tcp://127.0.0.1:7111", "server and client endpoint")
	text := flag.String("message", "hello, we-net", "message to echo")
	flag.Parse()
	if err := run(*endpoint, *text); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
