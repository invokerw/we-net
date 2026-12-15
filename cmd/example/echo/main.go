// Command echo runs a we-net client and server in one process.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
)

// These fixed messages demonstrate an application login on a local endpoint.
const (
	loginRequest = "login echo-demo"
	loginOK      = "login ok"
	loginTimeout = 2 * time.Second
)

type echoHandler struct {
	server.BuiltinHandler
	ready chan struct{}
	auth  bool
}

func (h echoHandler) OnBoot(*server.Server) {
	close(h.ready)
}

// OnOpen and OnMessage run serially for a given session. Only the timer
// callback runs concurrently, and it never accesses the login state.
type echoSession struct {
	deadline *time.Timer
	loggedIn bool
}

func (h echoHandler) OnOpen(ctx context.Context, s session.Session) {
	if h.auth {
		timer := time.AfterFunc(loginTimeout, func() {
			closeCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_ = s.Close(closeCtx)
		})
		s.SetContext(&echoSession{deadline: timer})
	}
}

func (h echoHandler) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
	if h.auth {
		app := s.Context().(*echoSession)
		if !app.loggedIn {
			if string(payload) != loginRequest || !app.deadline.Stop() {
				return errors.New("login denied")
			}
			app.loggedIn = true
			return s.Send(ctx, []byte(loginOK))
		}
	}
	return s.Send(ctx, payload)
}

func (h echoHandler) OnClose(s session.Session, _ error) {
	if h.auth {
		s.Context().(*echoSession).deadline.Stop()
	}
}

type features struct{ auth, compress, encrypt bool }

func run(endpoint, text string, enable features) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	handler := echoHandler{ready: make(chan struct{}), auth: enable.auth}
	serverOpts := []server.Option{
		server.WithEncryption(enable.encrypt),
		server.WithCompression(enable.compress),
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

	clientErr := runClient(ctx, endpoint, text, enable.auth)
	shutdownErr := srv.Shutdown(ctx)
	return errors.Join(clientErr, shutdownErr, <-serveDone)
}

type echoClientHandler struct {
	client.BuiltinHandler
	request       []byte
	awaitingLogin bool
	result        chan error
	echoErr       error
}

func (h *echoClientHandler) OnOpen(ctx context.Context, s session.Session) {
	first := h.request
	if h.awaitingLogin {
		first = []byte(loginRequest)
	}
	if err := s.Send(ctx, first); err != nil {
		h.echoErr = err
		s.Close(ctx)
	}
}

func (h *echoClientHandler) OnMessage(ctx context.Context, s session.Session, reply []byte) error {
	if h.awaitingLogin {
		if string(reply) != loginOK {
			return errors.New("unexpected login response")
		}
		h.awaitingLogin = false
		return s.Send(ctx, h.request)
	}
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

func runClient(ctx context.Context, endpoint, text string, auth bool) error {
	h := &echoClientHandler{
		request: []byte(text), awaitingLogin: auth,
		result: make(chan error, 1), echoErr: errors.New("session closed before echo"),
	}
	c, err := client.New(endpoint, h)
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

func main() {
	endpoint := flag.String("endpoint", "tcp://127.0.0.1:7111", "server and client endpoint")
	text := flag.String("message", "hello, we-net", "message to echo")
	var enable features
	flag.BoolVar(&enable.auth, "auth", false, "require the demo application login before echo")
	flag.BoolVar(&enable.compress, "compress", false, "enable negotiated LZ4 compression")
	flag.BoolVar(&enable.encrypt, "encrypt", false, "enable encryption on the server, the client negotiates automatically")
	flag.Parse()
	if err := run(*endpoint, *text, enable); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
