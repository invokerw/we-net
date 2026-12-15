package main

import (
	"context"
	"testing"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

type echoDriver struct {
	transport.Driver
	endpoint string
	links    chan transport.Link
}

func (d *echoDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.endpoint = "tcp://" + ln.Addr().String()
	}
	return ln, err
}

func (d *echoDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	link, err := d.Driver.Dial(ctx, ep)
	if err == nil {
		select {
		case d.links <- link:
		case <-ctx.Done():
			link.Close()
			return nil, ctx.Err()
		}
	}
	return link, err
}

type echoProbe struct {
	session.BuiltinHandler
	events chan string
}

func (p echoProbe) OnMessage(_ context.Context, _ session.Session, b []byte) error {
	p.events <- "data " + string(b)
	return nil
}
func (p echoProbe) OnResumeComplete(session.Session) { p.events <- "resumed" }
func (p echoProbe) OnClose(session.Session, error)   { p.events <- "closed" }

func TestEchoLogin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	d := &echoDriver{Driver: tcp.New()}
	h := echoHandler{ready: make(chan struct{}), auth: true}
	srv, err := server.New([]string{"tcp://127.0.0.1:0"}, h, server.WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx) }()
	select {
	case <-h.ready:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	if err := runClient(ctx, d.endpoint, "business", true); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"logged in", "pending", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			dial := &echoDriver{Driver: tcp.New(), links: make(chan transport.Link, 1)}
			p := echoProbe{events: make(chan string, 8)}
			c, err := client.New(d.endpoint, p, client.WithDriver(dial))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close(ctx)
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := func(event string) {
				t.Helper()
				select {
				case got := <-p.events:
					if got != event {
						t.Fatalf("got %q, want %q", got, event)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if scenario == "logged in" {
				if err := s.Send(ctx, []byte(loginRequest)); err != nil {
					t.Fatal(err)
				}
				want("data " + loginOK)
			}
			// Both the login decision and a pending login survive a link replacement.
			if err := (<-dial.links).Close(); err != nil {
				t.Fatal(err)
			}
			want("resumed")
			if scenario != "timeout" {
				if err := s.Send(ctx, []byte("business")); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "logged in" {
				want("data business")
			} else {
				want("closed")
			}
		})
	}
}
