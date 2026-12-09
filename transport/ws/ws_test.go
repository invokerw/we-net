package ws_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/ws"
)

func TestMessageBoundaries(t *testing.T) {
	for _, name := range []string{"fragmented", "text", "oversize", "empty", "truncated", "normal close"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ln, err := ws.New().Listen(ctx, "ws://127.0.0.1:0/game")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			d := websocket.Dialer{WriteBufferSize: 32, EnableCompression: true}
			raw, response, err := d.DialContext(ctx, "ws://"+ln.Addr().String()+"/game", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			if response.Header.Get("Sec-WebSocket-Extensions") != "" {
				t.Fatal("permessage-deflate negotiated")
			}
			link, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer link.Close()
			payload := bytes.Repeat([]byte("abcd"), 1024)
			if err := raw.WriteMessage(websocket.BinaryMessage, []byte("first")); err != nil {
				t.Fatal(err)
			}
			first, err := link.ReadRecord(ctx)
			if err != nil || string(first) != "first" {
				t.Fatal("lost record prefix", err)
			}
			var want error
			switch name {
			case "fragmented", "truncated":
				w, err := raw.NextWriter(websocket.BinaryMessage)
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < len(payload); i += 16 {
					if _, err = w.Write(payload[i : i+16]); err != nil {
						t.Fatal(err)
					}
				}
				if name == "truncated" {
					raw.Close()
				} else if err = w.Close(); err != nil {
					t.Fatal(err)
				}
			case "text":
				err = raw.WriteMessage(websocket.TextMessage, []byte("text"))
				if err == nil {
					err = raw.WriteMessage(websocket.BinaryMessage, []byte("later"))
				}
			case "oversize":
				err = raw.WriteMessage(websocket.BinaryMessage, make([]byte, transport.MaxRecordSize+1))
				want = transport.ErrRecordTooLarge
			case "empty":
				err = raw.WriteMessage(websocket.BinaryMessage, nil)
				want = transport.ErrRecordTooLarge
			case "normal close":
				err = raw.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
				want = io.EOF
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := link.ReadRecord(ctx)
			if name == "fragmented" {
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatal("fragmented message", err)
				}
				return
			}
			if got != nil || err == nil || (want != nil && !errors.Is(err, want)) {
				t.Fatalf("read = %d bytes, %v", len(got), err)
			}
			if want != io.EOF {
				var le *transport.LinkError
				if !errors.As(err, &le) || le.Scheme != "ws" || le.Op != "read" {
					t.Fatal("missing link error", err)
				}
			}
			if got, err := link.ReadRecord(ctx); err == nil || got != nil {
				t.Fatal("delivered past terminal record")
			}
		})
	}
}

func TestPathAndOrigin(t *testing.T) {
	ln, err := ws.New().Listen(t.Context(), "ws://127.0.0.1:0/game")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	for _, tc := range []struct {
		path, origin string
		status       int
	}{{"/wrong", "", 404}, {"/game", "https://another.example", 403}} {
		h := http.Header{}
		if tc.origin != "" {
			h.Set("Origin", tc.origin)
		}
		c, r, err := websocket.DefaultDialer.DialContext(t.Context(), "ws://"+ln.Addr().String()+tc.path, h)
		if c != nil {
			c.Close()
		}
		if err == nil || r == nil || r.StatusCode != tc.status {
			t.Fatalf("status for %s = %v, %v", tc.path, r, err)
		}
		r.Body.Close()
	}
}

func TestDialCancellationDuringUpgrade(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := ws.New().Dial(ctx, "ws://"+ln.Addr().String()+"/game"); done <- err }()
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var start [1]byte
	if _, err = c.Read(start[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("upgrade outlived cancellation")
	}
}

func TestClientRejectsUnofferedExtension(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Model a server that advertises compression to a client that offered none.
		r.Header.Set("Sec-WebSocket-Extensions", "permessage-deflate")
		upgrader := websocket.Upgrader{EnableCompression: true}
		if c, err := upgrader.Upgrade(w, r, nil); err == nil {
			c.Close()
		}
	}))
	defer srv.Close()
	if c, err := ws.New().Dial(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http")); err == nil {
		c.Close()
		t.Fatal("accepted unsolicited extension")
	}
}
