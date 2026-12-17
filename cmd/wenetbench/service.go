package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

type service struct {
	server.BuiltinHandler
	srv         *server.Server
	limits      server.Limits
	compression string
	meter       meter
	build       build
	ready       func([]string)
}

func (h *service) OnBoot(*server.Server) { _, eps := h.meter.snapshot(); h.ready(eps) }
func (h *service) sample() snapshot {
	r, eps := h.meter.snapshot()
	return snapshot{benchVersion, h.build, h.limits, h.compression, eps, h.srv.Stats(), processNow(), r}
}

type receipt struct {
	Upload        audit     `json:"upload"`
	Echo          sent      `json:"echo"`
	Push          sent      `json:"push"`
	EchoACK       histogram `json:"echo_ack"`
	PushACK       histogram `json:"push_ack"`
	UploadThrough uint64    `json:"upload_contiguous_through"`
	First         *issue    `json:"first_error,omitempty"`
}

type serviceSession struct {
	*inbox
	done chan struct{}
}

func (h *service) OnOpen(ctx context.Context, s session.Session) {
	app := &serviceSession{inbox: newInbox(16), done: make(chan struct{})} // one maximum echo batch
	s.SetContext(app)
	go func() {
		defer close(app.done)
		h.runSession(ctx, newBenchSession(s, app.inbox))
	}()
}

func (*service) OnMessage(ctx context.Context, s session.Session, message []byte) error {
	return s.Context().(*serviceSession).OnMessage(ctx, s, message)
}

func (*service) OnClose(s session.Session, cause error) {
	app := s.Context().(*serviceSession)
	app.OnClose(s, cause)
	<-app.done
}

func (h *service) runSession(ctx context.Context, s *benchSession) {
	defer func() {
		closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = s.Close(closeCtx)
	}()
	loginCtx, cancelLogin := context.WithTimeout(ctx, 5*time.Second)
	msg, err := s.read(loginCtx)
	cancelLogin()
	if err != nil {
		return
	}
	login, ok := decodeLogin(msg)
	if !ok {
		return
	}
	if login.player == 0 {
		for {
			req, err := s.read(ctx)
			if err != nil || req[0] != probeMsg {
				return
			}
			if sendJSON(ctx, s, sampleMsg, h.sample()) != nil {
				return
			}
		}
	}
	var w workload
	if receiveJSON(ctx, s, startMsg, &w) != nil || w.validate() != nil || w.Payload > h.limits.MaxPlain || login != (benchLogin{w.Run, w.Player}) {
		return
	}
	if sendJSON(ctx, s, readyMsg, benchVersion) != nil {
		return
	}
	play, cancel := context.WithCancel(ctx)
	defer cancel()
	var r receipt
	pushDone := make(chan struct{})
	start := time.Now()
	if w.hasPush() {
		go func() {
			defer close(pushDone)
			f := newSender(play, s)
			err := generate(play, w, f, start, pushMsg, nil)
			f.finish()
			r.Push = f.totals
			r.PushACK = f.latency
			if err != nil && play.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
				cancel()
			}
		}()
	} else {
		close(pushDone)
	}
	echo := newSender(play, s)
	defer func() { cancel(); echo.finish(); <-pushDone }()
	scratch := make([]byte, w.Payload)
	echoBatch := w.EchoBatch
	if echoBatch == 0 {
		echoBatch = w.Batch
	}
	buf := make([][]byte, echoBatch)
	for {
		n, err := s.readBatch(play, buf)
		if err != nil {
			return
		}
		var replies [][]byte
		finished := false
		for _, m := range buf[:n] {
			if m[0] == finishMsg && !finished {
				finished = true
				continue
			}
			if finished || m[0] != uploadMsg || !w.hasUpload() {
				return
			}
			if problem := r.Upload.check(w, m, scratch, uploadMsg, "upload"); r.First == nil {
				r.First = problem
			}
			m[0] = echoMsg
			replies = append(replies, m)
		}
		if len(replies) > 0 {
			echo.totals.Planned += uint64(len(replies))
			if echo.send(play, replies) != nil {
				return
			}
		}
		if finished {
			break
		}
	}
	// Join the cumulative ACK observers before publishing the receipt.
	<-pushDone
	echo.finish()
	r.UploadThrough = r.Upload.prefix
	r.Echo = echo.totals
	r.EchoACK = echo.latency
	data, err := json.Marshal(r)
	if err != nil {
		return
	}
	// The client closes the session after consuming the receipt.
	if err := s.Send(play, append([]byte{resultMsg}, data...)); err == nil {
		_, _ = s.read(play)
	}
}

type serveConfig struct {
	listen               []string
	publicOut, cert, key string
	limits               server.Limits
	compression          string
}

func serve(ctx context.Context, c serveConfig, ready func([]string), output io.Writer) error {
	if c.compression == "" {
		c.compression = "none"
	}
	if c.compression != "none" && c.compression != "lz4" {
		return errors.New("compression must be none or lz4")
	}
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	h := &service{limits: c.limits, compression: c.compression, build: buildInfo()}
	var opts []server.Option
	var overrides []transport.Driver
	if c.cert != "" || c.key != "" {
		cert, err := tls.LoadX509KeyPair(c.cert, c.key)
		if err != nil {
			return err
		}
		overrides = append(overrides, ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}})))
	}
	reg, err := drivers.NewRegistry(overrides...)
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, ep := range c.listen {
		d, err := reg.Lookup(ep)
		if err != nil {
			return err
		}
		if !seen[d.Scheme()] {
			opts = append(opts, server.WithDriver(meteredDriver{d, &h.meter}))
			seen[d.Scheme()] = true
		}
	}
	opts = append(opts, server.WithServerKey(key),
		server.WithCompression(c.compression == "lz4"), server.WithLimits(c.limits))
	h.srv, err = server.New(c.listen, h, opts...)
	if err != nil {
		return err
	}
	// Publish the key only after all listeners have bound successfully.
	var publishErr error
	serviceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	h.ready = func(eps []string) {
		pub := hex.EncodeToString(public)
		publishErr = os.WriteFile(c.publicOut, []byte(pub+"\n"), 0644)
		if publishErr != nil {
			cancel()
			return
		}
		fmt.Fprintf(output, "listening %v, public key %s\n", eps, c.publicOut)
		if ready != nil {
			ready(eps)
		}
	}
	err = h.srv.Serve(serviceCtx)
	if publishErr != nil {
		return publishErr
	}
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}
