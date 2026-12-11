package main

import (
	"context"
	"crypto/ecdh"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport/drivers"
)

type runConfig struct {
	Endpoints      []string      `json:"endpoints"`
	Scenario       string        `json:"scenario"`
	Clients        int           `json:"clients"`
	Ramp           time.Duration `json:"ramp_ns"`
	Duration       time.Duration `json:"duration_ns"`
	Rate           int           `json:"messages_per_player_s"`
	Payload        int           `json:"payload_bytes"`
	Batch          int           `json:"batch"`
	UploadBurst    int           `json:"upload_burst,omitempty"`
	EchoBatch      int           `json:"echo_batch,omitempty"`
	Seed           uint64        `json:"seed"`
	Pattern        string        `json:"pattern"`
	Compression    string        `json:"compression"`
	Every          time.Duration `json:"disconnect_every_ns"`
	SlowPause      time.Duration `json:"slow_pause_ns"`
	ReceiveSlots   int           `json:"receive_slots"`
	Drain          time.Duration `json:"drain_timeout_ns"`
	ConnectTimeout time.Duration `json:"connect_timeout_ns"`
}

func (c runConfig) workload(run uint64, id uint32) workload {
	return workload{Run: run, Player: id, Scenario: c.Scenario, Duration: c.Duration, Rate: c.Rate, Payload: c.Payload, Batch: c.Batch, UploadBurst: c.UploadBurst, EchoBatch: c.EchoBatch, Seed: c.Seed, Pattern: c.Pattern, Compression: c.Compression}
}
func (c runConfig) validate() error {
	if err := c.workload(0, 0).validate(); err != nil {
		return err
	}
	if c.Clients < 1 || c.Clients > 100000 || len(c.Endpoints) == 0 {
		return errors.New("need 1..100000 players and at least one endpoint")
	}
	if c.Ramp < 0 || c.Ramp > 24*time.Hour || c.Drain <= 0 || c.ConnectTimeout <= 0 || c.Every <= 0 || c.SlowPause < 0 || c.ReceiveSlots < 1 {
		return errors.New("invalid ramp, timeout, recovery interval, pause or receive capacity")
	}
	reg, err := drivers.NewRegistry()
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, ep := range c.Endpoints {
		if _, err := reg.Lookup(ep); err != nil {
			return err
		}
		if seen[ep] {
			return fmt.Errorf("duplicate endpoint %q", ep)
		}
		seen[ep] = true
	}
	return nil
}

type player struct {
	*inbox
	id    uint32
	c     *client.Client
	s     *benchSession
	route *route
}

func (p *player) OnDisconnect(session.Session, error) {
	if p.route != nil {
		p.route.down = time.Now()
	}
}

func (p *player) OnReconnect(s session.Session) {
	if r := p.route; r != nil {
		select {
		case r.events <- recoveryEvent{down: r.down, up: time.Now(), id: s.ID()}:
		default:
		}
	}
}

func connectPlayer(ctx context.Context, c runConfig, key *ecdh.PublicKey, run uint64, id uint32) (*player, error) {
	limits := session.DefaultLimits()
	if id != 0 {
		limits.ReceiveMessages = c.ReceiveSlots
	}
	p := &player{id: id, inbox: newInbox(0)}
	opts := []client.Option{
		client.WithServerPublicKey(key),
		client.WithCompression(c.Compression == "deflate"),
		client.WithLimits(limits),
		client.WithCredentials(func(context.Context) ([]byte, error) { return credential(run, id), nil }),
	}
	if id != 0 && (c.Scenario == "resume" || c.Scenario == "mixed") {
		r := &route{endpoints: c.Endpoints, events: make(chan recoveryEvent, 1)}
		p.route = r
		reg, err := drivers.NewRegistry()
		if err != nil {
			return nil, err
		}
		seen := make(map[string]bool)
		for _, ep := range c.Endpoints {
			d, err := reg.Lookup(ep)
			if err != nil {
				return nil, err
			}
			if !seen[d.Scheme()] {
				opts = append(opts, client.WithDriver(routedDriver{d, r}))
				seen[d.Scheme()] = true
			}
		}
	}
	var err error
	p.c, err = client.New(c.Endpoints, p, opts...)
	if err != nil {
		return nil, err
	}
	dial, cancel := context.WithTimeout(ctx, c.ConnectTimeout)
	defer cancel()
	s, err := p.c.Connect(dial)
	if err != nil {
		p.close()
		return nil, err
	}
	p.s = newBenchSession(s, p.inbox)
	return p, nil
}
func (p *player) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = p.c.Close(ctx)
}

type received struct {
	echo, push  audit
	echoLatency histogram
	receipt     receipt
	first       *issue
	gotReceipt  bool
	pausedBytes uint64
	err         error
}

func (p *player) consume(ctx context.Context, w workload, start time.Time, pause time.Duration) (r received) {
	r.echoLatency = make(histogram)
	if pause > 0 {
		t := time.NewTimer(time.Hour)
		defer t.Stop()
		if err := sleepUntil(ctx, t, start.Add(pause)); err != nil {
			r.err = err
			return
		}
		r.pausedBytes = p.s.Stats().RecvBufBytes
	}
	scratch := make([]byte, w.Payload)
	buf := make([][]byte, max(16, w.Batch))
	for {
		n, err := p.s.readBatch(ctx, buf)
		if err != nil {
			r.err = err
			return
		}
		now := time.Now()
		for i, m := range buf[:n] {
			var bad *issue
			switch m[0] {
			case echoMsg:
				if !w.hasUpload() {
					r.err = errors.New("unexpected echo")
					return
				}
				bad = r.echo.check(w, m, scratch, echoMsg, "echo")
				if bad == nil {
					seq := binary.BigEndian.Uint64(m[13:])
					r.echoLatency.add(now.Sub(start.Add(w.offset(seq))))
				}
			case pushMsg:
				if !w.hasPush() {
					r.err = errors.New("unexpected push")
					return
				}
				bad = r.push.check(w, m, scratch, pushMsg, "push")
			case resultMsg:
				r.err = json.Unmarshal(m[1:], &r.receipt)
				r.gotReceipt = r.err == nil
				if i != n-1 {
					r.err = errors.New("records after final receipt")
				}
				return
			default:
				r.err = fmt.Errorf("unexpected message %d", m[0])
				return
			}
			if r.first == nil {
				r.first = bad
			}
		}
	}
}

type recoveries struct {
	active, drained histogram
	cuts, rotations int
	err             error
}

func (p *player) cycle(ctx context.Context, w workload, start time.Time, every time.Duration, tail *atomic.Uint64) (r recoveries) {
	r.active, r.drained = make(histogram), make(histogram)
	if p.route == nil {
		return
	}
	t := time.NewTimer(time.Hour)
	defer t.Stop()
	id := p.s.ID()
	end := start.Add(w.Duration)
	// Spread cuts over the first interval with reproducible jitter. Each player
	// then uses the configured period. Short runs can intentionally have no cuts.
	jitter := time.Duration(mix(w.Seed^uint64(p.id)) % uint64(max(time.Nanosecond, every/4)))
	for due := start.Add(every - every/4 + jitter); due.Before(end); due = due.Add(every) {
		if err := sleepUntil(ctx, t, due); err != nil {
			r.err = err
			return
		}
		if time.Now().After(end) {
			return
		}
		before, ok := p.route.cut()
		if !ok {
			r.err = errors.New("unable to close current link")
			return
		}
		r.cuts++
		var ev recoveryEvent
		select {
		case ev = <-p.route.events:
		case <-ctx.Done():
			r.err = ctx.Err()
			return
		}
		if ev.id != id {
			r.err = errors.New("session identity changed on resume")
			return
		}
		if len(p.route.endpoints) > 1 {
			p.route.mu.Lock()
			after := p.route.endpoint
			p.route.mu.Unlock()
			if after == before {
				r.err = errors.New("failed to rotate endpoint")
				return
			}
			r.rotations++
		}
		r.active.add(ev.up.Sub(ev.down))
		// Snapshot the send tail at Active, so messages enqueued while detached
		// are included and new traffic cannot move the drain target.
		if seq := tail.Load(); seq > 0 {
			if err := p.s.waitAcknowledged(ctx, seq); err != nil {
				r.err = err
				return
			}
		}
		r.drained.add(time.Since(ev.down))
	}
	return
}

type outcome struct {
	w        workload
	upload   sent
	read     received
	ack      histogram
	rec      recoveries
	stats    client.Stats
	first    *issue
	timedOut bool
}

func (o *outcome) fail(dir string, seq uint64, err error) {
	if o.first == nil && err != nil {
		o.first = &issue{o.w.Player, dir, seq, err.Error()}
	}
}
func (p *player) play(parent context.Context, c runConfig, w workload) (o outcome) {
	o.w = w
	defer func() { o.stats = p.c.Stats(); p.close() }()
	setup, stopSetup := context.WithTimeout(parent, c.ConnectTimeout)
	// Phase players within a rate interval to avoid synchronizing every socket.
	t := time.NewTimer(time.Hour)
	defer t.Stop()
	if w.Rate > 0 {
		spread := min(100*time.Millisecond, time.Second/time.Duration(w.Rate))
		delay := time.Duration(mix(w.Seed^uint64(w.Player)) % uint64(spread))
		_ = sleepUntil(setup, t, time.Now().Add(delay))
	}
	err := sendJSON(setup, p.s, startMsg, w)
	var version int
	if err == nil {
		err = receiveJSON(setup, p.s, readyMsg, &version)
	}
	stopSetup()
	if err == nil && version != benchVersion {
		err = errors.New("incompatible benchmark version")
	}
	if err != nil {
		o.fail("setup", 0, err)
		return
	}
	start := time.Now()
	ctx, cancel := context.WithDeadline(parent, start.Add(w.Duration).Add(c.Drain))
	defer cancel()
	var tail atomic.Uint64
	recoveryDone := make(chan recoveries, 1)
	go func() {
		rec := p.cycle(ctx, w, start, c.Every, &tail)
		if rec.err != nil {
			cancel()
		}
		recoveryDone <- rec
	}()
	readDone := make(chan received, 1)
	pause := time.Duration(0)
	if w.Scenario == "slow" || (w.Scenario == "mixed" && w.Player%4 == 0) {
		pause = c.SlowPause
	}
	go func() {
		r := p.consume(ctx, w, start, pause)
		if r.err != nil {
			cancel()
		}
		readDone <- r
	}()
	if w.hasUpload() {
		f := newSender(ctx, p.s)
		err = generate(ctx, w, f, start, uploadMsg, tail.Store)
		f.finish()
		o.upload, o.ack = f.totals, f.latency
		if err != nil && o.upload.Enqueued < w.count() && ctx.Err() == nil {
			o.fail("upload", o.upload.Enqueued+1, err)
		}
	} else {
		_ = sleepUntil(ctx, t, start.Add(w.Duration))
	}
	o.rec = <-recoveryDone
	if o.rec.err != nil {
		o.fail("resume", tail.Load(), o.rec.err)
	}
	finishErr := p.s.Send(ctx, []byte{finishMsg})
	if finishErr != nil {
		cancel()
	}
	o.read = <-readDone
	if o.first == nil {
		o.first = o.read.first
	}
	if o.first == nil {
		o.first = o.read.receipt.First
	}
	drainErr := o.read.err
	if drainErr == nil {
		drainErr = finishErr
	}
	if drainErr != nil {
		switch {
		case w.hasUpload() && o.upload.Acked < o.upload.Enqueued:
			o.fail("upload", o.upload.Acked+1, drainErr)
		case w.hasUpload() && o.read.echo.prefix < w.count():
			o.fail("echo", o.read.echo.prefix+1, drainErr)
		case w.hasPush() && o.read.push.prefix < w.count():
			o.fail("push", o.read.push.prefix+1, drainErr)
		default:
			o.fail("receipt", 0, drainErr)
		}
	}
	o.timedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
	return
}
