package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
)

// The monitor has its own session so slow business consumers cannot stall it.
func probe(ctx context.Context, s *benchSession) (v snapshot, err error) {
	if err = s.Send(ctx, []byte{probeMsg}); err == nil {
		err = receiveJSON(ctx, s, sampleMsg, &v)
	}
	if err == nil && v.Version != benchVersion {
		err = errors.New("incompatible monitor version")
	}
	return
}
func peak(s *server.Stats, v server.Stats) {
	s.ActiveSessions = max(s.ActiveSessions, v.ActiveSessions)
	s.DetachedSessions = max(s.DetachedSessions, v.DetachedSessions)
	s.HandshakesInFlight = max(s.HandshakesInFlight, v.HandshakesInFlight)
	s.SendBufBytes = max(s.SendBufBytes, v.SendBufBytes)
	s.RecvBufBytes = max(s.RecvBufBytes, v.RecvBufBytes)
	s.ResumeAttempts = max(s.ResumeAttempts, v.ResumeAttempts)
	s.ResumeSuccesses = max(s.ResumeSuccesses, v.ResumeSuccesses)
	s.ResumeFailures = max(s.ResumeFailures, v.ResumeFailures)
	s.Retransmits = max(s.Retransmits, v.Retransmits)
	s.Duplicates = max(s.Duplicates, v.Duplicates)
}
func addClient(s *client.Stats, v client.Stats) {
	s.DialAttempts += v.DialAttempts
	s.ResumeAttempts += v.ResumeAttempts
	s.ResumeSuccesses += v.ResumeSuccesses
	s.ResumeFailures += v.ResumeFailures
	s.Retransmits += v.Retransmits
	s.Duplicates += v.Duplicates
	s.SendBufBytes += v.SendBufBytes
	s.RecvBufBytes += v.RecvBufBytes
	s.RTT = max(s.RTT, v.RTT)
}

type observation struct {
	server snapshot
	client process
	err    error
}

func monitor(ctx context.Context, s *benchSession, timeout time.Duration, done <-chan struct{}, out chan<- observation) {
	defer close(out)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		final := false
		select {
		case <-ctx.Done():
			return
		case <-done:
			final = true
		case <-ticker.C:
		}
		q, cancel := context.WithTimeout(ctx, timeout)
		v, err := probe(q, s)
		cancel()
		out <- observation{v, processNow(), err}
		if final || err != nil {
			return
		}
	}
}
func (r *report) observe(v observation) {
	r.ClientProcess.sample(v.client)
	if v.err != nil {
		r.fail(&issue{Direction: "monitor", Detail: v.err.Error()})
		return
	}
	r.ServerEnd = v.server
	r.ServerProcess.sample(v.server.Process)
	peak(&r.ServerPeaks, v.server.Stats)
}

type aggregation struct{ echo, ack, recovery, drain histogram }

func (a *aggregation) collect(r *report, o outcome) {
	w, receipt := o.w, o.read.receipt
	receipt.Upload.prefix = receipt.UploadThrough
	n := w.count()
	r.fail(o.first)
	if o.timedOut {
		r.DrainTimeouts++
	}
	if o.read.gotReceipt {
		r.Completed++
	}
	if o.read.pausedBytes > 0 {
		r.PausedWithQueue++
		r.PausedBytes += o.read.pausedBytes
	}
	addClient(&r.ClientStats, o.stats)
	check := func(dir string, planned uint64, s sent, seen audit, total *direction) {
		s.Planned = planned
		total.merge(s, seen)
		var seq uint64
		var detail string
		switch {
		case seen.Corrupt+seen.Reordered+seen.Duplicates+seen.Gaps != 0:
			seq = seen.prefix + 1
			detail = "invalid delivery"
		case s.Enqueued != planned:
			seq = min(s.Enqueued, planned) + 1
			detail = "planned/enqueued mismatch"
		case seen.Unique != s.Enqueued:
			seq = seen.prefix + 1
			detail = "enqueued/delivered mismatch"
		case s.Acked != s.Enqueued:
			seq = s.Acked + 1
			detail = "enqueued/acked mismatch"
		}
		if detail != "" {
			r.fail(&issue{w.Player, dir, seq, detail})
		}
	}
	if w.hasUpload() {
		check("upload", n, o.upload, receipt.Upload, &r.Upload)
		check("echo", n, receipt.Echo, o.read.echo, &r.Echo)
	}
	if w.hasPush() {
		check("push", n, receipt.Push, o.read.push, &r.Push)
	}
	a.echo.merge(o.read.echoLatency)
	a.ack.merge(o.ack)
	a.ack.merge(receipt.EchoACK)
	a.ack.merge(receipt.PushACK)
	a.recovery.merge(o.rec.active)
	a.drain.merge(o.rec.drained)
	r.ForcedCuts += o.rec.cuts
}
func runBench(ctx context.Context, c runConfig, key ed25519.PublicKey) (report, error) {
	r := report{Version: benchVersion, Config: c, ClientBuild: buildInfo()}
	if err := c.validate(); err != nil {
		return r, err
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return r, err
	}
	r.RunID = binary.BigEndian.Uint64(id[:])
	r.ClientProcess.Start = processNow()
	r.ClientProcess.sample(r.ClientProcess.Start)
	m, err := connectPlayer(ctx, c, key, r.RunID, 0)
	if err != nil {
		r.fail(&issue{Direction: "monitor", Detail: err.Error()})
		return r, err
	}
	defer m.close()
	q, cancel := context.WithTimeout(ctx, c.ConnectTimeout)
	r.ServerStart, err = probe(q, m.s)
	cancel()
	if err != nil {
		r.fail(&issue{Direction: "monitor", Detail: err.Error()})
		return r, err
	}
	r.Config.Compression = r.ServerStart.Compression
	if c.Payload > r.ServerStart.Limits.MaxPlain {
		err = fmt.Errorf("payload %d exceeds server MaxPlain %d", c.Payload, r.ServerStart.Limits.MaxPlain)
		r.fail(&issue{Direction: "monitor", Detail: err.Error()})
		return r, err
	}
	r.ServerProcess.Start = r.ServerStart.Process
	r.observe(observation{r.ServerStart, processNow(), nil})
	samples := make(chan observation, 1)
	stopMonitor := make(chan struct{})
	go monitor(ctx, m.s, c.ConnectTimeout, stopMonitor, samples)
	type connected struct {
		p   *player
		id  uint32
		err error
	}
	ready := make(chan connected, c.Clients)
	players := make([]*player, 0, c.Clients)
	gate := make(chan struct{}, max(1, min(r.ServerStart.Limits.HandshakesPerIP, r.ServerStart.Limits.Handshakes, c.Clients)))
	begin := time.Now()
	for i := range c.Clients {
		go func() {
			id := uint32(i + 1)
			timer := time.NewTimer(time.Hour)
			defer timer.Stop()
			due := begin.Add(c.Ramp * time.Duration(i) / time.Duration(c.Clients))
			err := sleepUntil(ctx, timer, due)
			if err == nil {
				select {
				case gate <- struct{}{}:
					defer func() { <-gate }()
				case <-ctx.Done():
					err = ctx.Err()
				}
			}
			var p *player
			if err == nil {
				p, err = connectPlayer(ctx, c, key, r.RunID, id)
			}
			ready <- connected{p, id, err}
		}()
	}
	a := aggregation{make(histogram), make(histogram), make(histogram), make(histogram)}
	for n := 0; n < c.Clients; {
		select {
		case v, ok := <-samples:
			if ok {
				r.observe(v)
			} else {
				samples = nil
			}
		case v := <-ready:
			n++
			if v.err != nil {
				a.collect(&r, outcome{w: c.workload(r.RunID, v.id), first: &issue{v.id, "connect", 0, v.err.Error()}})
			} else {
				players = append(players, v.p)
			}
		}
	}
	r.Connected = len(players)
	r.RampElapsed = time.Since(begin)
	begin = time.Now()
	results := make(chan outcome, len(players))
	for _, p := range players {
		go func() { results <- p.play(ctx, c, c.workload(r.RunID, p.id)) }()
	}
	for n := 0; n < len(players); {
		select {
		case v, ok := <-samples:
			if ok {
				r.observe(v)
			} else {
				samples = nil
			}
		case o := <-results:
			a.collect(&r, o)
			n++
		}
	}
	r.TrafficElapsed = time.Since(begin)
	close(stopMonitor)
	if samples != nil {
		for v := range samples {
			r.observe(v)
		}
	}
	r.EchoLatency = a.echo.quantiles()
	r.ACKLatency = a.ack.quantiles()
	r.Recovery = a.recovery.quantiles()
	r.RecoveryDrain = a.drain.quantiles()
	r.OK = r.First == nil && r.Completed == c.Clients && r.Upload.valid() && r.Echo.valid() && r.Push.valid() && r.DrainTimeouts == 0 && ctx.Err() == nil
	if elapsed := r.TrafficElapsed.Seconds(); elapsed > 0 {
		r.MessagesPerSecond = float64(r.Upload.Unique+r.Echo.Unique+r.Push.Unique) / elapsed
		r.PayloadBytesPerSecond = r.MessagesPerSecond * float64(c.Payload)
	}
	if !r.OK {
		if r.First != nil {
			return r, fmt.Errorf("player %d %s #%d: %s", r.First.Player, r.First.Direction, r.First.Sequence, r.First.Detail)
		}
		return r, errors.New("benchmark did not drain")
	}
	return r, nil
}
