package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/invokerw/we-net/session"
)

func sendJSON(ctx context.Context, s session.Session, id byte, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return s.Send(ctx, append([]byte{id}, b...))
}
func receiveJSON(ctx context.Context, s *benchSession, id byte, value any) error {
	msg, err := s.read(ctx)
	if err != nil {
		return err
	}
	if msg[0] != id {
		return errors.New("unexpected benchmark response")
	}
	return json.Unmarshal(msg[1:], value)
}
func sleepUntil(ctx context.Context, timer *time.Timer, due time.Time) error {
	if delay := time.Until(due); delay > 0 {
		timer.Reset(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

type ackBatch struct {
	first uint64
	count int
	at    time.Time
}
type sender struct {
	session *benchSession
	jobs    chan ackBatch
	done    chan struct{}
	totals  sent
	latency histogram
	last    uint64
	join    sync.Once
}

func newSender(ctx context.Context, s *benchSession) *sender {
	f := &sender{session: s, jobs: make(chan ackBatch, 64), done: make(chan struct{}), latency: make(histogram)}
	go func() {
		defer close(f.done)
		for batch := range f.jobs {
			for i := range batch.count {
				if s.waitAcknowledged(ctx, batch.first+uint64(i)) != nil {
					return
				}
				f.latency.add(time.Since(batch.at))
				f.totals.Acked++
			}
		}
	}()
	return f
}
func (f *sender) send(ctx context.Context, msgs [][]byte) error {
	last, err := f.session.sendMeasured(ctx, msgs)
	if err != nil {
		return err
	}
	at := time.Now()
	f.totals.Enqueued += uint64(len(msgs))
	f.last = last
	select {
	case f.jobs <- ackBatch{last - uint64(len(msgs)) + 1, len(msgs), at}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return errors.New("ACK observer stopped")
	}
}
func (f *sender) finish() { f.join.Do(func() { close(f.jobs); <-f.done }) }

// Pacing uses absolute planned times. A stalled sender can catch up within the
// generation interval. The report retains every scheduled message in Planned.
func generate(ctx context.Context, w workload, s *sender, start time.Time, kind byte, onSend func(uint64)) error {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	count := w.count()
	s.totals.Planned = count
	stop, cancel := context.WithDeadline(ctx, start.Add(w.Duration))
	defer cancel()
	burst := w.Batch
	if kind == uploadMsg && w.UploadBurst != 0 {
		burst = w.UploadBurst
	}
	for seq := uint64(1); seq <= count; {
		n := int(min(uint64(burst), count-seq+1))
		if err := sleepUntil(stop, timer, start.Add(w.offset(seq+uint64(n)-1))); err != nil {
			return err
		}
		msgs := make([][]byte, n)
		for i := range msgs {
			msgs[i] = w.message(seq+uint64(i), kind)
		}
		for len(msgs) > 0 {
			size := min(w.Batch, len(msgs))
			if err := s.send(stop, msgs[:size]); err != nil {
				return err
			}
			if onSend != nil {
				onSend(s.last)
			}
			msgs = msgs[size:]
		}
		seq += uint64(n)
	}
	return sleepUntil(ctx, timer, start.Add(w.Duration))
}
