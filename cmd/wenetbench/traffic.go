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

// 只在压测有待确认消息时采样。ACK 延迟包含从确认到下一次采样的时间。
const ackPollInterval = 5 * time.Millisecond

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
	go f.observe(ctx)
	return f
}

// 等待累计确认期间继续接收发送时间，避免单向推送在心跳到达前被统计通道阻塞。
// 只保留未确认批次的序号和时间，确认可能落在一批消息中间。
func (f *sender) observe(ctx context.Context) {
	defer close(f.done)
	jobs := f.jobs
	var pending []ackBatch
	var timer *time.Timer
	var poll <-chan time.Time
	for jobs != nil || len(pending) != 0 {
		select {
		case <-ctx.Done():
			// 结束前再读一次，计入上次采样后到达的确认。
		case batch, ok := <-jobs:
			if !ok {
				jobs = nil
			} else {
				pending = append(pending, batch)
				if len(pending) > 1 {
					continue // 新批次不推迟已安排的采样
				}
			}
		case <-poll:
		}
		if len(pending) == 0 {
			return
		}
		stats := f.session.Stats()
		now := time.Now()
		remaining := pending
		for len(remaining) > 0 && remaining[0].first <= stats.Acked {
			b := &remaining[0]
			f.latency.add(now.Sub(b.at))
			f.totals.Acked++
			b.first++
			b.count--
			if b.count == 0 {
				remaining = remaining[1:]
			}
		}
		if len(remaining) == 0 {
			pending = pending[:0]
			continue
		}
		if stats.State == session.StateClosed || ctx.Err() != nil {
			return
		}
		pending = remaining
		if timer == nil {
			timer = time.NewTimer(ackPollInterval)
			defer timer.Stop()
			poll = timer.C
		} else {
			timer.Reset(ackPollInterval)
		}
	}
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

// 按计划的绝对时间发送消息，发送方从阻塞中恢复后可在流量生成期内赶上进度。
// 报告中的 Planned 统计所有计划发送的消息。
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
