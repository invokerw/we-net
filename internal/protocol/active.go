package protocol

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// All mutable protocol fields below are protected by Engine.mu. A fresh
// pointer on each activation fences even a late completion on a closed link.
type activeBinding struct {
	engine                   *Engine
	link                     ActiveLink
	ctx                      context.Context
	cancel                   context.CancelFunc
	stopOnce                 sync.Once
	writer, timer, pongTaken chan struct{}

	first                              wire.Control
	firstDeadline                      time.Time
	advertised                         uint64
	ackNow                             bool
	ackBy                              time.Time
	sent, replayEnd                    uint64 // this binding sends (sent, txLast] in order
	epoch, peerReplayEnd               uint64
	writingDone, localDone, peerDone   bool
	pongPending, pingPending           bool
	pongID, pingID                     uint64
	pingAt                             time.Time
	srtt                               time.Duration
	lastIn, lastOut, rtoStart, closeBy time.Time
	timeouts                           int
}

func newActiveBinding(e *Engine, link ActiveLink, peerRx, replayEnd uint64) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	return &activeBinding{
		engine: e, link: link, ctx: ctx, cancel: cancel,
		writer: make(chan struct{}, 1), timer: make(chan struct{}, 1),
		pongTaken:  make(chan struct{}, 1),
		advertised: e.rx.received,
		sent:       peerRx, replayEnd: replayEnd,
		lastIn: now, lastOut: now,
	}
}

func wake(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (b *activeBinding) stop() {
	b.stopOnce.Do(func() {
		b.cancel()
		b.link.Close()
	})
}

func (b *activeBinding) run() {
	var loops sync.WaitGroup
	loops.Go(b.readLoop)
	loops.Go(b.timerLoop)
	b.writeLoop()
	loops.Wait()
	e := b.engine
	e.mu.Lock()
	e.running--
	if e.running == 0 {
		e.idle.wake()
	}
	e.mu.Unlock()
}

func (b *activeBinding) readLoop() {
	e := b.engine
	for {
		f, err := b.link.ReadActive(b.ctx, e.codec)
		if err != nil {
			if errors.Is(err, wire.ErrInvalidFrame) {
				e.mu.Lock()
				if e.active == b {
					e.terminate(session.ProtocolError)
				}
				e.mu.Unlock()
			} else {
				e.disconnect(b, err)
			}
			return
		}
		if !e.acceptFrame(b, f) {
			return
		}
		if f.Control.Kind == wire.Ping {
			// The single reply slot applies backpressure to inbound probes.
			select {
			case <-b.pongTaken:
			case <-b.ctx.Done():
				return
			}
		}
	}
}

// Each DATA write assembles one frame and ciphertext. The fixed record size
// and this process-wide bound limit their storage while I/O is blocked.
// Control writes have their own slot on each binding.
var dataWriteSlots = make(chan struct{}, 64)

// takeDataSlot is called with the session locked. While waiting, let controls
// interrupt the wait and recheck ownership before committing a first attempt.
func (b *activeBinding) takeDataSlot() bool {
	select {
	case dataWriteSlots <- struct{}{}:
		return true
	default:
	}
	e := b.engine
	e.mu.Unlock()
	select {
	case dataWriteSlots <- struct{}{}:
		e.mu.Lock()
		if e.active == b && e.state != session.StateClosed {
			return true
		}
		<-dataWriteSlots
		return false
	case <-b.writer:
	case <-b.ctx.Done():
	}
	e.mu.Lock()
	return false
}

func (b *activeBinding) writeLoop() {
	e := b.engine
	if b.first.Kind != 0 {
		ctx, cancel := context.WithDeadline(b.ctx, b.firstDeadline)
		err := b.link.WriteControl(ctx, b.first)
		cancel()
		if err != nil {
			e.disconnect(b, err)
			return
		}
	}
	for {
		job, active := e.nextWrite(b)
		if !active {
			return
		}
		switch {
		case job.prepare:
			e.prepare(b, job)
		case job.item != nil:
			err := b.link.WriteData(b.ctx, job.item.body, job.item.seq, job.ack)
			<-dataWriteSlots
			e.finishWrite(b, job, err)
			if err != nil {
				e.disconnect(b, err)
				return
			}
		case job.control.Kind != 0:
			err := b.link.WriteControl(b.ctx, job.control)
			if err != nil {
				e.disconnect(b, err)
				return
			}
			if job.control.Kind == wire.Close {
				// Some ordered links queue writes locally. Keep the final
				// record alive until peer EOF or the existing close deadline.
				<-b.ctx.Done()
				return
			}
			if job.control.Kind == wire.ResumeDone {
				e.mu.Lock()
				if e.active == b {
					b.writingDone, b.localDone = false, true
					e.completeResume(b)
				}
				e.mu.Unlock()
			}
		default:
			select {
			case <-b.writer:
			case <-b.ctx.Done():
				return
			}
		}
	}
}
