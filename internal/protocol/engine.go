package protocol

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// ActiveLink carries validated frames after the READY exchange. Each binding
// has one reader and one writer. Close must interrupt both directions.
type ActiveLink interface {
	ReadActive(context.Context, *wire.DataCodec) (ActiveFrame, error)
	WriteData(context.Context, wire.DataBody, uint64, uint64) error
	WriteControl(context.Context, wire.Control) error
	Close() error
}

var _ ActiveLink = (*Binding)(nil)

// Engine owns one endpoint of both ordered streams. The mutex is the commit
// point for enqueue, acknowledgement, quota accounting and binding changes.
type Engine struct {
	mu          sync.Mutex
	id          session.ID
	appContext  any
	codec       *wire.DataCodec
	state       session.State
	reason      session.Reason
	active      *activeBinding
	running     int // includes retired bindings finishing I/O
	idle        notification
	lifecycle   lifecycle
	events      *Dispatcher
	changes     *Changes
	drainReason session.Reason

	tx sendBuffer
	rx recvBuffer

	reservedRx, reservedLast uint64 // promises made before READY
	replayPending            bool   // preserve the cutoff across interrupted replay
	deferredLast             uint64 // tail released by the last completion, pinned until ACK
	stats                    session.Stats
}

func NewEngine(id session.ID, limits session.Limits, codec *wire.DataCodec, sendBudget, recvBudget *Budget) (*Engine, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if codec == nil || codec.LocalMaxPlain() != limits.MaxPlain {
		return nil, session.Incompatible
	}
	peer := codec.PeerMaxPlain()
	if limits.SendBytes < peer || limits.InflightBytes < peer || !sendBudget.fits(peer) || !recvBudget.fits(limits.MaxPlain) {
		return nil, session.Incompatible
	}
	maxHistory := limits.SendBytes / peer
	if sendBudget != nil {
		maxHistory = min(maxHistory, sendBudget.limit/peer)
	}
	if limits.ReplayMessages == 0 {
		limits.ReplayMessages = min(session.DefaultReplayMessages, limits.SendMessages, maxHistory)
	}
	if limits.ReplayMessages > maxHistory {
		return nil, session.Incompatible
	}
	return &Engine{
		id: id, codec: codec, state: session.StateOpening,
		tx: newSendBuffer(limits, sendBudget),
		rx: newRecvBuffer(limits, recvBudget),
	}, nil
}

func (e *Engine) ID() session.ID { return e.id }
func (e *Engine) State() session.State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

func (e *Engine) Stats() session.Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statsLocked()
}

func (e *Engine) statsLocked() session.Stats {
	s := e.stats
	s.State, s.CloseReason, s.Enqueued = e.state, e.reason, e.tx.last
	s.Acked, s.Received = e.tx.ack, e.rx.received
	s.SendBufBytes, s.RecvBufBytes = uint64(e.tx.bytes), uint64(e.rx.bytes)
	if e.state != session.StateClosed {
		s.Inflight = e.tx.tried - e.tx.ack
	}
	if e.active != nil {
		s.RTT = e.active.srtt
	}
	return s
}

// Activate binds a link without a READY exchange, assuming both directions open.
func (e *Engine) Activate(link ActiveLink, peerRx uint64) error {
	return e.Commit(link, wire.Control{Ack: peerRx}, wire.Control{}, time.Time{})
}

// Detach fences the current reader, writer and timer before interrupting I/O.
func (e *Engine) Detach() {
	e.mu.Lock()
	b := e.active
	if b != nil {
		e.unbind(b, net.ErrClosed)
	}
	e.mu.Unlock()
	if b != nil {
		b.stop()
	}
}

func (e *Engine) unbind(b *activeBinding, cause error) {
	if e.active == b {
		e.active = nil
		if e.drainReason == session.Shutdown {
			e.terminate(session.Shutdown)
		} else if e.state != session.StateClosed {
			e.detach(cause)
		}
	}
}

func (e *Engine) disconnect(b *activeBinding, cause error) {
	e.mu.Lock()
	e.unbind(b, cause)
	e.mu.Unlock()
	b.stop()
}

// terminate wakes business callers immediately. The writer and timer own the
// bounded best-effort CLOSE exchange, independently of the application queues.
func (e *Engine) terminate(reason session.Reason) {
	e.finish(reason, false)
}

// An orderly peer CLOSE follows the last inbound DATA on the same link.
// Leave that backlog with the receiver until its callbacks have consumed it.
func (e *Engine) finish(reason session.Reason, deliverReceived bool) {
	if e.state == session.StateClosed {
		return
	}
	e.reason = reason
	e.transition(session.StateClosed, reason)
	e.tx.discard()
	if !deliverReceived || e.rx.queued == 0 {
		e.rx.discard()
	}
	e.tx.changed.wake()
	e.rx.changed.wake()
	e.tx.ackChanged.wake()
	if b := e.active; b != nil {
		b.closeBy = time.Now().Add(closeGrace)
		wake(b.writer)
		wake(b.timer)
	}
}

// Close also releases unread inbound DATA when disposing of a raw engine.
func (e *Engine) Close(ctx context.Context) error {
	err := e.End(ctx, session.Normal)
	e.ReleaseReceived()
	return err
}

func (e *Engine) End(ctx context.Context, reason session.Reason) error {
	e.mu.Lock()
	if reason == session.Normal && e.drainReason == session.Shutdown {
		reason = session.Shutdown
	}
	e.terminate(reason)
	if e.running == 0 {
		e.mu.Unlock()
		return nil
	}
	b, idle := e.active, e.idle.watch()
	e.mu.Unlock()
	err := e.WaitForClose(ctx, idle)
	if err != nil && b != nil {
		e.disconnect(b, err)
	}
	return err
}
