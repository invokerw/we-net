package protocol

import (
	"context"
	"errors"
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
	mu                     sync.Mutex
	id                     session.ID
	appContext             any
	limits                 session.Limits
	codec                  *wire.DataCodec
	sendBudget, recvBudget *Budget
	state                  session.State
	reason                 session.Reason
	active                 *activeBinding
	running                int // includes retired bindings finishing I/O
	idle                   notification
	lifecycle              lifecycle
	drainReason            session.Reason

	tx                       []*sendEntry
	txLast, txTried, txAck   uint64
	txFloor                  uint64 // the ring owns (txFloor, txLast]
	reservedRx, reservedLast uint64 // promises made before READY
	replayPending            bool   // preserve the cutoff across interrupted replay
	deferredLast             uint64 // tail released by the last completion, pinned until ACK
	sendBytes, inflightBytes int
	entries                  int // includes ring entries pinned by retiring writers
	sendChanged              notification
	ackChanged               notification

	recv              []wire.Received
	rx, handled       uint64 // contiguous admission and successful OnMessage return
	queued, recvBytes int
	paused            bool
	recvChanged       notification
	stats             session.Stats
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
		id: id, limits: limits, codec: codec, state: session.StateOpening,
		sendBudget: sendBudget, recvBudget: recvBudget,
		tx:   make([]*sendEntry, max(limits.SendMessages, limits.ReplayMessages)),
		recv: make([]wire.Received, limits.ReceiveMessages),
	}, nil
}

func (e *Engine) ID() session.ID { return e.id }
func (e *Engine) State() session.State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

// Cursors is the coherent snapshot used by the endpoint's binding handshake.
type Cursors struct{ TxLast, TxTried, TxAck, Rx uint64 }

func (e *Engine) Cursors() Cursors {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Cursors{e.txLast, e.txTried, e.txAck, e.rx}
}

func (e *Engine) Stats() session.Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statsLocked()
}

func (e *Engine) statsLocked() session.Stats {
	s := e.stats
	s.State, s.CloseReason, s.Enqueued = e.state, e.reason, e.txLast
	s.Acked, s.Received = e.txAck, e.rx
	s.SendBufBytes, s.RecvBufBytes = uint64(e.sendBytes), uint64(e.recvBytes)
	if e.state != session.StateClosed {
		s.Inflight = e.txTried - e.txAck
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

// Ready reports the current receive flow and the outbound tail frozen by Reserve.
// Keep this snapshot until Commit, even if the application consumes more DATA.
func (e *Engine) Ready(kind wire.Kind, epoch uint64) wire.Control {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Global receive quota may have become available while detached.
	e.resumeReceive(nil)
	f := wire.Control{Kind: kind, Epoch: epoch, Ack: e.rx, Flags: e.recvFlags()}
	if e.state == session.StateResuming {
		f.ReplayEnd = e.reservedLast
	}
	return f
}

// Commit publishes the peer's cursor and receive flow. The client has already
// sent its local READY. The server must write its local READY_OK before DATA.
func (e *Engine) Commit(link ActiveLink, peer, local wire.Control, deadline time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return e.reason
	}
	if e.active != nil {
		return session.Busy
	}
	if link == nil {
		return errors.New("protocol: nil active link")
	}
	peerRx := peer.Ack
	if peerRx < e.txAck || peerRx > e.txTried || peerRx < e.txFloor {
		return session.CursorMismatch
	}
	var replayEnd uint64
	switch e.state {
	case session.StateResuming:
		if peerRx != e.reservedRx || peer.ReplayEnd < e.rx {
			return session.CursorMismatch
		}
		if peer.Epoch <= 1 {
			return session.ProtocolError
		}
		replayEnd = e.reservedLast
	case session.StateDetached:
		if e.replayPending || peerRx < e.resumeFloor() {
			return session.CursorMismatch
		}
		replayEnd = e.txLast
	}
	e.acknowledge(peerRx)
	b := newActiveBinding(link, e.rx, peerRx, replayEnd)
	b.peerPaused = peer.Flags == wire.Paused
	if local.Kind == wire.ReadyOK {
		b.first, b.firstDeadline = local, deadline
	}
	// A dequeue between Ready and Commit can reopen a paused receiver while
	// there is no writer to notify. Only advertise again if the snapshot changed.
	b.ackNow = local.Flags != e.recvFlags()
	e.active = b
	if e.state == session.StateResuming {
		b.epoch, b.peerReplayEnd = peer.Epoch, peer.ReplayEnd
		e.transition(session.StateRecovering, nil)
		// Wake pre-existing capacity waiters, including an in-flight handler.
		e.sendChanged.wake()
	} else {
		e.transition(session.StateActive, nil)
	}
	e.resumeReceive(b)
	e.running++
	go e.run(b)
	return nil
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
	for _, item := range e.tx {
		if item != nil {
			e.releaseEntry(item)
		}
	}
	e.tx, e.inflightBytes = nil, 0
	if !deliverReceived || e.queued == 0 {
		e.discardReceived()
	}
	e.sendChanged.wake()
	e.recvChanged.wake()
	e.ackChanged.wake()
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
