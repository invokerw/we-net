package protocol

import (
	"context"
	"errors"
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
var _ session.Session = (*Engine)(nil)

// Engine owns one endpoint of both ordered streams. The mutex is the commit
// point for enqueue, acknowledgement, quota accounting and binding changes.
type Engine struct {
	mu                     sync.Mutex
	id                     session.ID
	limits                 session.Limits
	codec                  *wire.DataCodec
	sendBudget, recvBudget *Budget
	state                  session.State
	reason                 session.Reason
	active                 *activeBinding
	running                int // includes retired bindings finishing I/O
	idle                   notification

	tx                       []*sendEntry
	txLast, txTried, txAck   uint64
	sendBytes, inflightBytes int
	sendChanged              notification

	recv              []session.Received
	rx                uint64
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
	return &Engine{
		id: id, limits: limits, codec: codec, state: session.StateOpening,
		sendBudget: sendBudget, recvBudget: recvBudget,
		tx:   make([]*sendEntry, limits.SendMessages),
		recv: make([]session.Received, limits.ReceiveMessages),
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
	s := e.stats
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

// Activate commits a fresh authenticated binding and the peer's receive cursor.
// It takes ownership of link on success. Only the committed binding may publish
// I/O results. Data queued before activation is subject to its first flow ACK.
func (e *Engine) Activate(link ActiveLink, peerRx uint64) error {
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
	if peerRx < e.txAck || peerRx > e.txTried {
		return session.CursorMismatch
	}
	e.acknowledge(peerRx)
	b := newActiveBinding(link, e.rx, peerRx, e.txTried)
	e.active, e.state = b, session.StateActive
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
		e.unbind(b)
	}
	e.mu.Unlock()
	if b != nil {
		b.stop()
	}
}

func (e *Engine) unbind(b *activeBinding) {
	if e.active == b {
		e.active = nil
		if e.state != session.StateClosed {
			e.state = session.StateDetached
		}
	}
}

func (e *Engine) disconnect(b *activeBinding) {
	e.mu.Lock()
	e.unbind(b)
	e.mu.Unlock()
	b.stop()
}

// terminate wakes business callers immediately. The writer and timer own the
// bounded best-effort CLOSE exchange, independently of the application queues.
func (e *Engine) terminate(reason session.Reason) {
	if e.state == session.StateClosed {
		return
	}
	e.state, e.reason = session.StateClosed, reason
	for _, item := range e.tx {
		if item != nil {
			e.releaseEntry(item)
		}
	}
	e.tx, e.recv = nil, nil
	e.recvBudget.release(e.recvBytes)
	e.recvBytes, e.queued, e.inflightBytes = 0, 0, 0
	e.sendChanged.wake()
	e.recvChanged.wake()
	if b := e.active; b != nil {
		b.closeBy = time.Now().Add(closeGrace)
		wake(b.writer)
		wake(b.timer)
	}
}

func (e *Engine) Close(ctx context.Context) error {
	e.mu.Lock()
	e.terminate(session.Normal)
	if e.running == 0 {
		e.mu.Unlock()
		return nil
	}
	b, idle := e.active, e.idle.watch()
	e.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		if b != nil {
			e.disconnect(b)
		}
		return ctx.Err()
	}
}
