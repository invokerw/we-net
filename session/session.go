// Package session defines the application contract for a logical game session.
package session

import (
	"context"
	"errors"
)

type ID [16]byte

// EventHandler handles one or more logical sessions on either endpoint.
// OnOpen runs first and OnClose runs last for each logical session. Recovery
// notifications run in order and can overlap OnMessage. Different sessions
// can call the same handler concurrently.
type EventHandler interface {
	// OnOpen runs once after the first binding, even when established via
	// RESUME. Its context survives recovery and is cancelled at logical close.
	// Return before waiting for application replies delivered by OnMessage.
	OnOpen(ctx context.Context, s Session)

	// OnMessage receives one decoded payload, which the application may retain
	// or modify. Returning an error ends the session and passes it to OnClose.
	OnMessage(ctx context.Context, s Session, payload []byte) error
	// OnDisconnect reports the loss of an established link once per outage.
	// The session and its application context remain available for recovery.
	OnDisconnect(s Session, cause error)
	// OnReconnect reports a new link for the same session. Replay may still be
	// in progress. New sends queue behind the frozen replay range.
	OnReconnect(s Session)
	// OnResumeComplete follows OnReconnect once both peers have successfully
	// handled all messages through their replay boundaries. Pending messages
	// are released for their first write at this point. An interrupted
	// recovery has no completion event. The initial binding only calls OnOpen.
	OnResumeComplete(s Session)
	// OnClose runs once when an opened session ends, including failed recovery.
	// A normal close has a nil cause.
	OnClose(s Session, cause error)
}

// BuiltinHandler provides the default implementations shared by both endpoints.
type BuiltinHandler struct{}

func (BuiltinHandler) OnOpen(context.Context, Session)                  {}
func (BuiltinHandler) OnMessage(context.Context, Session, []byte) error { return nil }
func (BuiltinHandler) OnClose(Session, error)                           {}
func (BuiltinHandler) OnDisconnect(Session, error)                      {}
func (BuiltinHandler) OnReconnect(Session)                              {}
func (BuiltinHandler) OnResumeComplete(Session)                         {}

var (
	ErrTooLarge   = errors.New("session: message or batch exceeds capacity")
	ErrWouldBlock = errors.New("session: operation would block")
)

// Session survives changes of the underlying link. Sends may be concurrent.
// Incoming messages are delivered through OnMessage.
type Session interface {
	ID() ID
	// Context returns the application value stored on this logical session,
	// initially nil. The value survives link recovery.
	Context() any
	// SetContext replaces the value. Access to the slot is safe for concurrent
	// use. The application synchronizes access to the contents of the value.
	SetContext(value any)
	// Send copies one payload into the local queue, waiting for capacity or ctx.
	// Only pending first writes consume capacity. A send waiting across a
	// disconnect returns ErrWouldBlock. While offline or recovering, sends
	// that cannot fit immediately also return ErrWouldBlock.
	Send(ctx context.Context, payload []byte) error
	// TrySend returns ErrWouldBlock immediately when sending would wait for capacity.
	TrySend(payload []byte) error
	// Close stops new sends and waits for the peer to admit queued messages.
	// If ctx expires during the drain, Close ends the session and returns ctx.Err().
	// If a first write may depend on a handler returning, even after a
	// disconnect while waiting for ACK, Close with the callback context or
	// a child returns ErrWouldBlock and continues in the background under ctx.
	// A context without a deadline gets the same protection when inbound
	// messages or replay are pending. Cancelling ctx stops the drain.
	// Handle ErrWouldBlock inside OnMessage and return nil to let replay finish.
	Close(ctx context.Context) error
}

// BatchSender is an optional Session capability. SendBatch copies the whole
// batch into the queue in order, or returns an error without enqueuing any of it.
// The same capacity rule as Send applies.
type BatchSender interface {
	SendBatch(ctx context.Context, payloads [][]byte) error
}
