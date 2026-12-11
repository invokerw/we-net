// Package session defines the application contract for a logical game session.
package session

import (
	"context"
	"errors"
)

type ID [16]byte

// Callbacks run serially for one logical session, independently of protocol I/O.
// OnOpen runs once. Its context lives through link recovery and is cancelled
// at logical close. OnMessage receives one decoded payload in order, which
// the application may retain or modify. Returning an error ends this session
// and passes the error to OnClose. OnClose receives nil on a normal close.
// Callbacks may be left nil.
type Callbacks struct {
	OnOpen    func(context.Context, Session)
	OnMessage func(context.Context, Session, []byte) error
	OnClose   func(Session, error)
}

var (
	ErrTooLarge   = errors.New("session: message or batch exceeds capacity")
	ErrWouldBlock = errors.New("session: no send capacity available")
)

// Session survives changes of the underlying link. Sends may be concurrent.
// Incoming messages are delivered through OnMessage.
type Session interface {
	ID() ID
	// Send copies one payload into the local queue, waiting for capacity or ctx.
	Send(ctx context.Context, payload []byte) error
	// TrySend returns ErrWouldBlock immediately when sending would wait for capacity.
	TrySend(payload []byte) error
	// Close stops new sends and waits for the peer to admit queued messages.
	// If ctx expires during the drain, Close ends the session and returns ctx.Err().
	Close(ctx context.Context) error
}

// BatchSender is an optional Session capability. SendBatch copies the whole
// batch into the queue in order, or returns an error without enqueuing any of it.
type BatchSender interface {
	SendBatch(ctx context.Context, payloads [][]byte) error
}
