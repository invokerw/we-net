// Package session defines the application contract for a logical game session.
package session

import (
	"context"
	"errors"
	"time"
)

type ID [16]byte

type Message struct {
	ID         uint32 // Nonzero application message ID.
	Payload    []byte
	NoCompress bool
}

// Received owns its payload. The caller may retain and modify it across reads.
type Received struct {
	Seq     uint64
	ID      uint32
	Payload []byte
}

type Codec interface {
	Marshal(msg Message) ([]byte, error)
	Unmarshal(id uint32, payload []byte) (any, error)
}

type State uint8

const (
	StateOpening State = iota + 1
	StateActive
	StateDetached
	StateResuming
	StateClosed
)

var (
	ErrInvalidMessage = errors.New("session: invalid message ID")
	ErrTooLarge       = errors.New("session: message or batch exceeds capacity")
	ErrWouldBlock     = errors.New("session: no send capacity available")
	ErrInvalidSeq     = errors.New("session: invalid sequence number")
)

type Stats struct {
	Sent         uint64        `json:"sent"`
	Acked        uint64        `json:"acked"`
	Retransmits  uint64        `json:"retransmits"`
	Received     uint64        `json:"received"`
	Duplicates   uint64        `json:"duplicates"`
	Inflight     uint64        `json:"inflight"`
	SendBufBytes uint64        `json:"send_buf_bytes"`
	RecvBufBytes uint64        `json:"recv_buf_bytes"`
	RTT          time.Duration `json:"rtt"`
}

// Session survives changes of the underlying link. Sends may be concurrent.
// Recv and RecvBatch share one FIFO consumer.
type Session interface {
	ID() ID
	State() State
	// Send copies the payload into the send buffer and returns its sequence number.
	Send(ctx context.Context, msg Message) (uint64, error)
	// SendBatch commits the entire batch in order or consumes no sequence numbers.
	SendBatch(ctx context.Context, msgs []Message) (firstSeq uint64, err error)
	// TrySend returns ErrWouldBlock when waiting for capacity would be necessary.
	TrySend(msg Message) (uint64, error)
	// WaitAck waits until the peer has enqueued the message.
	WaitAck(ctx context.Context, seq uint64) error
	Recv(ctx context.Context) (Received, error)
	// RecvBatch waits for one message, then fills dst with available messages.
	// An empty dst returns immediately.
	RecvBatch(ctx context.Context, dst []Received) (n int, err error)
	Close(ctx context.Context) error
	Stats() Stats
}
