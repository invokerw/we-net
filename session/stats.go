package session

import "time"

type State uint8

const (
	StateOpening State = iota + 1
	StateActive
	StateDetached
	StateResuming
	StateClosed
	// StateRecovering has a live link. Only replay DATA and controls can be sent.
	StateRecovering
)

// Stats is a snapshot of one logical session. Acked counts messages admitted
// by the peer. AckChanged closes on the next advance or at logical close and
// is nil in the final snapshot.
type Stats struct {
	State        State           `json:"state"`
	CloseReason  Reason          `json:"close_reason,omitempty"`
	Enqueued     uint64          `json:"enqueued"`
	Sent         uint64          `json:"sent"`
	Acked        uint64          `json:"acked"`
	Retransmits  uint64          `json:"retransmits"`
	Received     uint64          `json:"received"`
	Duplicates   uint64          `json:"duplicates"`
	Inflight     uint64          `json:"inflight"`       // attempted minus acknowledged, including evicted history
	SendBufBytes uint64          `json:"send_buf_bytes"` // pending, retained history and pinned payloads counted once
	RecvBufBytes uint64          `json:"recv_buf_bytes"`
	RTT          time.Duration   `json:"rtt"`
	AckChanged   <-chan struct{} `json:"-"`
}

// Diagnostics provides a read-only snapshot for monitoring a Session.
type Diagnostics interface {
	Stats() Stats
}
