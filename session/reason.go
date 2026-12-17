package session

// Reason is the reason code carried by REJECT and CLOSE.
type Reason uint16

const (
	AuthDenied Reason = iota + 1 // invalid session recovery token
	SessionGone
	CursorMismatch
	Incompatible
	Busy
	Shutdown
	Normal
	ProtocolError
	EncryptionMismatch
	ReceiveQueueFull // an in-order message could not enter the receive queue
)

func (r Reason) Valid() bool { return r >= AuthDenied && r <= ReceiveQueueFull }
func (r Reason) Error() string {
	switch r {
	case AuthDenied:
		return "authentication denied"
	case SessionGone:
		return "session gone"
	case CursorMismatch:
		return "cursor mismatch"
	case Incompatible:
		return "incompatible session parameters"
	case Busy:
		return "endpoint busy"
	case Shutdown:
		return "server shutdown"
	case Normal:
		return "session closed"
	case ProtocolError:
		return "protocol error"
	case EncryptionMismatch:
		return "incompatible encryption settings"
	case ReceiveQueueFull:
		return "receive queue full"
	default:
		return "unknown session reason"
	}
}
