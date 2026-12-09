package session

// Reason is the v1 reason code carried by REJECT and CLOSE.
type Reason uint16

const (
	AuthDenied Reason = iota + 1
	SessionGone
	CursorMismatch
	Incompatible
	Busy
	Shutdown
	Normal
	ProtocolError
)

func (r Reason) Valid() bool { return r >= AuthDenied && r <= ProtocolError }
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
	default:
		return "unknown session reason"
	}
}
