package session

import "errors"

// DefaultReplayMessages is the default per-direction history depth.
const DefaultReplayMessages = 16

// Limits specifies the negotiated local receive limit and per-session queue capacities.
// Use DefaultLimits as the starting point for WithLimits.
type Limits struct {
	// ReplayMessages retains the latest numbered sends, including acknowledged sends.
	// Zero selects up to DefaultReplayMessages within the negotiated send capacity.
	ReplayMessages                  int
	MaxPlain                        int
	SendMessages, SendBytes         int
	InflightMessages, InflightBytes int
	ReceiveMessages, ReceiveBytes   int
}

func DefaultLimits() Limits {
	return Limits{MaxPlain: 60 * 1024, SendMessages: 512, SendBytes: 1 << 20, InflightMessages: 64, InflightBytes: 256 << 10, ReceiveMessages: 256, ReceiveBytes: 512 << 10}
}

func (l Limits) Validate() error {
	if l.ReplayMessages < 0 || l.MaxPlain < 1 || l.MaxPlain > 65497 || l.SendMessages < 1 || l.SendBytes < 1 || l.InflightMessages < 1 || l.InflightBytes < 1 || l.ReceiveMessages < 1 || l.ReceiveBytes < l.MaxPlain {
		return errors.New("session: invalid receive limit or queue capacity")
	}
	return nil
}
