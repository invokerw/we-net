package session

import "errors"

// Limits specifies the negotiated local receive limit and per-session queue capacities.
// Use DefaultLimits as the starting point for WithLimits.
type Limits struct {
	MaxPlain                        int
	SendMessages, SendBytes         int
	InflightMessages, InflightBytes int
	ReceiveMessages, ReceiveBytes   int
}

func DefaultLimits() Limits {
	return Limits{MaxPlain: 60 * 1024, SendMessages: 512, SendBytes: 1 << 20, InflightMessages: 64, InflightBytes: 256 << 10, ReceiveMessages: 256, ReceiveBytes: 512 << 10}
}

func (l Limits) Validate() error {
	if l.MaxPlain < 1 || l.MaxPlain > 65497 || l.SendMessages < 1 || l.SendBytes < 1 || l.InflightMessages < 1 || l.InflightBytes < 1 || l.ReceiveMessages < 1 || l.ReceiveBytes < l.MaxPlain {
		return errors.New("session: invalid receive limit or queue capacity")
	}
	return nil
}
