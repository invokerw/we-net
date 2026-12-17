package session

import "errors"

// Limits configures local queues independently on each side of a session.
type Limits struct {
	SendMessages    int // 等待首次发送的消息槽位数
	ReceiveMessages int // 接收队列槽位数，每个槽位容纳一条消息
	ReplayMessages  int // 已尝试发送的消息最多保留多少条用于重放，0 表示跟随 SendMessages
}

func DefaultLimits() Limits {
	return Limits{SendMessages: 64, ReceiveMessages: 64}
}

func (l Limits) Validate() error {
	if l.SendMessages < 1 || l.ReceiveMessages < 1 {
		return errors.New("session: queue capacities must be positive")
	}
	if l.ReplayMessages < 0 {
		return errors.New("session: replay depth cannot be negative")
	}
	return nil
}
