package session

import "errors"

// Limits 配置本端的队列容量和重放历史深度，会话两端可独立设置。
type Limits struct {
	SendMessages    int // 等待首次发送的消息槽位数
	ReceiveMessages int // 接收队列槽位数，每个槽位容纳一条消息
	ReplayMessages  int // 已尝试发送的消息最多保留多少条用于重放，0 表示跟随 SendMessages
}

// DefaultLimits 返回默认配置，待发和接收队列各有 64 个槽位，重放历史深度跟随待发容量。
func DefaultLimits() Limits {
	return Limits{SendMessages: 64, ReceiveMessages: 64}
}

// Validate 检查收发队列容量是否为正数，以及重放历史深度是否非负。
func (l Limits) Validate() error {
	if l.SendMessages < 1 || l.ReceiveMessages < 1 {
		return errors.New("session: queue capacities must be positive")
	}
	if l.ReplayMessages < 0 {
		return errors.New("session: replay depth cannot be negative")
	}
	return nil
}
