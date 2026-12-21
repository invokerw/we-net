package session

import "time"

// State 表示逻辑会话的当前阶段。链路断开后，会话仍可在宽限期内恢复。
type State uint8

// Opening       创建会话
// │
// ▼
// Active（在线）◄─────────────┐
// │                           │
// │ 断线                      │
// ▼                           │
// Detached（离线）            │
// │                           │
// │ 预留新链路                │
// ▼                           │
// Resuming（等待提交）        │
// │                           │
// │ 提交绑定                  │
// ▼                           │
// Recovering（补发中）────────┘
//            双方完成补发
// Closed        最终关闭

const (
	StateOpening State = iota + 1
	StateActive
	StateDetached
	StateResuming
	StateClosed
	// StateRecovering 表示链路已恢复，此时只能补发 DATA 和发送控制帧。
	StateRecovering
)

// Stats 是单个逻辑会话的统计快照。消息计数在重连后继续累加，RTT 只反映当前链路。
type Stats struct {
	State        State           `json:"state"`                  // 采集快照时的会话状态
	CloseReason  Reason          `json:"close_reason,omitempty"` // 会话最终关闭原因，关闭前为 0
	Enqueued     uint64          `json:"enqueued"`               // 本端累计入队的消息数，含尚未写出的消息
	Sent         uint64          `json:"sent"`                   // 成功写出的 DATA 帧数，含补发
	Acked        uint64          `json:"acked"`                  // 对端已确认入队的消息数，不代表业务已处理
	Retransmits  uint64          `json:"retransmits"`            // Sent 中成功补发的帧数
	Received     uint64          `json:"received"`               // 本端去重后按序接收入队的消息数
	Duplicates   uint64          `json:"duplicates"`             // 本端收到并丢弃的重复 DATA 帧数
	Inflight     uint64          `json:"inflight"`               // 已尝试发送但尚未确认的消息数，含已淘汰的历史，关闭后归零
	SendBufBytes uint64          `json:"send_buf_bytes"`         // 待发、历史和写协程仍持有的载荷字节数，每份载荷只计一次
	RecvBufBytes uint64          `json:"recv_buf_bytes"`         // 接收队列持有的载荷字节数，不含已交给回调的消息
	RTT          time.Duration   `json:"rtt"`                    // 当前链路的平滑往返时间，无样本时为 0
	AckChanged   <-chan struct{} `json:"-"`                      // Acked 增加或会话关闭时关闭，最终快照中为 nil
}

// Diagnostics 提供只读统计快照，用于监控 Session。
type Diagnostics interface {
	// Stats 返回当前快照。收到 AckChanged 通知后，重新调用可获取新进度并继续订阅。
	Stats() Stats
}
