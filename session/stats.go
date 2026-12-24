package session

import "time"

// State 表示逻辑会话的当前阶段。链路断开后，会话仍可在宽限期内恢复。
type State uint8

const (
	StateOpening  State = iota + 1 // 首次握手
	StateActive                    // 握手已提交，允许正常收发
	StateDetached                  // 断线后等待恢复，包括握手期间的双向补发
	StateClosed                    // 逻辑会话已结束
)

// Stats 是单个逻辑会话的统计快照。消息计数在重连后继续累加，RTT 只反映当前链路。
type Stats struct {
	State        State         `json:"state"`                  // 采集快照时的会话状态
	CloseReason  Reason        `json:"close_reason,omitempty"` // 会话最终关闭原因，关闭前为 0
	Enqueued     uint64        `json:"enqueued"`               // 本端累计入队的消息数，含尚未写出的消息
	Sent         uint64        `json:"sent"`                   // 成功写出的 DATA 帧数，含补发
	Acked        uint64        `json:"acked"`                  // 对端已确认入队的消息数，不代表业务已处理
	Retransmits  uint64        `json:"retransmits"`            // Sent 中成功补发的帧数
	Received     uint64        `json:"received"`               // 本端去重后按序接收入队的消息数
	Duplicates   uint64        `json:"duplicates"`             // 本端收到并丢弃的重复 DATA 帧数
	Inflight     uint64        `json:"inflight"`               // 已尝试发送但尚未确认的消息数，含已淘汰的历史，关闭后归零
	SendBufBytes uint64        `json:"send_buf_bytes"`         // 历史和当前链路待写 DATA 的原始载荷总字节数，同一条只计一次
	RecvBufBytes uint64        `json:"recv_buf_bytes"`         // 接收队列持有的载荷字节数，不含已交给回调的消息
	RTT          time.Duration `json:"rtt"`                    // 当前链路的平滑往返时间，无样本时为 0
}

// Diagnostics 提供只读统计快照，用于监控 Session。
type Diagnostics interface {
	// Stats 返回当前快照。
	Stats() Stats
}
