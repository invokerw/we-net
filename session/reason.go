package session

// Reason 是 REJECT 和 CLOSE 帧携带的原因码。
type Reason uint16

const (
	AuthDenied         Reason = iota + 1 // 会话恢复令牌无效
	SessionGone                          // 会话不存在、已过期或不允许恢复
	CursorMismatch                       // 双向游标不一致或重放历史不足，无法补齐缺口
	Incompatible                         // 通信参数不兼容
	Busy                                 // 当前会话已有绑定或候选连接，暂时无法接管
	Shutdown                             // 服务端正在停服
	Normal                               // 协议层正常关闭，业务回调错误由本端另行传递
	ProtocolError                        // 帧格式、序号或状态不符合协议约定
	EncryptionMismatch                   // 加密模式、身份验证或换钥校验不符合要求
	ReceiveQueueFull                     // 按序到达的新消息无法进入接收队列
)

// Valid 判断原因码是否在协议定义的范围内，具体帧类型另有约束。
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
