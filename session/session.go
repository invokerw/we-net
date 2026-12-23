// Package session 定义游戏逻辑会话的应用层接口。
package session

import (
	"context"
	"errors"
)

// ID 是服务端分配的逻辑会话标识。断线恢复沿用原 ID，恢复请求还需提供令牌。
type ID [16]byte

// EventHandler 可在客户端或服务端处理一个或多个逻辑会话的事件。
// 每个会话最先调用 OnOpen，最后调用 OnClose。断线和恢复通知按序触发，
// 可以与 OnMessage 并发执行。不同会话可以并发调用同一个处理器。
type EventHandler interface {
	// OnOpen 在首次绑定链路后调用一次，即使首次绑定通过 RESUME 完成。
	// 恢复时沿用同一个 ctx，逻辑会话关闭时才取消它。
	// 请先从 OnOpen 返回，再通过 OnMessage 接收业务应答。
	OnOpen(ctx context.Context, s Session)

	// OnMessage 每次接收一条解码后的载荷，应用可以保留或修改它。
	// 返回错误会结束会话，并将该错误传给 OnClose。
	OnMessage(ctx context.Context, s Session, payload []byte) error
	// OnDisconnect 在已建立的链路断开时触发，每段离线期只通知一次。
	// 会话及其业务上下文会保留，供恢复时继续使用。
	OnDisconnect(s Session, cause error)
	// OnReconnect 表示原会话已绑定新链路，此时可能仍在补发。
	// 新消息排在已确定的补发区间之后。
	OnReconnect(s Session)
	// OnResumeComplete 在 OnReconnect 之后触发，表示双方都已成功处理完补发消息。
	// 此时待发消息才能首次写出。恢复中断时不触发完成通知。首次绑定只调用 OnOpen。
	OnResumeComplete(s Session)
	// OnClose 在已打开的会话结束时调用一次，包括恢复失败的情况。
	// 正常关闭时 cause 为 nil。
	OnClose(s Session, cause error)
}

// BuiltinHandler 提供客户端和服务端共用的默认事件处理方法。
type BuiltinHandler struct{}

func (BuiltinHandler) OnOpen(context.Context, Session)                  {}
func (BuiltinHandler) OnMessage(context.Context, Session, []byte) error { return nil }
func (BuiltinHandler) OnClose(Session, error)                           {}
func (BuiltinHandler) OnDisconnect(Session, error)                      {}
func (BuiltinHandler) OnReconnect(Session)                              {}
func (BuiltinHandler) OnResumeComplete(Session)                         {}

var (
	// ErrTooLarge 表示单条载荷超限，或整批消息条数超过 SendMessages。
	ErrTooLarge = errors.New("session: message or batch exceeds capacity")
	// ErrWouldBlock 表示发送无法立即入队，或关闭流程需让回调先返回。
	ErrWouldBlock = errors.New("session: operation would block")
)

// Session 在底层链路更换后仍然有效。应用可并发发送消息，
// 接收的消息通过 OnMessage 交付。
type Session interface {
	// ID 返回逻辑会话标识，底层链路更换后保持不变。
	ID() ID
	// Context 返回当前逻辑会话保存的业务值，初始为 nil，断线恢复后仍保留。
	Context() any
	// SetContext 替换会话保存的业务值。并发读取或替换该值是安全的，
	// 值内部数据的并发访问由应用自行同步。
	SetContext(value any)
	// Send 复制载荷并分配序号，在线时同时交给当前链路。等待首次写出的消息占用发送名额。
	// 每次入队都可能覆盖最早的历史。断线后若历史无法补齐缺口，恢复会因 CursorMismatch 失败。
	// 队列满时，Send 等待空位或 ctx 结束。等待期间若断线，返回 ErrWouldBlock。
	// 离线或恢复期间，无法立即入队时也返回 ErrWouldBlock。
	Send(ctx context.Context, payload []byte) error
	// TrySend 在需要等待队列空位时立即返回 ErrWouldBlock。
	TrySend(payload []byte) error
	// Close 停止接收新的发送请求，写完已排队的消息后发送 CLOSE，
	// 等待对端通过 CLOSE_OK 确认消息已进入其接收队列。业务回调可能尚未完成。
	// 排空期间若 ctx 到期，Close 会结束会话并返回 ctx.Err()。
	// 如果首次写出可能需要等待回调返回，使用回调上下文或其子上下文调用 Close 时，
	// Close 会返回 ErrWouldBlock，并在后台沿用传入的 ctx 继续排空。
	// 即使在排空期间才断线，也适用此规则。若仍有入站消息待处理或补发尚未完成，
	// 使用无截止时间的 ctx 也会受到同样的保护。取消 ctx 会中止排空。
	// 请在 OnMessage 内处理 ErrWouldBlock 并返回 nil，让补发继续。
	Close(ctx context.Context) error
}

// BatchSender 是 Session 的可选接口。SendBatch 按顺序将整批消息复制到队列，
// 出错时整批都不入队。队列容量规则与 Send 相同。
type BatchSender interface {
	SendBatch(ctx context.Context, payloads [][]byte) error
}
