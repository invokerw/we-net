// Package session 定义客户端与服务端共用的逻辑会话接口。
package session

import (
	"context"
	"errors"
	"math"
	"time"

	pb "github.com/invokerw/we-net/proto"
)

type State uint8

const (
	StateActive State = iota + 1
	StateDetached
	StateResuming
	StateClosed
)

var (
	ErrTooLarge        = errors.New("session: serialized GameData too large")
	ErrWouldBlock      = errors.New("session: send queue full")
	ErrClosed          = errors.New("session: closed")
	AuthDenied         = errors.New("session: authentication denied")
	Busy               = errors.New("session: temporarily unable to resume")
	SessionGone        = errors.New("session: unavailable or expired")
	CursorMismatch     = errors.New("session: missing history or unattempted acknowledgment")
	ProtocolError      = errors.New("session: invalid packet")
	EncryptionMismatch = errors.New("session: encryption mismatch")
	Shutdown           = errors.New("session: server shutdown")
)

// KickoutError 是收到踢出通知时传给 OnClose 的原因。
type KickoutError struct{ Notify *pb.KickoutNotify }

func (e *KickoutError) Error() string { return "session: kicked out: " + e.Notify.Reason.String() }

// Limits 按消息条数限制每个会话的恢复历史。
type Limits struct {
	SendMessages int // 环形历史保留的最近消息数，发送队列容量为其两倍
}

func DefaultLimits() Limits {
	return Limits{SendMessages: 1000}
}

func (l Limits) Validate() error {
	if l.SendMessages < 1 || l.SendMessages > min(math.MaxInt32, math.MaxInt/2) {
		return errors.New("session: invalid send history limit")
	}
	return nil
}

// Session 跨物理连接保留。Send 将字节包装为 data_type=0 的 GameData。
// 发送只保证本地接管。发送队列已满时返回 ErrWouldBlock，不消耗序号，可稍后重试。
// 恢复历史满时自动淘汰最旧消息。发送和关闭均不等待对端 ACK。
// 回调中用 RequestClose，回调外用 WaitClosed 等待 I/O 和回调退出。
// Kickout 只允许服务端使用。
type Session interface {
	ID() uint64
	UserID() string
	State() State
	Context() any
	SetContext(any)
	Send(context.Context, []byte) error
	SendGameData(context.Context, *pb.GameData) error
	Kickout(*pb.KickoutNotify) error
	RequestClose()
	WaitClosed(context.Context) error
	Close(context.Context) error
}

// EventHandler 的回调由同一会话的读协程串行执行。消息回调返回后才读取下一帧，
// 耗时处理会延迟心跳和后续 ACK。每次 OnOpen 对应一次 OnClose。
// 服务端等待同账号前一个会话退出时，已被替换或终止的登录不再发布回调。
type EventHandler interface {
	OnOpen(context.Context, Session)
	OnMessage(context.Context, Session, []byte) error
	OnDisconnect(Session, error)
	OnReconnect(Session)
	OnClose(Session, error)
}

// GameDataHandler 可选。实现后所有 APP 交给 OnGameData，保留类型号，不再调用 OnMessage。
type GameDataHandler interface {
	OnGameData(context.Context, Session, *pb.GameData) error
}

type BuiltinHandler struct{}

func (BuiltinHandler) OnOpen(context.Context, Session) {}

func (BuiltinHandler) OnMessage(context.Context, Session, []byte) error { return nil }

func (BuiltinHandler) OnDisconnect(Session, error) {}

func (BuiltinHandler) OnReconnect(Session) {}

func (BuiltinHandler) OnClose(Session, error) {}

type Diagnostics interface{ Stats() Stats }

// Stats 中 Acked 只统计对端累计确认的消息，淘汰历史不会推进确认。
// SendBufBytes 和 OldestUnacked 只统计环形历史中仍保留的包。
type Stats struct {
	State                                                    State
	Generation                                               uint64
	Enqueued, Sent, Acked, Retransmits, Received, Duplicates uint64
	SendBufBytes                                             int
	OldestUnacked                                            time.Duration
}
