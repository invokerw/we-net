// Package session 定义客户端与服务端共用的逻辑会话。
package session

import (
	"errors"

	pb "github.com/invokerw/we-net/proto"
)

type State int32

const (
	StateConnected State = iota + 1
	StateDisconnected
	StateResuming
	StateClosed
)

var (
	ErrTooLarge        = errors.New("session: message too large")
	ErrClosed          = errors.New("session: closed")
	AuthDenied         = errors.New("session: authentication denied")
	Busy               = errors.New("session: temporarily unable to resume")
	SessionGone        = errors.New("session: unavailable or expired")
	CursorMismatch     = errors.New("session: acknowledgment outside send window")
	ProtocolError      = errors.New("session: invalid packet")
	EncryptionMismatch = errors.New("session: encryption mismatch")
	Shutdown           = errors.New("session: server shutdown")
)

// KickoutError 将服务端的踢出通知交给客户端的 OnClose。
type KickoutError struct{ Notify *pb.KickoutNotify }

func (e *KickoutError) Error() string { return "session: kicked out: " + e.Notify.Reason.String() }

// Session 在断线和恢复期间保留身份、业务数据和收发进度。
// Send 成功表示已入队。未确认消息或发送队列溢出会关闭会话。
type Session interface {
	ID() uint64
	UserID() string
	AuthData() any
	State() State
	Send(*pb.GameData) error
	Kickout(*pb.KickoutNotify) error
	OnResume(func())
	SetUserData(any)
	GetUserData() any
	Close()
	CloseChan() <-chan struct{}
}
