package protocol

import (
	"context"
	"errors"
	"time"

	"github.com/invokerw/we-net/session"
)

// 每次只有当前 binding 可以改变状态。读写同时失败只记录一次离线起点。
func (s *Session) failed(b *binding, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != b {
		return
	}
	if s.kick != nil || s.cfg.Grace == 0 || errors.Is(err, session.ProtocolError) {
		s.finishLocked(err)
		return
	}
	s.active = nil
	b.cancel()
	s.stats.State = session.StateDetached
	s.expires = time.Now().Add(s.cfg.Grace)
	s.timer = time.AfterFunc(s.cfg.Grace, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.active == nil && !time.Now().Before(s.expires) {
			s.finishLocked(session.SessionGone)
		}
	})
	if s.enqueueLocked(event{lost: err}) && s.cfg.Client {
		select {
		case s.detached <- struct{}{}:
		default:
		}
	}
}

func (s *Session) prepareResume(peerAck uint32) (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.stats.State == session.StateClosed || s.kick != nil:
		return 0, session.SessionGone
	case s.stats.State != session.StateDetached:
		return 0, session.Busy
	case !time.Now().Before(s.expires):
		return 0, session.SessionGone
	case !s.history.CanResumeFrom(peerAck):
		return 0, session.CursorMismatch
	}
	s.stats.State = session.StateResuming
	return s.recv.LastSeq(), nil
}

// Resume 独占候选，在锁外先写成功响应。客户端已读到响应，传入 nil。
// 一旦开始写响应，调用方就不能再向这条流写第二个握手结果。
func (s *Session) Resume(ctx context.Context, link Link, peerAck uint32, reply func(uint32) error) error {
	received, err := s.prepareResume(peerAck)
	if err != nil {
		return err
	}
	if reply != nil {
		stop := context.AfterFunc(s.ctx, func() { link.Close() })
		err = reply(received)
		stop()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stats.State != session.StateResuming {
		return session.SessionGone
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		s.stats.State = session.StateDetached
		return err
	}
	if !time.Now().Before(s.expires) {
		s.finishLocked(session.SessionGone)
		return session.SessionGone
	}
	// 候选期间只有新入队能更改历史，不能推进 attempted 或删除前缀。
	if err := s.ackLocked(peerAck); err != nil {
		s.stats.State = session.StateDetached
		return err
	}
	if !s.enqueueLocked(event{}) {
		return session.ReceiveQueueFull
	}
	s.timer.Stop()
	s.timer = nil
	s.bindLocked(link)
	return nil
}

func (s *Session) ackLocked(ack uint32) error {
	n, err := s.history.Ack(ack)
	if err != nil {
		return session.ProtocolError
	}
	s.stats.Acked += uint64(n)
	return nil
}
