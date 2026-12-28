package protocol

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/reliable"
	"github.com/invokerw/we-net/session"
)

// 每次只有当前 binding 可以改变状态。读写同时失败只记录一次离线起点。
func (s *Session) failed(b *binding, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != b {
		return
	}
	s.failLocked(b, err)
}

func (s *Session) failLocked(b *binding, err error) {
	if s.kick != nil || s.cfg.Grace == 0 || errors.Is(err, session.ProtocolError) {
		s.finishLocked(err)
		return
	}
	s.unbindLocked()
	s.setStateLocked(session.StateDetached)
	s.expires = time.Now().Add(s.cfg.Grace)
	if !s.cfg.ManagedTimeouts {
		s.timer = time.AfterFunc(s.cfg.Grace, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.active == nil && !time.Now().Before(s.expires) {
				s.finishLocked(session.SessionGone)
			}
		})
	}
	if s.cfg.Client {
		// 写失败时立即允许客户端重拨。唯一例外是本代连接仍在等待交接，
		// 此时下一次恢复还没有空位，等读协程取走本代连接再通知。
		b.deferRedial = len(s.resumed) != 0
		if !b.deferRedial {
			s.notifyDetached()
		}
	}
	b.cancel(err)
}

// CheckTimeout 在会话锁内复核扫描时刻与最新连接的进度，避免误断刚恢复的连接。
func (s *Session) CheckTimeout(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.State() {
	case session.StateActive:
		if now.Sub(s.lastRecv) >= s.cfg.Timeout {
			s.failLocked(s.active, context.DeadlineExceeded)
		}
	case session.StateDetached, session.StateResuming:
		if !now.Before(s.expires) {
			s.finishLocked(session.SessionGone)
		}
	}
}

func (s *Session) prepareResume(peerAck uint32) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos, ok := reliable.AckPosition(peerAck, s.attempted)
	switch {
	case s.State() == session.StateClosed || s.kick != nil:
		return 0, session.SessionGone
	case s.State() != session.StateDetached:
		return 0, session.Busy
	case !time.Now().Before(s.expires):
		s.finishLocked(session.SessionGone)
		return 0, session.SessionGone
	case !ok || !s.sendBuffer.CanResumeFrom(peerAck):
		return 0, session.CursorMismatch
	case len(s.resumed) != 0:
		// 上次恢复的连接在读协程接管前又断开。限制为一个待交接的连接。
		return 0, session.Busy
	}
	s.setStateLocked(session.StateResuming)
	s.io.Add(1) // 关闭会话时等待候选连接的握手和补发退出。
	return pos, nil
}

// Resume 独占候选，写完成功响应和未确认的 APP 后才提交连接。客户端已读到响应，传入 nil。
// 一旦开始写响应，调用方就不能再向这条流写第二个握手结果。
func (s *Session) Resume(ctx context.Context, link Link, peerAck uint32, reply func(uint32) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	peerPos, err := s.prepareResume(peerAck)
	if err != nil {
		return err
	}
	defer s.io.Done()
	received := s.recvTracker.LastSeq()
	if reply != nil {
		stop := context.AfterFunc(s.ctx, func() { link.Close() })
		err = reply(received)
		stop()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil && s.State() == session.StateResuming {
		err = s.resendUnacked(ctx, link, peerAck, received, peerPos)
	}
	if s.State() != session.StateResuming {
		return session.SessionGone
	}
	if !time.Now().Before(s.expires) {
		s.finishLocked(session.SessionGone)
		return session.SessionGone
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && peerPos > s.stats.Acked {
		err = s.ackLocked(peerAck, peerPos)
	}
	if err != nil {
		s.setStateLocked(session.StateDetached)
		return err
	}
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	s.drainSendCh()
	b := s.bindLocked(link)
	b.barrier = new(codec.Packet)
	s.sendCh <- b.barrier
	s.resumed <- b
	return nil
}

// 淘汰不会推进 ACK，迟到的 ACK 也可能跨过已经淘汰的消息。
func (s *Session) ackLocked(ack uint32, pos uint64) error {
	if _, err := s.sendBuffer.Ack(ack); err != nil {
		return session.ProtocolError
	}
	s.stats.Acked = pos
	return nil
}

// 调用方持有 mu。清除旧连接的 APP 和控制包。
func (s *Session) drainSendCh() {
	for {
		select {
		case <-s.sendCh:
		default:
			return
		}
	}
}

// 调用和返回时持有 mu。候选连接只有恢复协程能写，写入期间允许关闭和追加消息。
// 快照中的包可继续写出。握手或上批写入期间若淘汰了下一批所需的包，不能跳号恢复。
func (s *Session) resendUnacked(ctx context.Context, link Link, afterSeq, received uint32, pos uint64) error {
	ctx, cancel := context.WithDeadline(ctx, s.expires)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	for pos < s.stats.Enqueued {
		packets := s.sendBuffer.GetUnacked(afterSeq)
		if uint64(len(packets)) != s.stats.Enqueued-pos {
			return session.CursorMismatch
		}
		for _, packet := range packets {
			if err := ctx.Err(); err != nil {
				return err
			}
			pos++
			retry := pos <= s.attempted
			s.attempted = max(s.attempted, pos)
			p := *packet
			p.Ack = received
			s.mu.Unlock()
			err := s.writePacket(ctx, link, &p)
			s.mu.Lock()
			if s.State() != session.StateResuming {
				return session.SessionGone
			}
			if err != nil {
				return fmt.Errorf("resend seq=%d: %w", p.Seq, err)
			}
			s.stats.Sent++
			if retry {
				s.stats.Retransmits++
			}
			afterSeq = p.Seq
		}
	}
	return nil
}
