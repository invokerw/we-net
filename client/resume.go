package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (c *Client) maintain(a *connection, token []byte) {
	ctx := a.s.Lifetime()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-a.s.Detached():
			c.reconnect(a.s, token)
		}
	}
	<-a.s.Done()
	c.mu.Lock()
	c.current = nil
	close(a.done)
	c.mu.Unlock()
}

// 离线总时限由会话控制。网络失败和对端仍在线可以重试，凭据失效或窗口不匹配则交给业务重新登录。
func (c *Client) reconnect(s *protocol.Session, token []byte) {
	ctx := s.Lifetime()
	for delay := 100 * time.Millisecond; ctx.Err() == nil; delay = min(2*delay, 2*time.Second) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := c.resume(attempt, s, token)
		cancel()
		if err == nil {
			c.mu.Lock()
			c.stats.ResumeSuccesses++
			c.mu.Unlock()
			return
		}
		if errors.Is(err, session.SessionGone) || errors.Is(err, session.CursorMismatch) || errors.Is(err, session.ProtocolError) || errors.Is(err, session.EncryptionMismatch) || errors.Is(err, session.Shutdown) {
			s.Terminate(err)
			return
		}
	}
}

func (c *Client) resume(ctx context.Context, s *protocol.Session, token []byte) (err error) {
	link, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			link.Close()
		}
	}()
	req := &pb.SessionResume{SessionToken: token, LastAck: s.Received()}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME, req); err != nil {
		return err
	}
	ack := new(pb.SessionResumeAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack); err != nil {
		return err
	}
	if !ack.Success {
		switch ack.Reject {
		case pb.ResumeReject_RESUME_BUSY:
			return session.Busy
		case pb.ResumeReject_RESUME_HISTORY:
			return session.CursorMismatch
		case pb.ResumeReject_RESUME_SHUTDOWN:
			return session.Shutdown
		default:
			return session.SessionGone
		}
	}
	return s.Resume(ctx, link, ack.ServerAck, nil)
}
