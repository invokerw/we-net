package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (c *Client) maintain(ctx context.Context, cancel context.CancelFunc, a *connection, ack *pb.SessionAuthAck) {
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		defer cancel()
		ticker := time.NewTicker(time.Duration(ack.HeartbeatIntervalMs) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-a.s.CloseChan():
				return
			case <-ticker.C:
				if err := a.s.SendHeartbeat(); err != nil {
					a.s.Close()
					return
				}
			}
		}
	}()
	err := c.readLoop(ctx, a.s, ack)
	cancel()
	a.s.Close()
	<-heartbeatDone
	if c.onClose != nil {
		c.onClose(a.s, err)
	}
	c.finish(a)
}

// 读连接、重拨和恢复顺序执行，恢复成功后复用同一会话。
func (c *Client) readLoop(ctx context.Context, s *intsession.SessionImpl, ack *pb.SessionAuthAck) error {
	timeout := time.Duration(ack.HeartbeatTimeoutMs) * time.Millisecond
	reconnectTimeout := time.Duration(ack.ReconnectTimeoutMs) * time.Millisecond
	for ctx.Err() == nil {
		conn := s.Conn()
		readCtx, cancel := context.WithTimeout(ctx, timeout)
		packet, err := protocol.Read(readCtx, conn)
		cancel()
		if ctx.Err() != nil || s.State() == session.StateClosed {
			return nil
		}
		if err == nil {
			err = s.HandlePacket(conn, packet)
			if err == nil {
				continue
			}
			if !errors.Is(err, session.ErrClosed) {
				return err
			}
		}
		if reconnectTimeout == 0 || errors.Is(err, session.ProtocolError) {
			return err
		}
		s.Disconnect(conn)
		retryCtx, stop := context.WithTimeout(ctx, reconnectTimeout)
		if c.onDisconnect != nil {
			c.onDisconnect(s, err)
		}
		err = c.reconnect(retryCtx, s, ack.SessionToken)
		stop()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) reconnect(ctx context.Context, s *intsession.SessionImpl, token []byte) error {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		select {
		case <-ctx.Done():
			return session.SessionGone
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
		attempt, cancel := context.WithTimeout(ctx, handshakeTimeout)
		err := c.resume(attempt, s, token)
		cancel()
		if err == nil {
			c.mu.Lock()
			c.stats.ResumeSuccesses++
			c.mu.Unlock()
			return nil
		}
		if errors.Is(err, session.SessionGone) || errors.Is(err, session.CursorMismatch) || errors.Is(err, session.ProtocolError) || errors.Is(err, session.EncryptionMismatch) || errors.Is(err, session.Shutdown) {
			return err
		}
	}
}

func (c *Client) resume(ctx context.Context, s *intsession.SessionImpl, token []byte) (err error) {
	link, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			link.Close()
		}
	}()
	req := &pb.SessionResume{SessionToken: token, ClientReceived: s.LastSeq()}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME, req); err != nil {
		return err
	}
	ack := new(pb.SessionResumeAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack); err != nil {
		return err
	}
	serverReceived, err := resumeResult(ack)
	if err != nil {
		return err
	}
	_, err = s.ResumeWithHandshake(ctx, link, serverReceived, nil)
	return err
}

// 接收位置为 0 也可以恢复，缺少结果的应答必须拒绝。
func resumeResult(ack *pb.SessionResumeAck) (uint32, error) {
	switch result := ack.Result.(type) {
	case *pb.SessionResumeAck_ServerReceived:
		return result.ServerReceived, nil
	case *pb.SessionResumeAck_Reject:
		switch result.Reject {
		case pb.ResumeReject_RESUME_BUSY:
			return 0, session.Busy
		case pb.ResumeReject_RESUME_HISTORY:
			return 0, session.CursorMismatch
		case pb.ResumeReject_RESUME_SHUTDOWN:
			return 0, session.Shutdown
		default:
			return 0, session.SessionGone
		}
	default:
		return 0, session.ProtocolError
	}
}
