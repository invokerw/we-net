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

func (c *Client) maintain(ctx context.Context, cancel context.CancelFunc, a *connection) {
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		defer cancel()
		ticker := time.NewTicker(time.Duration(a.hello.HeartbeatIntervalMs) * time.Millisecond)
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
	err := c.readLoop(ctx, a)
	cancel()
	a.s.Close()
	<-heartbeatDone
	if c.onClose != nil {
		c.onClose(a.s, err)
	}
	c.finish(a)
}

// 读连接、重拨和恢复顺序执行，恢复成功后复用同一会话。
func (c *Client) readLoop(ctx context.Context, a *connection) error {
	s := a.s
	timeout := time.Duration(a.hello.HeartbeatTimeoutMs) * time.Millisecond
	reconnectTimeout := time.Duration(a.hello.ReconnectTimeoutMs) * time.Millisecond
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
		err = c.reconnect(retryCtx, a)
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

func (c *Client) reconnect(ctx context.Context, a *connection) error {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		select {
		case <-ctx.Done():
			return session.SessionGone
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
		attempt, cancel := context.WithTimeout(ctx, handshakeTimeout)
		err := c.resume(attempt, a)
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

func (c *Client) resume(ctx context.Context, a *connection) (err error) {
	link, hello, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			link.Close()
		}
	}()
	// dial 已校验加密策略。恢复复用原会话的编解码器和定时器，参数变化时不能提交令牌。
	if hello.MaxPlainBytes != a.hello.MaxPlainBytes || hello.Compression != a.hello.Compression ||
		hello.HeartbeatIntervalMs != a.hello.HeartbeatIntervalMs || hello.HeartbeatTimeoutMs != a.hello.HeartbeatTimeoutMs ||
		hello.ReconnectTimeoutMs != a.hello.ReconnectTimeoutMs {
		return session.ProtocolError
	}
	req := &pb.SessionResume{SessionToken: a.s.Token(), ClientReceived: a.s.LastSeq()}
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
	_, err = a.s.ResumeWithHandshake(ctx, link, serverReceived, nil)
	return err
}

// success 独立表示恢复结果，server_received 为 0 也是有效的成功应答。
func resumeResult(ack *pb.SessionResumeAck) (uint32, error) {
	if ack.Success {
		if ack.Reason != "" {
			return 0, session.ProtocolError
		}
		return ack.ServerReceived, nil
	}
	if ack.Reason == "" || ack.ServerReceived != 0 {
		return 0, session.ProtocolError
	}
	switch ack.Reason {
	case protocol.ResumeBusy:
		return 0, session.Busy
	case protocol.ResumeHistory:
		return 0, session.CursorMismatch
	case protocol.ResumeShutdown:
		return 0, session.Shutdown
	default:
		return 0, session.SessionGone
	}
}
