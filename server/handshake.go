package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (s *Server) handshake(ctx context.Context, link protocol.Link) error {
	if s.keys != nil {
		offer := secure.Hello{MaxPlain: uint32(s.limits.MaxPlain), GraceMS: uint32(s.limits.GracePeriod.Milliseconds())}
		if s.compression {
			offer.Compression = 1
		}
		var err error
		link, err = secure.Server(ctx, link, s.keys, offer)
		if err != nil {
			return err
		}
	}
	p, err := protocol.Read(ctx, link)
	if err != nil {
		return err
	}
	if p.Type != pb.PacketType_PACKET_SESSION {
		return session.ProtocolError
	}
	switch pb.SessionMsgId(p.MsgID) {
	case pb.SessionMsgId_SESSION_AUTH:
		return s.login(ctx, link, p.Payload)
	case pb.SessionMsgId_SESSION_RESUME:
		return s.resume(ctx, link, p.Payload)
	default:
		return session.ProtocolError
	}
}

func (s *Server) authenticate(ctx context.Context, payload []byte) (*AuthResult, error) {
	req := new(pb.SessionAuth)
	if proto.Unmarshal(payload, req) != nil {
		return nil, session.ProtocolError
	}
	if len(s.auth) == 0 && req.Method == "" {
		return &AuthResult{}, nil
	}
	fn := s.auth[req.Method]
	if fn == nil {
		return nil, session.AuthDenied
	}
	result, err := fn(ctx, req)
	if err != nil || result == nil || result.UserID == "" {
		return nil, session.AuthDenied
	}
	return result, nil
}

func (s *Server) login(ctx context.Context, link protocol.Link, payload []byte) error {
	// 记录读写自身响应 ctx。只在调用外部认证器期间额外看守连接，避免超时回调越过交接点。
	stop := context.AfterFunc(ctx, func() { link.Close() })
	result, err := s.authenticate(ctx, payload)
	stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		// 不把认证器的内部错误或凭据发给对端。
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, &pb.SessionAuthAck{Reason: "authentication denied"})
		return err
	}
	id := s.nextID.Add(1)
	// 令牌只在当前实例的会话存活期间有效。前八字节用于查表，随机部分用于验证。
	token := make([]byte, 8+32)
	binary.BigEndian.PutUint64(token, id)
	rand.Read(token[8:])
	l := s.limits
	ack := &pb.SessionAuthAck{
		Success: true, SessionId: id, SessionToken: token,
		UserId: result.UserID, UserData: result.Response,
		HeartbeatInterval: uint32(l.HeartbeatInterval.Milliseconds()),
		HeartbeatTimeout:  uint32(l.HeartbeatTimeout.Milliseconds()),
		GracePeriod:       uint32(l.GracePeriod.Milliseconds()),
		MaxPlain:          uint32(l.MaxPlain), Compression: s.compression,
	}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		return err
	}

	// 写成功后才创建会话。停机、顶号和索引提交由同一把锁排序。
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil || s.ctx.Err() != nil {
		return session.Shutdown
	}
	current := protocol.New(protocol.Config{
		ID: id, UserID: result.UserID, UserData: result.UserData, Handler: s.handler,
		Limits: l.Limits, MaxPlain: l.MaxPlain, Compression: s.compression,
		Heartbeat: l.HeartbeatInterval, Timeout: l.HeartbeatTimeout, Grace: l.GracePeriod,
	})
	var previous <-chan struct{}
	if old := s.users[result.UserID]; old != nil {
		delete(s.sessions, old.ID())
		previous = old.Done()
		_ = old.RequestKickout(&pb.KickoutNotify{Reason: pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN})
	}
	s.sessions[id] = &entry{current, token}
	if result.UserID != "" {
		s.users[result.UserID] = current
	}
	s.stats.AuthSuccesses++
	s.workers.Add(1)
	current.Start(link, previous, func() { s.remove(current); s.workers.Done() })
	return nil
}

type entry struct {
	s     *protocol.Session
	token []byte
}

func (s *Server) remove(target *protocol.Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, target.ID())
	if s.users[target.UserID()] == target {
		delete(s.users, target.UserID())
	}
}

func (s *Server) GetSession(id uint64) session.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.sessions[id]; e != nil {
		return e.s
	}
	return nil
}

func (s *Server) GetSessionByUserID(userID string) session.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current := s.users[userID]; current != nil {
		return current
	}
	return nil
}

func (s *Server) lookup(token []byte) *protocol.Session {
	if len(token) != 8+32 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.sessions[binary.BigEndian.Uint64(token)]
	if e == nil || subtle.ConstantTimeCompare(e.token, token) != 1 {
		return nil
	}
	return e.s
}

func (s *Server) resume(ctx context.Context, link protocol.Link, payload []byte) error {
	req := new(pb.SessionResume)
	if proto.Unmarshal(payload, req) != nil {
		return session.ProtocolError
	}
	err := session.SessionGone
	replied := false
	if current := s.lookup(req.SessionToken); current != nil {
		err = current.Resume(ctx, link, req.LastAck, func(ack uint32) error {
			replied = true
			return protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{Success: true, ServerAck: ack})
		})
	}
	if err == nil {
		s.mu.Lock()
		s.stats.ResumeSuccesses++
		s.mu.Unlock()
	} else if !replied {
		code := pb.ResumeReject_RESUME_GONE
		if errors.Is(err, session.Busy) {
			code = pb.ResumeReject_RESUME_BUSY
		}
		if errors.Is(err, session.CursorMismatch) {
			code = pb.ResumeReject_RESUME_HISTORY
		}
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{Reason: err.Error(), Reject: code})
	}
	return err
}
