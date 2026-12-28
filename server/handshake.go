package server

import (
	"context"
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
	current, token := s.manager.NewSession(result.UserID, result.UserData)
	l := s.limits
	ack := &pb.SessionAuthAck{
		Success: true, SessionId: current.ID(), SessionToken: token,
		UserId: result.UserID, UserData: result.Response,
		HeartbeatInterval: uint32(l.HeartbeatInterval.Milliseconds()),
		HeartbeatTimeout:  uint32(l.HeartbeatTimeout.Milliseconds()),
		GracePeriod:       uint32(l.GracePeriod.Milliseconds()),
		MaxPlain:          uint32(l.MaxPlain), Compression: s.compression,
	}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		return err
	}

	old, err := s.manager.AddSession(ctx, current, link)
	if old != nil {
		_ = old.RequestKickout(&pb.KickoutNotify{Reason: pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN})
	}
	return err
}

func (s *Server) resume(ctx context.Context, link protocol.Link, payload []byte) error {
	req := new(pb.SessionResume)
	if proto.Unmarshal(payload, req) != nil {
		return session.ProtocolError
	}
	replied, err := s.manager.ResumeWithHandshake(ctx, link, req.SessionToken, req.LastAck, func(ack uint32) error {
		return protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{Success: true, ServerAck: ack})
	})
	if err != nil && !replied {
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
