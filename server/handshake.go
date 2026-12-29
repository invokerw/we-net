package server

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

func (s *Server) handshake(ctx context.Context, raw protocol.Link, scheme transport.Scheme) (*intsession.SessionImpl, protocol.Link, error) {
	hello := &pb.ServerHello{
		MaxPlainBytes:       uint32(s.limits.MaxPlain),
		HeartbeatIntervalMs: uint32(s.limits.HeartbeatInterval.Milliseconds()),
		HeartbeatTimeoutMs:  uint32(s.limits.HeartbeatTimeout.Milliseconds()),
		ReconnectTimeoutMs:  uint32(s.limits.ReconnectTimeout.Milliseconds()),
	}
	if s.compression {
		hello.Compression = pb.CompressionType_COMPRESSION_LZ4
	}
	link, err := protocol.ServerHandshake(ctx, raw, scheme, s.keys, hello)
	if err != nil {
		return nil, nil, err
	}
	p, err := protocol.Read(ctx, link)
	if err != nil {
		return nil, nil, err
	}
	if p.Type != pb.PacketType_PACKET_SESSION {
		return nil, nil, session.ProtocolError
	}
	var sess *intsession.SessionImpl
	switch pb.SessionMsgId(p.MsgID) {
	case pb.SessionMsgId_SESSION_AUTH:
		sess, err = s.login(ctx, link, p.Payload)
	case pb.SessionMsgId_SESSION_RESUME:
		sess, err = s.resume(ctx, link, p.Payload)
	default:
		err = session.ProtocolError
	}
	return sess, link, err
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

func (s *Server) login(ctx context.Context, link protocol.Link, payload []byte) (*intsession.SessionImpl, error) {
	stop := context.AfterFunc(ctx, func() { link.Close() })
	result, err := s.authenticate(ctx, payload)
	stop()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, &pb.SessionAuthAck{Reason: "authentication denied"})
		return nil, err
	}

	sess := s.manager.NewSession(link, result.UserID, result.UserData)
	sess.SetPacketHooks(func() { s.sent.Add(1) }, func() { s.received.Add(1) })
	sess.OnMessage(func(msgID uint16, msg proto.Message) error {
		data, ok := msg.(*pb.GameData)
		if msgID != uint16(pb.AppMsgID_APP_GAME_DATA) || !ok || s.onGameData == nil {
			return session.ProtocolError
		}
		s.onGameData(sess, data)
		return nil
	})
	ack := &pb.SessionAuthAck{
		Success:      true,
		SessionToken: sess.Token(),
		UserData:     result.Response,
	}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		sess.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		sess.Close()
		return nil, err
	}
	if kicked := s.manager.AddSession(sess); kicked != nil {
		s.kicked.Add(1)
		_ = kicked.Kickout(&pb.KickoutNotify{Reason: pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN})
		s.sessionDestroyed(kicked)
	}
	if sess.State() == session.StateClosed {
		return nil, session.ErrClosed
	}
	s.authOK.Add(1)
	if s.onSessionNew != nil {
		s.onSessionNew(sess)
	}
	return sess, nil
}

func (s *Server) resume(ctx context.Context, link protocol.Link, payload []byte) (*intsession.SessionImpl, error) {
	req := new(pb.SessionResume)
	if proto.Unmarshal(payload, req) != nil {
		return nil, session.ProtocolError
	}
	sess := s.manager.SessionForResume(req.SessionToken)
	var replied bool
	err := session.SessionGone
	if sess != nil {
		replied, err = sess.ResumeWithHandshake(ctx, link, req.ClientReceived, func(serverReceived uint32) error {
			ack := &pb.SessionResumeAck{Success: true, ServerReceived: serverReceived}
			return protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
		})
	}
	if err == nil {
		s.resumeOK.Add(1)
		return sess, nil
	}
	if !replied {
		reason := protocol.ResumeGone
		switch {
		case errors.Is(err, session.Busy):
			reason = protocol.ResumeBusy
		case errors.Is(err, session.CursorMismatch):
			reason = protocol.ResumeHistory
		case errors.Is(err, session.Shutdown):
			reason = protocol.ResumeShutdown
		}
		ack := &pb.SessionResumeAck{Reason: reason}
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
	}
	return nil, err
}
