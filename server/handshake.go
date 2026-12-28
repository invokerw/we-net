package server

import (
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (s *Server) handshake(ctx context.Context, link protocol.Link) (*intsession.SessionImpl, protocol.Link, error) {
	if s.keys != nil {
		offer := secure.Hello{MaxPlain: uint32(s.limits.MaxPlain), GraceMS: uint32(s.limits.ReconnectTimeout.Milliseconds())}
		if s.compression {
			offer.Compression = 1
		}
		var err error
		link, err = secure.Server(ctx, link, s.keys, offer)
		if err != nil {
			return nil, nil, err
		}
	} else {
		link = &protocol.Conn{Link: link}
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

	sess := s.manager.NewSession(link)
	sess.SetAuth(result.UserID, result.UserData)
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
		Success:             true,
		SessionId:           sess.ID(),
		SessionToken:        sess.Token(),
		UserId:              result.UserID,
		AuthResponse:        result.Response,
		HeartbeatIntervalMs: uint32(s.manager.HeartbeatInterval().Milliseconds()),
		HeartbeatTimeoutMs:  uint32(s.limits.HeartbeatTimeout.Milliseconds()),
		ReconnectTimeoutMs:  uint32(s.limits.ReconnectTimeout.Milliseconds()),
		MaxPlainBytes:       uint32(s.limits.MaxPlain),
		Compression:         s.compression,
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
	var sess *intsession.SessionImpl
	if len(req.SessionToken) == intsession.TokenSize {
		sess = s.manager.GetSessionImpl(binary.BigEndian.Uint64(req.SessionToken))
	}
	var replied bool
	err := session.SessionGone
	if sess != nil && subtle.ConstantTimeCompare(sess.Token(), req.SessionToken) == 1 &&
		s.limits.ReconnectTimeout > 0 && !sess.IsReconnectTimeout(s.limits.ReconnectTimeout) {
		replied, err = sess.ResumeWithHandshake(ctx, link, req.ClientReceived, func(serverReceived uint32) error {
			ack := &pb.SessionResumeAck{Result: &pb.SessionResumeAck_ServerReceived{ServerReceived: serverReceived}}
			return protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
		})
	}
	if err == nil {
		s.resumeOK.Add(1)
		return sess, nil
	}
	if !replied {
		code := pb.ResumeReject_RESUME_GONE
		switch {
		case errors.Is(err, session.Busy):
			code = pb.ResumeReject_RESUME_BUSY
		case errors.Is(err, session.CursorMismatch):
			code = pb.ResumeReject_RESUME_HISTORY
		}
		ack := &pb.SessionResumeAck{Result: &pb.SessionResumeAck_Reject{Reject: code}}
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
	}
	return nil, err
}
