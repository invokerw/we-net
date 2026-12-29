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

// 读循环始终使用本次握手的链路。notify 在释放握手名额后由连接协程调用。
type handshakeResult struct {
	link   protocol.Link
	sess   *intsession.SessionImpl
	notify func()
}

func (s *Server) newServerHello() *pb.ServerHello {
	limits := s.config.limits
	hello := &pb.ServerHello{
		MaxPlainBytes:       uint32(limits.MaxPlain),
		HeartbeatIntervalMs: uint32(limits.HeartbeatInterval.Milliseconds()),
		HeartbeatTimeoutMs:  uint32(limits.HeartbeatTimeout.Milliseconds()),
		ReconnectTimeoutMs:  uint32(limits.ReconnectTimeout.Milliseconds()),
	}
	if s.config.compression {
		hello.Compression = pb.CompressionType_COMPRESSION_LZ4
	}
	return hello
}

func (s *Server) handshake(ctx context.Context, raw protocol.Link, scheme transport.Scheme) (handshakeResult, error) {
	link, err := protocol.ServerHandshake(ctx, raw, scheme, s.config.keys, s.newServerHello())
	if err != nil {
		return handshakeResult{}, err
	}
	p, err := protocol.Read(ctx, link)
	if err != nil {
		return handshakeResult{}, err
	}
	if p.Type != pb.PacketType_PACKET_SESSION {
		return handshakeResult{}, session.ProtocolError
	}
	var result handshakeResult
	switch pb.SessionMsgId(p.MsgID) {
	case pb.SessionMsgId_SESSION_AUTH:
		result, err = s.login(ctx, link, p.Payload)
		s.stats.auth.record(err)
	case pb.SessionMsgId_SESSION_RESUME:
		result, err = s.resume(ctx, link, p.Payload)
		s.stats.resume.record(err)
	default:
		err = session.ProtocolError
	}
	return result, err
}

func (s *Server) authenticate(ctx context.Context, payload []byte) (*AuthResult, error) {
	req := new(pb.SessionAuth)
	if proto.Unmarshal(payload, req) != nil {
		return nil, session.ProtocolError
	}
	if len(s.config.auth) == 0 && req.Method == "" {
		return &AuthResult{}, nil
	}
	fn := s.config.auth[req.Method]
	if fn == nil {
		return nil, session.AuthDenied
	}
	result, err := fn(ctx, req)
	if err != nil || result == nil || result.UserID == "" {
		return nil, session.AuthDenied
	}
	return result, nil
}

func (s *Server) login(ctx context.Context, link protocol.Link, payload []byte) (handshakeResult, error) {
	stop := context.AfterFunc(ctx, func() { link.Close() })
	result, err := s.authenticate(ctx, payload)
	stop()
	if ctx.Err() != nil {
		return handshakeResult{}, ctx.Err()
	}
	if err != nil {
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, &pb.SessionAuthAck{Reason: "authentication denied"})
		return handshakeResult{}, err
	}

	sess := s.newSession(link, result)
	if err := sendAuthAck(ctx, link, sess, result.Response); err != nil {
		sess.Close()
		return handshakeResult{}, err
	}
	return s.registerSession(link, sess)
}

func sendAuthAck(ctx context.Context, link protocol.Link, sess *intsession.SessionImpl, response []byte) error {
	ack := &pb.SessionAuthAck{Success: true, SessionToken: sess.Token(), UserData: response}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		return err
	}
	// 写入和取消可能同时完成，登记前再检查一次。
	return ctx.Err()
}

func (s *Server) resume(ctx context.Context, link protocol.Link, payload []byte) (handshakeResult, error) {
	req := new(pb.SessionResume)
	if proto.Unmarshal(payload, req) != nil {
		return handshakeResult{}, session.ProtocolError
	}
	sess := s.manager.SessionForResume(req.SessionToken)
	var replied bool
	var notify func()
	err := session.SessionGone
	if sess != nil {
		replied, notify, err = sess.CommitResume(ctx, link, req.ClientReceived, func(serverReceived uint32) error {
			ack := &pb.SessionResumeAck{Success: true, ServerReceived: serverReceived}
			return protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
		})
	}
	if err == nil {
		return handshakeResult{link: link, sess: sess, notify: notify}, nil
	}
	if !replied {
		ack := &pb.SessionResumeAck{Reason: resumeReason(err)}
		_ = protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_RESUME_ACK, ack)
	}
	return handshakeResult{}, err
}

func resumeReason(err error) string {
	switch {
	case errors.Is(err, session.Busy):
		return protocol.ResumeBusy
	case errors.Is(err, session.CursorMismatch):
		return protocol.ResumeHistory
	case errors.Is(err, session.Shutdown):
		return protocol.ResumeShutdown
	default:
		return protocol.ResumeGone
	}
}
