package server

import (
	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (s *Server) OnGameData(handler func(session.Session, *pb.GameData)) { s.onGameData = handler }

func (s *Server) OnSessionNew(handler func(session.Session)) { s.onSessionNew = handler }

func (s *Server) OnSessionDestroyed(handler func(session.Session)) { s.onSessionDestroyed = handler }

// 仅在首次认证时安装计数和消息回调，恢复连接时沿用原会话。
func (s *Server) newSession(link protocol.Link, auth *AuthResult) *intsession.SessionImpl {
	sess := s.manager.NewSession(link, auth.UserID, auth.UserData)
	sess.SetPacketHooks(func() { s.stats.sent.Add(1) }, func() { s.stats.received.Add(1) })
	sess.OnMessage(func(msgID uint16, msg proto.Message) error {
		return s.handleMessage(sess, msgID, msg)
	})
	return sess
}

func (s *Server) handleMessage(sess session.Session, msgID uint16, msg proto.Message) error {
	data, ok := msg.(*pb.GameData)
	if msgID != uint16(pb.AppMsgID_APP_GAME_DATA) || !ok || s.onGameData == nil {
		return session.ProtocolError
	}
	s.onGameData(sess, data)
	return nil
}

// 应答成功后才替换索引。已从索引移除的旧会话由本次登录负责关闭和通知。
func (s *Server) registerSession(link protocol.Link, sess *intsession.SessionImpl) (handshakeResult, error) {
	replaced := s.manager.AddSession(sess)
	if replaced == nil && sess.State() == session.StateClosed {
		return handshakeResult{}, session.ErrClosed
	}
	notify := func() {
		if replaced != nil {
			s.kickReplacedSession(replaced)
		}
		// 顶号通知期间，本次登录也可能已被另一条连接替换。
		if s.onSessionNew != nil && sess.State() != session.StateClosed {
			s.onSessionNew(sess)
		}
	}
	return handshakeResult{link: link, sess: sess, notify: notify}, nil
}

func (s *Server) kickReplacedSession(sess *intsession.SessionImpl) {
	s.stats.kicked.Add(1)
	_ = sess.Kickout(&pb.KickoutNotify{Reason: pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN})
	s.sessionDestroyed(sess)
}

func (s *Server) sessionDestroyed(sess *intsession.SessionImpl) {
	s.stats.destroyed.Add(1)
	if s.onSessionDestroyed != nil {
		s.onSessionDestroyed(sess)
	}
}
