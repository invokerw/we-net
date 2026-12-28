package server

import "github.com/invokerw/we-net/session"

func (s *Server) GetSession(id uint64) session.Session {
	return s.manager.GetSession(id)
}

func (s *Server) GetSessionByUserID(userID string) session.Session {
	return s.manager.GetSessionByUserID(userID)
}

func (s *Server) Stats() Stats {
	st := s.manager.SessionStats()
	return Stats{Sessions: st.Total, Connected: st.Connected, Disconnected: st.Disconnected,
		AuthSuccesses: st.AuthSuccesses, ResumeSuccesses: st.ResumeSuccesses}
}
