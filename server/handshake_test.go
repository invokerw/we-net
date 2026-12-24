package server

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// 用无缓冲通道控制每次服务端写入。测试读取 READY_OK 前，握手一直阻塞在写调用中。
type handshakeLink struct {
	transport.Link
	in, out chan []byte
	closed  chan struct{}
	once    sync.Once
}

func (l *handshakeLink) RemoteAddr() net.Addr { return &net.TCPAddr{} }
func (l *handshakeLink) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}
func (l *handshakeLink) ReadRecord(ctx context.Context) ([]byte, error) {
	select {
	case p := <-l.in:
		return p, nil
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (l *handshakeLink) WriteRecord(ctx context.Context, p []byte) error {
	select {
	case l.out <- bytes.Clone(p):
		return nil
	case <-l.closed:
		return net.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *handshakeLink) send(t *testing.T, f wire.Packet) {
	t.Helper()
	p, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	l.in <- p
	synctest.Wait()
}

func (l *handshakeLink) read(t *testing.T, msgID uint16) wire.Packet {
	t.Helper()
	f, err := wire.DecodePacket(<-l.out)
	if err != nil || f.Type != wire.TypeSession || f.MsgID != msgID {
		t.Fatalf("got %x (%v), want %x", f.MsgID, err, msgID)
	}
	synctest.Wait()
	return f
}

func sendRequest(t *testing.T, s *Server, req wire.Packet) *handshakeLink {
	t.Helper()
	l := &handshakeLink{in: make(chan []byte), out: make(chan []byte), closed: make(chan struct{})}
	link := s.admission.take(l, s.limits)
	ctx, cancel := context.WithTimeout(s.acceptCtx, s.limits.HandshakeTimeout)
	go func() { defer cancel(); s.handshake(ctx, cancel, link, transport.SchemeTCP) }()
	<-l.out // SERVER_HELLO
	l.send(t, req)
	return l
}

func beginHandshake(t *testing.T, s *Server, req wire.Packet) (*handshakeLink, wire.Packet) {
	t.Helper()
	l := sendRequest(t, s, req)
	msgID := wire.OpenOK
	if req.MsgID == wire.Resume {
		msgID = wire.ResumeOK
	}
	return l, l.read(t, msgID)
}

func newHandshakeServer(t *testing.T) (*Server, *testHandler) {
	t.Helper()
	limits := DefaultLimits()
	limits.ReplayMessages, limits.ReceiveMessages, limits.GracePeriod = 2, 1, time.Second
	h := &testHandler{sessions: make(chan businessSession, 1)}
	s, err := New([]string{"tcp://127.0.0.1:0"}, h, WithLimits(limits))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.stopAccept)
	t.Cleanup(s.sessions.freeze)
	return s, h
}

func TestOpenRejectsResumeReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		link, opened := beginHandshake(t, s, wire.NewOpenPacket())
		link.send(t, wire.NewReadyPacket(2, 0))
		if reject := link.read(t, wire.Reject); reject.Reason() != session.ProtocolError {
			t.Fatal(reject)
		}
		link.Close()
		synctest.Wait()
		sid, _ := opened.Credentials()
		if st := s.Stats(); st.HandshakesInFlight != 0 || st.ResumeAttempts != 0 || len(h.sessions) != 0 || s.sessions.shard(sid)[sid] != nil {
			t.Fatal("invalid READY left an OPEN registered or published", st)
		}
	})
}

func TestOpenReadyOKWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		link, opened := beginHandshake(t, s, wire.NewOpenPacket())
		link.send(t, wire.NewReadyPacket(opened.Epoch(), 0))
		if st := s.Stats(); st.ActiveSessions != 0 || st.HandshakesInFlight != 1 || len(h.sessions) != 0 {
			t.Fatal("published before READY_OK", st)
		}
		link.Close()
		synctest.Wait()
		sid, _ := opened.Credentials()
		if st := s.Stats(); st.HandshakesInFlight != 0 || len(h.sessions) != 0 || s.sessions.shard(sid)[sid] != nil {
			t.Fatal("failed OPEN still registered or published", st)
		}
	})
}

// OPEN_OK 送达后，原连接可能仍在等 READY 或正在写 READY_OK。
// 此时报告 SessionGone 会使首次 Connect 放弃原身份并创建第二个会话。
func TestResumeDuringOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		first, opened := beginHandshake(t, s, wire.NewOpenPacket())
		reject := func(req wire.Packet, want session.Reason) {
			t.Helper()
			l := sendRequest(t, s, req)
			if f := l.read(t, wire.Reject); f.Reason() != want {
				t.Fatal(f.Reason(), want)
			}
			l.Close()
			synctest.Wait()
		}
		req := resumeRequest(opened)
		sid, token := opened.Credentials()
		token[0] ^= 1
		reject(wire.NewResumePacket(sid, token, 0, 0, 0), session.AuthDenied)
		reject(req, session.Busy)
		first.send(t, wire.NewReadyPacket(1, 0))
		reject(req, session.Busy)
		if st := s.Stats(); st.HandshakesInFlight != 1 || st.ActiveSessions+st.DetachedSessions != 0 || len(h.sessions) != 0 {
			t.Fatal(st)
		}
		first.Close()
		synctest.Wait()
		reject(req, session.SessionGone)
		st := s.Stats()
		if st.HandshakesInFlight+st.ActiveSessions+st.DetachedSessions != 0 || len(h.sessions) != 0 || st.ResumeFailures != 4 || st.ResumeAttempts != 4 {
			t.Fatal(st)
		}
	})
}

func TestOpenFreezeDuringReadyOK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		link, opened := beginHandshake(t, s, wire.NewOpenPacket())
		link.send(t, wire.NewReadyPacket(1, 0))
		// 已经开始写 READY_OK，停服后写成功也不能交付新会话。
		s.sessions.freeze()
		link.read(t, wire.ReadyOK)
		sid, _ := opened.Credentials()
		if st := s.Stats(); st.HandshakesInFlight != 0 || len(h.sessions) != 0 || s.sessions.shard(sid)[sid] != nil {
			t.Fatal(st)
		}
	})
}

func TestImmediateDisconnectAfterOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		link, opened := beginHandshake(t, s, wire.NewOpenPacket())
		link.send(t, wire.NewReadyPacket(1, 0))
		<-link.out // READY_OK 一送达就断开，不等业务协程运行。
		link.Close()
		synctest.Wait()
		if st := s.Stats(); st.DetachedSessions != 1 || st.ResumeAttempts != 0 || len(h.sessions) != 1 {
			t.Fatal(st)
		}
		time.Sleep(s.limits.GracePeriod)
		sid, _ := opened.Credentials()
		if st := s.Stats(); st.DetachedSessions != 0 || s.sessions.shard(sid)[sid] != nil {
			t.Fatal(st)
		}
	})
}

// 首次连接已发出两条 DATA，恢复请求只确认第一条。
func detachedPeer(t *testing.T, s *Server, h *testHandler) (businessSession, wire.Packet) {
	t.Helper()
	old, opened := beginHandshake(t, s, wire.NewOpenPacket())
	old.send(t, wire.NewReadyPacket(opened.Epoch(), 0))
	old.read(t, wire.ReadyOK)
	app := <-h.sessions
	for i := byte(1); i <= 2; i++ {
		if err := app.TrySend([]byte{i}); err != nil {
			t.Fatal(err)
		}
		<-old.out
	}
	old.Close()
	synctest.Wait()
	req := resumeRequest(opened)
	req.Ack = 1
	return app, req
}

func (l *handshakeLink) readData(t *testing.T, seq uint64) {
	t.Helper()
	msg, err := wire.DecodePacket(<-l.out)
	if err != nil || msg.Type != wire.TypeApp || msg.Flags != 0 || msg.Seq != seq || !bytes.Equal(msg.Payload, []byte{byte(seq)}) {
		t.Fatal(msg, err)
	}
	synctest.Wait()
}

func TestResumeReadyMismatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		app, req := detachedPeer(t, s, h)
		next, reply := beginHandshake(t, s, req)
		next.readData(t, 2)
		next.send(t, wire.NewReadyPacket(reply.Epoch(), req.Ack))
		if reject := next.read(t, wire.Reject); reject.Reason() != session.ProtocolError {
			t.Fatal(reject)
		}
		next.Close()
		synctest.Wait()
		if st := app.Stats(); st.State != session.StateDetached || st.Acked != 0 {
			t.Fatal(st)
		}
	})
}

func TestResumeExpiryDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		app, req := detachedPeer(t, s, h)
		sid, token := req.Credentials()
		req = wire.NewResumePacket(sid, token, req.Ack, 0, 1)
		next, _ := beginHandshake(t, s, req)
		// 不读下行补发，也不写上行补发。原宽限期到期必须打断双向等待。
		time.Sleep(s.limits.GracePeriod)
		s.Stats() // 触发过期检查
		synctest.Wait()
		select {
		case <-next.closed:
		default:
			t.Fatal("replay still running after expiry")
		}
		if st := s.Stats(); st.ResumeFailures != 1 || st.ResumeSuccesses != 0 || st.HandshakesInFlight+st.DetachedSessions+st.ActiveSessions != 0 || app.Stats().CloseReason != session.SessionGone {
			t.Fatal(st, app.Stats())
		}
	})
}

func TestResumeOverflowRevokesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		app, req := detachedPeer(t, s, h)
		sid, token := req.Credentials()
		req = wire.NewResumePacket(sid, token, 2, 0, 2)
		next, _ := beginHandshake(t, s, req)
		// OnOpen 尚未返回，第二条上行补发无法入队。
		for seq := uint64(1); seq <= 2; seq++ {
			frame, err := (wire.Packet{Type: wire.TypeApp, Seq: seq, Ack: req.Ack, Payload: []byte("replay")}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			next.in <- frame
		}
		if reject := next.read(t, wire.Reject); reject.Reason() != session.SessionGone {
			t.Fatal(reject)
		}
		next.Close()
		synctest.Wait()
		if st := app.Stats(); st.Received != 1 || st.Acked != 0 || st.CloseReason != session.ReceiveQueueFull {
			t.Fatal(st)
		}
		if st := s.Stats(); st.ResumeFailures != 1 || st.ResumeSuccesses != 0 || s.sessions.shard(sid)[sid] != nil {
			t.Fatal(st)
		}
	})
}

func TestResumeReadyOKWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := newHandshakeServer(t)
		app, req := detachedPeer(t, s, h)
		next, reply := beginHandshake(t, s, req)
		next.readData(t, 2)
		next.send(t, readyPacket(reply))
		next.Close()
		synctest.Wait()
		if st := s.Stats(); st.ResumeFailures != 1 || st.ResumeSuccesses != 0 || st.DetachedSessions != 1 || app.Stats().Acked != 0 {
			t.Fatal(st, app.Stats())
		}
		// 写失败不采纳候选确认，新候选仍可从序号 1 补发。
		req.Ack = 0
		retry, ok := beginHandshake(t, s, req)
		if ack, tried := ok.SendProgress(); ack != 0 || tried != 2 || ok.Epoch() <= reply.Epoch() {
			t.Fatal(ok)
		}
		retry.Close()
	})
}

func TestCommitAfterReadyOK(t *testing.T) {
	for _, result := range []string{"success", "timeout"} {
		t.Run(result, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, h := newHandshakeServer(t)
				app, req := detachedPeer(t, s, h)
				next, reply := beginHandshake(t, s, req)
				next.readData(t, 2)
				next.send(t, readyPacket(reply))
				if st := app.Stats(); st.State != session.StateDetached || st.Acked != 0 {
					t.Fatal("accepted peer cursor before READY_OK", st)
				}
				// READY 已校验，通过 Stats 触发过期检查不能撤销正在写出的应答。
				time.Sleep(s.limits.GracePeriod)
				if st := s.Stats(); st.HandshakesInFlight != 1 || st.DetachedSessions != 1 || st.ResumeSuccesses != 0 {
					t.Fatal(st)
				}
				if result == "timeout" {
					time.Sleep(s.limits.HandshakeTimeout)
					synctest.Wait()
					if st := s.Stats(); st.ResumeFailures != 1 || st.HandshakesInFlight+st.ActiveSessions+st.DetachedSessions != 0 || app.Stats().CloseReason != session.SessionGone {
						t.Fatal(st, app.Stats())
					}
					return
				}
				// 补发 2 后覆盖历史。3、4 等到 READY_OK 写成功才能首发。
				for i := byte(3); i <= 4; i++ {
					if err := app.TrySend([]byte{i}); err != nil {
						t.Fatal(err)
					}
				}
				if ok := next.read(t, wire.ReadyOK); ok.Epoch() != reply.Epoch() || ok.Ack != 0 {
					t.Fatal(ok)
				}
				if st := s.Stats(); st.ResumeSuccesses != 1 || st.ActiveSessions != 1 || st.HandshakesInFlight+st.DetachedSessions != 0 {
					t.Fatal(st)
				}
				next.readData(t, 3)
				next.readData(t, 4)
				synctest.Wait()
				if st := app.Stats(); st.Retransmits != 1 || st.Acked != 2 || st.SendBufBytes != 2 || st.State != session.StateActive {
					t.Fatal(st)
				}
				next.Close()
				synctest.Wait()
			})
		})
	}
}
