package protocol

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/reliable"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

// Config 在认证完成后固定，只有连接和收发进度会随恢复改变。
type Config struct {
	ID                        uint64
	UserID                    string
	UserData                  any
	Client                    bool
	Handler                   session.EventHandler
	Limits                    session.Limits
	MaxPlain                  int
	Compression               bool
	Heartbeat, Timeout, Grace time.Duration
}

// binding 的指针就是本地连接代次。旧协程只持有旧 link，不能写到新连接。
type binding struct {
	link       Link
	ctx        context.Context
	cancel     context.CancelFunc
	wake       chan struct{}
	next       uint64
	ackPending bool
	heartbeat  *codec.Packet
}

func (b *binding) signal() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

type event struct {
	data *pb.GameData
	lost error // 两者均为空表示恢复
}

type Session struct {
	cfg      Config
	codec    *codec.PacketCodec
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	events   chan event
	detached chan struct{}
	io       sync.WaitGroup

	mu      sync.Mutex
	active  *binding
	expires time.Time
	timer   *time.Timer
	history *reliable.SendBuffer
	recv    reliable.RecvTracker
	stats   session.Stats
	value   any
	cause   error
	kick    *codec.Packet
}

func New(cfg Config) *Session {
	ctx, cancel := context.WithCancel(context.Background())
	value := cfg.UserData
	cfg.UserData = nil
	return &Session{
		cfg: cfg, ctx: ctx, cancel: cancel, value: value,
		done:     make(chan struct{}),
		events:   make(chan event, cfg.Limits.ReceiveMessages),
		detached: make(chan struct{}, 1),
		codec:    codec.NewPacketCodec(codec.CompressionConfig{Enabled: cfg.Compression}),
		history:  reliable.NewSendBuffer(cfg.Limits.SendMessages, cfg.Limits.SendBytes),
	}
}

// Start 仅在握手响应成功且索引已提交后调用一次。同一用户的上一会话
// 完成 OnClose 之后再发布 OnOpen，等待回调不持有服务端或会话锁。
func (s *Session) Start(link Link, previous <-chan struct{}, removed func()) {
	s.mu.Lock()
	s.bindLocked(link)
	s.mu.Unlock()
	go func() {
		if previous != nil {
			<-previous
		}
		// 等待上一个登录退出期间，本次登录可能已被替换或停机取消。
		// 未向服务端业务发布的会话也不发 OnClose。客户端仍需收到终止原因。
		s.mu.Lock()
		publish := s.cfg.Client || s.stats.State != session.StateClosed && s.kick == nil
		s.mu.Unlock()
		if publish {
			s.cfg.Handler.OnOpen(s.ctx, s)
			s.dispatch()
		}
		s.io.Wait()
		if publish {
			s.cfg.Handler.OnClose(s, s.cause)
		}
		if removed != nil {
			removed()
		}
		close(s.done)
	}()
}

func (s *Session) bindLocked(link Link) {
	ctx, cancel := context.WithCancel(s.ctx)
	b := &binding{link: link, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), next: s.history.Acked() + 1}
	s.stats.Generation++
	s.stats.State = session.StateActive
	s.active = b
	s.io.Go(func() { s.readLoop(b) })
	s.io.Go(func() { s.writeLoop(b) })
	b.signal()
}

func (s *Session) ID() uint64 { return s.cfg.ID }

func (s *Session) UserID() string { return s.cfg.UserID }

func (s *Session) Context() any { s.mu.Lock(); defer s.mu.Unlock(); return s.value }

func (s *Session) SetContext(v any) { s.mu.Lock(); defer s.mu.Unlock(); s.value = v }

func (s *Session) State() session.State { s.mu.Lock(); defer s.mu.Unlock(); return s.stats.State }

func (s *Session) Stats() session.Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.SendBufBytes = s.history.Bytes()
	if t := s.history.Oldest(); !t.IsZero() {
		st.OldestUnacked = time.Since(t)
	}
	return st
}

func (s *Session) Done() <-chan struct{} { return s.done }

func (s *Session) Lifetime() context.Context { return s.ctx }

func (s *Session) Detached() <-chan struct{} { return s.detached }

func (s *Session) Received() uint32 { s.mu.Lock(); defer s.mu.Unlock(); return s.recv.LastSeq() }

func (s *Session) Send(ctx context.Context, payload []byte) error {
	return s.SendGameData(ctx, &pb.GameData{Payload: payload})
}

func (s *Session) SendGameData(ctx context.Context, msg *pb.GameData) error {
	if msg == nil {
		return errors.New("session: nil GameData")
	}
	if proto.Size(msg) > s.cfg.MaxPlain {
		return session.ErrTooLarge
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.stats.State == session.StateClosed || s.kick != nil {
		return session.ErrClosed
	}
	if !s.history.Push(payload) {
		return session.ErrWouldBlock
	}
	s.stats.Enqueued++
	if s.active != nil {
		s.active.signal()
	}
	return nil
}

func (s *Session) dispatch() {
	for s.ctx.Err() == nil {
		select {
		case <-s.ctx.Done():
			return
		case e := <-s.events:
			switch {
			case e.data != nil:
				var err error
				if h, ok := s.cfg.Handler.(session.GameDataHandler); ok {
					err = h.OnGameData(s.ctx, s, e.data)
				} else {
					err = s.cfg.Handler.OnMessage(s.ctx, s, e.data.Payload)
				}
				if err != nil {
					s.Terminate(err)
				}
			case e.lost != nil:
				s.cfg.Handler.OnDisconnect(s, e.lost)
			default:
				s.cfg.Handler.OnReconnect(s)
			}
		}
	}
}

func (s *Session) enqueueLocked(e event) bool {
	select {
	case s.events <- e:
		return true
	default:
		s.finishLocked(session.ReceiveQueueFull)
		return false
	}
}

func (s *Session) RequestClose() { s.Terminate(nil) }

func (s *Session) Terminate(cause error) { s.mu.Lock(); defer s.mu.Unlock(); s.finishLocked(cause) }

func (s *Session) WaitClosed(ctx context.Context) error {
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) Close(ctx context.Context) error { s.RequestClose(); return s.WaitClosed(ctx) }

func (s *Session) finishLocked(cause error) {
	if s.stats.State == session.StateClosed {
		return
	}
	s.cause = cause
	s.stats.State = session.StateClosed
	s.active = nil
	if s.timer != nil {
		s.timer.Stop()
	}
	s.history.Clear()
	s.cancel()
}

// RequestKickout 只安排最终帧。即使写协程阻塞在前一帧上，也会在短时限后取消整条连接。
func (s *Session) RequestKickout(n *pb.KickoutNotify) error {
	if s.cfg.Client || n == nil {
		return session.ProtocolError
	}
	if proto.Size(n) > MaxEncrypted {
		s.Terminate(session.ErrTooLarge)
		return session.ErrTooLarge
	}
	payload, err := proto.Marshal(n)
	if err != nil {
		s.Terminate(err)
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stats.State == session.StateClosed || s.kick != nil {
		return session.ErrClosed
	}
	if s.active == nil {
		s.finishLocked(nil)
		return nil
	}
	s.kick = codec.NewSessionPacket(pb.SessionMsgId_SESSION_KICKOUT, payload)
	s.timer = time.AfterFunc(500*time.Millisecond, func() { s.Terminate(context.DeadlineExceeded) })
	s.active.signal()
	return nil
}

func (s *Session) Kickout(n *pb.KickoutNotify) error {
	if err := s.RequestKickout(n); err != nil {
		return err
	}
	<-s.ctx.Done()
	return s.cause
}
