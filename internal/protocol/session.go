package protocol

import (
	"context"
	"sync"
	"sync/atomic"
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
	ManagedTimeouts           bool // 服务端由 Manager 统一检查收包和恢复超时
}

// binding 只保存物理连接的状态。读写协程和发送队列由会话长期持有。
type binding struct {
	link        Link
	ctx         context.Context
	cancel      context.CancelCauseFunc
	barrier     *codec.Packet // 交接标记之前的任务属于旧连接
	sent        atomic.Uint64
	deferRedial bool
}

// Session 的入口方法负责加锁，组包入队、确认及连接切换按同一顺序提交。
// 网络 I/O 和业务回调在锁外执行。
type Session struct {
	cfg      Config
	token    [sessionTokenSize]byte
	codec    *codec.PacketCodec
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	detached chan struct{}
	resumed  chan *binding  // 只交接新连接，消息和生命周期回调都由读协程直接执行
	io       sync.WaitGroup // 常驻写协程、连接关闭和恢复握手

	sendSeq     *reliable.Sequence
	recvTracker *reliable.RecvTracker
	sendBuffer  *reliable.SendBuffer
	sendCh      chan *codec.Packet

	// 状态可独立查询。涉及连接、收发进度的判断和状态转换都在 mu 下进行。
	state     atomic.Uint32
	mu        sync.Mutex
	active    *binding
	lastRecv  time.Time
	expires   time.Time
	timer     *time.Timer
	value     any
	attempted uint64 // 跨连接保留，区分首次发送和重传
	stats     session.Stats
	cause     error
	kick      *codec.Packet
}

func New(cfg Config) *Session {
	return newSession(cfg, codec.NewPacketCodec(codec.CompressionConfig{Enabled: cfg.Compression}))
}

func newSession(cfg Config, packetCodec *codec.PacketCodec) *Session {
	if cfg.Limits.SendMessages <= 0 {
		cfg.Limits.SendMessages = reliable.DefaultBufferSize
	}
	ctx, cancel := context.WithCancel(context.Background())
	value := cfg.UserData
	cfg.UserData = nil
	return &Session{
		cfg: cfg, ctx: ctx, cancel: cancel, value: value,
		done:        make(chan struct{}),
		detached:    make(chan struct{}, 1),
		resumed:     make(chan *binding, 1),
		codec:       packetCodec,
		sendSeq:     reliable.NewSequence(),
		recvTracker: reliable.NewRecvTracker(),
		sendBuffer:  reliable.NewSendBuffer(cfg.Limits.SendMessages),
		sendCh:      make(chan *codec.Packet, 2*cfg.Limits.SendMessages),
	}
}

// Start 仅在握手响应成功且索引已提交后调用一次。同账号的回调按登录顺序串行发布。
func (s *Session) Start(link Link, previous <-chan struct{}, removed func()) {
	s.mu.Lock()
	b := s.bindLocked(link)
	s.io.Go(s.sendLoop)
	s.mu.Unlock()
	go func() {
		if previous != nil {
			<-previous
		}
		// 等待期间已被替换或终止的服务端会话跳过整组回调。
		s.mu.Lock()
		publish := s.cfg.Client || s.State() != session.StateClosed && s.kick == nil
		s.mu.Unlock()
		if publish {
			s.cfg.Handler.OnOpen(s.ctx, s)
			s.readLoop(b)
		}
		<-s.ctx.Done()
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

func (s *Session) bindLocked(link Link) *binding {
	ctx, cancel := context.WithCancelCause(s.ctx)
	b := &binding{link: link, ctx: ctx, cancel: cancel}
	s.stats.Generation++
	s.active = b
	s.lastRecv = time.Now()
	s.setStateLocked(session.StateActive)
	return b
}

func (s *Session) ID() uint64 { return s.cfg.ID }

func (s *Session) UserID() string { return s.cfg.UserID }

func (s *Session) Context() any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.value
}

func (s *Session) SetContext(v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.value = v
}

func (s *Session) State() session.State { return session.State(s.state.Load()) }

func (s *Session) setStateLocked(state session.State) { s.state.Store(uint32(state)) }

func (s *Session) countersLocked() session.Stats {
	st := s.stats
	if b := s.active; b != nil {
		st.Sent += b.sent.Load()
	}
	return st
}

// 断开时只结算一次本代计数，旧连接迟到的写结果留在旧 binding。
func (s *Session) unbindLocked() {
	if b := s.active; b != nil {
		s.stats = s.countersLocked()
		s.active = nil
		s.io.Go(func() { b.link.Close() })
	}
}

func (s *Session) Stats() session.Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.countersLocked()
	st.State = s.State()
	st.SendBufBytes = s.sendBuffer.Bytes()
	if t := s.sendBuffer.Oldest(); !t.IsZero() {
		st.OldestUnacked = time.Since(t)
	}
	return st
}

func (s *Session) Done() <-chan struct{} { return s.done }

func (s *Session) Lifetime() context.Context { return s.ctx }

func (s *Session) Detached() <-chan struct{} { return s.detached }

func (s *Session) notifyDetached() {
	select {
	case s.detached <- struct{}{}:
	default:
	}
}

func (s *Session) Received() uint32 { return s.recvTracker.LastSeq() }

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
	if s.State() == session.StateClosed {
		return
	}
	s.cause = cause
	s.unbindLocked()
	s.setStateLocked(session.StateClosed)
	if s.timer != nil {
		s.timer.Stop()
	}
	s.drainSendCh()
	s.sendBuffer.Clear()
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
	if s.State() == session.StateClosed || s.kick != nil {
		return session.ErrClosed
	}
	if s.active == nil {
		s.finishLocked(nil)
		return nil
	}
	s.kick = codec.NewSessionPacket(pb.SessionMsgId_SESSION_KICKOUT, payload)
	s.timer = time.AfterFunc(500*time.Millisecond, func() { s.Terminate(context.DeadlineExceeded) })
	select {
	case s.sendCh <- s.kick:
	default: // 写协程取下一个包时会优先检查 kick。
	}
	return nil
}

func (s *Session) Kickout(n *pb.KickoutNotify) error {
	if err := s.RequestKickout(n); err != nil {
		return err
	}
	<-s.ctx.Done()
	return s.cause
}
