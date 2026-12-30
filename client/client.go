// Package client 负责首次认证和向同一端点自动恢复连接。
package client

import (
	"context"
	"crypto/ed25519"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Option func(*Client) error

const handshakeTimeout = 10 * time.Second

// ClientState 表示客户端生命周期和当前连接状态。
// StateDisconnected 表示保留会话、正在按照重连策略恢复的阶段。
type ClientState int32

const (
	StateClosed ClientState = iota
	StateConnecting
	StateConnected
	StateDisconnected
	StateClosing

	// ClientState* 是带类型名前缀的等价常量，便于和 session.State 一起使用。
	ClientStateClosed       = StateClosed
	ClientStateConnecting   = StateConnecting
	ClientStateConnected    = StateConnected
	ClientStateDisconnected = StateDisconnected
	ClientStateClosing      = StateClosing
)

func (s ClientState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateDisconnected:
		return "disconnected"
	case StateClosing:
		return "closing"
	default:
		return "unknown"
	}
}

// ReconnectPolicy 控制断线恢复的退避和尝试次数。
// MaxAttempts 为 0 时表示只受服务端 ReconnectTimeout 限制。
type ReconnectPolicy struct {
	Backoff     []time.Duration
	MaxAttempts int
	Jitter      bool
}

// DefaultReconnectPolicy 返回客户端默认的恢复策略。
func DefaultReconnectPolicy() ReconnectPolicy {
	return ReconnectPolicy{
		Backoff: []time.Duration{
			100 * time.Millisecond,
			200 * time.Millisecond,
			500 * time.Millisecond,
			1 * time.Second,
			2 * time.Second,
			5 * time.Second,
		},
		MaxAttempts: 10,
		Jitter:      true,
	}
}

// StatsConfig 控制是否采集客户端拨号和恢复计数。
type StatsConfig struct {
	Enabled bool
}

// ClientCallbacks 是客户端生命周期回调集合。回调应在 New 时通过 WithCallbacks 传入，
// 客户端启动后只读取这份配置，不再支持运行时替换。
type ClientCallbacks struct {
	OnMessage    func(session.Session, uint16, []byte)
	OnConnect    func(session.Session)
	OnDisconnect func(session.Session, error)
	OnReconnect  func(session.Session)
	OnClose      func(session.Session, error)
}

// Callbacks 是 ClientCallbacks 的简短别名。
type Callbacks = ClientCallbacks

// CallbackConfig 是 ClientCallbacks 的兼容别名。
type CallbackConfig = ClientCallbacks

func WithDriver(d transport.Driver) Option {
	return func(c *Client) error { c.overrides = append(c.overrides, d); return nil }
}

func WithAuth(req *pb.SessionAuth) Option {
	return func(c *Client) error {
		if req == nil || req.Method == "" {
			return errors.New("client: authentication method required")
		}
		c.auth = proto.Clone(req).(*pb.SessionAuth)
		return nil
	}
}

// WithServerPublicKey 固定服务端签名公钥，登录和恢复都要求使用记录加密。
func WithServerPublicKey(key ed25519.PublicKey) Option {
	return func(c *Client) error {
		if len(key) != ed25519.PublicKeySize {
			return errors.New("client: invalid Ed25519 public key")
		}
		c.key = slices.Clone(key)
		return nil
	}
}

// WithReconnectPolicy 设置断线恢复策略。Backoff 为空时使用默认退避序列。
func WithReconnectPolicy(policy ReconnectPolicy) Option {
	return func(c *Client) error {
		if policy.MaxAttempts < 0 {
			return errors.New("client: reconnect MaxAttempts must be non-negative")
		}
		if len(policy.Backoff) == 0 {
			policy.Backoff = DefaultReconnectPolicy().Backoff
		}
		for _, delay := range policy.Backoff {
			if delay <= 0 {
				return errors.New("client: reconnect backoff must be positive")
			}
		}
		c.reconnectPolicy = ReconnectPolicy{
			Backoff:     slices.Clone(policy.Backoff),
			MaxAttempts: policy.MaxAttempts,
			Jitter:      policy.Jitter,
		}
		return nil
	}
}

// WithLogger 设置客户端使用的结构化日志记录器。传入 nil 时使用 slog.Default。
func WithLogger(logger *slog.Logger) Option {
	return func(c *Client) error {
		c.logger = logger
		return nil
	}
}

// WithStatsConfig 设置统计计数配置。默认开启统计。
func WithStatsConfig(config StatsConfig) Option {
	return func(c *Client) error {
		c.statsEnabled = config.Enabled
		return nil
	}
}

// WithStats 是 WithStatsConfig(StatsConfig{Enabled: enabled}) 的便捷写法。
func WithStats(enabled bool) Option {
	return WithStatsConfig(StatsConfig{Enabled: enabled})
}

// WithCallbacks 设置客户端的全部生命周期回调。
func WithCallbacks(callbacks ClientCallbacks) Option {
	return func(c *Client) error {
		c.callbacks = callbacks
		return nil
	}
}

// Stats 是客户端生命周期内的累计计数。
type Stats struct {
	DialAttempts    uint64
	ResumeAttempts  uint64
	ResumeSuccesses uint64
	ResumeFailures  uint64
	Disconnects     uint64
}

type Client struct {
	endpoint        string
	callbacks       ClientCallbacks
	driver          transport.Driver
	overrides       []transport.Driver
	auth            *pb.SessionAuth
	key             ed25519.PublicKey
	logger          *slog.Logger
	reconnectPolicy ReconnectPolicy
	statsEnabled    bool
	mu              sync.Mutex
	current         *connection
	closed          bool
	state           atomic.Int32
	stats           Stats
}

type connection struct {
	ready, done chan struct{}
	stop        func() // 认证期间取消拨号，成功后关闭会话。由 Client.mu 保护。
	s           *intsession.SessionImpl
	hello       *pb.ServerHello // 首次握手的通信参数，恢复时只核对，不替换
	err         error
}

func New(endpoint string, opts ...Option) (*Client, error) {
	c := &Client{
		endpoint:        endpoint,
		auth:            &pb.SessionAuth{},
		reconnectPolicy: DefaultReconnectPolicy(),
		statsEnabled:    true,
	}
	c.state.Store(int32(StateClosed))
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("client: nil option")
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	r, err := drivers.NewRegistry(c.overrides...)
	if err != nil {
		return nil, err
	}
	c.driver, err = r.Lookup(endpoint)
	if err != nil {
		return nil, err
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	c.logger = c.logger.With("component", "client", "endpoint", endpoint, "transport", c.driver.Scheme())
	return c, nil
}

// State 返回客户端当前状态。
func (c *Client) State() ClientState { return ClientState(c.state.Load()) }

func (c *Client) recordStats(update func(*Stats)) {
	if !c.statsEnabled || update == nil {
		return
	}
	c.mu.Lock()
	update(&c.stats)
	c.mu.Unlock()
}

// Connect 并发调用共享首次认证，建立后 ctx 取消不会关闭会话。
func (c *Client) Connect(ctx context.Context) (session.Session, error) {
	c.mu.Lock()
	for !c.closed && c.current != nil {
		a := c.current
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-a.ready:
		}
		if a.err != nil {
			return nil, a.err
		}
		if a.s.State() != session.StateClosed {
			return a.s, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-a.done:
		}
		c.mu.Lock()
	}
	if c.closed {
		c.mu.Unlock()
		return nil, session.ErrClosed
	}
	dialCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	a := &connection{ready: make(chan struct{}), done: make(chan struct{}), stop: cancel}
	c.current = a
	c.state.Store(int32(StateConnecting))
	c.mu.Unlock()
	defer cancel()
	link, hello, err := c.dial(dialCtx)
	var ack *pb.SessionAuthAck
	if err == nil {
		ack, err = c.login(dialCtx, link)
	}
	c.mu.Lock()
	if err == nil {
		err = dialCtx.Err()
	}
	if err == nil && c.closed {
		err = session.ErrClosed
	}
	if err == nil {
		a.s, err = intsession.NewClientSession(link, hello, ack)
	}
	if err != nil {
		a.err = err
		close(a.ready)
		c.mu.Unlock()
		if link != nil {
			link.Close()
		}
		c.finish(a)
		return nil, err
	}
	a.hello = hello
	if handler := c.callbacks.OnMessage; handler != nil {
		a.s.OnMessage(func(msgID uint16, payload []byte) error {
			handler(a.s, msgID, payload)
			return nil
		})
	}
	lifetime, stop := context.WithCancel(context.Background())
	a.stop = stop
	c.state.Store(int32(StateConnected))
	close(a.ready)
	c.mu.Unlock()
	go c.maintain(lifetime, stop, a)
	if handler := c.callbacks.OnConnect; handler != nil {
		handler(a.s)
	}
	return a.s, nil
}

// 拨号失败和会话结束都在资源释放后才允许下一次登录。
func (c *Client) finish(a *connection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current == a {
		c.current = nil
		c.state.Store(int32(StateClosed))
	}
	close(a.done)
}

// Close 永久关闭客户端，同时取消拨号、握手和退避。
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.state.Store(int32(StateClosing))
	a := c.current
	if a == nil {
		c.state.Store(int32(StateClosed))
		c.mu.Unlock()
		return nil
	}
	if a.stop != nil {
		a.stop()
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.done:
		return nil
	}
}

func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.statsEnabled {
		return Stats{}
	}
	return c.stats
}

func (c *Client) dial(ctx context.Context) (protocol.Link, *pb.ServerHello, error) {
	c.recordStats(func(stats *Stats) { stats.DialAttempts++ })
	raw, err := c.driver.Dial(ctx, c.endpoint)
	if err != nil {
		return nil, nil, err
	}
	link, hello, err := protocol.ClientHandshake(ctx, raw, c.driver.Scheme(), c.key)
	if err != nil {
		raw.Close()
		return nil, nil, err
	}
	return link, hello, nil
}

func (c *Client) login(ctx context.Context, link protocol.Link) (*pb.SessionAuthAck, error) {
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH, c.auth); err != nil {
		return nil, err
	}
	ack := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		return nil, err
	}
	return ack, nil
}
