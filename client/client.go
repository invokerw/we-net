// Package client 负责首次认证和向同一端点自动恢复连接。
package client

import (
	"context"
	"crypto/ed25519"
	"errors"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Option func(*Client) error

const handshakeTimeout = 10 * time.Second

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

func WithServerPublicKey(key ed25519.PublicKey) Option {
	return func(c *Client) error {
		if len(key) != ed25519.PublicKeySize {
			return errors.New("client: invalid Ed25519 public key")
		}
		c.key = slices.Clone(key)
		return nil
	}
}

type Stats struct{ DialAttempts, ResumeSuccesses uint64 }
type Client struct {
	endpoint     string
	onGameData   func(session.Session, *pb.GameData)
	onDisconnect func(session.Session, error)
	onClose      func(session.Session, error)
	driver       transport.Driver
	overrides    []transport.Driver
	auth         *pb.SessionAuth
	key          ed25519.PublicKey
	mu           sync.Mutex
	current      *connection
	closed       bool
	stats        Stats
}

type connection struct {
	ready, done chan struct{}
	stop        func() // 认证期间取消拨号，成功后关闭会话。由 Client.mu 保护。
	s           *intsession.SessionImpl
	err         error
}

func New(endpoint string, opts ...Option) (*Client, error) {
	c := &Client{endpoint: endpoint, auth: &pb.SessionAuth{}}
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
	return c, nil
}

// 回调在首次 Connect 前注册。
func (c *Client) OnGameData(handler func(session.Session, *pb.GameData)) { c.onGameData = handler }

func (c *Client) OnDisconnect(handler func(session.Session, error)) { c.onDisconnect = handler }

func (c *Client) OnClose(handler func(session.Session, error)) { c.onClose = handler }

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
	c.mu.Unlock()
	defer cancel()
	link, ack, err := c.login(dialCtx)
	c.mu.Lock()
	if err == nil {
		err = dialCtx.Err()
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
	a.s = intsession.NewClientSession(link, ack)
	a.s.OnMessage(func(id uint16, msg proto.Message) error {
		data, ok := msg.(*pb.GameData)
		if id != uint16(pb.AppMsgID_APP_GAME_DATA) || !ok {
			return session.ProtocolError
		}
		if c.onGameData != nil {
			c.onGameData(a.s, data)
		}
		return nil
	})
	lifetime, stop := context.WithCancel(context.Background())
	a.stop = stop
	close(a.ready)
	c.mu.Unlock()
	go c.maintain(lifetime, stop, a, ack)
	return a.s, nil
}

// 拨号失败和会话结束都在资源释放后才允许下一次登录。
func (c *Client) finish(a *connection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = nil
	close(a.done)
}

// Close 永久关闭客户端，同时取消拨号、握手和退避。
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	a := c.current
	if a == nil {
		c.mu.Unlock()
		return nil
	}
	a.stop()
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.done:
		return nil
	}
}

func (c *Client) Stats() Stats { c.mu.Lock(); defer c.mu.Unlock(); return c.stats }

func (c *Client) dial(ctx context.Context) (protocol.Link, error) {
	c.mu.Lock()
	c.stats.DialAttempts++
	c.mu.Unlock()
	link, err := c.driver.Dial(ctx, c.endpoint)
	if err != nil {
		return nil, err
	}
	if c.key == nil {
		return &protocol.Conn{Link: link}, nil
	}
	secureLink, err := secure.Client(ctx, link, c.key)
	if err != nil {
		link.Close()
		return nil, err
	}
	return secureLink, nil
}

func (c *Client) login(ctx context.Context) (protocol.Link, *pb.SessionAuthAck, error) {
	link, err := c.dial(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH, c.auth); err != nil {
		return link, nil, err
	}
	ack := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil {
		return link, nil, err
	}
	if !ack.Success {
		return link, nil, session.AuthDenied
	}
	maxSize := uint32(protocol.MaxPlain)
	if c.key != nil {
		maxSize = protocol.MaxEncrypted
	}
	if ack.SessionId == 0 || len(ack.SessionToken) == 0 ||
		ack.HeartbeatIntervalMs == 0 || ack.HeartbeatTimeoutMs <= ack.HeartbeatIntervalMs ||
		ack.MaxPlainBytes == 0 || ack.MaxPlainBytes > maxSize {
		return link, nil, session.ProtocolError
	}
	return link, ack, nil
}
