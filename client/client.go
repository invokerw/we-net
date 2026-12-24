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
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type BuiltinHandler = session.BuiltinHandler
type Option func(*Client) error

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

func WithLimits(l session.Limits) Option {
	return func(c *Client) error { c.limits = l; return l.Validate() }
}

type Stats struct{ DialAttempts, ResumeSuccesses uint64 }
type Client struct {
	endpoint  string
	handler   session.EventHandler
	driver    transport.Driver
	overrides []transport.Driver
	limits    session.Limits
	auth      *pb.SessionAuth
	key       ed25519.PublicKey
	mu        sync.Mutex
	current   *connection
	closed    bool
	stats     Stats
}

type connection struct {
	ready, done chan struct{}
	cancel      context.CancelFunc
	s           *protocol.Session
	err         error
}

func New(endpoint string, h session.EventHandler, opts ...Option) (*Client, error) {
	if h == nil {
		return nil, errors.New("client: handler required")
	}
	c := &Client{endpoint: endpoint, handler: h, limits: session.DefaultLimits(), auth: &pb.SessionAuth{}}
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

// Connect 并发调用共享首次认证，建立后 ctx 取消不会关闭会话。
func (c *Client) Connect(ctx context.Context) (session.Session, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, session.ErrClosed
	}
	if a := c.current; a != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-a.ready:
		}
		if a.err != nil {
			return nil, a.err
		}
		if a.s.State() == session.StateClosed {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-a.done:
				return c.Connect(ctx)
			}
		}
		return a.s, nil
	}
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	a := &connection{ready: make(chan struct{}), done: make(chan struct{}), cancel: cancel}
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
		c.current = nil
		close(a.ready)
		c.mu.Unlock()
		if link != nil {
			link.Close()
		}
		close(a.done)
		return nil, err
	}
	a.s = protocol.New(protocol.Config{
		ID: ack.SessionId, UserID: ack.UserId, UserData: ack.UserData, Handler: c.handler, Client: true,
		Limits: c.limits, MaxPlain: int(ack.MaxPlain), Compression: ack.Compression,
		Heartbeat: time.Duration(ack.HeartbeatInterval) * time.Millisecond,
		Timeout:   time.Duration(ack.HeartbeatTimeout) * time.Millisecond,
		Grace:     time.Duration(ack.GracePeriod) * time.Millisecond,
	})
	a.s.Start(link, nil, nil)
	close(a.ready)
	c.mu.Unlock()
	go c.maintain(a, ack.SessionToken)
	return a.s, nil
}

// Close 永久关闭客户端，同时取消拨号、握手和退避。
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	a := c.current
	if a != nil {
		a.cancel()
		if a.s != nil {
			a.s.RequestClose()
		}
	}
	c.mu.Unlock()
	if a == nil {
		return nil
	}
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
		return link, nil
	}
	if err := secure.WriteStart(ctx, link); err != nil {
		link.Close()
		return nil, err
	}
	policy := secure.ClientPolicy{Pinned: c.key}
	secureLink, _, err := policy.Handshake(ctx, link)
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
	if ack.SessionId == 0 || len(ack.SessionToken) == 0 || ack.HeartbeatInterval == 0 || ack.HeartbeatTimeout <= ack.HeartbeatInterval || ack.MaxPlain == 0 || ack.MaxPlain > maxSize {
		return link, nil, session.ProtocolError
	}
	return link, ack, nil
}
