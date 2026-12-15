// Package client connects and resumes game sessions at a single endpoint.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

// Credentials supplies player credentials synchronously during login or recovery.
// The provider may call [Client.Stats], but must not wait for [Client.Connect]
// or [Client.Close] on the same client. Both can wait for the provider to return.
type Credentials func(context.Context) ([]byte, error)

// EventHandler handles events for the client's logical sessions.
type EventHandler interface {
	session.EventHandler
	// OnOpen runs once when the client publishes a new session. Its context
	// survives link recovery and is cancelled when the logical session ends.
	OnOpen(ctx context.Context, s session.Session)
}

// BuiltinHandler can be embedded to implement only the events of interest.
type BuiltinHandler struct{ session.BuiltinHandler }

func (BuiltinHandler) OnOpen(context.Context, session.Session) {}

type Limits = session.Limits
type ReconnectPolicy struct{ Initial, Maximum, StableAfter time.Duration }
type Option func(*Client) error
type Stats struct {
	DialAttempts    uint64        `json:"dial_attempts"`
	ResumeAttempts  uint64        `json:"resume_attempts"`
	ResumeSuccesses uint64        `json:"resume_successes"`
	ResumeFailures  uint64        `json:"resume_failures"`
	Retransmits     uint64        `json:"retransmits"`
	Duplicates      uint64        `json:"duplicates"`
	SendBufBytes    uint64        `json:"send_buf_bytes"`
	RecvBufBytes    uint64        `json:"recv_buf_bytes"`
	RTT             time.Duration `json:"rtt"`
}

type Client struct {
	compression bool
	endpoint    string
	driver      transport.Driver
	overrides   []transport.Driver
	security    secure.ClientPolicy
	trustedWSS  bool
	credentials Credentials
	policy      ReconnectPolicy
	limits      Limits
	tls         *tls.Config
	handler     EventHandler
	logger      *slog.Logger

	// mu protects closed, current, totals and login.cancel. It also guards
	// publication of login.engine, login.result and login.err. When both
	// locks are needed, acquire Client.mu before Engine.mu.
	mu      sync.Mutex
	closed  bool
	current *login
	totals  Stats
}

// New creates a client that always dials endpoint, including during recovery.
// By default it follows the server's encryption offer. On an unauthenticated
// transport the first offer can be replaced. Use WithServerPublicKey to
// require an encrypted connection to a known gateway.
func New(endpoint string, handler EventHandler, opts ...Option) (*Client, error) {
	// A URL parser can otherwise treat a second endpoint as part of a WS path.
	if strings.Count(endpoint, "://") != 1 {
		return nil, errors.New("client: expected one endpoint")
	}
	if protocol.IsNilHandler(handler) {
		return nil, errors.New("client: nil event handler")
	}
	c := &Client{
		endpoint:    endpoint,
		handler:     handler,
		compression: true,
		policy:      ReconnectPolicy{100 * time.Millisecond, 5 * time.Second, 30 * time.Second},
		limits:      session.DefaultLimits(),
		logger:      slog.Default(),
	}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("client: nil option")
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	customWSS := (c.tls != nil || c.trustedWSS) && slices.ContainsFunc(c.overrides, func(d transport.Driver) bool { return d.Scheme() == transport.SchemeWSS })
	if c.tls != nil && !customWSS {
		c.overrides = append(c.overrides, ws.NewTLS(ws.WithTLSConfig(c.tls)))
	}
	registry, err := drivers.NewRegistry(c.overrides...)
	if err != nil {
		return nil, err
	}
	c.driver, err = registry.Lookup(endpoint)
	if err != nil {
		return nil, err
	}
	if c.trustedWSS {
		if c.driver.Scheme() != transport.SchemeWSS || customWSS || (c.tls != nil && c.tls.InsecureSkipVerify) {
			return nil, errors.New("client: WithTrustedWSS requires the built-in WSS driver with certificate verification")
		}
	}
	c.overrides, c.tls = nil, nil
	return c, nil
}
