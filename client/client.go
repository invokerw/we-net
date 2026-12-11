// Package client connects game sessions and resumes them across configured endpoints.
package client

import (
	"context"
	"crypto/ecdh"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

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
	DialAttempts     uint64        `json:"dial_attempts"`
	EndpointSwitches uint64        `json:"endpoint_switches"`
	ResumeAttempts   uint64        `json:"resume_attempts"`
	ResumeSuccesses  uint64        `json:"resume_successes"`
	ResumeFailures   uint64        `json:"resume_failures"`
	Retransmits      uint64        `json:"retransmits"`
	Duplicates       uint64        `json:"duplicates"`
	SendBufBytes     uint64        `json:"send_buf_bytes"`
	RecvBufBytes     uint64        `json:"recv_buf_bytes"`
	RTT              time.Duration `json:"rtt"`
}

type Client struct {
	compression         bool
	endpoints           []string
	registry            *transport.Registry
	overrides           []transport.Driver
	key                 *ecdh.PublicKey
	explicitPlaintext   bool
	credentials         Credentials
	policy              ReconnectPolicy
	limits              Limits
	tls                 *tls.Config
	handler             EventHandler
	logger              *slog.Logger
	mu                  sync.Mutex
	closed              bool
	current             *login
	engine              *protocol.Engine
	preferred, lastDial int
	totals              Stats
}

// New creates a client with a handler and at least one endpoint in dial order.
// It uses the transport directly by default. WithServerPublicKey enables pinned Noise.
func New(endpoints []string, handler EventHandler, opts ...Option) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("client: at least one endpoint required")
	}
	if protocol.IsNilHandler(handler) {
		return nil, errors.New("client: nil event handler")
	}
	c := &Client{
		endpoints:   slices.Clone(endpoints),
		handler:     handler,
		compression: true,
		lastDial:    -1,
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
	if c.explicitPlaintext && c.key != nil {
		return nil, errors.New("client: WithPlaintext conflicts with WithServerPublicKey")
	}
	overrides := c.overrides
	if c.tls != nil {
		provided := false
		for _, d := range overrides {
			if d.Scheme() == transport.SchemeWSS {
				provided = true
				break
			}
		}
		if !provided {
			overrides = append(overrides, ws.NewTLS(ws.WithTLSConfig(c.tls)))
		}
	}
	registry, err := drivers.NewRegistry(overrides...)
	if err != nil {
		return nil, err
	}
	c.registry = registry
	for _, ep := range c.endpoints {
		if _, err := registry.Lookup(ep); err != nil {
			return nil, err
		}
	}
	return c, nil
}
