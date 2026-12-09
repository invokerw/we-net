// Package client defines the public client contract and configuration. M1
// implements the transport and frame layers. Connect uses the logical session
// engine and reconnect lifecycle scheduled for M2 and M3.
package client

import (
	"context"
	"crypto/ecdh"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

type Credentials func(context.Context) ([]byte, error)
type StateHandler func(session.Session, session.State, session.State, error)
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
	endpoints   []string
	registry    *transport.Registry
	key         *ecdh.PublicKey
	credentials Credentials
	policy      ReconnectPolicy
	limits      Limits
	tls         *tls.Config
	state       StateHandler
	logger      *slog.Logger
	closed      atomic.Bool
}

func New(opts ...Option) (*Client, error) {
	c := &Client{policy: ReconnectPolicy{100 * time.Millisecond, 5 * time.Second, 30 * time.Second}, limits: session.DefaultLimits(), logger: slog.Default()}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("client: nil option")
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	registry, err := drivers.NewRegistry(ws.NewTLS(ws.WithTLSConfig(c.tls)))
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

// Connect is reserved for the M3 client lifecycle. M1 reports errors.ErrUnsupported before dialing.
func (c *Client) Connect(ctx context.Context) (session.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed.Load() {
		return nil, net.ErrClosed
	}
	return nil, fmt.Errorf("client: logical session engine: %w", errors.ErrUnsupported)
}

func (c *Client) Close(ctx context.Context) error { c.closed.Store(true); return nil }
func (c *Client) Stats() Stats                    { return Stats{} }
