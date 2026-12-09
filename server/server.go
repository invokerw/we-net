// Package server defines the public server contract and configuration. The M1
// release provides the transport and frame layers. Serving logical sessions
// requires the session engine and endpoint lifecycle from M2 and M3.
package server

import (
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Principal struct{ TenantID, PlayerID string }
type Authenticator func(context.Context, []byte) (Principal, error)
type Handler interface {
	OnBoot(*Server)
	OnShutdown(*Server)
	OnSession(context.Context, Principal, session.Session)
	OnStateChange(session.Session, session.State, session.State, error)
}

type BuiltinHandler struct{}

func (BuiltinHandler) OnBoot(*Server)                                                     {}
func (BuiltinHandler) OnShutdown(*Server)                                                 {}
func (BuiltinHandler) OnSession(context.Context, Principal, session.Session)              {}
func (BuiltinHandler) OnStateChange(session.Session, session.State, session.State, error) {}

type Stats struct {
	ActiveSessions     uint64 `json:"active_sessions"`
	DetachedSessions   uint64 `json:"detached_sessions"`
	DetachedBytes      uint64 `json:"detached_bytes"`
	HandshakesInFlight uint64 `json:"handshakes_in_flight"`
	SendBufBytes       uint64 `json:"send_buf_bytes"`
	RecvBufBytes       uint64 `json:"recv_buf_bytes"`
	ResumeAttempts     uint64 `json:"resume_attempts"`
	ResumeSuccesses    uint64 `json:"resume_successes"`
	ResumeFailures     uint64 `json:"resume_failures"`
	DetachedEvictions  uint64 `json:"detached_evictions"`
	Retransmits        uint64 `json:"retransmits"`
	Duplicates         uint64 `json:"duplicates"`
}

type Server struct {
	endpoints    []string
	overrides    []transport.Driver
	registry     *transport.Registry
	handler      Handler
	authenticate Authenticator
	key          *ecdh.PrivateKey
	limits       Limits
	grace        time.Duration
	logger       *slog.Logger
	closed       atomic.Bool
}

type Option func(*Server) error

func New(opts ...Option) (*Server, error) {
	s := &Server{handler: BuiltinHandler{}, limits: DefaultLimits(), grace: 120 * time.Second, logger: slog.Default()}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("server: nil option")
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	registry, err := drivers.NewRegistry(s.overrides...)
	if err != nil {
		return nil, err
	}
	s.registry = registry
	for _, ep := range s.endpoints {
		if _, err := registry.Lookup(ep); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Serve is reserved for the M3 server lifecycle. M1 reports errors.ErrUnsupported before listening.
func (s *Server) Serve(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return net.ErrClosed
	}
	return fmt.Errorf("server: logical session engine: %w", errors.ErrUnsupported)
}

func (s *Server) Shutdown(ctx context.Context) error { s.closed.Store(true); return nil }
func (s *Server) Stats() Stats                       { return Stats{} }
