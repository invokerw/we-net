// Package server accepts game sessions across transport endpoints.
package server

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Principal struct{ TenantID, PlayerID string }
type Authenticator func(context.Context, []byte) (Principal, error)

// EventHandler handles server lifecycle events and is shared by all sessions.
type EventHandler interface {
	session.EventHandler
	OnBoot(*Server)
	OnShutdown(*Server)
	// OnOpen runs once for the logical session. Anonymous sessions receive a
	// zero Principal. The context survives recovery and is cancelled at close.
	OnOpen(ctx context.Context, s session.Session, principal Principal)
}

// BuiltinHandler can be embedded to implement only the events of interest.
type BuiltinHandler struct{ session.BuiltinHandler }

func (BuiltinHandler) OnBoot(*Server)                                     {}
func (BuiltinHandler) OnShutdown(*Server)                                 {}
func (BuiltinHandler) OnOpen(context.Context, session.Session, Principal) {}

type serverConfig struct {
	compression  bool
	endpoints    []string
	overrides    []transport.Driver
	handler      EventHandler
	authenticate Authenticator
	encryption   encryptionConfig // used only during New
	limits       Limits
	grace        time.Duration
	logger       *slog.Logger
}

type Server struct {
	serverConfig
	drivers *transport.Registry
	keys    *secure.KeyPool

	mu                sync.Mutex // service startup and shutdown
	serving, stopping bool
	acceptCtx         context.Context
	stopAccept        context.CancelFunc
	drainCtx          context.Context
	done              chan struct{}
	workers           sync.WaitGroup
	admission         admission
	sessions          sessionRegistry
}

type Option func(*Server) error

// New creates a server with one handler for all listen endpoints and sessions.
// By default it accepts anonymous sessions with uncompressed DATA and uses the transport directly.
func New(listen []string, handler EventHandler, opts ...Option) (*Server, error) {
	if len(listen) == 0 {
		return nil, errors.New("server: at least one listen endpoint required")
	}
	if protocol.IsNilHandler(handler) {
		return nil, errors.New("server: nil event handler")
	}
	s := &Server{serverConfig: serverConfig{
		endpoints: slices.Clone(listen),
		handler:   handler,
		limits:    DefaultLimits(),
		grace:     120 * time.Second,
		logger:    slog.Default(),
	}}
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
	s.drivers = registry
	for _, ep := range s.endpoints {
		if _, err := registry.Lookup(ep); err != nil {
			return nil, err
		}
	}
	s.keys, err = s.encryption.newKeyPool()
	s.encryption = encryptionConfig{} // the pool owns its copy of the signing key
	if err != nil {
		return nil, err
	}
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.limits, s.grace, s.handler)
	s.admission.ips = make(map[string]*ipUsage)
	return s, nil
}

// RotateRSAKeys generates a new exchange pool for subsequent handshakes.
// In-flight handshakes and active sessions keep their selected keys.
func (s *Server) RotateRSAKeys() error {
	if s.keys == nil {
		return errors.New("server: encryption disabled")
	}
	return s.keys.Rotate()
}
