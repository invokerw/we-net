// Package server accepts game sessions across transport endpoints.
package server

import (
	"context"
	"errors"
	"log/slog"
	"math"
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
	compression            bool
	endpoints              []string
	overrides              []transport.Driver
	registry               *transport.Registry
	handler                EventHandler
	authenticate           Authenticator
	encryption             encryptionConfig // used only during New
	keys                   *secure.KeyPool
	limits                 Limits
	grace                  time.Duration
	logger                 *slog.Logger
	mu                     sync.Mutex // orders candidate reservation, READY, eviction and shutdown
	serving, stopping      bool
	acceptCtx              context.Context
	stopAccept             context.CancelFunc
	drainCtx               context.Context
	done                   chan struct{}
	workers, handlers      sync.WaitGroup
	admission              admission
	sessions               sessionRegistry
	sendBudget, recvBudget *protocol.Budget
	totals                 Stats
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
	s := &Server{
		endpoints: slices.Clone(listen),
		handler:   handler,
		limits:    DefaultLimits(),
		grace:     120 * time.Second,
		logger:    slog.Default(),
	}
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
	s.keys, err = s.encryption.newKeyPool()
	s.encryption = encryptionConfig{} // the pool owns its copy of the signing key
	if err != nil {
		return nil, err
	}
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.grace)
	s.admission.ips = make(map[string]*ipUsage)
	s.sendBudget = protocol.NewBudget(int(min(s.limits.GlobalSendBytes, int64(math.MaxInt))))
	s.recvBudget = protocol.NewBudget(int(min(s.limits.GlobalReceiveBytes, int64(math.MaxInt))))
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
