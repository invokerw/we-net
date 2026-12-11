// Package server accepts game sessions across transport endpoints.
package server

import (
	"context"
	"crypto/ecdh"
	"errors"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Principal struct{ TenantID, PlayerID string }
type Authenticator func(context.Context, []byte) (Principal, error)

// CallbackFactory creates callbacks once per logical session. Anonymous sessions
// receive the zero Principal. The callbacks are retained across reconnects.
type CallbackFactory func(Principal) session.Callbacks

type Handler interface {
	OnBoot(*Server)
	OnShutdown(*Server)
	OnStateChange(session.Session, session.State, session.State, error)
}

type BuiltinHandler struct{}

func (BuiltinHandler) OnBoot(*Server)                                                     {}
func (BuiltinHandler) OnShutdown(*Server)                                                 {}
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
	compression            bool
	endpoints              []string
	overrides              []transport.Driver
	registry               *transport.Registry
	handler                Handler
	newCallbacks           CallbackFactory
	authenticate           Authenticator
	key                    *ecdh.PrivateKey
	explicitPlaintext      bool
	limits                 Limits
	grace                  time.Duration
	logger                 *slog.Logger
	mu                     sync.Mutex // orders candidate reservation, READY, eviction and shutdown
	serving, stopping      bool
	acceptCtx              context.Context
	stopAccept             context.CancelFunc
	drainCtx               context.Context
	done                   chan struct{}
	workers, callbacks     sync.WaitGroup
	admission              admission
	sessions               sessionRegistry
	sendBudget, recvBudget *protocol.Budget
	totals                 Stats
}

type Option func(*Server) error

// New creates a server for one or more listen endpoints. By default it accepts
// anonymous sessions with uncompressed DATA and uses the transport directly.
func New(listen []string, newCallbacks CallbackFactory, opts ...Option) (*Server, error) {
	if len(listen) == 0 {
		return nil, errors.New("server: at least one listen endpoint required")
	}
	if newCallbacks == nil {
		return nil, errors.New("server: nil callback factory")
	}
	s := &Server{
		endpoints:    slices.Clone(listen),
		newCallbacks: newCallbacks,
		handler:      BuiltinHandler{},
		limits:       DefaultLimits(),
		grace:        120 * time.Second,
		logger:       slog.Default(),
	}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("server: nil option")
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	if s.explicitPlaintext && s.key != nil {
		return nil, errors.New("server: WithPlaintext conflicts with WithServerKey")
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
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.grace)
	s.admission.ips = make(map[string]*ipUsage)
	s.sendBudget = protocol.NewBudget(int(min(s.limits.GlobalSendBytes, int64(math.MaxInt))))
	s.recvBudget = protocol.NewBudget(int(min(s.limits.GlobalReceiveBytes, int64(math.MaxInt))))
	return s, nil
}
