// Package server accepts and authenticates game sessions across transport endpoints.
package server

import (
	"context"
	"crypto/ecdh"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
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
	endpoints              []string
	overrides              []transport.Driver
	registry               *transport.Registry
	handler                Handler
	authenticate           Authenticator
	key                    *ecdh.PrivateKey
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
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.grace)
	s.admission.ips = make(map[string]*ipUsage)
	s.sendBudget = protocol.NewBudget(int(min(s.limits.GlobalSendBytes, int64(math.MaxInt))))
	s.recvBudget = protocol.NewBudget(int(min(s.limits.GlobalReceiveBytes, int64(math.MaxInt))))
	return s, nil
}
