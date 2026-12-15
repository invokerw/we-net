package server

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type entry struct {
	engine      *protocol.Engine
	pending     *protocol.Dispatcher // until the first successful commit
	principal   Principal
	digest      secure.TokenDigest
	offer       protocol.Offer
	compression wire.Compression

	candidate  *candidate
	epoch      uint64
	detachedAt time.Time
	held       int64
	index      int // -1 while absent from the offline heap
}

// mu serializes reservation, READY, eviction and freeze. It can nest
// Engine.mu. No operation here needs to take Server.mu.
type sessionRegistry struct {
	mu                     sync.Mutex
	stopping               bool
	handler                EventHandler
	handlers               sync.WaitGroup
	limits                 Limits
	grace                  time.Duration
	sendBudget, recvBudget *protocol.Budget
	totals                 Stats

	shards  [32]map[session.ID]*entry
	offline expiryWheel
	bytes   int64
	changes *protocol.Changes
}

func (r *sessionRegistry) init(limits Limits, grace time.Duration, handler EventHandler) {
	r.limits, r.grace, r.handler = limits, grace, handler
	r.sendBudget = protocol.NewBudget(int(min(limits.GlobalSendBytes, int64(math.MaxInt))))
	r.recvBudget = protocol.NewBudget(int(min(limits.GlobalReceiveBytes, int64(math.MaxInt))))
	r.offline.init(grace)
	for i := range r.shards {
		r.shards[i] = make(map[session.ID]*entry)
	}
	r.changes = protocol.NewChanges()
}

func (r *sessionRegistry) shard(id session.ID) map[session.ID]*entry {
	return r.shards[int(id[0])%len(r.shards)]
}

func (r *sessionRegistry) register(e *entry) {
	e.index = -1
	id := e.engine.ID()
	r.shard(id)[id] = e
	e.pending = e.engine.Subscribe(r.changes)
}

// A failed first handshake can leave a resumable entry. Start its handler
// exactly once, when either OPEN or a subsequent RESUME commits.
func (r *sessionRegistry) startHandler(e *entry) {
	events := e.pending
	if events == nil {
		return
	}
	e.pending = nil
	r.handlers.Go(func() {
		s := newServerSession(e.engine, r)
		events.Run(s, r.handler, func(ctx context.Context, handle session.Session) {
			r.handler.OnOpen(ctx, handle, e.principal)
		})
		s.registry.Store(nil)
		// An evicted entry can still have a retiring writer holding quota.
		// Join it before the server publishes OnShutdown.
		_ = e.engine.End(context.Background(), session.Normal)
	})
}

func (r *sessionRegistry) retire(e *entry) {
	id := e.engine.ID()
	delete(r.shard(id), id)
	r.removeOffline(e)
	e.digest = secure.TokenDigest{}
	if e.candidate != nil {
		e.candidate.cancel()
		e.candidate = nil
	}
	r.changes.Forget(e.engine)
	stats := e.engine.Stats()
	r.totals.Retransmits += stats.Retransmits
	r.totals.Duplicates += stats.Duplicates
}

func (r *sessionRegistry) freeze() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopping = true
	for _, shard := range r.shards {
		for _, e := range shard {
			e.engine.Freeze()
		}
	}
}

// Called after all handshake workers have exited. Wait outside the lock so
// offline sends and application callbacks can finish during shutdown.
func (r *sessionRegistry) drain(ctx context.Context) {
	var draining sync.WaitGroup
	r.mu.Lock()
	for _, shard := range r.shards {
		for _, e := range shard {
			last := e.engine.Freeze()
			draining.Go(func() { e.engine.Drain(ctx, last) })
		}
	}
	r.mu.Unlock()
	draining.Wait()
	r.checkOffline()
}
