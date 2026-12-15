package server

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// A candidate owns a reservation from OPEN/RESUME until commit, abandonment
// or eviction. Only the registry accesses its entry.
type candidate struct {
	entry  *entry
	cancel context.CancelFunc
	resume bool
}

func (r *sessionRegistry) reserve(ctx context.Context, cancel context.CancelFunc, offer protocol.Offer, req wire.Control, p Principal) (*candidate, wire.Control, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	if r.stopping {
		return nil, wire.Control{}, session.Shutdown
	}
	if err := ctx.Err(); err != nil {
		return nil, wire.Control{}, err
	}
	if req.Kind == wire.Open {
		return r.open(cancel, offer, req, p)
	}
	e := r.shard(req.SID)[req.SID]
	if e == nil {
		return nil, wire.Control{}, session.SessionGone
	}
	if !e.digest.Matches(req.Token) || e.principal != p {
		return nil, wire.Control{}, session.AuthDenied
	}
	if err := e.offer.CheckResume(offer, e.compression); err != nil {
		return nil, wire.Control{}, err
	}
	if e.candidate != nil {
		return nil, wire.Control{}, session.Busy
	}
	cur, err := e.engine.Reserve(req)
	if err != nil {
		return nil, wire.Control{}, err
	}
	e.epoch++
	cand := &candidate{entry: e, cancel: cancel, resume: true}
	e.candidate = cand
	r.reconcile(time.Now()) // an active takeover itself can exceed the detached budget
	if e.candidate != cand {
		return nil, wire.Control{}, session.SessionGone
	}
	return cand, wire.Control{Kind: wire.ResumeOK, Epoch: e.epoch, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}, nil
}

func (r *sessionRegistry) open(cancel context.CancelFunc, offer protocol.Offer, req wire.Control, p Principal) (*candidate, wire.Control, error) {
	compression, err := wire.SelectCompression(req.Mask, wire.CompressionMask(offer.CompressionMask))
	if err != nil {
		return nil, wire.Control{}, session.Incompatible
	}
	var id session.ID
	for {
		rand.Read(id[:])
		if r.shard(id)[id] == nil {
			break
		}
	}
	token, digest := secure.NewToken()
	ok := wire.Control{Kind: wire.OpenOK, SID: id, Token: token, Epoch: 1, Compression: compression, MaxPlain: offer.MaxPlain, GraceMS: offer.GraceMS}
	codec, err := wire.NegotiatedData(req, ok, false)
	if err != nil {
		return nil, wire.Control{}, session.Incompatible
	}
	eng, err := protocol.NewEngine(id, r.limits.Limits, codec, r.sendBudget, r.recvBudget)
	if err != nil {
		return nil, wire.Control{}, err
	}
	e := &entry{engine: eng, digest: digest, principal: p, epoch: 1, offer: offer, compression: compression}
	e.candidate = &candidate{entry: e, cancel: cancel}
	r.register(e)
	return e.candidate, ok, nil
}

func (r *sessionRegistry) abandon(c *candidate, cause error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := c.entry; e.candidate == c {
		e.candidate = nil
		e.engine.Abandon(cause)
		r.reconcile(time.Now())
	}
}

// The network exchange runs outside r.mu. The session may have expired or
// been evicted while we waited for READY, even if the candidate is valid.
func (r *sessionRegistry) commit(ctx context.Context, c *candidate, link *limitedBinding, ready wire.Control) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	e := c.entry
	if r.stopping {
		return session.Shutdown
	}
	if e.candidate != c {
		return session.SessionGone
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	first := e.engine.Ready(wire.ReadyOK, e.epoch)
	deadline, _ := ctx.Deadline()
	if err := e.engine.Commit(link, ready, first, deadline); err != nil {
		return err
	}
	e.candidate = nil
	r.removeOffline(e)
	if c.resume {
		r.totals.ResumeSuccesses++
	}
	// Release the admission slot before exposing the committed session.
	link.admitted.finishHandshake()
	r.startHandler(e)
	return nil
}
