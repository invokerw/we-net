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
// or expiry. Only the registry accesses its entry.
type candidate struct {
	entry  *entry
	cancel context.CancelFunc
	resume bool
}

func (r *sessionRegistry) reserve(ctx context.Context, cancel context.CancelFunc, offer protocol.Offer, req wire.Control) (*candidate, wire.Control, error) {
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
		return r.open(cancel, offer)
	}
	e := r.shard(req.SID)[req.SID]
	// Reserve fences the live link, so reject disabled takeovers first.
	if e == nil || r.limits.GracePeriod == 0 {
		return nil, wire.Control{}, session.SessionGone
	}
	if !e.digest.Matches(req.Token) {
		return nil, wire.Control{}, session.AuthDenied
	}
	if err := e.offer.CheckResume(offer); err != nil {
		return nil, wire.Control{}, err
	}
	if e.candidate != nil {
		return nil, wire.Control{}, session.Busy
	}
	cur, err := e.engine.Reserve(req)
	if err != nil {
		// The old link can overflow between reconcile and Reserve. The close
		// reason is valid only on that link, and its token is already retired.
		if err == session.ReceiveQueueFull {
			err = session.SessionGone
		}
		return nil, wire.Control{}, err
	}
	e.epoch++
	cand := &candidate{entry: e, cancel: cancel, resume: true}
	e.candidate = cand
	r.reconcile(time.Now()) // an active takeover starts its own grace period
	if e.candidate != cand {
		return nil, wire.Control{}, session.SessionGone
	}
	return cand, wire.Control{Kind: wire.ResumeOK, Epoch: e.epoch, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}, nil
}

func (r *sessionRegistry) open(cancel context.CancelFunc, offer protocol.Offer) (*candidate, wire.Control, error) {
	codec, err := offer.DataCodec()
	if err != nil {
		return nil, wire.Control{}, err
	}
	var id session.ID
	for {
		rand.Read(id[:])
		if r.shard(id)[id] == nil {
			break
		}
	}
	token, digest := secure.NewToken()
	ok := wire.Control{Kind: wire.OpenOK, SID: id, Token: token, Epoch: 1}
	eng, err := protocol.NewEngine(id, r.limits.Limits, codec)
	if err != nil {
		return nil, wire.Control{}, err
	}
	eng.SetLogger(r.logger)
	e := &entry{engine: eng, digest: digest, epoch: 1, offer: offer}
	e.candidate = &candidate{entry: e, cancel: cancel}
	r.register(e)
	return e.candidate, ok, nil
}

func (r *sessionRegistry) abandon(c *candidate, cause error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := c.entry; e.candidate == c {
		e.candidate = nil
		if c.resume {
			e.engine.Abandon(cause)
		} else {
			// Only a committed OPEN can survive loss of its link. Retire the
			// provisional SID and token before releasing the registry lock.
			e.engine.Stop(session.SessionGone)
		}
		r.reconcile(time.Now())
	}
}

// The network exchange runs outside r.mu. The session may have expired
// while we waited for READY, even if the candidate is valid.
func (r *sessionRegistry) commit(ctx context.Context, c *candidate, link *protocol.Binding, ready wire.Control, finishHandshake func()) error {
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
	finishHandshake()
	r.startHandler(e)
	return nil
}
