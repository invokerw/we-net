package protocol

import (
	"context"
	"errors"
	"reflect"

	"github.com/invokerw/we-net/session"
)

// IsNilHandler also detects typed nils passed to an endpoint constructor.
func IsNilHandler(h session.EventHandler) bool {
	v := reflect.ValueOf(h)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// Callback contexts and their children identify drains that could wait on
// their own OnMessage return. The same context survives link replacement.
type handlerSessionKey struct{}

// Run owns the application receive queue from the first binding
// to the end of the logical session. Each endpoint supplies its OnOpen call.
func (d *Dispatcher) Run(s session.Session, h session.EventHandler, onOpen func(context.Context, session.Session)) {
	e := d.engine
	<-d.started
	ctx := context.WithValue(e.Lifetime(), handlerSessionKey{}, e)
	onOpen(ctx, s)
	d.session, d.handler = s, h
	close(d.handlerReady)
	var cause error
	for {
		// The queue reports the protocol close reason. The lifetime context is
		// separately cancelled on close to interrupt an in-progress OnMessage.
		msg, err := e.Recv(context.Background())
		if err != nil {
			if err != session.Normal {
				cause = err
			}
			break
		}
		err = h.OnMessage(ctx, s, msg.Payload)
		e.mu.Lock()
		if err != nil {
			if e.state != session.StateClosed {
				e.terminate(session.Normal)
				cause = err
			} else if e.reason != session.Normal {
				cause = e.reason
			} else if !errors.Is(err, context.Canceled) && !errors.Is(err, session.Normal) {
				cause = err
			}
			e.mu.Unlock()
			break
		}
		// An admitted message can still be running when its link is replaced.
		// Track successful processing for the lifetime of the logical session.
		e.rx.handled = msg.Seq
		if b := e.active; e.state == session.StateRecovering && e.rx.handled == b.peerReplayEnd {
			wake(b.writer)
		}
		e.mu.Unlock()
	}
	e.ReleaseReceived()
	<-d.notificationsDone
	d.handler, d.session = nil, nil
	h.OnClose(s, cause)
}

// Discard releases events and data for a login closed before publication.
func (d *Dispatcher) Discard() {
	d.handler = session.BuiltinHandler{}
	close(d.handlerReady)
	d.engine.ReleaseReceived()
}
