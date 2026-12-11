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

// RunHandler owns the application receive queue from the first Active binding
// to the end of the logical session. Each endpoint supplies its OnOpen call.
func (e *Engine) RunHandler(h session.EventHandler, onOpen func(context.Context, session.Session)) {
	ctx := e.Lifetime()
	s := e.Session()
	onOpen(ctx, s)
	e.enableRecoveryEvents(h)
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
		if err := h.OnMessage(ctx, s, msg.Payload); err != nil {
			e.mu.Lock()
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
	}
	e.ReleaseReceived()
	<-e.lifecycle.notificationsDone
	e.lifecycle.handler = nil
	h.OnClose(s, cause)
}

func (e *Engine) enableRecoveryEvents(h session.EventHandler) {
	e.lifecycle.handler = h
	close(e.lifecycle.handlerReady)
}

// DiscardHandler releases pending events and data for a client login that
// ended before Connect published its session. RunHandler will never start.
func (e *Engine) DiscardHandler() {
	e.enableRecoveryEvents(session.BuiltinHandler{})
	e.ReleaseReceived()
}
