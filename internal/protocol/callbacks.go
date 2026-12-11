package protocol

import (
	"context"
	"errors"

	"github.com/invokerw/we-net/session"
)

// RunCallbacks owns the application receive queue from the first Active binding
// to the end of the logical session. Each endpoint starts it exactly once.
func (e *Engine) RunCallbacks(cb session.Callbacks) {
	ctx := e.Lifetime()
	s := e.Session()
	if cb.OnOpen != nil {
		cb.OnOpen(ctx, s)
	}
	var cause error
	for {
		// The queue reports the protocol close reason. The lifetime context is
		// separately cancelled on close to interrupt an in-progress callback.
		msg, err := e.Recv(context.Background())
		if err != nil {
			if err != session.Normal {
				cause = err
			}
			break
		}
		if cb.OnMessage != nil {
			if err := cb.OnMessage(ctx, s, msg.Payload); err != nil {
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
	}
	e.ReleaseReceived()
	if cb.OnClose != nil {
		cb.OnClose(s, cause)
	}
}
