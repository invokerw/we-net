package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/invokerw/we-net/transport"
)

// Serve binds all configured listeners and runs until shutdown or cancellation.
func (s *Server) Serve(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return net.ErrClosed
	}
	if s.serving {
		s.mu.Unlock()
		return errors.New("server: already serving")
	}
	if s.registry == nil {
		s.mu.Unlock()
		return errors.New("server: call New before Serve")
	}
	s.serving = true
	s.mu.Unlock()
	stop := context.AfterFunc(ctx, func() { s.beginShutdown(ctx) })
	defer stop()
	type endpoint struct {
		transport.Listener
		scheme string
	}
	var listeners []endpoint
	var earlyClose, sharedSockets []transport.Listener
	var serveErr error
	for _, ep := range s.endpoints {
		driver, _ := s.registry.Lookup(ep)
		ln, err := driver.Listen(s.acceptCtx, ep)
		if err != nil {
			serveErr = err
			break
		}
		listeners = append(listeners, endpoint{ln, driver.Scheme()})
		if driver.Scheme() == transport.SchemeKCP {
			sharedSockets = append(sharedSockets, ln)
		} else {
			earlyClose = append(earlyClose, ln)
		}
	}
	booted := serveErr == nil && s.acceptCtx.Err() == nil
	if booted {
		s.handler.OnBoot(s)
		s.workers.Go(s.reap)
		failures := make(chan error, len(listeners))
		for _, ln := range listeners {
			s.workers.Go(func() { failures <- s.accept(ln.Listener, ln.scheme) })
		}
		select {
		case <-s.acceptCtx.Done():
		case err := <-failures:
			if s.acceptCtx.Err() == nil {
				serveErr = err
				s.beginShutdown(s.acceptCtx)
			}
		}
	}
	// Cancel Accept first. A KCP listener owns the UDP socket of its accepted
	// sessions, which must stay writable until their final ACK/CLOSE exchange.
	for _, ln := range earlyClose {
		ln.Close()
	}
	s.workers.Wait()
	s.finishSessions()
	s.admission.connections.Wait()
	for _, ln := range sharedSockets {
		ln.Close()
	}
	if booted {
		s.handlers.Wait()
		s.handler.OnShutdown(s)
	}
	s.mu.Lock()
	s.serving = false
	if s.stopping {
		close(s.done)
	}
	s.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return serveErr
}

func (s *Server) accept(ln transport.Listener, scheme string) error {
	for {
		link, err := ln.Accept(s.acceptCtx)
		if err != nil {
			return err
		}
		admitted := s.admission.take(link, s.limits)
		if admitted == nil {
			link.Close()
			continue
		}
		ctx, cancel := context.WithTimeout(s.acceptCtx, s.limits.HandshakeTimeout)
		s.workers.Go(func() { defer cancel(); s.handshake(ctx, cancel, admitted, scheme) })
	}
}

func (s *Server) beginShutdown(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	s.stopping = true
	s.drainCtx = ctx
	s.stopAccept()
	for _, shard := range s.sessions.shards {
		for _, e := range shard {
			e.engine.Freeze()
		}
	}
	if !s.serving {
		close(s.done)
	}
}

func (s *Server) finishSessions() {
	s.mu.Lock()
	ctx := s.drainCtx
	var draining sync.WaitGroup
	for _, shard := range s.sessions.shards {
		for _, e := range shard {
			last := e.engine.Freeze()
			draining.Go(func() { e.engine.Drain(ctx, last) })
		}
	}
	s.mu.Unlock()
	draining.Wait()
	s.mu.Lock()
	s.reconcile(time.Now())
	s.mu.Unlock()
}

// Shutdown freezes outgoing queues and drains active bindings until ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	s.beginShutdown(ctx)
	select {
	case <-s.done:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
