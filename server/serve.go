package server

import (
	"context"
	"errors"
	"net"

	"github.com/invokerw/we-net/transport"
)

// Serve 监听所有配置的地址，持续运行直到服务关闭或 ctx 被取消。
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
	if s.drivers == nil {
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
		driver, _ := s.drivers.Lookup(ep)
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
		s.workers.Go(func() { s.sessions.reap(s.acceptCtx) })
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
	// 先取消 Accept。KCP 监听器与已接入的会话共用 UDP 套接字，
	// 在这些会话完成 CLOSE 和 CLOSE_OK 交换之前，套接字必须保持可写。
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
		s.sessions.handlers.Wait()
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

// accept 在接入链路后先申请连接和握手名额，通过后再启动有超时限制的握手协程。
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

// beginShutdown 只由首次停服请求设置排空期限。先冻结发送队列，再取消接入和握手。
func (s *Server) beginShutdown(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	s.stopping = true
	s.drainCtx = ctx
	s.sessions.freeze()
	s.stopAccept()
	if !s.serving {
		close(s.done)
	}
}

func (s *Server) finishSessions() {
	s.mu.Lock()
	ctx := s.drainCtx
	s.mu.Unlock()
	s.sessions.drain(ctx)
}

// Shutdown 停止接入并冻结发送队列，等待服务清理完毕或 ctx 结束。
// 首次停服请求的上下文控制排空期限。后续调用各自等待，不改变已有期限。
func (s *Server) Shutdown(ctx context.Context) error {
	s.beginShutdown(ctx)
	select {
	case <-s.done:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
