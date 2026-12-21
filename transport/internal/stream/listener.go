package stream

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/invokerw/we-net/transport"
)

type deadlineListener interface {
	net.Listener
	SetDeadline(time.Time) error
}

func NewListener(ln deadlineListener, wrap func(net.Conn) (transport.Link, error)) transport.Listener {
	return &listener{ln: ln, wrap: wrap, accept: make(chan struct{}, 1), close: sync.OnceValue(ln.Close)}
}

type listener struct {
	ln     deadlineListener
	wrap   func(net.Conn) (transport.Link, error)
	accept chan struct{} // 只有当前执行的 Accept 可以修改套接字的截止时间
	close  func() error
}

func (l *listener) Addr() net.Addr { return l.ln.Addr() }
func (l *listener) Close() error   { return l.close() }

// Accept 在 ctx 取消时通过设置截止时间中断底层等待。
// 交给下一次调用前，须等取消回调退出并清除它设置的截止时间。
func (l *listener) Accept(ctx context.Context) (transport.Link, error) {
	select {
	case l.accept <- struct{}{}:
		defer func() { <-l.accept }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ctx.Done() != nil {
		interrupted := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			l.ln.SetDeadline(time.Now())
			close(interrupted)
		})
		defer func() {
			if !stop() {
				<-interrupted
				l.ln.SetDeadline(time.Time{})
			}
		}()
	}
	conn, err := l.ln.Accept()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return l.wrap(conn)
}
