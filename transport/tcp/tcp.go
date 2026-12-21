// Package tcp 通过 TCP 按序传输记录。
package tcp

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/stream"
)

// Driver 的零值启用 TCP_NODELAY，保活参数使用 Go 在当前系统上的默认值。
type Driver struct {
	nagle     bool
	keepAlive time.Duration
}

type Option func(*Driver)

// WithNoDelay 控制 TCP_NODELAY，默认开启。设为 false 时允许 Nagle 算法合并小包。
func WithNoDelay(enabled bool) Option { return func(d *Driver) { d.nagle = !enabled } }

// WithKeepAlive 设置主动拨号和被动接入的 TCP 连接的保活间隔。
// 设为 0 时使用 Go 的默认值，设为负数时禁用保活。
func WithKeepAlive(interval time.Duration) Option {
	return func(d *Driver) { d.keepAlive = interval }
}

func New(opts ...Option) *Driver {
	d := &Driver{}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

func (*Driver) Scheme() string { return transport.SchemeTCP }

func address(endpoint string) (string, error) {
	u, err := transport.ParseEndpoint(endpoint)
	if err != nil {
		return "", err
	}
	if u.Scheme != "tcp" || u.Path != "" {
		return "", errors.New("tcp: expected tcp://host:port")
	}
	return u.Host, nil
}

func (d *Driver) Dial(ctx context.Context, endpoint string) (transport.Link, error) {
	addr, err := address(endpoint)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{KeepAlive: d.keepAlive}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return d.link(conn)
}

func (d *Driver) link(conn net.Conn) (transport.Link, error) {
	if d.nagle {
		if err := conn.(*net.TCPConn).SetNoDelay(false); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return stream.NewLink(conn, d.Scheme()), nil
}

func (d *Driver) Listen(ctx context.Context, endpoint string) (transport.Listener, error) {
	addr, err := address(endpoint)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lc := net.ListenConfig{KeepAlive: d.keepAlive}
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return stream.NewListener(ln.(*net.TCPListener), d.link), nil
}
