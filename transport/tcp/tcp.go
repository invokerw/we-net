// Package tcp provides the TCP ordered record transport.
package tcp

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/stream"
)

// Driver's zero value uses TCP_NODELAY and the system's Go keepalive defaults.
type Driver struct {
	nagle     bool
	keepAlive time.Duration
}

type Option func(*Driver)

func WithNoDelay(enabled bool) Option { return func(d *Driver) { d.nagle = !enabled } }

// WithKeepAlive sets the keepalive interval for accepted and dialed connections.
// Zero selects the Go default and a negative value disables keepalive.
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
