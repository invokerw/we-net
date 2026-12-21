// Package ws 将每条有序记录映射为一条 WebSocket 二进制消息。
package ws

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/record"
)

// Driver 为 WS 或 WSS 端点提供拨号和监听能力。
type Driver struct {
	secure      bool
	tls         *tls.Config
	client      *http.Client
	origin      func(*http.Request) bool
	readTimeout time.Duration
}

type Option func(*Driver)

// WithTLSConfig 复制 WSS 握手使用的 TLS 配置，优先于 HTTP 客户端的 TLS 配置。
func WithTLSConfig(cfg *tls.Config) Option {
	return func(d *Driver) {
		if cfg != nil {
			d.tls = cfg.Clone()
		}
	}
}

// WithHTTPClient 复用 HTTP 客户端的拨号函数、代理、TLS 配置、Cookie 存储和超时设置。
// 要取得双向连接，客户端的传输层必须使用 *http.Transport。
func WithHTTPClient(c *http.Client) Option { return func(d *Driver) { d.client = c } }

// WithCheckOrigin 设置服务端在 WebSocket 升级时使用的请求来源校验函数。
func WithCheckOrigin(check func(*http.Request) bool) Option {
	return func(d *Driver) { d.origin = check }
}

// WithReadTimeout 限制读取一条完整消息的时间。设为 0 时不额外设置读取期限。
func WithReadTimeout(t time.Duration) Option { return func(d *Driver) { d.readTimeout = t } }

// New 创建明文 WS 驱动。
func New(opts ...Option) *Driver {
	d := new(Driver)
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// NewTLS 创建 WSS 驱动。用作监听器时需配置服务端证书或提供证书回调。
func NewTLS(opts ...Option) *Driver { d := New(opts...); d.secure = true; return d }
func (d *Driver) Scheme() string {
	if d.secure {
		return transport.SchemeWSS
	}
	return transport.SchemeWS
}

func (d *Driver) endpoint(endpoint string) (*url.URL, error) {
	u, err := transport.ParseEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if u.Scheme != d.Scheme() || d.readTimeout < 0 {
		return nil, errors.New("ws: invalid endpoint or read timeout")
	}
	if u.Path == "" {
		u.Path = "/"
	}
	return u, nil
}

func (d *Driver) link(c *websocket.Conn) transport.Link {
	c.SetReadLimit(transport.MaxRecordSize)
	return record.New(&messageConn{c, d.readTimeout}, d.Scheme())
}

func (d *Driver) Dial(ctx context.Context, endpoint string) (transport.Link, error) {
	u, err := d.endpoint(endpoint)
	if err != nil {
		return nil, err
	}
	dial := websocket.Dialer{HandshakeTimeout: 5 * time.Second, Proxy: http.ProxyFromEnvironment}
	if d.client != nil {
		rt := d.client.Transport
		if rt == nil {
			rt = http.DefaultTransport
		}
		tr, ok := rt.(*http.Transport)
		if !ok {
			return nil, errors.New("ws: HTTP client requires an *http.Transport")
		}
		dial.NetDialContext = tr.DialContext
		dial.NetDialTLSContext = tr.DialTLSContext
		dial.Proxy = tr.Proxy
		dial.TLSClientConfig = tr.TLSClientConfig
		dial.Jar = d.client.Jar
		if d.client.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d.client.Timeout)
			defer cancel()
		}
	}
	if d.tls != nil {
		dial.TLSClientConfig = d.tls
		dial.NetDialTLSContext = nil // 握手时使用显式指定的 TLS 配置。
	}
	if dial.TLSClientConfig != nil {
		dial.TLSClientConfig = dial.TLSClientConfig.Clone()
		dial.TLSClientConfig.NextProtos = []string{"http/1.1"}
	}
	// Gorilla 会将截止时间应用到 HTTP 协议升级。若 ctx 未设置截止时间，
	// 在 TCP 建连后显式取消 ctx 时，也要中断尚未完成的升级。
	var stop func() bool
	watch := func(open func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
		return func(ctxDial context.Context, network, addr string) (net.Conn, error) {
			c, err := open(ctxDial, network, addr)
			if err == nil {
				stop = context.AfterFunc(ctx, func() { c.Close() })
			}
			return c, err
		}
	}
	if dial.NetDialContext == nil {
		dial.NetDialContext = (&net.Dialer{}).DialContext
	}
	dial.NetDialContext = watch(dial.NetDialContext)
	if dial.NetDialTLSContext != nil {
		dial.NetDialTLSContext = watch(dial.NetDialTLSContext)
	}
	c, resp, err := dial.DialContext(ctx, u.String(), nil)
	if stop != nil {
		stop()
	}
	if resp != nil {
		resp.Body.Close()
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if ctx.Err() != nil {
		c.Close()
		return nil, ctx.Err()
	}
	// 客户端未请求任何扩展，须拒绝服务端返回的扩展。
	// 否则 Gorilla 可能仅凭服务端响应就启用压缩，改变读取上限的含义。
	if len(resp.Header.Values("Sec-WebSocket-Extensions")) != 0 {
		c.Close()
		return nil, errors.New("ws: unexpected WebSocket extension")
	}
	return d.link(c), nil
}

type listener struct {
	ln          net.Listener
	server      *http.Server
	ready       chan transport.Link
	stopped     chan struct{}
	servingDone chan struct{}
	err         error
	close       func() error
}

func (l *listener) Addr() net.Addr { return l.ln.Addr() }
func (l *listener) Close() error   { return l.close() }
func (l *listener) Accept(ctx context.Context) (transport.Link, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.stopped:
		return nil, net.ErrClosed
	case <-l.servingDone:
		return nil, l.err
	case c := <-l.ready:
		select {
		case <-l.stopped:
			c.Close()
			return nil, net.ErrClosed
		default:
			return c, nil
		}
	}
}

func (d *Driver) Listen(ctx context.Context, endpoint string) (transport.Listener, error) {
	u, err := d.endpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if d.secure && (d.tls == nil || (len(d.tls.Certificates) == 0 && d.tls.GetCertificate == nil && d.tls.GetConfigForClient == nil)) {
		return nil, errors.New("wss: server certificate required")
	}
	var cfg net.ListenConfig
	ln, err := cfg.Listen(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	if d.secure {
		cfg := d.tls.Clone()
		cfg.NextProtos = []string{"http/1.1"}
		ln = tls.NewListener(ln, cfg)
	}
	l := &listener{ln: ln, ready: make(chan transport.Link), stopped: make(chan struct{}), servingDone: make(chan struct{})}
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second, CheckOrigin: d.origin}
	slots := make(chan struct{}, 64)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != u.EscapedPath() {
			http.NotFound(w, r)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "accept backlog full", http.StatusServiceUnavailable)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		link := d.link(c)
		select {
		case l.ready <- link:
		case <-l.stopped:
			link.Close()
		case <-l.servingDone:
			link.Close()
		}
	})
	l.server = &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	l.close = sync.OnceValue(func() error {
		close(l.stopped)
		err := l.server.Close()
		<-l.servingDone
		return err
	})
	go func() { l.err = l.server.Serve(ln); close(l.servingDone) }()
	return l, nil
}
