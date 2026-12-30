// Package kcp 通过 kcp-go 提供的可靠 UDP 字节流传输带长度前缀的记录。
// 首次写入时在对端创建会话。KCP 没有 FIN，会话层通过心跳超时检测对端断线。
package kcp

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"

	native "github.com/xtaci/kcp-go/v5"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/stream"
)

// Driver 保存 KCP 拨号和监听共用的参数。使用 New 获取默认窗口和 MTU。
type Driver struct{ data, parity, sendWindow, receiveWindow, mtu int }
type Option func(*Driver)

// WithFEC 设置每组数据分片和校验分片数。两者同时为 0 时关闭前向纠错。
func WithFEC(data, parity int) Option { return func(d *Driver) { d.data, d.parity = data, parity } }

// WithWindow 设置 KCP 发送和接收窗口的大小，单位为报文段。
func WithWindow(send, receive int) Option {
	return func(d *Driver) { d.sendWindow, d.receiveWindow = send, receive }
}

// WithMTU 设置 KCP 的最大传输单元，单位为字节。
func WithMTU(mtu int) Option { return func(d *Driver) { d.mtu = mtu } }

// New 默认关闭前向纠错，收发窗口均为 128，MTU 为 1400 字节。
func New(opts ...Option) *Driver {
	d := &Driver{sendWindow: 128, receiveWindow: 128, mtu: 1400}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

func (*Driver) Scheme() string { return transport.SchemeKCP }
func (d *Driver) address(endpoint string) (string, error) {
	u, err := transport.ParseEndpoint(endpoint)
	if err != nil {
		return "", err
	}
	if u.Scheme != "kcp" || u.Path != "" {
		return "", errors.New("kcp: expected kcp://host:port")
	}
	if d.data < 0 || d.parity < 0 || d.data > 255 || d.parity > 255-d.data || (d.data == 0) != (d.parity == 0) {
		return "", errors.New("kcp: invalid FEC shard counts")
	}
	if d.mtu < 64 || d.mtu > 1472 || d.sendWindow < 1 || d.receiveWindow < 1 || d.sendWindow > 65535 || d.receiveWindow > 65535 {
		return "", errors.New("kcp: invalid MTU or window size")
	}
	return u.Host, nil
}

func (d *Driver) link(conn net.Conn) (transport.Link, error) {
	s := conn.(*native.UDPSession)
	s.SetStreamMode(true)
	// 低延迟模式，每 20 ms 更新，快速重传阈值为 2，保留拥塞控制。
	s.SetNoDelay(1, 20, 2, 0)
	s.SetWindowSize(d.sendWindow, d.receiveWindow)
	if !s.SetMtu(d.mtu) {
		s.Close()
		return nil, errors.New("kcp: rejected MTU")
	}
	return stream.NewLink(s, d.Scheme()), nil
}

// connectedPacket 将 KCP 的 WriteTo 调用适配到已由 DialContext 建连的 UDP 套接字。
type connectedPacket struct{ *net.UDPConn }

func (c connectedPacket) WriteTo(b []byte, _ net.Addr) (int, error) { return c.Write(b) }
func (d *Driver) Dial(ctx context.Context, endpoint string) (transport.Link, error) {
	addr, err := d.address(endpoint)
	if err != nil {
		return nil, err
	}
	var dial net.Dialer
	conn, err := dial.DialContext(ctx, "udp", addr)
	if err != nil {
		return nil, err
	}
	var id [4]byte
	rand.Read(id[:])
	s, err := native.NewConn4(binary.BigEndian.Uint32(id[:]), conn.RemoteAddr(), nil, d.data, d.parity, true, connectedPacket{conn.(*net.UDPConn)})
	if err != nil {
		conn.Close()
		return nil, err
	}
	return d.link(s)
}

type listener struct {
	*native.Listener
	socket net.PacketConn
}

func (l *listener) Close() error {
	err := l.Listener.Close()
	return errors.Join(err, l.socket.Close())
}

func (d *Driver) Listen(ctx context.Context, endpoint string) (transport.Listener, error) {
	addr, err := d.address(endpoint)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	var cfg net.ListenConfig
	sock, err := cfg.ListenPacket(ctx, "udp", addr)
	if err != nil {
		return nil, err
	}
	ln, err := native.ServeConn(nil, d.data, d.parity, sock)
	if err != nil {
		sock.Close()
		return nil, err
	}
	return stream.NewListener(&listener{ln, sock}, d.link), nil
}
