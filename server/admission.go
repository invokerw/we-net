package server

import (
	"net"
	"net/netip"
	"sync"

	"github.com/invokerw/we-net/transport"
)

type ipUsage struct{ connections, handshakes int }

// admission 统一管理所有监听端点的连接和握手名额。握手中的链路同时占用两种名额。
type admission struct {
	mu          sync.Mutex
	handshakes  int                 // 尚未结束的握手总数
	connections sync.WaitGroup      // 停服时等待所有已接入的物理链路关闭
	ips         map[string]*ipUsage // 按规范化后的来源 IP 统计，不区分端口
}

// admittedLink 将名额的释放绑定到握手结束和链路关闭，重复调用只释放一次。
type admittedLink struct {
	transport.Link
	close           func() error // 关闭链路并归还连接名额，握手未完成时一并归还握手名额
	finishHandshake func()       // 只归还握手名额，已绑定的链路仍占用连接名额
}

func (l *admittedLink) Close() error { return l.close() }

// take 在同一把锁下检查全局和单 IP 限制。名额不足时返回 nil，由调用方关闭原链路。
func (a *admission) take(link transport.Link, l Limits) *admittedLink {
	ip := link.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(ip); err == nil {
		ip = host
	}
	if addr, err := netip.ParseAddr(ip); err == nil {
		ip = addr.Unmap().String()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	u := a.ips[ip]
	if u == nil {
		u = new(ipUsage)
	}
	if a.handshakes >= l.Handshakes || u.connections >= l.ConnectionsPerIP || u.handshakes >= l.HandshakesPerIP {
		return nil
	}
	a.ips[ip] = u
	a.handshakes++
	u.handshakes++
	u.connections++
	a.connections.Add(1)
	finish := sync.OnceFunc(func() {
		a.mu.Lock()
		a.handshakes--
		u.handshakes--
		a.mu.Unlock()
	})
	closeLink := sync.OnceValue(func() error {
		err := link.Close()
		finish()
		a.mu.Lock()
		u.connections--
		if u.connections == 0 {
			delete(a.ips, ip)
		}
		a.mu.Unlock()
		a.connections.Done()
		return err
	})
	return &admittedLink{link, closeLink, finish}
}
