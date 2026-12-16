package server

import (
	"net"
	"net/netip"
	"sync"

	"github.com/invokerw/we-net/transport"
)

type ipUsage struct{ connections, handshakes int }
type admission struct {
	mu          sync.Mutex
	handshakes  int
	connections sync.WaitGroup
	ips         map[string]*ipUsage
}
type admittedLink struct {
	transport.Link
	close           func() error
	finishHandshake func()
}

func (l *admittedLink) Close() error { return l.close() }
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
