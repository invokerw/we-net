package server

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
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

var errControlLimit = errors.New("server: control rate exceeded")

// Only the candidate reader, followed by the active reader, uses this bucket.
type limitedBinding struct {
	*protocol.Binding
	admitted               *admittedLink
	rate, capacity, tokens float64
	last                   time.Time
}

func newLimitedBinding(b *protocol.Binding, link *admittedLink, l Limits) *limitedBinding {
	return &limitedBinding{
		Binding: b, admitted: link,
		rate: float64(l.ControlRate), capacity: float64(l.ControlBurst),
		tokens: float64(l.ControlBurst), last: time.Now(),
	}
}
func (b *limitedBinding) control() error {
	now := time.Now()
	b.tokens = min(b.capacity, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.tokens < 1 {
		return errControlLimit
	}
	b.tokens--
	return nil
}
func (b *limitedBinding) ReadCandidate(ctx context.Context, kinds ...wire.Kind) (wire.Control, error) {
	f, err := b.Binding.ReadCandidate(ctx, kinds...)
	if err == nil {
		err = b.control()
	}
	return f, err
}
func (b *limitedBinding) ReadActive(ctx context.Context, c *wire.DataCodec) (protocol.ActiveFrame, error) {
	f, err := b.Binding.ReadActive(ctx, c)
	if err == nil && f.Control.Kind != wire.Data {
		err = b.control()
	}
	return f, err
}
