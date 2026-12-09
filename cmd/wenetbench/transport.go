package main

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// Count completed native records in either direction, including handshakes.
type meter struct {
	in, out, bytesIn, bytesOut atomic.Uint64
	endpoints                  []string // listeners bind in order, before OnBoot publishes them
}
type meteredDriver struct {
	transport.Driver
	meter *meter
}
type meteredListener struct {
	transport.Listener
	meter *meter
}
type meteredLink struct {
	transport.Link
	meter *meter
}

func (d meteredDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	l, err := d.Driver.Listen(ctx, ep)
	if err != nil {
		return nil, err
	}
	u, _ := transport.ParseEndpoint(ep)
	u.Host = l.Addr().String()
	d.meter.endpoints = append(d.meter.endpoints, u.String())
	return meteredListener{l, d.meter}, nil
}
func (l meteredListener) Accept(ctx context.Context) (transport.Link, error) {
	link, err := l.Listener.Accept(ctx)
	if err != nil {
		return nil, err
	}
	return &meteredLink{Link: link, meter: l.meter}, nil
}
func (l *meteredLink) ReadRecord(ctx context.Context) ([]byte, error) {
	b, err := l.Link.ReadRecord(ctx)
	if err == nil {
		l.meter.in.Add(1)
		l.meter.bytesIn.Add(uint64(len(b)))
	}
	return b, err
}
func (l *meteredLink) WriteRecord(ctx context.Context, b []byte) error {
	err := l.Link.WriteRecord(ctx, b)
	if err == nil {
		l.meter.out.Add(1)
		l.meter.bytesOut.Add(uint64(len(b)))
	}
	return err
}
func (m *meter) snapshot() (records, []string) {
	return records{In: m.in.Load(), Out: m.out.Load(), BytesIn: m.bytesIn.Load(), BytesOut: m.bytesOut.Load()}, m.endpoints
}

// Each player controls only its own physical link. The client retains the
// original endpoints, Noise handshake, logical session and reconnect policy.
type recoveryEvent struct {
	down, up time.Time
	id       session.ID
}
type route struct {
	mu               sync.Mutex
	endpoints        []string
	link             transport.Link
	endpoint, prefer string
	down             time.Time
	events           chan recoveryEvent
}
type routedDriver struct {
	transport.Driver
	r *route
}

func (d routedDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	r := d.r
	r.mu.Lock()
	if r.prefer != "" && ep != r.prefer {
		r.mu.Unlock()
		return nil, net.ErrClosed
	}
	r.prefer = ""
	r.mu.Unlock()
	l, err := d.Driver.Dial(ctx, ep)
	if err == nil {
		r.mu.Lock()
		r.link, r.endpoint = l, ep
		r.mu.Unlock()
	}
	return l, err
}
func (r *route) cut() (string, bool) {
	r.mu.Lock()
	link, ep := r.link, r.endpoint
	if link != nil {
		for i, target := range r.endpoints {
			if ep == target {
				r.prefer = r.endpoints[(i+1)%len(r.endpoints)]
				break
			}
		}
		r.link = nil
	}
	r.mu.Unlock()
	if link == nil {
		return ep, false
	}
	return ep, link.Close() == nil
}
func (r *route) state(s session.Session, _, to session.State, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch to {
	case session.StateDetached:
		r.down = time.Now()
	case session.StateActive:
		if !r.down.IsZero() {
			ev := recoveryEvent{r.down, time.Now(), s.ID()}
			r.down = time.Time{}
			select {
			case r.events <- ev:
			default:
			}
		}
	}
}
