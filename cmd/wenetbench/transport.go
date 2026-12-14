package main

import (
	"context"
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

type recoveryEvent struct {
	down, up time.Time
	id       session.ID
}

// Each player can interrupt its own physical link while the client handles recovery.
type cutDriver struct {
	transport.Driver
	mu   sync.Mutex
	link transport.Link
}

func (d *cutDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	l, err := d.Driver.Dial(ctx, ep)
	if err == nil {
		d.mu.Lock()
		d.link = l
		d.mu.Unlock()
	}
	return l, err
}

func (d *cutDriver) cut() bool {
	d.mu.Lock()
	link := d.link
	d.link = nil
	d.mu.Unlock()
	return link != nil && link.Close() == nil
}
