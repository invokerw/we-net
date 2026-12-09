package kcp_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	native "github.com/xtaci/kcp-go/v5"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/kcp"
)

// relay forwards both directions and drops every seventh client datagram.
func relay(t *testing.T, server net.Addr) (net.Addr, *atomic.Int64) {
	t.Helper()
	sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	dropped := new(atomic.Int64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 65535)
		var client net.Addr
		var packets int
		for {
			n, src, err := sock.ReadFrom(buf)
			if err != nil {
				return
			}
			dest := server
			if src.String() == server.String() {
				dest = client
			} else {
				client = src
				packets++
				if packets%7 == 0 {
					dropped.Add(1)
					continue
				}
			}
			if dest != nil {
				if _, err = sock.WriteTo(buf[:n], dest); err != nil {
					return
				}
			}
		}
	}()
	t.Cleanup(func() { sock.Close(); <-done })
	return sock.LocalAddr(), dropped
}

func TestOrderedRecordsThroughLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	d := kcp.New(kcp.WithMTU(1000), kcp.WithWindow(96, 128))
	ln, err := d.Listen(ctx, "kcp://127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	proxy, dropped := relay(t, ln.Addr())
	l, err := d.Dial(ctx, "kcp://"+proxy.String())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	const count = 12
	done := make(chan error, 1)
	go func() {
		for i := range count {
			b := bytes.Repeat([]byte{byte(i)}, 4096+i)
			if err := l.WriteRecord(ctx, b); err != nil {
				done <- err
				return
			}
			clear(b)
		}
		done <- nil
	}()
	r, err := ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := range count {
		p, err := r.ReadRecord(ctx)
		if err != nil || !bytes.Equal(p, bytes.Repeat([]byte{byte(i)}, 4096+i)) {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if dropped.Load() == 0 {
		t.Fatal("relay did not drop any packets")
	}
	if r.Stats().RecordsIn != count {
		t.Fatal("bad record count")
	}
}

func TestFECAndInvalidPrefix(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d := kcp.New(kcp.WithFEC(4, 2))
	ln, err := d.Listen(ctx, "kcp://127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	raw, err := native.DialWithOptions(ln.Addr().String(), nil, 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	raw.SetStreamMode(true)
	if _, err = raw.Write([]byte{0, 1, 'A', 0, 0, 0, 1, 'B'}); err != nil {
		t.Fatal(err)
	}
	link, err := ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer link.Close()
	if p, err := link.ReadRecord(ctx); err != nil || string(p) != "A" {
		t.Fatal("valid prefix", err)
	}
	if p, err := link.ReadRecord(ctx); !errors.Is(err, transport.ErrRecordTooLarge) || p != nil {
		t.Fatal("invalid length", err)
	}
	if p, err := link.ReadRecord(ctx); err == nil || p != nil {
		t.Fatal("delivered after invalid length")
	}
}

func TestConfig(t *testing.T) {
	for _, opt := range []kcp.Option{kcp.WithFEC(1, 0), kcp.WithFEC(255, 2), kcp.WithWindow(0, 1), kcp.WithMTU(10)} {
		if l, err := kcp.New(opt).Listen(t.Context(), "kcp://127.0.0.1:0"); err == nil {
			l.Close()
			t.Fatal("accepted invalid KCP configuration")
		}
	}
}
