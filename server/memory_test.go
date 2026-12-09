package server

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// Run alone, without -race, to reproduce the process heap samples in the M3
// report. The ordinary suite also asserts the byte limit and released quotas.
func TestDetachedStorm(t *testing.T) {
	const connections = 96
	const size = 8 << 10
	limits := DefaultLimits()
	limits.DetachedBytes = 8 << 20
	s := startServer(t, WithLimits(limits))
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	baseline := mem.HeapAlloc
	var peak, detachedPeak uint64
	sample := func() {
		runtime.ReadMemStats(&mem)
		peak = max(peak, mem.HeapAlloc)
		detachedPeak = max(detachedPeak, s.Stats().DetachedBytes)
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				sample()
			}
		}
	}()
	endSamples := sync.OnceFunc(func() { close(stop); <-stopped })
	defer endSamples()
	codec, _ := wire.NewDataCodec(size, limits.MaxPlain, wire.None)
	payload := make([]byte, size)
	body, err := codec.Prepare(session.Message{ID: 1, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	batch := make([]session.Message, 16)
	for i := range batch {
		batch[i] = session.Message{ID: uint32(i + 1), Payload: payload, NoCompress: true}
	}
	links := make([]*protocol.Binding, 0, connections)
	for range connections {
		b, _, app := s.openPeer(t)
		links = append(links, b)
		// No independent flow ACK: every outbound payload stays in its send ring.
		if _, err := app.SendBatch(s.ctx, batch); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteData(s.ctx, body, 1, 0); err != nil {
			t.Fatal(err)
		}
	}
	until(t, func() bool { return s.Stats().RecvBufBytes == connections*size })
	var drops sync.WaitGroup
	for _, b := range links {
		drops.Go(func() { b.Close() })
	}
	drops.Wait()
	until(t, func() bool {
		v := s.Stats()
		return v.ActiveSessions == 0 && v.DetachedSessions+v.DetachedEvictions == connections
	})
	endSamples()
	sample()
	v := s.Stats()
	if v.DetachedSessions == 0 || v.DetachedEvictions == 0 || detachedPeak > uint64(limits.DetachedBytes) || v.SendBufBytes != 16*size*v.DetachedSessions || v.RecvBufBytes != size*v.DetachedSessions {
		t.Fatal(v, detachedPeak)
	}
	runtime.GC()
	runtime.ReadMemStats(&mem)
	t.Logf("sessions=%d retained=%d evicted=%d peak_detached_B=%d send_B=%d recv_B=%d heap_baseline_B=%d heap_sampled_peak_B=%d heap_after_gc_B=%d", connections, v.DetachedSessions, v.DetachedEvictions, detachedPeak, v.SendBufBytes, v.RecvBufBytes, baseline, peak, mem.HeapAlloc)
}
