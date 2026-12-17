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

// Run alone without -race for heap samples. All sessions remain until expiry.
func TestDetachedStorm(t *testing.T) {
	const connections = 96
	const size = 8 << 10
	limits := DefaultLimits()
	s := startServer(t, WithLimits(limits))
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	baseline := mem.HeapAlloc
	var peak uint64
	sample := func() {
		runtime.ReadMemStats(&mem)
		peak = max(peak, mem.HeapAlloc)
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
	codec, _ := wire.NewDataCodec(limits.MaxPlain, wire.None)
	payload := make([]byte, size)
	body, err := codec.Prepare(payload)
	if err != nil {
		t.Fatal(err)
	}
	batch := make([][]byte, 16)
	for i := range batch {
		batch[i] = payload
	}
	links := make([]*protocol.Binding, 0, connections)
	for range connections {
		b, _, app := s.openPeer(t)
		links = append(links, b)
		// Withhold ACKs so all attempted writes stay in replay history.
		if err := app.Session.(session.BatchSender).SendBatch(s.ctx, batch); err != nil {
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
		return v.ActiveSessions == 0 && v.DetachedSessions == connections
	})
	endSamples()
	sample()
	v := s.Stats()
	if v.DetachedSessions != connections || v.SendBufBytes != 16*size*connections || v.RecvBufBytes != size*connections {
		t.Fatal(v)
	}
	runtime.GC()
	runtime.ReadMemStats(&mem)
	t.Logf("sessions=%d retained=%d send_B=%d recv_B=%d heap_baseline_B=%d heap_sampled_peak_B=%d heap_after_gc_B=%d", connections, v.DetachedSessions, v.SendBufBytes, v.RecvBufBytes, baseline, peak, mem.HeapAlloc)
}

// Fail the first handshake after OPEN_OK, before the application can observe it.
func TestInterruptedOpenStorm(t *testing.T) {
	const count = 32
	s := startServer(t)
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	baseline, peak := mem.HeapAlloc, mem.HeapAlloc
	var first wire.Control
	for i := range count {
		link, ok := s.begin(t)
		if i == 0 {
			first = ok
		}
		link.Close()
		until(t, func() bool { return s.Stats().DetachedSessions == uint64(i+1) })
		runtime.ReadMemStats(&mem)
		peak = max(peak, mem.HeapAlloc)
	}
	if len(s.h.sessions) != 0 {
		t.Fatal("published incomplete handshake")
	}
	if v := s.Stats(); v.DetachedSessions != count || v.SendBufBytes+v.RecvBufBytes+v.ActiveSessions != 0 {
		t.Fatal(v)
	}
	// Drive the real expiry wheel past the deadline without a two-minute wait.
	r := &s.sessions
	r.mu.Lock()
	r.reconcile(time.Now().Add(s.limits.GracePeriod))
	r.mu.Unlock()
	if v := s.Stats(); v.DetachedSessions != 0 {
		t.Fatal(v)
	}
	s.reject(t, resumeRequest(first), session.SessionGone)
	t.Logf("interrupted_opens=%d heap_baseline_B=%d heap_sampled_peak_B=%d", count, baseline, peak)
}

func TestFullSessionQueues(t *testing.T) {
	s := startServer(t)
	b, _, app := s.openPeer(t)
	codec, err := b.Offer.DataCodec()
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, s.limits.MaxPlain)
	body, err := codec.Prepare(payload)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	baseline, peak := mem.HeapAlloc, mem.HeapAlloc
	start := time.Now()
	for range s.limits.SendMessages {
		if err := app.TrySend(payload); err != nil {
			t.Fatal(err)
		}
	}
	// Drain transport DATA without acknowledging any of it.
	for seq := 1; seq <= s.limits.SendMessages; seq++ {
		f, err := b.ReadActive(s.ctx, codec)
		if err != nil || f.Message.Seq != uint64(seq) {
			t.Fatal(seq, err)
		}
	}
	for i := range s.limits.ReceiveMessages {
		if err := b.WriteData(s.ctx, body, uint64(i+1), 0); err != nil {
			t.Fatal(err)
		}
		if i%16 == 15 {
			runtime.ReadMemStats(&mem)
			peak = max(peak, mem.HeapAlloc)
		}
	}
	until(t, func() bool { return app.Stats().Received == uint64(s.limits.ReceiveMessages) })
	// Fill the independent pending ring while offline. Both history and the
	// inbound queue must remain intact through this transition.
	b.Close()
	until(t, func() bool { return s.Stats().DetachedSessions == 1 })
	for range s.limits.SendMessages {
		if err := app.TrySend(payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := app.TrySend(nil); err != session.ErrWouldBlock {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	v := s.Stats()
	if v.SendBufBytes != 1024<<10 || v.RecvBufBytes != 512<<10 {
		t.Fatal(v)
	}
	runtime.ReadMemStats(&mem)
	peak = max(peak, mem.HeapAlloc)
	t.Logf("send_B=%d recv_B=%d fill_time=%s heap_baseline_B=%d heap_sampled_peak_B=%d", v.SendBufBytes, v.RecvBufBytes, elapsed, baseline, peak)
}
