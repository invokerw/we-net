package main

import (
	"math/bits"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
)

// Eight sub-buckets per power of two. Report the upper bound in microseconds.
type histogram map[int]uint64

func (h histogram) add(d time.Duration) {
	us := max(uint64(1), uint64(max(d, 0)/time.Microsecond))
	e := bits.Len64(us) - 1
	sub := (us - (1 << e)) * 8 / (1 << e)
	h[e*8+int(sub)]++
}
func (h histogram) merge(other histogram) {
	for k, n := range other {
		h[k] += n
	}
}

type quantiles struct {
	Samples uint64 `json:"samples"`
	P50     uint64 `json:"p50_us"`
	P95     uint64 `json:"p95_us"`
	P99     uint64 `json:"p99_us"`
}

func (h histogram) quantiles() quantiles {
	var q quantiles
	for _, v := range h {
		q.Samples += v
	}
	at := func(p uint64) uint64 {
		var n uint64
		for k := 0; k < 512; k++ {
			n += h[k]
			if n >= (q.Samples*p+99)/100 {
				base := uint64(1) << (k / 8)
				return base + (base*uint64(k%8+1)+7)/8 - 1
			}
		}
		return 0
	}
	if q.Samples > 0 {
		q.P50 = at(50)
		q.P95 = at(95)
		q.P99 = at(99)
	}
	return q
}

type sent struct {
	Planned  uint64 `json:"planned"`
	Enqueued uint64 `json:"enqueued"`
	Acked    uint64 `json:"acked"`
}
type direction struct {
	sent
	audit
	Missing uint64 `json:"missing"`
}

func (d *direction) merge(s sent, a audit) {
	d.Planned += s.Planned
	d.Enqueued += s.Enqueued
	d.Acked += s.Acked
	d.Received += a.Received
	d.Unique += a.Unique
	d.Duplicates += a.Duplicates
	d.Reordered += a.Reordered
	d.Gaps += a.Gaps
	d.Corrupt += a.Corrupt
	if s.Enqueued > a.Unique {
		d.Missing += s.Enqueued - a.Unique
	}
}
func (d direction) valid() bool {
	return d.Planned == d.Enqueued && d.Enqueued == d.Acked && d.Acked == d.Unique && d.Received == d.Unique && d.Gaps+d.Duplicates+d.Reordered+d.Corrupt == 0
}

type build struct {
	Hardware  string `json:"cpu_model"`
	OSVersion string `json:"os_version"`
	Go        string `json:"go"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUs      int    `json:"logical_cpus"`
	Procs     int    `json:"gomaxprocs"`
	Revision  string `json:"git_revision"`
	Dirty     bool   `json:"git_modified"`
}

func buildInfo() build {
	model, system := machineInfo()
	b := build{Go: runtime.Version(), OS: runtime.GOOS, OSVersion: system, Arch: runtime.GOARCH, Hardware: model, CPUs: runtime.NumCPU(), Procs: runtime.GOMAXPROCS(0), Revision: "unknown"}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, kv := range info.Settings {
			switch kv.Key {
			case "vcs.revision":
				b.Revision = kv.Value
			case "vcs.modified":
				b.Dirty = kv.Value == "true"
			}
		}
	}
	return b
}

type process struct {
	CPU        float64 `json:"cpu_seconds"`
	Heap       uint64  `json:"heap_alloc_bytes"`
	Alloc      uint64  `json:"total_alloc_bytes"`
	Mallocs    uint64  `json:"mallocs"`
	Goroutines int     `json:"goroutines"`
}

func processNow() process {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return process{processCPU(), m.HeapAlloc, m.TotalAlloc, m.Mallocs, runtime.NumGoroutine()}
}

type footprint struct {
	Start          process `json:"start"`
	End            process `json:"end"`
	PeakHeap       uint64  `json:"sampled_peak_heap_bytes"`
	PeakGoroutines int     `json:"sampled_peak_goroutines"`
}

func (f *footprint) sample(p process) {
	f.End = p
	f.PeakHeap = max(f.PeakHeap, p.Heap)
	f.PeakGoroutines = max(f.PeakGoroutines, p.Goroutines)
}

type records struct {
	In       uint64 `json:"records_in"`
	Out      uint64 `json:"records_out"`
	BytesIn  uint64 `json:"bytes_in"`
	BytesOut uint64 `json:"bytes_out"`
}
type snapshot struct {
	Version   int           `json:"version"`
	Build     build         `json:"build"`
	Limits    server.Limits `json:"limits"`
	Endpoints []string      `json:"endpoints"`
	Stats     server.Stats  `json:"stats"`
	Process   process       `json:"process"`
	Records   records       `json:"records"`
}
type report struct {
	Version               int           `json:"version"`
	OK                    bool          `json:"ok"`
	RunID                 uint64        `json:"run_id"`
	Config                runConfig     `json:"config"`
	ClientBuild           build         `json:"client_build"`
	ServerStart           snapshot      `json:"server_start"`
	ServerEnd             snapshot      `json:"server_end"`
	ServerPeaks           server.Stats  `json:"server_sampled_peaks"`
	ClientProcess         footprint     `json:"client_process"`
	ServerProcess         footprint     `json:"server_process"`
	ClientStats           client.Stats  `json:"client_stats"`
	Connected             int           `json:"connected_players"`
	Completed             int           `json:"drained_players"`
	PausedWithQueue       int           `json:"paused_players_with_queued_data"`
	PausedBytes           uint64        `json:"bytes_queued_at_consumer_restart"`
	MessagesPerSecond     float64       `json:"delivered_messages_per_s"`
	PayloadBytesPerSecond float64       `json:"delivered_payload_bytes_per_s"`
	DrainTimeouts         int           `json:"drain_timeouts"`
	Upload                direction     `json:"upload"`
	Echo                  direction     `json:"echo"`
	Push                  direction     `json:"push"`
	First                 *issue        `json:"first_error,omitempty"`
	EchoLatency           quantiles     `json:"planned_to_echo"`
	ACKLatency            quantiles     `json:"enqueue_to_ack"`
	Recovery              quantiles     `json:"detach_to_active"`
	RecoveryDrain         quantiles     `json:"detach_to_backlog_ack"`
	ForcedCuts            int           `json:"forced_disconnects"`
	ProtocolSwitches      int           `json:"endpoint_rotations"`
	RampElapsed           time.Duration `json:"connection_setup_ns"`
	TrafficElapsed        time.Duration `json:"traffic_and_drain_ns"`
}

func (r *report) fail(e *issue) {
	if r.First == nil && e != nil {
		r.First = e
	}
}
