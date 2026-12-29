package benchmark_test

import (
	"fmt"
	"testing"

	"github.com/invokerw/we-net/internal/benchmark"
)

// BenchmarkEcho 分别测量 transport 记录和 we-net 会话的完整往返。
func BenchmarkEcho(b *testing.B) {
	for _, layer := range []string{benchmark.LayerTransport, benchmark.LayerWeNet} {
		for _, scheme := range []string{"tcp", "ws", "kcp"} {
			for _, size := range []int{64, 1024, 4096} {
				for _, conns := range []int{1, 32} {
					name := fmt.Sprintf("%s/%s/%dB/conns=%d", layer, scheme, size, conns)
					b.Run(name, func(b *testing.B) {
						benchmarkEcho(b, benchmark.Config{Layer: layer, Transport: scheme, Size: size, Conns: conns})
					})
				}
			}
		}
	}
}

func benchmarkEcho(b *testing.B, cfg benchmark.Config) {
	// 校准阶段 b.N 可能小于连接数。
	cfg.Conns = min(cfg.Conns, b.N)
	cfg.Requests = b.N
	cfg.Warmup = 1
	b.ReportAllocs()
	b.SetBytes(int64(2 * cfg.Size))
	rtt, err := benchmark.Run(b.Context(), cfg, b)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "echo/s")
	b.ReportMetric(float64(rtt.P50)/1e3, "p50-us")
	b.ReportMetric(float64(rtt.P99)/1e3, "p99-us")
}
