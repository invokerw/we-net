// Command benchmark 在本机对比 transport 记录和 we-net 会话的回显性能。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/invokerw/we-net/internal/benchmark"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("benchmark", flag.ContinueOnError)
	layer := flags.String("layer", "all", "测试层，可选 all、transport、we-net")
	transport := flags.String("transport", "all", "传输协议，可选 all、tcp、ws、kcp")
	conns := flags.String("conns", "32", "并发长连接数，多个值用逗号分隔")
	sizes := flags.String("size", "1024", "单向载荷字节数，多个值用逗号分隔")
	n := flags.Int("n", 100000, "每组每轮的总往返次数，不含预热")
	warmup := flags.Int("warmup", 8, "每条连接的预热次数")
	count := flags.Int("count", 1, "每组独立测试轮数，输出各指标的中位数")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if *count < 1 {
		return errors.New("count must be positive")
	}
	connCounts, err := intList(*conns)
	if err != nil {
		return fmt.Errorf("conns: %w", err)
	}
	payloads, err := intList(*sizes)
	if err != nil {
		return fmt.Errorf("size: %w", err)
	}
	transports := []string{*transport}
	if *transport == "all" {
		transports = []string{"tcp", "ws", "kcp"}
	}
	layers := []string{*layer}
	if *layer == "all" {
		layers = []string{benchmark.LayerTransport, benchmark.LayerWeNet}
	}
	var groups [][]benchmark.Config
	for _, connections := range connCounts {
		for _, size := range payloads {
			for _, scheme := range transports {
				var group []benchmark.Config
				for _, name := range layers {
					cfg := benchmark.Config{Layer: name, Transport: scheme, Size: size, Conns: connections, Requests: *n, Warmup: *warmup}
					if err := cfg.Validate(); err != nil {
						return err
					}
					group = append(group, cfg)
				}
				groups = append(groups, group)
			}
		}
	}

	_, err = fmt.Fprintf(out, `%s %s/%s，GOMAXPROCS=%d。每条连接预热 %d 次，每轮 %d 次往返，取 %d 轮中位数。

| 层 | 传输 | 连接 | 载荷 B | 往返/秒 | 双向 MB/s | P50 µs | P99 µs | B/op | allocs/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
`, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), *warmup, *n, *count)
	if err != nil {
		return err
	}
	for _, group := range groups {
		if err := runGroup(ctx, out, group, *count); err != nil {
			return err
		}
	}
	return nil
}

func runGroup(ctx context.Context, out io.Writer, group []benchmark.Config, count int) error {
	type samples struct{ rates, p50, p99, bytes, allocs []float64 }
	results := make([]samples, len(group))
	for round := range count {
		// 两层串行执行，每轮交换先后顺序，减少运行顺序的影响。
		for j := range group {
			i := (j + round) % len(group)
			cfg, s := group[i], &results[i]
			var m meter
			latency, err := benchmark.Run(ctx, cfg, &m)
			if err != nil {
				return fmt.Errorf("%s/%s/%dB/conns=%d round %d: %w", cfg.Layer, cfg.Transport, cfg.Size, cfg.Conns, round+1, err)
			}
			n := float64(cfg.Requests)
			s.rates = append(s.rates, n/m.elapsed.Seconds())
			s.p50 = append(s.p50, float64(latency.P50)/1e3)
			s.p99 = append(s.p99, float64(latency.P99)/1e3)
			s.bytes = append(s.bytes, float64(m.bytes)/n)
			s.allocs = append(s.allocs, float64(m.allocs)/n)
		}
	}
	for i, cfg := range group {
		s := results[i]
		rate := median(s.rates)
		_, err := fmt.Fprintf(out, "| %s | %s | %d | %d | %.0f | %.2f | %.2f | %.2f | %.0f | %.2f |\n",
			cfg.Layer, strings.ToUpper(cfg.Transport), cfg.Conns, cfg.Size, rate, rate*float64(2*cfg.Size)/1e6,
			median(s.p50), median(s.p99), median(s.bytes), median(s.allocs))
		if err != nil {
			return err
		}
	}
	return nil
}

func intList(s string) ([]int, error) {
	var values []int
	for _, field := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil {
			return nil, err
		}
		values = append(values, n)
	}
	return values, nil
}

func median(values []float64) float64 {
	slices.Sort(values)
	return (values[(len(values)-1)/2] + values[len(values)/2]) / 2
}

// 两端和测试驱动在同一个进程中。只在计时区间的两端读取累计堆分配。
type meter struct {
	start         time.Time
	elapsed       time.Duration
	bytes, allocs uint64
}

func (m *meter) ResetTimer() {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	m.bytes, m.allocs = mem.TotalAlloc, mem.Mallocs
	m.start = time.Now()
}

func (m *meter) StopTimer() {
	m.elapsed = time.Since(m.start)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	m.bytes, m.allocs = mem.TotalAlloc-m.bytes, mem.Mallocs-m.allocs
}
