// Package benchmark 提供命令行和 Go 基准共用的长连接回显负载。
package benchmark

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/transport"
)

const (
	LayerTransport = "transport"
	LayerWeNet     = "we-net"
	echoTimeout    = 5 * time.Second
)

type Config struct {
	Layer     string
	Transport string
	Size      int // 单向业务字节，前 8 字节存放请求序号
	Conns     int
	Requests  int // 所有连接合计，不含预热
	Warmup    int // 每条连接的预热次数
}

func (c Config) Validate() error {
	switch c.Transport {
	case "tcp", "ws", "kcp":
	default:
		return fmt.Errorf("unknown transport %q, expected tcp, ws or kcp", c.Transport)
	}
	var limit int
	switch c.Layer {
	case LayerTransport:
		limit = transport.MaxRecordSize
	case LayerWeNet:
		limit = server.DefaultLimits().MaxPlain
	default:
		return fmt.Errorf("unknown layer %q, expected transport or we-net", c.Layer)
	}
	if c.Size < 8 || c.Size > limit {
		return fmt.Errorf("%s size must be between 8 and %d bytes", c.Layer, limit)
	}
	if c.Conns < 1 || c.Requests < c.Conns {
		return errors.New("connections must be positive and no greater than the request count")
	}
	if c.Warmup < 0 {
		return errors.New("warmup must be non-negative")
	}
	return nil
}

func (c Config) total() uint64 {
	return uint64(c.Conns)*uint64(c.Warmup) + uint64(c.Requests)
}

// Timer 由命令行的统计器或 testing.B 实现，计时区间只包含正式收发。
type Timer interface {
	ResetTimer()
	StopTimer()
}

type Latency struct {
	P50, P99 time.Duration
}

// Run 在本机随机端口建立长连接。每条连接同一时间只等待一个回包。
func Run(parent context.Context, cfg Config, timer Timer) (latency Latency, err error) {
	if err := cfg.Validate(); err != nil {
		return latency, err
	}
	if err := context.Cause(parent); err != nil {
		return latency, err
	}
	ctx, fail := context.WithCancelCause(parent)
	defer fail(nil)
	var rtts []time.Duration
	if cfg.Layer == LayerTransport {
		rtts, err = runTransport(ctx, fail, cfg, timer)
	} else {
		rtts, err = runWeNet(ctx, fail, cfg, timer)
	}
	if err != nil {
		return latency, err
	}
	slices.Sort(rtts)
	latency.P50 = rtts[(len(rtts)-1)/2]
	latency.P99 = rtts[len(rtts)-1-len(rtts)/100]
	return latency, nil
}

// 每条连接独立持有载荷和计时器。超时会取消整轮并中断阻塞的读写。
type roundTrip func([]byte) ([]byte, error)

func checkedEcho(trip roundTrip, fail context.CancelCauseFunc, size, index int) func(uint64) error {
	data := bytes.Repeat([]byte{byte(index + 1)}, size)
	timeout := time.AfterFunc(echoTimeout, func() {
		fail(fmt.Errorf("echo timeout on connection %d", index))
	})
	timeout.Stop()
	return func(seq uint64) error {
		binary.BigEndian.PutUint64(data, seq)
		timeout.Reset(echoTimeout)
		reply, err := trip(data)
		timeout.Stop()
		if err != nil {
			return err
		}
		if !bytes.Equal(reply, data) {
			return fmt.Errorf("incorrect echo on connection %d, request %d", index, seq)
		}
		return nil
	}
}

// 预热并发执行，所有连接就绪后再一起开始计时。
func measure(ctx context.Context, fail context.CancelCauseFunc, cfg Config, peers []roundTrip, timer Timer) ([]time.Duration, error) {
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	rtts := make([]time.Duration, cfg.Requests)
	warmups := uint64(cfg.Conns) * uint64(cfg.Warmup)
	var next atomic.Int64
	next.Store(int64(cfg.Conns))
	ready.Add(cfg.Conns)
	for i, trip := range peers {
		echo := checkedEcho(trip, fail, cfg.Size, i)
		done.Go(func() {
			for j := range cfg.Warmup {
				if err := echo(uint64(j)*uint64(cfg.Conns) + uint64(i)); err != nil {
					fail(err)
					break
				}
			}
			ready.Done()
			select {
			case <-start:
			case <-ctx.Done():
				return
			}
			// 每条连接先发一次，后续按完成速度领取请求。
			for j := i; j < cfg.Requests; j = int(next.Add(1)) - 1 {
				t := time.Now()
				if err := echo(warmups + uint64(j)); err != nil {
					fail(err)
					return
				}
				rtts[j] = time.Since(t)
			}
		})
	}
	ready.Wait()
	if ctx.Err() != nil {
		done.Wait()
		return nil, context.Cause(ctx)
	}
	timer.ResetTimer()
	close(start)
	done.Wait()
	timer.StopTimer()
	return rtts, context.Cause(ctx)
}
