package benchmark

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

// runTransport 只收发完整记录，不建立 we-net 会话。
func runTransport(ctx context.Context, fail context.CancelCauseFunc, cfg Config, timer Timer) (rtts []time.Duration, err error) {
	registry, err := drivers.NewRegistry()
	if err != nil {
		return nil, err
	}
	endpoint := cfg.Transport + "://127.0.0.1:0"
	driver, err := registry.Lookup(endpoint)
	if err != nil {
		return nil, err
	}
	ln, err := driver.Listen(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, ln.Close()) }()

	peers := make([]roundTrip, cfg.Conns)
	servers := make([]transport.Link, cfg.Conns)
	var workers sync.WaitGroup
	defer func() {
		// 最后一次写入的计数可能晚于对端读完。等回显协程退出后再核对。
		fail(nil)
		workers.Wait()
		if err == nil {
			err = checkRecords(servers, cfg)
		}
	}()
	for i := range peers {
		c, s, err := dialPair(ctx, driver, ln)
		if err != nil {
			return nil, fmt.Errorf("connect %d: %w", i, err)
		}
		servers[i] = s
		// 每对链路只注册一次取消回调，避免在每次读写时额外创建上下文。
		workers.Add(1)
		context.AfterFunc(ctx, func() {
			defer workers.Done()
			s.Close()
			c.Close()
		})
		workers.Go(func() {
			for {
				record, err := s.ReadRecord(context.Background())
				if err == nil {
					err = s.WriteRecord(context.Background(), record)
				}
				if err != nil {
					fail(err)
					return
				}
			}
		})
		peers[i] = func(data []byte) ([]byte, error) {
			if err := c.WriteRecord(context.Background(), data); err != nil {
				return nil, err
			}
			return c.ReadRecord(context.Background())
		}
	}
	return measure(ctx, fail, cfg, peers, timer)
}

func dialPair(parent context.Context, d transport.Driver, ln transport.Listener) (transport.Link, transport.Link, error) {
	ctx, cancel := context.WithTimeout(parent, echoTimeout)
	defer cancel()
	c, err := d.Dial(ctx, d.Scheme()+"://"+ln.Addr().String())
	if err != nil {
		return nil, nil, err
	}
	// KCP 首次写入才触发 Accept。接入记录在预热前消费，不计入回显。
	if d.Scheme() == transport.SchemeKCP {
		if err := c.WriteRecord(ctx, []byte{1}); err != nil {
			c.Close()
			return nil, nil, err
		}
	}
	s, err := ln.Accept(ctx)
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	if d.Scheme() == transport.SchemeKCP {
		if _, err := s.ReadRecord(ctx); err != nil {
			s.Close()
			c.Close()
			return nil, nil, err
		}
	}
	return c, s, nil
}

func checkRecords(servers []transport.Link, cfg Config) error {
	var in, out uint64
	for _, s := range servers {
		stats := s.Stats()
		in += stats.RecordsIn
		out += stats.RecordsOut
	}
	if cfg.Transport == transport.SchemeKCP {
		in -= uint64(cfg.Conns)
	}
	if want := cfg.total(); in != want || out != want {
		return fmt.Errorf("server received %d and sent %d records, want %d each", in, out, want)
	}
	return nil
}
