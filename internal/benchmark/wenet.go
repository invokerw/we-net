package benchmark

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
)

// runWeNet 通过公开的会话 API 收发 APP 帧，保留默认心跳和累计 ACK。
func runWeNet(ctx context.Context, fail context.CancelCauseFunc, cfg Config, timer Timer) (rtts []time.Duration, err error) {
	shutdown := func(stop func(context.Context) error) {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if stopErr := stop(stopCtx); stopErr != nil {
			err = errors.Join(err, stopErr)
		}
	}
	srv, err := server.New([]string{cfg.Transport + "://127.0.0.1:0"})
	if err != nil {
		return nil, err
	}
	defer shutdown(srv.Shutdown)
	srv.OnMessage(func(s session.Session, id uint16, payload []byte) {
		if err := s.Send(id, payload); err != nil {
			fail(err)
		}
	})
	if err := srv.Start(); err != nil {
		return nil, err
	}
	endpoint := cfg.Transport + "://" + srv.ListenAddrs()[0]
	peers := make([]roundTrip, cfg.Conns)
	for i := range peers {
		c, err := client.New(endpoint)
		if err != nil {
			return nil, err
		}
		defer shutdown(c.Close)
		peers[i], err = dialEcho(ctx, fail, c, i)
		if err != nil {
			return nil, fmt.Errorf("connect %d: %w", i, err)
		}
	}

	rtts, err = measure(ctx, fail, cfg, peers, timer)
	if err != nil {
		return nil, err
	}
	want := cfg.total()
	if stats := srv.Stats(); stats.Received != want || stats.Sent != want {
		return nil, fmt.Errorf("server received %d and sent %d, want %d each", stats.Received, stats.Sent, want)
	}
	return rtts, nil
}

func dialEcho(ctx context.Context, fail context.CancelCauseFunc, c *client.Client, index int) (roundTrip, error) {
	replies := make(chan []byte, 1)
	c.OnDisconnect(func(_ session.Session, err error) { fail(err) })
	c.OnMessage(func(_ session.Session, id uint16, payload []byte) {
		if id != 1 {
			fail(fmt.Errorf("unexpected echo message ID %d", id))
			return
		}
		select {
		case replies <- payload:
		default:
			fail(fmt.Errorf("unexpected extra echo on connection %d", index))
		}
	})
	s, err := c.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return func(data []byte) ([]byte, error) {
		if err := s.Send(1, data); err != nil {
			return nil, err
		}
		select {
		case reply := <-replies:
			return reply, nil
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-s.CloseChan():
			return nil, session.ErrClosed
		}
	}, nil
}
