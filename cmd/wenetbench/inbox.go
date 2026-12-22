package main

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/session"
)

// 压测中的消费方自行控制处理速度。客户端用无缓冲通道接收消息，
// 让消费方暂停时产生的背压传递到协议层接收队列。
type inbox struct {
	client.BuiltinHandler
	messages chan []byte
	cause    error
}

type benchAPI interface {
	session.Session
	session.BatchSender
	session.Diagnostics
}

type benchSession struct {
	benchAPI
	*inbox
	measured sync.Mutex // 保证并发发送时，每次发送都能读到与之对应的累计入队数
}

func newBenchSession(s session.Session, q *inbox) *benchSession {
	return &benchSession{benchAPI: s.(benchAPI), inbox: q}
}

// 只有生成压测流量的协程会并发发送消息。先完成初始化再启动这些协程，
// 等它们全部退出后再发送结束消息和回执。
func (s *benchSession) sendMeasured(ctx context.Context, msgs [][]byte) (uint64, error) {
	s.measured.Lock()
	defer s.measured.Unlock()
	var err error
	if len(msgs) == 1 {
		err = s.Send(ctx, msgs[0])
	} else {
		err = s.SendBatch(ctx, msgs)
	}
	if err != nil {
		return 0, err
	}
	return s.Stats().Enqueued, nil
}

func (s *benchSession) waitAcknowledged(ctx context.Context, timer *time.Timer, count uint64) error {
	for {
		stats := s.Stats()
		if stats.Acked >= count {
			return nil
		}
		if stats.State == session.StateClosed {
			return stats.CloseReason
		}
		timer.Reset(ackPollInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newInbox(size int) *inbox { return &inbox{messages: make(chan []byte, size)} }

func (q *inbox) OnMessage(ctx context.Context, _ session.Session, message []byte) error {
	if len(message) == 0 {
		return errors.New("empty benchmark message")
	}
	select {
	case q.messages <- message:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *inbox) OnClose(_ session.Session, cause error) {
	if cause == nil {
		cause = io.EOF
	}
	q.cause = cause
	close(q.messages)
}

func (q *inbox) read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case msg, ok := <-q.messages:
		if !ok {
			return nil, q.cause
		}
		return msg, nil
	}
}

func (q *inbox) readBatch(ctx context.Context, dst [][]byte) (int, error) {
	msg, err := q.read(ctx)
	if err != nil {
		return 0, err
	}
	dst[0] = msg
	for i := 1; i < len(dst); i++ {
		select {
		case msg, ok := <-q.messages:
			if !ok {
				return i, nil
			}
			dst[i] = msg
		default:
			return i, nil
		}
	}
	return len(dst), nil
}
