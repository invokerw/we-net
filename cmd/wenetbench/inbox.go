package main

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/invokerw/we-net/session"
)

// The benchmark consumer controls its own pacing. An unbuffered client inbox
// lets a paused consumer apply backpressure to the protocol receive queue.
type inbox struct {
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
	measured sync.Mutex // pairs each concurrent traffic producer's send with its queue count
}

func newBenchSession(s session.Session, q *inbox) *benchSession {
	return &benchSession{benchAPI: s.(benchAPI), inbox: q}
}

// Only traffic producers send concurrently. Setup precedes them, and the
// finish and receipt records follow their join.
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

func (s *benchSession) waitAcknowledged(ctx context.Context, count uint64) error {
	for {
		stats := s.Stats()
		if stats.Acked >= count {
			return nil
		}
		if stats.State == session.StateClosed {
			return stats.CloseReason
		}
		select {
		case <-stats.AckChanged:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newInbox(size int) *inbox { return &inbox{messages: make(chan []byte, size)} }

func (q *inbox) callbacks() session.Callbacks {
	return session.Callbacks{
		OnMessage: func(ctx context.Context, _ session.Session, message []byte) error {
			if len(message) == 0 {
				return errors.New("empty benchmark message")
			}
			select {
			case q.messages <- message:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		OnClose: func(_ session.Session, cause error) {
			if cause == nil {
				cause = io.EOF
			}
			q.cause = cause
			close(q.messages)
		},
	}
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
