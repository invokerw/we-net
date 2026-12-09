// Package record supplies error, ownership and lifecycle handling shared by transports.
package record

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/invokerw/we-net/transport"
)

type Conn interface {
	Read() ([]byte, error)
	Write([]byte) error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	Close() error
}

type link struct {
	conn   Conn
	closed atomic.Bool
	scheme string
	close  func() error
	in     counters
	out    counters
}

// New takes ownership of conn and enforces the common record contract.
func New(conn Conn, scheme string) transport.Link {
	l := &link{conn: conn, scheme: scheme}
	l.close = sync.OnceValue(func() error {
		l.closed.Store(true)
		return conn.Close()
	})
	return l
}

func (l *link) LocalAddr() net.Addr  { return l.conn.LocalAddr() }
func (l *link) RemoteAddr() net.Addr { return l.conn.RemoteAddr() }
func (l *link) Close() error         { return l.close() }

func (l *link) ReadRecord(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, l.in.failure(l.scheme, "read", err)
	}
	if l.closed.Load() {
		return nil, l.in.failure(l.scheme, "read", net.ErrClosed)
	}
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, func() { l.Close() })
		defer stop()
	}
	record, err := l.conn.Read()
	if err == nil && (len(record) == 0 || len(record) > transport.MaxRecordSize) {
		err = transport.ErrRecordTooLarge
	}
	if err != nil {
		l.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, l.in.failure(l.scheme, "read", err)
	}
	l.in.observe(len(record))
	return record, nil
}

func (l *link) WriteRecord(ctx context.Context, record []byte) error {
	if len(record) == 0 || len(record) > transport.MaxRecordSize {
		l.Close()
		return l.out.failure(l.scheme, "write", transport.ErrRecordTooLarge)
	}
	if err := ctx.Err(); err != nil {
		return l.out.failure(l.scheme, "write", err)
	}
	if l.closed.Load() {
		return l.out.failure(l.scheme, "write", net.ErrClosed)
	}
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, func() { l.Close() })
		defer stop()
	}
	if err := l.conn.Write(record); err != nil {
		l.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return l.out.failure(l.scheme, "write", err)
	}
	l.out.observe(len(record))
	return nil
}

// Each direction has a single I/O goroutine and any number of Stats readers.
type counters struct {
	records atomic.Uint64
	bytes   atomic.Uint64
	maxSize atomic.Uint32
	errors  atomic.Uint64
}

func (c *counters) observe(size int) {
	c.records.Add(1)
	c.bytes.Add(uint64(size))
	if uint32(size) > c.maxSize.Load() {
		c.maxSize.Store(uint32(size))
	}
}

func (c *counters) failure(scheme, op string, err error) error {
	c.errors.Add(1)
	return &transport.LinkError{Scheme: scheme, Op: op, Err: err}
}

func (l *link) Stats() transport.Stats {
	return transport.Stats{
		RecordsIn: l.in.records.Load(), RecordsOut: l.out.records.Load(),
		BytesIn: l.in.bytes.Load(), BytesOut: l.out.bytes.Load(),
		MaxRecordIn: l.in.maxSize.Load(), MaxRecordOut: l.out.maxSize.Load(),
		ReadErrors: l.in.errors.Load(), WriteErrors: l.out.errors.Load(),
	}
}
