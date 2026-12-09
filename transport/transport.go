// Package transport defines an ordered, bidirectional stream of complete records.
package transport

import (
	"context"
	"errors"
	"net"
)

// Scheme is the URL scheme used by a transport driver.
type Scheme = string

const (
	SchemeTCP Scheme = "tcp"
	SchemeWS  Scheme = "ws"
	SchemeWSS Scheme = "wss"
	SchemeKCP Scheme = "kcp"
)

const MaxRecordSize = 1<<16 - 1

// ErrRecordTooLarge reports a record outside the permitted range, 1..65535 bytes.
var ErrRecordTooLarge = errors.New("transport: record size outside 1..65535 bytes")

// Link supports one reader and one writer at a time. Close may run concurrently
// with either. A failed or interrupted record transfer may close the link.
type Link interface {
	// ReadRecord returns a caller-owned record, or io.EOF at a clean boundary.
	ReadRecord(ctx context.Context) ([]byte, error)
	// WriteRecord completes the local write before the caller can reuse record.
	WriteRecord(ctx context.Context, record []byte) error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	Stats() Stats
	Close() error
}

type Listener interface {
	Accept(ctx context.Context) (Link, error)
	Addr() net.Addr
	Close() error
}

type Driver interface {
	Scheme() string
	Listen(ctx context.Context, endpoint string) (Listener, error)
	Dial(ctx context.Context, endpoint string) (Link, error)
}

// Stats counts completed records and their bytes, excluding transport framing.
type Stats struct {
	RecordsIn    uint64 `json:"records_in"`
	RecordsOut   uint64 `json:"records_out"`
	BytesIn      uint64 `json:"bytes_in"`
	BytesOut     uint64 `json:"bytes_out"`
	MaxRecordIn  uint32 `json:"max_record_in"`
	MaxRecordOut uint32 `json:"max_record_out"`
	ReadErrors   uint64 `json:"read_errors"`
	WriteErrors  uint64 `json:"write_errors"`
}

// LinkError identifies a failed read or write and preserves its underlying error.
type LinkError struct {
	Scheme string
	Op     string
	Err    error
}

func (e *LinkError) Error() string { return e.Scheme + " " + e.Op + ": " + e.Err.Error() }
func (e *LinkError) Unwrap() error { return e.Err }

func (e *LinkError) Temporary() bool {
	var temporary interface{ Temporary() bool }
	return errors.As(e.Err, &temporary) && temporary.Temporary()
}
