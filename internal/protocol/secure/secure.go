// Package secure implements the we-net/8 handshake and record protection.
package secure

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/session"
)

const (
	tagSize       = 16
	maxRecordSize = 1<<16 - 1
)

// RecordLink transfers ownership of each received record to the reader.
type RecordLink interface {
	ReadRecord(context.Context) ([]byte, error)
	WriteRecord(context.Context, []byte) error
	Close() error
}

var (
	ErrAuthentication = errors.New("secure: record authentication failed")
	ErrRekey          = errors.New("secure: fresh handshake required")
)

// Conn has one reader and one writer. They share the link's AES-GCM context
// but use disjoint nonce prefixes and independent counters for all records.
type Conn struct {
	link   RecordLink
	aes    *AESCipher
	tx, rx direction
	closed atomic.Bool
}

type direction struct {
	counter uint64
	nonce   [nonceSize]byte // direction || counter
}

func newConn(link RecordLink, serverKey []byte, client bool) (*Conn, error) {
	aesCipher, err := NewAESCipher(serverKey)
	if err != nil {
		return nil, err
	}
	c := &Conn{link: link, aes: aesCipher}
	up, down := &c.tx, &c.rx
	if !client {
		up, down = down, up
	}
	binary.BigEndian.PutUint32(up.nonce[:], 1)
	binary.BigEndian.PutUint32(down.nonce[:], 2)
	return c, nil
}

// nextNonce consumes a nonce. Any subsequent failure retires the entire link.
func (d *direction) nextNonce() ([]byte, error) {
	if d.counter == math.MaxUint64 {
		return nil, ErrRekey
	}
	binary.BigEndian.PutUint64(d.nonce[4:], d.counter)
	d.counter++
	return d.nonce[:], nil
}

func (c *Conn) Close() error { c.closed.Store(true); return c.link.Close() }

func (c *Conn) WriteRecord(ctx context.Context, frame []byte) (err error) {
	if c.closed.Load() {
		return net.ErrClosed
	}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(frame) > maxRecordSize-tagSize {
		return session.ErrTooLarge
	}
	nonce, err := c.tx.nextNonce()
	if err != nil {
		return err
	}
	record := c.aes.Encrypt(nil, nonce, frame, nil)
	return c.link.WriteRecord(ctx, record)
}

func (c *Conn) ReadRecord(ctx context.Context) (_ []byte, err error) {
	if c.closed.Load() {
		return nil, net.ErrClosed
	}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	nonce, err := c.rx.nextNonce()
	if err != nil {
		return nil, err
	}
	record, err := c.link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	if len(record) < tagSize || len(record) > maxRecordSize {
		return nil, ErrAuthentication
	}
	frame, err := c.aes.Decrypt(record[:0], nonce, record, nil)
	if err != nil {
		return nil, ErrAuthentication
	}
	return frame, nil
}

// RejectRecord gives queued transports a chance to deliver a terminal record.
func RejectRecord(ctx context.Context, link RecordLink, record []byte) {
	if err := link.WriteRecord(ctx, record); err != nil {
		return
	}
	drain, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_, _ = link.ReadRecord(drain)
}
