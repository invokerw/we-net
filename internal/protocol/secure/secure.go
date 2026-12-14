// Package secure implements the we-net/3 handshake and record protection.
package secure

import (
	"context"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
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
	recordsPerKey = 1 << 20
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

// Conn has one reader and one writer. Only the master key is shared, immutable
// for the life of this physical link. Counters include every control record.
type Conn struct {
	link   RecordLink
	master [keySize]byte
	tx, rx direction
	closed atomic.Bool
}

type direction struct {
	counter uint64
	aead    cipher.AEAD
	aad     [sha256.Size + nonceSize]byte // transcript hash || direction || counter
}

func newConn(link RecordLink, key, transcript []byte, client bool) *Conn {
	c := &Conn{link: link}
	copy(c.master[:], key)
	up, down := &c.tx, &c.rx
	if !client {
		up, down = down, up
	}
	copy(up.aad[:], transcript)
	copy(down.aad[:], transcript)
	binary.BigEndian.PutUint32(up.aad[sha256.Size:], 1)
	binary.BigEndian.PutUint32(down.aad[sha256.Size:], 2)
	return c
}

// next consumes a nonce. Any subsequent failure retires the entire link.
func (d *direction) next(master []byte) error {
	if d.counter == math.MaxUint64 {
		return ErrRekey
	}
	nonce := d.aad[sha256.Size:]
	if d.aead == nil || d.counter%recordsPerKey == 0 {
		info := append([]byte("we-net/3 traffic"), nonce[:4]...)
		info = binary.BigEndian.AppendUint64(info, d.counter/recordsPerKey)
		key, err := hkdf.Key(sha256.New, master, d.aad[:sha256.Size], string(info), keySize)
		if err != nil {
			return err
		}
		d.aead, err = newGCM(key)
		clear(key)
		if err != nil {
			return err
		}
	}
	binary.BigEndian.PutUint64(nonce[4:], d.counter)
	d.counter++
	return nil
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
	if err := c.tx.next(c.master[:]); err != nil {
		return err
	}
	record := c.tx.aead.Seal(nil, c.tx.aad[sha256.Size:], frame, c.tx.aad[:])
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
	if err := c.rx.next(c.master[:]); err != nil {
		return nil, err
	}
	record, err := c.link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	if len(record) < tagSize || len(record) > maxRecordSize {
		return nil, ErrAuthentication
	}
	frame, err := c.rx.aead.Open(record[:0], c.rx.aad[sha256.Size:], record, c.rx.aad[:])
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
