// Package secure 负责服务端身份签名、链路换钥和记录加密。
package secure

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"sync/atomic"

	"github.com/invokerw/we-net/session"
)

const (
	TagSize       = 16 // AES-GCM 记录认证标签的字节数
	maxRecordSize = 1<<16 - 1
)

// RecordLink 将每条接收记录的所有权交给读取方。
type RecordLink interface {
	ReadRecord(context.Context) ([]byte, error)
	WriteRecord(context.Context, []byte) error
	Close() error
}

var (
	ErrAuthentication = errors.New("secure: record authentication failed")
	ErrRekey          = errors.New("secure: fresh handshake required")
)

// Conn 支持一个读协程和一个写协程。两者共用链路的 AES-GCM 上下文，
// 收发两个方向使用不同的 nonce 前缀，并分别对记录计数。
type Conn struct {
	link   RecordLink
	aead   cipher.AEAD
	tx, rx direction
	closed atomic.Bool
}

type direction struct {
	counter uint64
	nonce   [nonceSize]byte // 按顺序拼接方向标识和计数器
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func newConn(link RecordLink, serverKey []byte, client bool) (*Conn, error) {
	aead, err := newGCM(serverKey)
	if err != nil {
		return nil, err
	}
	c := &Conn{link: link, aead: aead}
	up, down := &c.tx, &c.rx
	if !client {
		up, down = down, up
	}
	binary.BigEndian.PutUint32(up.nonce[:], 1)
	binary.BigEndian.PutUint32(down.nonce[:], 2)
	return c, nil
}

// nextNonce 消耗一个 nonce。此后若操作失败，必须废弃整条链路。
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
	if len(frame) > maxRecordSize-TagSize {
		return session.ErrTooLarge
	}
	nonce, err := c.tx.nextNonce()
	if err != nil {
		return err
	}
	record := c.aead.Seal(nil, nonce, frame, nil)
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
	if len(record) < TagSize || len(record) > maxRecordSize {
		return nil, ErrAuthentication
	}
	frame, err := c.aead.Open(record[:0], nonce, record, nil)
	if err != nil {
		return nil, ErrAuthentication
	}
	return frame, nil
}
