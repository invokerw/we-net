// Package stream 使用两字节长度前缀，将可靠字节流划分为完整记录。
package stream

import (
	"encoding/binary"
	"io"
	"net"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/record"
)

type framed struct {
	net.Conn
	// Link 只允许一个写协程，读端使用独立的长度前缀。
	header [2]byte
	parts  [2][]byte
	vec    net.Buffers
}

// kcp-go 可在一次 WriteBuffers 内提交前缀和正文，避免单独刷新前缀。
type bufferWriter interface {
	WriteBuffers([][]byte) (int, error)
}

func NewLink(conn net.Conn, scheme string) transport.Link {
	return record.New(&framed{Conn: conn}, scheme)
}

func (c *framed) Read() ([]byte, error) { return readRecord(c.Conn) }

func (c *framed) Write(payload []byte) error {
	binary.BigEndian.PutUint16(c.header[:], uint16(len(payload)))
	c.parts[0], c.parts[1] = c.header[:], payload
	defer clear(c.parts[:])
	switch w := c.Conn.(type) {
	case *net.TCPConn:
		// WriteTo 会消费切片，短写时继续写剩余部分。
		c.vec = c.parts[:]
		for len(c.vec) > 0 {
			n, err := c.vec.WriteTo(w)
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrShortWrite
			}
		}
		return nil
	case bufferWriter:
		n, err := w.WriteBuffers(c.parts[:])
		if err == nil && n != len(c.header)+len(payload) {
			return io.ErrShortWrite
		}
		return err
	default:
		// 包装过的连接可能依赖一次 Write 收到完整记录，保留原有短写处理。
		return writeFull(w, append(c.header[:], payload...))
	}
}

func readRecord(r io.Reader) ([]byte, error) {
	var header [2]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint16(header[:])
	if size == 0 {
		return nil, transport.ErrRecordTooLarge
	}
	record := make([]byte, size)
	if _, err := io.ReadFull(r, record); err != nil {
		// 收到长度前缀后，即使正文一个字节都没读到就遇到 EOF，也算记录截断。
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return record, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
