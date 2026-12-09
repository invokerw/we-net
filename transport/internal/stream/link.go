// Package stream frames a reliable byte stream with a two-byte length prefix.
package stream

import (
	"encoding/binary"
	"io"
	"net"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/record"
)

type framed struct{ net.Conn }

func NewLink(conn net.Conn, scheme string) transport.Link { return record.New(framed{conn}, scheme) }
func (c framed) Read() ([]byte, error)                    { return readRecord(c.Conn) }
func (c framed) Write(payload []byte) error {
	buf := make([]byte, 2+len(payload))
	binary.BigEndian.PutUint16(buf, uint16(len(payload)))
	copy(buf[2:], payload)
	return writeFull(c.Conn, buf)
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
		// Even an empty body is a truncation once the prefix has arrived.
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
