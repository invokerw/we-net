package ws

import (
	"errors"
	"io"
	"time"

	"github.com/gorilla/websocket"

	"github.com/invokerw/we-net/transport"
)

type messageConn struct {
	*websocket.Conn
	readTimeout time.Duration
}

func (c *messageConn) Read() ([]byte, error) {
	if c.readTimeout > 0 {
		if err := c.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
			return nil, err
		}
	}
	kind, r, err := c.NextReader()
	if err != nil {
		if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
			return nil, io.EOF
		}
		return nil, sizeError(err)
	}
	if kind != websocket.BinaryMessage {
		return nil, errors.New("ws: expected a binary message")
	}
	p, err := io.ReadAll(io.LimitReader(r, transport.MaxRecordSize+1))
	if err != nil {
		return nil, sizeError(err)
	}
	return p, nil
}

func sizeError(err error) error {
	if errors.Is(err, websocket.ErrReadLimit) {
		return transport.ErrRecordTooLarge
	}
	return err
}

func (c *messageConn) Write(p []byte) error { return c.WriteMessage(websocket.BinaryMessage, p) }
func (c *messageConn) Close() error {
	c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(100*time.Millisecond))
	return c.Conn.Close()
}
