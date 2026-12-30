package stream

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/invokerw/we-net/transport"
)

func TestFragmentedAndCoalescedRecords(t *testing.T) {
	framed := []byte{0, 1, 'A', 0, 2, 'B', 'C'}
	for _, reader := range []io.Reader{bytes.NewReader(framed), iotest.OneByteReader(bytes.NewReader(framed))} {
		for _, want := range []string{"A", "BC"} {
			got, err := readRecord(reader)
			if err != nil || string(got) != want {
				t.Fatalf("read = %q, %v, want %q", got, err, want)
			}
		}
		if _, err := readRecord(reader); err != io.EOF {
			t.Fatalf("end of stream = %v", err)
		}
	}
}

func TestOnlyCompletePrefixDelivered(t *testing.T) {
	for _, tt := range []struct {
		name string
		tail []byte
		want error
	}{
		{"partial header", []byte{0}, io.ErrUnexpectedEOF},
		{"missing body", []byte{0, 2}, io.ErrUnexpectedEOF},
		{"partial body", []byte{0, 2, 'b'}, io.ErrUnexpectedEOF},
		{"bad length followed by valid record", []byte{0, 0, 0, 1, 'c'}, transport.ErrRecordTooLarge},
	} {
		t.Run(tt.name, func(t *testing.T) {
			a, peer := net.Pipe()
			link := NewLink(a, "tcp")
			defer link.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			go func() {
				defer peer.Close()
				peer.Write(append([]byte{0, 1, 'a'}, tt.tail...))
			}()
			first, err := link.ReadRecord(ctx)
			if err != nil || string(first) != "a" {
				t.Fatalf("first = %q, %v", first, err)
			}
			got, err := link.ReadRecord(ctx)
			var linkErr *transport.LinkError
			if got != nil || !errors.Is(err, tt.want) || !errors.As(err, &linkErr) || linkErr.Op != "read" || linkErr.Scheme != "tcp" {
				t.Fatalf("after prefix = %q, %v, want %v", got, err, tt.want)
			}
			if got, err := link.ReadRecord(ctx); err == nil || got != nil {
				t.Fatalf("continued after broken record: %q, %v", got, err)
			}
			if got := link.Stats().RecordsIn; got != 1 {
				t.Fatalf("RecordsIn = %d", got)
			}
		})
	}
}

type shortConn struct{ net.Conn }

func (c shortConn) Write(p []byte) (int, error) { return c.Conn.Write(p[:min(1, len(p))]) }

type vectorConn struct {
	net.Conn
	write func([][]byte) (int, error)
}

func (c vectorConn) WriteBuffers(parts [][]byte) (int, error) { return c.write(parts) }

func TestVectorWrites(t *testing.T) {
	payload := make([]byte, transport.MaxRecordSize)
	for _, tc := range []struct {
		n         int
		err, want error
	}{
		{len(payload) + 2, nil, nil},
		{len(payload), nil, io.ErrShortWrite},
		{1, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		calls := 0
		c := &framed{Conn: vectorConn{write: func(parts [][]byte) (int, error) {
			calls++
			if len(parts) != 2 || len(parts[0]) != 2 || int(binary.BigEndian.Uint16(parts[0])) != len(payload) ||
				len(parts[1]) != len(payload) || &parts[1][0] != &payload[0] {
				t.Fatal("expected prefix and original payload in one vector")
			}
			return tc.n, tc.err
		}}}
		if err := c.Write(payload); err != tc.want || calls != 1 || c.parts[1] != nil {
			t.Fatalf("write error=%v calls=%d retained=%t", err, calls, c.parts[1] != nil)
		}
	}
}

func TestShortWrites(t *testing.T) {
	a, b := net.Pipe()
	writer, reader := NewLink(shortConn{a}, "tcp"), NewLink(b, "tcp")
	defer writer.Close()
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- writer.WriteRecord(ctx, []byte("short writes")) }()
	got, err := reader.ReadRecord(ctx)
	if err != nil || string(got) != "short writes" {
		t.Fatalf("read = %q, %v", got, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestInvalidWritesCloseLink(t *testing.T) {
	for _, size := range []int{0, transport.MaxRecordSize + 1} {
		a, peer := net.Pipe()
		link := NewLink(a, "tcp")
		err := link.WriteRecord(t.Context(), make([]byte, size))
		var linkErr *transport.LinkError
		if !errors.As(err, &linkErr) || !errors.Is(err, transport.ErrRecordTooLarge) || linkErr.Op != "write" {
			t.Fatalf("write of %d bytes = %v", size, err)
		}
		peer.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("peer read after invalid write = %v", err)
		}
		peer.Close()
		if got := link.Stats(); got.RecordsOut != 0 || got.WriteErrors != 1 {
			t.Fatalf("stats after invalid write = %+v", got)
		}
	}
}

func TestCancelPartialIO(t *testing.T) {
	for _, op := range []string{"read", "write"} {
		t.Run(op, func(t *testing.T) {
			a, peer := net.Pipe()
			link := NewLink(a, "tcp")
			defer link.Close()
			defer peer.Close()
			peer.SetDeadline(time.Now().Add(3 * time.Second))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			if op == "read" {
				go func() { _, err := link.ReadRecord(ctx); done <- err }()
				if _, err := peer.Write([]byte{0, 2, 'a'}); err != nil {
					t.Fatal(err)
				}
			} else {
				go func() { done <- link.WriteRecord(ctx, []byte("ab")) }()
				if _, err := io.ReadFull(peer, make([]byte, 3)); err != nil {
					t.Fatal(err)
				}
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("partial %s = %v", op, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("cancellation did not interrupt I/O")
			}
			if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("peer after cancellation = %v", err)
			}
		})
	}
}

func TestConcurrentCloseWakesReaderAndWriter(t *testing.T) {
	a, peer := net.Pipe()
	defer peer.Close()
	link := NewLink(a, "tcp")
	defer link.Close()
	done := make(chan error, 2)
	go func() { _, err := link.ReadRecord(t.Context()); done <- err }()
	go func() { done <- link.WriteRecord(t.Context(), []byte{1}) }()
	// 双方都只传输长度前缀的第一个字节，让读写操作都阻塞在记录传输途中。
	peer.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := peer.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	var closes sync.WaitGroup
	for range 4 {
		closes.Go(func() {
			if err := link.Close(); err != nil {
				t.Errorf("close = %v", err)
			}
		})
	}
	closes.Wait()
	for range 2 {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("I/O on locally closed link succeeded")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("close did not wake I/O")
		}
	}
}
