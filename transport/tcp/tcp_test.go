package tcp_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

func TestTCPRecords(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	driver := tcp.New(tcp.WithNoDelay(true), tcp.WithKeepAlive(-1))
	ln, err := driver.Listen(ctx, "tcp://127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// A deadline on one Accept must leave the listener ready for the next caller.
	wait, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	_, err = ln.Accept(wait)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled accept: %v", err)
	}
	client, err := driver.Dial(ctx, "tcp://"+ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if client.RemoteAddr().String() != server.LocalAddr().String() || client.LocalAddr().String() != server.RemoteAddr().String() {
		t.Fatal("link addresses do not identify the connected peers")
	}

	records := [][]byte{{1}, bytes.Repeat([]byte{2}, transport.MaxRecordSize), {3, 3}}
	writes := make(chan error, 1)
	go func() {
		for _, payload := range records {
			buf := bytes.Clone(payload)
			if err := client.WriteRecord(ctx, buf); err != nil {
				writes <- err
				return
			}
			clear(buf)
		}
		writes <- nil
	}()
	var retained [][]byte
	for range records {
		payload, err := server.ReadRecord(ctx)
		if err != nil {
			t.Fatal(err)
		}
		retained = append(retained, payload)
	}
	if err := <-writes; err != nil {
		t.Fatal(err)
	}
	for i, payload := range retained {
		if !bytes.Equal(payload, records[i]) {
			t.Fatalf("record %d changed", i)
		}
	}
	if err := server.WriteRecord(ctx, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	reply, err := client.ReadRecord(ctx)
	if err != nil || string(reply) != "ok" {
		t.Fatalf("reply = %q, %v", reply, err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := server.ReadRecord(ctx); err != io.EOF {
		t.Fatalf("boundary close = %v, want io.EOF", err)
	}
	want := transport.Stats{RecordsIn: 3, RecordsOut: 1, BytesIn: transport.MaxRecordSize + 3, BytesOut: 2, MaxRecordIn: transport.MaxRecordSize, MaxRecordOut: 2}
	if got := server.Stats(); got != want {
		t.Fatalf("server stats = %+v, want %+v", got, want)
	}
}

func TestTCPEndpoint(t *testing.T) {
	d := tcp.New()
	for _, endpoint := range []string{"ws://localhost:80", "tcp://localhost:0/path"} {
		if _, err := d.Listen(t.Context(), endpoint); err == nil {
			t.Errorf("Listen accepted %q", endpoint)
		}
		if _, err := d.Dial(t.Context(), endpoint); err == nil {
			t.Errorf("Dial accepted %q", endpoint)
		}
	}
}
