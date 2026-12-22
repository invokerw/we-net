package protocol

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 每次操作通过本机 TCP 回环连接交付 16 条消息，用一条反向空 DATA 捎带确认。
// 固定消息数量，便于比较逐条发送和批量发送的内存分配情况。
func BenchmarkOrderedSession(b *testing.B) {
	for _, tc := range []struct {
		name        string
		size        int
		batch       bool
		compression wire.Compression
	}{
		{"small-single", 64, false, wire.None},
		{"small-batch16", 64, true, wire.None},
		{"2KiB-raw", 2048, true, wire.None},
		{"2KiB-lz4", 2048, true, wire.LZ4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			_, key, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				b.Fatal(err)
			}
			client, server := tcpBindings(b, ctx, key, nil)
			l := session.DefaultLimits()
			sender, receiver := testEngine(b, l, tc.compression), testEngine(b, l, tc.compression)
			defer sender.Close(ctx)
			defer receiver.Close(ctx)
			if err = sender.Activate(client, 0); err != nil {
				b.Fatal(err)
			}
			if err = receiver.Activate(server, 0); err != nil {
				b.Fatal(err)
			}
			const count = 16
			msgs := make([][]byte, count)
			for i := range msgs {
				msgs[i] = bytes.Repeat([]byte{byte(i)}, tc.size)
			}
			var dst [count]wire.Received
			transfer := func() {
				var last uint64
				if tc.batch {
					first, err := sender.SendBatch(ctx, msgs)
					if err != nil {
						b.Fatal(err)
					}
					last = first + count - 1
					for received := 0; received < count; {
						n, err := receiver.RecvBatch(ctx, dst[received:])
						if err != nil {
							b.Fatal(err)
						}
						received += n
					}
				} else {
					for _, m := range msgs {
						var err error
						last, err = sender.Send(ctx, m)
						if err != nil {
							b.Fatal(err)
						}
					}
					for i := range dst {
						var err error
						dst[i], err = receiver.Recv(ctx)
						if err != nil {
							b.Fatal(err)
						}
					}
				}
				if dst[count-1].Seq != last {
					b.Fatalf("last received %d, want %d", dst[count-1].Seq, last)
				}
				if _, err := receiver.Send(ctx, nil); err != nil {
					b.Fatal(err)
				}
				if _, err := sender.Recv(ctx); err != nil {
					b.Fatal(err)
				}
				if ack := sender.Stats().Acked; ack != last {
					b.Fatalf("last acknowledged %d, want %d", ack, last)
				}
			}
			transfer()
			b.SetBytes(count * int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				transfer()
			}
			b.ReportMetric(count, "msg/op")
		})
	}
}
