package reliable

import (
	"fmt"
	"testing"

	"github.com/invokerw/we-net/internal/codec"
)

// 保持积压深度不变，每次确认一批并补入等量消息。复用已确认的包，单独测量窗口维护成本。
func BenchmarkSendBufferSlide(b *testing.B) {
	for _, tc := range []struct{ depth, batch int }{
		{1, 1}, {128, 1}, {DefaultBufferSize, 1},
		{DefaultBufferSize, 10}, {DefaultBufferSize, 100}, {DefaultBufferSize, 500}, {DefaultBufferSize, DefaultBufferSize},
	} {
		b.Run(fmt.Sprintf("pending=%d/ack=%d", tc.depth, tc.batch), func(b *testing.B) {
			window := NewSendBuffer(DefaultBufferSize)
			packets := make([]codec.Packet, tc.depth)
			var seq uint32
			for i := range packets {
				seq = nextSeq(seq)
				packets[i].Seq = seq
				if err := window.Push(&packets[i]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			start := 0
			for b.Loop() {
				end := start + tc.batch
				if n, err := window.Ack(packets[end-1].Seq); err != nil || n != tc.batch {
					b.Fatal(n, err)
				}
				for i := start; i < end; i++ {
					seq = nextSeq(seq)
					packets[i].Seq = seq
					if err := window.Push(&packets[i]); err != nil {
						b.Fatal(err)
					}
				}
				start = end % tc.depth
			}
		})
	}
}
