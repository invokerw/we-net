package reliable

import (
	"math"
	"testing"
)

func TestReceiveAndWrap(t *testing.T) {
	for _, start := range []uint64{0, 41, period - 1, period} {
		r := RecvTracker{through: start}
		for _, seq := range []uint32{0, Seq(start), Seq(start + 2)} {
			if r.Receive(seq) || r.Position() != start {
				t.Fatalf("accepted %d after %d", seq, start)
			}
		}
		if !r.Receive(Seq(start+1)) || r.LastSeq() != Seq(start+1) {
			t.Fatal(start)
		}
	}
	b := NewSendBuffer(4, 4)
	b.acked = period - 1
	b.attempted = b.acked
	for i := range 3 {
		b.Push([]byte{byte(i + 1)})
	}
	for i := range 3 {
		b.Attempt(period + uint64(i))
	}
	if n, err := b.Ack(math.MaxUint32); n != 1 || err != nil || b.Bytes() != 2 || b.CanResumeFrom(0) {
		t.Fatal(n, err)
	}
	if !b.CanResumeFrom(1) || b.CanResumeFrom(3) {
		t.Fatal("invalid range after wrap")
	}
	if n, err := b.Ack(2); n != 2 || err != nil || b.Size() != 0 {
		t.Fatal(n, err)
	}
	if n, err := b.Ack(math.MaxUint32); n != 0 || err != nil {
		t.Fatal(n, err)
	}
}

func TestTwoDisconnects(t *testing.T) {
	for _, tc := range []struct{ end, acked, peer uint32 }{{46, 40, 42}, {106, 100, 103}} {
		b := NewSendBuffer(110, 110)
		for i := uint32(1); i <= tc.end; i++ {
			if !b.Push([]byte{byte(i)}) {
				t.Fatal(i)
			}
			if _, replay, ok := b.Attempt(uint64(i)); !ok || replay {
				t.Fatal(i)
			}
		}
		if _, err := b.Ack(tc.acked); err != nil {
			t.Fatal(err)
		}
		for x := tc.acked - 1; x <= tc.end+1; x++ {
			if b.CanResumeFrom(x) != (x >= tc.acked && x <= tc.end) {
				t.Fatal(x)
			}
		}
		for _, x := range []uint32{tc.peer, tc.peer + 1} {
			if _, err := b.Ack(x); err != nil {
				t.Fatal(err)
			}
			for i := x + 1; i <= tc.end; i++ {
				if p, replay, ok := b.Attempt(uint64(i)); !ok || !replay || p[0] != byte(i) {
					t.Fatal(i)
				}
			}
		}
		if n, err := b.Ack(tc.acked); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if _, err := b.Ack(tc.end + 1); err == nil {
			t.Fatal("future ack")
		}
		if _, err := b.Ack(tc.end); err != nil || b.Size() != 0 || b.CanResumeFrom(tc.end-1) || !b.CanResumeFrom(tc.end) {
			t.Fatal(err)
		}
	}
}

func TestRejectDoesNotAllocatePosition(t *testing.T) {
	b := NewSendBuffer(2, 3)
	if _, err := b.Ack(1); err == nil || !b.CanResumeFrom(0) {
		t.Fatal("empty history")
	}
	if !b.Push([]byte{1, 2}) || b.Push([]byte{2, 3}) || b.Accepted() != 1 {
		t.Fatal("budget")
	}
	for _, x := range []uint32{1, math.MaxUint32} {
		if _, err := b.Ack(x); err == nil || b.CanResumeFrom(x) || b.Bytes() != 2 {
			t.Fatal(x)
		}
	}
	b.Attempt(1)
	if n, err := b.Ack(1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if !b.Push([]byte{2, 3}) || !b.Push(nil) || b.Push(nil) || b.Accepted() != 3 {
		t.Fatal("sequence hole")
	}
}
