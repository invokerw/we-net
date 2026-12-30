package reliable

import (
	"errors"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/invokerw/we-net/internal/codec"
)

func app(seq uint32) *codec.Packet {
	return codec.NewAppPacket(seq, 0, 0, []byte{byte(seq)})
}

func TestReceiveAndWrap(t *testing.T) {
	s, r := NewSequence(), NewRecvTracker()
	if s.Current() != 0 || s.Next() != 1 || s.Current() != 1 {
		t.Fatal("invalid initial sequence")
	}
	s.Reset(math.MaxUint32)
	r.Reset(math.MaxUint32 - 1)
	for _, want := range []uint32{math.MaxUint32, 1, 2} {
		before := r.LastSeq()
		if seq := s.Next(); seq != want || s.Current() != seq {
			t.Fatalf("got %d, want %d", seq, want)
		}
		if r.Receive(0) != ErrUnexpectedSeq || r.Receive(nextSeq(want)) != ErrUnexpectedSeq || r.LastSeq() != before {
			t.Fatal("invalid sequence advanced receiver")
		}
		if r.Receive(want) != nil || r.Receive(want) != ErrDuplicate || r.LastSeq() != want {
			t.Fatal("unexpected receive progress", want)
		}
	}
	s.Reset(0)
	r.Reset(0)
	if s.Current() != 0 || s.Next() != 1 || r.LastSeq() != 0 || r.Receive(1) != nil {
		t.Fatal("reset did not restore initial sequence")
	}
}

func TestBufferWrap(t *testing.T) {
	b := NewSendBuffer(4)
	for _, seq := range []uint32{math.MaxUint32 - 1, math.MaxUint32, 1, 2} {
		if err := b.Push(app(seq)); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := b.Ack(math.MaxUint32); n != 2 || err != nil || b.Size() != 2 || b.CanResumeFrom(0) {
		t.Fatal(n, err)
	}
	if !b.CanResumeFrom(math.MaxUint32) || !b.CanResumeFrom(1) || b.CanResumeFrom(3) || b.CanResumeFrom(math.MaxUint32-1) {
		t.Fatal("invalid range after wrap")
	}
	if packets := b.GetUnacked(math.MaxUint32); len(packets) != 2 || packets[0].Seq != 1 || packets[1].Seq != 2 {
		t.Fatal("incorrect suffix", packets)
	}
	if n, err := b.Ack(2); n != 2 || err != nil || b.Size() != 0 || b.MinSeq() != 0 || b.MaxSeq() != 0 {
		t.Fatal(n, err)
	}
	if n, err := b.Ack(math.MaxUint32); n != 0 || err != nil {
		t.Fatal(n, err)
	}
}

func TestRingAndSequenceWrapTogether(t *testing.T) {
	b := NewSendBuffer(4)
	const last = math.MaxUint32
	push := func(seqs ...uint32) {
		t.Helper()
		for _, seq := range seqs {
			if err := b.Push(app(seq)); err != nil {
				t.Fatal(seq, err)
			}
		}
	}
	push(last-3, last-2, last-1, last)
	if n, err := b.Ack(last - 2); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	push(1, 2)
	if b.MinSeq() != last-1 || b.MaxSeq() != 2 || !b.CanResumeFrom(last) || b.CanResumeFrom(0) {
		t.Fatal("incorrect wrapped resume window")
	}
	if err := b.Push(app(3)); !errors.Is(err, ErrBufferFull) {
		t.Fatal("overwrote full ring", err)
	}
	if n, err := b.Ack(0); err != nil || n != 0 || b.Size() != 4 {
		t.Fatal("zero ACK released records at wrap", n, err)
	}
	if n, err := b.Ack(3); !errors.Is(err, ErrInvalidAck) || n != 0 || b.Size() != 4 {
		t.Fatal("future ACK released records at wrap", n, err)
	}
	snapshot := b.GetUnacked(last - 1)
	if n, err := b.Ack(1); n != 3 || err != nil || b.Size() != 1 || b.MinSeq() != 2 {
		t.Fatal("ACK across both boundaries", n, err)
	}
	if n, err := b.Ack(last); n != 0 || err != nil {
		t.Fatal("stale ACK changed wrapped window", n, err)
	}
	push(3, 4, 5)
	b.Clear()
	for _, item := range b.items {
		if item != (BufferItem{}) {
			t.Fatal("clear retained a wrapped item", item)
		}
	}
	if len(snapshot) != 3 || snapshot[0].Seq != last || snapshot[1].Seq != 1 || snapshot[2].Seq != 2 {
		t.Fatal("replay snapshot lost ordering or aliased ring slots", snapshot)
	}
}

func TestTwoDisconnects(t *testing.T) {
	for _, tc := range []struct{ end, acked, peer uint32 }{{46, 40, 42}, {106, 100, 103}} {
		b := NewSendBuffer(110)
		for i := uint32(1); i <= tc.end; i++ {
			if err := b.Push(app(i)); err != nil {
				t.Fatal(i, err)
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
			packets := b.GetUnacked(x)
			if len(packets) != int(tc.end-x) {
				t.Fatal("missing suffix", x)
			}
			if _, err := b.Ack(x); err != nil || !slices.Equal(packets, b.GetAll()) {
				t.Fatal(err, b.Size())
			}
			for i, p := range packets {
				if seq := x + 1 + uint32(i); p.Seq != seq || p.Payload[0] != byte(seq) {
					t.Fatal(seq, p)
				}
			}
		}
		if n, err := b.Ack(tc.acked); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if _, err := b.Ack(tc.end + 1); !errors.Is(err, ErrInvalidAck) {
			t.Fatal("future ack")
		}
		if _, err := b.Ack(tc.end); err != nil || b.Size() != 0 || b.CanResumeFrom(tc.end-1) || !b.CanResumeFrom(tc.end) {
			t.Fatal(err)
		}
	}
}

func TestSendBufferFullRetainsUnacked(t *testing.T) {
	b := NewSendBuffer(1)
	if _, err := b.Ack(1); err == nil || !b.CanResumeFrom(0) {
		t.Fatal("empty history")
	}
	one := app(1)
	if b.Push(one) != nil || b.Push(nil) == nil || b.Push(app(0)) == nil {
		t.Fatal("invalid push")
	}
	if err := b.Push(app(2)); !errors.Is(err, ErrBufferFull) || b.GetAll()[0] != one || b.MinSeq() != 1 || !b.CanResumeFrom(0) {
		t.Fatal("full buffer overwrote unacknowledged packet", err)
	}
	if n, err := b.Ack(1); n != 1 || err != nil || b.Size() != 0 || !b.CanResumeFrom(1) {
		t.Fatal(n, err)
	}
	if b.Push(app(3)) == nil || b.Push(app(2)) != nil || b.CanResumeFrom(0) || !b.CanResumeFrom(1) {
		t.Fatal("wrong recovery boundary")
	}
}

func TestSendBufferReuse(t *testing.T) {
	b := NewSendBuffer(3)
	for i := uint32(1); i <= 3; i++ {
		if err := b.Push(app(i)); err != nil {
			t.Fatal(err)
		}
	}
	before := b.GetAll()
	if n, err := b.Ack(2); n != 2 || err != nil || b.MinSeq() != 3 {
		t.Fatal(n, err)
	}
	if b.Push(app(4)) != nil || b.Push(app(5)) != nil || b.Size() != 3 {
		t.Fatal("unexpected buffer capacity")
	}
	packets := b.GetAll()
	if packets[0] != before[2] || packets[1].Seq != 4 || packets[2].Seq != 5 || before[0].Seq != 1 {
		t.Fatal("wrong replay or mutated snapshot after reuse")
	}
	packets[0] = nil
	if b.GetAll()[0] != before[2] || b.CanResumeFrom(1) || !b.CanResumeFrom(2) {
		t.Fatal("wrong replay window or aliased slice")
	}
	if n, err := b.Ack(4); n != 2 || err != nil || b.items[2].Packet != nil || b.items[0].Packet != nil {
		t.Fatal("ack retained packet pointers", n, err)
	}
	b.Clear()
	for _, item := range b.items {
		if item.Packet != nil {
			t.Fatal("clear retained packet pointers")
		}
	}
	if b.Size() != 0 || b.CanResumeFrom(1) || b.Push(app(1)) != nil {
		t.Fatal("clear did not reset the buffer")
	}
}

func TestConcurrentHistorySnapshots(t *testing.T) {
	if cap(NewSendBuffer(0).items) != DefaultBufferSize {
		t.Fatal("wrong default buffer capacity")
	}
	b := NewSendBuffer(8)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 500 {
			seq := uint32(i + 1)
			if b.Push(app(seq)) != nil {
				t.Error("push", seq)
			}
			if _, err := b.Ack(seq); err != nil {
				t.Error(err)
			}
		}
	})
	for range 500 {
		for _, packet := range b.GetAll() {
			if packet == nil || packet.Seq == 0 {
				t.Fatal("invalid snapshot")
			}
		}
	}
	wg.Wait()
}
