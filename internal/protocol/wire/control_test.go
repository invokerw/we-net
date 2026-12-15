package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/invokerw/we-net/session"
)

func controls() []Control {
	id := session.ID{15: 1}
	token := [32]byte{31: 99}
	return []Control{
		{Kind: Open, Mask: AllowNone | AllowLZ4, MaxPlain: 61440},
		{Kind: OpenOK, Epoch: 1, SID: id, Token: token, Compression: LZ4, MaxPlain: 8192, GraceMS: 120000},
		{Kind: Resume, Ack: 8, TxAck: 7, TxTried: 9, SID: id, Token: token}, {Kind: ResumeOK, Ack: 7, Epoch: 2, TxAck: 6, TxTried: 8},
		{Kind: Ready, Epoch: 1}, {Kind: ReadyOK, Epoch: 1},
		{Kind: Ready, Ack: 8, Epoch: 2, ReplayEnd: 10}, {Kind: ReadyOK, Ack: 7, Epoch: 2, ReplayEnd: 9},
		{Kind: ResumeDone, Ack: 10, Epoch: 2}, {Kind: Reject, Reason: session.Busy}, {Kind: Close, Ack: 9, Reason: session.Normal},
		{Kind: ACK, Ack: 9}, {Kind: ACK, Ack: 8, Flags: Gap}, {Kind: ACK, Ack: 8, Flags: Paused}, {Kind: Ping, Ack: 9, PingID: 55}, {Kind: Pong, Ack: 9, PingID: 55},
	}
}

func TestControlFrames(t *testing.T) {
	for _, f := range controls() {
		b, err := f.AppendFrame([]byte{99})
		if err != nil {
			t.Fatal(err)
		}
		if b[0] != 99 {
			t.Fatal("lost prefix")
		}
		b = b[1:]
		g, err := DecodeControl(b)
		if err != nil || !reflect.DeepEqual(f, g) {
			t.Fatalf("kind %x round trip: %v", f.Kind, err)
		}
		bad := [][]byte{append(bytes.Clone(b), 1), b[:len(b)-1]}
		for _, i := range []int{0, 1, 2} {
			x := bytes.Clone(b)
			x[i] = 0xff
			bad = append(bad, x)
		}
		for _, x := range bad {
			g, err := DecodeControl(x)
			if !errors.Is(err, ErrInvalidFrame) || !reflect.DeepEqual(g, Control{}) {
				t.Fatalf("kind %x exposed invalid frame", f.Kind)
			}
		}
	}
}

func TestV5CandidateLengths(t *testing.T) {
	frames := controls()
	for _, tc := range []struct {
		candidate Control
		size      int
	}{{frames[0], 23}, {frames[2], 82}} {
		b, err := tc.candidate.AppendFrame(nil)
		if err != nil || len(b) != tc.size {
			t.Fatalf("kind %x length %d, err %v", tc.candidate.Kind, len(b), err)
		}
		// Even an empty v4 credential adds two bytes to a candidate.
		for _, suffix := range [][]byte{{0, 0}, {0, 1, 'x'}} {
			if _, err := DecodeControl(append(b, suffix...)); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("kind %x accepted v4 suffix %x", tc.candidate.Kind, suffix)
			}
		}
	}
}

func TestControlFieldValidation(t *testing.T) {
	open, ok := controls()[0], controls()[1]
	for _, bad := range []Control{{Kind: ACK, Flags: Gap | Paused}, {Kind: Open, Mask: AllowNone, MaxPlain: MaxPlain + 1}, {Kind: Open, Ack: 1, Mask: AllowNone, MaxPlain: 1}, {Kind: OpenOK, Epoch: 1, MaxPlain: 1, Compression: 2}, {Kind: Resume, TxAck: 1}, {Kind: Ready}, {Kind: Reject, Reason: 99}, {Kind: Kind(0xff)}} {
		if _, err := bad.AppendFrame(nil); err == nil {
			t.Fatalf("invalid control kind %x accepted", bad.Kind)
		}
	}
	open.Mask = AllowNone
	if _, err := NegotiatedData(open, ok, true); err == nil {
		t.Fatal("accepted unoffered algorithm")
	}
	if got, err := SelectCompression(AllowNone|AllowLZ4, AllowNone); err != nil || got != None {
		t.Fatal("missing none fallback")
	}
	if _, err := SelectCompression(AllowNone|0x80, AllowNone); err == nil {
		t.Fatal("accepted unknown compression bit")
	}
	if _, err := SelectCompression(AllowLZ4, AllowLZ4); err == nil {
		t.Fatal("accepted missing mandatory none")
	}
}

func TestReplayControlLayout(t *testing.T) {
	for _, kind := range []Kind{Ready, ReadyOK} {
		b, err := (Control{Kind: kind, Epoch: 2, ReplayEnd: 42}).AppendFrame(nil)
		if err != nil || len(b) != headerSize+16 || binary.BigEndian.Uint64(b[headerSize+8:]) != 42 {
			t.Fatal(kind, err, b)
		}
		if _, err = DecodeControl(b[:headerSize+8]); err == nil {
			t.Fatal("accepted resume without a replay boundary")
		}
		binary.BigEndian.PutUint64(b[headerSize:], 1)
		if _, err = DecodeControl(b); err == nil {
			t.Fatal("accepted initial READY with replay boundary")
		}
	}
	for _, c := range []Control{{Kind: Ready, Epoch: 1, ReplayEnd: 1}, {Kind: ResumeDone}, {Kind: ResumeDone, Epoch: 1}, {Kind: ResumeOK, Epoch: 1}} {
		if _, err := c.AppendFrame(nil); err == nil {
			t.Fatal("invalid resume control accepted", c.Kind)
		}
	}
}

func TestReadyFlowFlags(t *testing.T) {
	for _, kind := range []Kind{Ready, ReadyOK} {
		for _, c := range []Control{
			{Kind: kind, Epoch: 1},
			{Kind: kind, Epoch: 2, Ack: 7, ReplayEnd: 12},
		} {
			plain, err := c.AppendFrame(nil)
			if err != nil {
				t.Fatal(err)
			}
			c.Flags = Paused
			paused, err := c.AppendFrame(nil)
			plain[1] = Paused
			if err != nil || !bytes.Equal(plain, paused) {
				t.Fatalf("paused %x changed the wire layout: %x, %v", kind, paused, err)
			}
			if got, err := DecodeControl(paused); err != nil || !reflect.DeepEqual(got, c) {
				t.Fatalf("paused %x round trip: %+v, %v", kind, got, err)
			}
			for _, flags := range []byte{compressed, Gap, Paused | Gap, 0x80} {
				c.Flags, paused[1] = flags, flags
				if _, err := c.AppendFrame(nil); !errors.Is(err, ErrInvalidFrame) {
					t.Fatalf("encoded %x with flags %x", kind, flags)
				}
				if _, err := DecodeControl(paused); !errors.Is(err, ErrInvalidFrame) {
					t.Fatalf("decoded %x with flags %x", kind, flags)
				}
			}
		}
	}
}

func FuzzControl(f *testing.F) {
	for _, c := range controls() {
		b, err := c.AppendFrame(nil)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := DecodeControl(b)
		if err != nil {
			if !reflect.DeepEqual(c, Control{}) {
				t.Fatal("partial control")
			}
			return
		}
		got, err := c.AppendFrame(nil)
		if err != nil || !bytes.Equal(got, b) {
			t.Fatal("control encoding mismatch")
		}
	})
}
