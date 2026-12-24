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
		{Kind: Open},
		{Kind: OpenOK, Epoch: 1, SID: id, Token: token},
		{Kind: Resume, Ack: 8, TxAck: 7, TxTried: 9, SID: id, Token: token}, {Kind: ResumeOK, Ack: 7, Epoch: 2, TxAck: 6, TxTried: 8},
		{Kind: Ready, Epoch: 1}, {Kind: ReadyOK, Epoch: 1},
		{Kind: Ready, Ack: 8, Epoch: 2}, {Kind: ReadyOK, Ack: 7, Epoch: 2},
		{Kind: Reject, Reason: session.Busy}, {Kind: Close, Ack: 9, Reason: session.Normal},
		{Kind: CloseOK, Ack: 9}, {Kind: CloseOK},
		{Kind: Close, Ack: 8, Reason: session.ReceiveQueueFull}, {Kind: Ping, Ack: 9, PingID: 55}, {Kind: Pong, Ack: 9, PingID: 55},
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

func TestV7CandidateLengths(t *testing.T) {
	frames := controls()
	for _, tc := range []struct {
		candidate Control
		size      int
	}{{frames[0], 18}, {frames[1], 74}, {frames[2], 82}} {
		b, err := tc.candidate.AppendFrame(nil)
		if err != nil || len(b) != tc.size {
			t.Fatalf("kind %x length %d, err %v", tc.candidate.Kind, len(b), err)
		}
		// 拒绝旧版凭据以及 v5 的 OPEN 和 OPEN_OK 字段。
		for _, suffix := range [][]byte{{0, 0}, {0, 1, 'x'}, {3, 0, 0, 32, 0}, {1, 0, 0, 32, 0, 0, 0, 0, 0}} {
			if _, err := DecodeControl(append(b, suffix...)); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("kind %x accepted legacy suffix %x", tc.candidate.Kind, suffix)
			}
		}
	}
}

func TestControlFieldValidation(t *testing.T) {
	for _, bad := range []Control{{Kind: Reject, Reason: session.ReceiveQueueFull}, {Kind: Open, Ack: 1}, {Kind: OpenOK, Epoch: 1, Ack: 1}, {Kind: OpenOK}, {Kind: OpenOK, Epoch: 2}, {Kind: Resume, TxAck: 1}, {Kind: Ready}, {Kind: Reject, Reason: 99}, {Kind: Kind(0xff)}} {
		if _, err := bad.AppendFrame(nil); err == nil {
			t.Fatalf("invalid control kind %x accepted", bad.Kind)
		}
	}

}

func TestReadyConfirmsReplay(t *testing.T) {
	for _, kind := range []Kind{Ready, ReadyOK} {
		b, err := (Control{Kind: kind, Epoch: 2, Ack: 42}).AppendFrame(nil)
		if err != nil || len(b) != headerSize+8 || binary.BigEndian.Uint64(b[headerSize:]) != 2 {
			t.Fatal(kind, err, b)
		}
		if _, err = DecodeControl(binary.BigEndian.AppendUint64(b, 42)); err == nil {
			t.Fatal("accepted obsolete replay boundary")
		}
		binary.BigEndian.PutUint64(b[headerSize:], 1)
		if _, err = DecodeControl(b); err == nil {
			t.Fatal("accepted initial READY with nonzero ACK")
		}
		b[0] = 0x14
		binary.BigEndian.PutUint64(b[headerSize:], 2)
		if _, err = DecodeControl(b); err == nil {
			t.Fatal("accepted retired completion frame")
		}
	}
	for _, c := range []Control{{Kind: Ready, Epoch: 1, Ack: 1}, {Kind: 0x14, Epoch: 2}, {Kind: ResumeOK, Epoch: 1}} {
		if _, err := c.AppendFrame(nil); err == nil {
			t.Fatal("invalid resume control accepted", c.Kind)
		}
	}
}

func TestRejectStandaloneACK(t *testing.T) {
	for _, flags := range []byte{0, 0x02} {
		c := Control{Kind: 0x11, Flags: flags, Ack: 9}
		if _, err := c.AppendFrame(nil); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("encoded retired frame with flags %x", flags)
		}
		frame := appendHeader(nil, 0x11, flags, 0, 9)
		if got, err := DecodeControl(frame); !errors.Is(err, ErrInvalidFrame) || got != (Control{}) {
			t.Fatalf("decoded retired frame with flags %x: %+v, %v", flags, got, err)
		}
	}
}

func TestControlFlagsMustBeZero(t *testing.T) {
	for _, c := range controls() {
		plain, err := c.AppendFrame(nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, flags := range []byte{compressed, 0x02, 0x04, 0x06, 0x80} {
			c.Flags, plain[1] = flags, flags
			if _, err := c.AppendFrame(nil); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("encoded %x with flags %x", c.Kind, flags)
			}
			if _, err := DecodeControl(plain); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("decoded %x with flags %x", c.Kind, flags)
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
