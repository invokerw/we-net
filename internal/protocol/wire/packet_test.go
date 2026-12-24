package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/invokerw/we-net/session"
)

func sessionPackets() []Packet {
	id := session.ID{15: 1}
	token := [32]byte{31: 99}
	return []Packet{
		NewOpenPacket(), NewOpenOKPacket(id, token),
		NewResumePacket(id, token, 8, 7, 9), NewResumeOKPacket(2, 7, 6, 8),
		NewReadyPacket(1, 0), NewReadyOKPacket(1, 0),
		NewReadyPacket(2, 8), NewReadyOKPacket(2, 7),
		NewRejectPacket(session.Busy), NewClosePacket(session.Normal, 9),
		NewCloseOKPacket(9), NewCloseOKPacket(0),
		NewClosePacket(session.ReceiveQueueFull, 8), NewPingPacket(55, 9), NewPongPacket(55, 9),
	}
}

func TestPacketRoundTrip(t *testing.T) {
	packets := append(sessionPackets(), NewAppPacket(1, 0, Data, nil),
		NewAppPacket(1<<63+1, 1<<63+2, 0xabcd, []byte("hi")))
	for _, p := range packets {
		b, err := p.AppendTo([]byte{99})
		if err != nil || b[0] != 99 {
			t.Fatalf("msgID %x append: %v", p.MsgID, err)
		}
		record, err := p.Encode()
		if err != nil || !bytes.Equal(record, b[1:]) {
			t.Fatalf("msgID %x encode: %v", p.MsgID, err)
		}
		got, err := DecodePacket(record)
		if err != nil || !reflect.DeepEqual(p, got) {
			t.Fatalf("msgID %x round trip: %+v, %v", p.MsgID, got, err)
		}
	}
}

func TestAppMsgID(t *testing.T) {
	codec := mustCodec(t, DefaultMaxPlain, LZ4)
	// 业务消息编号可以和会话消息编号相同，也可以使用高字节。
	for _, id := range []uint16{Data, Open, Ready, Ping, CloseOK, 0xabcd, 0xffff} {
		for _, payload := range [][]byte{[]byte("hi"), bytes.Repeat([]byte{'a'}, 512)} {
			p, err := codec.NewDataPacket(42, 18, payload)
			if err != nil {
				t.Fatal(err)
			}
			p.MsgID = id
			b, err := p.Encode()
			if err != nil || b[0] != 1 || b[2] != byte(id>>8) || b[3] != byte(id) {
				t.Fatalf("msgID %x header: %x, %v", id, b, err)
			}
			got, err := decodeData(codec, b)
			if err != nil || got.Type != TypeApp || got.MsgID != id || !bytes.Equal(got.Payload, payload) {
				t.Fatalf("msgID %x returned %x/%x, %v", id, got.Type, got.MsgID, err)
			}
		}
	}
}

func TestSessionPacketsRejectMalformedRecords(t *testing.T) {
	for _, p := range sessionPackets() {
		b, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		bad := [][]byte{append(bytes.Clone(b), 1), b[:len(b)-1]}
		for _, i := range []int{0, 1, 2, 3, 4} {
			x := bytes.Clone(b)
			x[i] = 0xff
			bad = append(bad, x)
		}
		for _, x := range bad {
			got, err := DecodePacket(x)
			if !errors.Is(err, ErrInvalidFrame) || !reflect.DeepEqual(got, Packet{}) {
				t.Fatalf("msgID %x exposed invalid packet", p.MsgID)
			}
		}
	}
}

// 用固定字节核对 we-net/11 的包类型、消息编号、包体顺序和大端序。
func TestSessionVectors(t *testing.T) {
	id := session.ID{0: 1, 15: 2}
	token := [32]byte{0: 3, 31: 4}
	const (
		credentials = "01000000000000000000000000000002" +
			"0300000000000000000000000000000000000000000000000000000000000004"
		progress = "00000000000000070000000000000009"
	)
	for _, tc := range []struct {
		p   Packet
		hex string
	}{
		{NewOpenPacket(), "0200000100000000000000000000000000000000"},
		{NewOpenOKPacket(id, token), "02000002000000000000000000000000000000000000000000000001" + credentials},
		{NewResumePacket(id, token, 8, 7, 9), "0200000300000000000000000000000000000008" + credentials + progress},
		{NewResumeOKPacket(2, 8, 7, 9), "02000004000000000000000000000000000000080000000000000002" + progress},
		{NewReadyPacket(2, 8), "02000005000000000000000000000000000000080000000000000002"},
		{NewReadyOKPacket(2, 8), "02000006000000000000000000000000000000080000000000000002"},
		{NewRejectPacket(session.Busy), "02000007000000000000000000000000000000000005"},
		{NewClosePacket(session.Normal, 8), "02000008000000000000000000000000000000080007"},
		{NewPingPacket(0x0102030405060708, 8), "02000009000000000000000000000000000000080102030405060708"},
		{NewPongPacket(0x0102030405060708, 8), "0200000a000000000000000000000000000000080102030405060708"},
		{NewCloseOKPacket(8), "0200000b00000000000000000000000000000008"},
	} {
		b := vector(t, tc.hex)
		if got, err := tc.p.Encode(); err != nil || !bytes.Equal(got, b) {
			t.Fatalf("msgID %x encoded %x, want %x, err %v", tc.p.MsgID, got, b, err)
		}
		p, err := DecodePacket(b)
		if err != nil || !reflect.DeepEqual(p, tc.p) {
			t.Fatalf("msgID %x decode: %v", tc.p.MsgID, err)
		}
		if p.MsgID == OpenOK || p.MsgID == Resume {
			if gotID, gotToken := p.Credentials(); gotID != id || gotToken != token {
				t.Fatalf("msgID %x credentials mismatch", p.MsgID)
			}
		}
		if p.MsgID == Resume || p.MsgID == ResumeOK {
			if ack, tried := p.SendProgress(); p.Ack != 8 || ack != 7 || tried != 9 {
				t.Fatalf("msgID %x progress mismatch", p.MsgID)
			}
		}
		if (p.MsgID == Ping || p.MsgID == Pong) && p.PingID() != 0x0102030405060708 {
			t.Fatalf("msgID %x probe id mismatch", p.MsgID)
		}
		// 拒绝旧版凭据以及 v5 的 OPEN 和 OPEN_OK 字段。
		for _, suffix := range [][]byte{{0, 0}, {0, 1, 'x'}, {3, 0, 0, 32, 0}, {1, 0, 0, 32, 0, 0, 0, 0, 0}} {
			if _, err := DecodePacket(append(b, suffix...)); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("msgID %x accepted legacy suffix %x", p.MsgID, suffix)
			}
		}
	}
}

func TestPacketValidation(t *testing.T) {
	openAck := NewOpenOKPacket(session.ID{}, [32]byte{})
	openAck.Ack = 1
	badEpoch := NewOpenOKPacket(session.ID{}, [32]byte{})
	binary.BigEndian.PutUint64(badEpoch.Payload, 2)
	for _, bad := range []Packet{
		// 即使会话消息编号和包体合法，也要拒绝未定义的包类型。
		{Type: 0x03, MsgID: Open},
		{Type: 0x03, MsgID: Ping, Payload: make([]byte, 8)},
		{Type: TypeSession, MsgID: Data}, {Type: TypeSession, MsgID: 0x0100 | Ping, Payload: make([]byte, 8)},
		{Type: TypeSession, MsgID: 0x0100 | Open}, {Type: 0, MsgID: Open},
		NewRejectPacket(session.ReceiveQueueFull), NewRejectPacket(99), NewClosePacket(0, 0),
		{Type: TypeSession, MsgID: Open, Ack: 1}, {Type: TypeSession, MsgID: OpenOK}, openAck, badEpoch,
		NewResumePacket(session.ID{}, [32]byte{}, 0, 1, 0), NewResumeOKPacket(2, 0, 2, 1),
		NewReadyPacket(0, 0), NewReadyPacket(1, 1), NewResumeOKPacket(1, 0, 0, 0),
		{Type: 0xff}, {Type: TypeSession, MsgID: 0x14}, {Type: TypeSession, MsgID: 0x11, Ack: 9}, {Type: TypeSession, MsgID: 0x11, Flags: 2, Ack: 9},
		{Type: TypeApp}, {Type: TypeApp, Seq: 1, Flags: 2}, {Type: TypeApp, Seq: 1, Payload: make([]byte, MaxPlain+1)},
		{Type: TypeApp, Seq: 1, Flags: FlagCompressed, Payload: []byte{0, 0, 1}},
		{Type: TypeApp, Seq: 1, Flags: FlagCompressed, Payload: []byte{0xff, 0xff, 1}},
	} {
		prefix, err := bad.AppendTo([]byte{99})
		if !errors.Is(err, ErrInvalidFrame) || !bytes.Equal(prefix, []byte{99}) {
			t.Fatalf("invalid msgID %x appended", bad.MsgID)
		}
		b := make([]byte, HeaderSize)
		b[0], b[1] = byte(bad.Type), bad.Flags
		binary.BigEndian.PutUint16(b[2:4], bad.MsgID)
		binary.BigEndian.PutUint64(b[4:12], bad.Seq)
		binary.BigEndian.PutUint64(b[12:20], bad.Ack)
		if got, err := DecodePacket(append(b, bad.Payload...)); !errors.Is(err, ErrInvalidFrame) || !reflect.DeepEqual(got, Packet{}) {
			t.Fatalf("decoded invalid msgID %x", bad.MsgID)
		}
	}
}

func TestReadyConfirmsReplay(t *testing.T) {
	for _, p := range []Packet{NewReadyPacket(2, 42), NewReadyOKPacket(2, 42)} {
		b, err := p.Encode()
		if err != nil || len(b) != HeaderSize+8 || binary.BigEndian.Uint64(b[HeaderSize:]) != 2 {
			t.Fatal(p.MsgID, err, b)
		}
		if _, err = DecodePacket(binary.BigEndian.AppendUint64(b, 42)); err == nil {
			t.Fatal("accepted obsolete replay boundary")
		}
		binary.BigEndian.PutUint64(b[HeaderSize:], 1)
		if _, err = DecodePacket(b); err == nil {
			t.Fatal("accepted initial READY with nonzero ACK")
		}
		binary.BigEndian.PutUint16(b[2:4], 0x14)
		binary.BigEndian.PutUint64(b[HeaderSize:], 2)
		if _, err = DecodePacket(b); err == nil {
			t.Fatal("accepted retired completion frame")
		}
	}
}

func TestSessionFlagsMustBeZero(t *testing.T) {
	for _, p := range sessionPackets() {
		plain, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		for _, flags := range []byte{FlagCompressed, 0x02, 0x04, 0x06, 0x80} {
			p.Flags, plain[1] = flags, flags
			if _, err := p.Encode(); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("encoded %x with flags %x", p.MsgID, flags)
			}
			if _, err := DecodePacket(plain); !errors.Is(err, ErrInvalidFrame) {
				t.Fatalf("decoded %x with flags %x", p.MsgID, flags)
			}
		}
	}
}

func FuzzPacket(f *testing.F) {
	for _, p := range sessionPackets() {
		b, err := p.Encode()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add(vector(f, hiVector))
	f.Add(vector(f, lz4Vector))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := DecodePacket(b)
		if err != nil {
			if !reflect.DeepEqual(p, Packet{}) {
				t.Fatal("partial packet")
			}
			return
		}
		got, err := p.Encode()
		if err != nil || !bytes.Equal(got, b) {
			t.Fatal("packet encoding mismatch")
		}
	})
}
