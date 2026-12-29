package session

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func TestPacketCallbacksAndHeartbeat(t *testing.T) {
	conn := newPipe(2)
	s := start(t, conn)
	var sent, received int
	s.SetPacketHooks(func() { sent++ }, func() { received++ })
	s.OnMessage(func(id uint16, payload []byte) error {
		if id != 11 || len(payload) != 0 || received != 1 {
			t.Fatal(id, payload, received)
		}
		s.SetUserData("reply")
		return s.Send(12, []byte{0xff})
	})
	if err := s.HandlePacket(conn, codec.NewAppPacket(1, 0, 11, nil)); err != nil {
		t.Fatal(err)
	}
	if p := read(t, conn); p.Seq != 1 || p.Ack != 1 || p.MsgID != 12 || !bytes.Equal(p.Payload, []byte{0xff}) || s.GetUserData() != "reply" || s.sendBuffer.Size() != 1 {
		t.Fatal(p)
	}
	req, _ := proto.Marshal(&pb.HeartbeatReq{ClientTimeMs: 100})
	if err := s.HandlePacket(conn, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 1, req)); err != nil {
		t.Fatal(err)
	}
	p := read(t, conn)
	resp := new(pb.HeartbeatResp)
	if p.Type != pb.PacketType_PACKET_HEARTBEAT || p.Seq != 0 || p.Ack != 1 || proto.Unmarshal(p.Payload, resp) != nil || resp.ClientTimeMs != 100 || resp.ServerTimeMs == 0 {
		t.Fatal(p)
	}
	if sent != 1 || received != 1 || s.sendBuffer.Size() != 0 || s.sendSeq.Current() != 1 {
		t.Fatal("control frames counted as APP")
	}
	if err := s.HandlePacket(conn, codec.NewAckPacket(1)); err != nil || len(conn.out) != 0 {
		t.Fatal("unexpected ACK reply", err)
	}
}

func TestReceiveRawPayload(t *testing.T) {
	conn := newPipe(1)
	s := start(t, conn)
	s.maxPlain = 2
	var received int
	s.SetPacketHooks(nil, func() { received++ })
	var ids []uint16
	s.OnMessage(func(id uint16, payload []byte) error {
		if !bytes.Equal(payload, []byte{0xff, 0}) {
			t.Fatal("changed binary payload", payload)
		}
		ids = append(ids, id)
		return nil
	})
	if err := s.HandlePacket(conn, codec.NewAppPacket(1, 0, 0, make([]byte, 3))); !errors.Is(err, session.ErrTooLarge) || s.LastSeq() != 0 || received != 0 {
		t.Fatal("oversized APP advanced receive progress", err, s.LastSeq(), received)
	}
	for i, id := range []uint16{0, 65535} {
		if err := s.HandlePacket(conn, codec.NewAppPacket(uint32(i+1), 0, id, []byte{0xff, 0})); err != nil {
			t.Fatal(err)
		}
		if received != i+1 || len(ids) != i+1 || ids[i] != id {
			t.Fatal("wrong APP delivery", received, ids)
		}
	}
}

func TestInvalidPackets(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    *codec.Packet
	}{
		{"bad heartbeat protobuf", codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, []byte{0xff})},
		{"duplicate", codec.NewAppPacket(1, 0, 0, nil)},
		{"gap", codec.NewAppPacket(3, 0, 0, nil)},
		{"future ack", codec.NewAckPacket(1)},
		{"app with future ack", codec.NewAppPacket(2, 1, 0, nil)},
		{"wrong heartbeat", codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, 0, nil)},
		{"second auth", codec.NewSessionPacket(pb.SessionMsgId_SESSION_AUTH, nil)},
		{"second handshake", codec.NewHandshakePacket(pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newPipe(1)
			s := start(t, conn)
			if err := s.HandlePacket(conn, codec.NewAppPacket(1, 0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			s.OnMessage(func(uint16, []byte) error { t.Fatal("dispatched invalid message"); return nil })
			if err := s.HandlePacket(conn, tc.p); err == nil {
				t.Fatal("invalid packet accepted")
			}
		})
	}
}

func TestClientSession(t *testing.T) {
	conn := newPipe(2)
	hello := &pb.ServerHello{MaxPlainBytes: 2048, Compression: pb.CompressionType_COMPRESSION_LZ4, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000, ReconnectTimeoutMs: 300000}
	token := []byte{0, 0xff, 0x42}
	s, err := NewClientSession(conn, hello, &pb.SessionAuthAck{Success: true, SessionToken: token, UserData: []byte("welcome")})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	token[0] = 1
	returned := s.Token()
	returned[1] = 0
	if s.ID() != 0 || !bytes.Equal(s.Token(), []byte{0, 0xff, 0x42}) || string(s.AuthData().([]byte)) != "welcome" {
		t.Fatal("incorrect client session metadata")
	}
	if err := s.Send(65535, make([]byte, hello.MaxPlainBytes+1)); !errors.Is(err, session.ErrTooLarge) {
		t.Fatal(err)
	}
	if err := s.SendHeartbeat(); err != nil || read(t, conn).MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) {
		t.Fatal("missing heartbeat", err)
	}
	if err := s.Send(65535, make([]byte, hello.MaxPlainBytes)); err != nil {
		t.Fatal(err)
	}
	if p := read(t, conn); p.Seq != 1 || p.MsgID != 65535 || p.Flags != codec.FlagCompressed || len(p.Payload) != int(hello.MaxPlainBytes) {
		t.Fatal("missing compression or skipped sequence", p.Seq, p.Flags)
	}
	if err := s.HandlePacket(conn, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, 1, nil)); err != nil || s.sendBuffer.Size() != 0 {
		t.Fatal(err)
	}
	if err := s.Kickout(&pb.KickoutNotify{}); !errors.Is(err, session.ProtocolError) {
		t.Fatal(err)
	}
}

func TestClientRequiresTokenOnlyForResume(t *testing.T) {
	hello := &pb.ServerHello{MaxPlainBytes: 2048, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000, ReconnectTimeoutMs: 300000}
	ack := &pb.SessionAuthAck{Success: true}
	if s, err := NewClientSession(nil, hello, ack); s != nil || !errors.Is(err, session.ProtocolError) {
		t.Fatal("missing session token with resume enabled", err)
	}
	hello.ReconnectTimeoutMs = 0
	s, err := NewClientSession(nil, hello, ack)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.ID() != 0 || len(s.Token()) != 0 {
		t.Fatal("unexpected client session metadata")
	}
}
