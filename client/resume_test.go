package client

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func TestResumeResult(t *testing.T) {
	// 字段 1 表示成功，字段 2 表示拒绝。显式的 0 和空消息必须能区分。
	for _, tc := range []struct {
		name string
		wire []byte
		want uint32
		err  error
	}{
		{"zero", []byte{0x08, 0}, 0, nil},
		{"received", []byte{0x08, 42}, 42, nil},
		{"missing", nil, 0, session.ProtocolError},
		{"unspecified", []byte{0x10, 0}, 0, session.SessionGone},
		{"busy", []byte{0x10, 1}, 0, session.Busy},
		{"gone", []byte{0x10, 2}, 0, session.SessionGone},
		{"history", []byte{0x10, 3}, 0, session.CursorMismatch},
		{"shutdown", []byte{0x10, 4}, 0, session.Shutdown},
		{"unknown", []byte{0x10, 99}, 0, session.SessionGone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ack := new(pb.SessionResumeAck)
			if err := proto.Unmarshal(tc.wire, ack); err != nil {
				t.Fatal(err)
			}
			got, err := resumeResult(ack)
			if got != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("resumeResult = (%d, %v), want (%d, %v)", got, err, tc.want, tc.err)
			}
		})
	}
}
