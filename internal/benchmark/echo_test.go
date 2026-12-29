package benchmark

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"go.uber.org/goleak"
)

// 在所有连接完成预热后取消，覆盖正在等待读写的服务端和客户端。
type cancelOnStart struct{ cancel context.CancelFunc }

func (t cancelOnStart) ResetTimer() { t.cancel() }
func (t cancelOnStart) StopTimer()  {}

func TestCancelAfterWarmup(t *testing.T) {
	// kcp-go 的发送协程由进程共享。
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent(), goleak.IgnoreAnyFunction("github.com/xtaci/kcp-go/v5.sendWorker"))
	for _, layer := range []string{LayerTransport, LayerWeNet} {
		for _, scheme := range []string{"tcp", "ws", "kcp"} {
			t.Run(layer+"/"+scheme, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cfg := Config{Layer: layer, Transport: scheme, Size: 64, Conns: 3, Requests: 10, Warmup: 2}
				if _, err := Run(ctx, cfg, cancelOnStart{cancel}); !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v, want cancellation", err)
				}
			})
		}
	}
}

func TestCheckedEchoRejectsCorruptReply(t *testing.T) {
	_, fail := context.WithCancelCause(t.Context())
	defer fail(nil)
	for _, position := range []int{0, 15} {
		echo := checkedEcho(func(data []byte) ([]byte, error) {
			reply := bytes.Clone(data)
			reply[position] ^= 1
			return reply, nil
		}, fail, 16, 0)
		if err := echo(123); err == nil {
			t.Errorf("corruption at byte %d was missed", position)
		}
	}
}
