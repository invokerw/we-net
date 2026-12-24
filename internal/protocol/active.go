package protocol

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 以下可变的协议字段均由 Engine.mu 保护。每次激活都使用新的绑定指针，
// 即使旧链路的操作在关闭后才完成，也不会影响新绑定。
type activeBinding struct {
	engine  *Engine
	link    ActiveLink
	ctx     context.Context // 仅控制本次绑定的读写和定时器
	cancel  context.CancelFunc
	writeCh chan outbound // 单写者，绑定失效时整条队列随之废弃

	queueOnlyBytes uint64 // 已被历史覆盖、仍等待本链路写出的载荷字节数
	pongs          int    // 已排队、尚未开始写出的 PONG 数
	closeSent      bool   // CLOSE 开始写出后才接受 CLOSE_OK
	peerClose      session.Reason

	probe    heartbeat
	timer    *time.Timer
	unbindAt time.Time // 失联或关闭期限
}

func newActiveBinding(e *Engine, link ActiveLink) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	// 首发和 PONG 各至多 sendLimit 条，另为 PING、CLOSE、CLOSE_OK 各留一个位置。
	return &activeBinding{
		engine: e, link: link, ctx: ctx, cancel: cancel,
		writeCh:  make(chan outbound, 2*e.sendLimit+3),
		timer:    time.NewTimer(0), // 恢复时可能已有排空请求
		unbindAt: time.Now().Add(idleTimeout),
	}
}

func (b *activeBinding) stop() {
	b.cancel()
	b.link.Close()
}

// run 等待读、写和定时器三个循环全部结束，最后一个退出的绑定负责通知 End。
func (b *activeBinding) run() {
	var loops sync.WaitGroup
	loops.Go(b.readLoop)
	loops.Go(b.writeLoop)
	b.timerLoop()
	loops.Wait()
	e := b.engine
	e.mu.Lock()
	e.running--
	if e.running == 0 {
		e.idle.wake()
	}
	e.mu.Unlock()
}

// readLoop 按序读取并提交帧。无效协议帧会终止当前会话，其他读取错误只触发断链处理。
func (b *activeBinding) readLoop() {
	e := b.engine
	for {
		f, err := b.link.ReadActive(b.ctx, e.codec)
		if err != nil {
			if errors.Is(err, wire.ErrInvalidFrame) {
				e.mu.Lock()
				if e.active == b {
					e.terminate(session.ProtocolError)
				}
				e.mu.Unlock()
			} else {
				e.disconnect(b, err)
			}
			return
		}
		if !e.acceptFrame(b, f) {
			return
		}
	}
}

// writeLoop 按入队顺序串行写出所有帧。CLOSE_OK 写完后仍由读协程或定时器结束绑定。
func (b *activeBinding) writeLoop() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg := <-b.writeCh:
			if err := b.writeFrame(msg); err != nil {
				b.engine.disconnect(b, err)
				return
			}
		}
	}
}
