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
	engine   *Engine
	link     ActiveLink
	ctx      context.Context // 仅控制本次绑定的读写和定时器
	cancel   context.CancelFunc
	stopOnce sync.Once     // 读写和超时可同时触发断链，底层链路只关闭一次
	writer   chan struct{} // 通知写协程检查待发帧
	pong     chan uint64   // 交给写协程回显的 PING 编号

	first                            wire.Control // 服务端在其他帧之前写出的 READY_OK，客户端留空
	firstDeadline                    time.Time    // 沿用候选链路的握手截止时间
	sent, replayEnd                  uint64       // 本次绑定的发送进度（初值为对端接收游标）、本端补发截止序号
	epoch, peerReplayEnd             uint64       // 绑定代次、对端承诺的补发截止序号
	writingDone, localDone, peerDone bool         // RESUME_DONE 正在写出、本端已写出、已收到对端通知

	closeSent   bool           // 写协程已选取 CLOSE，之后只能回复对端的 CLOSE
	peerClose   session.Reason // 收到的 CLOSE 原因，非零时需要回复 CLOSE_OK
	pingPending bool           // 定时心跳待发送
	pingID      uint64         // 本端最近一次探测编号
	pingAt      time.Time      // 最近一次尚未收到匹配 PONG 的探测起始时间
	srtt        time.Duration  // 当前链路的平滑往返时间
	unbindAt    time.Time      // 有效入站帧延长失联期限，关闭后改为 CLOSE 交换期限
}

// newActiveBinding 将下一条待发送消息的序号设为 peerRx+1，并从当前时刻开始计算链路空闲时间。
func newActiveBinding(e *Engine, link ActiveLink, peerRx, replayEnd uint64) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	return &activeBinding{
		engine: e, link: link, ctx: ctx, cancel: cancel,
		writer: make(chan struct{}, 1), pong: make(chan uint64, 1),
		sent: peerRx, replayEnd: replayEnd,
		unbindAt: time.Now().Add(idleTimeout),
	}
}

// wake 合并重复的唤醒信号，避免持有会话锁时阻塞在通知通道上。
func wake(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (b *activeBinding) stop() {
	b.stopOnce.Do(func() {
		b.cancel()
		b.link.Close()
	})
}

// run 等待读、写和定时器三个循环全部结束，最后一个退出的绑定负责通知 End。
func (b *activeBinding) run() {
	var loops sync.WaitGroup
	loops.Go(b.readLoop)
	loops.Go(b.timerLoop)
	b.writeLoop()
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

// writeLoop 串行写出握手应答、控制帧和 DATA。实际 I/O 在会话锁外执行，
// 写入结束后再检查绑定是否仍有效，避免旧链路的结果影响新链路。
func (b *activeBinding) writeLoop() {
	e := b.engine
	if b.first.Kind != 0 {
		ctx, cancel := context.WithDeadline(b.ctx, b.firstDeadline)
		err := b.link.WriteControl(ctx, b.first)
		cancel()
		if err != nil {
			e.disconnect(b, err)
			return
		}
	}
	for {
		job, active := e.nextWrite(b)
		if !active {
			return
		}
		switch {
		case job.prepare:
			e.prepare(b, job)
		case job.item != nil:
			err := b.link.WriteData(b.ctx, job.item.body, job.item.seq, job.ack)
			e.finishWrite(b, job, err)
			if err != nil {
				e.disconnect(b, err)
				return
			}
		case job.control.Kind != 0:
			err := b.link.WriteControl(b.ctx, job.control)
			if err != nil {
				e.disconnect(b, err)
				return
			}
			if job.control.Kind == wire.CloseOK {
				// KCP 可能仍在缓存应答。读协程和定时器继续等待对端应答、EOF 或关闭期限。
				return
			}
			if job.control.Kind == wire.ResumeDone {
				e.mu.Lock()
				if e.active == b {
					b.writingDone, b.localDone = false, true
					e.completeResume(b)
				}
				e.mu.Unlock()
			}
		default:
			select {
			case <-b.writer:
			case <-b.ctx.Done():
				return
			}
		}
	}
}
