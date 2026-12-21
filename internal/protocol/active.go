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
	engine                   *Engine
	link                     ActiveLink
	ctx                      context.Context // 仅控制本次绑定的读写和定时器
	cancel                   context.CancelFunc
	stopOnce                 sync.Once     // 读写和超时可同时触发断链，底层链路只关闭一次
	writer, timer, pongTaken chan struct{} // 分别通知写协程、定时器及等待应答槽位的读协程

	first                              wire.Control  // 服务端在其他帧之前写出的 READY_OK，客户端留空
	firstDeadline                      time.Time     // 沿用候选链路的握手截止时间
	advertised                         uint64        // 最近交给写协程通告的本端接收序号
	ackNow                             bool          // 下一轮写入时立即发送独立 ACK
	ackBy                              time.Time     // 延迟 ACK 的截止时间，其他帧捎带确认后清零
	sent, replayEnd                    uint64        // 本次绑定的发送进度（初值为对端接收游标）、本端补发截止序号
	epoch, peerReplayEnd               uint64        // 绑定代次、对端承诺的补发截止序号
	writingDone, localDone, peerDone   bool          // RESUME_DONE 正在写出、本端已写出、已收到对端通知
	pongPending, pingPending           bool          // 是否需要回复对端探测、是否需要主动探测
	pongID, pingID                     uint64        // 待回送的对端探测编号、本端最近一次探测编号
	pingAt                             time.Time     // 最近一次尚未收到匹配 PONG 的探测起始时间
	srtt                               time.Duration // 当前链路的平滑往返时间
	lastIn, lastOut, rtoStart, closeBy time.Time     // 最近收发时间、ACK 超时计时起点、关闭截止时间
	timeouts                           int           // 累计确认未推进期间连续超时的次数
}

// newActiveBinding 将下一条待发送消息的序号设为 peerRx+1，并从当前时刻开始计算链路空闲时间。
func newActiveBinding(e *Engine, link ActiveLink, peerRx, replayEnd uint64) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	return &activeBinding{
		engine: e, link: link, ctx: ctx, cancel: cancel,
		writer: make(chan struct{}, 1), timer: make(chan struct{}, 1),
		pongTaken:  make(chan struct{}, 1),
		advertised: e.rx.received,
		sent:       peerRx, replayEnd: replayEnd,
		lastIn: now, lastOut: now,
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
		if f.Control.Kind == wire.Ping {
			// 只有一个应答槽位，写协程取走应答后才能继续读取探测请求。
			select {
			case <-b.pongTaken:
			case <-b.ctx.Done():
				return
			}
		}
	}
}

// 每次写 DATA 都要组装一帧并生成密文。记录大小上限和进程内共享的写入名额
// 共同限制 I/O 阻塞时的内存占用。每个绑定另有独立的控制帧写入名额。
var dataWriteSlots = make(chan struct{}, 64)

// takeDataSlot 在持有会话锁时调用。控制帧可打断等待。
// 首次写出前需要再次确认当前绑定仍然有效。
func (b *activeBinding) takeDataSlot() bool {
	select {
	case dataWriteSlots <- struct{}{}:
		return true
	default:
	}
	e := b.engine
	e.mu.Unlock()
	select {
	case dataWriteSlots <- struct{}{}:
		e.mu.Lock()
		if e.active == b && e.state != session.StateClosed {
			return true
		}
		<-dataWriteSlots
		return false
	case <-b.writer:
	case <-b.ctx.Done():
	}
	e.mu.Lock()
	return false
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
			<-dataWriteSlots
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
			if job.control.Kind == wire.Close {
				// 部分有序链路会在本地缓存待写记录。为让最后一条记录发出，
				// 等到对端返回 EOF 或原定关闭期限到达后再退出。
				<-b.ctx.Done()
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
