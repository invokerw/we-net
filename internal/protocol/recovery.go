package protocol

import (
	"errors"
	"net"

	"github.com/invokerw/we-net/session"
)

// Cursors 是链路绑定握手使用的双向游标快照，各字段取自同一时刻。
// TxLast、TxTried、TxAck 分别是本端已入队、已尝试写出、已获确认的最大序号。
// Rx 是本端已连续接收入队的最大序号，恢复时对端从 Rx+1 开始补发。
type Cursors struct{ TxLast, TxTried, TxAck, Rx uint64 }

// Cursors 在同一把锁下读取收发进度，避免握手时混用不同时刻的游标。
func (e *Engine) Cursors() Cursors {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cursors()
}

func (e *Engine) cursors() Cursors {
	return Cursors{e.tx.last, e.tried, e.ack, e.rx.received}
}

// 对端接收游标不能回退或超前，发送历史还须覆盖游标之后的全部消息。
// 补发中断后，对端仍须保证能补发到上次提交的截止序号。
func (e *Engine) validResume(peer Cursors) bool {
	return max(e.ack, e.tx.floor) <= peer.Rx && peer.Rx <= e.tried &&
		peer.TxAck <= e.rx.received && peer.TxTried >= max(e.rx.received, e.committedPeerTried)
}

// Reserve 供服务端在回复 RESUME_OK 前校验双向游标并隔离旧链路。
// 候选连接由注册表独占。等待 READY 时引擎保持离线，首次写出进度不变。
func (e *Engine) Reserve(peer Cursors) (Cursors, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return Cursors{}, e.reason
	}
	if e.drainReason == session.Shutdown {
		return Cursors{}, session.Shutdown
	}
	if !e.validResume(peer) {
		return Cursors{}, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
		if e.state == session.StateClosed {
			// 解绑可能使已经排空的会话完成关闭，不再预留新绑定。
			return Cursors{}, session.SessionGone
		}
	}
	e.replayPending = true
	return e.cursors(), nil
}

// detach 保留双方的收发进度，并唤醒在旧链路上等待发送空位的调用方。
func (e *Engine) detach(cause error) {
	e.transition(session.StateDetached, cause)
	e.sendChanged.wake()
}

// PreparedBinding 由本次握手持有。写出 READY 或 READY_OK 期间，新消息可以覆盖
// 环形历史，已经选定的补发消息仍由此处的只读引用保留。握手失败时直接丢弃。
type PreparedBinding struct {
	engine                 *Engine
	epoch, peerRx, peerEnd uint64
	replay                 []*sendEntry
	Local                  Cursors // 本端待发送的握手游标
}

// Prepare 在发送本端最后一帧握手消息前校验游标，并保存本轮补发引用。
// 服务端等待 READY 期间历史可能已经滚动，此处需要再次校验。
func (e *Engine) Prepare(epoch uint64, peer Cursors) (*PreparedBinding, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return nil, e.reason
	}
	if e.active != nil {
		return nil, session.Busy
	}
	if epoch == 0 || (epoch == 1) != (e.state == session.StateOpening) {
		return nil, session.ProtocolError
	}
	if !e.validResume(peer) {
		return nil, session.CursorMismatch
	}
	p := &PreparedBinding{engine: e, epoch: epoch, peerRx: peer.Rx, peerEnd: peer.TxTried, Local: e.cursors()}
	if epoch > 1 {
		e.replayPending = true
		p.replay = make([]*sendEntry, e.tried-peer.Rx)
		for i := range p.replay {
			p.replay[i] = e.tx.lookup(peer.Rx + uint64(i) + 1)
		}
	}
	return p, nil
}

// Commit 在握手完成后接管链路。提交时才采纳对端游标、发布事件并启动收发。
func (e *Engine) Commit(link ActiveLink, p *PreparedBinding) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return e.reason
	}
	if e.active != nil {
		return session.Busy
	}
	if link == nil {
		return errors.New("protocol: nil active link")
	}
	if p == nil || p.engine != e || (p.epoch == 1 && e.state != session.StateOpening) {
		return session.ProtocolError
	}
	// 首次绑定从序号 1 开始写出，准备期间入队的消息必须全部还在历史中。
	if p.epoch == 1 && e.tx.floor != 0 {
		return session.CursorMismatch
	}
	p.engine = nil
	e.acknowledge(p.peerRx)
	b := newActiveBinding(e, link, p.peerRx, p.epoch)
	e.active = b
	e.running++
	if p.epoch > 1 {
		e.committedPeerTried = p.peerEnd
		b.queueReplay(p.replay)
		e.transition(session.StateRecovering, nil)
		e.sendChanged.wake()
	} else {
		b.queueRange(p.peerRx, e.tx.last)
		e.transition(session.StateActive, nil)
	}
	go b.run()
	return nil
}
