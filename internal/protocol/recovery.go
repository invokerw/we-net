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
func (e *Engine) validResume(peer Cursors) bool {
	return max(e.ack, e.tx.floor) <= peer.Rx && peer.Rx <= e.tried &&
		peer.TxAck <= e.rx.received && peer.TxTried >= max(e.rx.received, e.rx.replayEnd)
}

// detach 保留双方的收发进度，并唤醒在旧链路上等待发送空位的调用方。
func (e *Engine) detach(cause error) {
	e.transition(session.StateDetached, cause)
	e.sendChanged.wake()
}

// PreparedBinding 由本次握手独占。预留后即使环形历史滚动，补发消息仍由
// 此处的只读引用保留。握手成功时交给 Commit，失败时直接丢弃。
type PreparedBinding struct {
	engine         *Engine
	epoch, peerEnd uint64
	sent           uint64 // 本轮已尝试补发到的序号，由 Engine.mu 保护
	replay         []*sendEntry
	Local          Cursors // 本端待发送的握手游标
}

// Reserve 在同一把锁下校验游标、隔离旧链路并保留本轮补发引用。
// 服务端在回复 OPEN_OK 或 RESUME_OK 前调用，客户端在收到对应应答后调用。
func (e *Engine) Reserve(epoch uint64, peer Cursors) (*PreparedBinding, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return nil, e.reason
	}
	if e.drainReason == session.Shutdown {
		return nil, session.Shutdown
	}
	if epoch <= e.epoch || (epoch == 1) != (e.state == session.StateOpening) {
		return nil, session.ProtocolError
	}
	if !e.validResume(peer) {
		return nil, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
		if e.state == session.StateClosed {
			// 解绑可能使已经排空的会话完成关闭，不再预留新绑定。
			return nil, session.SessionGone
		}
	}
	e.epoch = epoch
	p := &PreparedBinding{engine: e, epoch: epoch, sent: peer.Rx, peerEnd: peer.TxTried, Local: e.cursors()}
	if peer.Rx < e.tried {
		p.replay = make([]*sendEntry, e.tried-peer.Rx)
		for i := range p.replay {
			p.replay[i] = e.tx.lookup(peer.Rx + uint64(i) + 1)
		}
	}
	return p, nil
}

// check 在会话锁内阻止过期的握手继续提交数据或接管链路。
func (p *PreparedBinding) check() error {
	e := p.engine
	if e.state == session.StateClosed {
		return e.reason
	}
	if p.epoch != e.epoch || e.active != nil || (p.epoch == 1 && e.state != session.StateOpening) {
		return session.ProtocolError
	}
	return nil
}

// 补发必须双向完成，且排队等待首次写出的消息仍在历史中。
func (p *PreparedBinding) checkReady() error {
	if err := p.check(); err != nil {
		return err
	}
	e := p.engine
	if len(p.replay) != 0 || e.rx.received != p.peerEnd {
		return session.ProtocolError
	}
	if e.tx.floor > e.tried {
		return session.CursorMismatch
	}
	return nil
}

// CheckReady 在发送 READY 或 READY_OK 前检查会话和待首发区间。
func (p *PreparedBinding) CheckReady() error {
	p.engine.mu.Lock()
	defer p.engine.mu.Unlock()
	return p.checkReady()
}

// Commit 在 READY 交换成功后采纳最终确认，只将待首发消息交给活动链路。
func (e *Engine) Commit(link ActiveLink, p *PreparedBinding) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if link == nil {
		return errors.New("protocol: nil active link")
	}
	if p == nil || p.engine != e {
		return session.ProtocolError
	}
	if err := p.checkReady(); err != nil {
		return err
	}
	p.epoch = 0 // 已消费的预留在本次链路断开后也不能重复提交。
	e.acknowledge(e.tried)
	b := newActiveBinding(e, link)
	e.active = b
	e.running++
	b.queueRange(e.tried, e.tx.last)
	e.transition(session.StateActive, nil)
	go b.run()
	return nil
}
