package protocol

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// tapLink 让测试能观察校验通过的完整帧，并能在对端收到 DATA 后让写调用继续阻塞。
// 所有定时器测试都使用虚拟时钟。
type tapLink struct {
	in   chan ActiveFrame
	out  chan sentFrame
	done chan struct{}
	gate chan struct{}
	once sync.Once
}
type sentFrame struct {
	wire.Control
	seq  uint64
	body wire.DataBody
}

func newTap() *tapLink {
	return &tapLink{in: make(chan ActiveFrame, 128), out: make(chan sentFrame, 128), done: make(chan struct{})}
}
func (p *tapLink) ReadActive(ctx context.Context, _ *wire.DataCodec) (ActiveFrame, error) {
	select {
	case f := <-p.in:
		return f, nil
	case <-ctx.Done():
		return ActiveFrame{}, ctx.Err()
	case <-p.done:
		return ActiveFrame{}, io.EOF
	}
}
func (p *tapLink) readReplay(ctx context.Context, c *wire.DataCodec) (wire.Received, uint64, error) {
	f, err := p.ReadActive(ctx, c)
	if err == nil && f.Control.Kind != wire.Data {
		err = wire.ErrInvalidFrame
	}
	return f.Message, f.Control.Ack, err
}
func (p *tapLink) WriteData(ctx context.Context, body wire.DataBody, seq, ack uint64) error {
	select {
	case p.out <- sentFrame{Control: wire.Control{Kind: wire.Data, Ack: ack}, seq: seq, body: body}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if p.gate != nil {
		select {
		case <-p.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (p *tapLink) WriteControl(ctx context.Context, f wire.Control) error {
	select {
	case p.out <- sentFrame{Control: f}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (p *tapLink) Close() error          { p.once.Do(func() { close(p.done) }); return nil }
func (p *tapLink) inject(f wire.Control) { p.in <- ActiveFrame{Control: f}; synctest.Wait() }

// 模拟 PONG 捎带的累计确认，不匹配当前探测编号，不影响 RTT。
func (p *tapLink) pong(ack uint64) {
	p.inject(wire.Control{Kind: wire.Pong, Ack: ack})
}

func (p *tapLink) replyToPing(t *testing.T, rx, ack uint64) {
	t.Helper()
	ping := p.want(t, wire.Ping, 0, rx, 0)
	p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID, Ack: ack})
}

func (p *tapLink) replyToClose(t *testing.T, reason session.Reason, rx, ack uint64) {
	t.Helper()
	if f := p.want(t, wire.Close, 0, rx, 0); f.Reason != reason {
		t.Fatalf("CLOSE reason = %v, want %v", f.Reason, reason)
	}
	p.inject(wire.Control{Kind: wire.CloseOK, Ack: ack})
}

// 从心跳周期起点推进虚拟时钟。对端正常回 PONG，但不推进 ACK。
func (p *tapLink) keepAlive(t *testing.T, d time.Duration, rx uint64) {
	t.Helper()
	for d >= probeInterval {
		time.Sleep(probeInterval)
		p.replyToPing(t, rx, 0)
		d -= probeInterval
	}
	time.Sleep(d)
	p.quiet(t)
}

func (p *tapLink) data(seq uint64, payload []byte) {
	p.in <- ActiveFrame{Control: wire.Control{Kind: wire.Data}, Message: wire.Received{Seq: seq, Payload: payload}}
	synctest.Wait()
}
func (p *tapLink) want(t *testing.T, kind wire.Kind, seq, ack uint64, flags byte) sentFrame {
	t.Helper()
	synctest.Wait()
	select {
	case f := <-p.out:
		if f.Kind != kind || f.seq != seq || f.Ack != ack || f.Flags != flags {
			t.Fatalf("got kind=%x seq=%d ack=%d flags=%d, want %x/%d/%d/%d", f.Kind, f.seq, f.Ack, f.Flags, kind, seq, ack, flags)
		}
		return f
	default:
		t.Fatalf("missing kind=%x seq=%d ack=%d flags=%d", kind, seq, ack, flags)
		return sentFrame{}
	}
}
func (p *tapLink) quiet(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case f := <-p.out:
		t.Fatalf("unexpected output kind=%x seq=%d ack=%d", f.Kind, f.seq, f.Ack)
	default:
	}
}
func testEngine(t testing.TB, l session.Limits, compression wire.Compression) *Engine {
	t.Helper()
	c, err := wire.NewDataCodec(wire.DefaultMaxPlain, compression)
	if err != nil {
		t.Fatal(err)
	}
	e, err := NewEngine(session.ID{1}, l, c)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

type testLink interface {
	ActiveLink
	replayLink
}

func openTestLink(t testing.TB, e *Engine, link ActiveLink) {
	t.Helper()
	if err := e.CommitOpen(link); err != nil {
		t.Fatal(err)
	}
}

func resumeTestLink(t testing.TB, e *Engine, link testLink, epoch uint64, peer Cursors) {
	t.Helper()
	prepared := reserveTest(t, e, epoch, peer)
	if err := prepared.Replay(t.Context(), link); err != nil {
		t.Fatal(err)
	}
	if err := prepared.Commit(link); err != nil {
		t.Fatal(err)
	}
}

func startTap(t *testing.T, e *Engine, p testLink) {
	t.Helper()
	openTestLink(t, e, p)
	synctest.Wait()
}

func resumeTap(t *testing.T, e *Engine, p testLink, epoch, peerRx, peerEnd uint64) {
	t.Helper()
	peer := Cursors{Rx: peerRx, TxTried: peerEnd}
	resumeTestLink(t, e, p, epoch, peer)
	synctest.Wait()
}

func messages(n, size int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = bytes.Repeat([]byte{byte(i + 1)}, size)
	}
	return out
}

type linkRecorder struct {
	session.BuiltinHandler
	events     []string
	openGate   <-chan struct{}
	disconnect error
	closed     error
}

func (h *linkRecorder) OnOpen(context.Context, session.Session) {
	if h.openGate != nil {
		<-h.openGate
	}
	h.events = append(h.events, "open")
}
func (h *linkRecorder) OnDisconnect(_ session.Session, cause error) {
	h.events = append(h.events, "disconnect")
	h.disconnect = cause
}
func (h *linkRecorder) OnReconnect(session.Session) { h.events = append(h.events, "reconnect") }
func (h *linkRecorder) OnClose(_ session.Session, cause error) {
	h.events = append(h.events, "close")
	h.closed = cause
}

func TestRecoveryEventsWaitForOnOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		h := new(linkRecorder)
		ready := make(chan struct{})
		events := e.Subscribe(nil)
		h.openGate = ready
		go events.Run(e.Session(), h)
		startTap(t, e, newTap())
		e.Detach()
		for epoch := uint64(2); epoch < 5; epoch++ {
			if _, err := e.ReserveResume(epoch, Cursors{}); err != nil {
				t.Fatal(err)
			}
		}
		resumeTap(t, e, newTap(), 5, 0, 0)
		e.Stop(session.Shutdown)
		synctest.Wait()
		if len(h.events) != 0 {
			t.Fatalf("events while OnOpen was blocked: %v", h.events)
		}
		close(ready)
		synctest.Wait()
		if !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "close"}) || h.disconnect != net.ErrClosed || h.closed != session.Shutdown {
			t.Fatalf("events %v, disconnect cause %v, close cause %v", h.events, h.disconnect, h.closed)
		}
	})
}

func TestContinuousWritesWithoutACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = 1, 4
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		for seq := uint64(1); seq <= 70; seq++ {
			if first, err := e.TrySend([]byte{byte(seq)}); err != nil || first != seq {
				t.Fatal(first, err)
			}
			p.want(t, wire.Data, seq, 0, 0)
		}
		if s := e.Stats(); s.Inflight != 70 || s.SendBufBytes != 4 || s.Acked != 0 || s.Retransmits != 0 {
			t.Fatal(s)
		}
		p.pong(1)
		p.pong(0)
		if s := e.Stats(); s.Acked != 1 {
			t.Fatal("ACK regressed", s)
		}
		p.pong(2)
		if s := e.Stats(); s.Acked != 2 || s.Inflight != 68 || s.SendBufBytes != 4 || s.State != session.StateActive {
			t.Fatal(s)
		}
		p.pong(68)
		p.pong(68)
		p.quiet(t)
		if s := e.Stats(); s.SendBufBytes != 4 || s.Inflight != 2 {
			t.Fatal(s)
		}
		p.pong(70)
		if s := e.Stats(); s.Acked != 70 || s.Inflight != 0 || s.SendBufBytes != 4 {
			t.Fatal(s)
		}
	})
}

func TestBlockedWritesDoNotBlockOtherSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 让 64 条慢链路同时阻塞在 WriteData，覆盖原来的进程级并发上限。
		for range 64 {
			slow := testEngine(t, session.DefaultLimits(), wire.None)
			defer slow.Detach()
			link := newTap()
			link.gate = make(chan struct{})
			startTap(t, slow, link)
			if _, err := slow.TrySend(nil); err != nil {
				t.Fatal(err)
			}
			link.want(t, wire.Data, 1, 0, 0)
		}

		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.pong(1)
		if s := e.Stats(); s.Sent != 1 || s.Acked != 1 {
			t.Fatal(s)
		}
	})
}

func TestOpenCommitStartsQueuedData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		if _, err := e.TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		if e.State() != session.StateOpening || e.active != nil || e.running != 0 {
			t.Fatal(e.Stats())
		}
		openTestLink(t, e, p)
		// 提交绑定后立刻追加 DATA。引擎只写活动帧，按入队顺序发出两条消息。
		if _, err := e.TrySend([]byte{2}); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.quiet(t)
	})
}

func TestWriteChannelPreservesDataAndControlOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 1
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		if _, err := e.TrySend([]byte{2}); err != nil {
			t.Fatal(err)
		}
		p.inject(wire.Control{Kind: wire.Ping, PingID: 7})
		p.inject(wire.Control{Kind: wire.Ping, PingID: 8})
		p.quiet(t)
		if _, err := e.TrySend(nil); err != session.ErrWouldBlock {
			t.Fatal(err)
		}
		if cur := e.Cursors(); cur != (Cursors{TxLast: 2, TxTried: 1}) {
			t.Fatal(cur)
		}
		close(p.gate)
		p.want(t, wire.Data, 2, 0, 0)
		for _, id := range []uint64{7, 8} {
			if f := p.want(t, wire.Pong, 0, 0, 0); f.PingID != id {
				t.Fatal(f.PingID)
			}
		}
	})
}

func TestDataGapDiscardsWholeFrameAndResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		delivered := 0
		observeReplay(e, &replayHandler{message: func(context.Context, session.Session) error {
			delivered++
			return nil
		}})
		p := newTap()
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.data(1, nil)
		// 跳号帧连同它捎带的 ACK 一起丢弃。
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.Data, Ack: 1}, Message: wire.Received{Seq: 3}}
		synctest.Wait()
		select {
		case <-p.done:
		default:
			t.Fatal("gap left physical link open")
		}
		if s := e.Stats(); s.State != session.StateDetached || s.Received != 1 || s.Acked != 0 || delivered != 1 {
			t.Fatal(s, delivered)
		}
		p = newTap()
		prepared := reserveTest(t, e, 2, Cursors{TxTried: 3})
		finished := make(chan error, 1)
		go func() { finished <- prepared.Replay(t.Context(), p) }()
		p.want(t, wire.Data, 1, 1, 0)
		p.data(2, nil)
		p.data(3, nil)
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		if err := prepared.Commit(p); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 1 || s.Received != 3 || delivered != 3 {
			t.Fatal(s, delivered)
		}
	})
}

func TestOrderedReceiveAndPiggybackACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		for seq := uint64(1); seq <= 40; seq++ {
			p.data(seq, nil)
		}
		// 即使连续收到一批 DATA，也只在下一帧中捎带接收进度。
		time.Sleep(probeInterval - time.Nanosecond)
		p.quiet(t)
		time.Sleep(time.Nanosecond)
		p.replyToPing(t, 40, 0)
		p.quiet(t)
		p.data(42, nil)
		if e.State() != session.StateDetached || e.Stats().Received != 40 {
			t.Fatal(e.State(), e.Stats())
		}
		p = newTap()
		if cur := e.Cursors(); cur.Rx != 40 {
			t.Fatal(cur)
		}
		for seq := uint64(41); seq <= 43; seq++ {
			p.data(seq, nil)
		}
		resumeTap(t, e, p, 2, 0, 43)
		p.data(42, nil)
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 5})
		p.want(t, wire.Pong, 0, 43, 0)
		p.quiet(t)
		dst := make([]wire.Received, 44)
		n, err := e.RecvBatch(t.Context(), dst)
		if err != nil || n != 43 || e.Stats().Duplicates != 1 {
			t.Fatal(n, err, e.Stats())
		}
		for i, m := range dst[:n] {
			if m.Seq != uint64(i+1) {
				t.Fatal(i, m)
			}
		}
	})
}

// 双向 DATA 在下一次心跳前互相确认。
func TestBidirectionalDataCarriesACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		p.data(1, nil)
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 1, 0)
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.Data, Ack: 1}, Message: wire.Received{Seq: 2}}
		synctest.Wait()
		if s := e.Stats(); s.Acked != 1 || s.Received != 2 {
			t.Fatal(s)
		}
		time.Sleep(probeInterval - time.Nanosecond)
		p.quiet(t)
		time.Sleep(time.Nanosecond)
		p.replyToPing(t, 2, 1)
	})
}

func TestReceiveWatermarksAndOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReceiveMessages = 5
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		sizes := []int{1, 1, 2, 1, 3}
		for i, size := range sizes {
			p.data(uint64(i+1), make([]byte, size))
		}
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 17})
		if f := p.want(t, wire.Pong, 0, 5, 0); f.PingID != 17 {
			t.Fatal(f.PingID)
		}
		if s := e.Stats(); s.Received != 5 || s.RecvBufBytes != 8 {
			t.Fatal(s)
		}
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		buf := make([]wire.Received, 2)
		if n, err := e.RecvBatch(cancelled, buf); n != 0 || !errors.Is(err, context.Canceled) {
			t.Fatal(n, err)
		}
		if n, err := e.RecvBatch(t.Context(), buf); n != 2 || err != nil {
			t.Fatal(n, err)
		}
		buf[0].Payload[0] = 11
		buf[1].Payload[0] = 12
		p.quiet(t)
		one, err := e.Recv(t.Context())
		if err != nil || one.Seq != 3 {
			t.Fatal(one, err)
		}
		one.Payload[0] = 13
		p.data(6, make([]byte, 4))
		if e.Cursors().Rx != 6 {
			t.Fatal(e.Cursors())
		}
		if err = e.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if buf[0].Payload[0] != 11 || buf[1].Payload[0] != 12 || one.Payload[0] != 13 {
			t.Fatal("previously returned payload changed")
		}
	})
}

func TestOneWayWritesDoNotPostponeProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		// 每半个心跳周期写一条，丢弃第一次心跳的应答。
		for seq := uint64(1); seq <= 4; seq++ {
			if _, err := e.TrySend([]byte{byte(seq)}); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.Data, seq, 0, 0)
			time.Sleep(probeInterval / 2)
			switch seq {
			case 2:
				p.want(t, wire.Ping, 0, 0, 0)
			case 4:
				p.replyToPing(t, 0, seq)
			}
			p.quiet(t)
		}
		time.Sleep(probeInterval)
		p.replyToPing(t, 0, 4)
		p.quiet(t)
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 4 || s.SendBufBytes != 4 || s.Retransmits != 0 {
			t.Fatal(s)
		}
	})
}

func TestStatsDoesNotTriggerPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		time.Sleep(probeInterval / 2)
		s := e.Session()
		if st := s.Stats(); st.Acked != 0 || st.Inflight != 1 {
			t.Fatal(st)
		}
		p.quiet(t)
		time.Sleep(probeInterval / 2)
		p.replyToPing(t, 0, 1)
		if st := s.Stats(); st.Acked != 1 || st.Inflight != 0 {
			t.Fatal(st)
		}
		p.quiet(t)
	})
}

func TestHeartbeatTimeoutAndGenerationFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		old := e.active
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		// 只要持续收到有效帧，ACK 长期不前进也不补发或断链。
		p.keepAlive(t, idleTimeout+probeInterval, 0)
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 0 || s.Inflight != 1 || s.Retransmits != 0 {
			t.Fatal(s)
		}
		// 失联从最后一帧入站开始计算，本端发出的心跳不续期。
		time.Sleep(idleTimeout - time.Nanosecond)
		synctest.Wait()
		if e.State() != session.StateActive {
			t.Fatal(e.State())
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if e.State() != session.StateDetached || e.Cursors().TxTried != 1 {
			t.Fatal(e.State(), e.Cursors())
		}
		p = newTap()
		resumeTap(t, e, p, 2, 0, 0)
		if e.acceptFrame(old, ActiveFrame{Control: wire.Control{Kind: wire.Pong, Ack: 2}}) || e.Stats().Acked != 1 {
			t.Fatal("stale ACK committed")
		}
		e.disconnect(old, context.Canceled)
		p.want(t, wire.Data, 1, 0, 0)
		time.Sleep(probeInterval)
		ping := p.want(t, wire.Ping, 0, 0, 0)
		time.Sleep(30 * time.Millisecond)
		p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID, Ack: 1})
		if s := e.Stats(); s.RTT != 30*time.Millisecond || s.Acked != 1 {
			t.Fatal(s)
		}
		p.quiet(t)
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 2, 0, 0)
		// RTT 只用于统计，不改变下次心跳的时间。
		time.Sleep(probeInterval - 30*time.Millisecond - time.Nanosecond)
		p.quiet(t)
		time.Sleep(time.Nanosecond)
		p.replyToPing(t, 0, 2)
	})
}

func TestIndependentReceiveAndRebind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReceiveMessages = 1
		a := testEngine(t, l, wire.None)
		defer a.Close(t.Context())
		b := testEngine(t, l, wire.None)
		defer b.Close(t.Context())
		pa, pb := newTap(), newTap()
		startTap(t, a, pa)
		startTap(t, b, pb)
		pa.data(1, make([]byte, 4))
		pa.quiet(t)
		pb.data(1, make([]byte, 4))
		pb.quiet(t)
		if _, err := b.Recv(t.Context()); err != nil {
			t.Fatal(err)
		}
		pb.quiet(t)
		pa.quiet(t)
		a.Detach()
		pa = newTap()
		if cur := a.Cursors(); cur.Rx != 1 {
			t.Fatal(cur)
		}
		pa.quiet(t)
		if _, err := a.Recv(t.Context()); err != nil {
			t.Fatal(err)
		}
		pa.quiet(t)
		pa.data(2, make([]byte, 4))
		resumeTap(t, a, pa, 2, 0, 2)
		pa.inject(wire.Control{Kind: wire.Ping})
		pa.want(t, wire.Pong, 0, 2, 0)
	})
}

func TestServerSelectedSendCompression(t *testing.T) {
	for _, compression := range []wire.Compression{wire.None, wire.LZ4} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), compression)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p)
			payload := bytes.Repeat([]byte{'a'}, 1024)
			s := e.Session()
			if err := s.Send(t.Context(), payload); err != nil {
				t.Fatal(err)
			}
			if err := s.TrySend(payload); err != nil {
				t.Fatal(err)
			}
			if err := s.(session.BatchSender).SendBatch(t.Context(), [][]byte{payload, payload}); err != nil {
				t.Fatal(err)
			}
			for seq := uint64(1); seq <= 4; seq++ {
				f := p.want(t, wire.Data, seq, 0, 0)
				frame, err := f.body.AppendFrame(nil, seq, 0)
				if err != nil || (frame[1] != 0) != (compression == wire.LZ4) {
					t.Fatalf("DATA %d, compression %d: flags %d, error %v", seq, compression, frame[1], err)
				}
			}
		})
	}
}

func TestSendBufBytesWithCompressedReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.LZ4)
		defer e.Close(t.Context())
		go e.Subscribe(nil).Run(e.Session(), session.BuiltinHandler{})
		want := bytes.Repeat([]byte{'a'}, 2048)
		payload := bytes.Clone(want)
		if _, err := e.TrySend(payload); err != nil {
			t.Fatal(err)
		}
		clear(payload)
		if s := e.Stats(); s.SendBufBytes != uint64(len(want)) {
			t.Fatal("pending payload", s)
		}

		// 首发和换链补发都使用入队时的原文，各自捎带当时的 ACK。
		checkWrite := func(p *tapLink, ack uint64) {
			t.Helper()
			f := p.want(t, wire.Data, 1, ack, 0)
			frame, err := f.body.AppendFrame(nil, f.seq, f.Ack)
			if err != nil {
				t.Fatal(err)
			}
			msg, gotAck, err := e.codec.Decode(frame)
			if err != nil || frame[1] != 1 || gotAck != ack || !bytes.Equal(msg.Payload, want) {
				t.Fatal("compressed DATA", gotAck, err)
			}
			if s := e.Stats(); s.SendBufBytes != uint64(len(want)) || !bytes.Equal(e.tx.lookup(1).payload, want) {
				t.Fatal("replay payload", s)
			}
		}
		first := newTap()
		startTap(t, e, first)
		checkWrite(first, 0)
		first.data(1, nil)
		e.Detach()

		next := newTap()
		next.gate = make(chan struct{})
		prepared := reserveTest(t, e, 2, Cursors{TxTried: 1})
		done := make(chan error, 1)
		go func() { done <- prepared.Replay(t.Context(), next) }()
		checkWrite(next, 1)
		if _, err := e.TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		wantBytes := uint64(len(want) + 1)
		if s := e.Stats(); s.SendBufBytes != wantBytes {
			t.Fatal("pending and replay payloads", s)
		}
		// 补发写入未返回时不提交绑定，也不提前确认。
		if s := e.Stats(); s.Inflight != 1 || s.Acked != 0 || s.Retransmits != 0 || s.State != session.StateDetached {
			t.Fatal(s)
		}
		close(next.gate)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		next.quiet(t)
		if err := prepared.Commit(next); err != nil {
			t.Fatal(err)
		}
		next.want(t, wire.Data, 2, 1, 0)
		if s := e.Stats(); s.SendBufBytes != wantBytes || s.Retransmits != 1 {
			t.Fatal(s)
		}
		next.pong(2)
		if s := e.Stats(); s.Acked != 2 || s.SendBufBytes != wantBytes {
			t.Fatal(s)
		}
	})
}

func TestBatchTransactionsAndCloseWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages = 2
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		ctx := t.Context()
		if seq, err := e.SendBatch(ctx, nil); seq != 0 || err != nil {
			t.Fatal(seq, err)
		}
		if n, err := e.RecvBatch(ctx, nil); n != 0 || err != nil {
			t.Fatal(n, err)
		}
		for _, tc := range []struct {
			msgs [][]byte
			err  error
		}{
			{nil, nil}, {messages(4, 0), session.ErrTooLarge}, {[][]byte{{1}, make([]byte, wire.DefaultMaxPlain+1)}, session.ErrTooLarge},
		} {
			if seq, err := e.SendBatch(ctx, tc.msgs); seq != 0 || !errors.Is(err, tc.err) {
				t.Fatal(seq, err)
			}
		}
		if seq, err := e.Send(ctx, make([]byte, 5)); seq != 1 || err != nil {
			t.Fatal(seq, err)
		}
		p := newTap()
		p.gate = make(chan struct{}, 2)
		startTap(t, e, p)
		p.want(t, wire.Data, 1, 0, 0)
		if seq, err := e.Send(ctx, nil); err != nil || seq != 2 {
			t.Fatal(seq, err)
		}
		waitCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 3)
		go func() { _, err := e.SendBatch(waitCtx, messages(2, 3)); done <- err }()
		synctest.Wait()
		if c := e.Cursors(); c.TxLast != 2 || e.Stats().SendBufBytes != 5 || len(done) != 0 {
			t.Fatal(c, e.Stats())
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		go func() {
			seq, err := e.SendBatch(ctx, messages(2, 3))
			if seq != 3 && err == nil {
				err = errors.New("batch sequence hole")
			}
			done <- err
		}()
		p.pong(1)
		if len(done) != 0 {
			t.Fatal("ACK released a pending slot")
		}
		p.gate <- struct{}{}
		p.want(t, wire.Data, 2, 0, 0)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if _, err := e.TrySend(nil); !errors.Is(err, session.ErrWouldBlock) {
			t.Fatal(err)
		}
		go func() { _, err := e.Send(ctx, make([]byte, 8)); done <- err }()
		go func() { _, err := e.SendBatch(ctx, messages(2, 4)); done <- err }()
		go func() { _, err := e.RecvBatch(ctx, make([]wire.Received, 3)); done <- err }()
		synctest.Wait()
		p.inject(wire.Control{Kind: wire.Close, Reason: session.Shutdown, Ack: 2})
		for range 3 {
			if err := <-done; !errors.Is(err, session.Shutdown) {
				t.Fatal(err)
			}
		}
		// 让被阻塞的写协程返回，写出最后一帧 CLOSE_OK。
		close(p.gate)
		p.want(t, wire.CloseOK, 0, 0, 0)
		if s := e.Session().Stats(); s.CloseReason != session.Shutdown || s.Acked != 2 || s.SendBufBytes != 0 || s.RecvBufBytes != 0 {
			t.Fatal(s)
		}
	})
}

func TestFutureACKRejectsWholeFrame(t *testing.T) {
	for _, kind := range []wire.Kind{wire.Data, wire.Ping, wire.Pong, wire.Close, wire.CloseOK} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p)
			if _, err := e.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.Data, 1, 0, 0)
			p.in <- ActiveFrame{Control: wire.Control{Kind: kind, Ack: 2, Reason: session.Normal}, Message: wire.Received{Seq: 1}}
			f := p.want(t, wire.Close, 0, 0, 0)
			if f.Reason != session.ProtocolError || e.Cursors() != (Cursors{TxLast: 1, TxTried: 1}) || e.Stats().CloseReason != session.ProtocolError {
				t.Fatal(f, e.Cursors(), e.Stats())
			}
		})
	}
}

func TestIndependentSendSlots(t *testing.T) {
	l := session.DefaultLimits()
	l.SendMessages = 1
	a, b := testEngine(t, l, wire.None), testEngine(t, l, wire.None)
	defer a.Close(t.Context())
	defer b.Close(t.Context())
	if _, err := a.TrySend(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := a.TrySend(nil); !errors.Is(err, session.ErrWouldBlock) {
		t.Fatal(err)
	}
	if _, err := b.TrySend(make([]byte, wire.DefaultMaxPlain)); err != nil {
		t.Fatal(err)
	}
}

func TestReceiveCapacity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		slots int
		sizes []int
	}{
		{"even", 6, []int{1, 1, 4, 4, 1, 1}},
		{"odd", 5, []int{0, 0, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := session.DefaultLimits()
				l.ReceiveMessages = tc.slots
				e := testEngine(t, l, wire.None)
				defer e.Close(t.Context())
				p := newTap()
				startTap(t, e, p)
				for i, size := range tc.sizes {
					p.data(uint64(i+1), make([]byte, size))
				}
				rx := uint64(len(tc.sizes))
				p.quiet(t)
				p.inject(wire.Control{Kind: wire.Ping})
				p.want(t, wire.Pong, 0, rx, 0)
				for range 2 {
					if _, err := e.Recv(t.Context()); err != nil {
						t.Fatal(err)
					}
					p.quiet(t)
				}
				if _, err := e.Recv(t.Context()); err != nil {
					t.Fatal(err)
				}
				p.quiet(t)
				p.data(rx+1, nil)
				if e.Stats().Received != rx+1 {
					t.Fatal(e.Stats())
				}
			})
		})
	}
}

// 写入失败时，对端可能已经收到部分甚至整条记录。
type failingWrite struct{ *tapLink }

func (p failingWrite) WriteData(context.Context, wire.DataBody, uint64, uint64) error {
	return io.ErrUnexpectedEOF
}

func TestFailedWriteAndOfflineQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := failingWrite{newTap()}
		startTap(t, e, p)
		p.quiet(t)
		if _, err := e.SendBatch(t.Context(), messages(2, 3)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if e.State() != session.StateDetached || e.Cursors() != (Cursors{TxLast: 2, TxTried: 1}) || e.Stats().SendBufBytes != 6 {
			t.Fatal(e.State(), e.Cursors(), e.Stats())
		}
		if seq, err := e.TrySend(nil); seq != 3 || err != nil {
			t.Fatal(seq, err)
		}
		next := newTap()
		resumeTap(t, e, next, 2, 1, 0)
		next.want(t, wire.Data, 2, 0, 0)
		next.want(t, wire.Data, 3, 0, 0)
		next.pong(3)
		if s := e.Stats(); s.Acked != 3 {
			t.Fatal(s)
		}
	})
}

func TestConcurrentBatchSequences(t *testing.T) {
	ctx := t.Context()
	const workers = 32
	l := session.DefaultLimits()
	l.SendMessages = 3 * workers
	e := testEngine(t, l, wire.None)
	defer e.Close(ctx)
	var wg sync.WaitGroup
	seqs := make([]uint64, workers)
	for i := range workers {
		wg.Go(func() {
			m := []byte{byte(i + 1)}
			first, err := e.SendBatch(ctx, [][]byte{m, m, m})
			if err != nil {
				t.Error(err)
				return
			}
			seqs[i] = first
		})
	}
	wg.Wait()
	seen := make(map[uint64]bool)
	for i, first := range seqs {
		if first == 0 || (first-1)%3 != 0 || seen[first] {
			t.Fatal(i, first, seqs)
		}
		seen[first] = true
		for seq := first; seq < first+3; seq++ {
			if id := e.tx.lookup(seq).payload[0]; id != byte(i+1) {
				t.Fatal(i, seq, id)
			}
		}
	}
	if e.Cursors().TxLast != 3*workers {
		t.Fatal(e.Cursors())
	}
}

func TestCloseInterruptsBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		e := testEngine(t, l, wire.None)
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.SendBatch(t.Context(), messages(2, 8)); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		if s := e.Stats(); s.SendBufBytes != 16 || s.Inflight != 1 {
			t.Fatal("expected one pending and one replay entry", s)
		}
		closed := make(chan error, 1)
		go func() { closed <- e.Close(t.Context()) }()
		synctest.Wait()
		if s := e.Stats(); s.CloseReason != session.Normal || s.Acked != 0 || len(closed) != 0 {
			t.Fatal(s)
		}
		if s := e.Stats(); s.SendBufBytes != 0 {
			t.Fatal("discarded queues still counted during blocked write", s)
		}
		time.Sleep(closeGrace)
		synctest.Wait()
		if len(closed) != 1 {
			t.Fatal("close waited for the next heartbeat")
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if s := e.Stats(); s.SendBufBytes != 0 || s.Sent != 0 {
			t.Fatal("late write changed closed session stats", s)
		}
	})
}

func TestRollingReplayStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReplayMessages, l.SendMessages = 3, 8
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		for seq := uint64(1); seq <= 7; seq++ {
			payload := bytes.Repeat([]byte{byte(seq)}, 4)
			if n, err := e.TrySend(payload); n != seq || err != nil {
				t.Fatal(n, err)
			}
			payload[0] = 0
			f := p.want(t, wire.Data, seq, 0, 0)
			p.pong(seq)
			frame, err := f.body.AppendFrame(nil, seq, 0)
			if err != nil || !bytes.Equal(frame[18:], bytes.Repeat([]byte{byte(seq)}, 4)) {
				t.Fatal(seq, e.Stats(), err)
			}
			if s := e.Stats(); s.Acked != seq || s.SendBufBytes != 4*min(seq, uint64(l.ReplayMessages)) {
				t.Fatal(seq, s)
			}
		}
		// 逐条确认并绕环后，历史仍保留最近入队的 5、6、7。
		if e.tx.floor != 4 || e.tx.lookup(4) != nil {
			t.Fatal(e.tx.floor)
		}
		for seq := uint64(5); seq <= 7; seq++ {
			if item := e.tx.lookup(seq); item == nil || !bytes.Equal(item.payload, bytes.Repeat([]byte{byte(seq)}, 4)) {
				t.Fatal(seq, item)
			}
		}
		if first, err := e.SendBatch(t.Context(), messages(5, 2)); first != 8 || err != nil {
			t.Fatal(first, err)
		}
		for seq := uint64(8); seq <= 12; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		e.Detach()
		// 离线追加 13 后只剩 11、12、13，补发截止序号仍为 12。
		if seq, err := e.TrySend([]byte{13}); seq != 13 || err != nil {
			t.Fatal(seq, err)
		}
		if e.tx.floor != 10 || e.Stats().SendBufBytes != 5 || e.Stats().Acked != 7 {
			t.Fatal(e.tx.floor, e.Stats())
		}
		if _, err := e.ReserveResume(2, Cursors{Rx: 9}); err != session.CursorMismatch {
			t.Fatal(err)
		}
		p = newTap()
		resumeTap(t, e, p, 2, 10, 0)
		for seq := uint64(11); seq <= 12; seq++ {
			f := p.want(t, wire.Data, seq, 0, 0)
			frame, err := f.body.AppendFrame(nil, seq, 0)
			if err != nil || !bytes.Equal(frame[18:], []byte{byte(seq - 7), byte(seq - 7)}) {
				t.Fatal(seq, frame, err)
			}
		}
		p.want(t, wire.Data, 13, 0, 0)
		p.pong(13)
		if s := e.Stats(); s.Retransmits != 2 || s.SendBufBytes != 5 || s.Acked != 13 {
			t.Fatal(s)
		}
	})
}

func TestAckProgressAcrossHistoryOverwrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReplayMessages = 2
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p)
		if _, err := e.SendBatch(t.Context(), messages(4, 1)); err != nil {
			t.Fatal(err)
		}
		for seq := uint64(1); seq <= 4; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		// 本地只能补发 3、4。确认 1 后再收到旧 ACK，握手仍须报告 1。
		p.pong(1)
		p.pong(0)
		if s := e.Stats(); s.Acked != 1 || s.Inflight != 3 || s.SendBufBytes != 2 || e.tx.floor != 2 {
			t.Fatal(s, e.tx.floor)
		}
		e.Detach()
		if _, err := e.ReserveResume(2, Cursors{Rx: 1}); err != session.CursorMismatch {
			t.Fatal(err)
		}
		prepared, err := e.ReserveResume(2, Cursors{Rx: 3})
		if err != nil || prepared.Local.TxAck != 1 || e.Cursors() != prepared.Local {
			t.Fatal(prepared, err)
		}
		// 只补发 4。READY 交换成功前既不采纳候选确认，也不确认补发消息。
		p = newTap()
		if err := prepared.Replay(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 4, 0, 0)
		if s := e.Stats(); s.Acked != 1 || s.Inflight != 3 || s.SendBufBytes != 2 || e.tx.lookup(3) == nil {
			t.Fatal(s, e.Cursors())
		}
		if err := prepared.Commit(p); err != nil {
			t.Fatal(err)
		}
		if _, err := e.ReserveResume(3, Cursors{Rx: 2}); err != session.CursorMismatch || e.State() != session.StateActive {
			t.Fatal(err, e.State())
		}
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 4 || s.SendBufBytes != 2 {
			t.Fatal(s)
		}
		e.Detach()
		if _, err := e.ReserveResume(3, Cursors{Rx: 3}); err != session.CursorMismatch {
			t.Fatal(err)
		}
	})
}

func TestIndependentReplayCapacity(t *testing.T) {
	for _, tc := range []struct{ slots, replay, history int }{{1, 0, 1}, {1, 64, 64}, {64, 0, 64}, {64, 1, 1}, {64, 16, 16}} {
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = tc.slots, tc.replay
		e := testEngine(t, l, wire.None)
		if e.sendLimit != tc.slots || len(e.tx.ring) != tc.history {
			t.Fatal(tc, e.tx)
		}
		if _, err := e.SendBatch(t.Context(), messages(tc.slots, 1)); err != nil {
			t.Fatal(err)
		}
		e.Detach()
		if e.Stats().SendBufBytes != uint64(min(tc.history, tc.slots)) {
			t.Fatal(tc, e.Stats())
		}
		e.Close(t.Context())
	}
}

func TestBlockedBatchLeavesHistoryUnchangedOnDetach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		first := newTap()
		first.gate = make(chan struct{}, 31)
		for range 31 {
			first.gate <- struct{}{}
		}
		startTap(t, e, first)
		if _, err := e.SendBatch(t.Context(), messages(64, 1)); err != nil {
			t.Fatal(err)
		}
		for seq := uint64(1); seq <= 32; seq++ {
			first.want(t, wire.Data, seq, 0, 0)
		}
		done := make(chan error, 1)
		go func() { done <- e.Session().SendBatch(t.Context(), messages(33, 1)) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("batch did not wait online")
		}
		e.Detach()
		if err := <-done; err != session.ErrWouldBlock {
			t.Fatal(err)
		}
		if cur := e.Cursors(); cur != (Cursors{TxLast: 64, TxTried: 32}) {
			t.Fatal(cur)
		}
		second := newTap()
		resumeTap(t, e, second, 2, 0, 0)
		for seq := uint64(1); seq <= 32; seq++ {
			second.want(t, wire.Data, seq, 0, 0)
		}
		for seq := uint64(33); seq <= 64; seq++ {
			second.want(t, wire.Data, seq, 0, 0)
		}
		second.pong(64)
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 64 || s.Retransmits != 32 || s.SendBufBytes != 64 {
			t.Fatal(s)
		}
	})
}

func TestOverflowRejectsOnlyNextInOrderDATA(t *testing.T) {
	for _, replay := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			l := session.DefaultLimits()
			l.ReceiveMessages = 1
			e := testEngine(t, l, wire.None)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p)
			p.data(1, []byte{1})
			p.data(1, nil)
			p.quiet(t)
			if e.State() != session.StateActive || e.Stats().Duplicates != 1 {
				t.Fatal(e.Stats())
			}
			if replay {
				p.data(3, nil)
				if e.State() != session.StateDetached {
					t.Fatal(e.Stats())
				}
				p = newTap()
				prepared := reserveTest(t, e, 2, Cursors{TxTried: 2})
				p.data(2, []byte{2})
				if err := prepared.Replay(t.Context(), p); err != session.ReceiveQueueFull {
					t.Fatal(err)
				}
			} else {
				p.data(2, []byte{2})
				if f := p.want(t, wire.Close, 0, 1, 0); f.Reason != session.ReceiveQueueFull {
					t.Fatal(f)
				}
			}
			if s := e.Stats(); s.Received != 1 || s.State != session.StateClosed || s.CloseReason != session.ReceiveQueueFull || s.RecvBufBytes != 0 {
				t.Fatal(s)
			}
			if _, err := e.Recv(t.Context()); err != session.ReceiveQueueFull {
				t.Fatal(err)
			}
			if _, err := e.ReserveResume(3, Cursors{TxTried: 2}); err != session.ReceiveQueueFull {
				t.Fatal(err)
			}
		})
	}
}

func TestShutdownCloseOKBeforeShortDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		p := newTap()
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		last := e.Freeze()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.Drain(ctx, last) }()
		p.replyToClose(t, session.Shutdown, 0, last)
		if err := <-done; err != nil || e.Stats().Acked != 1 {
			t.Fatal(err, e.Stats())
		}
	})
}

func TestCloseFollowsLastWriteAndWaitsForCloseOK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.SendBatch(t.Context(), messages(2, 3)); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		done := make(chan error, 1)
		go func() { done <- e.Session().Close(t.Context()) }()
		p.quiet(t)
		p.gate <- struct{}{}
		p.want(t, wire.Data, 2, 0, 0)
		p.quiet(t)
		close(p.gate)
		p.want(t, wire.Close, 0, 0, 0)
		// 普通 ACK 推进累计确认。只有 CLOSE_OK 能完成当前链路的关闭握手。
		p.pong(2)
		if s := e.Stats(); s.Acked != 2 {
			t.Fatal(s)
		}
		time.Sleep(probeInterval)
		p.quiet(t)
		if len(done) != 0 || e.State() != session.StateActive {
			t.Fatal("completed before CLOSE_OK")
		}
		p.inject(wire.Control{Kind: wire.CloseOK, Ack: 2})
		if err := <-done; err != nil || e.State() != session.StateClosed {
			t.Fatal(err, e.Stats())
		}
		p.quiet(t)
	})
}

func TestSimultaneousClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		p.data(1, []byte("peer"))
		if _, err := e.SendBatch(t.Context(), messages(2, 3)); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 1, 0)
		done := make(chan error, 1)
		go func() { done <- e.Session().Close(t.Context()) }()
		synctest.Wait()
		// 收到对端的 CLOSE 时，本端尚有一条 DATA 未写出。
		p.inject(wire.Control{Kind: wire.Close, Reason: session.Normal, Ack: 1})
		close(p.gate)
		p.want(t, wire.Data, 2, 1, 0)
		p.want(t, wire.Close, 0, 1, 0)
		p.want(t, wire.CloseOK, 0, 1, 0)
		p.quiet(t)
		if len(done) != 0 {
			t.Fatal("peer CLOSE substituted for CLOSE_OK")
		}
		p.inject(wire.Control{Kind: wire.CloseOK, Ack: 2})
		select {
		case <-p.done:
			t.Fatal("closed before buffered CLOSE_OK could be sent")
		default:
		}
		p.Close()
		if err := <-done; err != nil || e.Stats().Acked != 2 {
			t.Fatal(err, e.Stats())
		}
		if msg, err := e.Recv(t.Context()); err != nil || string(msg.Payload) != "peer" {
			t.Fatal(msg, err)
		}
		p.quiet(t)
	})
}

func TestDrainedDisconnectDoesNotResume(t *testing.T) {
	for _, name := range []string{"disconnect", "takeover"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None)
				defer e.Close(t.Context())
				p := newTap()
				startTap(t, e, p)
				if _, err := e.TrySend(nil); err != nil {
					t.Fatal(err)
				}
				p.want(t, wire.Data, 1, 0, 0)
				p.pong(1)
				done := make(chan error, 1)
				go func() { done <- e.Session().Close(t.Context()) }()
				p.want(t, wire.Close, 0, 0, 0)
				if name == "disconnect" {
					e.Detach()
				} else if _, err := e.ReserveResume(2, Cursors{Rx: 1}); err != session.SessionGone {
					t.Fatal(err)
				}
				if e.State() != session.StateClosed {
					t.Fatal("reopened a drained session", e.Stats())
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestCloseOKRequiresMatchingCloseAndFinalAck(t *testing.T) {
	for _, name := range []string{"unsolicited", "partial", "future"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None)
				defer e.Close(t.Context())
				p := newTap()
				startTap(t, e, p)
				if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
					t.Fatal(err)
				}
				p.want(t, wire.Data, 1, 0, 0)
				p.want(t, wire.Data, 2, 0, 0)
				done := make(chan error, 1)
				ack := uint64(2)
				if name != "unsolicited" {
					go func() { done <- e.Session().Close(t.Context()) }()
					p.want(t, wire.Close, 0, 0, 0)
					ack = 1
					if name == "future" {
						ack = 3
					}
				}
				p.inject(wire.Control{Kind: wire.CloseOK, Ack: ack})
				if s := e.Stats(); s.CloseReason != session.ProtocolError || s.Acked != 0 {
					t.Fatal(s)
				}
				if name != "unsolicited" {
					if err := <-done; err != session.ProtocolError {
						t.Fatal(err)
					}
					p.quiet(t)
				}
			})
		})
	}
}

func TestQueuedCloseRejectsEarlyCloseOK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		last := e.Freeze()
		p.quiet(t)
		// 即使 ACK 覆盖全部 DATA，排队中的 CLOSE 也不能接受应答。
		p.inject(wire.Control{Kind: wire.CloseOK, Ack: last})
		if s := e.Stats(); s.CloseReason != session.ProtocolError || s.Acked != 0 {
			t.Fatal(s)
		}
		close(p.gate)
		if f := p.want(t, wire.Close, 0, 0, 0); f.Reason != session.ProtocolError {
			t.Fatal(f)
		}
		p.quiet(t)
	})
}

func TestCloseOKDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		p := newTap()
		startTap(t, e, p)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.Session().Close(ctx) }()
		p.want(t, wire.Close, 0, 0, 0)
		if err := <-done; err != context.DeadlineExceeded || e.State() != session.StateClosed {
			t.Fatal(err, e.Stats())
		}
		p.quiet(t)
	})
}

func TestApplicationCloseDrainsAcrossResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		p := newTap()
		startTap(t, e, p)
		s := e.Session()
		if err := s.(session.BatchSender).SendBatch(t.Context(), [][]byte{{1}, {2}}); err != nil {
			t.Fatal(err)
		}
		closed := make(chan error, 2)
		for range 2 {
			go func() { closed <- s.Close(t.Context()) }()
		}
		synctest.Wait()
		if err := s.TrySend(nil); err != session.Normal {
			t.Fatalf("send after close started: %v", err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.Close, 0, 0, 0)
		p.pong(1)
		p.quiet(t)
		old := e.active
		e.Detach()
		p = newTap()
		resumeTap(t, e, p, 2, 1, 0)
		p.want(t, wire.Data, 2, 0, 0)
		if e.acceptFrame(old, ActiveFrame{Control: wire.Control{Kind: wire.CloseOK, Ack: 2}}) || len(closed) != 0 {
			t.Fatal("old CLOSE_OK ended the new binding")
		}
		p.replyToClose(t, session.Normal, 0, 2)
		p.quiet(t)
		for range 2 {
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestApplicationCloseDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 1
		e := testEngine(t, limits, wire.None)
		p := newTap()
		startTap(t, e, p)
		s := e.Session()
		p.gate = make(chan struct{})
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		if err := s.Send(t.Context(), []byte("last")); err != nil {
			t.Fatal(err)
		}
		blocked := make(chan error, 1)
		go func() { blocked <- s.Send(t.Context(), nil) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if err := s.Close(ctx); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		if err := <-blocked; err != session.Normal {
			t.Fatal(err)
		}
		if st := s.(session.Diagnostics).Stats(); st.State != session.StateClosed || st.Enqueued != 2 || st.Acked != 0 || st.SendBufBytes != 0 {
			t.Fatal(st)
		}
	})
}

// 历史已绕环的消息仍由原链路按序首次写出。队列和历史共享的条目只计一次。
func TestEnqueueOverwritesHistoryWhileWriteBlocked(t *testing.T) {
	for _, detach := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			l := session.DefaultLimits()
			l.SendMessages, l.ReplayMessages = 3, 2
			e := testEngine(t, l, wire.None)
			defer e.Close(t.Context())
			p := newTap()
			p.gate = make(chan struct{})
			startTap(t, e, p)
			if _, err := e.TrySend([]byte{1}); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.Data, 1, 0, 0)
			batch := [][]byte{{2, 2}, {3, 3, 3}, {4, 4, 4, 4}}
			if first, err := e.SendBatch(t.Context(), batch); first != 2 || err != nil {
				t.Fatal(first, err)
			}
			for _, m := range batch {
				clear(m)
			}
			if _, err := e.TrySend(nil); err != session.ErrWouldBlock {
				t.Fatal(err)
			}
			if cur := e.Cursors(); cur.TxTried != 1 || cur.TxLast != 4 || e.tx.floor != 2 || e.tx.lookup(2) != nil || e.Stats().SendBufBytes != 9 {
				t.Fatal(cur, e.tx.floor, e.Stats())
			}
			// 已被覆盖的 DATA 仍可确认。后续首发要捎带写出时的最新 ACK。
			p.pong(1)
			p.data(1, nil)
			if _, err := e.ReserveResume(2, Cursors{Rx: 1, TxTried: 1}); err != session.CursorMismatch || e.State() != session.StateActive {
				t.Fatal(err, e.State())
			}
			if detach {
				e.Detach()
				if s := e.Stats(); s.SendBufBytes != 7 || s.Acked != 1 {
					t.Fatal(s)
				}
				if _, err := e.ReserveResume(2, Cursors{Rx: 1, TxTried: 1}); err != session.CursorMismatch {
					t.Fatal(err)
				}
				return
			}
			close(p.gate)
			for seq := uint64(2); seq <= 4; seq++ {
				f := p.want(t, wire.Data, seq, 1, 0)
				frame, err := f.body.AppendFrame(nil, seq, 1)
				if err != nil || !bytes.Equal(frame[18:], bytes.Repeat([]byte{byte(seq)}, int(seq))) {
					t.Fatal(seq, frame, err)
				}
			}
			p.pong(2)
			if s := e.Stats(); s.SendBufBytes != 7 || s.Acked != 2 || s.Sent != 4 || s.Retransmits != 0 {
				t.Fatal(s)
			}
			p.pong(4)
			if s := e.Stats(); s.Acked != 4 || s.SendBufBytes != 7 {
				t.Fatal(s)
			}
		})
	}
}

func TestPongBackpressureDoesNotBlockDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages = 1
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 7})
		p.inject(wire.Control{Kind: wire.Ping, PingID: 8})
		p.pong(1)
		if s := e.Stats(); s.Acked != 0 {
			t.Fatal("read past the blocked PING", s)
		}

		// 排空事件不依赖 PONG 出队或下次心跳。放行读协程后仍保留已经排队的 PONG。
		last := e.Freeze()
		p.quiet(t)
		if s := e.Stats(); s.Acked != last {
			t.Fatal("drain did not release reader", s)
		}
		close(p.gate)
		if f := p.want(t, wire.Pong, 0, 0, 0); f.PingID != 7 {
			t.Fatal(f)
		}
		p.replyToClose(t, session.Shutdown, 0, last)
		p.quiet(t)
	})
}

type closeCountingLink struct {
	*tapLink
	closes atomic.Int32
}

func (p *closeCountingLink) Close() error {
	p.closes.Add(1)
	return p.tapLink.Close()
}

func TestRebindWhilePongBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages = 1
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		old := &closeCountingLink{tapLink: newTap()}
		old.gate = make(chan struct{})
		startTap(t, e, old)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.inject(wire.Control{Kind: wire.Ping, PingID: 7})
		old.inject(wire.Control{Kind: wire.Ping, PingID: 8})

		// 读协程等待第二个 PONG 的名额，写协程阻塞在 DATA。换链后两者都应退出。
		next := newTap()
		resumeTap(t, e, next, 2, 1, 0)
		if e.running != 1 || old.closes.Load() != 1 {
			t.Fatalf("running bindings = %d, old link closes = %d", e.running, old.closes.Load())
		}
		next.inject(wire.Control{Kind: wire.Ping, PingID: 9})
		if f := next.want(t, wire.Pong, 0, 0, 0); f.PingID != 9 {
			t.Fatal(f.PingID)
		}
		next.quiet(t)
	})
}

func TestWriteChannelReservesControlAndDataSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages = 1
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 42})
		p.data(1, nil)
		time.Sleep(2 * probeInterval)
		// 积压多轮心跳时只排队一次 PING，PONG 和 PING 不占 DATA 名额。
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		if _, err := e.TrySend(nil); err != session.ErrWouldBlock {
			t.Fatal(err)
		}
		p.quiet(t)
		close(p.gate)
		if f := p.want(t, wire.Pong, 0, 1, 0); f.PingID != 42 {
			t.Fatal(f)
		}
		ping := p.want(t, wire.Ping, 0, 1, 0)
		p.want(t, wire.Data, 2, 1, 0)
		time.Sleep(time.Millisecond)
		p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID, Ack: 2})
		if s := e.Stats(); s.RTT != time.Millisecond || s.Acked != 2 {
			t.Fatal(s)
		}
		p.quiet(t)
	})
}
