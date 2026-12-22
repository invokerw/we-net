package protocol

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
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
func (p *tapLink) ack(ack uint64, flags byte) {
	p.inject(wire.Control{Kind: wire.ACK, Ack: ack, Flags: flags})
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
func startTap(t *testing.T, e *Engine, p *tapLink, peerRx uint64) wire.Control {
	t.Helper()
	local := e.Ready(wire.Ready, 1)
	peer := wire.Control{Kind: wire.ReadyOK, Epoch: 1, Ack: peerRx}
	if err := e.Commit(p, peer, local, time.Time{}); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return local
}

func resumeTap(t *testing.T, e *Engine, p *tapLink, epoch, peerRx, peerEnd uint64) {
	t.Helper()
	if _, err := e.Reserve(wire.Control{Ack: peerRx, TxTried: peerEnd}); err != nil {
		t.Fatal(err)
	}
	peer := wire.Control{Kind: wire.ReadyOK, Epoch: epoch, Ack: peerRx, ReplayEnd: peerEnd}
	if err := e.Commit(p, peer, e.Ready(wire.Ready, epoch), time.Time{}); err != nil {
		t.Fatal(err)
	}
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
		startTap(t, e, newTap(), 0)
		e.Detach()
		for range 3 {
			if _, err := e.Reserve(wire.Control{}); err != nil {
				t.Fatal(err)
			}
			e.Abandon(io.ErrUnexpectedEOF)
		}
		resumeTap(t, e, newTap(), 2, 0, 0)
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
		startTap(t, e, p, 0)
		for seq := uint64(1); seq <= 70; seq++ {
			if first, err := e.TrySend([]byte{byte(seq)}); err != nil || first != seq {
				t.Fatal(first, err)
			}
			p.want(t, wire.Data, seq, 0, 0)
		}
		if s := e.Stats(); s.Inflight != 70 || s.SendBufBytes != 4 || s.Acked != 0 || s.Retransmits != 0 {
			t.Fatal(s)
		}
		p.ack(1, 0)
		p.ack(0, wire.Gap)
		p.inject(wire.Control{Kind: wire.Pong, Ack: 2})
		if s := e.Stats(); s.Acked != 2 || s.Inflight != 68 || s.SendBufBytes != 4 || s.State != session.StateActive {
			t.Fatal(s)
		}
		p.ack(68, 0)
		p.ack(68, 0)
		p.quiet(t)
		if s := e.Stats(); s.SendBufBytes != 2 || s.Inflight != 2 {
			t.Fatal(s)
		}
		p.ack(70, 0)
		if err := e.WaitAck(t.Context(), 70); err != nil || e.Stats().SendBufBytes != 0 {
			t.Fatal(err, e.Stats())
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
			startTap(t, slow, link, 0)
			if _, err := slow.TrySend(nil); err != nil {
				t.Fatal(err)
			}
			link.want(t, wire.Data, 1, 0, 0)
		}

		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.ack(1, 0)
		if s := e.Stats(); s.Sent != 1 || s.Acked != 1 {
			t.Fatal(s)
		}
	})
}

func TestControlBeforePendingDataAfterBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 1
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p, 0)
		if _, err := e.TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		if _, err := e.TrySend([]byte{2}); err != nil {
			t.Fatal(err)
		}
		p.inject(wire.Control{Kind: wire.Ping, PingID: 7})
		p.quiet(t)
		if _, err := e.TrySend(nil); err != session.ErrWouldBlock {
			t.Fatal(err)
		}
		if cur := e.Cursors(); cur != (Cursors{TxLast: 2, TxTried: 1}) {
			t.Fatal(cur)
		}
		close(p.gate)
		p.want(t, wire.ACK, 0, 0, 0)
		p.want(t, wire.Pong, 0, 0, 0)
		p.want(t, wire.Data, 2, 0, 0)
	})
}

func TestGapFencesWholeFrame(t *testing.T) {
	for _, kind := range []wire.Kind{wire.Data, wire.ACK} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0)
			if _, err := e.TrySend(nil); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.Data, 1, 0, 0)
			p.data(1, nil)
			frame := ActiveFrame{Control: wire.Control{Kind: kind, Ack: 1}, Message: wire.Received{Seq: 3}}
			if kind == wire.ACK {
				frame.Control.Flags = wire.Gap
			}
			p.in <- frame
			synctest.Wait()
			select {
			case <-p.done:
			default:
				t.Fatal("gap left physical link open")
			}
			if e.State() != session.StateDetached || e.Stats().Received != 1 || e.Stats().Acked != 0 {
				t.Fatal(e.State(), e.Stats())
			}
			p.quiet(t)
		})
	}
}

func TestOrderedReceiveAndDelayedACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0)
		for seq := uint64(1); seq <= 40; seq++ {
			p.data(seq, nil)
			if seq%16 == 0 {
				p.want(t, wire.ACK, 0, seq, 0)
			}
		}
		p.quiet(t)
		time.Sleep(ackDelay)
		p.want(t, wire.ACK, 0, 40, 0)
		p.data(42, nil)
		if e.State() != session.StateDetached || e.Stats().Received != 40 {
			t.Fatal(e.State(), e.Stats())
		}
		p = newTap()
		if ready := startTap(t, e, p, 0); ready.Ack != 40 || ready.Flags != 0 {
			t.Fatal(ready)
		}
		for seq := uint64(41); seq <= 43; seq++ {
			p.data(seq, nil)
		}
		p.quiet(t)
		time.Sleep(ackDelay - time.Nanosecond)
		p.quiet(t)
		time.Sleep(time.Nanosecond)
		p.want(t, wire.ACK, 0, 43, 0)
		p.data(42, nil)
		p.want(t, wire.ACK, 0, 43, 0)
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
		// 反向 DATA 在延迟确认期限到达前捎带待发的普通 ACK。
		p.data(44, nil)
		if _, err = e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 44, 0)
		time.Sleep(ackDelay)
		p.quiet(t)
	})
}

func TestReceiveWatermarksAndOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReceiveMessages = 5
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0)
		sizes := []int{1, 1, 2, 1, 3}
		for i, size := range sizes {
			p.data(uint64(i+1), make([]byte, size))
		}
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 17})
		p.want(t, wire.ACK, 0, 5, 0)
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

func TestTimersAndGenerationFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0)
		old := e.active
		time.Sleep(probeInterval)
		p.want(t, wire.Ping, 0, 0, 0)
		p.quiet(t)
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		time.Sleep(initialRTO)
		p.want(t, wire.Ping, 0, 0, 0)
		time.Sleep(initialRTO)
		p.want(t, wire.Ping, 0, 0, 0)
		time.Sleep(initialRTO)
		synctest.Wait()
		if e.State() != session.StateDetached || e.Cursors().TxTried != 1 {
			t.Fatal(e.State(), e.Cursors())
		}
		p = newTap()
		startTap(t, e, p, 0)
		if e.acceptFrame(old, ActiveFrame{Control: wire.Control{Kind: wire.ACK, Ack: 1}}) || e.Stats().Acked != 0 {
			t.Fatal("stale ACK committed")
		}
		e.disconnect(old, context.Canceled)
		p.want(t, wire.Data, 1, 0, 0)
		p.ack(1, 0)
		time.Sleep(probeInterval)
		ping := p.want(t, wire.Ping, 0, 0, 0)
		time.Sleep(30 * time.Millisecond)
		p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID})
		if s := e.Stats(); s.RTT != 30*time.Millisecond {
			t.Fatal(s)
		}
		p.quiet(t)
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 2, 0, 0)
		time.Sleep(200 * time.Millisecond)
		p.want(t, wire.Ping, 0, 0, 0)
		p.ack(2, 0)
		for range 4 {
			time.Sleep(probeInterval)
			ping = p.want(t, wire.Ping, 0, 0, 0)
			p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID})
			p.quiet(t)
		}
		time.Sleep(idleTimeout)
		synctest.Wait()
		if e.State() != session.StateDetached {
			t.Fatal(e.State())
		}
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
		startTap(t, a, pa, 0)
		startTap(t, b, pb, 0)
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
		if ready := startTap(t, a, pa, 0); ready.Ack != 1 || ready.Flags != 0 {
			t.Fatal(ready)
		}
		pa.quiet(t)
		if _, err := a.Recv(t.Context()); err != nil {
			t.Fatal(err)
		}
		pa.quiet(t)
		pa.data(2, make([]byte, 4))
		time.Sleep(ackDelay)
		pa.want(t, wire.ACK, 0, 2, 0)
	})
}

func TestServerSelectedSendCompression(t *testing.T) {
	for _, compression := range []wire.Compression{wire.None, wire.LZ4} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), compression)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0)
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

func TestSendStorageLifetimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages = 2
		a := testEngine(t, l, wire.LZ4)
		defer a.Close(t.Context())
		b := testEngine(t, l, wire.None)
		defer b.Close(t.Context())
		payload := bytes.Repeat([]byte{'a'}, 2048)
		if _, err := a.TrySend(payload); err != nil {
			t.Fatal(err)
		}
		payload[0] = 'z'
		if _, err := b.TrySend(payload[:1]); err != nil {
			t.Fatal(err)
		}
		p := newTap()
		p.gate = make(chan struct{}, 1)
		startTap(t, a, p, 0)
		sent := p.want(t, wire.Data, 1, 0, 0)
		encoded, err := sent.body.AppendFrame(nil, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		m, _, err := a.codec.Decode(encoded)
		if err != nil || m.Payload[0] != 'a' || encoded[1] != 1 {
			t.Fatal("payload ownership or compression", err)
		}
		stored := sent.body.StoredBytes()
		if stored <= 0 || stored >= len(payload) || a.Stats().SendBufBytes != uint64(stored) {
			t.Fatal(stored, a.Stats())
		}
		p.gate <- struct{}{}
		p.quiet(t)
		a.Detach()
		p = newTap()
		p.gate = make(chan struct{}, 1)
		startTap(t, a, p, 0)
		retry := p.want(t, wire.Data, 1, 0, 0)
		if _, err = a.Send(t.Context(), payload[:1]); err != nil {
			t.Fatal(err)
		}
		if retry.body.StoredBytes() != stored {
			t.Fatal("retry body size changed")
		}
		p.ack(1, 0) // 释放环形队列的槽位，此时重试中的写协程仍持有载荷
		if s := a.Stats(); s.Inflight != 0 || s.SendBufBytes != uint64(stored+1) {
			t.Fatal(s)
		}
		p.gate <- struct{}{}
		p.want(t, wire.Data, 2, 0, 0)
		if s := a.Stats(); s.SendBufBytes != 1 {
			t.Fatal(s)
		}
		p.gate <- struct{}{}
		p.ack(2, 0)
		if b.Stats().SendBufBytes != 1 || a.Stats().SendBufBytes != 0 {
			t.Fatal(b.Stats(), a.Stats())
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
		startTap(t, e, p, 0)
		p.want(t, wire.Data, 1, 0, 0)
		if seq, err := e.Send(ctx, nil); err != nil || seq != 2 {
			t.Fatal(seq, err)
		}
		waitCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 4)
		go func() { _, err := e.SendBatch(waitCtx, messages(2, 3)); done <- err }()
		synctest.Wait()
		if c := e.Cursors(); c.TxLast != 2 || e.Stats().SendBufBytes != 5 || len(done) != 0 {
			t.Fatal(c, e.Stats())
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := e.WaitAck(waitCtx, 1); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		for _, seq := range []uint64{0, 3} {
			if err := e.WaitAck(ctx, seq); !errors.Is(err, errInvalidSeq) {
				t.Fatal(seq, err)
			}
		}
		go func() {
			seq, err := e.SendBatch(ctx, messages(2, 3))
			if seq != 3 && err == nil {
				err = errors.New("batch sequence hole")
			}
			done <- err
		}()
		p.ack(1, 0)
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
		go func() { done <- e.WaitAck(ctx, 4) }()
		synctest.Wait()
		p.inject(wire.Control{Kind: wire.Close, Reason: session.Shutdown, Ack: 2})
		for range 4 {
			if err := <-done; !errors.Is(err, session.Shutdown) {
				t.Fatal(err)
			}
		}
		if err := e.WaitAck(ctx, 2); err != nil {
			t.Fatal(err)
		}
		if s := e.Stats(); s.Acked != 2 || s.SendBufBytes != 0 || s.RecvBufBytes != 0 {
			t.Fatal(s)
		}
	})
}

func TestFutureACKRejectsWholeFrame(t *testing.T) {
	for _, kind := range []wire.Kind{wire.Data, wire.ACK, wire.Close} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0)
			if _, err := e.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.Data, 1, 0, 0)
			p.in <- ActiveFrame{Control: wire.Control{Kind: kind, Ack: 2, Reason: session.Normal}, Message: wire.Received{Seq: 1}}
			f := p.want(t, wire.Close, 0, 0, 0)
			if f.Reason != session.ProtocolError || e.Cursors() != (Cursors{TxLast: 1, TxTried: 1}) || !errors.Is(e.WaitAck(t.Context(), 1), session.ProtocolError) {
				t.Fatal(f, e.Cursors())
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
				startTap(t, e, p, 0)
				for i, size := range tc.sizes {
					p.data(uint64(i+1), make([]byte, size))
				}
				rx := uint64(len(tc.sizes))
				p.quiet(t)
				time.Sleep(ackDelay)
				p.want(t, wire.ACK, 0, rx, 0)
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
		if err := e.Activate(p, 0); err != nil {
			t.Fatal(err)
		}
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
		startTap(t, e, next, 1)
		next.want(t, wire.Data, 2, 0, 0)
		next.want(t, wire.Data, 3, 0, 0)
		next.ack(3, 0)
		if err := e.WaitAck(t.Context(), 3); err != nil {
			t.Fatal(err)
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
		startTap(t, e, p, 0)
		if _, err := e.Send(t.Context(), make([]byte, 8)); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		closed := make(chan error, 1)
		go func() { closed <- e.Close(t.Context()) }()
		synctest.Wait()
		if err := e.WaitAck(t.Context(), 1); !errors.Is(err, session.Normal) {
			t.Fatal(err)
		}
		if e.Stats().SendBufBytes != 8 {
			t.Fatal("blocked writer storage not counted")
		}
		time.Sleep(closeGrace)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if e.Stats().SendBufBytes != 0 {
			t.Fatal("close returned before releasing writer storage")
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
		startTap(t, e, p, 0)
		for seq := uint64(1); seq <= 7; seq++ {
			payload := bytes.Repeat([]byte{byte(seq)}, 4)
			if n, err := e.TrySend(payload); n != seq || err != nil {
				t.Fatal(n, err)
			}
			payload[0] = 0
			f := p.want(t, wire.Data, seq, 0, 0)
			p.ack(seq, 0)
			if e.Stats().SendBufBytes != 0 || f.body.StoredBytes() != 4 {
				t.Fatal(seq, e.Stats())
			}
		}
		if first, err := e.SendBatch(t.Context(), messages(5, 2)); first != 8 || err != nil {
			t.Fatal(first, err)
		}
		for seq := uint64(8); seq <= 12; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		e.Detach()
		if first, err := e.SendBatch(t.Context(), messages(8, 1)); first != 13 || err != nil {
			t.Fatal(first, err)
		}
		if _, err := e.Send(t.Context(), nil); err != session.ErrWouldBlock {
			t.Fatal(err)
		}
		if e.tx.floor != 9 || e.Stats().SendBufBytes != 14 || e.Stats().Acked != 7 {
			t.Fatal(e.tx.floor, e.Stats())
		}
		if _, err := e.Reserve(wire.Control{Ack: 8}); err != session.CursorMismatch {
			t.Fatal(err)
		}
		p = newTap()
		resumeTap(t, e, p, 2, 9, 0)
		for seq := uint64(10); seq <= 12; seq++ {
			f := p.want(t, wire.Data, seq, 0, 0)
			frame, err := f.body.AppendFrame(nil, seq, 0)
			if err != nil || !bytes.Equal(frame[18:], []byte{byte(seq - 7), byte(seq - 7)}) {
				t.Fatal(seq, frame, err)
			}
		}
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 12})
		for seq := uint64(13); seq <= 20; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		p.ack(20, 0)
		if s := e.Stats(); s.Retransmits != 3 || s.SendBufBytes != 0 || s.Acked != 20 {
			t.Fatal(s)
		}
	})
}

func TestIndependentReplayCapacity(t *testing.T) {
	for _, tc := range []struct{ slots, replay, history int }{{1, 0, 1}, {1, 64, 64}, {64, 0, 64}, {64, 1, 1}, {64, 16, 16}} {
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = tc.slots, tc.replay
		e := testEngine(t, l, wire.None)
		if len(e.tx.pending) != tc.slots || len(e.tx.replay) != tc.history {
			t.Fatal(tc, e.tx)
		}
		if _, err := e.SendBatch(t.Context(), messages(tc.slots, 1)); err != nil {
			t.Fatal(err)
		}
		e.Abandon(nil)
		if e.Stats().SendBufBytes != uint64(tc.slots) {
			t.Fatal(tc, e.Stats())
		}
		e.Close(t.Context())
	}
}

func TestPendingBatchDoesNotOverwriteReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		first := newTap()
		first.gate = make(chan struct{}, 31)
		for range 31 {
			first.gate <- struct{}{}
		}
		startTap(t, e, first, 0)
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
		second.want(t, wire.ResumeDone, 0, 0, 0)
		second.quiet(t)
		second.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 32})
		for seq := uint64(33); seq <= 64; seq++ {
			second.want(t, wire.Data, seq, 0, 0)
		}
		second.ack(64, 0)
		if s := e.Stats(); s.State != session.StateActive || s.Acked != 64 || s.Retransmits != 32 || s.SendBufBytes != 0 {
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
			startTap(t, e, p, 0)
			p.data(1, []byte{1})
			p.data(1, nil)
			p.want(t, wire.ACK, 0, 1, 0)
			p.data(3, nil)
			if e.State() != session.StateDetached || e.Stats().Duplicates != 1 {
				t.Fatal(e.Stats())
			}
			p = newTap()
			if replay {
				resumeTap(t, e, p, 2, 0, 2)
			} else {
				startTap(t, e, p, 0)
			}
			p.data(2, []byte{2})
			if f := p.want(t, wire.Close, 0, 1, 0); f.Reason != session.ReceiveQueueFull {
				t.Fatal(f)
			}
			if s := e.Stats(); s.Received != 1 || s.State != session.StateClosed || s.CloseReason != session.ReceiveQueueFull || s.RecvBufBytes != 0 {
				t.Fatal(s)
			}
			if _, err := e.Recv(t.Context()); err != session.ReceiveQueueFull {
				t.Fatal(err)
			}
			if _, err := e.Reserve(wire.Control{TxTried: 2}); err != session.ReceiveQueueFull {
				t.Fatal(err)
			}
		})
	}
}

func TestApplicationCloseDrainsAcrossResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		p := newTap()
		startTap(t, e, p, 0)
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
		p.ack(1, 0)
		p.quiet(t)
		e.Detach()
		p = newTap()
		resumeTap(t, e, p, 2, 1, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.quiet(t)
		p.ack(2, 0)
		if f := p.want(t, wire.Close, 0, 0, 0); f.Reason != session.Normal {
			t.Fatal(f.Reason)
		}
		p.Close()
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
		startTap(t, e, p, 0)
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
