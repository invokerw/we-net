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

// tapLink exposes complete validated frames and can hold a DATA write in
// flight after the peer has already received it. All timer tests use fake time.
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
func testEngine(t testing.TB, l session.Limits, compression wire.Compression, send, recv *Budget) *Engine {
	t.Helper()
	c, err := wire.NewDataCodec(l.MaxPlain, l.MaxPlain, compression)
	if err != nil {
		t.Fatal(err)
	}
	e, err := NewEngine(session.ID{1}, l, c, send, recv)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
func startTap(t *testing.T, e *Engine, p *tapLink, peerRx uint64, peerFlags byte) wire.Control {
	t.Helper()
	local := e.Ready(wire.Ready, 1)
	peer := wire.Control{Kind: wire.ReadyOK, Epoch: 1, Ack: peerRx, Flags: peerFlags}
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
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		h := new(linkRecorder)
		ready := make(chan struct{})
		events := e.Subscribe(nil)
		h.openGate = ready
		go events.Run(e.Session(), h)
		startTap(t, e, newTap(), 0, 0)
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

func TestACKWindowAndFlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.InflightMessages = 3
		e := testEngine(t, l, wire.None, nil, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, wire.Paused)
		if first, err := e.SendBatch(t.Context(), messages(5, 1)); first != 1 || err != nil {
			t.Fatal(first, err)
		}
		p.inject(wire.Control{Kind: wire.Pong})
		p.quiet(t)
		p.ack(0, 0)
		for seq := uint64(1); seq <= 3; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		p.quiet(t)
		p.ack(1, 0)
		p.want(t, wire.Data, 4, 0, 0)
		p.quiet(t)
		p.ack(1, wire.Paused)
		p.ack(0, wire.Gap)
		p.inject(wire.Control{Kind: wire.Pong, Ack: 2})
		p.quiet(t)
		if s := e.Stats(); s.Acked != 2 || s.Inflight != 2 || s.Retransmits != 0 {
			t.Fatal(s)
		}
		p.ack(2, 0)
		p.want(t, wire.Data, 5, 0, 0)
		p.ack(2, 0)
		p.quiet(t)
		p.ack(5, 0)
		if s := e.Stats(); s.Retransmits != 0 || s.SendBufBytes != 5 || s.Inflight != 0 {
			t.Fatal(s)
		}
		if err := e.WaitAck(t.Context(), 5); err != nil {
			t.Fatal(err)
		}
	})
}

func TestGapFencesWholeFrame(t *testing.T) {
	for _, kind := range []wire.Kind{wire.Data, wire.ACK} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0, 0)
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
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, 0)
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
		if ready := startTap(t, e, p, 0, 0); ready.Ack != 40 || ready.Flags != 0 {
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
		// A reverse DATA carries an ordinary pending ACK before its deadline.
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
		l.MaxPlain, l.ReceiveBytes, l.ReceiveMessages = 4, 11, 5
		e := testEngine(t, l, wire.None, nil, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, 0)
		sizes := []int{1, 1, 2, 1, 3}
		for i, size := range sizes {
			p.data(uint64(i+1), make([]byte, size))
		}
		p.want(t, wire.ACK, 0, 5, wire.Paused)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 17})
		p.want(t, wire.ACK, 0, 5, wire.Paused)
		if f := p.want(t, wire.Pong, 0, 5, 0); f.PingID != 17 {
			t.Fatal(f.PingID)
		}
		p.data(6, make([]byte, 4))
		p.want(t, wire.ACK, 0, 5, wire.Paused)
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
		synctest.Wait() // the reader enqueues the held sixth record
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
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, wire.Paused)
		old := e.active
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(probeInterval)
		p.want(t, wire.Ping, 0, 0, 0)
		p.quiet(t)
		p.ack(0, 0)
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
		startTap(t, e, p, 0, 0)
		if e.acceptFrame(old, ActiveFrame{Control: wire.Control{Kind: wire.ACK, Ack: 1}}) || e.Stats().Acked != 0 {
			t.Fatal("stale ACK committed")
		}
		e.disconnect(old, context.Canceled)
		p.want(t, wire.Data, 1, 0, 0)
		p.ack(0, wire.Paused)
		time.Sleep(probeInterval)
		ping := p.want(t, wire.Ping, 0, 0, 0)
		time.Sleep(30 * time.Millisecond)
		p.inject(wire.Control{Kind: wire.Pong, PingID: ping.PingID})
		if s := e.Stats(); s.RTT != 30*time.Millisecond {
			t.Fatal(s)
		}
		p.quiet(t)
		p.ack(0, 0)
		time.Sleep(200 * time.Millisecond)
		p.want(t, wire.Ping, 0, 0, 0)
		p.ack(1, wire.Paused)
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

func TestGlobalReceiveWakeAndResetOnRebind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.MaxPlain = 4
		budget := NewBudget(4)
		a := testEngine(t, l, wire.None, nil, budget)
		defer a.Close(t.Context())
		b := testEngine(t, l, wire.None, nil, budget)
		defer b.Close(t.Context())
		pa, pb := newTap(), newTap()
		startTap(t, a, pa, 0, 0)
		startTap(t, b, pb, 0, 0)
		pa.data(1, make([]byte, 4))
		pb.data(1, make([]byte, 4))
		pb.want(t, wire.ACK, 0, 0, wire.Paused)
		if s := b.Stats(); s.Received != 0 || s.RecvBufBytes != 0 {
			t.Fatal(s)
		}
		if _, err := a.Recv(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if b.Stats().Received != 1 || budget.Used() != 4 {
			t.Fatal(b.Stats(), budget.Used())
		}
		pa.data(2, make([]byte, 1))
		pa.want(t, wire.ACK, 0, 1, wire.Paused)
		a.Detach()
		pa = newTap()
		if ready := startTap(t, a, pa, 0, 0); ready.Ack != 1 || ready.Flags != wire.Paused {
			t.Fatal(ready)
		}
		pa.quiet(t)
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		pa.want(t, wire.ACK, 0, 1, 0)
		pa.data(2, make([]byte, 4))
		if a.Stats().Received != 2 {
			t.Fatal(a.Stats())
		}
	})
}

func TestNegotiatedSendCompression(t *testing.T) {
	for _, compression := range []wire.Compression{wire.None, wire.LZ4} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), compression, nil, nil)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0, 0)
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
		l.MaxPlain, l.SendBytes, l.InflightBytes = 2048, 2048, 2048
		budget := NewBudget(2048)
		a := testEngine(t, l, wire.LZ4, budget, nil)
		defer a.Close(t.Context())
		b := testEngine(t, l, wire.None, budget, nil)
		defer b.Close(t.Context())
		payload := bytes.Repeat([]byte{'a'}, 2048)
		if _, err := a.TrySend(payload); err != nil {
			t.Fatal(err)
		}
		payload[0] = 'z'
		if _, err := b.TrySend(payload[:1]); !errors.Is(err, session.ErrWouldBlock) {
			t.Fatal(err)
		}
		wait := make(chan error, 1)
		go func() { _, err := b.Send(t.Context(), payload[:1]); wait <- err }()
		synctest.Wait()
		p := newTap()
		p.gate = make(chan struct{}, 1)
		startTap(t, a, p, 0, 0)
		sent := p.want(t, wire.Data, 1, 0, 0)
		if err := <-wait; err != nil {
			t.Fatal(err)
		}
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
		p.quiet(t) // compressed bytes still occupy a full raw-length inflight window
		a.Detach()
		p = newTap()
		p.gate = make(chan struct{}, 1)
		startTap(t, a, p, 0, 0)
		retry := p.want(t, wire.Data, 1, 0, 0)
		if _, err = a.Send(t.Context(), payload[:1]); err != nil {
			t.Fatal(err)
		}
		if retry.body.StoredBytes() != stored {
			t.Fatal("retry body size changed")
		}
		p.ack(1, 0) // releases the ring slot while the retry still owns the storage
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
		if b.Stats().SendBufBytes != 1 || budget.used != 2 {
			t.Fatal(b.Stats(), budget.used)
		}
	})
}

func TestBatchTransactionsAndCloseWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.MaxPlain, l.SendMessages, l.SendBytes = 8, 3, 10
		e := testEngine(t, l, wire.None, nil, nil)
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
			{nil, nil}, {messages(4, 0), session.ErrTooLarge}, {messages(2, 6), session.ErrTooLarge}, {messages(1, 9), session.ErrTooLarge},
		} {
			if seq, err := e.SendBatch(ctx, tc.msgs); seq != 0 || !errors.Is(err, tc.err) {
				t.Fatal(seq, err)
			}
		}
		if seq, err := e.Send(ctx, make([]byte, 5)); seq != 1 || err != nil {
			t.Fatal(seq, err)
		}
		if _, err := e.TrySend(make([]byte, 6)); !errors.Is(err, session.ErrWouldBlock) {
			t.Fatal(err)
		}
		waitCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { _, err := e.SendBatch(waitCtx, messages(2, 3)); done <- err }()
		synctest.Wait()
		if c := e.Cursors(); c.TxLast != 1 || e.Stats().SendBufBytes != 5 {
			t.Fatal(c, e.Stats())
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := e.WaitAck(waitCtx, 1); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		for _, seq := range []uint64{0, 2} {
			if err := e.WaitAck(ctx, seq); !errors.Is(err, errInvalidSeq) {
				t.Fatal(seq, err)
			}
		}
		p := newTap()
		startTap(t, e, p, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		go func() {
			seq, err := e.SendBatch(ctx, messages(2, 3))
			if seq != 2 && err == nil {
				err = errors.New("batch sequence hole")
			}
			done <- err
		}()
		synctest.Wait()
		p.quiet(t)
		p.ack(1, 0)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.Data, 3, 0, 0)
		go func() { _, err := e.Send(ctx, make([]byte, 8)); done <- err }()
		go func() { _, err := e.SendBatch(ctx, messages(2, 4)); done <- err }()
		go func() { _, err := e.RecvBatch(ctx, make([]wire.Received, 3)); done <- err }()
		go func() { done <- e.WaitAck(ctx, 3) }()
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
			e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
			defer e.Close(t.Context())
			p := newTap()
			startTap(t, e, p, 0, wire.Paused)
			if _, err := e.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			p.in <- ActiveFrame{Control: wire.Control{Kind: kind, Ack: 1, Reason: session.Normal}, Message: wire.Received{Seq: 1}}
			f := p.want(t, wire.Close, 0, 0, 0)
			if f.Reason != session.ProtocolError || e.Cursors() != (Cursors{TxLast: 1}) || !errors.Is(e.WaitAck(t.Context(), 1), session.ProtocolError) {
				t.Fatal(f, e.Cursors())
			}
		})
	}
}

func TestDirectionalCapacityAndAtomicSharedBudget(t *testing.T) {
	l := session.DefaultLimits()
	l.MaxPlain, l.SendBytes, l.InflightBytes, l.ReceiveBytes = 11, 7, 7, 11
	codec, _ := wire.NewDataCodec(11, 7, wire.None)
	for _, tc := range []struct{ send, recv int }{{6, 11}, {7, 10}} {
		if _, err := NewEngine(session.ID{}, l, codec, NewBudget(tc.send), NewBudget(tc.recv)); !errors.Is(err, session.Incompatible) {
			t.Fatal(tc, err)
		}
	}
	if _, err := NewEngine(session.ID{}, l, codec, NewBudget(7), NewBudget(11)); err != nil {
		t.Fatal(err)
	}
	l.InflightBytes = 6
	if _, err := NewEngine(session.ID{}, l, codec, nil, nil); !errors.Is(err, session.Incompatible) {
		t.Fatal(err)
	}
	l.InflightBytes, l.SendBytes = 7, 32
	e, err := NewEngine(session.ID{}, l, codec, NewBudget(10), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close(t.Context())
	if seq, err := e.SendBatch(t.Context(), messages(2, 6)); seq != 0 || !errors.Is(err, session.ErrTooLarge) {
		t.Fatal(seq, err)
	}
	if seq, err := e.TrySend(make([]byte, 8)); seq != 0 || !errors.Is(err, session.ErrTooLarge) {
		t.Fatal(seq, err)
	}
}

func TestIndependentReceiveThresholds(t *testing.T) {
	for _, tc := range []struct {
		name         string
		slots, bytes int
		sizes        []int
	}{
		{"bytes", 9, 13, []int{1, 1, 4, 4}},
		{"slots", 5, 20, []int{0, 0, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := session.DefaultLimits()
				l.MaxPlain, l.ReceiveMessages, l.ReceiveBytes = 4, tc.slots, tc.bytes
				e := testEngine(t, l, wire.None, nil, nil)
				defer e.Close(t.Context())
				p := newTap()
				startTap(t, e, p, 0, 0)
				for i, size := range tc.sizes {
					p.data(uint64(i+1), make([]byte, size))
				}
				rx := uint64(len(tc.sizes))
				p.want(t, wire.ACK, 0, rx, wire.Paused)
				for range 2 {
					if _, err := e.Recv(t.Context()); err != nil {
						t.Fatal(err)
					}
					p.quiet(t)
				}
				if _, err := e.Recv(t.Context()); err != nil {
					t.Fatal(err)
				}
				p.want(t, wire.ACK, 0, rx, 0)
			})
		})
	}
}

// The peer may have received part or all of a record when a write fails.
type failingWrite struct{ *tapLink }

func (p failingWrite) WriteData(context.Context, wire.DataBody, uint64, uint64) error {
	return io.ErrUnexpectedEOF
}

func TestFailedWriteAndOfflineQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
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
		startTap(t, e, next, 1, 0)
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
	e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
	defer e.Close(ctx)
	const workers = 32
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
		l.MaxPlain = 8
		budget := NewBudget(8)
		e := testEngine(t, l, wire.None, budget, nil)
		p := newTap()
		p.gate = make(chan struct{})
		startTap(t, e, p, 0, 0)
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
			t.Fatal("blocked writer lost its quota")
		}
		time.Sleep(closeGrace)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if e.Stats().SendBufBytes != 0 || budget.used != 0 {
			t.Fatal("close returned before releasing writer storage")
		}
	})
}

func TestRollingReplayStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReplayMessages, l.MaxPlain, l.SendBytes, l.SendMessages = 3, 4, 12, 8
		quota := NewBudget(12)
		e := testEngine(t, l, wire.None, quota, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, 0)
		for seq := uint64(1); seq <= 7; seq++ {
			payload := bytes.Repeat([]byte{byte(seq)}, 4)
			if n, err := e.TrySend(payload); n != seq || err != nil {
				t.Fatal(n, err)
			}
			payload[0] = 0
			f := p.want(t, wire.Data, seq, 0, 0)
			p.ack(seq, 0)
			stored := min(seq, 3) * 4
			if e.Stats().SendBufBytes != stored || quota.Used() != stored || f.body.StoredBytes() != 4 {
				t.Fatal(seq, e.Stats(), quota.Used())
			}
		}
		e.Detach()
		synctest.Wait()
		// Replace a full byte budget while detached. A single atomic batch
		// longer than N also overwrites the start of that same batch.
		if seq, err := e.TrySend(make([]byte, 4)); seq != 8 || err != nil {
			t.Fatal(seq, err)
		}
		if first, err := e.SendBatch(t.Context(), messages(5, 2)); first != 9 || err != nil {
			t.Fatal(first, err)
		}
		for i, seq := range []uint64{11, 12, 13} {
			if item := e.tx.lookup(seq); item.seq != seq || item.payload[0] != byte(i+3) {
				t.Fatalf("wrong history slot at %d", seq)
			}
		}
		if e.tx.floor != 10 || e.tx.entries != 3 || quota.Used() != 6 || e.Stats().Acked != 7 {
			t.Fatal(e.tx.floor, e.tx.entries, e.Stats(), quota.Used())
		}
		if _, err := e.Reserve(wire.Control{Ack: 7}); !errors.Is(err, session.CursorMismatch) || e.State() != session.StateDetached {
			t.Fatal(err, e.State())
		}
		if err := e.Close(t.Context()); err != nil || quota.Used() != 0 {
			t.Fatal(err, quota.Used())
		}
	})
}

func TestReplayCapacityNegotiation(t *testing.T) {
	l := session.DefaultLimits()
	codec, _ := wire.NewDataCodec(l.MaxPlain, l.MaxPlain, wire.None)
	e, err := NewEngine(session.ID{}, l, codec, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close(t.Context())
	if e.tx.history != session.DefaultReplayMessages {
		t.Fatal(e.tx.history)
	}
	l.ReplayMessages = -1
	if err := l.Validate(); err == nil {
		t.Fatal("accepted negative replay depth")
	}
	l.ReplayMessages = 3
	if _, err := NewEngine(session.ID{}, l, codec, NewBudget(2*l.MaxPlain), nil); !errors.Is(err, session.Incompatible) {
		t.Fatal(err)
	}
	l.ReplayMessages = 0
	other, err := NewEngine(session.ID{}, l, codec, NewBudget(2*l.MaxPlain), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(t.Context())
	if other.tx.history != 2 {
		t.Fatal(other.tx.history)
	}
}

func TestBlockedReaderPreservesBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReceiveMessages = 1
		e := testEngine(t, l, wire.None, nil, nil)
		defer e.Close(t.Context())
		p := newTap()
		startTap(t, e, p, 0, 0)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.data(1, nil)
		p.data(2, nil)
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.ACK, Ack: 1}}
		time.Sleep(2 * idleTimeout)
		if e.State() != session.StateActive || e.Stats().Received != 1 || e.Stats().Retransmits != 0 {
			t.Fatal(e.State(), e.Stats())
		}
		for _, seq := range []uint64{1, 2} {
			m, err := e.Recv(t.Context())
			if err != nil || m.Seq != seq {
				t.Fatal(m, err)
			}
		}
		if err := e.WaitAck(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
	})
}

func TestApplicationCloseDrainsAcrossResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		p := newTap()
		startTap(t, e, p, 0, 0)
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
		e := testEngine(t, limits, wire.None, nil, nil)
		p := newTap()
		startTap(t, e, p, 0, 0)
		s := e.Session()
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
		if st := s.(session.Diagnostics).Stats(); st.State != session.StateClosed || st.Enqueued != 1 || st.Acked != 0 || st.SendBufBytes != 0 {
			t.Fatal(st)
		}
	})
}
