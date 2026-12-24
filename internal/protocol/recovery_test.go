package protocol

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type replayHandler struct {
	linkRecorder
	message func(context.Context, session.Session) error
}

func reserveTest(t testing.TB, e *Engine, epoch uint64, peer Cursors) *PreparedResume {
	t.Helper()
	p, err := e.ReserveResume(epoch, peer)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (h *replayHandler) OnMessage(ctx context.Context, s session.Session, _ []byte) error {
	return h.message(ctx, s)
}

func (h *replayHandler) OnResumeComplete(s session.Session) {
	h.events = append(h.events, "complete")
}

func observeReplay(e *Engine, h *replayHandler) {
	events := e.Subscribe(nil)
	go events.Run(e.Session(), h)
}

func TestBindingRequiresHandshakeEpoch(t *testing.T) {
	e := testEngine(t, session.DefaultLimits(), wire.None)
	defer e.Close(t.Context())
	for _, epoch := range []uint64{0, 1, 2} {
		if _, err := e.ReserveResume(epoch, Cursors{}); err != session.ProtocolError {
			t.Fatalf("RESUME during OPEN epoch %d: %v", epoch, err)
		}
	}
	e.Detach()
	if err := e.CommitOpen(newTap()); err != session.ProtocolError {
		t.Fatal("accepted abandoned OPEN", err)
	}
	for _, epoch := range []uint64{0, 1} {
		if _, err := e.ReserveResume(epoch, Cursors{}); err != session.ProtocolError {
			t.Fatalf("RESUME epoch %d: %v", epoch, err)
		}
	}
}

func TestOpenRejectsPendingGap(t *testing.T) {
	limits := session.DefaultLimits()
	limits.ReplayMessages = 1
	e := testEngine(t, limits, wire.None)
	defer e.Close(t.Context())
	if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
		t.Fatal(err)
	}
	if err := e.CommitOpen(newTap()); err != session.CursorMismatch || e.State() != session.StateOpening {
		t.Fatal(err, e.Stats())
	}
}

func TestOpenCannotReplaceBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		first := newTap()
		startTap(t, e, first)
		if err := e.CommitOpen(newTap()); err != session.ProtocolError {
			t.Fatal(err)
		}
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		first.want(t, wire.Data, 1, 0, 0)
	})
}

// 预留绑定后取出队列中的消息，不改变已承诺的游标，也不触发额外的 ACK。
func TestResumeReadyUsesAttemptedBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.ReceiveMessages = 1
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old)
		old.data(1, nil)
		e.Detach()
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		prepared, err := e.ReserveResume(2, Cursors{TxTried: 1})
		if err != nil || prepared.Local != (Cursors{Rx: 1, TxLast: 1}) || e.State() != session.StateDetached {
			t.Fatal(prepared, err, e.State())
		}
		if _, err := e.Recv(t.Context()); err != nil {
			t.Fatal(err)
		}
		p := newTap()
		if err := prepared.Commit(p); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 1, 0)
		if _, err := e.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 2, 1, 0)
	})
}

func TestReplayWakesBlockedHandlerAndRejectsFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages, limits.ReplayMessages = 1, 2
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		// 回调在原链路上阻塞。它正在处理的消息已获确认，更换链路后不会重复交付。
		h := &replayHandler{message: func(ctx context.Context, s session.Session) error {
			return s.Send(ctx, nil)
		}}
		observeReplay(e, h)
		old := newTap()
		old.gate = make(chan struct{})
		startTap(t, e, old)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.data(1, nil)
		if e.Stats().Received != 1 {
			t.Fatal(e.Stats())
		}
		// 接管旧链路会在新绑定提交前唤醒阻塞的回调。
		// 如果回调将错误返回给上层，恢复就会中止。
		prepared, err := e.ReserveResume(2, Cursors{TxTried: 1})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// 回调返回发送错误后，会话应结束，且不能报告恢复成功。
		if e.State() != session.StateClosed || !errors.Is(h.closed, session.ErrWouldBlock) || slices.Contains(h.events, "complete") {
			t.Fatal(h.events, h.closed, e.Stats())
		}
		if err := prepared.Commit(newTap()); err != session.Normal {
			t.Fatal(err)
		}
	})
}

func TestReserveKeepsReplayOnlyForCurrentHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.ReplayMessages = 2
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old)
		if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.want(t, wire.Data, 2, 0, 0)
		second := e.tx.lookup(2)
		peer := Cursors{Rx: 1}
		p, err := e.ReserveResume(2, peer)
		if err != nil || len(p.replay) != 1 || p.replay[0] != second {
			t.Fatal("missing original replay entry", p, err)
		}
		if _, err := e.SendBatch(t.Context(), [][]byte{{3}, {4}}); err != nil {
			t.Fatal(err)
		}
		link := newTap()
		if err := p.Replay(t.Context(), link); err != nil {
			t.Fatal(err)
		}
		link.want(t, wire.Data, 2, 0, 0)
		if err := p.CheckReady(); err != nil || e.tx.lookup(2) != nil || e.Stats().Acked != 0 {
			t.Fatal(err, e.Stats())
		}
		// 本轮握手未提交。下轮必须按当前历史重新校验，不能借用上轮的引用。
		if _, err := e.ReserveResume(3, peer); err != session.CursorMismatch {
			t.Fatal(err)
		}
	})
}

func TestReplayQueueAcrossFailedReadyAndPartialAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.ReplayMessages, limits.SendMessages = 5, 3
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old)
		if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.want(t, wire.Data, 2, 0, 0)
		e.Detach()
		if _, err := e.ReserveResume(2, Cursors{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendBatch(t.Context(), [][]byte{{3}, {4}}); err != nil {
			t.Fatal(err)
		}
		// 未提交的预留随握手丢弃，队列仍可在离线期间追加。
		if seq, err := e.TrySend([]byte{5}); seq != 5 || err != nil {
			t.Fatal(seq, err)
		}
		if _, err := e.Send(t.Context(), nil); err != session.ErrWouldBlock || e.Stats().SendBufBytes != 5 {
			t.Fatal("overwrote reserved data while detached", err, e.Stats().SendBufBytes)
		}
		p := newTap()
		failed := reserveTest(t, e, 3, Cursors{})
		if err := failed.Replay(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 1, 0, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.quiet(t)
		// 应答丢失。下一轮对端只报告收到 1，必须重发 2，并拒绝上轮的迟到提交。
		p = newTap()
		current := reserveTest(t, e, 4, Cursors{Rx: 1})
		if err := failed.Commit(newTap()); err != session.ProtocolError {
			t.Fatal(err)
		}
		if err := current.Replay(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, 2, 0, 0)
		p.quiet(t)
		if err := current.Commit(p); err != nil {
			t.Fatal(err)
		}
		for seq := uint64(3); seq <= 5; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
			p.pong(seq)
		}
		if s := e.Stats(); s.SendBufBytes != 5 || s.Acked != 5 || s.Inflight != 0 {
			t.Fatal(s)
		}
	})
}

func TestReplayExceedsSendLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const depth = 12
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = 1, depth
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old)
		for seq := uint64(1); seq <= depth; seq++ {
			if _, err := e.TrySend(nil); err != nil {
				t.Fatal(err)
			}
			old.want(t, wire.Data, seq, 0, 0)
		}
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		for seq := uint64(1); seq <= depth; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
		}
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.want(t, wire.Data, depth+1, 0, 0)
		if s := e.Stats(); s.Retransmits != depth || s.State != session.StateActive {
			t.Fatal(s)
		}
	})
}

// 握手只等待接收入队。业务回调可以在离线状态下排队回复，提交后再首发。
func TestReplayDoesNotWaitForHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		release := make(chan struct{})
		h := &replayHandler{message: func(ctx context.Context, s session.Session) error {
			if err := s.Send(ctx, []byte{9}); err != nil {
				return err
			}
			<-release
			return nil
		}}
		observeReplay(e, h)
		startTap(t, e, newTap())
		p := reserveTest(t, e, 2, Cursors{TxTried: 1})
		link := newTap()
		link.data(1, nil)
		if err := p.Replay(t.Context(), link); err != nil {
			t.Fatal(err)
		}
		link.quiet(t)
		if s := e.Stats(); s.State != session.StateDetached || s.Received != 1 || s.Enqueued != 1 || s.Sent != 0 {
			t.Fatal(s)
		}
		if err := p.Commit(link); err != nil {
			t.Fatal(err)
		}
		link.want(t, wire.Data, 1, 1, 0)
		if !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "complete"}) {
			t.Fatal(h.events)
		}
		close(release)
	})
}

func TestReplayInterruptedReceiveKeepsProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		startTap(t, e, newTap())
		p := reserveTest(t, e, 2, Cursors{TxTried: 3})
		first := newTap()
		first.data(1, nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := p.Replay(ctx, first); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		if err := p.Commit(first); err != session.ProtocolError {
			t.Fatal(err)
		}
		if cur := e.Cursors(); cur.Rx != 1 || e.State() != session.StateDetached {
			t.Fatal(cur, e.State())
		}
		second := newTap()
		second.data(2, nil)
		second.data(3, nil)
		resumeTap(t, e, second, 3, 0, 3)
		for seq := uint64(1); seq <= 3; seq++ {
			if m, err := e.Recv(t.Context()); err != nil || m.Seq != seq {
				t.Fatal(m, err)
			}
		}
		if _, err := e.ReserveResume(4, Cursors{TxTried: 2}); err != session.CursorMismatch || e.State() != session.StateActive {
			t.Fatal(err, e.State())
		}
	})
}

func TestInvalidReplayFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		f    wire.Packet
		want error
	}{
		{"gap", wire.Packet{Type: wire.TypeApp, Seq: 2}, session.ProtocolError},
		{"future_ack", wire.Packet{Type: wire.TypeApp, Ack: 2, Seq: 1}, session.ProtocolError},
		{"early_ready", wire.NewReadyPacket(2, 0), wire.ErrInvalidFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None)
				defer e.Close(t.Context())
				old := newTap()
				startTap(t, e, old)
				if _, err := e.TrySend(nil); err != nil {
					t.Fatal(err)
				}
				old.want(t, wire.Data, 1, 0, 0)
				p := reserveTest(t, e, 2, Cursors{TxTried: 1})
				link := newTap()
				link.gate = make(chan struct{})
				// 接收出错须取消被阻塞的写入，返回前回收写协程。
				done := make(chan error, 1)
				go func() { done <- p.Replay(t.Context(), link) }()
				link.want(t, wire.Data, 1, 0, 0)
				link.in <- tc.f
				if err := <-done; err != tc.want {
					t.Fatal(err)
				}
				if s := e.Stats(); s.State != session.StateDetached || s.Received != 0 || s.Acked != 0 || s.Retransmits != 0 {
					t.Fatal(s)
				}
			})
		})
	}
}

// 无缓冲记录链路保证写入必须等到对端开始读取。两个方向先写后读会互相阻塞。
type replayPipe struct{ in, out chan []byte }

func (l replayPipe) ReadRecord(ctx context.Context) ([]byte, error) {
	select {
	case frame := <-l.in:
		return frame, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (l replayPipe) WriteRecord(ctx context.Context, b []byte) error {
	select {
	case l.out <- b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (l replayPipe) Close() error { return nil }

// 即使编号与调用方的预期相同，握手也只接受会话类型的握手消息。
func TestCandidateRequiresSessionHandshake(t *testing.T) {
	in := make(chan []byte, 1)
	b := &Binding{channel: replayPipe{in: in}}
	for _, p := range []wire.Packet{
		wire.NewAppPacket(1, 7, wire.Open, nil),
		wire.NewPingPacket(2, 7), wire.NewPongPacket(2, 7),
		wire.NewClosePacket(session.Normal, 7), wire.NewCloseOKPacket(7),
	} {
		record, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		in <- record
		got, err := b.ReadCandidate(t.Context(), p.MsgID)
		if !errors.Is(err, wire.ErrInvalidFrame) || got.Type != 0 || got.Ack != 0 || got.Payload != nil {
			t.Fatalf("unexpected handshake packet %x/%x: %+v, %v", p.Type, p.MsgID, got, err)
		}
	}
}

func TestHeartbeatRequiresActiveBinding(t *testing.T) {
	in := make(chan []byte, 1)
	b := &Binding{channel: replayPipe{in: in}}
	for _, p := range []wire.Packet{wire.NewPingPacket(0, 7), wire.NewPongPacket(1, 7)} {
		record, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		in <- record
		if got, err := b.readReplay(t.Context(), nil); !errors.Is(err, wire.ErrInvalidFrame) || got.Ack != 0 {
			t.Fatalf("heartbeat during replay: %+v, %v", got, err)
		}
		in <- record
		got, err := b.ReadActive(t.Context(), nil)
		if err != nil || got.Type != wire.TypeSession || got.MsgID != p.MsgID || got.Ack != p.Ack || got.PingID() != p.PingID() {
			t.Fatalf("active heartbeat: %+v, %v", got, err)
		}
	}
}

// 业务编号不支持、DATA 超限或解压失败时，首发和补发都不能采纳其中的 ACK。
func TestBindingRejectsInvalidDataBeforeACK(t *testing.T) {
	codec, err := wire.NewDataCodec(8, wire.LZ4)
	if err != nil {
		t.Fatal(err)
	}
	in := make(chan []byte, 1)
	b := &Binding{channel: replayPipe{in: in}}
	for _, packet := range []wire.Packet{
		wire.NewAppPacket(1, 7, wire.Reject, nil),
		{Type: wire.TypeApp, Seq: 1, Ack: 7, Payload: make([]byte, 9)},
		{Type: wire.TypeApp, Seq: 1, Ack: 7, Flags: wire.FlagCompressed, Payload: []byte{0, 8, 0xff}},
	} {
		record, err := packet.Encode()
		if err != nil {
			t.Fatal(err)
		}
		for _, read := range []func(context.Context, *wire.DataCodec) (wire.Packet, error){b.ReadActive, b.readReplay} {
			in <- record
			got, err := read(t.Context(), codec)
			if !errors.Is(err, wire.ErrInvalidFrame) || got.Ack != 0 || got.Seq != 0 || got.Payload != nil {
				t.Fatalf("invalid DATA exposed %+v, err=%v", got, err)
			}
		}
	}
}

func TestReplayFullDuplex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		up, down := make(chan []byte), make(chan []byte)
		engines := []*Engine{testEngine(t, session.DefaultLimits(), wire.LZ4), testEngine(t, session.DefaultLimits(), wire.LZ4)}
		for _, e := range engines {
			defer e.Close(t.Context())
			old := newTap()
			startTap(t, e, old)
			if _, err := e.SendBatch(ctx, messages(3, 512)); err != nil {
				t.Fatal(err)
			}
			for seq := uint64(1); seq <= 3; seq++ {
				old.want(t, wire.Data, seq, 0, wire.FlagCompressed)
			}
			e.Detach()
		}
		links := []*Binding{{channel: replayPipe{down, up}}, {channel: replayPipe{up, down}}}
		done := make(chan error, 2)
		for i, e := range engines {
			p := reserveTest(t, e, 2, Cursors{TxTried: 3})
			go func() { done <- p.Replay(ctx, links[i]) }()
		}
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		for _, e := range engines {
			if s := e.Stats(); s.State != session.StateDetached || s.Retransmits != 3 || s.Acked != 0 || s.Received != 3 {
				t.Fatal(s)
			}
			for seq := uint64(1); seq <= 3; seq++ {
				if msg, err := e.Recv(ctx); err != nil || msg.Seq != seq || len(msg.Payload) != 512 || msg.Payload[0] != byte(seq) {
					t.Fatal(msg.Seq, err)
				}
			}
		}
	})
}

func TestReplayWriteFailureCancelsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		p := reserveTest(t, e, 2, Cursors{TxTried: 1})
		if err := p.Replay(t.Context(), failingWrite{newTap()}); err != io.ErrUnexpectedEOF {
			t.Fatal(err)
		}
		if err := p.Commit(newTap()); err != session.ProtocolError {
			t.Fatal(err)
		}
		if s := e.Stats(); s.State != session.StateDetached || s.Retransmits != 0 || s.Acked != 0 {
			t.Fatal(s)
		}
	})
}

func TestCommitRechecksPendingAfterReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.ReplayMessages = 1
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		startTap(t, e, newTap())
		p := reserveTest(t, e, 2, Cursors{})
		if err := p.CheckReady(); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
			t.Fatal(err)
		}
		if err := p.Commit(newTap()); err != session.CursorMismatch || e.State() != session.StateDetached {
			t.Fatal(err, e.Stats())
		}
	})
}
