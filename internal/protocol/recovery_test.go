package protocol

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type replayHandler struct {
	linkRecorder
	reconnect func(session.Session)
	message   func(context.Context, session.Session) error
	complete  func(session.Session)
}

func (h *replayHandler) OnReconnect(s session.Session) {
	h.linkRecorder.OnReconnect(s)
	if h.reconnect != nil {
		h.reconnect(s)
	}
}

func (h *replayHandler) OnMessage(ctx context.Context, s session.Session, _ []byte) error {
	return h.message(ctx, s)
}

func (h *replayHandler) OnResumeComplete(s session.Session) {
	h.events = append(h.events, "complete")
	if h.complete != nil {
		h.complete(s)
	}
}

func observeReplay(e *Engine, h *replayHandler) {
	events := e.Subscribe(nil)
	go events.Run(e.Session(), h, func(context.Context, session.Session) { h.events = append(h.events, "open") })
}

// Each READY advertises the local receiver. Neither a change to our receiver
// nor a piggybacked ACK can reopen the peer's paused receiver.
func TestResumeReadyFlow(t *testing.T) {
	for _, tc := range []struct {
		name        string
		local, peer wire.Kind
	}{
		{"client", wire.Ready, wire.ReadyOK},
		{"server", wire.ReadyOK, wire.Ready},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limits := session.DefaultLimits()
				limits.ReceiveMessages = 1
				e := testEngine(t, limits, wire.None, nil, nil)
				defer e.Close(t.Context())
				old := newTap()
				startTap(t, e, old, 0, 0)
				old.data(1, nil)
				old.want(t, wire.ACK, 0, 1, wire.Paused)
				e.Detach()
				if _, err := e.TrySend(nil); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Reserve(wire.Control{TxTried: 1}); err != nil {
					t.Fatal(err)
				}
				local := e.Ready(tc.local, 2)
				if local.Flags != wire.Paused || local.Ack != 1 || local.ReplayEnd != 1 {
					t.Fatal(local)
				}
				// The application drains the queue after the snapshot, without
				// an active writer that could report the change immediately.
				if _, err := e.Recv(t.Context()); err != nil {
					t.Fatal(err)
				}
				p := newTap()
				peer := wire.Control{Kind: tc.peer, Epoch: 2, Flags: wire.Paused, ReplayEnd: 1}
				if err := e.Commit(p, peer, local, time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				if tc.local == wire.ReadyOK {
					p.want(t, wire.ReadyOK, 0, 1, wire.Paused)
				}
				p.want(t, wire.ACK, 0, 1, 0)
				p.inject(wire.Control{Kind: wire.Pong})
				p.quiet(t)
				p.ack(0, 0)
				p.want(t, wire.Data, 1, 1, 0)
				p.quiet(t)
			})
		})
	}
}

func TestReplayCallbackSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 4
		e := testEngine(t, limits, wire.None, nil, nil)
		defer e.Close(t.Context())
		h := &replayHandler{
			reconnect: func(s session.Session) {
				if err := s.Send(t.Context(), []byte{2}); err != nil {
					t.Error(err)
				}
			},
			message: func(ctx context.Context, s session.Session) error {
				batch := s.(session.BatchSender)
				if err := batch.SendBatch(ctx, [][]byte{{3}, {4}, {5}}); !errors.Is(err, session.ErrWouldBlock) {
					t.Errorf("oversized for remaining slots: %v", err)
				}
				if err := batch.SendBatch(ctx, [][]byte{{3}, {4}}); err != nil {
					return err
				}
				if err := s.Send(ctx, nil); !errors.Is(err, session.ErrWouldBlock) {
					t.Errorf("blocked replay send: %v", err)
				}
				return nil
			},
			complete: func(s session.Session) {
				if err := s.TrySend([]byte{5}); err != nil {
					t.Error(err)
				}
			},
		}
		observeReplay(e, h)
		startTap(t, e, newTap(), 0, 0)
		e.Detach()
		if err := e.Session().TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.want(t, wire.Data, 1, 0, 0)
		p.data(1, nil)
		if f := p.want(t, wire.ResumeDone, 0, 1, 0); f.Epoch != 2 {
			t.Fatal(f)
		}
		p.ack(1, 0)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 7, Ack: 1})
		p.want(t, wire.ACK, 0, 1, 0)
		p.want(t, wire.Pong, 0, 1, 0)
		p.quiet(t)
		if e.State() != session.StateRecovering || e.Cursors().TxLast != 4 || !slices.Equal(h.events, []string{"open", "disconnect", "reconnect"}) {
			t.Fatal(h.events, e.Stats())
		}
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 1})
		for seq := uint64(2); seq <= 5; seq++ {
			f := p.want(t, wire.Data, seq, 1, 0)
			frame, err := f.body.AppendFrame(nil, seq, 1)
			if err != nil || len(frame) != 19 || frame[18] != byte(seq) {
				t.Fatal("out of order", seq, frame, err)
			}
		}
		if e.State() != session.StateActive || !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "complete"}) {
			t.Fatal(h.events, e.Stats())
		}
	})
}

func TestReplayWakesBlockedHandlerAndRejectsFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 1
		e := testEngine(t, limits, wire.None, nil, nil)
		defer e.Close(t.Context())
		// The callback blocks on the original link. Its message is already
		// acknowledged and will not be delivered again on the replacement.
		h := &replayHandler{message: func(ctx context.Context, s session.Session) error {
			return s.Send(ctx, nil)
		}}
		observeReplay(e, h)
		old := newTap()
		startTap(t, e, old, 0, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.data(1, nil)
		if e.Stats().Received != 1 || e.rx.handled != 0 {
			t.Fatal(e.Stats())
		}
		p := newTap()
		// Take over atomically so the waiting send cannot replace the only
		// replay slot while Detached, which would correctly reject the resume.
		if _, err := e.Reserve(wire.Control{TxTried: 1}); err != nil {
			t.Fatal(err)
		}
		if err := e.Commit(p, wire.Control{Kind: wire.ReadyOK, Epoch: 2, ReplayEnd: 1}, e.Ready(wire.Ready, 2), time.Time{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// A propagated send error terminates the session without a false DONE.
		if e.State() != session.StateClosed || !errors.Is(h.closed, session.ErrWouldBlock) || slices.Contains(h.events, "complete") {
			t.Fatal(h.events, h.closed, e.Stats())
		}
		for len(p.out) > 0 {
			if f := <-p.out; f.Kind == wire.ResumeDone {
				t.Fatal("acknowledged failed handler")
			}
		}
	})
}

func TestInvalidReplayFrames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		peerEnd uint64
		frame   ActiveFrame
	}{
		{"wrong_epoch", 0, ActiveFrame{Control: wire.Control{Kind: wire.ResumeDone, Epoch: 3, Ack: 1}}},
		{"short_ack", 0, ActiveFrame{Control: wire.Control{Kind: wire.ResumeDone, Epoch: 2}}},
		{"unsent_replay", 1, ActiveFrame{Control: wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 1}}},
		{"early_new_data", 0, ActiveFrame{Control: wire.Control{Kind: wire.Data, Ack: 1}, Message: wire.Received{Seq: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
				defer e.Close(t.Context())
				startTap(t, e, newTap(), 0, 0)
				e.Detach()
				if err := e.Session().TrySend(nil); err != nil {
					t.Fatal(err)
				}
				p := newTap()
				resumeTap(t, e, p, 2, 0, tc.peerEnd)
				p.want(t, wire.Data, 1, 0, 0)
				p.in <- tc.frame
				synctest.Wait()
				if s := e.Stats(); s.CloseReason != session.ProtocolError || s.Acked != 0 || s.Received != 0 {
					t.Fatal(s)
				}
			})
		})
	}
}

func TestReplayQueueAcrossFailedReadyAndPartialAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.ReplayMessages, limits.SendMessages, limits.InflightMessages = 2, 5, 1
		limits.MaxPlain, limits.SendBytes = 1, 5
		quota := NewBudget(5)
		e := testEngine(t, limits, wire.None, quota, nil)
		defer e.Close(t.Context())
		startTap(t, e, newTap(), 0, 0)
		e.Detach()
		if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Reserve(wire.Control{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendBatch(t.Context(), [][]byte{{3}, {4}}); err != nil {
			t.Fatal(err)
		}
		e.Abandon(context.DeadlineExceeded)
		if seq, err := e.TrySend([]byte{5}); seq != 5 || err != nil {
			t.Fatal(seq, err)
		}
		if _, err := e.Send(t.Context(), nil); err != session.ErrWouldBlock || quota.Used() != 5 {
			t.Fatal("overwrote reserved data while detached", err, quota.Used())
		}
		p := newTap()
		resumeTap(t, e, p, 3, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		p.ack(1, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		e.Detach()
		p = newTap()
		resumeTap(t, e, p, 4, 1, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.ack(2, 0)
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 4, Ack: 2})
		for seq := uint64(3); seq <= 5; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
			p.ack(seq, 0)
		}
		if quota.Used() != 2 || e.Stats().Acked != 5 {
			t.Fatal("queue did not return to rolling history", quota.Used(), e.Stats())
		}
	})
}

func TestReplayCallbackCloseWithDeferredReply(t *testing.T) {
	for _, name := range []string{"child", "background"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
				defer e.Close(t.Context())
				closed := make(chan error, 1)
				h := &replayHandler{message: func(ctx context.Context, s session.Session) error {
					if err := s.Send(ctx, []byte("deferred reply")); err != nil {
						return err
					}
					closeCtx := context.Background()
					if name == "child" {
						var cancel context.CancelFunc
						closeCtx, cancel = context.WithTimeout(ctx, time.Second)
						t.Cleanup(cancel)
					}
					closed <- s.Close(closeCtx)
					return nil
				}}
				observeReplay(e, h)
				startTap(t, e, newTap(), 0, 0)
				e.Detach()
				p := newTap()
				resumeTap(t, e, p, 2, 0, 1)
				p.data(1, nil)
				p.want(t, wire.ResumeDone, 0, 1, 0)
				if err := <-closed; !errors.Is(err, session.ErrWouldBlock) {
					t.Fatalf("close waited on its own reply or reported false delivery: %v", err)
				}
				if err := e.Session().TrySend(nil); err != session.Normal {
					t.Fatal("admitted a send after close", err)
				}
				p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
				p.want(t, wire.Data, 1, 1, 0)
				p.quiet(t)
				p.ack(1, 0)
				p.want(t, wire.Close, 0, 1, 0)
				p.Close()
			})
		})
	}
}

func TestReplayCallbackCloseHonorsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		observeReplay(e, &replayHandler{message: func(ctx context.Context, s session.Session) error {
			if err := s.TrySend([]byte("reply")); err != nil {
				return err
			}
			child, cancel := context.WithTimeout(ctx, time.Second)
			t.Cleanup(cancel)
			if err := s.Close(child); err != session.ErrWouldBlock {
				t.Errorf("close returned %v", err)
			}
			return nil
		}})
		startTap(t, e, newTap(), 0, 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.data(1, nil)
		p.want(t, wire.ResumeDone, 0, 1, 0)
		// The peer never confirms processing. The original deadline still
		// bounds the background drain and releases all pending storage.
		time.Sleep(time.Second)
		synctest.Wait()
		if st := e.Stats(); st.State != session.StateClosed || st.Acked != 0 || st.SendBufBytes != 0 {
			t.Fatal(st)
		}
	})
}

func TestReplayExternalCloseDrainsDeferredReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		release := make(chan struct{})
		observeReplay(e, &replayHandler{message: func(ctx context.Context, s session.Session) error {
			if err := s.Send(ctx, []byte("reply")); err != nil {
				return err
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}})
		startTap(t, e, newTap(), 0, 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.data(1, nil)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- e.Session().Close(ctx) }()
		p.quiet(t)
		close(release)
		p.want(t, wire.ResumeDone, 0, 1, 0)
		p.want(t, wire.Data, 1, 1, 0)
		p.quiet(t)
		p.ack(1, 0)
		p.want(t, wire.Close, 0, 1, 0)
		p.Close()
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	})
}

func TestResumeDoneOnlyOncePerRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
		defer e.Close(t.Context())
		h := new(replayHandler)
		observeReplay(e, h)
		startTap(t, e, newTap(), 0, 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		done := wire.Control{Kind: wire.ResumeDone, Epoch: 2}
		p.inject(done)
		p.inject(done)
		if e.Stats().CloseReason != session.ProtocolError || !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "complete", "close"}) {
			t.Fatal(h.events, e.Stats())
		}
	})
}

// An ordered transport may deliver the completion record before its local
// WriteControl returns. A peer can immediately follow its own DONE with DATA.
type heldDoneLink struct {
	*tapLink
	release chan struct{}
}

func (p *heldDoneLink) WriteControl(ctx context.Context, f wire.Control) error {
	if err := p.tapLink.WriteControl(ctx, f); err != nil || f.Kind != wire.ResumeDone {
		return err
	}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestResumeDoneWriteInFlight(t *testing.T) {
	for _, detach := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
			defer e.Close(t.Context())
			startTap(t, e, newTap(), 0, 0)
			e.Detach()
			if _, err := e.Reserve(wire.Control{}); err != nil {
				t.Fatal(err)
			}
			p := &heldDoneLink{newTap(), make(chan struct{})}
			if err := e.Commit(p, wire.Control{Kind: wire.ReadyOK, Epoch: 2}, e.Ready(wire.Ready, 2), time.Time{}); err != nil {
				t.Fatal(err)
			}
			p.want(t, wire.ResumeDone, 0, 0, 0)
			p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
			p.data(1, nil)
			if e.State() != session.StateRecovering || e.Stats().Received != 0 {
				t.Fatal("premature completion", e.Stats())
			}
			if detach {
				e.Detach()
				close(p.release)
				synctest.Wait()
				if e.State() != session.StateDetached || e.Stats().Received != 0 {
					t.Fatal("retired link committed", e.Stats())
				}
				return
			}
			close(p.release)
			synctest.Wait()
			if e.State() != session.StateActive || e.Stats().Received != 1 {
				t.Fatal("lost the first post-replay DATA", e.Stats())
			}
		})
	}
}
