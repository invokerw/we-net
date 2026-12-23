package protocol

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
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
	go events.Run(e.Session(), h)
}

// 在 READY 和 Commit 之间取出队列中的消息不应触发额外的 ACK。
func TestResumeReadyUsesAttemptedBoundary(t *testing.T) {
	for _, tc := range []struct {
		name        string
		local, peer wire.Kind
	}{{"client", wire.Ready, wire.ReadyOK}, {"server", wire.ReadyOK, wire.Ready}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limits := session.DefaultLimits()
				limits.ReceiveMessages = 1
				e := testEngine(t, limits, wire.None)
				defer e.Close(t.Context())
				old := newTap()
				startTap(t, e, old, 0)
				old.data(1, nil)
				e.Detach()
				if _, err := e.TrySend(nil); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Reserve(wire.Control{TxTried: 1}); err != nil {
					t.Fatal(err)
				}
				local := e.Ready(tc.local, 2)
				if local.Flags != 0 || local.Ack != 1 || local.ReplayEnd != 0 {
					t.Fatal(local)
				}
				if _, err := e.Recv(t.Context()); err != nil {
					t.Fatal(err)
				}
				p := newTap()
				peer := wire.Control{Kind: tc.peer, Epoch: 2, ReplayEnd: 2}
				if err := e.Commit(p, peer, local, time.Time{}); err != session.ProtocolError {
					t.Fatal("accepted changed peer boundary", err)
				}
				peer.ReplayEnd = 1
				if err := e.Commit(p, peer, local, time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				if tc.local == wire.ReadyOK {
					p.want(t, wire.ReadyOK, 0, 1, 0)
				}
				p.quiet(t)
				if _, err := e.Send(t.Context(), nil); err != nil {
					t.Fatal(err)
				}
				p.quiet(t)
			})
		})
	}
}

func TestReplayCallbackSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.DefaultLimits()
		limits.SendMessages = 3
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		h := &replayHandler{
			complete: func(s session.Session) {
				if err := s.Send(t.Context(), []byte{5}); err != nil {
					t.Error(err)
				}
			},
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
		}
		observeReplay(e, h)
		old := newTap()
		startTap(t, e, old, 0)
		if err := e.Session().TrySend([]byte{1}); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.want(t, wire.Data, 1, 0, 0)
		p.data(1, nil)
		if f := p.want(t, wire.ResumeDone, 0, 1, 0); f.Epoch != 2 {
			t.Fatal(f)
		}
		p.inject(wire.Control{Kind: wire.Ping, PingID: 7, Ack: 1})
		p.want(t, wire.Pong, 0, 1, 0)
		p.quiet(t)
		if s := e.Stats(); s.State != session.StateRecovering || s.Acked != 1 || s.Enqueued != 4 || !slices.Equal(h.events, []string{"open", "disconnect", "reconnect"}) {
			t.Fatal(h.events, s)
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
		startTap(t, e, old, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.data(1, nil)
		if e.Stats().Received != 1 || e.rx.handled != 0 {
			t.Fatal(e.Stats())
		}
		// 接管旧链路会在新绑定提交前唤醒阻塞的回调。
		// 如果回调将错误返回给上层，恢复就会中止。
		if _, err := e.Reserve(wire.Control{TxTried: 1}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// 回调返回发送错误后，会话应结束，且不能误发 DONE。
		if e.State() != session.StateClosed || !errors.Is(h.closed, session.ErrWouldBlock) || slices.Contains(h.events, "complete") {
			t.Fatal(h.events, h.closed, e.Stats())
		}
		if err := e.Commit(newTap(), wire.Control{Kind: wire.ReadyOK, Epoch: 2, ReplayEnd: 1}, e.Ready(wire.Ready, 2), time.Time{}); err != session.Normal {
			t.Fatal(err)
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
				e := testEngine(t, session.DefaultLimits(), wire.None)
				defer e.Close(t.Context())
				old := newTap()
				startTap(t, e, old, 0)
				if err := e.Session().TrySend(nil); err != nil {
					t.Fatal(err)
				}
				old.want(t, wire.Data, 1, 0, 0)
				e.Detach()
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
		limits.ReplayMessages, limits.SendMessages = 5, 3
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old, 0)
		if _, err := e.SendBatch(t.Context(), messages(2, 1)); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.want(t, wire.Data, 2, 0, 0)
		e.Detach()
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
		if _, err := e.Send(t.Context(), nil); err != session.ErrWouldBlock || e.Stats().SendBufBytes != 5 {
			t.Fatal("overwrote reserved data while detached", err, e.Stats().SendBufBytes)
		}
		p := newTap()
		resumeTap(t, e, p, 3, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		p.pong(1)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		e.Detach()
		p = newTap()
		resumeTap(t, e, p, 4, 1, 0)
		p.want(t, wire.Data, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.pong(2)
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 4, Ack: 2})
		for seq := uint64(3); seq <= 5; seq++ {
			p.want(t, wire.Data, seq, 0, 0)
			p.pong(seq)
		}
		if s := e.Stats(); s.SendBufBytes != 5 || s.Acked != 5 || s.Inflight != 0 {
			t.Fatal(s)
		}
	})
}

func TestResumePeerBoundaryAcrossAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		var delivered int
		observeReplay(e, &replayHandler{message: func(context.Context, session.Session) error {
			delivered++
			return nil
		}})
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 3)
		p.data(1, nil)
		// 若接管请求中的补发截止序号回退，当前绑定必须保持不变。
		if _, err := e.Reserve(wire.Control{TxTried: 2}); err != session.CursorMismatch || e.State() != session.StateRecovering {
			t.Fatal("regressing takeover", err, e.Stats())
		}
		e.Detach()
		// 放弃预留不能提高或清除已提交的补发截止序号。
		if _, err := e.Reserve(wire.Control{TxTried: 100}); err != nil {
			t.Fatal(err)
		}
		e.Abandon(context.Canceled)
		if _, err := e.Reserve(wire.Control{TxTried: 1}); err != session.CursorMismatch {
			t.Fatal("accepted a truncated replay", err)
		}
		p = newTap()
		resumeTap(t, e, p, 4, 0, 3)
		p.data(2, nil)
		p.quiet(t)
		p.data(3, nil)
		p.want(t, wire.ResumeDone, 0, 3, 0)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 4})
		if delivered != 3 || e.State() != session.StateActive {
			t.Fatal(delivered, e.Stats())
		}
		e.Detach()
		resumeTap(t, e, newTap(), 5, 0, 4)
	})
}

func TestReplayCallbackCloseInterruptedByDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		closed := make(chan error, 1)
		observeReplay(e, &replayHandler{message: func(ctx context.Context, s session.Session) error {
			if err := s.Send(ctx, []byte("reply")); err != nil {
				return err
			}
			closed <- s.Close(ctx)
			return nil
		}})
		// 收到序号 1 的 DATA 对应的 ACK 后，仍然阻塞 WriteData。
		// 调用 Close 时链路仍然在线，回复消息还在等待首次写出。
		old := newTap()
		old.gate = make(chan struct{})
		startTap(t, e, old, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.pong(1)
		old.data(1, nil)
		if c := e.Cursors(); c.TxLast != 2 || c.TxTried != 1 || len(closed) != 0 {
			t.Fatal("expected a synchronous drain on the original link", c)
		}
		e.Detach()
		synctest.Wait()
		if len(closed) != 1 || <-closed != session.ErrWouldBlock || e.rx.handled != 1 {
			t.Fatal("Close did not release OnMessage on disconnect", e.Stats())
		}
		p := newTap()
		resumeTap(t, e, p, 2, 1, 1)
		p.want(t, wire.ResumeDone, 0, 1, 0)
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 1})
		p.want(t, wire.Data, 2, 1, 0)
		p.replyToClose(t, session.Normal, 1, 2)
		synctest.Wait()
		if st := e.Stats(); st.Acked != 2 || st.State != session.StateClosed || st.SendBufBytes != 0 {
			t.Fatal(st)
		}
	})
}

func TestReplayCallbackCloseWaitsForAttemptedData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		closed := make(chan error, 1)
		observeReplay(e, &replayHandler{message: func(ctx context.Context, s session.Session) error {
			closed <- s.Close(ctx)
			return nil
		}})
		old := newTap()
		startTap(t, e, old, 0)
		if err := e.Session().TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.want(t, wire.Data, 1, 0, 0)
		p.data(1, nil)
		// 补发消息的 CLOSE_OK 无需等待此回调返回。
		p.replyToClose(t, session.Normal, 1, 1)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	})
}

func TestCloseBeforeLocalDoneRejectsNewData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.data(1, nil)
		// 本端尚未处理完第 1 条，只发送 CLOSE。对端的 DONE 单独到达不能放行第 2 条。
		closed := make(chan error, 1)
		go func() { closed <- e.Session().Close(t.Context()) }()
		p.want(t, wire.Close, 0, 1, 0)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
		if e.State() != session.StateRecovering {
			t.Fatal(e.Stats())
		}
		p.data(2, nil)
		if err := <-closed; err != session.ProtocolError || e.Stats().Received != 1 {
			t.Fatal(err, e.Stats())
		}
		p.quiet(t)
	})
}

func TestReplayCallbackCloseWithDeferredReply(t *testing.T) {
	for _, name := range []string{"child", "background"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None)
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
				startTap(t, e, newTap(), 0)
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
				p.replyToClose(t, session.Normal, 1, 1)
			})
		})
	}
}

func TestReplayCallbackCloseHonorsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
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
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		p.data(1, nil)
		p.want(t, wire.ResumeDone, 0, 1, 0)
		// 对端始终未确认处理完成。后台排空仍受原截止时间约束，
		// 到期时必须释放所有待发消息占用的内存。
		time.Sleep(time.Second)
		synctest.Wait()
		if st := e.Stats(); st.State != session.StateClosed || st.Acked != 0 || st.SendBufBytes != 0 {
			t.Fatal(st)
		}
	})
}

func TestReplayExternalCloseDrainsDeferredReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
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
		startTap(t, e, newTap(), 0)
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
		p.replyToClose(t, session.Normal, 1, 1)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	})
}

func TestResumeTimeoutDespiteHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		var log bytes.Buffer
		e.SetLogger(slog.New(slog.NewTextHandler(&log, nil)))
		h := new(replayHandler)
		observeReplay(e, h)
		startTap(t, e, newTap(), 0)
		e.Detach()
		if err := e.Session().TrySend([]byte("private-reply")); err != nil {
			t.Fatal(err)
		}
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		// 对端仍有响应，但始终不发送 DONE。
		p.keepAlive(t, resumeTimeout-time.Nanosecond, 0)
		time.Sleep(time.Nanosecond)
		if f := p.want(t, wire.Close, 0, 0, 0); f.Reason != session.SessionGone {
			t.Fatal(f)
		}
		if st := e.Stats(); st.State != session.StateClosed || st.Sent != 0 || st.SendBufBytes != 0 || st.CloseReason != session.SessionGone {
			t.Fatal(st)
		}
		if _, err := e.Reserve(wire.Control{}); err != session.SessionGone {
			t.Fatal("resumed expired session", err)
		}
		if h.closed != session.SessionGone || !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "close"}) {
			t.Fatal(h.events, h.closed)
		}
		line := log.String()
		if strings.Count(line, "level=WARN") != 1 || !strings.Contains(line, "epoch=2") ||
			!strings.Contains(line, "local_done=true peer_done=false") || strings.Contains(line, "private-reply") {
			t.Fatal(line)
		}
	})
}

func TestResumeTimeoutWhileHandlingReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		h := &replayHandler{message: func(ctx context.Context, s session.Session) error {
			if err := s.Send(ctx, []byte("pending")); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		observeReplay(e, h)
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 1)
		// 恢复时限过半时收到消息并回复探测，不能给尚未返回的回调再增加 10 秒。
		p.keepAlive(t, resumeTimeout/2, 0)
		p.data(1, nil)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
		p.inject(wire.Control{Kind: wire.Ping})
		p.want(t, wire.Pong, 0, 1, 0)
		p.keepAlive(t, resumeTimeout/2-time.Nanosecond, 1)
		time.Sleep(time.Nanosecond)
		if f := p.want(t, wire.Close, 0, 1, 0); f.Reason != session.SessionGone {
			t.Fatal(f)
		}
		if final := e.Session().Stats(); final.Acked != 0 || final.CloseReason != session.SessionGone || h.closed != session.SessionGone {
			t.Fatal("unexpected recovery timeout", h.closed, final)
		}
	})
}

func TestResumeTimeoutOnlyAppliesToCurrentRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		startTap(t, e, newTap(), 0)
		e.Detach()
		resumeTap(t, e, newTap(), 2, 0, 0)
		time.Sleep(resumeTimeout * 3 / 4)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 3, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		time.Sleep(resumeTimeout / 2)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 3})
		time.Sleep(resumeTimeout)
		synctest.Wait()
		if e.State() != session.StateActive {
			t.Fatal(e.Stats())
		}
	})
}

func TestResumeDoneOnlyOncePerRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		h := new(replayHandler)
		observeReplay(e, h)
		startTap(t, e, newTap(), 0)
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

// 有序传输可能在本端 WriteControl 返回前就把 DONE 交付给对端。
// 对端发出自己的 DONE 后，可以立即发送 DATA。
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

func resumeWithHeldDone(t *testing.T, e *Engine) *heldDoneLink {
	t.Helper()
	startTap(t, e, newTap(), 0)
	e.Detach()
	if _, err := e.Reserve(wire.Control{}); err != nil {
		t.Fatal(err)
	}
	p := &heldDoneLink{newTap(), make(chan struct{})}
	if err := e.Commit(p, wire.Control{Kind: wire.ReadyOK, Epoch: 2}, e.Ready(wire.Ready, 2), time.Time{}); err != nil {
		t.Fatal(err)
	}
	p.want(t, wire.ResumeDone, 0, 0, 0)
	return p
}

func TestResumeDoneImmediatelyFollowedByData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)

		// 读协程可以连续读到两帧，不能要求 timerLoop 恰好在两次读取之间运行。
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.ResumeDone, Epoch: 2}}
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.Data}, Message: wire.Received{Seq: 1}}
		synctest.Wait()
		if s := e.Stats(); s.State != session.StateActive || s.Received != 1 {
			t.Fatal(s)
		}
		p.quiet(t)
	})
}

func TestResumeDoneImmediatelyFollowedByClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		h := new(replayHandler)
		observeReplay(e, h)
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)

		// 本端 DONE 已写成功，对端紧接着发来的 CLOSE 不能跳过恢复完成事件。
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.ResumeDone, Epoch: 2}}
		p.in <- ActiveFrame{Control: wire.Control{Kind: wire.Close, Reason: session.Normal}}
		p.want(t, wire.CloseOK, 0, 0, 0)
		if !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "complete", "close"}) {
			t.Fatal(h.events)
		}
		p.quiet(t)
	})
}

func TestResumeDoneWriteInFlight(t *testing.T) {
	for _, detach := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			e := testEngine(t, session.DefaultLimits(), wire.None)
			defer e.Close(t.Context())
			p := resumeWithHeldDone(t, e)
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

func TestSimultaneousCloseWithQueuedDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old, 0)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		e.Detach()
		p := newTap()
		p.gate = make(chan struct{})
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		closed := make(chan error, 1)
		go func() { closed <- e.Session().Close(t.Context()) }()
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.Ping, PingID: 1})
		p.inject(wire.Control{Kind: wire.Close, Reason: session.Normal, Ack: 1})
		close(p.gate)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.want(t, wire.Close, 0, 0, 0)
		p.want(t, wire.CloseOK, 0, 0, 0)
		if len(closed) != 0 {
			t.Fatal("peer CLOSE substituted for CLOSE_OK")
		}
		p.inject(wire.Control{Kind: wire.CloseOK, Ack: 1})
		p.Close()
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		p.quiet(t)
	})
}

func TestCloseDuringResumeDone(t *testing.T) {
	for _, timing := range []string{"during_write", "after_close"} {
		t.Run(timing, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := testEngine(t, session.DefaultLimits(), wire.None)
				defer e.Close(t.Context())
				p := resumeWithHeldDone(t, e)
				closed := make(chan error, 1)
				go func() { closed <- e.Session().Close(t.Context()) }()
				p.quiet(t)
				done := wire.Control{Kind: wire.ResumeDone, Epoch: 2}
				if timing == "during_write" {
					p.inject(done)
					p.data(1, nil)
					if s := e.Stats(); s.Received != 0 || s.State != session.StateRecovering {
						t.Fatal(s)
					}
				}
				close(p.release)
				synctest.Wait()
				// 新 DATA 和 CLOSE 可同时交给读写协程，CLOSE 可能已经捎带其 ACK。
				select {
				case f := <-p.out:
					if f.Kind != wire.Close || f.Reason != session.Normal || f.Ack > 1 {
						t.Fatal(f)
					}
				default:
					t.Fatal("missing CLOSE after DONE")
				}
				if timing == "after_close" {
					p.inject(done)
					p.data(1, nil)
				}
				if s := e.Stats(); s.Received != 1 || s.State != session.StateActive {
					t.Fatal(s)
				}
				if _, err := e.TrySend(nil); err != session.Normal {
					t.Fatal("send reopened during drain", err)
				}
				p.inject(wire.Control{Kind: wire.Ping, PingID: 1})
				p.quiet(t)
				p.inject(wire.Control{Kind: wire.CloseOK})
				if err := <-closed; err != nil {
					t.Fatal(err)
				}
				p.quiet(t)
			})
		})
	}
}

// 延后发送的消息对应的 ACK 可能晚于对端补发结束后的第一批新消息到达。
// 即使只有一个待发槽位，回调也能在收到该 ACK 前回复。
func TestDuplexReplyAfterResumeWithoutACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limits := session.Limits{SendMessages: 1, ReceiveMessages: 1, ReplayMessages: 4}
		e := testEngine(t, limits, wire.None)
		defer e.Close(t.Context())
		observeReplay(e, &replayHandler{message: func(ctx context.Context, s session.Session) error { return s.Send(ctx, []byte("reply")) }})
		startTap(t, e, newTap(), 0)
		e.Detach()
		if err := e.Session().TrySend([]byte("deferred")); err != nil {
			t.Fatal(err)
		}
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
		p.want(t, wire.Data, 1, 0, 0)
		for seq := uint64(1); seq <= 3; seq++ {
			p.data(seq, nil)
			p.want(t, wire.Data, seq+1, seq, 0)
		}
		before := e.Stats()
		if e.rx.handled != 3 || before.Inflight != 4 {
			t.Fatal(before)
		}
		p.pong(4)
		if st := e.Stats(); st.State != session.StateActive || st.Acked != 4 || st.SendBufBytes != before.SendBufBytes || st.Retransmits != 0 {
			t.Fatal(st)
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
		startTap(t, e, old, 0)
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
		p.want(t, wire.ResumeDone, 0, 0, 0)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		p.quiet(t)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: depth})
		p.want(t, wire.Data, depth+1, 0, 0)
		if s := e.Stats(); s.Retransmits != depth || s.State != session.StateActive {
			t.Fatal(s)
		}
	})
}

// 本轮补发已交给 writeCh。新消息即使覆盖补发历史，也不能改变本轮补发内容。
func TestReplaySurvivesHistoryOverwriteAfterCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = 2, 2
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old, 0)
		if _, err := e.SendBatch(t.Context(), [][]byte{{1}, {2, 2}}); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		old.want(t, wire.Data, 2, 0, 0)
		e.Detach()

		p := newTap()
		p.gate = make(chan struct{})
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		if _, err := e.SendBatch(t.Context(), [][]byte{{3}, {4}}); err != nil {
			t.Fatal(err)
		}
		if s := e.Stats(); s.SendBufBytes != 4 || s.Retransmits != 0 || s.Inflight != 2 {
			t.Fatal(s)
		}
		close(p.gate)
		f := p.want(t, wire.Data, 2, 0, 0)
		frame, err := f.body.AppendFrame(nil, 2, 0)
		if err != nil || len(frame) != 20 || frame[18] != 2 || frame[19] != 2 {
			t.Fatal(frame, err)
		}
		p.want(t, wire.ResumeDone, 0, 0, 0)
		p.quiet(t)
		if s := e.Stats(); s.SendBufBytes != 2 || s.Retransmits != 2 || s.State != session.StateRecovering {
			t.Fatal(s)
		}
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 2})
		p.want(t, wire.Data, 3, 0, 0)
		p.want(t, wire.Data, 4, 0, 0)
		p.pong(4)
		if s := e.Stats(); s.SendBufBytes != 2 || s.Acked != 4 || s.Retransmits != 2 || s.State != session.StateActive {
			t.Fatal(s)
		}
	})
}

func TestDeferredDataOverwrittenBeforeDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := session.DefaultLimits()
		l.SendMessages, l.ReplayMessages = 2, 1
		e := testEngine(t, l, wire.None)
		defer e.Close(t.Context())
		h := new(replayHandler)
		observeReplay(e, h)
		startTap(t, e, newTap(), 0)
		e.Detach()
		p := newTap()
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.ResumeDone, 0, 0, 0)
		if _, err := e.SendBatch(t.Context(), [][]byte{{1}, {2, 2}}); err != nil {
			t.Fatal(err)
		}
		if s := e.Stats(); s.SendBufBytes != 2 || s.Sent != 0 {
			t.Fatal(s)
		}
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2})
		if f := p.want(t, wire.Close, 0, 0, 0); f.Reason != session.CursorMismatch {
			t.Fatal(f)
		}
		if s := e.Stats(); s.State != session.StateClosed || s.CloseReason != session.CursorMismatch || s.Sent != 0 || s.SendBufBytes != 0 {
			t.Fatal(s)
		}
		if !slices.Equal(h.events, []string{"open", "disconnect", "reconnect", "close"}) || h.closed != session.CursorMismatch {
			t.Fatal(h.events, h.closed)
		}
		p.quiet(t)
	})
}

func TestQueuedDoneDoesNotAuthorizeNewData(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := testEngine(t, session.DefaultLimits(), wire.None)
		defer e.Close(t.Context())
		old := newTap()
		startTap(t, e, old, 0)
		if _, err := e.TrySend(nil); err != nil {
			t.Fatal(err)
		}
		old.want(t, wire.Data, 1, 0, 0)
		e.Detach()
		p := newTap()
		p.gate = make(chan struct{})
		resumeTap(t, e, p, 2, 0, 0)
		p.want(t, wire.Data, 1, 0, 0)
		p.inject(wire.Control{Kind: wire.ResumeDone, Epoch: 2, Ack: 1})
		p.data(1, nil)
		if s := e.Stats(); s.CloseReason != session.ProtocolError || s.Received != 0 {
			t.Fatal(s)
		}
		close(p.gate)
		p.want(t, wire.Close, 0, 0, 0)
		p.quiet(t)
	})
}
