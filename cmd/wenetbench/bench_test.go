package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"go.uber.org/goleak"
)

func TestAudit(t *testing.T) {
	w := workload{Run: 15, Player: 2, Scenario: "echo", Duration: 175 * time.Millisecond, Rate: 20, Payload: 64, Batch: 1, Seed: 42, Pattern: "mixed"}
	if w.count() != 4 || w.offset(4) != 150*time.Millisecond {
		t.Fatal("fractional schedule", w.count(), w.offset(4))
	}
	a := audit{}
	scratch := make([]byte, w.Payload)
	check := func(seq uint64) *issue {
		return a.check(w, w.message(seq, uploadMsg), scratch, uploadMsg, "upload")
	}
	if check(1) != nil || check(3).Sequence != 2 || check(2).Detail != "out of order" || check(2).Detail != "duplicate" || check(4) != nil {
		t.Fatal(a)
	}
	wrong := w
	wrong.Player++
	if p := a.check(w, wrong.message(4, uploadMsg), scratch, uploadMsg, "upload"); p == nil || p.Detail != "payload content or identity" {
		t.Fatal(p)
	}
	if a.Unique != 4 || a.Duplicates != 1 || a.Reordered != 1 || a.Gaps != 1 || a.Corrupt != 1 || a.prefix != 4 {
		t.Fatal(a)
	}
}

// 记录压测中每批消息实际调用的公开发送方法。
type recordedSends struct {
	session.Session
	tail    atomic.Uint64
	singles int
	batches []int
}

func (s *recordedSends) Send(context.Context, []byte) error {
	s.singles++
	s.tail.Add(1)
	return nil
}
func (s *recordedSends) SendBatch(_ context.Context, msgs [][]byte) error {
	s.batches = append(s.batches, len(msgs))
	s.tail.Add(uint64(len(msgs)))
	return nil
}
func (s *recordedSends) Stats() session.Stats {
	n := s.tail.Load()
	return session.Stats{Enqueued: n, Acked: n}
}

type sampledSession struct {
	benchAPI
	acked, reads atomic.Uint64
}

func (s *sampledSession) Stats() session.Stats {
	s.reads.Add(1)
	return session.Stats{State: session.StateActive, Acked: s.acked.Load()}
}

func TestACKPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := &sampledSession{}
		f := newSender(ctx, newBenchSession(s, nil))
		// 同一会话的其他流量占用了序号 1 和 5。第一轮采样只确认首批的前两条。
		f.jobs <- ackBatch{first: 2, count: 3, at: time.Now()}
		synctest.Wait()
		time.Sleep(ackPollInterval / 2)
		f.jobs <- ackBatch{first: 6, count: 2, at: time.Now()}
		s.acked.Store(3)
		synctest.Wait()
		time.Sleep(ackPollInterval / 2)
		synctest.Wait()
		if f.totals.Acked != 2 {
			t.Fatal("partial ACK", f.totals)
		}
		s.acked.Store(7)
		time.Sleep(ackPollInterval)
		synctest.Wait()
		if f.totals.Acked != 5 {
			t.Fatal("cumulative ACK", f.totals)
		}
		reads := s.reads.Load()
		time.Sleep(3 * ackPollInterval)
		synctest.Wait()
		if s.reads.Load() != reads {
			t.Fatal("continued polling with no outstanding messages")
		}
		// 下一轮采样前结束，仍应计入最后一次确认。
		f.jobs <- ackBatch{first: 8, count: 1, at: time.Now()}
		synctest.Wait()
		s.acked.Store(8)
		cancel()
		synctest.Wait()
		f.finish()
		if f.totals.Acked != 6 || f.latency.quantiles().Samples != 6 {
			t.Fatal(f.totals, f.latency)
		}
	})
}

func TestUploadBurst(t *testing.T) {
	for _, batch := range []int{1, 16} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := workload{Duration: 2125 * time.Millisecond, Rate: 8, Payload: 64, Batch: batch, UploadBurst: 16}
				s := &recordedSends{}
				f := newSender(t.Context(), newBenchSession(s, nil))
				start := time.Now()
				err := generate(t.Context(), w, f, start, uploadMsg, func(tail uint64) {
					due := w.offset(16)
					if tail == 17 {
						due = w.offset(17)
					}
					if elapsed := time.Since(start); elapsed != due {
						t.Errorf("sequence %d released at %v, want %v", tail, elapsed, due)
					}
				})
				f.finish()
				if err != nil || f.totals.Acked != 17 {
					t.Fatalf("generate: %v, ACKs: %d", err, f.totals.Acked)
				}
				if batch == 1 && (s.singles != 17 || len(s.batches) != 0) ||
					batch == 16 && (s.singles != 1 || !slices.Equal(s.batches, []int{16})) {
					t.Fatalf("Send called %d times, SendBatch sizes %v", s.singles, s.batches)
				}
			})
		})
	}
}

func TestBenchmark(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent(), goleak.IgnoreAnyFunction("github.com/xtaci/kcp-go/v5.sendWorker"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "bench.pub")
	bound := make(chan []string, 1)
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, serveConfig{listen: []string{"tcp://127.0.0.1:0", "ws://127.0.0.1:0/game", "kcp://127.0.0.1:0"}, publicOut: keyPath, limits: server.DefaultLimits(), compression: "lz4"}, func(eps []string) { bound <- eps }, io.Discard)
	}()
	var eps []string
	select {
	case eps = <-bound:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("bind timeout")
	}
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, scenario := range []string{"echo", "push", "resume", "resume-ws", "resume-kcp", "slow", "compress", "mixed", "idle", "timeout", "overflow"} {
		t.Run(scenario, func(t *testing.T) {
			mode, endpoint := scenario, eps[0]
			duration, rate := "320ms", 25
			switch scenario {
			case "push":
				// 一个心跳周期内连续单向推送，超过统计通道的 64 批容量。
				duration, rate = "1s", 80
			case "resume-ws":
				mode, endpoint = "resume", eps[1]
			case "resume-kcp":
				mode, endpoint = "resume", eps[2]
			case "idle":
				mode = "echo"
				rate = 0
			case "timeout", "overflow":
				mode = "slow"
			}
			// 压测只观察累计 ACK，最后的单向消息可能需要等一个完整的 5 秒心跳周期。
			args := []string{"run", "-endpoint", endpoint, "-scenario", mode, "-rate", strconv.Itoa(rate), "-ramp", "15ms", "-duration", duration, "-clients", "4", "-drain", "7s", "-slow-pause", "180ms"}
			if scenario == "overflow" {
				args = append(args, "-recv-slots", "2", "-slow-pause", "2s")
			}
			if mode != "resume" {
				args = append(args, "-server-key", keyPath)
			}
			if mode == "resume" || mode == "mixed" {
				args = append(args, "-duration", "1.1s", "-rate", "20", "-disconnect-every", "320ms")
			}
			if mode == "compress" {
				args = append(args, "-payload", "2048", "-batch", "4", "-echo-batch", "1")
			}
			if scenario == "timeout" {
				args = append(args, "-slow-pause", "2s", "-drain", "50ms")
			}
			file := filepath.Join(dir, scenario+".json")
			args = append(args, "-json", file)
			err := command(ctx, args, io.Discard, io.Discard)
			b, readErr := os.ReadFile(file)
			if readErr != nil {
				t.Fatal(readErr)
			}
			var r report
			if e := json.Unmarshal(b, &r); e != nil {
				t.Fatal(e)
			}
			if r.Config.Compression != "lz4" || r.ServerStart.Compression != "lz4" {
				t.Fatalf("missing server compression: %q", r.Config.Compression)
			}
			if r.Config.Endpoint != endpoint || !slices.Equal(r.ServerStart.Endpoints, eps) {
				t.Fatalf("unexpected client endpoint %q or server listeners %v", r.Config.Endpoint, r.ServerStart.Endpoints)
			}
			if scenario == "overflow" {
				if err == nil || r.OK || r.First == nil || r.First.Detail != session.ReceiveQueueFull.Error() {
					t.Fatalf("expected receive queue overflow, got err=%v first=%+v", err, r.First)
				}
				return
			}
			if scenario == "timeout" {
				if err == nil || r.OK || r.DrainTimeouts == 0 || r.First == nil || r.First.Direction != "echo" || r.First.Sequence != 1 {
					t.Fatalf("expected reported drain failure: err=%v first=%+v timeouts=%d", err, r.First, r.DrainTimeouts)
				}
				return
			}
			if err != nil || !r.OK || r.Completed != 4 || r.Connected != 4 {
				t.Fatalf("err=%v players=%d/%d upload=%+v echo=%+v push=%+v", err, r.Completed, r.Connected, r.Upload, r.Echo, r.Push)
			}
			n := 4 * r.Config.workload(r.RunID, 1).count()
			if mode != "push" && (r.Upload.Unique != n || r.EchoLatency.Samples != n) {
				t.Fatal("uplink/echo", r.Upload, r.Echo, r.EchoLatency)
			}
			if (mode == "push" || mode == "mixed") && r.Push.Unique != n {
				t.Fatal("push", r.Push)
			}
			if r.ACKLatency.Samples != r.Upload.Acked+r.Echo.Acked+r.Push.Acked {
				t.Fatal("missing ACK timestamps", r.ACKLatency)
			}
			if mode == "slow" && (r.PausedWithQueue != 4 || r.PausedBytes == 0) {
				t.Fatal("consumer queue was not exercised", r.PausedBytes)
			}
			if mode == "resume" || mode == "mixed" {
				if r.ForcedCuts < 8 || r.Recovery.Samples != uint64(r.ForcedCuts) || r.RecoveryDrain.Samples != r.Recovery.Samples || r.ClientStats.ResumeSuccesses != r.Recovery.Samples {
					t.Fatal("recoveries", r.ForcedCuts, r.Recovery, r.RecoveryDrain, r.ClientStats)
				}
			}
		})
	}
}

func (s *recordedSends) Close(context.Context) error { return nil }

func TestBenchLogin(t *testing.T) {
	login := benchLogin{run: 17, player: 1}
	msg := login.encode()
	if got, ok := decodeLogin(msg); !ok || got != login {
		t.Fatal(got, ok)
	}
	badVersion := slices.Clone(msg)
	badVersion[1]--
	for _, b := range [][]byte{nil, {probeMsg}, msg[:13], append(msg, 0), badVersion} {
		if _, ok := decodeLogin(b); ok {
			t.Errorf("accepted malformed login %x", b)
		}
	}
	// 测试轮次或玩家编号不匹配时，禁止开始发送压测流量。
	for _, wrong := range []benchLogin{{17, 2}, {18, 1}} {
		w := workload{Run: wrong.run, Player: wrong.player, Scenario: "echo", Duration: time.Second, Payload: 64, Batch: 1, Pattern: "mixed"}
		if err := w.validate(); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		q := newInbox(2)
		q.messages <- msg
		q.messages <- append([]byte{startMsg}, data...)
		q.OnClose(nil, nil)
		s := &recordedSends{}
		new(service).runSession(t.Context(), newBenchSession(s, q))
		if s.singles != 0 {
			t.Fatal("accepted mismatched workload", wrong)
		}
	}
}
