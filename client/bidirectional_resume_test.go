package client

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

const clientPrefix, serverPrefix = 42, 104

func sendRange(t *testing.T, ctx context.Context, s *observedSession, prefix, n int, id uint32) {
	t.Helper()
	if n == 0 {
		return
	}
	msgs := make([][]byte, n)
	for i := range msgs {
		seq := uint64(prefix + i + 1)
		msgs[i] = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint32(nil, id), seq)
	}
	if err := s.SendBatch(ctx, msgs); err != nil {
		t.Fatalf("SendBatch at %d: %v", prefix+1, err)
	}
}
func recvRange(t *testing.T, ctx context.Context, s *observedSession, prefix, n int, id uint32) {
	t.Helper()
	for i := range n {
		want := uint64(prefix + i + 1)
		m, err := s.receive(ctx)
		if err != nil || len(m) != 12 || binary.BigEndian.Uint32(m) != id || binary.BigEndian.Uint64(m[4:]) != want {
			t.Fatalf("Recv %d: %+v, %v", want, m, err)
		}
	}
}
func sequences(prefix, n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(prefix + i + 1)
	}
	return out
}

type resumePair struct {
	c             *Client
	svc           *service
	r             *frameRelay
	local, remote *observedSession
	events        chan string
}

func newResumePair(t *testing.T, ctx context.Context, filter func(context.Context, traceFrame, []byte) bool, options ...Option) *resumePair {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	limits := server.DefaultLimits()
	limits.ReplayMessages = 3
	svc := startServiceWithOptions(t, key, nil, []server.Option{server.WithLimits(limits)}, tcp.New())
	r := startRelay(t, svc.endpoints["tcp"], key, filter)
	observed := &observations{events: make(chan string, 32)}
	opts := []Option{WithServerPublicKey(key.Public().(ed25519.PublicKey)), WithLimits(limits.Limits), WithReconnect(ReconnectPolicy{time.Millisecond, 5 * time.Millisecond, time.Second})}
	c, err := New(r.endpoint, observed, append(opts, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := c.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	connected, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	local := observed.get(connected)
	remote := receiveSession(t, ctx, svc.h)
	if local.ID() != remote.ID() {
		t.Fatal("initial session mismatch")
	}
	sendRange(t, ctx, local, 0, clientPrefix, 1)
	sendRange(t, ctx, remote, 0, serverPrefix, 2)
	recvRange(t, ctx, remote, 0, clientPrefix, 1)
	recvRange(t, ctx, local, 0, serverPrefix, 2)
	awaitAck(t, ctx, local, clientPrefix)
	awaitAck(t, ctx, remote, serverPrefix)
	return &resumePair{c, svc, r, local, remote, observed.events}
}
func (p *resumePair) assertReports(t *testing.T, link, clientRx, serverRx int) {
	t.Helper()
	req := p.r.observed(link, true, wire.Resume)
	resp := p.r.observed(link, false, wire.ResumeOK)
	if len(req) != 1 || req[0].ack != uint64(clientRx) {
		t.Fatalf("RESUME got %v, want rx=%d", req, clientRx)
	}
	if serverRx < 0 {
		if len(resp) != 0 {
			t.Fatal("unexpected RESUME_OK", resp)
		}
		return
	}
	if len(resp) != 1 || resp[0].ack != uint64(serverRx) {
		t.Fatalf("RESUME_OK got %v, want rx=%d", resp, serverRx)
	}
}
func (p *resumePair) assertData(t *testing.T, link int, up, down []uint64) {
	t.Helper()
	if got := p.r.data(link, true); !slices.Equal(got, up) {
		t.Fatalf("link %d C->S = %v, want %v", link, got, up)
	}
	if got := p.r.data(link, false); !slices.Equal(got, down) {
		t.Fatalf("link %d S->C = %v, want %v", link, got, down)
	}
}

// With both receive windows open, the first standalone ACK in either direction
// must report progress beyond the receive cursor already advertised in READY.
func (p *resumePair) assertReadyFlow(t *testing.T, link int, clientRx, serverRx uint64) {
	t.Helper()
	for _, dir := range []struct {
		up   bool
		kind wire.Kind
		rx   uint64
	}{{true, wire.Ready, clientRx}, {false, wire.ReadyOK, serverRx}} {
		if got := p.r.observed(link, dir.up, dir.kind); len(got) != 1 || got[0].ack != dir.rx || got[0].flags != 0 {
			t.Fatalf("link %d: expected %x with ack=%d, got %v", link, dir.kind, dir.rx, got)
		}
		for _, f := range p.r.observed(link, dir.up, wire.ACK) {
			if f.ack <= dir.rx {
				t.Fatalf("redundant initial ACK after %x: %+v", dir.kind, f)
			}
		}
	}
}

func (p *resumePair) waitMissing(t *testing.T, ctx context.Context, up, down int) {
	t.Helper()
	waitTrace(t, ctx, "first binding missing suffix", func() bool {
		return len(p.r.data(1, true)) == clientPrefix+up && len(p.r.data(1, false)) == serverPrefix+down
	})
}
func missingOnFirst(f traceFrame) bool {
	return f.link == 1 && f.kind == wire.Data && ((f.up && f.seq > clientPrefix) || (!f.up && f.seq > serverPrefix))
}
func TestBidirectionalResume(t *testing.T) {
	for _, tc := range []struct {
		name              string
		up, down, newEach int
		gap               bool
	}{
		{"both", 3, 1, 0, false}, {"client_only", 3, 0, 0, false}, {"server_only", 0, 1, 0, false}, {"caught_up", 0, 0, 0, false},
		{"exact_capacity", 3, 3, 0, false}, {"client_evicted", 4, 1, 0, false}, {"server_evicted", 1, 4, 0, false},
		{"new_during_ready", 3, 1, 4, false}, {"gap_at_server", 1, 0, 0, true}, {"gap_at_client", 0, 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			atReady, release := make(chan struct{}), make(chan struct{})
			p := newResumePair(t, ctx, func(linkCtx context.Context, f traceFrame, b []byte) bool {
				if missingOnFirst(f) {
					if tc.gap {
						binary.BigEndian.PutUint64(b[2:10], f.seq+1)
						return true
					}
					return false
				}
				if tc.newEach > 0 && f.link == 2 && f.kind == wire.Ready {
					close(atReady)
					select {
					case <-release:
					case <-linkCtx.Done():
						return false
					}
				}
				return true
			})
			sendRange(t, ctx, p.local, clientPrefix, tc.up, 1)
			sendRange(t, ctx, p.remote, serverPrefix, tc.down, 2)
			p.waitMissing(t, ctx, tc.up, tc.down)
			if !tc.gap {
				p.r.cut(1)
			}
			if tc.up > 3 || tc.down > 3 {
				waitTrace(t, ctx, "candidate rejection", func() bool {
					return p.svc.s.Stats().ResumeFailures == 1 && p.local.Stats().State == session.StateClosed
				})
				if err := p.local.closeCause(ctx); !errors.Is(err, session.CursorMismatch) {
					t.Fatal(err)
				}
				reject := p.r.observed(2, tc.up > 3, wire.Reject)
				if len(reject) != 1 || reject[0].reason != session.CursorMismatch || p.c.Stats().ResumeSuccesses != 0 || p.svc.s.Stats().ResumeSuccesses != 0 || p.local.Stats().Received != serverPrefix || p.remote.Stats().Received != clientPrefix {
					t.Fatal("partial resume", reject, p.c.Stats(), p.svc.s.Stats())
				}
				serverRx, reported := clientPrefix, fmt.Sprint(clientPrefix)
				if tc.down > 3 {
					serverRx = -1
					reported = "REJECT"
				}
				p.assertReports(t, 2, serverPrefix, serverRx)
				p.assertData(t, 2, nil, nil)
				t.Logf("N=3 RESUME.rx=%d RESUME_OK.rx=%s server.rx=%d C->S=[] (0) S->C=[] (0) result=CursorMismatch", serverPrefix, reported, p.remote.Stats().Received)
				return
			}
			if tc.newEach > 0 {
				select {
				case <-atReady:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// Both peers promised their suffix. These four sends wrap each history.
				sendRange(t, ctx, p.local, clientPrefix+tc.up, tc.newEach, 1)
				sendRange(t, ctx, p.remote, serverPrefix+tc.down, tc.newEach, 2)
				close(release)
			}
			waitTrace(t, ctx, "resume commit", func() bool { return p.c.Stats().ResumeSuccesses == 1 && p.svc.s.Stats().ResumeSuccesses == 1 })
			p.assertReports(t, 2, serverPrefix, clientPrefix)
			// Each receive unblocks the corresponding OnMessage. Both replay
			// ranges must finish before either side can receive new messages.
			recvRange(t, ctx, p.remote, clientPrefix, tc.up, 1)
			recvRange(t, ctx, p.local, serverPrefix, tc.down, 2)
			waitTrace(t, ctx, "bidirectional completion", func() bool {
				return p.local.Stats().State == session.StateActive && p.remote.Stats().State == session.StateActive
			})
			recvRange(t, ctx, p.remote, clientPrefix+tc.up, tc.newEach, 1)
			recvRange(t, ctx, p.local, serverPrefix+tc.down, tc.newEach, 2)
			awaitAck(t, ctx, p.local, uint64(clientPrefix+tc.up+tc.newEach))
			awaitAck(t, ctx, p.remote, uint64(serverPrefix+tc.down+tc.newEach))
			p.assertReadyFlow(t, 1, 0, 0)
			p.assertReadyFlow(t, 2, serverPrefix, clientPrefix)
			p.assertData(t, 2, sequences(clientPrefix, tc.up+tc.newEach), sequences(serverPrefix, tc.down+tc.newEach))
			waitTrace(t, ctx, "completed replay writes", func() bool {
				return p.local.Stats().Retransmits == uint64(tc.up) && p.remote.Stats().Retransmits == uint64(tc.down)
			})
			if p.local.Stats().Duplicates+p.remote.Stats().Duplicates != 0 || p.svc.h.calls.Load() != 1 {
				t.Fatal("duplicate or replacement session")
			}
			up, down := p.r.data(2, true), p.r.data(2, false)
			t.Logf("N=3 RESUME.rx=%d RESUME_OK.rx=%d C->S=%v (%d) S->C=%v (%d) new=%v/%v result=Active", serverPrefix, clientPrefix, up[:tc.up], tc.up, down[:tc.down], tc.down, up[tc.up:], down[tc.down:])
		})
	}
}

func TestReceiveReopensWhileWaitingForReadyOK(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	limits := session.DefaultLimits()
	limits.ReceiveMessages = 1
	atReadyOK, release := make(chan struct{}), make(chan struct{})
	p := newResumePair(t, ctx, func(linkCtx context.Context, f traceFrame, _ []byte) bool {
		if f.link == 2 && f.kind == wire.ReadyOK {
			close(atReadyOK)
			select {
			case <-release:
			case <-linkCtx.Done():
				return false
			}
		}
		return true
	}, WithLimits(limits))
	// Hold one message in OnMessage and fill the single queue slot with
	// another. The third message must wait on the server for a flow update.
	sendRange(t, ctx, p.remote, serverPrefix, 2, 2)
	awaitAck(t, ctx, p.remote, serverPrefix+2)
	sendRange(t, ctx, p.remote, serverPrefix+2, 1, 2)
	p.r.cut(1)
	select {
	case <-atReadyOK:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := p.r.observed(2, true, wire.Ready); len(got) != 1 || got[0].flags != wire.Paused || got[0].ack != serverPrefix+2 {
		t.Fatal("expected paused READY", got)
	}
	recvRange(t, ctx, p.local, serverPrefix, 2, 2)
	close(release)
	recvRange(t, ctx, p.local, serverPrefix+2, 1, 2)
	waitTrace(t, ctx, "replay after receive queue reopened", func() bool {
		return p.local.Stats().State == session.StateActive && p.remote.Stats().State == session.StateActive
	})
	updates := 0
	for _, f := range p.r.observed(2, true, wire.ACK) {
		if f.ack == serverPrefix+2 && f.flags == 0 {
			updates++
		}
	}
	if updates != 1 {
		t.Fatalf("expected one flow update for READY, got %d", updates)
	}
	p.assertData(t, 2, nil, []uint64{serverPrefix + 3})
}

// The unbuffered observations hold both OnMessage callbacks after admission.
// ACKs can reach both tails while the application is still processing replay.
func TestResumeCompleteWaitsForBothHandlers(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupt_%t", interrupt), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			p := newResumePair(t, ctx, func(_ context.Context, f traceFrame, _ []byte) bool {
				return !missingOnFirst(f)
			})
			waitEvent(t, ctx, p.events, "OnOpen")
			sendRange(t, ctx, p.local, clientPrefix, 1, 1)
			sendRange(t, ctx, p.remote, serverPrefix, 1, 2)
			p.waitMissing(t, ctx, 1, 1)
			p.r.cut(1)
			waitEvent(t, ctx, p.events, "OnDisconnect")
			waitEvent(t, ctx, p.events, "OnReconnect")
			awaitAck(t, ctx, p.local, clientPrefix+1)
			awaitAck(t, ctx, p.remote, serverPrefix+1)
			// More than the three-entry history can fit in the send queue.
			// None of these messages has been eligible for transmission yet.
			const deferred = 4
			sendRange(t, ctx, p.local, clientPrefix+1, deferred, 1)
			sendRange(t, ctx, p.remote, serverPrefix+1, deferred, 2)
			// Let only the server finish processing. Its DONE cannot release
			// the client writer until the client handler returns as well.
			recvRange(t, ctx, p.remote, clientPrefix, 1, 1)
			link := 2
			checkHeld := func() {
				t.Helper()
				waitTrace(t, ctx, "server processing complete", func() bool {
					return len(p.r.observed(link, false, wire.ResumeDone)) == 1
				})
				if len(p.r.observed(link, true, wire.ResumeDone)) != 0 || p.local.Stats().State != session.StateRecovering || p.remote.Stats().State != session.StateRecovering {
					t.Fatal("released before client handler returned", p.local.Stats(), p.remote.Stats())
				}
			}
			checkHeld()
			p.assertData(t, 2, []uint64{43}, []uint64{105})
			if interrupt {
				p.r.cut(2)
				waitEvent(t, ctx, p.events, "OnDisconnect")
				waitEvent(t, ctx, p.events, "OnReconnect")
				link++
				checkHeld()
				p.assertReports(t, 3, 105, 43)
				p.assertData(t, 3, nil, nil)
			}
			recvRange(t, ctx, p.local, serverPrefix, 1, 2)
			waitEvent(t, ctx, p.events, "OnResumeComplete")
			recvRange(t, ctx, p.local, serverPrefix+1, deferred, 2)
			recvRange(t, ctx, p.remote, clientPrefix+1, deferred, 1)
			if len(p.r.observed(link, true, wire.ResumeDone)) != 1 || p.remote.Stats().Retransmits != 1 || p.local.Stats().Retransmits != 1 {
				t.Fatal("new sends entered replay", p.remote.Stats(), p.local.Stats())
			}
			if err := p.local.Close(ctx); err != nil {
				t.Fatal(err)
			}
			waitEvent(t, ctx, p.events, "OnClose")
			if err := p.remote.closeCause(ctx); err != nil {
				t.Fatal(err)
			}
			want := []string{"OnOpen", "OnDisconnect", "OnReconnect"}
			if interrupt {
				want = append(want, "OnDisconnect", "OnReconnect")
			}
			want = append(want, "OnResumeComplete", "OnClose")
			p.svc.h.mu.Lock()
			defer p.svc.h.mu.Unlock()
			if got := p.svc.h.events[p.remote.ID()]; !slices.Equal(got, want) {
				t.Fatalf("server lifecycle %v, want %v", got, want)
			}
		})
	}
}

// A successful local DONE write cannot guarantee that the remote read it.
// Drop the link with only the client in Active, before its queued DATA arrives.
func TestResumeDoneLostAfterLocalCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	p := newResumePair(t, ctx, func(linkCtx context.Context, f traceFrame, _ []byte) bool {
		if f.link == 2 && f.up && f.kind == wire.ResumeDone {
			<-linkCtx.Done()
			return false
		}
		return !missingOnFirst(f)
	})
	sendRange(t, ctx, p.remote, serverPrefix, 1, 2)
	p.waitMissing(t, ctx, 0, 1)
	p.r.cut(1)
	awaitAck(t, ctx, p.remote, serverPrefix+1)
	const deferred = 4
	sendRange(t, ctx, p.local, clientPrefix, deferred, 1)
	sendRange(t, ctx, p.remote, serverPrefix+1, deferred, 2)
	recvRange(t, ctx, p.local, serverPrefix, 1, 2)
	waitTrace(t, ctx, "only the client completed", func() bool {
		return p.local.Stats().State == session.StateActive && p.remote.Stats().State == session.StateRecovering &&
			len(p.r.observed(2, true, wire.ResumeDone)) == 1
	})
	p.r.cut(2)
	recvRange(t, ctx, p.remote, clientPrefix, deferred, 1)
	recvRange(t, ctx, p.local, serverPrefix+1, deferred, 2)
	awaitAck(t, ctx, p.local, clientPrefix+deferred)
	awaitAck(t, ctx, p.remote, serverPrefix+1+deferred)
	p.assertReports(t, 3, serverPrefix+1, clientPrefix)
	p.assertData(t, 3, sequences(clientPrefix, deferred), sequences(serverPrefix+1, deferred))
	if p.remote.Stats().Duplicates+p.local.Stats().Duplicates != 0 {
		t.Fatal("duplicate DATA after a lost completion")
	}
}

func TestResumeInterruptedReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	blocked := make(chan struct{})
	p := newResumePair(t, ctx, func(linkCtx context.Context, f traceFrame, _ []byte) bool {
		if missingOnFirst(f) {
			return false
		}
		if f.link == 2 && f.up && f.seq == 44 {
			close(blocked)
			<-linkCtx.Done()
			return false
		}
		return true
	})
	sendRange(t, ctx, p.local, 42, 3, 1)
	sendRange(t, ctx, p.remote, 104, 1, 2)
	p.waitMissing(t, ctx, 3, 1)
	p.r.cut(1)
	recvRange(t, ctx, p.remote, 42, 1, 1)
	recvRange(t, ctx, p.local, 104, 1, 2)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p.r.cut(2)
	recvRange(t, ctx, p.remote, 43, 2, 1)
	awaitAck(t, ctx, p.local, 45)
	awaitAck(t, ctx, p.remote, 105)
	p.assertReports(t, 2, 104, 42)
	p.assertReports(t, 3, 105, 43)
	p.assertData(t, 3, []uint64{44, 45}, nil)
	if p.local.Stats().Duplicates+p.remote.Stats().Duplicates != 0 || p.c.Stats().ResumeSuccesses != 2 {
		t.Fatal(p.c.Stats())
	}
	t.Logf("link2 RESUME.rx=104 RESUME_OK.rx=42 C->S delivered=[43] S->C delivered=[105]; link3 RESUME.rx=105 RESUME_OK.rx=43 C->S=%v (2) S->C=%v (0) result=Active", p.r.data(3, true), p.r.data(3, false))
}

// This is the real client's transport write. Keep it in progress while the test
// controls whether the complete encrypted record has already reached the peer.
type uncertainWrite struct {
	transport.Link
	deliver         bool
	entered, finish chan struct{}
}

func (l *uncertainWrite) WriteRecord(ctx context.Context, p []byte) error {
	const recordSize = 18 + 16 + 73
	if len(p) != recordSize {
		return l.Link.WriteRecord(ctx, p)
	}
	if l.deliver {
		if err := l.Link.WriteRecord(ctx, p); err != nil {
			return err
		}
	}
	close(l.entered)
	select {
	case <-l.finish:
	case <-ctx.Done():
	}
	l.Close()
	return net.ErrClosed
}
func TestResumeInterruptedWrite(t *testing.T) {
	for _, deliver := range []bool{false, true} {
		t.Run(fmt.Sprintf("peer_received_%t", deliver), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			entered, finish := make(chan struct{}), make(chan struct{})
			d := &dialDriver{Driver: tcp.New(), wrap: func(index int, l transport.Link) transport.Link {
				if index == 1 {
					return &uncertainWrite{l, deliver, entered, finish}
				}
				return l
			}}
			p := newResumePair(t, ctx, nil, WithDriver(d))
			payload := make([]byte, 73)
			payload[0] = 43
			if err := p.local.Send(ctx, payload); err != nil {
				t.Fatal(err)
			}
			payload[0] = 99
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			recv := func() {
				t.Helper()
				m, err := p.remote.receive(ctx)
				if err != nil || len(m) != 73 || m[0] != 43 {
					t.Fatal(m, err)
				}
			}
			serverRx := 42
			var want []uint64
			if deliver {
				recv()
				serverRx = 43
			} else {
				want = []uint64{43}
			}
			close(finish)
			waitTrace(t, ctx, "uncertain write resume", func() bool { return p.c.Stats().ResumeSuccesses == 1 })
			if !deliver {
				recv()
			}
			awaitAck(t, ctx, p.local, 43)
			p.assertReports(t, 2, 104, serverRx)
			p.assertData(t, 2, want, nil)
			if p.remote.Stats().Duplicates != 0 {
				t.Fatal(p.remote.Stats())
			}
			t.Logf("RESUME.rx=104 RESUME_OK.rx=%d C->S=%v (%d) S->C=[] (0) result=Active", serverRx, p.r.data(2, true), len(want))
		})
	}
}

func TestResumeEvictionDuringOffer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	offer, release := make(chan struct{}), make(chan struct{})
	p := newResumePair(t, ctx, func(linkCtx context.Context, f traceFrame, _ []byte) bool {
		if f.link == 2 && f.kind == wire.ResumeOK {
			close(offer)
			select {
			case <-release:
			case <-linkCtx.Done():
				return false
			}
		}
		return !missingOnFirst(f)
	})
	sendRange(t, ctx, p.local, 42, 3, 1)
	sendRange(t, ctx, p.remote, 104, 1, 2)
	p.waitMissing(t, ctx, 3, 1)
	p.r.cut(1)
	select {
	case <-offer:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Server has reserved 105. Client has not yet seen the offer; 46 evicts 43.
	sendRange(t, ctx, p.local, 45, 1, 1)
	close(release)
	waitTrace(t, ctx, "declined offer", func() bool {
		return p.local.Stats().State == session.StateClosed && p.svc.s.Stats().ResumeFailures == 1
	})
	if err := p.local.closeCause(ctx); !errors.Is(err, session.CursorMismatch) {
		t.Fatal(err)
	}
	reject := p.r.observed(2, true, wire.Reject)
	if len(reject) != 1 || reject[0].reason != session.CursorMismatch || p.c.Stats().ResumeSuccesses != 0 || p.svc.s.Stats().ResumeSuccesses != 0 || p.local.Stats().Received != 104 || p.remote.Stats().Received != 42 {
		t.Fatal(reject, p.c.Stats(), p.svc.s.Stats())
	}
	p.assertReports(t, 2, 104, 42)
	p.assertData(t, 2, nil, nil)
	t.Log("RESUME.rx=104 RESUME_OK.rx=42 new C->S=46 evicted 43 before READY, C->S=[] (0) S->C=[] (0) result=CursorMismatch")
}
