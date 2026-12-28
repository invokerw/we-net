package protocol

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func appFrame(t *testing.T, seq uint32, text string) []byte {
	t.Helper()
	payload, err := proto.Marshal(&pb.GameData{Payload: []byte(text)})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := controlCodec.EncodePacket(codec.NewAppPacket(seq, 0, 0, payload))
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

type readerProbe struct {
	calls        []string
	onMessage    func(context.Context, session.Session, string) error
	lost, closed error
}

func (h *readerProbe) OnOpen(context.Context, session.Session) { h.calls = append(h.calls, "open") }
func (h *readerProbe) OnMessage(ctx context.Context, s session.Session, data []byte) error {
	h.calls = append(h.calls, string(data))
	return h.onMessage(ctx, s, string(data))
}
func (h *readerProbe) OnDisconnect(_ session.Session, err error) {
	h.lost = err
	h.calls = append(h.calls, "disconnect")
}
func (h *readerProbe) OnReconnect(session.Session) { h.calls = append(h.calls, "reconnect") }
func (h *readerProbe) OnClose(_ session.Session, err error) {
	h.closed = err
	h.calls = append(h.calls, "close")
}
func (h *readerProbe) check(t *testing.T, want ...string) {
	t.Helper()
	synctest.Wait()
	if !slices.Equal(h.calls, want) {
		t.Fatalf("callbacks %v, want %v", h.calls, want)
	}
}

func TestReaderWaitsForMessageCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		h := &readerProbe{onMessage: func(ctx context.Context, s session.Session, text string) error {
			if text == "first" {
				s.SetContext(text)
				if err := s.Send(ctx, []byte("reply")); err != nil {
					return err
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
			} else {
				s.RequestClose()
			}
			return nil
		}}
		cfg := config()
		cfg.Handler = h
		conn := pipe{in: make(chan []byte, 3), out: make(chan []byte, 4)}
		conn.in <- appFrame(t, 1, "first")
		conn.in <- appFrame(t, 2, "second")
		conn.in <- appFrame(t, 3, "third")
		s, _ := start(t, cfg, conn)
		h.check(t, "open", "first")
		if len(conn.in) != 2 || s.Received() != 1 || s.Context() != "first" || s.Stats().Sent != 1 {
			t.Fatal("read ahead or blocked callback send", len(conn.in), s.Stats())
		}
		if p := read(t, conn.out); p.Type != pb.PacketType_PACKET_APP || p.Ack != 1 || len(conn.out) != 0 {
			t.Fatal("expected only the callback reply with piggybacked ACK", p)
		}
		close(release)
		h.check(t, "open", "first", "second", "close")
		if len(conn.in) != 1 || s.Received() != 2 || h.closed != nil {
			t.Fatal("continued reading after RequestClose", s.Stats(), h.closed)
		}
	})
}

func TestResumeWhileReaderInCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		failure := errors.New("handler stopped")
		h := &readerProbe{onMessage: func(ctx context.Context, _ session.Session, text string) error {
			if text == "first" {
				select {
				case <-release:
				case <-ctx.Done():
				}
				return nil
			}
			return failure
		}}
		cfg := config()
		cfg.Handler = h
		cfg.Client = true
		old := pipe{in: make(chan []byte, 1), out: make(chan []byte, 1)}
		old.in <- appFrame(t, 1, "first")
		s, b := start(t, cfg, old)
		h.check(t, "open", "first")
		s.failed(b, io.ErrShortWrite)
		select {
		case <-s.Detached():
		default:
			t.Fatal("slow callback delayed automatic redial after write failure")
		}
		if err := s.Send(t.Context(), []byte("offline")); err != nil {
			t.Fatal(err)
		}
		next := pipe{in: make(chan []byte, 2), out: make(chan []byte, 3)}
		next.in <- appFrame(t, 2, "second")
		next.in <- appFrame(t, 3, "third")
		if err := s.Resume(t.Context(), next, 0, func(ack uint32) error {
			if ack != 1 {
				t.Fatalf("resume ack = %d", ack)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.Send(t.Context(), []byte("online")); err != nil {
			t.Fatal(err)
		}
		h.check(t, "open", "first")
		if len(next.in) != 2 || read(t, next.out).Seq != 1 || read(t, next.out).Seq != 2 {
			t.Fatal("new reader overtook callback or replay stalled")
		}
		close(release)
		h.check(t, "open", "first", "disconnect", "reconnect", "second", "close")
		if !errors.Is(h.lost, io.ErrShortWrite) || !errors.Is(h.closed, failure) || s.Received() != 2 || len(next.in) != 1 {
			t.Fatal(h.lost, h.closed, s.Stats())
		}
	})
}

func TestSecondDisconnectBeforeReaderHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		h := &readerProbe{onMessage: func(ctx context.Context, _ session.Session, _ string) error {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}}
		cfg := config()
		cfg.Client, cfg.Handler = true, h
		conn := pipe{in: make(chan []byte, 1), out: make(chan []byte, 1)}
		conn.in <- appFrame(t, 1, "first")
		s, first := start(t, cfg, conn)
		h.check(t, "open", "first")
		s.failed(first, io.EOF)
		if len(s.Detached()) != 1 {
			t.Fatal("missing first redial")
		}
		<-s.Detached()
		if err := s.Resume(t.Context(), pipe{}, 0, nil); err != nil {
			t.Fatal(err)
		}
		s.failed(activeBinding(s), io.EOF)
		err := s.Resume(t.Context(), pipe{}, 0, func(uint32) error {
			t.Fatal("replied before the previous handoff completed")
			return nil
		})
		if !errors.Is(err, session.Busy) || len(s.Detached()) != 0 {
			t.Fatal("overlapping handoff", err)
		}
		close(release)
		h.check(t, "open", "first", "disconnect", "reconnect", "disconnect")
		if len(s.Detached()) != 1 {
			t.Fatal("missing second redial")
		}
		<-s.Detached()
		if err := s.Resume(t.Context(), pipe{}, 0, nil); err != nil {
			t.Fatal(err)
		}
		h.check(t, "open", "first", "disconnect", "reconnect", "disconnect", "reconnect")
	})
}

func TestManagedTimeoutRechecksConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.ManagedTimeouts = true
		s, b := start(t, cfg, pipe{out: make(chan []byte, 1)})
		time.Sleep(cfg.Timeout)
		stale := time.Now()
		s.handlePacket(b, codec.NewAckPacket(0))
		s.CheckTimeout(stale)
		if s.State() != session.StateActive {
			t.Fatal("stale scan disconnected an active reader")
		}
		time.Sleep(cfg.Timeout)
		s.CheckTimeout(time.Now())
		if s.State() != session.StateDetached {
			t.Fatal(s.State())
		}
		if err := s.Resume(t.Context(), pipe{}, 0, nil); err != nil {
			t.Fatal(err)
		}
		s.CheckTimeout(stale)
		if s.State() != session.StateActive {
			t.Fatal("stale scan disconnected a new generation")
		}
		time.Sleep(cfg.Timeout)
		s.CheckTimeout(time.Now())
		time.Sleep(cfg.Grace)
		s.CheckTimeout(time.Now())
		if s.State() != session.StateClosed || !errors.Is(s.cause, session.SessionGone) {
			t.Fatal(s.State(), s.cause)
		}
	})
}
