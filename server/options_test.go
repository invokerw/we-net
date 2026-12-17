package server

import (
	"math"
	"testing"
	"time"

	"github.com/invokerw/we-net/session"
)

func TestLimitsDefaultsAndValidation(t *testing.T) {
	want := Limits{
		Limits:           session.Limits{SendMessages: 64, ReceiveMessages: 64},
		MaxPlain:         8192,
		GracePeriod:      120 * time.Second,
		ConnectionsPerIP: 128,
		HandshakesPerIP:  8,
		Handshakes:       256,
		HandshakeTimeout: 5 * time.Second,
	}
	if got := DefaultLimits(); got != want {
		t.Fatalf("defaults %+v", got)
	}
	for _, n := range []int{-1, 0} {
		for _, set := range []func(*Limits){
			func(l *Limits) { l.SendMessages = n },
			func(l *Limits) { l.ReceiveMessages = n },
			func(l *Limits) { l.MaxPlain = n },
			func(l *Limits) { l.ConnectionsPerIP = n },
			func(l *Limits) { l.HandshakesPerIP = n },
			func(l *Limits) { l.Handshakes = n },
			func(l *Limits) { l.HandshakeTimeout = time.Duration(n) },
		} {
			l := want
			set(&l)
			if err := WithLimits(l)(new(Server)); err == nil {
				t.Fatalf("accepted %+v", l)
			}
		}
	}
	for _, depth := range []int{-1, want.SendMessages + 1} {
		l := want
		l.ReplayMessages = depth
		if (l.Validate() == nil) != (depth > 0) {
			t.Fatal("unexpected replay validation", depth)
		}
	}
	for _, size := range []int{1, 65501, 65502} {
		l := want
		l.MaxPlain = size
		if (l.Validate() == nil) != (size <= 65501) {
			t.Fatal("invalid message limit check", size)
		}
	}
}

func TestGracePeriodRounding(t *testing.T) {
	const maximum = math.MaxUint32 * time.Millisecond
	for _, tc := range []struct{ input, want time.Duration }{
		{0, 0},
		{time.Nanosecond, time.Millisecond},
		{time.Millisecond + 1, 2 * time.Millisecond},
		{maximum, maximum},
		{-1, -1},
		{maximum + 1, -1},
	} {
		l := DefaultLimits()
		l.GracePeriod = tc.input
		var s Server
		err := WithLimits(l)(&s)
		if (err != nil) != (tc.want < 0) || err == nil && s.limits.GracePeriod != tc.want {
			t.Fatalf("input %v got %v, %v", tc.input, s.limits.GracePeriod, err)
		}
	}
	l := DefaultLimits()
	l.GracePeriod = 100*time.Millisecond + 1
	s := startServer(t, WithLimits(l))
	b, _ := s.begin(t)
	if b.GraceMS != 101 || s.sessions.limits.GracePeriod != 101*time.Millisecond {
		t.Fatal(b.GraceMS, s.sessions.limits)
	}
}
