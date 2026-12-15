package protocol

import (
	"testing"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

func TestChangesCoalesceAndTransfer(t *testing.T) {
	c := NewChanges()
	a := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
	b := testEngine(t, session.DefaultLimits(), wire.None, nil, nil)
	defer a.Close(t.Context())
	defer b.Close(t.Context())
	a.Subscribe(c)
	b.Subscribe(c)
	a.Abandon(nil)
	b.Abandon(nil)
	if _, err := a.TrySend([]byte("new storage")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Wake():
	default:
		t.Fatal("missing change signal")
	}
	select {
	case <-c.Wake():
		t.Fatal("multiple signals for the same batch")
	default:
	}
	batch := c.Take()
	if len(batch) != 2 {
		t.Fatalf("got %d changes", len(batch))
	}
	if _, ok := batch[a]; !ok {
		t.Fatal("missing first engine")
	}
	if _, ok := batch[b]; !ok {
		t.Fatal("missing second engine")
	}
	a.Stop(session.Normal)
	b.Stop(session.Normal)
	c.Forget(b)
	select {
	case <-c.Wake():
	default:
		t.Fatal("missing close signal")
	}
	next := c.Take()
	if len(next) != 1 || len(batch) != 2 {
		t.Fatal("invalid transfer")
	}
	if _, ok := next[a]; !ok {
		t.Fatal("missing closed engine")
	}
}
