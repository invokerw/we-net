package drivers_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

func TestRecordContract(t *testing.T) {
	// kcp-go lazily starts its bounded, process-wide sender pool on the first write.
	// The workers live for the process lifetime. Per-link and listener loops are checked.
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent(), goleak.IgnoreAnyFunction("github.com/xtaci/kcp-go/v5.sendWorker"))
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	sr, err := drivers.NewRegistry(ws.NewTLS(ws.WithTLSConfig(&tls.Config{Certificates: cert.TLS.Certificates})))
	if err != nil {
		t.Fatal(err)
	}
	cr, err := drivers.NewRegistry(ws.NewTLS(ws.WithHTTPClient(cert.Client())))
	if err != nil {
		t.Fatal(err)
	}
	for _, scheme := range []string{"tcp", "ws", "wss", "kcp"} {
		t.Run(scheme, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			ep := scheme + "://127.0.0.1:0"
			sd, err := sr.Lookup(ep)
			if err != nil {
				t.Fatal(err)
			}
			ln, err := sd.Listen(ctx, ep)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
			_, err = ln.Accept(wait)
			stop()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("accept deadline", err)
			}
			cd, err := cr.Lookup(ep)
			if err != nil {
				t.Fatal(err)
			}
			a, err := cd.Dial(ctx, scheme+"://"+ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			if err := a.WriteRecord(ctx, []byte{1}); err != nil {
				t.Fatal(err)
			}
			b, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			if p, err := b.ReadRecord(ctx); err != nil || !bytes.Equal(p, []byte{1}) {
				t.Fatal("first record", err)
			}
			for _, direction := range []struct{ from, to transport.Link }{{a, b}, {b, a}} {
				var retained [][]byte
				for i, size := range []int{1, transport.MaxRecordSize, 3} {
					buf := bytes.Repeat([]byte{byte(i + 1)}, size)
					if err := direction.from.WriteRecord(ctx, buf); err != nil {
						t.Fatal(err)
					}
					clear(buf)
					p, err := direction.to.ReadRecord(ctx)
					if err != nil {
						t.Fatal(err)
					}
					retained = append(retained, p)
				}
				for i, size := range []int{1, transport.MaxRecordSize, 3} {
					if !bytes.Equal(retained[i], bytes.Repeat([]byte{byte(i + 1)}, size)) {
						t.Fatalf("retained record %d", i)
					}
				}
			}
			if st := b.Stats(); st.RecordsIn != 4 || st.RecordsOut != 3 || st.MaxRecordIn != transport.MaxRecordSize || st.BytesIn != 1+transport.MaxRecordSize+4 {
				t.Fatalf("stats: %+v", st)
			}
			read := make(chan error, 1)
			go func() { _, err := b.ReadRecord(context.Background()); read <- err }()
			if err := b.WriteRecord(ctx, make([]byte, 65536)); !errors.Is(err, transport.ErrRecordTooLarge) {
				t.Fatal("size error", err)
			}
			select {
			case err := <-read:
				if err == nil {
					t.Fatal("reader on closed link succeeded")
				}
			case <-ctx.Done():
				t.Fatal("blocked reader survived close")
			}
			if err := b.Close(); err != nil {
				t.Fatal("repeated close", err)
			}
			waiting := make(chan error, 1)
			go func() { _, err := ln.Accept(context.Background()); waiting <- err }()
			if err := ln.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-waiting:
				if err == nil {
					t.Fatal("accepted on closed listener")
				}
			case <-ctx.Done():
				t.Fatal("blocked accept survived close")
			}
		})
	}
}
