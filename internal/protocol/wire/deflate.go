package wire

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
)

// Each slot can hold one BestSpeed writer and one reader. Their windows have
// fixed sizes and each operation accepts at most MaxPlain bytes. The pool may
// drop entries during GC. Separate reservations bound both active and retained
// workspaces even when Get misses an idle entry on another processor.
var (
	codecSlots = make(chan struct{}, min(runtime.GOMAXPROCS(0), 16))
	flatePool  sync.Pool
	retained   atomic.Int32
)

type flateWorkspace struct {
	writer    *flate.Writer
	input     bytes.Reader
	reader    io.ReadCloser
	cacheable bool
}

func acquireWorkspace() *flateWorkspace {
	codecSlots <- struct{}{}
	if w, ok := flatePool.Get().(*flateWorkspace); ok {
		return w
	}
	w := new(flateWorkspace)
	if retained.Add(1) <= int32(cap(codecSlots)) {
		w.cacheable = true
		runtime.AddCleanup(w, func(count *atomic.Int32) { count.Add(-1) }, &retained)
	} else {
		retained.Add(-1)
	}
	return w
}

func (w *flateWorkspace) release() {
	if w.cacheable {
		flatePool.Put(w)
	}
	<-codecSlots
}

func deflateBody(payload []byte) ([]byte, error) {
	w := acquireWorkspace()
	defer w.release()
	var out bytes.Buffer
	var length [2]byte
	binary.BigEndian.PutUint16(length[:], uint16(len(payload)))
	out.Write(length[:])
	if w.writer == nil {
		var err error
		w.writer, err = flate.NewWriter(&out, flate.BestSpeed)
		if err != nil {
			return nil, err
		}
	} else {
		w.writer.Reset(&out)
	}
	defer w.writer.Reset(io.Discard)
	if _, err := w.writer.Write(payload); err != nil {
		return nil, err
	}
	if err := w.writer.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func inflateBody(stream []byte, plainLen int) ([]byte, error) {
	w := acquireWorkspace()
	defer w.release()
	w.input.Reset(stream)
	defer w.input.Reset(nil)
	// bytes.Reader implements io.ByteReader so flate stops at the exact boundary.
	if w.reader == nil {
		w.reader = flate.NewReader(&w.input)
	} else if err := w.reader.(flate.Resetter).Reset(&w.input, nil); err != nil {
		return nil, err
	}
	defer w.reader.Close()
	payload, err := io.ReadAll(io.LimitReader(w.reader, int64(plainLen)+1))
	if err != nil || len(payload) != plainLen || w.input.Len() != 0 {
		return nil, ErrInvalidFrame
	}
	return payload, nil
}
