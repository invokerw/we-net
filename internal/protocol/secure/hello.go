package secure

import (
	"context"
	"fmt"
	"time"

	"github.com/invokerw/we-net/session"
)

// A hello or rejection occupies one complete record, before OPEN or RESUME.
// The original server hello requests credentials. Anonymous servers explicitly
// opt out, including in the authenticated payload of their Noise response.
const (
	plaintextClientHello = prologue + "/plain/client"
	plaintextServerHello = prologue + "/plain/server"
	plaintextAnonymous   = plaintextServerHello + "/anonymous"
	plaintextOnly        = prologue + "/reject/plaintext-only"
	noiseRequired        = prologue + "/reject/noise-required"
	noiseHelloSize       = 32 + tagSize
)

// RejectRecord gives queued transports a chance to deliver a terminal record.
// Stream peers normally close as soon as they read it.
func RejectRecord(ctx context.Context, link RecordLink, record []byte) {
	if err := link.WriteRecord(ctx, record); err != nil {
		return
	}
	drain, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_, _ = link.ReadRecord(drain)
}

func PlaintextClient(ctx context.Context, link RecordLink) (requestsCredentials bool, err error) {
	if err := link.WriteRecord(ctx, []byte(plaintextClientHello)); err != nil {
		return false, err
	}
	reply, err := link.ReadRecord(ctx)
	if err != nil {
		return false, err
	}
	switch string(reply) {
	case plaintextServerHello:
		return true, nil
	case plaintextAnonymous:
		return false, nil
	case noiseRequired:
		return false, fmt.Errorf("%w: server requires a pinned Noise public key", session.EncryptionMismatch)
	default:
		return false, session.ProtocolError
	}
}

func PlaintextServer(ctx context.Context, link RecordLink, requestCredentials bool) error {
	hello, err := link.ReadRecord(ctx)
	if err != nil {
		return err
	}
	if len(hello) == noiseHelloSize {
		RejectRecord(ctx, link, []byte(plaintextOnly))
		return session.EncryptionMismatch
	}
	if string(hello) != plaintextClientHello {
		return session.ProtocolError
	}
	reply := plaintextAnonymous
	if requestCredentials {
		reply = plaintextServerHello
	}
	return link.WriteRecord(ctx, []byte(reply))
}
