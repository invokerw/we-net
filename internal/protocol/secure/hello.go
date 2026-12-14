package secure

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"math/big"
	"slices"
	"sync/atomic"

	"github.com/invokerw/we-net/session"
)

const (
	serverHello = 1
	keyReq      = 2
	keyAck      = 3
	start       = 4
	headerSize  = 4
	helloPrefix = headerSize + 3 + 4 + 4 + 32
	rsaSize     = 3072 / 8
	derSize     = 422 // PKIX RSA-3072, e = 65537
	helloDomain = "we-net/4 hello"
)

func header(kind byte) []byte { return []byte{'W', 'N', 4, kind} }

// KCP requires a client write before the server can accept the link. The
// entire padded record must arrive before the server signs its response.
var startRecord = append(header(start), make([]byte, 576-headerSize)...)

func WriteStart(ctx context.Context, link RecordLink) error {
	return link.WriteRecord(ctx, startRecord)
}

func ReadStart(ctx context.Context, link RecordLink) error {
	b, err := link.ReadRecord(ctx)
	if err != nil {
		return err
	}
	if !bytes.Equal(b, startRecord) {
		return session.ProtocolError
	}
	return nil
}

// Hello contains the server's fixed settings, excluding per-link randomness.
type Hello struct {
	Encrypted, RequestsCredentials bool
	CompressionMask                byte
	MaxPlain, GraceMS              uint32
}

func (h Hello) valid() bool {
	return (h.CompressionMask == 1 || h.CompressionMask == 3) && h.MaxPlain > 0 && h.MaxPlain <= maxRecordSize-tagSize-18
}

type exchangeKey struct {
	private *rsa.PrivateKey
	der     []byte
}

// KeyPool publishes complete replacements atomically. A handshake holds only
// its selected key, including when a rotation occurs before KEY_REQ arrives.
type KeyPool struct {
	signer ed25519.PrivateKey
	size   int
	keys   atomic.Pointer[[]exchangeKey]
}

func NewKeyPool(signer ed25519.PrivateKey, size int) (*KeyPool, error) {
	if len(signer) != ed25519.PrivateKeySize || !ed25519.NewKeyFromSeed(signer.Seed()).Equal(signer) || size < 1 {
		return nil, errors.New("secure: invalid Ed25519 key or RSA pool size")
	}
	p := &KeyPool{signer: slices.Clone(signer), size: size}
	if err := p.Rotate(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *KeyPool) Rotate() error {
	keys := make([]exchangeKey, p.size)
	for i := range keys {
		key, err := rsa.GenerateKey(rand.Reader, rsaSize*8)
		if err != nil {
			return err
		}
		der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
		if err != nil {
			return err
		}
		if key.E != 65537 || len(der) != derSize {
			return errors.New("secure: invalid RSA public key")
		}
		keys[i] = exchangeKey{key, der}
	}
	p.keys.Store(&keys)
	return nil
}

func encodeHello(h Hello, pool *KeyPool) ([]byte, *rsa.PrivateKey, error) {
	if !h.valid() || h.Encrypted != (pool != nil) {
		return nil, nil, session.ProtocolError
	}
	b := make([]byte, helloPrefix)
	copy(b, header(serverHello))
	b[5] = h.CompressionMask
	if h.RequestsCredentials {
		b[6] = 1
	}
	binary.BigEndian.PutUint32(b[7:], h.MaxPlain)
	binary.BigEndian.PutUint32(b[11:], h.GraceMS)
	rand.Read(b[15:])
	if pool == nil {
		return append(b, 0, 0, 0, 0), nil, nil
	}
	i, err := rand.Int(rand.Reader, big.NewInt(int64(pool.size)))
	if err != nil {
		return nil, nil, err
	}
	key := (*pool.keys.Load())[i.Int64()]
	b[4] = 1
	b = binary.BigEndian.AppendUint16(b, derSize)
	b = append(b, key.der...)
	b = append(b, pool.signer.Public().(ed25519.PublicKey)...)
	sig := ed25519.Sign(pool.signer, append([]byte(helloDomain), b...))
	b = binary.BigEndian.AppendUint16(b, ed25519.SignatureSize)
	return append(b, sig...), key.private, nil
}

func (p *ClientPolicy) acceptHello(b []byte) (Hello, *rsa.PublicKey, error) {
	if len(b) < helloPrefix+4 || !bytes.HasPrefix(b, header(serverHello)) || b[4] > 1 || b[6] > 1 {
		return Hello{}, nil, session.ProtocolError
	}
	h := Hello{Encrypted: b[4] == 1, CompressionMask: b[5], RequestsCredentials: b[6] == 1,
		MaxPlain: binary.BigEndian.Uint32(b[7:]), GraceMS: binary.BigEndian.Uint32(b[11:])}
	if !h.valid() {
		return Hello{}, nil, session.ProtocolError
	}
	if !h.Encrypted {
		if len(b) != helloPrefix+4 || binary.BigEndian.Uint32(b[helloPrefix:]) != 0 {
			return Hello{}, nil, session.ProtocolError
		}
		if p.Pinned != nil {
			return Hello{}, nil, session.EncryptionMismatch
		}
		return h, nil, nil
	}
	const derEnd = helloPrefix + 2 + derSize
	const signedLen = derEnd + ed25519.PublicKeySize
	if len(b) != signedLen+2+ed25519.SignatureSize || binary.BigEndian.Uint16(b[helloPrefix:]) != derSize || binary.BigEndian.Uint16(b[signedLen:]) != ed25519.SignatureSize {
		return Hello{}, nil, session.ProtocolError
	}
	signer := ed25519.PublicKey(b[derEnd:signedLen])
	if p.Pinned != nil && !bytes.Equal(p.Pinned, signer) {
		return Hello{}, nil, session.EncryptionMismatch
	}
	if !ed25519.Verify(signer, append([]byte(helloDomain), b[:signedLen]...), b[signedLen+2:]) {
		return Hello{}, nil, session.EncryptionMismatch
	}
	der := b[helloPrefix+2 : derEnd]
	parsed, err := x509.ParsePKIXPublicKey(der)
	key, ok := parsed.(*rsa.PublicKey)
	if err != nil || !ok || key.N.BitLen() != rsaSize*8 || key.E != 65537 {
		return Hello{}, nil, session.EncryptionMismatch
	}
	canonical, err := x509.MarshalPKIXPublicKey(key)
	if err != nil || !bytes.Equal(der, canonical) {
		return Hello{}, nil, session.EncryptionMismatch
	}
	// The first offer in auto mode establishes continuity, not identity.
	// Pin before KEY_REQ so a lost KEY_ACK cannot cause a plaintext retry.
	if p.Pinned == nil {
		p.Pinned = slices.Clone(signer)
	}
	return h, key, nil
}
