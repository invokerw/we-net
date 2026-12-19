package secure

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"

	"github.com/invokerw/we-net/session"
)

const keySize = 16
const nonceSize = 12

// ClientPolicy belongs to one logical session. The zero value follows the
// server's offer. A configured or learned pin always requires encryption.
type ClientPolicy struct {
	Pinned ed25519.PublicKey
}

func digest(records ...[]byte) []byte {
	h := sha256.New()
	for _, record := range records {
		h.Write(record)
	}
	return h.Sum(nil)
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func (p *ClientPolicy) Handshake(ctx context.Context, link RecordLink) (RecordLink, Hello, error) {
	h, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, Hello{}, err
	}
	offer, pub, err := p.acceptHello(h)
	if err != nil {
		return nil, Hello{}, err
	}
	if pub == nil {
		return link, offer, nil
	}
	var clientKey [keySize]byte
	rand.Read(clientKey[:])
	defer clear(clientKey[:])
	wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, pub, clientKey[:], digest(h))
	if err != nil {
		return nil, Hello{}, session.EncryptionMismatch
	}
	q := append(header(keyReq), wrapped...)
	if err := link.WriteRecord(ctx, q); err != nil {
		return nil, Hello{}, err
	}
	a, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, Hello{}, err
	}
	serverKey, err := unwrapServerKey(clientKey[:], h, q, a)
	if err != nil {
		return nil, Hello{}, err
	}
	defer clear(serverKey)
	conn, err := newConn(link, serverKey, true)
	if err != nil {
		return nil, Hello{}, err
	}
	return conn, offer, nil
}

func unwrapServerKey(clientKey, h, q, a []byte) ([]byte, error) {
	if len(a) != headerSize+nonceSize+keySize+tagSize || !bytes.HasPrefix(a, header(keyAck)) {
		return nil, session.ProtocolError
	}
	gcm, err := newGCM(clientKey)
	if err != nil {
		return nil, err
	}
	key, err := gcm.Open(nil, a[headerSize:headerSize+nonceSize], a[headerSize+nonceSize:], append(digest(h, q), a[:headerSize]...))
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}

func Server(ctx context.Context, link RecordLink, pool *KeyPool, offer Hello) (RecordLink, error) {
	h, private, err := encodeHello(offer, pool)
	if err != nil {
		return nil, err
	}
	if err := link.WriteRecord(ctx, h); err != nil {
		return nil, err
	}
	if private == nil {
		return link, nil
	}
	q, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	clientKey, err := unwrapClientKey(private, h, q)
	if err != nil {
		return nil, err
	}
	defer clear(clientKey)
	gcm, err := newGCM(clientKey)
	if err != nil {
		return nil, err
	}
	var serverKey [keySize]byte
	rand.Read(serverKey[:])
	defer clear(serverKey[:])
	a := make([]byte, headerSize+nonceSize, headerSize+nonceSize+keySize+tagSize)
	copy(a, header(keyAck))
	rand.Read(a[headerSize:])
	a = gcm.Seal(a, a[headerSize:], serverKey[:], append(digest(h, q), a[:headerSize]...))
	conn, err := newConn(link, serverKey[:], false)
	if err != nil {
		return nil, err
	}
	if err := link.WriteRecord(ctx, a); err != nil {
		return nil, err
	}
	return conn, nil
}

func unwrapClientKey(private *rsa.PrivateKey, h, q []byte) ([]byte, error) {
	if len(q) != headerSize+rsaSize || !bytes.HasPrefix(q, header(keyReq)) {
		return nil, session.ProtocolError
	}
	key, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, private, q[headerSize:], digest(h))
	if err != nil || len(key) != keySize {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}
