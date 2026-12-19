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
	hasher := sha256.New()
	for _, record := range records {
		hasher.Write(record)
	}
	return hasher.Sum(nil)
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func (policy *ClientPolicy) Handshake(ctx context.Context, link RecordLink) (RecordLink, Hello, error) {
	serverHelloRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, Hello{}, err
	}
	offer, pub, err := policy.acceptHello(serverHelloRecord)
	if err != nil {
		return nil, Hello{}, err
	}
	if pub == nil {
		return link, offer, nil
	}
	var clientKey [keySize]byte
	rand.Read(clientKey[:])
	defer clear(clientKey[:])
	wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, pub, clientKey[:], digest(serverHelloRecord))
	if err != nil {
		return nil, Hello{}, session.EncryptionMismatch
	}
	keyRequestRecord := append(header(keyReq), wrapped...)
	if err := link.WriteRecord(ctx, keyRequestRecord); err != nil {
		return nil, Hello{}, err
	}
	keyAckRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, Hello{}, err
	}
	serverKey, err := unwrapServerKey(clientKey[:], serverHelloRecord, keyRequestRecord, keyAckRecord)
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

func unwrapServerKey(clientKey, serverHelloRecord, keyRequestRecord, keyAckRecord []byte) ([]byte, error) {
	if len(keyAckRecord) != headerSize+nonceSize+keySize+tagSize || !bytes.HasPrefix(keyAckRecord, header(keyAck)) {
		return nil, session.ProtocolError
	}
	gcm, err := newGCM(clientKey)
	if err != nil {
		return nil, err
	}
	nonce := keyAckRecord[headerSize : headerSize+nonceSize]
	ciphertext := keyAckRecord[headerSize+nonceSize:]
	additionalData := append(digest(serverHelloRecord, keyRequestRecord), keyAckRecord[:headerSize]...)
	key, err := gcm.Open(nil, nonce, ciphertext, additionalData)
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}

func Server(ctx context.Context, link RecordLink, pool *KeyPool, offer Hello) (RecordLink, error) {
	serverHelloRecord, private, err := encodeHello(offer, pool)
	if err != nil {
		return nil, err
	}
	if err := link.WriteRecord(ctx, serverHelloRecord); err != nil {
		return nil, err
	}
	if private == nil {
		return link, nil
	}
	keyRequestRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	clientKey, err := unwrapClientKey(private, serverHelloRecord, keyRequestRecord)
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
	keyAckRecord := make([]byte, headerSize+nonceSize, headerSize+nonceSize+keySize+tagSize)
	copy(keyAckRecord, header(keyAck))
	nonce := keyAckRecord[headerSize:]
	rand.Read(nonce)
	additionalData := append(digest(serverHelloRecord, keyRequestRecord), keyAckRecord[:headerSize]...)
	keyAckRecord = gcm.Seal(keyAckRecord, nonce, serverKey[:], additionalData)
	conn, err := newConn(link, serverKey[:], false)
	if err != nil {
		return nil, err
	}
	if err := link.WriteRecord(ctx, keyAckRecord); err != nil {
		return nil, err
	}
	return conn, nil
}

func unwrapClientKey(private *rsa.PrivateKey, serverHelloRecord, keyRequestRecord []byte) ([]byte, error) {
	if len(keyRequestRecord) != headerSize+rsaSize || !bytes.HasPrefix(keyRequestRecord, header(keyReq)) {
		return nil, session.ProtocolError
	}
	wrapped := keyRequestRecord[headerSize:]
	key, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, private, wrapped, digest(serverHelloRecord))
	if err != nil || len(key) != keySize {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}
