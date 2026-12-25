package secure

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"

	"github.com/invokerw/we-net/session"
)

const keySize = 16
const nonceSize = 12

func digest(records ...[]byte) []byte {
	hasher := sha256.New()
	for _, record := range records {
		hasher.Write(record)
	}
	return hasher.Sum(nil)
}

// Client 校验预先指定的服务端公钥，完成换钥后返回本次链路的加密通道。
func Client(ctx context.Context, link RecordLink, pinned ed25519.PublicKey) (RecordLink, error) {
	if err := link.WriteRecord(ctx, startRecord); err != nil {
		return nil, err
	}
	serverHelloRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	pub, err := acceptHello(serverHelloRecord, pinned)
	if err != nil {
		return nil, err
	}
	var clientKey [keySize]byte
	rand.Read(clientKey[:])
	defer clear(clientKey[:])
	wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, pub, clientKey[:], digest(serverHelloRecord))
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	keyRequestRecord := append(header(keyReq), wrapped...)
	if err := link.WriteRecord(ctx, keyRequestRecord); err != nil {
		return nil, err
	}
	keyAckRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	serverKey, err := unwrapServerKey(clientKey[:], serverHelloRecord, keyRequestRecord, keyAckRecord)
	if err != nil {
		return nil, err
	}
	defer clear(serverKey)
	return newConn(link, serverKey, true)
}

func unwrapServerKey(clientKey, serverHelloRecord, keyRequestRecord, keyAckRecord []byte) ([]byte, error) {
	if len(keyAckRecord) != headerSize+nonceSize+keySize+tagSize || !bytes.HasPrefix(keyAckRecord, header(keyAck)) {
		return nil, session.ProtocolError
	}
	aead, err := newGCM(clientKey)
	if err != nil {
		return nil, err
	}
	nonce := keyAckRecord[headerSize : headerSize+nonceSize]
	ciphertext := keyAckRecord[headerSize+nonceSize:]
	additionalData := append(digest(serverHelloRecord, keyRequestRecord), keyAckRecord[:headerSize]...)
	key, err := aead.Open(nil, nonce, ciphertext, additionalData)
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}

// Server 收到 START 后为每条链路独立换钥，写出 KEY_ACK 后再交给会话握手流程。
func Server(ctx context.Context, link RecordLink, key *ServerKey, offer Hello) (RecordLink, error) {
	start, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(start, startRecord) {
		return nil, session.ProtocolError
	}
	serverHelloRecord, err := encodeHello(offer, key)
	if err != nil {
		return nil, err
	}
	if err := link.WriteRecord(ctx, serverHelloRecord); err != nil {
		return nil, err
	}
	keyRequestRecord, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	clientKey, err := unwrapClientKey(key.private, serverHelloRecord, keyRequestRecord)
	if err != nil {
		return nil, err
	}
	defer clear(clientKey)
	aead, err := newGCM(clientKey)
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
	keyAckRecord = aead.Seal(keyAckRecord, nonce, serverKey[:], additionalData)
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
