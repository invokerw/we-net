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

// ClientPolicy 保存单个逻辑会话的安全策略，零值表示跟随服务端配置。
// 一旦通过配置或首次握手固定了服务端公钥，后续连接就必须加密。
type ClientPolicy struct {
	Pinned ed25519.PublicKey // 预先指定或首次加密握手时记住的服务端签名公钥
}

func digest(records ...[]byte) []byte {
	hasher := sha256.New()
	for _, record := range records {
		hasher.Write(record)
	}
	return hasher.Sum(nil)
}

// Handshake 读取并校验 SERVER_HELLO。明文模式直接复用原链路，
// 加密模式下完成 KEY_REQ 和 KEY_ACK 交换后返回本次链路的加密通道。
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
	rsaCipher := NewRSAEncryptor(pub)
	wrapped, err := rsaCipher.Encrypt(clientKey[:], digest(serverHelloRecord))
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
	aesCipher, err := NewAESCipher(clientKey)
	if err != nil {
		return nil, err
	}
	nonce := keyAckRecord[headerSize : headerSize+nonceSize]
	ciphertext := keyAckRecord[headerSize+nonceSize:]
	additionalData := append(digest(serverHelloRecord, keyRequestRecord), keyAckRecord[:headerSize]...)
	key, err := aesCipher.Decrypt(nil, nonce, ciphertext, additionalData)
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}

// Server 先发送本端握手参数。启用加密时为每条链路生成独立的 ServerKey，
// 写出 KEY_ACK 后再将加密通道交给会话握手流程。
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
	aesCipher, err := NewAESCipher(clientKey)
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
	keyAckRecord = aesCipher.Encrypt(keyAckRecord, nonce, serverKey[:], additionalData)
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
	rsaCipher := NewRSADecryptor(private)
	key, err := rsaCipher.Decrypt(wrapped, digest(serverHelloRecord))
	if err != nil || len(key) != keySize {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}
