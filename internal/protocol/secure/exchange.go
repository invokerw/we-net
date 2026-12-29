package secure

import (
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"

	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

const keySize = 16
const nonceSize = 12

// hello 和 request 都是带帧头的原始记录，不能用重新序列化的消息替换。
func keyAckAAD(hello, request []byte) []byte {
	h := sha256.New()
	h.Write([]byte("we-net key ack"))
	h.Write(hello)
	h.Write(request)
	return h.Sum(nil)
}

// ClientExchange 只在验证服务端身份到处理 KEY_ACK 之间使用。
type ClientExchange struct {
	Request *pb.KeyReq
	hello   []byte
	aead    cipher.AEAD
}

func StartClient(h *pb.ServerHello, hello []byte, pinned ed25519.PublicKey) (*ClientExchange, error) {
	pub, err := verifyHello(h, pinned)
	if err != nil {
		return nil, err
	}
	var clientKey [keySize]byte
	rand.Read(clientKey[:])
	defer clear(clientKey[:])
	label := sha256.Sum256(hello)
	wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, pub, clientKey[:], label[:])
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	aead, err := newGCM(clientKey[:])
	if err != nil {
		return nil, err
	}
	return &ClientExchange{Request: &pb.KeyReq{WrappedClientKey: wrapped}, hello: hello, aead: aead}, nil
}

func (x *ClientExchange) Finish(link RecordLink, request []byte, ack *pb.KeyAck) (*Conn, error) {
	if len(ack.Nonce) != nonceSize || len(ack.WrappedServerKey) != keySize+TagSize {
		return nil, session.ProtocolError
	}
	key, err := x.aead.Open(nil, ack.Nonce, ack.WrappedServerKey, keyAckAAD(x.hello, request))
	if err != nil {
		return nil, session.EncryptionMismatch
	}
	defer clear(key)
	return newConn(link, key, true)
}

// Accept 生成本次连接的链路密钥。调用方在原链路上写完 KEY_ACK 后才能切换到 Conn。
func (key *ServerKey) Accept(link RecordLink, hello, request []byte, req *pb.KeyReq) (*Conn, *pb.KeyAck, error) {
	if len(req.WrappedClientKey) != rsaSize {
		return nil, nil, session.ProtocolError
	}
	label := sha256.Sum256(hello)
	clientKey, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, key.private, req.WrappedClientKey, label[:])
	defer clear(clientKey)
	if err != nil || len(clientKey) != keySize {
		return nil, nil, session.EncryptionMismatch
	}
	aead, err := newGCM(clientKey)
	if err != nil {
		return nil, nil, err
	}
	var serverKey [keySize]byte
	rand.Read(serverKey[:])
	defer clear(serverKey[:])
	ack := &pb.KeyAck{Nonce: make([]byte, nonceSize)}
	rand.Read(ack.Nonce)
	ack.WrappedServerKey = aead.Seal(nil, ack.Nonce, serverKey[:], keyAckAAD(hello, request))
	conn, err := newConn(link, serverKey[:], false)
	if err != nil {
		return nil, nil, err
	}
	return conn, ack, nil
}
