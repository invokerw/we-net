package secure

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"slices"

	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

const (
	rsaSize    = 3072 / 8
	derSize    = 422 // PKIX 格式的 RSA-3072 公钥，公钥指数 e = 65537
	randomSize = 32
)

// ServerKey 保存单个实例的签名密钥和换钥用的 RSA 密钥。
type ServerKey struct {
	signer  ed25519.PrivateKey
	private *rsa.PrivateKey
	der     []byte
}

func NewServerKey(signer ed25519.PrivateKey) (*ServerKey, error) {
	if len(signer) != ed25519.PrivateKeySize || !ed25519.NewKeyFromSeed(signer.Seed()).Equal(signer) {
		return nil, errors.New("secure: invalid Ed25519 key")
	}
	key, err := rsa.GenerateKey(rand.Reader, rsaSize*8)
	if err != nil {
		return nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return nil, err
	}
	if key.E != 65537 || len(der) != derSize {
		return nil, errors.New("secure: invalid RSA public key")
	}
	return &ServerKey{signer: slices.Clone(signer), private: key, der: der}, nil
}

// 签名输入采用 message.proto 约定的定长字段顺序，避免依赖 Protobuf 序列化顺序。
func signatureInput(h *pb.ServerHello) []byte {
	b := []byte("we-net hello")
	b = binary.BigEndian.AppendUint32(b, uint32(h.Encryption))
	b = binary.BigEndian.AppendUint32(b, uint32(h.Compression))
	b = binary.BigEndian.AppendUint32(b, h.MaxPlainBytes)
	b = binary.BigEndian.AppendUint32(b, h.HeartbeatIntervalMs)
	b = binary.BigEndian.AppendUint32(b, h.HeartbeatTimeoutMs)
	b = binary.BigEndian.AppendUint32(b, h.ReconnectTimeoutMs)
	b = append(b, h.KeyExchange.ServerRandom...)
	return append(b, h.KeyExchange.PublicKeyDer...)
}

// SignHello 为当前链路附加换钥材料，签名同时保护通信参数。
func (key *ServerKey) SignHello(h *pb.ServerHello) {
	h.Encryption = pb.EncryptionType_ENCRYPTION_AES_GCM
	h.KeyExchange = &pb.KeyExchangeInfo{ServerRandom: make([]byte, randomSize), PublicKeyDer: slices.Clone(key.der)}
	rand.Read(h.KeyExchange.ServerRandom)
	h.KeyExchange.Signature = ed25519.Sign(key.signer, signatureInput(h))
}

func verifyHello(h *pb.ServerHello, pinned ed25519.PublicKey) (*rsa.PublicKey, error) {
	info := h.KeyExchange
	if info == nil || len(info.ServerRandom) != randomSize || len(info.PublicKeyDer) != derSize || len(info.Signature) != ed25519.SignatureSize {
		return nil, session.ProtocolError
	}
	if len(pinned) != ed25519.PublicKeySize || !ed25519.Verify(pinned, signatureInput(h), info.Signature) {
		return nil, session.EncryptionMismatch
	}
	parsed, err := x509.ParsePKIXPublicKey(info.PublicKeyDer)
	key, ok := parsed.(*rsa.PublicKey)
	if err != nil || !ok || key.N.BitLen() != rsaSize*8 || key.E != 65537 {
		return nil, session.EncryptionMismatch
	}
	canonical, err := x509.MarshalPKIXPublicKey(key)
	if err != nil || !bytes.Equal(info.PublicKeyDer, canonical) {
		return nil, session.EncryptionMismatch
	}
	return key, nil
}
