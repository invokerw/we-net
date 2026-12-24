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
	"slices"

	"github.com/invokerw/we-net/session"
)

const (
	serverHello      = 1
	keyReq           = 2
	keyAck           = 3
	start            = 4
	headerSize       = 4
	packetHeaderSize = 16 // 会话协议帧头。
	helloPrefix      = headerSize + 2 + 4 + 4 + 32
	rsaSize          = 3072 / 8
	derSize          = 422 // PKIX 格式的 RSA-3072 公钥，公钥指数 e = 65537
	helloDomain      = "we-net/11 hello"
)

func header(kind byte) []byte { return []byte{'W', 'N', 11, kind} }

// 使用 KCP 时，客户端必须先写入数据，服务端才能接入该链路。
// 服务端收到完整的填充记录后，才能对响应签名。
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

// Hello 保存服务端的固定配置，不含为每条链路单独生成的随机数据。
type Hello struct {
	Encrypted         bool   // 是否需要换钥并对后续记录启用 AES-GCM
	Compression       byte   // 双向 DATA 使用的压缩算法编号，0 表示不压缩
	MaxPlain, GraceMS uint32 // 单条消息压缩前的载荷上限（字节）、断线恢复宽限期（毫秒）
}

func (h Hello) valid() bool {
	return h.Compression <= 1 && h.MaxPlain > 0 && h.MaxPlain <= maxRecordSize-tagSize-packetHeaderSize
}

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

func encodeHello(h Hello, key *ServerKey) ([]byte, *rsa.PrivateKey, error) {
	if !h.valid() || !h.Encrypted || key == nil {
		return nil, nil, session.ProtocolError
	}
	b := make([]byte, helloPrefix)
	copy(b, header(serverHello))
	b[5] = h.Compression
	binary.BigEndian.PutUint32(b[6:], h.MaxPlain)
	binary.BigEndian.PutUint32(b[10:], h.GraceMS)
	rand.Read(b[14:])
	b[4] = 1
	b = binary.BigEndian.AppendUint16(b, derSize)
	b = append(b, key.der...)
	b = append(b, key.signer.Public().(ed25519.PublicKey)...)
	sig := ed25519.Sign(key.signer, append([]byte(helloDomain), b...))
	b = binary.BigEndian.AppendUint16(b, ed25519.SignatureSize)
	return append(b, sig...), key.private, nil
}

// acceptHello 校验首包格式和加密策略。加密模式下还需核对签名身份、签名及换钥公钥。
func (policy *ClientPolicy) acceptHello(b []byte) (Hello, *rsa.PublicKey, error) {
	if len(b) < helloPrefix+4 || !bytes.HasPrefix(b, header(serverHello)) || b[4] > 1 {
		return Hello{}, nil, session.ProtocolError
	}
	h := Hello{Encrypted: b[4] == 1, Compression: b[5],
		MaxPlain: binary.BigEndian.Uint32(b[6:]), GraceMS: binary.BigEndian.Uint32(b[10:])}
	if !h.valid() {
		return Hello{}, nil, session.ProtocolError
	}
	if !h.Encrypted {
		return Hello{}, nil, session.EncryptionMismatch
	}
	const derEnd = helloPrefix + 2 + derSize
	const signedLen = derEnd + ed25519.PublicKeySize
	if len(b) != signedLen+2+ed25519.SignatureSize || binary.BigEndian.Uint16(b[helloPrefix:]) != derSize || binary.BigEndian.Uint16(b[signedLen:]) != ed25519.SignatureSize {
		return Hello{}, nil, session.ProtocolError
	}
	signer := ed25519.PublicKey(b[derEnd:signedLen])
	if !bytes.Equal(policy.Pinned, signer) {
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
	return h, key, nil
}
