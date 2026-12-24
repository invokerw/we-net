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
	serverHello      = 1
	keyReq           = 2
	keyAck           = 3
	start            = 4
	headerSize       = 4
	packetHeaderSize = 20 // 与 wire.HeaderSize 一致，握手时预留明文包头。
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

type exchangeKey struct {
	private *rsa.PrivateKey
	der     []byte
}

// KeyPool 以原子方式替换整组密钥。每次握手只持有选定的密钥，
// 即使在 KEY_REQ 到达前发生轮换，也继续使用该密钥。
type KeyPool struct {
	signer ed25519.PrivateKey            // 签署 SERVER_HELLO 的身份密钥，轮换 RSA 密钥时保持不变
	size   int                           // 每次轮换生成的 RSA 密钥对数量
	keys   atomic.Pointer[[]exchangeKey] // 新握手可选用的完整密钥集合
}

// NewKeyPool 校验并复制签名私钥，生成首批用于握手的 RSA 密钥对。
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

// Rotate 在整批新密钥生成成功后才发布，任一密钥生成失败时继续使用原密钥池。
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
	b[5] = h.Compression
	binary.BigEndian.PutUint32(b[6:], h.MaxPlain)
	binary.BigEndian.PutUint32(b[10:], h.GraceMS)
	rand.Read(b[14:])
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
		if len(b) != helloPrefix+4 || binary.BigEndian.Uint32(b[helloPrefix:]) != 0 {
			return Hello{}, nil, session.ProtocolError
		}
		if policy.Pinned != nil {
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
	if policy.Pinned != nil && !bytes.Equal(policy.Pinned, signer) {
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
	// 自动模式下，首次握手只能为后续连接提供公钥比对依据，无法验证网关的真实身份。
	// 在发送 KEY_REQ 前固定公钥，避免 KEY_ACK 丢失后回退到明文重试。
	if policy.Pinned == nil {
		policy.Pinned = slices.Clone(signer)
	}
	return h, key, nil
}
