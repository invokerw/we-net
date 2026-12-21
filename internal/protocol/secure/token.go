package secure

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
)

type TokenDigest [sha256.Size]byte

// NewToken 返回交给客户端的恢复令牌和服务端保存的令牌摘要。
func NewToken() ([32]byte, TokenDigest) {
	var token [32]byte
	rand.Read(token[:])
	return token, sha256.Sum256(token[:])
}

func (d TokenDigest) Matches(token [32]byte) bool {
	sum := sha256.Sum256(token[:])
	return subtle.ConstantTimeCompare(sum[:], d[:]) == 1
}
