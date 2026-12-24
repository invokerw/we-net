package secure

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
)

// RSAEncryptor 使用 RSA-OAEP 和 SHA-256 加密。
type RSAEncryptor struct {
	key *rsa.PublicKey
}

func NewRSAEncryptor(key *rsa.PublicKey) *RSAEncryptor {
	return &RSAEncryptor{key: key}
}

func (e *RSAEncryptor) Encrypt(plaintext, label []byte) ([]byte, error) {
	return rsa.EncryptOAEP(sha256.New(), rand.Reader, e.key, plaintext, label)
}

// RSADecryptor 使用 RSA-OAEP 和 SHA-256 解密。
type RSADecryptor struct {
	key *rsa.PrivateKey
}

func NewRSADecryptor(key *rsa.PrivateKey) *RSADecryptor {
	return &RSADecryptor{key: key}
}

func (d *RSADecryptor) Decrypt(ciphertext, label []byte) ([]byte, error) {
	return rsa.DecryptOAEP(sha256.New(), rand.Reader, d.key, ciphertext, label)
}
