package secure

import (
	"crypto/aes"
	"crypto/cipher"
)

// AESCipher uses AES-GCM. Each encryption under the same key requires a unique 12-byte nonce.
type AESCipher struct {
	aead cipher.AEAD
}

func NewAESCipher(key []byte) (*AESCipher, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &AESCipher{aead: aead}, nil
}

// Encrypt appends the ciphertext and authentication tag to dst.
func (c *AESCipher) Encrypt(dst, nonce, plaintext, additionalData []byte) []byte {
	return c.aead.Seal(dst, nonce, plaintext, additionalData)
}

// Decrypt appends the authenticated plaintext to dst. Pass ciphertext[:0] to decrypt in place.
func (c *AESCipher) Decrypt(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	return c.aead.Open(dst, nonce, ciphertext, additionalData)
}
