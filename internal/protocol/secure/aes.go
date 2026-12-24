package secure

import (
	"crypto/aes"
	"crypto/cipher"
)

// AESCipher 使用 AES-GCM。同一密钥下，每次加密必须使用唯一的 12 字节 nonce。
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

// Encrypt 将密文和认证标签追加到 dst。
func (c *AESCipher) Encrypt(dst, nonce, plaintext, additionalData []byte) []byte {
	return c.aead.Seal(dst, nonce, plaintext, additionalData)
}

// Decrypt 将认证通过的明文追加到 dst。传入 ciphertext[:0] 可原地解密。
func (c *AESCipher) Decrypt(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	return c.aead.Open(dst, nonce, ciphertext, additionalData)
}
