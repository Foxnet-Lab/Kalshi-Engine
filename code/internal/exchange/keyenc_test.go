package exchange

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
)

// M1 carryover (CODE-M0 TODO #5): encrypted PKCS#8 keys decrypt via
// KALSHI_KEY_PASSPHRASE.
func TestEncryptedPKCS8Key(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := x509.EncryptPEMBlock(rand.Reader, "PRIVATE KEY", der, []byte("s3cret"), x509.PEMCipherAES256)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "enc.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(enc), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("KALSHI_KEY_PASSPHRASE", "")
	old := os.Getenv("KALSHI_KEY_PASSPHRASE")
	defer os.Setenv("KALSHI_KEY_PASSPHRASE", old)

	// No passphrase -> clear error naming the env var.
	if _, err := New(Config{KeyFile: path, KeyID: "k"}); err == nil {
		t.Fatal("encrypted key without passphrase must fail")
	}
	// Correct passphrase -> parsed.
	t.Setenv("KALSHI_KEY_PASSPHRASE", "s3cret")
	if _, err := New(Config{KeyFile: path, KeyID: "k"}); err != nil {
		t.Fatalf("encrypted PKCS#8 rejected with passphrase: %v", err)
	}
	// Wrong passphrase -> error, not a silent default.
	t.Setenv("KALSHI_KEY_PASSPHRASE", "wrong")
	if _, err := New(Config{KeyFile: path, KeyID: "k"}); err == nil {
		t.Fatal("wrong passphrase must fail")
	}
}
