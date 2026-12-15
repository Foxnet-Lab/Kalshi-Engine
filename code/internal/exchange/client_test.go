package exchange

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"net/url"
	"testing"
)

func TestSignEd25519VectorsOverPreSignText(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ts := "1234567890123"
	path := "/trade-api/v2/portfolio/balance"
	sig, err := sign(ts, "GET", path, priv)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.DecodeString(sig)
	if err != nil {
		t.Fatal(err)
	}
	// §12.2: signature verifies over {timestamp_ms}{METHOD}{path_without_query}.
	if !ed25519.Verify(pub, []byte(ts+"GET"+path), raw) {
		t.Fatal("signature does not verify over pre-sign text")
	}
	// And must NOT verify over any variant (guards the exact text).
	if ed25519.Verify(pub, []byte(path+"GET"+ts), raw) {
		t.Fatal("signature verified over wrong text order — pre-sign text is wrong")
	}
}

func TestStripQueryBeforeSign(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	u, _ := url.Parse("https://external-api.kalshi.com/trade-api/v2/markets?limit=1&status=open")
	p := stripQuery(u)
	if p != "/trade-api/v2/markets" {
		t.Fatalf("stripQuery = %q, want /trade-api/v2/markets", p)
	}
	sig, _ := sign("123", "GET", p, priv)
	raw, _ := base64.StdEncoding.DecodeString(sig)
	if !ed25519.Verify(pub, []byte("123GET/trade-api/v2/markets"), raw) {
		t.Fatal("signature must cover the query-stripped path (§12.2)")
	}
}
