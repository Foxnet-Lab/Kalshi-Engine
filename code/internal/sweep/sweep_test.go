package sweep

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"kalshi-v2/internal/exchange"
)

// M1-BUNDLE-SPEC §2.1: cursor-paginated walk feeds the hot set; only open
// markets above MinDepth make the shortlist.
func TestWalkOnceCursorPaginationAndShortlist(t *testing.T) {
	var pages int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages++
		if r.URL.Query().Get("cursor") == "" {
			_, _ = fmt.Fprint(w, `{"markets":[
				{"ticker":"KX-1","series_ticker":"KX","status":"open","liquidity":90,"open_interest":10},
				{"ticker":"KX-2","series_ticker":"KX","status":"open","liquidity":1,"open_interest":0},
				{"ticker":"KX-3","series_ticker":"KX","status":"closed","liquidity":500,"open_interest":0}
			],"cursor":"p2"}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"markets":[
			{"ticker":"KX-4","series_ticker":"KX","status":"open","liquidity":60,"open_interest":5},
			{"ticker":"KX-5","series_ticker":"KX","status":"open","liquidity":0,"open_interest":0}
		],"cursor":""}`)
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(priv)
	keyPath := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := exchange.New(exchange.Config{BaseURL: srv.URL, KeyID: "k", KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}

	var fed []string
	s := New(cl, Options{PageSize: 3, MinDepth: 50, MaxPages: 10}, func(list []string) { fed = append(fed, list...) })
	out, err := s.WalkOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pages != 2 {
		t.Fatalf("pages = %d, want 2 (cursor pagination)", pages)
	}
	// KX-1 (90+10>=50, open), KX-4 (60+5>=50, open); KX-2 below depth; KX-3 closed.
	want := map[string]bool{"KX-1": true, "KX-4": true}
	if len(out) != 2 || !want[out[0]] || !want[out[1]] {
		t.Fatalf("shortlist = %v", out)
	}
	if len(fed) != 2 {
		t.Fatalf("hot feed = %v", fed)
	}
	if s.Wandered() != 6 {
		t.Fatalf("wandered = %d, want 6", s.Wandered())
	}
}
