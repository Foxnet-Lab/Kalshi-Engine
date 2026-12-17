// Vector encoding shared by the embedder (index time) and research (query
// time) — M2BC-AUD-01: every axis matches 1:1 and the hash is identical, so
// cosine similarity is meaningful across index/query. The encoder is
// version-gated (vector_version): a future version re-embeds or excludes old
// vectors — never silently mixes (§15.4).
package embed

import (
	"hash/fnv"
	"math"
	"strings"

	"kalshi-v2/internal/domain"
)

// VectorVersion is the current feature schema ("1.0").
const VectorVersion = "1.0"

// VectorDim = 4 channels x 2 dims: identity, context, market state, research.
const VectorDim = 8

// VectorInput is the encoder input (both embed.buildVector and the research
// analog probe use it).
type VectorInput struct {
	Domain      string
	Category    string
	Series      string
	Fingerprint string
	Book        domain.Book
	PRaw        float64 // research raw (pre-pass probe: 0.5)
	Conf        float64 // research confidence (pre-pass probe: 0.5)
	HasResearch bool
}

// EncodeVector computes the deterministic 8-dim vector for a version. v1.0:
// v[0..1] identity (domain/category, series), v[2..3] context (fingerprint
// hash, fingerprint length), v[4..5] market state (bid, depth), v[6..7]
// research state (p_raw, confidence).
func EncodeVector(in VectorInput, version string) []float32 {
	if version == "" {
		version = VectorVersion
	}
	v := make([]float32, VectorDim)
	pr, cf := 0.5, 0.5
	if in.HasResearch {
		pr, cf = in.PRaw, in.Conf
	}
	bid := 0.0
	if in.Book.YesBid != nil {
		bid = *in.Book.YesBid
	}
	switch version {
	default: // "1.0" (and future versions grow new axes/offsets)
		v[0] = HashF(in.Domain + ":" + in.Category)
		v[1] = HashF(in.Series)
		v[2] = HashF(in.Fingerprint)
		v[3] = float32(len(in.Fingerprint)%997) / 997
		v[4] = float32(clamp01(bid))
		v[5] = float32(clamp01(math.Log10(in.Book.YesSize+1) / 4))
		v[6] = float32(clamp01(pr))
		v[7] = float32(clamp01(cf))
	}
	return v
}

// HashF is the shared stable hash (both planes use it — M2BC-AUD-01).
func HashF(s string) float32 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return float32(h.Sum64()) / float32(math.MaxUint64)
}

// ClassifyDomain is the ONE shared §16 domain classifier (M2BC-AUD-06): the
// backfill path and the research registry both call it so backfilled vectors
// land in the SAME domain buckets AnalogQuery/PriorFor search. c is the
// pre-lowered "ticker title category" combined string.
func ClassifyDomain(c string) string {
	switch {
	case strings.Contains(c, "deterministic") || strings.Contains(c, "kmath") ||
		strings.Contains(c, "math") || strings.Contains(c, "1+1") || strings.Contains(c, "2+2"):
		return "deterministic"
	case strings.Contains(c, "weather"):
		return "weather"
	case strings.Contains(c, "nfl"):
		return "sports.nfl"
	case strings.Contains(c, "nba"):
		return "sports.nba"
	case strings.Contains(c, "mlb"):
		return "sports.mlb"
	case strings.Contains(c, "nhl"):
		return "sports.nhl"
	case strings.Contains(c, "ncaa") || strings.Contains(c, "college"):
		return "sports.ncaa"
	case strings.Contains(c, "soccer"):
		return "sports.soccer"
	case strings.Contains(c, "sport"):
		return "sports.nfl"
	case strings.Contains(c, "politic") || strings.Contains(c, "elect") || strings.Contains(c, "race"):
		return "politics"
	case strings.Contains(c, "crypto") || strings.Contains(c, "btc") || strings.Contains(c, "eth"):
		return "crypto"
	case strings.Contains(c, "cpi") || strings.Contains(c, "inflation") || strings.Contains(c, "macro") || strings.Contains(c, "econ"):
		return "econ.macro"
	case strings.Contains(c, "fx") || strings.Contains(c, "forex"):
		return "fx"
	}
	return "general"
}

func clamp01(f float64) float64 {
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}
