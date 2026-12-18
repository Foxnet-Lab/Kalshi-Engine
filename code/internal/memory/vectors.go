package memory

// §15.5 analog vectors: derived table (rebuildable), in-process brute-force
// index rebuilt at boot, point-in-time (I9) queries, settled-outcome labels,
// tie-out flag, and calibration-seed priors.

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LabeledVector is one vector_record row.
type LabeledVector struct {
	Ticker        string
	VectorVersion string
	Vec           []float32
	Domain        string
	Category      string
	Series        string
	CloseAt       time.Time
	Label         *float64 // set ONLY from settled outcomes / tie-outs
	LabelTS       time.Time
	LabelSource   string
	TiedOut       bool // false = flagged (MEMORY tab) + excluded from PriorFor seeds
}

// AnalogHit is one retrieved settled analog (score = cosine similarity).
type AnalogHit struct {
	Ticker   string
	Domain   string
	Category string
	Series   string
	Label    float64
	LabelTS  time.Time
	Score    float64
}

// AnalogQueryResult is the §15.5 query output (also logged to analog_events).
type AnalogQueryResult struct {
	Domain          string
	At              time.Time
	BaseRate        float64 // mean label of the retrieved settled group
	Hits            []AnalogHit
	TiedOutExcluded int
}

// PriorBucket is one calibration-seed bucket (settled labels only).
type PriorBucket struct {
	Bucket   string // "0.00-0.10" style… actually label bucket index
	LabelL   float64
	Count    int
	BaseRate float64
}

// vecRow is the in-process analog row.
type vecRow struct {
	ticker                   string
	version                  string
	domain, category, series string
	vec                      []float32
	label                    *float64
	labelTS                  time.Time
	labelSource              string
	tiedOut                  bool
}

// pendingLabel keeps a settle outcome (hasOutcome=true) that arrived BEFORE the
// first book.record, OR a standalone tied_out override (hasOutcome=false) —
// separately applied so SetTiedOut(tk, false) never fabricates a label on an
// unsettled market (M2BC-AUD-08).
type pendingLabel struct {
	hasOutcome bool
	label      float64
	ts         time.Time
	source     string
	tied       bool
}

// VectorIndex is the in-process brute-force analog index (rebuilt at boot).
// dims tracks the dynamic dimension per vector_version (8 for deterministic
// 1.0, 1024 for bge-m3 2.0, ...); fixed-size arrays are never assumed.
type VectorIndex struct {
	mu       sync.Mutex
	byTicker map[string]*vecRow
	dims     map[string]int
}

func newVectorIndex() *VectorIndex {
	return &VectorIndex{byTicker: map[string]*vecRow{}, dims: map[string]int{}}
}

func (ix *VectorIndex) rebuild(rows []*vecRow) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.byTicker = map[string]*vecRow{}
	ix.dims = map[string]int{}
	for _, r := range rows {
		ix.byTicker[r.ticker] = r
		if _, ok := ix.dims[r.version]; !ok {
			ix.dims[r.version] = len(r.vec)
		}
	}
}

func (ix *VectorIndex) set(r *vecRow) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.byTicker[r.ticker] = r
	ix.dims[r.version] = len(r.vec)
}

func (ix *VectorIndex) dimFor(version string) (int, bool) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	d, ok := ix.dims[version]
	return d, ok
}

// VectorDim returns the stored vector dimension for a vector_version (if any
// row of that version is indexed).
func (s *Store) VectorDim(version string) (int, bool) {
	if version == "" {
		version = VectorVersionDefault
	}
	return s.idx.dimFor(version)
}

func vecFromBlob(b []byte) []float32 {
	out := make([]float32, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[i*4:]))
	}
	return out
}

func blobFromVec(v []float32) []byte {
	b := make([]byte, len(v)*4)
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(f))
	}
	return b
}

// RebuildFromDB loads all vector_records into the in-process index.
func (ix *VectorIndex) RebuildFromDB(s *Store) error {
	return ix.reload(s)
}

// reload loads all vector_records into the in-process index.
func (ix *VectorIndex) reload(s *Store) error {
	rows, err := s.db.Query(`SELECT ticker, vector_version, vec_blob, domain, category, series,
		label, label_ts, label_source, tied_out FROM vector_records`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var out []*vecRow
	seenDims := map[string]int{}
	for rows.Next() {
		var (
			r        vecRow
			blob     []byte
			label    *float64
			labelTS  *string
			labelSrc string
			tied     int
		)
		if err := rows.Scan(&r.ticker, &r.version, &blob, &r.domain, &r.category, &r.series,
			&label, &labelTS, &labelSrc, &tied); err != nil {
			return err
		}
		if len(blob)%4 != 0 || len(blob) == 0 {
			return fmt.Errorf("memory: vector dimension mismatch on read: version %s ticker %s has %d bytes (must be a non-empty f32 blob)", r.version, r.ticker, len(blob))
		}
		dim := len(blob) / 4
		if prev, ok := seenDims[r.version]; ok && prev != dim {
			return fmt.Errorf("memory: vector dimension mismatch on read for version %s: ticker %s has dim %d, expected %d", r.version, r.ticker, dim, prev)
		}
		seenDims[r.version] = dim
		r.vec = vecFromBlob(blob)
		r.label = label
		if labelTS != nil {
			r.labelTS = parseTS(*labelTS)
		}
		r.labelSource = labelSrc
		r.tiedOut = tied != 0
		out = append(out, &r)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	ix.rebuild(out)
	return nil
}

// UpsertVector writes/updates one vector_record and the in-process index
// (derived — the row may be replaced on re-embed, vector_version tracked).
// A pending settle label (EvSettle before the first book.record — M2BC-AUD-04)
// is applied to the vector here.
func (s *Store) UpsertVector(lv LabeledVector) error {
	if len(lv.Vec) == 0 {
		return nil
	}
	if lv.VectorVersion == "" {
		lv.VectorVersion = VectorVersionDefault
	}
	var label *float64
	var labelTS *string
	if lv.Label != nil {
		label = lv.Label
		t := fmtTS(lv.LabelTS)
		labelTS = &t
	}
	tied := 0
	if lv.TiedOut {
		tied = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if want, ok := s.idx.dimFor(lv.VectorVersion); ok && want != len(lv.Vec) {
		return fmt.Errorf("memory: vector dimension mismatch on write for version %s: got dim %d, want %d", lv.VectorVersion, len(lv.Vec), want)
	}
	src := lv.LabelSource
	pl, pending := s.pending[lv.Ticker]
	if pending && pl.hasOutcome {
		v := pl.label
		label, labelTS = &v, ptr(fmtTS(pl.ts))
		tied = boolInt(pl.tied)
		src = pl.source // propagate the settle source into label_source (M2BC-AUD-08)
		delete(s.pending, lv.Ticker)
	} else if pending {
		// tied_out-only override: apply the flag but NEVER a fabricated label.
		tied = boolInt(pl.tied)
		delete(s.pending, lv.Ticker)
	}
	// A re-embed or tied-only override must never drop an EXISTING label from
	// the derived row (M2BC-AUD-08): coalesce against the current index row.
	labelSrc := labelSourceIf(label, src)
	if label == nil {
		s.idx.mu.Lock()
		cur, ok := s.idx.byTicker[lv.Ticker]
		var curLabel *float64
		var curTS time.Time
		var curSrc string
		if ok && cur.label != nil {
			v := *cur.label
			curLabel = &v
			curTS = cur.labelTS
			curSrc = cur.labelSource
		}
		s.idx.mu.Unlock()
		if curLabel != nil {
			label = curLabel
			ts := fmtTS(curTS)
			labelTS = &ts
			labelSrc = curSrc
		}
	}
	_, err := s.db.Exec(`INSERT INTO vector_records(ticker, vector_version, vec_blob, domain, category, series,
		close_at, label, label_ts, label_source, tied_out) VALUES(?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(ticker) DO UPDATE SET vector_version=excluded.vector_version, vec_blob=excluded.vec_blob,
		domain=excluded.domain, category=excluded.category, series=excluded.series, close_at=excluded.close_at,
		label=COALESCE(excluded.label, vector_records.label),
		label_ts=COALESCE(excluded.label_ts, vector_records.label_ts),
		label_source=CASE WHEN excluded.label IS NULL THEN vector_records.label_source ELSE excluded.label_source END,
		tied_out=CASE WHEN excluded.label IS NULL THEN vector_records.tied_out ELSE excluded.tied_out END`,
		lv.Ticker, lv.VectorVersion, blobFromVec(lv.Vec), lv.Domain, lv.Category, lv.Series,
		fmtTS(lv.CloseAt), label, labelTS, labelSrc, tied)
	if err != nil {
		return err
	}
	s.idx.set(&vecRow{ticker: lv.Ticker, version: lv.VectorVersion, domain: lv.Domain, category: lv.Category, series: lv.Series,
		vec: lv.Vec, label: label, labelTS: parseTS(tsOf(labelTS)), labelSource: labelSrc, tiedOut: tied != 0})
	return nil
}

func labelSourceIf(label *float64, fallback string) string {
	if label != nil {
		return fallback
	}
	return ""
}

func ptr(s string) *string { return &s }

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func tsOf(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// DeleteVector removes one derived vector row (derived = rebuildable).
func (s *Store) DeleteVector(ticker string) error {
	s.idx.mu.Lock()
	delete(s.idx.byTicker, ticker)
	s.idx.mu.Unlock()
	return s.exec(`DELETE FROM vector_records WHERE ticker=?`, ticker)
}

// ClearVectors drops all derived vectors (used by --rebuild-index before
// re-embedding from the append-only stores).
func (s *Store) ClearVectors() error {
	s.idx.mu.Lock()
	s.idx.byTicker = map[string]*vecRow{}
	s.idx.dims = map[string]int{}
	s.idx.mu.Unlock()
	return s.exec(`DELETE FROM vector_records`)
}

// SetSettleLabel stamps a settled outcome label (I9: labels ONLY from settled
// outcomes / tie-outs). If the vector has not arrived yet (EvSettle before the
// first book.record — M2BC-AUD-04) the label is PENDING and applied by the
// next UpsertVector, so it is never lost.
func (s *Store) SetSettleLabel(ticker string, outcome float64, labelTS time.Time, source string, tiedOut bool) (bool, error) {
	t := fmtTS(labelTS)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending[ticker] = pendingLabel{hasOutcome: true, label: outcome, ts: labelTS, source: source, tied: tiedOut}
	var prev *float64
	err := s.db.QueryRow(`SELECT label FROM vector_records WHERE ticker=?`, ticker).Scan(&prev)
	if err != nil {
		// No vector row yet — the pending label rides the next UpsertVector.
		return false, nil
	}
	_, err = s.db.Exec(`UPDATE vector_records SET label=?, label_ts=?, label_source=?, tied_out=? WHERE ticker=?`,
		outcome, t, source, boolInt(tiedOut), ticker)
	if err != nil {
		return false, err
	}
	s.idx.mu.Lock()
	if r, ok := s.idx.byTicker[ticker]; ok {
		v := outcome
		r.label, r.labelTS, r.labelSource, r.tiedOut = &v, labelTS, source, tiedOut
	}
	s.idx.mu.Unlock()
	return prev == nil, nil
}

// SetTiedOut flips the tie-out flag (false = flagged in MEMORY, excluded from
// calibration seeds, still queryable as an analog).
func (s *Store) SetTiedOut(ticker string, tiedOut bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tiedOut {
		delete(s.pending, ticker)
	} else {
		s.pending[ticker] = pendingLabel{ts: time.Now().UTC(), tied: false}
	}
	if _, err := s.db.Exec(`UPDATE vector_records SET tied_out=? WHERE ticker=?`, boolInt(tiedOut), ticker); err != nil {
		return err
	}
	s.idx.mu.Lock()
	if r, ok := s.idx.byTicker[ticker]; ok {
		r.tiedOut = tiedOut
	}
	s.idx.mu.Unlock()
	return nil
}

// VectorCount returns the number of vectors in the index (telemetry).
func (s *Store) VectorCount() int {
	s.idx.mu.Lock()
	defer s.idx.mu.Unlock()
	return len(s.idx.byTicker)
}

// Vector returns the in-process vector for a ticker (telemetry/tests —
// M2BC-AUD-08 fidelity assertions).
func (s *Store) Vector(ticker string) (LabeledVector, bool) {
	s.idx.mu.Lock()
	defer s.idx.mu.Unlock()
	r, ok := s.idx.byTicker[ticker]
	if !ok {
		return LabeledVector{}, false
	}
	return LabeledVector{
		Ticker: r.ticker, VectorVersion: r.version, Vec: append([]float32(nil), r.vec...),
		Domain: r.domain, Category: r.category, Series: r.series,
		Label: r.label, LabelTS: r.labelTS, LabelSource: r.labelSource, TiedOut: r.tiedOut,
	}, true
}

// TiedOutTickers returns tickers flagged tied_out=false (MEMORY tab warnings).
func (s *Store) TiedOutTickers() []string {
	s.idx.mu.Lock()
	defer s.idx.mu.Unlock()
	var out []string
	for tk, r := range s.idx.byTicker {
		if r.label != nil && !r.tiedOut {
			out = append(out, tk)
		}
	}
	return out
}

func cosine(a, b []float32) float64 {
	var dot, na, nb float64
	for i := range a {
		if i >= len(b) {
			break
		}
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// scoredAnalog is a cosine-scored analog candidate.
type scoredAnalog struct {
	r     *vecRow
	score float64
}

// AnalogQuery returns top-k settled analog vectors (I9: label_ts <= t),
// preferring same-domain, then same-category, then whole-store. Logs the query
// to analog_events and returns the base rate of the retrieved group.
func (s *Store) AnalogQuery(ctx context.Context, domain string, features []float32, at time.Time, k int) (AnalogQueryResult, error) {
	if k <= 0 {
		k = 5
	}
	res := AnalogQueryResult{Domain: domain, At: at}
	ver := s.VectorVersion()
	s.idx.mu.Lock()
	// §15.9 strict version/dimension match: never silently mix vector versions
	// or compare embedding dimensions. A mismatch is a hard error naming both
	// sides; an empty index/unembedded fingerprint returns the no-analog path.
	versions := map[string]bool{}
	for _, r := range s.idx.byTicker {
		versions[r.version] = true
	}
	if len(versions) > 0 {
		names := make([]string, 0, len(versions))
		for v := range versions {
			names = append(names, v)
		}
		sort.Strings(names)
		if len(names) > 1 || !versions[ver] {
			s.idx.mu.Unlock()
			return res, fmt.Errorf("memory: vector_version mismatch: query %q vs indexed [%s] (refusing silent mixing)", ver, strings.Join(names, ", "))
		}
		dimWant := len(features)
		for _, r := range s.idx.byTicker {
			if len(r.vec) != dimWant {
				s.idx.mu.Unlock()
				return res, fmt.Errorf("memory: vector dimension mismatch on read for version %s: query dim %d != stored dim %d", ver, dimWant, len(r.vec))
			}
		}
	}
	var sameDomain, rest []scoredAnalog
	for _, r := range s.idx.byTicker {
		if r.version != ver {
			continue // defensive; strict check above already rejected mixing
		}
		if r.label == nil || (r.labelTS.After(at)) {
			continue // I9: only settled, label_ts <= t
		}
		sc := scoredAnalog{r: r, score: cosine(features, r.vec)}
		if r.domain == domain {
			sameDomain = append(sameDomain, sc)
		} else {
			rest = append(rest, sc)
		}
	}
	s.idx.mu.Unlock()

	// Same-domain first (§15.5: prefer like markets), then the whole-store
	// fallback — tiers are sorted independently so a high-score cross-domain
	// analog never outranks a weaker same-domain one (M2BC-AUD-06).
	sortScored(sameDomain)
	sortScored(rest)
	var cands []scoredAnalog
	cands = append(cands, sameDomain...)
	cands = append(cands, rest...)
	if len(cands) > k {
		cands = cands[:k]
	}
	var sum float64
	for _, c := range cands {
		h := AnalogHit{Ticker: c.r.ticker, Domain: c.r.domain, Category: c.r.category,
			Series: c.r.series, Label: *c.r.label, LabelTS: c.r.labelTS, Score: c.score}
		res.Hits = append(res.Hits, h)
		sum += *c.r.label
	}
	res.TiedOutExcluded = s.countFlaggedTiedOut(at)
	if len(cands) > 0 {
		res.BaseRate = sum / float64(len(cands))
	}
	// Log to analog_events (derived log).
	_ = s.RecordAnalogEvent(domain, fingerprintOf(features), at, len(cands), res.BaseRate, res.Hits)
	return res, nil
}

func (s *Store) countFlaggedTiedOut(at time.Time) int {
	n := 0
	s.idx.mu.Lock()
	for _, r := range s.idx.byTicker {
		if r.label != nil && !r.tiedOut && !r.labelTS.After(at) {
			n++
		}
	}
	s.idx.mu.Unlock()
	return n
}

func sortScored(s []scoredAnalog) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j].score > s[j-1].score; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func fingerprintOf(v []float32) string {
	b := make([]byte, len(v)*4)
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(f))
	}
	return strconv.FormatUint(fnv64(b), 16)
}

func fnv64(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

// RecordAnalogEvent appends one analog_events row (derived log).
func (s *Store) RecordAnalogEvent(domain, fingerprint string, at time.Time, topK int, baseRate float64, hits []AnalogHit) error {
	b, _ := json.Marshal(hits)
	return s.exec(`INSERT INTO analog_events(domain, fingerprint, at, top_k, base_rate, analog_json) VALUES(?,?,?,?,?,?)`,
		domain, fingerprint, fmtTS(at), topK, baseRate, string(b))
}

// AnalogEvents returns recent analog_events rows (MEMORY tab).
type AnalogEventRow struct {
	Domain      string
	Fingerprint string
	At          time.Time
	TopK        int
	BaseRate    float64
	Analogs     []AnalogHit
}

func (s *Store) AnalogEvents(limit int) ([]AnalogEventRow, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.Query(`SELECT domain, fingerprint, at, top_k, base_rate, analog_json FROM analog_events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AnalogEventRow
	for rows.Next() {
		var r AnalogEventRow
		var at, analogs string
		if err := rows.Scan(&r.Domain, &r.Fingerprint, &at, &r.TopK, &r.BaseRate, &analogs); err != nil {
			return nil, err
		}
		r.At = parseTS(at)
		_ = json.Unmarshal([]byte(analogs), &r.Analogs)
		out = append(out, r)
	}
	return out, rows.Err()
}

// PriorFor returns the calibration-seed histogram of settled labels in a
// domain, bucketed by label width (I9: only settled + tied_out=1 vectors seed
// calibration — tied_out=false analogs are excluded).
func (s *Store) PriorFor(domain string, width float64) ([]PriorBucket, error) {
	if width <= 0 {
		width = 0.1
	}
	ver := s.VectorVersion()
	s.idx.mu.Lock()
	counts := map[int]int{}
	sums := map[int]float64{}
	excluded := 0
	for _, r := range s.idx.byTicker {
		if r.version != ver {
			continue // §15.4: never mix vector versions in calibration seeds
		}
		if r.label == nil || r.labelTS.IsZero() {
			continue // not settled — never a seed
		}
		if domain != "" && r.domain != domain {
			continue
		}
		if !r.tiedOut {
			excluded++ // flagged (tied_out=false): excluded from calibration seeds
			continue
		}
		b := int(math.Round(*r.label / width))
		counts[b]++
		sums[b] += *r.label
	}
	s.idx.mu.Unlock()
	var out []PriorBucket
	for b, c := range counts {
		out = append(out, PriorBucket{
			Bucket:   strconv.Itoa(b),
			LabelL:   float64(b) * width,
			Count:    c,
			BaseRate: sums[b] / float64(c),
		})
	}
	return out, nil
}
