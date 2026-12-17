package memory

// §15.7 point-in-time facts + canonical entity resolution. Zero deletes:
// corrections write new rows (facts.supersedes), merges set merged_into and
// re-point aliases (entities/entity_aliases are append-only).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
)

// Fact is one append-only fact row (§15.7).
type Fact struct {
	FactID      string
	Domain      string
	EntityType  string // player|team|venue|league|official|fixture
	EntityID    string // canonical {domain}:{type}:{slug} at ingest time
	Kind        string // injury|availability|...|odds (unknown kinds stored raw)
	At          time.Time
	EffectiveAt time.Time
	Source      string
	SourceTier  SourceTier
	Confidence  float64
	Supersedes  string
	Payload     map[string]any // payload_json ("k" holds the kind)
	Effective   bool           // effective_at <= query t (M2BC-AUD-03 §15.7.2)
	Superseded  bool           // a visible supersedes row referenced this fact
}

// Entity is a canonical entity (§15.7.4) + its aliases.
type Entity struct {
	EntityID      string
	Domain        string
	Type          string
	CanonicalName string
	CreatedAt     time.Time
	MergedInto    string
	Aliases       []string
}

// CanonicalID builds {domain}:{type}:{slug}.
func CanonicalID(domain, entityType, slug string) string {
	return domain + ":" + entityType + ":" + slug
}

func newID(prefix string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// RecordMarket appends one market_record (append-only; kinds: meta, context,
// research.read, verifier.verdict, communicator.estimate, book, decision,
// trade, settle).
func (s *Store) RecordMarket(ticker, kind string, payloadJSON []byte, ts time.Time, seq int64) error {
	return s.exec(`INSERT INTO market_records(ticker, seq, ts, kind, payload_json) VALUES(?,?,?,?,?)`,
		ticker, seq, fmtTS(ts), kind, string(payloadJSON))
}

// MarketRecords returns rows for a ticker at/before t (telemetry/rebuild).
func (s *Store) MarketRecords(ticker string, t time.Time, limit int) ([]MarketRecordRow, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.Query(`SELECT ticker, seq, ts, kind, payload_json FROM market_records
		WHERE ticker=? AND ts<=? ORDER BY ts DESC, id DESC LIMIT ?`, ticker, fmtTS(t), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MarketRecordRow
	for rows.Next() {
		var r MarketRecordRow
		var ts string
		if err := rows.Scan(&r.Ticker, &r.Seq, &ts, &r.Kind, &r.PayloadJSON); err != nil {
			return nil, err
		}
		r.TS = parseTS(ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarketRecordRow is one append-only market_record (I7: verbatim JSON).
type MarketRecordRow struct {
	Ticker      string
	Seq         int64
	TS          time.Time
	Kind        string
	PayloadJSON string
}

// MarketRecordsByKind returns ALL rows of a kind (rebuild-index scans).
func (s *Store) MarketRecordsByKind(ctx context.Context, kind string) ([]MarketRecordRow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT ticker, seq, ts, kind, payload_json FROM market_records
		WHERE kind=? ORDER BY id ASC`, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MarketRecordRow
	for rows.Next() {
		var r MarketRecordRow
		var ts string
		if err := rows.Scan(&r.Ticker, &r.Seq, &ts, &r.Kind, &r.PayloadJSON); err != nil {
			return nil, err
		}
		r.TS = parseTS(ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarketRecordCount returns the total append-only market_records row count
// (or per kind when non-empty) — the RebuildFromAudit guard (M2BC-AUD-08).
func (s *Store) MarketRecordCount(kind string) (int, error) {
	q := `SELECT COUNT(*) FROM market_records`
	args := []any{}
	if kind != "" {
		q += ` WHERE kind=?`
		args = append(args, kind)
	}
	var n int
	err := s.db.QueryRow(q, args...).Scan(&n)
	return n, err
}

// MarketRecordsChronological returns ALL rows in insertion (id ASC) order —
// the exact replay sequence RebuildIndex feeds on a populated memory.db so a
// fresh embedder reproduces vectors bit-for-bit (M2BC-AUD-09).
func (s *Store) MarketRecordsChronological(ctx context.Context) ([]MarketRecordRow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT ticker, seq, ts, kind, payload_json FROM market_records ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MarketRecordRow
	for rows.Next() {
		var r MarketRecordRow
		var ts string
		if err := rows.Scan(&r.Ticker, &r.Seq, &ts, &r.Kind, &r.PayloadJSON); err != nil {
			return nil, err
		}
		r.TS = parseTS(ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// RecordFact appends a fact (I9 append-only; supersedes points at the prior
// fact_id when correcting). The entity is resolved to its canonical id.
func (s *Store) RecordFact(f Fact) (string, error) {
	if f.FactID == "" {
		f.FactID = newID("f")
	}
	payloadJSON := "{}"
	if f.Payload != nil {
		b, err := json.Marshal(f.Payload)
		if err != nil {
			return "", err
		}
		payloadJSON = string(b)
	}
	if f.EffectiveAt.IsZero() {
		f.EffectiveAt = f.At
	}
	err := s.exec(`INSERT INTO facts(fact_id, domain, entity_type, entity_id, kind, at, effective_at,
		source, source_tier, confidence, supersedes, payload_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
		f.FactID, f.Domain, f.EntityType, f.EntityID, f.Kind, fmtTS(f.At), fmtTS(f.EffectiveAt),
		f.Source, string(orTier(f.SourceTier)), f.Confidence, f.Supersedes, payloadJSON)
	return f.FactID, err
}

func orTier(t SourceTier) SourceTier {
	if t == "" {
		return TierOperator
	}
	return t
}

// Facts returns raw fact rows (telemetry/MEMORY tab).
func (s *Store) Facts(domain string, t time.Time, limit int) ([]Fact, error) {
	if limit <= 0 {
		limit = 50
	}
	q := `SELECT fact_id, domain, entity_type, entity_id, kind, at, effective_at,
		source, source_tier, confidence, supersedes, payload_json FROM facts`
	args := []any{}
	if domain != "" {
		q += ` WHERE domain=? AND at<=?`
		args = append(args, domain, fmtTS(t))
	} else {
		q += ` WHERE at<=?`
		args = append(args, fmtTS(t))
	}
	q += ` ORDER BY at DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Fact
	for rows.Next() {
		var f Fact
		var at, eff, tier string
		var payload string
		if err := rows.Scan(&f.FactID, &f.Domain, &f.EntityType, &f.EntityID, &f.Kind, &at, &eff,
			&f.Source, &tier, &f.Confidence, &f.Supersedes, &payload); err != nil {
			return nil, err
		}
		f.At, f.EffectiveAt = parseTS(at), parseTS(eff)
		f.SourceTier = SourceTier(tier)
		_ = json.Unmarshal([]byte(payload), &f.Payload)
		out = append(out, f)
	}
	return out, rows.Err()
}

// GetOrCreateEntity returns the canonical id for {domain}:{type}:{slug},
// creating a provisional entity + canonical alias when unknown (§15.7.4).
// The RAW input id (and its canonical form) are checked in entity_aliases
// BEFORE any provisional creation (M2BC-AUD-03).
func (s *Store) GetOrCreateEntity(domain, entityType, id, source string) (string, error) {
	if id == "" {
		id = domain + ":" + entityType + ":" + id
	}
	raw := id
	id = strings.TrimPrefix(id, domain+":"+entityType+":")
	canonical := CanonicalID(domain, entityType, id)
	// Raw alias first (e.g. "kamara", "neworleans"), then the canonical form.
	for _, probe := range []string{raw, canonical} {
		var base string
		err := s.db.QueryRow(`SELECT entity_id FROM entity_aliases WHERE alias=? AND domain=? ORDER BY rowid DESC`,
			probe, domain).Scan(&base)
		if err == nil && base != "" {
			return base, nil // alias -> canonical
		}
	}
	// Existing entity (with transitive merge forwarding)?
	canon2 := s.followMerges(canonical)
	if canon2 != "" {
		return canon2, nil
	}
	// Provisional create (append-only).
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.Exec(`INSERT INTO entities(entity_id, domain, type, canonical_name, created_at) VALUES(?,?,?,?,?)`,
		canonical, domain, entityType, canonical, fmtTS(time.Now().UTC())); err != nil {
		return "", err
	}
	if _, err := s.db.Exec(`INSERT INTO entity_aliases(alias, domain, entity_id, source) VALUES(?,?,?,?)`,
		canonical, domain, canonical, source); err != nil {
		return "", err
	}
	return canonical, nil
}

// followMerges walks merged_into forward to the surviving canonical id.
// Returns "" when the entity does not exist at all.
func (s *Store) followMerges(entityID string) string {
	cur := entityID
	saw := false
	for {
		var merged string
		err := s.db.QueryRow(`SELECT merged_into FROM entities WHERE entity_id=?`, cur).Scan(&merged)
		if err != nil {
			if saw {
				return cur // mid-chain row vanished — the known entity survives
			}
			return "" // entity does not exist
		}
		saw = true
		if merged == "" {
			return cur
		}
		cur = merged
	}
}

// entityMergeSet returns the transitive merged set for a queried entity: the
// forward chain (entityID -> merged_into -> ...) PLUS every junior entity that
// merges (transitively) into that set, so pre-merge facts ingested under
// junior ids are included when querying the canonical id (M2BC-AUD-03).
func (s *Store) entityMergeSet(entityID string) []string {
	set := map[string]bool{}
	cur := entityID
	seen := map[string]bool{}
	for cur != "" && !seen[cur] {
		set[cur] = true
		seen[cur] = true
		m := s.followMerges(cur)
		if m == "" || m == cur {
			break
		}
		cur = m
	}
	changed := true
	for changed {
		changed = false
		rows, err := s.db.Query(`SELECT entity_id, merged_into FROM entities WHERE merged_into != ''`)
		if err != nil {
			break
		}
		var edges [][2]string
		for rows.Next() {
			var e, m string
			if err := rows.Scan(&e, &m); err != nil {
				rows.Close()
				break
			}
			edges = append(edges, [2]string{e, m})
		}
		rows.Close()
		for _, ed := range edges {
			if set[ed[0]] {
				continue
			}
			if s.mergeReaches(ed[0], set) {
				set[ed[0]] = true
				changed = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for e := range set {
		out = append(out, e)
	}
	return out
}

// mergeReaches reports whether entityID (or its merge chain) lands in set.
func (s *Store) mergeReaches(entityID string, set map[string]bool) bool {
	cur := entityID
	seen := map[string]bool{}
	for cur != "" && !seen[cur] {
		seen[cur] = true
		m := s.followMerges(cur)
		if m == "" {
			return false
		}
		if set[m] {
			return true
		}
		cur = m
	}
	return false
}

// AddAlias re-points an alias to a canonical entity (append-only: rows are
// never deleted — adding an alias inserts, or updates the pointer if the
// (alias, domain) key already exists).
func (s *Store) AddAlias(alias, domain, entityID, source string) error {
	return s.exec(`INSERT INTO entity_aliases(alias, domain, entity_id, source) VALUES(?,?,?,?)
		ON CONFLICT(alias, domain) DO UPDATE SET entity_id=excluded.entity_id, source=excluded.source`,
		alias, domain, entityID, source)
}

// MergeEntities forwards from -> into: sets entities.merged_into and re-points
// every alias of `from` to `into` (zero deletes — re-pointing is an UPDATE).
func (s *Store) MergeEntities(from, into, domain string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.Exec(`UPDATE entities SET merged_into=? WHERE entity_id=?`, into, from); err != nil {
		return err
	}
	if _, err := s.db.Exec(`UPDATE entity_aliases SET entity_id=?, source='merged' WHERE entity_id=? AND domain=?`,
		into, from, domain); err != nil {
		return err
	}
	return nil
}

// EntityStateAt returns the point-in-time facts for an entity (transitive
// merged set, §15.7.4; I9: at <= t). M2BC-AUD-03:
//   - supersession: a fact referenced by a visible supersedes row (superseding
//     row's at <= t) is excluded (Effective-chain semantics);
//   - announced vs effective (§15.7.2): rows with at <= t but effective_at > t
//     are RETURNED with Effective=false (announced), while the old roster holds
//     until effective_at <= t;
//   - kinds empty = all kinds (unknown kinds stored raw are returned as-is).
func (s *Store) EntityStateAt(ctx context.Context, domain, entityID string, kinds []string, at time.Time) ([]Fact, error) {
	ids := s.entityMergeSet(entityID)
	rows, err := s.queryFacts(ctx, ids, at)
	if err != nil {
		return nil, err
	}
	suppressed := map[string]bool{}
	for _, f := range rows {
		// §15.7.2: a superseding row only suppresses its target once it is
		// EFFECTIVE (effective_at <= t) — an announced correction holds the old
		// roster state until then (M2BC-AUD-03).
		if f.Supersedes != "" && f.Effective {
			suppressed[f.Supersedes] = true
		}
	}
	var out []Fact
	for _, f := range rows {
		if f.EntityID == "" || suppressed[f.FactID] {
			continue // superseded by a visible correction
		}
		if len(kinds) == 0 || containsStr(kinds, f.Kind) {
			out = append(out, f)
		}
	}
	return out, nil
}

// EntityHistory returns the RAW supersession chain for an entity (including
// superseded rows, linked by Supersedes) ordered oldest-first — append-only
// provenance for auditor/tie-out inspection. queryFacts already orders ASC.
func (s *Store) EntityHistory(ctx context.Context, domain, entityID string, at time.Time) ([]Fact, error) {
	ids := s.entityMergeSet(entityID)
	return s.queryFacts(ctx, ids, at)
}

// DomainStateAt returns the domain-wide point-in-time facts (supersession +
// announced/effective semantics, §15.7.2) — the research ContextBundle scope
// when no ticker->entity map exists (M2BC-AUD-03: relevant domain context,
// not every fact in the store).
func (s *Store) DomainStateAt(ctx context.Context, domain string, at time.Time, limit int) ([]Fact, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `SELECT fact_id, domain, entity_type, entity_id, kind, at, effective_at,
		source, source_tier, confidence, supersedes, payload_json FROM facts
		WHERE domain=? AND at<=? ORDER BY at DESC, id DESC LIMIT ?`, domain, fmtTS(at), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Fact
	for rows.Next() {
		var f Fact
		var ats, eff, tier, payload string
		if err := rows.Scan(&f.FactID, &f.Domain, &f.EntityType, &f.EntityID, &f.Kind, &ats, &eff,
			&f.Source, &tier, &f.Confidence, &f.Supersedes, &payload); err != nil {
			return nil, err
		}
		f.At, f.EffectiveAt = parseTS(ats), parseTS(eff)
		f.SourceTier = SourceTier(tier)
		f.Effective = !f.EffectiveAt.After(at)
		_ = json.Unmarshal([]byte(payload), &f.Payload)
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	suppressed := map[string]bool{}
	for _, f := range out {
		if f.Supersedes != "" && f.Effective {
			suppressed[f.Supersedes] = true
		}
	}
	filtered := out[:0]
	for _, f := range out {
		if !suppressed[f.FactID] {
			filtered = append(filtered, f)
		}
	}
	return filtered, nil
}

// queryFacts loads facts for a set of entity ids with at <= t, marking
// Effective (effective_at <= t) and Superseded (a visible supersedes ref).
func (s *Store) queryFacts(ctx context.Context, ids []string, at time.Time) ([]Fact, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	placeholders := strings.Repeat("?,", len(ids))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]any, 0, len(ids)+1)
	for _, id := range ids {
		args = append(args, id)
	}
	args = append(args, fmtTS(at))
	q := `SELECT fact_id, domain, entity_type, entity_id, kind, at, effective_at,
		source, source_tier, confidence, supersedes, payload_json FROM facts
		WHERE entity_id IN (` + placeholders + `) AND at<=? ORDER BY at ASC, id ASC`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Fact
	for rows.Next() {
		var f Fact
		var ats, eff, tier, payload string
		if err := rows.Scan(&f.FactID, &f.Domain, &f.EntityType, &f.EntityID, &f.Kind, &ats, &eff,
			&f.Source, &tier, &f.Confidence, &f.Supersedes, &payload); err != nil {
			return nil, err
		}
		f.At, f.EffectiveAt = parseTS(ats), parseTS(eff)
		f.SourceTier = SourceTier(tier)
		f.Effective = !f.EffectiveAt.After(at)
		_ = json.Unmarshal([]byte(payload), &f.Payload)
		out = append(out, f)
	}
	return out, rows.Err()
}

// Entity returns one entity + its aliases (forwarding through merged_into).
func (s *Store) Entity(domain, entityID string) (Entity, error) {
	base := entityID
	var merged string
	_ = s.db.QueryRow(`SELECT merged_into FROM entities WHERE entity_id=?`, base).Scan(&merged)
	if merged != "" {
		base = merged
	}
	var e Entity
	var createdAt string
	err := s.db.QueryRow(`SELECT entity_id, domain, type, canonical_name, created_at, merged_into FROM entities WHERE entity_id=?`,
		base).Scan(&e.EntityID, &e.Domain, &e.Type, &e.CanonicalName, &createdAt, &e.MergedInto)
	if err != nil {
		return Entity{}, err
	}
	e.CreatedAt = parseTS(createdAt)
	rows, err := s.db.Query(`SELECT DISTINCT alias FROM entity_aliases WHERE entity_id=? ORDER BY alias`, base)
	if err != nil {
		return Entity{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return Entity{}, err
		}
		e.Aliases = append(e.Aliases, a)
	}
	return e, rows.Err()
}

func containsStr(s []string, want string) bool {
	for _, v := range s {
		if v == want {
			return true
		}
	}
	return false
}

// RecordCopilotAction appends one copilot_actions row (append-only, §17).
func (s *Store) RecordCopilotAction(ts time.Time, sessionID, kind, target, detail, payload string) error {
	return s.exec(`INSERT INTO copilot_actions(ts, session_id, kind, target, detail, payload_json) VALUES(?,?,?,?,?,?)`,
		fmtTS(ts), sessionID, kind, target, detail, payload)
}

// CopilotActions returns recent copilot_actions rows (MEMORY/CONSOLE tabs).
type CopilotActionRow struct {
	TS        time.Time
	SessionID string
	Kind      string
	Target    string
	Detail    string
	Payload   string
}

func (s *Store) CopilotActions(limit int) ([]CopilotActionRow, error) {
	return s.copilotActions("", "", limit)
}

// CopilotActionsByKind returns recent copilot_actions rows of one kind
// (directive lifecycle lookups — M2BC-AUD-02).
func (s *Store) CopilotActionsByKind(kind string, limit int) ([]CopilotActionRow, error) {
	return s.copilotActions(kind, "", limit)
}

// CopilotActionsBySession returns recent copilot_actions rows for one
// session/request id (directive affirm lookups — M2BC-AUD-07).
func (s *Store) CopilotActionsBySession(session string, limit int) ([]CopilotActionRow, error) {
	return s.copilotActions("", session, limit)
}

func (s *Store) copilotActions(kind, session string, limit int) ([]CopilotActionRow, error) {
	if limit <= 0 {
		limit = 50
	}
	q := `SELECT ts, session_id, kind, target, detail, payload_json FROM copilot_actions`
	args := []any{}
	conds := []string{}
	if kind != "" {
		conds = append(conds, `kind=?`)
		args = append(args, kind)
	}
	if session != "" {
		conds = append(conds, `session_id=?`)
		args = append(args, session)
	}
	if len(conds) > 0 {
		q += ` WHERE ` + strings.Join(conds, " AND ")
	}
	q += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CopilotActionRow
	for rows.Next() {
		var r CopilotActionRow
		var ts string
		if err := rows.Scan(&ts, &r.SessionID, &r.Kind, &r.Target, &r.Detail, &r.Payload); err != nil {
			return nil, err
		}
		r.TS = parseTS(ts)
		out = append(out, r)
	}
	return out, rows.Err()
}

// --- §10.4 (entity, topic) web-search TTL cache (I9 replay snapshots) ---

const webCacheSchema = `
CREATE TABLE IF NOT EXISTS web_search_cache(
  cache_key TEXT PRIMARY KEY, resp TEXT NOT NULL, fetched_at TEXT NOT NULL);
`

// WebSearchCached returns the cached response for a (entity, topic) key when
// it is newer than the TTL (sibling tickers share one fetch — §10.4).
func (s *Store) WebSearchCached(key string, ttl time.Duration) (string, bool) {
	_, _ = s.db.Exec(webCacheSchema)
	var resp, fetched string
	err := s.db.QueryRow(`SELECT resp, fetched_at FROM web_search_cache WHERE cache_key=?`, key).Scan(&resp, &fetched)
	if err != nil {
		return "", false
	}
	at := parseTS(fetched)
	if ttl > 0 && time.Since(at) > ttl {
		return "", false
	}
	return resp, true
}

// PutWebSearch stores a fetched web-search response snapshot.
func (s *Store) PutWebSearch(key, resp string) error {
	_, _ = s.db.Exec(webCacheSchema)
	return s.exec(`INSERT INTO web_search_cache(cache_key, resp, fetched_at) VALUES(?,?,?)
		ON CONFLICT(cache_key) DO UPDATE SET resp=excluded.resp, fetched_at=excluded.fetched_at`,
		key, resp, fmtTS(time.Now().UTC()))
}
