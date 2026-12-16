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
	EntityID    string // canonical {domain}:{type}:{slug}
	Kind        string // injury|availability|...|odds (unknown kinds stored raw)
	At          time.Time
	EffectiveAt time.Time
	Source      string
	SourceTier  SourceTier
	Confidence  float64
	Supersedes  string
	Payload     map[string]any // payload_json ("k" holds the kind)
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
	_, err := s.db.Exec(`INSERT INTO market_records(ticker, seq, ts, kind, payload_json) VALUES(?,?,?,?,?)`,
		ticker, seq, fmtTS(ts), kind, string(payloadJSON))
	return err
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
	_, err := s.db.Exec(`INSERT INTO facts(fact_id, domain, entity_type, entity_id, kind, at, effective_at,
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
// An alias input is resolved through entity_aliases first.
func (s *Store) GetOrCreateEntity(domain, entityType, id, source string) (string, error) {
	if id == "" {
		// assume id IS the slug already
		id = domain + ":" + entityType + ":" + id
	}
	id = strings.TrimPrefix(id, domain+":"+entityType+":")
	canonical := CanonicalID(domain, entityType, id)
	// Is `id` (pre-canonicalized input) an alias?
	var base string
	err := s.db.QueryRow(`SELECT entity_id FROM entity_aliases WHERE alias=? AND domain=?`,
		canonical, domain).Scan(&base)
	if err == nil && base != "" {
		return base, nil // alias -> canonical
	}
	// Existing entity?
	var merged string
	err = s.db.QueryRow(`SELECT merged_into FROM entities WHERE entity_id=?`, canonical).Scan(&merged)
	if err == nil {
		if merged != "" {
			return merged, nil // merged -> forward to the surviving id
		}
		return canonical, nil
	}
	// Provisional create (append-only).
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.Exec(`INSERT INTO entities(entity_id, domain, type, canonical_name, created_at) VALUES(?,?,?,?,?)`,
		canonical, domain, entityType, canonical, fmtTS(time.Now().UTC()))
	if err != nil {
		return "", err
	}
	_, err = s.db.Exec(`INSERT INTO entity_aliases(alias, domain, entity_id, source) VALUES(?,?,?,?)`,
		canonical, domain, canonical, source)
	return canonical, err
}

// AddAlias re-points an alias to a canonical entity (append-only: rows are
// never deleted — adding an alias inserts, or updates the pointer if the
// (alias, domain) key already exists).
func (s *Store) AddAlias(alias, domain, entityID, source string) error {
	_, err := s.db.Exec(`INSERT INTO entity_aliases(alias, domain, entity_id, source) VALUES(?,?,?,?)
		ON CONFLICT(alias, domain) DO UPDATE SET entity_id=excluded.entity_id, source=excluded.source`,
		alias, domain, entityID, source)
	return err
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

// EntityStateAt returns the point-in-time facts for an entity (alias-resolved
// through merged_into; I9: at <= t AND effective_at <= t). kinds empty = all
// kinds (unknown kinds stored raw are returned as-is).
func (s *Store) EntityStateAt(ctx context.Context, domain, entityID string, kinds []string, at time.Time) ([]Fact, error) {
	base := entityID
	var merged string
	_ = s.db.QueryRow(`SELECT merged_into FROM entities WHERE entity_id=?`, base).Scan(&merged)
	if merged != "" {
		base = merged
	}
	rows, err := s.db.QueryContext(ctx, `SELECT fact_id, domain, entity_type, entity_id, kind, at, effective_at,
		source, source_tier, confidence, supersedes, payload_json FROM facts
		WHERE domain=? AND entity_id=? AND at<=? AND effective_at<=? ORDER BY at DESC, id DESC LIMIT 200`,
		domain, base, fmtTS(at), fmtTS(at))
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
		_ = json.Unmarshal([]byte(payload), &f.Payload)
		if len(kinds) == 0 || containsStr(kinds, f.Kind) {
			out = append(out, f)
		}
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
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.Query(`SELECT ts, session_id, kind, target, detail, payload_json FROM copilot_actions ORDER BY id DESC LIMIT ?`, limit)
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
