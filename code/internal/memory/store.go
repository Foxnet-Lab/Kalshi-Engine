// Package memory implements the M2b memory plane (§15): a pure-Go SQLite
// store (~/.kalshi/data/memory.db, WAL mode — CGO_ENABLED=0), six logical
// stores split into strict append-only vs derived/rebuildable, point-in-time
// (I9) query APIs, canonical entity resolution (§15.7), and the in-process
// analog vector index (§15.5).
//
// Append-only (BEFORE-DELETE triggers reject row deletion — corrections write
// NEW rows with supersedes/merged_into): market_records, facts, copilot_actions,
// entities, entity_aliases. Derived (rebuildable from the append-only stores):
// vector_records, analog_events.
package memory

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver (no CGO)
)

// Source tiers (§15.7): official > aggregator > news > operator.
type SourceTier string

const (
	TierOfficial   SourceTier = "official"
	TierAggregator SourceTier = "aggregator"
	TierNews       SourceTier = "news"
	TierOperator   SourceTier = "operator"
)

// FactKinds is the §15.7 sports facts taxonomy ("k" in payload_json).
var FactKinds = []string{"injury", "availability", "transaction", "roster", "lineup",
	"venue_weather", "fixture", "score", "stat", "odds"}

// ValidFactKind reports whether a kind is in the taxonomy (unknown kinds are
// stored raw, per §15.7 "store unknown kinds raw").
func ValidFactKind(kind string) bool {
	for _, k := range FactKinds {
		if k == kind {
			return true
		}
	}
	return false
}

// Store is the SQLite memory store (WAL, append-only enforced).
type Store struct {
	db   *sql.DB
	path string

	idx     *VectorIndex            // in-process analog index (rebuilt at Open)
	pending map[string]pendingLabel // settle labels awaiting a vector (M2BC-AUD-04)
	version string                  // active vector_version for index queries (§15.4)

	mu sync.Mutex // serializes writes (SQLite single-writer)
}

// VectorVersionDefault is the store's default active vector version.
const VectorVersionDefault = "1.0"

// Open opens (or creates) the WAL memory.db and rebuilds the in-process index.
func Open(path string) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("memory: empty db path")
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // single-writer SQLite; WAL handles multi-consumer reads
	s := &Store{db: db, path: path, idx: newVectorIndex(), pending: map[string]pendingLabel{}, version: VectorVersionDefault}
	if err := s.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.idx.RebuildFromDB(s); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("memory: index rebuild: %w", err)
	}
	return s, nil
}

// SetVectorVersion switches the active vector version for index queries —
// AnalogQuery/PriorFor never mix versions (§15.4, M2BC-AUD-01).
func (s *Store) SetVectorVersion(v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version = v
}

// VectorVersion returns the active index version.
func (s *Store) VectorVersion() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version
}

func (s *Store) init() error {
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
	} {
		if _, err := s.db.Exec(pragma); err != nil {
			return fmt.Errorf("memory pragma %q: %w", pragma, err)
		}
	}
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("memory schema: %w", err)
	}
	for _, trg := range appendOnlyTriggers {
		if _, err := s.db.Exec(trg); err != nil {
			return fmt.Errorf("memory trigger: %w", err)
		}
	}
	if _, err := s.db.Exec(hypoSchema); err != nil {
		return fmt.Errorf("memory §15.8 schema: %w", err)
	}
	for _, trg := range hypoTTriggers {
		if _, err := s.db.Exec(trg); err != nil {
			return fmt.Errorf("memory §15.8 trigger: %w", err)
		}
	}
	if _, err := s.db.Exec(embedJobsSchema); err != nil {
		return fmt.Errorf("memory §15.10 embed_jobs schema: %w", err)
	}
	return nil
}

const schema = `
CREATE TABLE IF NOT EXISTS market_records(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ticker TEXT NOT NULL, seq INTEGER NOT NULL DEFAULT 0,
  ts TEXT NOT NULL, kind TEXT NOT NULL, payload_json TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_mr_ticker_ts ON market_records(ticker, ts);
CREATE INDEX IF NOT EXISTS idx_mr_kind_ts ON market_records(kind, ts);

CREATE TABLE IF NOT EXISTS facts(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  fact_id TEXT UNIQUE NOT NULL,
  domain TEXT NOT NULL, entity_type TEXT NOT NULL, entity_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  at TEXT NOT NULL, effective_at TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT '', source_tier TEXT NOT NULL DEFAULT 'operator',
  confidence REAL NOT NULL DEFAULT 1,
  supersedes TEXT NOT NULL DEFAULT '',
  payload_json TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS idx_facts_entity ON facts(domain, entity_id, kind, at);
CREATE INDEX IF NOT EXISTS idx_facts_effective ON facts(domain, entity_id, effective_at);

CREATE TABLE IF NOT EXISTS copilot_actions(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts TEXT NOT NULL, session_id TEXT NOT NULL,
  kind TEXT NOT NULL, target TEXT NOT NULL DEFAULT '', detail TEXT NOT NULL DEFAULT '',
  payload_json TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS idx_ca_ts ON copilot_actions(ts);

CREATE TABLE IF NOT EXISTS entities(
  entity_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL, type TEXT NOT NULL,
  canonical_name TEXT NOT NULL, created_at TEXT NOT NULL,
  merged_into TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS entity_aliases(
  alias TEXT NOT NULL, domain TEXT NOT NULL, entity_id TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT '',
  PRIMARY KEY(alias, domain));
CREATE INDEX IF NOT EXISTS idx_alias_entity ON entity_aliases(entity_id);

CREATE TABLE IF NOT EXISTS vector_records(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ticker TEXT NOT NULL UNIQUE,
  vector_version TEXT NOT NULL,
  vec_blob BLOB NOT NULL,
  domain TEXT NOT NULL DEFAULT '', category TEXT NOT NULL DEFAULT '', series TEXT NOT NULL DEFAULT '',
  close_at TEXT NOT NULL DEFAULT '',
  label REAL, label_ts TEXT, label_source TEXT NOT NULL DEFAULT '',
  tied_out INTEGER NOT NULL DEFAULT 1);
CREATE INDEX IF NOT EXISTS idx_vec_domain ON vector_records(domain);
CREATE INDEX IF NOT EXISTS idx_vec_label_ts ON vector_records(label_ts);

CREATE TABLE IF NOT EXISTS analog_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  domain TEXT NOT NULL, fingerprint TEXT NOT NULL,
  at TEXT NOT NULL, top_k INTEGER NOT NULL,
  base_rate REAL NOT NULL, analog_json TEXT NOT NULL DEFAULT '[]');
CREATE INDEX IF NOT EXISTS idx_analog_domain ON analog_events(domain);
`

// appendOnlyTriggers: BEFORE DELETE raises — corrections write new rows with
// supersedes/merged_into (I9). vector_records/analog_events are DERIVED and
// rebuildable — deletes are allowed there.
var appendOnlyTriggers = []string{
	`CREATE TRIGGER IF NOT EXISTS no_delete_market_records BEFORE DELETE ON market_records
	 BEGIN SELECT RAISE(ABORT, 'append-only: market_records'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_facts BEFORE DELETE ON facts
	 BEGIN SELECT RAISE(ABORT, 'append-only: facts'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_copilot_actions BEFORE DELETE ON copilot_actions
	 BEGIN SELECT RAISE(ABORT, 'append-only: copilot_actions'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_entities BEFORE DELETE ON entities
	 BEGIN SELECT RAISE(ABORT, 'append-only: entities'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_entity_aliases BEFORE DELETE ON entity_aliases
	 BEGIN SELECT RAISE(ABORT, 'append-only: entity_aliases'); END;`,
}

// Path returns the store file path (telemetry).
func (s *Store) Path() string { return s.path }

// exec executes one write under the single-writer mutex.
func (s *Store) exec(query string, args ...any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(query, args...)
	return err
}

// Close closes the store.
func (s *Store) Close() error {
	return s.db.Close()
}

func fmtTS(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func parseTS(v string) time.Time {
	if v == "" {
		return time.Time{}
	}
	t, _ := time.Parse(time.RFC3339Nano, v)
	return t
}
