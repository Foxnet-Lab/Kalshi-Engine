package replay

// SIM-A §2 (v2.10): atomic soak snapshot.
//
// CaptureSnapshot copies a live soak's audit JSONL + memory.db into OutDir
// WITHOUT disturbing the running soak:
//   - OutDir is REFUSED (hard error) when it equals, is inside, or contains a
//     source dir (FromAuditDir, FromMemoryDB's dir) or the live defaults
//     ~/.kalshi/data / ~/.kalshi/logs.
//   - memory.db is copied with a WAL-SAFE SQLite path (pure-Go modernc.org/
//     sqlite, CGO_ENABLED=0): open the source read-only (?mode=ro), run
//     VACUUM INTO '<OutDir>/memory.db' (never a raw file cp on an active WAL
//     database), then verify PRAGMA integrity_check == "ok" on the output.
//   - audit *.jsonl files are copied line-bounded (a partial/unterminated
//     trailing line from a mid-flush soak log is skipped gracefully).
//   - The manifest (<OutDir>/snapshot_manifest.json) is written atomically
//     (tmp + fsync + rename) with SchemaVersion "v2.10" and DemoOnly: true.

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// SnapshotSchemaVersion is the v2.10 snapshot manifest schema version.
const SnapshotSchemaVersion = "v2.10"

// SnapshotOptions are the snapshot inputs (paths are cleaned + absolutized).
type SnapshotOptions struct {
	FromAuditDir string
	FromMemoryDB string
	FromBaseline string
	OutDir       string
}

// SnapshotManifest is the atomic snapshot manifest JSON.
type SnapshotManifest struct {
	SchemaVersion  string    `json:"schema_version"`
	CapturedAt     time.Time `json:"captured_at"`
	SourceRunID    string    `json:"source_run_id,omitempty"`
	SourceCommit   string    `json:"source_commit,omitempty"`
	DemoOnly       bool      `json:"demo_only"`
	EventCount     int       `json:"event_count"`
	VectorCount    int       `json:"vector_count"`
	AuditSHA256    string    `json:"audit_sha256"`
	MemoryDBSHA256 string    `json:"memory_db_sha256"`
	AuditFiles     []string  `json:"audit_files,omitempty"`
	BaselineCopied string    `json:"baseline_copied,omitempty"`
}

// pathOverlap reports whether a and b are equal or one contains the other.
func pathOverlap(a, b string) bool {
	aa, errA := filepath.Abs(a)
	bb, errB := filepath.Abs(b)
	if errA != nil || errB != nil {
		return false
	}
	aa, bb = filepath.Clean(aa), filepath.Clean(bb)
	if aa == bb {
		return true
	}
	return strings.HasPrefix(aa, bb+string(os.PathSeparator)) ||
		strings.HasPrefix(bb, aa+string(os.PathSeparator))
}

// liveDefaultDirs are the live soak's default data/log dirs. A snapshot OutDir
// must never live inside them (nor contain them).
func liveDefaultDirs() []string {
	var out []string
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		out = append(out, filepath.Join(h, ".kalshi", "data"), filepath.Join(h, ".kalshi", "logs"))
	}
	return out
}

// checkOutDirIsolation refuses an OutDir that overlaps any source path or the
// live default dirs.
func checkOutDirIsolation(outDir string, sources []string) error {
	for _, src := range sources {
		if src == "" {
			continue
		}
		if pathOverlap(outDir, src) {
			return fmt.Errorf("snapshot: OutDir %q overlaps source path %q — refusing to write into/over a live source", outDir, src)
		}
	}
	for _, live := range liveDefaultDirs() {
		if pathOverlap(outDir, live) {
			return fmt.Errorf("snapshot: OutDir %q overlaps live soak dir %q — refusing", outDir, live)
		}
	}
	return nil
}

// CaptureSnapshot atomically captures the soak state into opts.OutDir.
func CaptureSnapshot(ctx context.Context, opts SnapshotOptions) (SnapshotManifest, error) {
	var man SnapshotManifest
	if strings.TrimSpace(opts.OutDir) == "" {
		return man, fmt.Errorf("snapshot: OutDir is required")
	}
	abs := func(p string) (string, error) {
		p = strings.TrimSpace(p)
		if p == "" {
			return "", nil
		}
		return filepath.Abs(filepath.Clean(p))
	}
	auditDir, err := abs(opts.FromAuditDir)
	if err != nil {
		return man, err
	}
	memDB, err := abs(opts.FromMemoryDB)
	if err != nil {
		return man, err
	}
	baseline, err := abs(opts.FromBaseline)
	if err != nil {
		return man, err
	}
	outDir, err := abs(opts.OutDir)
	if err != nil {
		return man, err
	}
	if auditDir == "" && memDB == "" {
		return man, fmt.Errorf("snapshot: nothing to capture (FromAuditDir and FromMemoryDB are both empty)")
	}

	// Path-overlap refusal (hard error, before any write).
	sources := []string{auditDir, baseline}
	if memDB != "" {
		sources = append(sources, memDB, filepath.Dir(memDB))
	}
	if err := checkOutDirIsolation(outDir, sources); err != nil {
		return man, err
	}
	if err := ctx.Err(); err != nil {
		return man, err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return man, fmt.Errorf("snapshot: mkdir OutDir: %w", err)
	}

	man.SchemaVersion = SnapshotSchemaVersion
	man.DemoOnly = true

	// 1) Audit JSONL copy (line-bounded, partial trailing line skipped).
	if auditDir != "" {
		entries, err := os.ReadDir(auditDir)
		if err != nil {
			return man, fmt.Errorf("snapshot: read audit dir: %w", err)
		}
		var names []string
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
				continue
			}
			names = append(names, e.Name())
		}
		sort.Strings(names)
		outAudit := filepath.Join(outDir, "audit")
		if err := os.MkdirAll(outAudit, 0o755); err != nil {
			return man, fmt.Errorf("snapshot: mkdir audit: %w", err)
		}
		hasher := sha256.New()
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return man, err
			}
			n, sha, runID, err := copyJSONLLineBounded(filepath.Join(auditDir, name), filepath.Join(outAudit, name), hasher)
			if err != nil {
				return man, fmt.Errorf("snapshot: copy %s: %w", name, err)
			}
			man.EventCount += n
			man.AuditFiles = append(man.AuditFiles, name)
			if man.SourceRunID == "" && runID != "" {
				man.SourceRunID = runID
			}
			_ = sha
		}
		man.AuditSHA256 = hex.EncodeToString(hasher.Sum(nil))
	}

	// 2) WAL-safe SQLite copy (VACUUM INTO + integrity_check).
	if memDB != "" {
		if _, err := os.Stat(memDB); err != nil {
			return man, fmt.Errorf("snapshot: memory db: %w", err)
		}
		outDB := filepath.Join(outDir, "memory.db")
		_ = os.Remove(outDB)
		if err := vacuumInto(ctx, memDB, outDB); err != nil {
			return man, fmt.Errorf("snapshot: sqlite copy: %w", err)
		}
		if err := integrityCheck(ctx, outDB); err != nil {
			return man, fmt.Errorf("snapshot: integrity_check: %w", err)
		}
		vc, err := vectorCount(ctx, outDB)
		if err != nil {
			return man, fmt.Errorf("snapshot: vector count: %w", err)
		}
		man.VectorCount = vc
		sha, err := fileSHA256(outDB)
		if err != nil {
			return man, fmt.Errorf("snapshot: hash memory db: %w", err)
		}
		man.MemoryDBSHA256 = sha
	}

	// 3) Optional baseline copy + source metadata (run id / commit).
	if baseline != "" {
		fi, err := os.Stat(baseline)
		if err != nil {
			return man, fmt.Errorf("snapshot: baseline: %w", err)
		}
		outBase := filepath.Join(outDir, "baseline")
		if fi.IsDir() {
			if err := copyDir(baseline, outBase); err != nil {
				return man, fmt.Errorf("snapshot: copy baseline dir: %w", err)
			}
			man.BaselineCopied = "baseline"
			rid, commit := scanBaselineMeta(outBase)
			if man.SourceRunID == "" {
				man.SourceRunID = rid
			}
			if man.SourceCommit == "" {
				man.SourceCommit = commit
			}
		} else {
			if err := os.MkdirAll(outBase, 0o755); err != nil {
				return man, fmt.Errorf("snapshot: mkdir baseline: %w", err)
			}
			dst := filepath.Join(outBase, filepath.Base(baseline))
			if err := copyFile(baseline, dst); err != nil {
				return man, fmt.Errorf("snapshot: copy baseline: %w", err)
			}
			man.BaselineCopied = filepath.ToSlash(filepath.Join("baseline", filepath.Base(baseline)))
			rid, commit := parseBaselineMeta(dst)
			if man.SourceRunID == "" {
				man.SourceRunID = rid
			}
			if man.SourceCommit == "" {
				man.SourceCommit = commit
			}
		}
	}

	man.CapturedAt = time.Now().UTC()
	if err := writeJSONAtomic(filepath.Join(outDir, "snapshot_manifest.json"), man); err != nil {
		return man, fmt.Errorf("snapshot: write manifest: %w", err)
	}
	return man, nil
}

// copyJSONLLineBounded copies complete JSON lines from src to dst, skipping a
// partial/unterminated trailing line (mid-flush soak log). Returns the number
// of complete events copied and the run_id of the first event (best-effort).
func copyJSONLLineBounded(src, dst string, hasher io.Writer) (count int, sha string, runID string, err error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, "", "", err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, "", "", err
	}
	bw := bufio.NewWriter(out)
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	first := true
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if !json.Valid([]byte(line)) {
			// Partial/unterminated trailing line (soak mid-flush): skip.
			continue
		}
		if _, werr := bw.WriteString(line + "\n"); werr != nil {
			_ = out.Close()
			return count, "", runID, werr
		}
		if hasher != nil {
			_, _ = io.WriteString(hasher, line+"\n")
		}
		count++
		if first {
			first = false
			var meta struct {
				RunID string `json:"run_id"`
			}
			if json.Unmarshal([]byte(line), &meta) == nil {
				runID = meta.RunID
			}
		}
	}
	if serr := sc.Err(); serr != nil {
		_ = out.Close()
		return count, "", runID, serr
	}
	if err := bw.Flush(); err != nil {
		_ = out.Close()
		return count, "", runID, err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return count, "", runID, err
	}
	return count, "", runID, out.Close()
}

// vacuumInto copies srcDB to dstDB with SQLite's VACUUM INTO from a read-only
// connection (WAL-safe: committed WAL frames are visible to the reader).
func vacuumInto(ctx context.Context, srcDB, dstDB string) error {
	dsn := "file:" + filepath.ToSlash(srcDB) + "?mode=ro"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
		// Some drivers reject PRAGMA on ro connections as non-fatal; continue.
		_ = err
	}
	quoted := "'" + strings.ReplaceAll(dstDB, "'", "''") + "'"
	if _, err := db.ExecContext(ctx, "VACUUM INTO "+quoted); err != nil {
		// Fallback: if the read-only URI is unsupported by this build, open
		// read-write (still VACUUM INTO — never a raw cp).
		db2, err2 := sql.Open("sqlite", srcDB)
		if err2 != nil {
			return err
		}
		defer db2.Close()
		db2.SetMaxOpenConns(1)
		if _, err3 := db2.ExecContext(ctx, "VACUUM INTO "+quoted); err3 != nil {
			return fmt.Errorf("VACUUM INTO: %v (ro attempt: %w)", err3, err)
		}
	}
	return nil
}

// integrityCheck runs PRAGMA integrity_check on the output DB.
func integrityCheck(ctx context.Context, path string) error {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var res string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&res); err != nil {
		return err
	}
	if strings.ToLower(strings.TrimSpace(res)) != "ok" {
		return fmt.Errorf("integrity_check = %q, want ok", res)
	}
	return nil
}

// vectorCount counts rows in vector_records on the output DB (0 when the table
// does not exist — e.g. a fresh soak DB).
func vectorCount(ctx context.Context, path string) (int, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var n int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM vector_records").Scan(&n); err != nil {
		return 0, nil // table absent -> 0
	}
	return n, nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func copyDir(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(src, path)
		if rerr != nil {
			return rerr
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return copyFile(path, target)
	})
}

// parseBaselineMeta best-effort extracts run_id / commit hints from a baseline
// manifest-like JSON file.
func parseBaselineMeta(path string) (runID, commit string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", ""
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return "", ""
	}
	str := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := m[k].(string); ok && v != "" {
				return v
			}
		}
		return ""
	}
	return str("source_run_id", "run_id", "run"), str("source_commit", "commit")
}

func scanBaselineMeta(dir string) (runID, commit string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", ""
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		r, c := parseBaselineMeta(filepath.Join(dir, e.Name()))
		if r != "" || c != "" {
			return r, c
		}
	}
	return "", ""
}

// writeJSONAtomic writes v as JSON to path atomically (tmp + fsync + rename).
func writeJSONAtomic(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
