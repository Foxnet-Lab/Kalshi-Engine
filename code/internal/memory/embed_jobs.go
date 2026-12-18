package memory

// §15.10 durable embed_jobs queue (derived, rebuildable table in memory.db).
// Additive schema: existing vector_records/analog_events are untouched.
// Status transitions: pending -> inflight -> done|failed; pending -> done
// (last_error='superseded') or failed (last_error='queue_overflow').

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const (
	EmbedJobPending  = "pending"
	EmbedJobInflight = "inflight"
	EmbedJobDone     = "done"
	EmbedJobFailed   = "failed"
)

const embedJobsSchema = `
CREATE TABLE IF NOT EXISTS embed_jobs(
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  ticker         TEXT NOT NULL,
  fingerprint    TEXT NOT NULL,
  as_of          TEXT NOT NULL,
  text_hash      TEXT NOT NULL,
  text           TEXT NOT NULL,
  token_est      INTEGER NOT NULL,
  truncated      INTEGER NOT NULL DEFAULT 0,
  model          TEXT NOT NULL,
  vector_version TEXT NOT NULL,
  status         TEXT NOT NULL,
  attempts       INTEGER NOT NULL DEFAULT 0,
  not_before     TEXT,
  last_error     TEXT,
  corr_id        TEXT,
  created_at     TEXT NOT NULL,
  updated_at     TEXT NOT NULL,
  UNIQUE(ticker, fingerprint, model, vector_version)
);
CREATE INDEX IF NOT EXISTS idx_embed_jobs_status_created ON embed_jobs(status, created_at, id);
CREATE INDEX IF NOT EXISTS idx_embed_jobs_ticker ON embed_jobs(ticker, created_at);
`

// EmbedJob is one durable embedding work item (embed_jobs row).
type EmbedJob struct {
	ID            int64
	Ticker        string
	Fingerprint   string
	AsOf          time.Time
	TextHash      string
	Text          string
	TokenEst      int
	Truncated     bool
	Model         string
	VectorVersion string
	Status        string
	Attempts      int
	NotBefore     time.Time
	LastError     string
	CorrID        string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// EmbedEnqueueResult reports idempotent enqueue + supersede/backpressure effects.
type EmbedEnqueueResult struct {
	Job        EmbedJob
	Created    bool
	Superseded []EmbedJob
	Dropped    []EmbedJob
}

// EnqueueEmbedJob idempotently inserts a pending job keyed by
// UNIQUE(ticker, fingerprint, model, vector_version). A newer fingerprint for
// the same ticker supersedes still-pending rows (done + 'superseded'). When the
// pending queue would exceed queueCap, the oldest pending row is FIFO tail-dropped
// as failed/'queue_overflow'.
func (s *Store) EnqueueEmbedJob(job EmbedJob, queueCap int, now time.Time) (EmbedEnqueueResult, error) {
	var res EmbedEnqueueResult
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	if job.Ticker == "" || job.Fingerprint == "" || job.Model == "" || job.VectorVersion == "" {
		return res, fmt.Errorf("memory: embed job requires ticker, fingerprint, model, vector_version")
	}
	if job.Status == "" {
		job.Status = EmbedJobPending
	}
	if job.AsOf.IsZero() {
		job.AsOf = now
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = now
	}
	if job.TextHash == "" {
		job.TextHash = textHashOf(job.Text)
	}
	tied := 0
	if job.Truncated {
		tied = 1
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Idempotent enqueue: UNIQUE(ticker, fingerprint, model, vector_version).
	var existing EmbedJob
	ok, err := s.getEmbedJobByUniqueLocked(&existing, job.Ticker, job.Fingerprint, job.Model, job.VectorVersion)
	if err != nil {
		return res, err
	}
	if ok {
		res.Job = existing
		res.Created = false
		return res, nil
	}

	// Newer fingerprint for the same ticker supersedes still-pending rows.
	superseded, err := s.embedJobsLocked(
		`SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		        status,attempts,not_before,last_error,corr_id,created_at,updated_at
		   FROM embed_jobs WHERE ticker=? AND status=? AND fingerprint<>? ORDER BY id ASC`,
		job.Ticker, EmbedJobPending, job.Fingerprint)
	if err != nil {
		return res, err
	}
	if len(superseded) > 0 {
		if _, err := s.db.Exec(`UPDATE embed_jobs SET status=?, last_error='superseded', updated_at=?
			WHERE ticker=? AND status=? AND fingerprint<>?`,
			EmbedJobDone, fmtTS(now), job.Ticker, EmbedJobPending, job.Fingerprint); err != nil {
			return res, err
		}
		for i := range superseded {
			superseded[i].Status = EmbedJobDone
			superseded[i].LastError = "superseded"
			superseded[i].UpdatedAt = now
		}
		res.Superseded = superseded
	}

	ins, err := s.db.Exec(`INSERT INTO embed_jobs(
		ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		status,attempts,not_before,last_error,corr_id,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		job.Ticker, job.Fingerprint, fmtTS(job.AsOf), job.TextHash, job.Text,
		job.TokenEst, tied, job.Model, job.VectorVersion, job.Status, job.Attempts,
		nullTimeTS(job.NotBefore), job.LastError, job.CorrID, fmtTS(job.CreatedAt), fmtTS(job.UpdatedAt))
	if err != nil {
		return res, err
	}
	id, err := ins.LastInsertId()
	if err != nil {
		return res, err
	}
	job.ID = id
	res.Job = job
	res.Created = true

	// Backpressure: cap pending rows; FIFO tail-drop the oldest pending row(s).
	if queueCap > 0 {
		for {
			var pending int
			if err := s.db.QueryRow(`SELECT COUNT(*) FROM embed_jobs WHERE status=?`, EmbedJobPending).Scan(&pending); err != nil {
				return res, err
			}
			if pending <= queueCap {
				break
			}
			oldest, ok, err := s.oldestPendingLocked()
			if err != nil {
				return res, err
			}
			if !ok {
				break
			}
			if _, err := s.db.Exec(`UPDATE embed_jobs SET status=?, last_error='queue_overflow', updated_at=? WHERE id=?`,
				EmbedJobFailed, fmtTS(now), oldest.ID); err != nil {
				return res, err
			}
			oldest.Status = EmbedJobFailed
			oldest.LastError = "queue_overflow"
			oldest.UpdatedAt = now
			res.Dropped = append(res.Dropped, oldest)
			if oldest.ID == job.ID {
				job.Status = EmbedJobFailed
				job.LastError = "queue_overflow"
				job.UpdatedAt = now
				res.Job = job
			}
		}
	}
	return res, nil
}

// RecoverInflightEmbedJobs resets crash-stranded inflight rows to pending,
// returning the number of recovered rows. At-least-once resend semantics are
// intentional: when a process is killed or receives SIGTERM mid-request, the
// provider may already have accepted/computed the batch (or may not have), so
// the job is re-sent on boot rather than lost. attempts is left unchanged so a
// clean SIGTERM/restart does not consume retry budget; normal max-attempts
// handling caps repeated failures, and idempotent vector/text keys make the
// resend safe. The caller/worker logs the returned recovered row count at boot.
func (s *Store) RecoverInflightEmbedJobs(now time.Time) (int64, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.db.Exec(`UPDATE embed_jobs SET status=?, updated_at=? WHERE status=?`,
		EmbedJobPending, fmtTS(now), EmbedJobInflight)
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

// PendingEmbedJobs returns eligible pending rows ordered FIFO (created_at, id).
// limit <= 0 means no SQL limit (caller batches).
func (s *Store) PendingEmbedJobs(now time.Time, limit int) ([]EmbedJob, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowTS := fmtTS(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	q := `SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
	             status,attempts,not_before,last_error,corr_id,created_at,updated_at
	      FROM embed_jobs
	      WHERE status=? AND (not_before IS NULL OR not_before='' OR not_before<=?)
	      ORDER BY created_at ASC, id ASC`
	args := []any{EmbedJobPending, nowTS}
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	return s.embedJobsLocked(q, args...)
}

// ClaimEmbedJobs transitions pending rows to inflight (single worker claims a
// batch atomically; attempts are incremented on failure/retry, not claim).
func (s *Store) ClaimEmbedJobs(ids []int64, now time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err := tx.Exec(`UPDATE embed_jobs SET status=?, updated_at=? WHERE id=? AND status=?`,
			EmbedJobInflight, fmtTS(now), id, EmbedJobPending); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// CompleteEmbedJob marks one job done.
func (s *Store) CompleteEmbedJob(id int64, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.exec(`UPDATE embed_jobs SET status=?, last_error='', not_before=NULL, updated_at=? WHERE id=?`,
		EmbedJobDone, fmtTS(now), id)
}

// RetryEmbedJob returns one job to pending with backoff and incremented attempts.
func (s *Store) RetryEmbedJob(id int64, attempts int, notBefore time.Time, lastErr string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.exec(`UPDATE embed_jobs SET status=?, attempts=?, not_before=?, last_error=?, updated_at=? WHERE id=?`,
		EmbedJobPending, attempts, nullTimeTS(notBefore), lastErr, fmtTS(now), id)
}

// FailEmbedJob marks one job terminally failed.
func (s *Store) FailEmbedJob(id int64, attempts int, lastErr string, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.exec(`UPDATE embed_jobs SET status=?, attempts=?, not_before=NULL, last_error=?, updated_at=? WHERE id=?`,
		EmbedJobFailed, attempts, lastErr, fmtTS(now), id)
}

// EmbedJob returns one row by id.
func (s *Store) EmbedJob(id int64) (EmbedJob, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	jobs, err := s.embedJobsLocked(`SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		status,attempts,not_before,last_error,corr_id,created_at,updated_at FROM embed_jobs WHERE id=?`, id)
	if err != nil || len(jobs) == 0 {
		return EmbedJob{}, false, err
	}
	return jobs[0], true, nil
}

// EmbedJobsByTicker returns all jobs for a ticker in id order (tests/audit).
func (s *Store) EmbedJobsByTicker(ticker string) ([]EmbedJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.embedJobsLocked(`SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		status,attempts,not_before,last_error,corr_id,created_at,updated_at FROM embed_jobs WHERE ticker=? ORDER BY id ASC`, ticker)
}

// PendingEmbedCount returns the number of pending rows.
func (s *Store) PendingEmbedCount() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM embed_jobs WHERE status=?`, EmbedJobPending).Scan(&n)
	return n, err
}

// InflightEmbedCount returns the number of inflight rows.
func (s *Store) InflightEmbedCount() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM embed_jobs WHERE status=?`, EmbedJobInflight).Scan(&n)
	return n, err
}

// OldestPendingEmbedAge returns the age of the oldest pending job.
func (s *Store) OldestPendingEmbedAge(now time.Time) (time.Duration, bool, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var created string
	err := s.db.QueryRow(`SELECT created_at FROM embed_jobs WHERE status=? ORDER BY created_at ASC, id ASC LIMIT 1`, EmbedJobPending).Scan(&created)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	t := parseTS(created)
	if t.IsZero() {
		return 0, false, nil
	}
	age := now.UTC().Sub(t)
	if age < 0 {
		age = 0
	}
	return age, true, nil
}

// EmbedDroppedTotal counts FIFO tail-drop evictions (last_error='queue_overflow').
func (s *Store) EmbedDroppedTotal() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM embed_jobs WHERE last_error='queue_overflow'`).Scan(&n)
	return n, err
}

func (s *Store) getEmbedJobByUniqueLocked(dst *EmbedJob, ticker, fingerprint, model, version string) (bool, error) {
	jobs, err := s.embedJobsLocked(`SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		status,attempts,not_before,last_error,corr_id,created_at,updated_at
		FROM embed_jobs WHERE ticker=? AND fingerprint=? AND model=? AND vector_version=?`,
		ticker, fingerprint, model, version)
	if err != nil || len(jobs) == 0 {
		return false, err
	}
	*dst = jobs[0]
	return true, nil
}

func (s *Store) oldestPendingLocked() (EmbedJob, bool, error) {
	jobs, err := s.embedJobsLocked(`SELECT id,ticker,fingerprint,as_of,text_hash,text,token_est,truncated,model,vector_version,
		status,attempts,not_before,last_error,corr_id,created_at,updated_at
		FROM embed_jobs WHERE status=? ORDER BY created_at ASC, id ASC LIMIT 1`, EmbedJobPending)
	if err != nil || len(jobs) == 0 {
		return EmbedJob{}, false, err
	}
	return jobs[0], true, nil
}

func (s *Store) embedJobsLocked(query string, args ...any) ([]EmbedJob, error) {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EmbedJob
	for rows.Next() {
		var (
			j        EmbedJob
			asOf     string
			notBef   *string
			created  string
			updated  string
			truncInt int
		)
		if err := rows.Scan(&j.ID, &j.Ticker, &j.Fingerprint, &asOf, &j.TextHash, &j.Text,
			&j.TokenEst, &truncInt, &j.Model, &j.VectorVersion, &j.Status, &j.Attempts,
			&notBef, &j.LastError, &j.CorrID, &created, &updated); err != nil {
			return nil, err
		}
		j.AsOf = parseTS(asOf)
		j.Truncated = truncInt != 0
		if notBef != nil {
			j.NotBefore = parseTS(*notBef)
		}
		j.CreatedAt = parseTS(created)
		j.UpdatedAt = parseTS(updated)
		out = append(out, j)
	}
	return out, rows.Err()
}

func nullTimeTS(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return fmtTS(t)
}

func textHashOf(s string) string {
	// FNV-1a 64-bit hex (stable, dependency-free; dedupe metadata only).
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return fmt.Sprintf("%016x", h)
}
