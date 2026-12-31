package replica

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// Partition identifies a complete, bounded block of rows. Revision, when
// nonempty, must change whenever any row changes. With no trustworthy version
// leave it empty to force a read on every run. Rows is an exact source count.
type Partition struct {
	ID       string
	Revision string
	Rows     int
}

// PartitionSource describes one upstream session. Manifest returns ALL expected
// partitions including empty ones, and must reject missing required scopes.
// FetchPartition must read the requested revision or fail.
type PartitionSource[R any] interface {
	Manifest(context.Context) ([]Partition, error)
	FetchPartition(context.Context, Partition) ([]R, error)
	Close() error
}

// PartitionLayout owns typed, indexed business tables. Each key must be
// unique in its partition. ReplacePartition may only change the named block.
// Count includes every business row, even those outside the manifest.
type PartitionLayout[R any] interface {
	Init(context.Context, *sql.Tx) error
	Partition(R) string
	Key(R) string
	ReplacePartition(context.Context, *sql.Tx, string, []R) error
	LoadPartition(context.Context, Queryer, string) ([]R, error)
	Count(context.Context, Queryer) (int, error)
}

const partitionSchema = `
 CREATE TABLE sync_partitions (
   id TEXT PRIMARY KEY, revision TEXT NOT NULL, row_count INTEGER NOT NULL, digest TEXT NOT NULL
 ) WITHOUT ROWID;
 CREATE TABLE sync_pending (
   id TEXT PRIMARY KEY, revision TEXT NOT NULL, digest TEXT NOT NULL, payload BLOB NOT NULL
 ) WITHOUT ROWID;`

// OpenPartitioned opens an append-history replica. Use a distinct file from
// a snapshot layout. Like Open, the caller must Migrate before first use.
func OpenPartitioned[R any](files Files, version int, layout PartitionLayout[R]) (*Store[R], error) {
	if layout == nil {
		return nil, errors.New("a partition layout is required")
	}
	return openStore(files, version, nil, layout)
}

type entry struct {
	Partition
	Digest string
}

// Partitioned reports which source the copy accepts.
func (s *Store[R]) Partitioned() bool { return s.parts != nil }

func entries(ctx context.Context, q Queryer) ([]entry, error) {
	rows, err := q.QueryContext(ctx, `SELECT id,revision,row_count,digest FROM sync_partitions ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []entry
	for rows.Next() {
		var e entry
		if err := rows.Scan(&e.ID, &e.Revision, &e.Rows, &e.Digest); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

func manifestDigest(version int, parts []entry) (string, int, error) {
	h := sha256.New()
	fmt.Fprintf(h, "partitions=%d\n", version)
	count := 0
	enc := json.NewEncoder(h)
	for _, e := range parts {
		if e.Rows < 0 || count+e.Rows < count || e.Digest == "" {
			return "", 0, errors.New("invalid stored partition metadata")
		}
		count += e.Rows
		if err := enc.Encode(e); err != nil {
			return "", 0, err
		}
	}
	if len(parts) == 0 {
		return "", 0, nil
	}
	if count == 0 {
		return "", 0, errors.New("refusing an empty copy")
	}
	return fmt.Sprintf("sha256:%x", h.Sum(nil)), count, nil
}

func (s *Store[R]) checkRows(p Partition, rows []R) (string, error) {
	if len(rows) != p.Rows {
		return "", fmt.Errorf("partition %q: expected %d rows, got %d", p.ID, p.Rows, len(rows))
	}
	slices.SortFunc(rows, func(a, b R) int { return strings.Compare(s.parts.Key(a), s.parts.Key(b)) })
	var previous string
	for _, r := range rows {
		key := s.parts.Key(r)
		if s.parts.Partition(r) != p.ID || key == "" || key == previous {
			return "", fmt.Errorf("partition %q: wrong scope, empty or duplicate key", p.ID)
		}
		previous = key
	}
	return s.digest(rows)
}

func (s *Store[R]) verifyBlock(ctx context.Context, q Queryer, e entry) error {
	rows, err := s.parts.LoadPartition(ctx, q, e.ID)
	if err != nil {
		return err
	}
	got, err := s.checkRows(e.Partition, rows)
	if err != nil {
		return err
	}
	if got != e.Digest {
		return fmt.Errorf("partition %q digest mismatch", e.ID)
	}
	return nil
}

func (s *Store[R]) verifyPartitions(ctx context.Context, q Queryer, state State, window map[string]bool) error {
	parts, err := entries(ctx, q)
	if err != nil {
		return err
	}
	digest, n, err := manifestDigest(s.version, parts)
	if err != nil {
		return err
	}
	if state.Digest != digest || state.Rows != n || state.HasData == state.LastSourceSuccessAt.IsZero() || state.HasData == state.DataChangedAt.IsZero() {
		return errors.New("inconsistent partition manifest or timestamps")
	}
	count, err := s.parts.Count(ctx, q)
	if err != nil {
		return err
	}
	if count != n {
		return errors.New("partition row count mismatch")
	}
	for _, e := range parts {
		if window != nil && !window[e.ID] {
			continue
		}
		if err := s.verifyBlock(ctx, q, e); err != nil {
			return err
		}
	}
	return nil
}

func manifest[R any](ctx context.Context, src PartitionSource[R], window map[string]bool) ([]Partition, error) {
	parts, err := src.Manifest(ctx)
	if err != nil {
		return nil, fmt.Errorf("read source manifest: %w", err)
	}
	if len(parts) == 0 && window == nil {
		return nil, errors.New("empty partition manifest")
	}
	parts = slices.Clone(parts)
	slices.SortFunc(parts, func(a, b Partition) int { return strings.Compare(a.ID, b.ID) })
	for i, p := range parts {
		if window != nil && !window[p.ID] {
			return nil, errors.New("unexpected partition outside window")
		}
		if strings.TrimSpace(p.ID) == "" || !utf8.ValidString(p.ID) || !utf8.ValidString(p.Revision) ||
			p.Rows < 0 || (i > 0 && p.ID == parts[i-1].ID) {
			return nil, errors.New("invalid or duplicate partition")
		}
	}
	return parts, nil
}

// SynchronizePartitions stages bounded blocks, then publishes the complete
// manifest in one transaction. It refuses disappearance or shrinkage. The
// caller closes src. One service owns the writable file.
func (s *Store[R]) SynchronizePartitions(ctx context.Context, src PartitionSource[R], at time.Time) (SyncResult, error) {
	return s.synchronize(ctx, src, at, nil)
}

// SynchronizePartitionWindow refreshes only the listed IDs in an existing
// publication. The source must enumerate all populated blocks in that window.
// A missing previously published block fails the entire refresh. Empty periods
// with no prior data are allowed. Outside the window we retain the old entries
// and check the total row count and manifest, without re-reading their rows.
// Use State for an exhaustive integrity check.
func (s *Store[R]) SynchronizePartitionWindow(ctx context.Context, src PartitionSource[R], at time.Time, ids []string) (SyncResult, error) {
	if len(ids) == 0 {
		return SyncResult{}, errors.New("empty partition window")
	}
	window := make(map[string]bool, len(ids))
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || !utf8.ValidString(id) || window[id] {
			return SyncResult{}, errors.New("invalid or duplicate window id")
		}
		window[id] = true
	}
	return s.synchronize(ctx, src, at, window)
}

func (s *Store[R]) validateWindow(ctx context.Context, window map[string]bool) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := s.metadata(ctx, tx)
	if err != nil {
		return err
	}
	if !state.HasData {
		return ErrNoData
	}
	if err := s.verifyPartitions(ctx, tx, state, window); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store[R]) synchronize(ctx context.Context, src PartitionSource[R], at time.Time, window map[string]bool) (SyncResult, error) {
	if s.parts == nil || src == nil || at.IsZero() {
		return SyncResult{}, errors.New("partitioned store, source and timestamp required")
	}
	if !s.writer.TryLock() {
		return SyncResult{}, ErrSyncInProgress
	}
	defer s.writer.Unlock()
	if window != nil {
		if err := s.validateWindow(ctx, window); err != nil {
			return SyncResult{}, err
		}
	}
	before, err := entries(ctx, s.db)
	if err != nil {
		return SyncResult{}, err
	}
	base, _, err := manifestDigest(s.version, before)
	if err != nil {
		return SyncResult{}, err
	}
	plan, err := manifest(ctx, src, window)
	if err != nil {
		return SyncResult{}, err
	}
	previous := make(map[string]entry, len(before))
	next := make([]entry, 0, len(plan)+len(before))
	for _, old := range before {
		if window != nil && !window[old.ID] {
			next = append(next, old)
			continue
		}
		previous[old.ID] = old
	}
	for _, p := range plan {
		old, ok := previous[p.ID]
		delete(previous, p.ID)
		if ok && (p.Rows < old.Rows || (p.Revision != "" && old.Revision == p.Revision && old.Rows != p.Rows)) {
			return SyncResult{}, fmt.Errorf("partition %q shrank or changed under a stable revision", p.ID)
		}
		e := entry{Partition: p}
		if ok && p.Revision != "" && p == old.Partition {
			e.Digest = old.Digest
		}
		next = append(next, e)
	}
	if len(previous) != 0 {
		return SyncResult{}, errors.New("source omitted published partitions")
	}
	for i, e := range next {
		if e.Digest != "" {
			continue
		}
		digest, err := s.stage(ctx, src, e.Partition)
		if err != nil {
			return SyncResult{}, err
		}
		next[i].Digest = digest
	}
	after, err := manifest(ctx, src, window)
	if err != nil {
		return SyncResult{}, err
	}
	if !slices.Equal(plan, after) {
		return SyncResult{}, errors.New("source manifest changed during synchronization")
	}
	if window != nil {
		slices.SortFunc(next, func(a, b entry) int { return strings.Compare(a.ID, b.ID) })
	}
	digest, count, err := manifestDigest(s.version, next)
	if err != nil {
		return SyncResult{}, err
	}
	if err := s.publish(ctx, base, next, digest, count, at); err != nil {
		return SyncResult{}, err
	}
	return s.backedUp(ctx, digest, base != digest, count), nil
}
