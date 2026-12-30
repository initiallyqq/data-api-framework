package replica

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Checkpoints are independent of the published manifest. Bind the payload
// to the complete source identity, including the revision and schema.
func (s *Store[R]) seal(p Partition, digest string) string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%d:%q:%q:%d:%s", s.version, p.ID, p.Revision, p.Rows, digest)))
}

func (s *Store[R]) pending(ctx context.Context, q Queryer, p Partition) ([]R, string, error) {
	var payload []byte
	var seal string
	err := q.QueryRowContext(ctx, `SELECT payload,digest FROM sync_pending WHERE id=? AND revision=?`, p.ID, p.Revision).Scan(&payload, &seal)
	if err != nil {
		return nil, "", err
	}
	var rows []R
	if err := json.Unmarshal(payload, &rows); err != nil {
		return nil, "", err
	}
	digest, err := s.checkRows(p, rows)
	if err != nil {
		return nil, "", err
	}
	if seal != s.seal(p, digest) {
		return nil, "", errors.New("invalid checkpoint")
	}
	return rows, digest, nil
}

func (s *Store[R]) stage(ctx context.Context, src PartitionSource[R], p Partition) (string, error) {
	if p.Revision != "" {
		if _, digest, err := s.pending(ctx, s.db, p); err == nil {
			return digest, nil
		}
	}
	rows, err := src.FetchPartition(ctx, p)
	if err != nil {
		return "", fmt.Errorf("read partition %q: %w", p.ID, err)
	}
	digest, err := s.checkRows(p, rows)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(rows)
	if err != nil {
		return "", err
	}
	_, err = s.db.ExecContext(ctx, `INSERT OR REPLACE INTO sync_pending(id,revision,digest,payload) VALUES(?,?,?,?)`, p.ID, p.Revision, s.seal(p, digest), payload)
	return digest, err
}

func (s *Store[R]) publish(ctx context.Context, base string, next []entry, digest string, count int, at time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var stored, last string
	if err := tx.QueryRowContext(ctx, `SELECT state_digest,last_source_success_at FROM sync_state WHERE singleton=1`).Scan(&stored, &last); err != nil {
		return err
	}
	if stored != base {
		return errors.New("published manifest does not match synchronization base")
	}
	if last != "" {
		t, err := time.Parse(time.RFC3339Nano, last)
		if err != nil || at.Before(t) {
			return errors.New("invalid or regressing source timestamp")
		}
	}
	if base != digest {
		prior, err := entries(ctx, tx)
		if err != nil {
			return err
		}
		old := make(map[string]entry, len(prior))
		for _, e := range prior {
			old[e.ID] = e
		}
		for _, e := range next {
			if old[e.ID] == e {
				continue
			}
			if err := s.applyBlock(ctx, tx, old[e.ID], e); err != nil {
				return err
			}
		}
	}
	n, err := s.parts.Count(ctx, tx)
	if err != nil {
		return err
	}
	if n != count {
		return errors.New("written row count does not match manifest")
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_pending`); err != nil {
		return err
	}
	stamp := at.UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `UPDATE sync_state SET
    data_changed_at=CASE WHEN state_digest<>? THEN ? ELSE data_changed_at END,
    state_digest=?,row_count=?,last_source_success_at=? WHERE singleton=1`, digest, stamp, digest, count, stamp); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store[R]) applyBlock(ctx context.Context, tx *sql.Tx, previous, e entry) error {
	rows, digest, err := s.pending(ctx, tx, e.Partition)
	if err != nil {
		return err
	}
	if digest != e.Digest {
		return errors.New("staged data changed before publication")
	}
	if previous.Digest != "" {
		if err := s.preserveKeys(ctx, tx, previous, rows); err != nil {
			return err
		}
	}
	// Make these pages reusable by the typed layout. Rollback restores the checkpoint.
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_pending WHERE id=?`, e.ID); err != nil {
		return err
	}
	if err := s.parts.ReplacePartition(ctx, tx, e.ID, rows); err != nil {
		return fmt.Errorf("write partition %q: %w", e.ID, err)
	}
	if err := s.verifyBlock(ctx, tx, e); err != nil {
		return err
	}
	return saveEntry(ctx, tx, e)
}

// Both slices are sorted by checkRows. A count comparison alone would
// let a new key quietly displace a published history version.
func (s *Store[R]) preserveKeys(ctx context.Context, q Queryer, previous entry, next []R) error {
	old, err := s.parts.LoadPartition(ctx, q, previous.ID)
	if err != nil {
		return err
	}
	digest, err := s.checkRows(previous.Partition, old)
	if err != nil {
		return err
	}
	if digest != previous.Digest {
		return fmt.Errorf("partition %q: published content changed outside synchronization", previous.ID)
	}
	i := 0
	for _, r := range old {
		key := s.parts.Key(r)
		for i < len(next) && s.parts.Key(next[i]) < key {
			i++
		}
		if i == len(next) || s.parts.Key(next[i]) != key {
			return fmt.Errorf("partition %q: a published key disappeared", previous.ID)
		}
		i++
	}
	return nil
}
