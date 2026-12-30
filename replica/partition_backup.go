package replica

import (
	"context"
	"database/sql"
	"errors"
	"os"
)

// advanceBackup updates an existing, dedicated SQLite backup in a rollback
// journal transaction. Re-read every block before commit. An incompatible
// or corrupt backup falls back to a validated online copy of the live file.
func (s *Store[R]) advanceBackup(ctx context.Context, digest string) error {
	info, err := os.Lstat(s.backupPath)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || sameFile(s.path, s.backupPath) {
		return errors.New("unsafe backup file")
	}
	uri := sqliteURI(s.backupPath) + "?mode=rw&_pragma=journal_mode(DELETE)&_pragma=synchronous(FULL)"
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRowContext(ctx, `SELECT schema_version FROM sync_state WHERE singleton=1`).Scan(&version); err != nil {
		return err
	}
	if version != s.version {
		return errors.New("incompatible backup schema")
	}
	old, err := entries(ctx, tx)
	if err != nil {
		return err
	}
	existing := make(map[string]entry, len(old))
	for _, e := range old {
		existing[e.ID] = e
	}
	current, err := entries(ctx, s.db)
	if err != nil {
		return err
	}
	for _, e := range current {
		if existing[e.ID] == e {
			continue
		}
		rows, err := s.parts.LoadPartition(ctx, s.db, e.ID)
		if err != nil {
			return err
		}
		if err := s.parts.ReplacePartition(ctx, tx, e.ID, rows); err != nil {
			return err
		}
		if err := saveEntry(ctx, tx, e); err != nil {
			return err
		}
	}
	var success, changed string
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT last_source_success_at,data_changed_at,row_count FROM sync_state WHERE singleton=1 AND state_digest=?`, digest).Scan(&success, &changed, &count); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE sync_state SET state_digest=?,row_count=?,last_source_success_at=?,data_changed_at=? WHERE singleton=1`, digest, count, success, changed); err != nil {
		return err
	}
	if err := quickCheck(ctx, tx); err != nil {
		return err
	}
	state, err := s.verify(ctx, tx)
	if err != nil {
		return err
	}
	if state.Digest != digest {
		return errors.New("backup digest mismatch")
	}
	return tx.Commit()
}

func saveEntry(ctx context.Context, tx *sql.Tx, e entry) error {
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO sync_partitions(id,revision,row_count,digest) VALUES(?,?,?,?)`, e.ID, e.Revision, e.Rows, e.Digest)
	return err
}
