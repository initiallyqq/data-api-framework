package replica_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/initiallyqq/data-api-framework/replica"
)

type blocks struct {
	itemLayout
	fail string
}

func (*blocks) Partition(r item) string { return r.Group }
func (*blocks) Init(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `CREATE TABLE items(grp TEXT,name TEXT,value TEXT,PRIMARY KEY(grp,name))`)
	return err
}
func (b *blocks) ReplacePartition(ctx context.Context, tx *sql.Tx, id string, rows []item) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM items WHERE grp=?`, id); err != nil {
		return err
	}
	if b.fail == id {
		return errors.New("write interrupted")
	}
	for _, r := range rows {
		if _, err := tx.ExecContext(ctx, `INSERT INTO items VALUES(?,?,?)`, r.Group, r.Name, r.Value); err != nil {
			return err
		}
	}
	return nil
}
func (*blocks) LoadPartition(ctx context.Context, q replica.Queryer, id string) ([]item, error) {
	rows, err := q.QueryContext(ctx, `SELECT grp,name,value FROM items WHERE grp=?`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []item
	for rows.Next() {
		var r item
		if err := rows.Scan(&r.Group, &r.Name, &r.Value); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}
func (*blocks) Count(ctx context.Context, q replica.Queryer) (int, error) {
	var n int
	err := q.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n)
	return n, err
}

type source struct {
	plan    []replica.Partition
	data    map[string][]item
	reads   []string
	fail    string
	closed  int
	onFetch func()
}

func (s *source) Manifest(context.Context) ([]replica.Partition, error) { return s.plan, nil }
func (s *source) Close() error                                          { s.closed++; return nil }
func (s *source) FetchPartition(_ context.Context, p replica.Partition) ([]item, error) {
	s.reads = append(s.reads, p.ID)
	if s.onFetch != nil {
		s.onFetch()
	}
	if s.fail == p.ID {
		return nil, errors.New("offline")
	}
	return slices.Clone(s.data[p.ID]), nil
}
func sample() *source {
	return &source{plan: []replica.Partition{{ID: "a", Revision: "1", Rows: 2}, {ID: "b", Revision: "1", Rows: 1}, {ID: "c", Revision: "1"}},
		data: map[string][]item{"a": {{"a", "02", "old"}, {"a", "01", "old"}}, "b": {{"b", "01", "old"}}}}
}
func partitionStore(t *testing.T, dir string, b *blocks) *replica.Store[item] {
	t.Helper()
	s, err := replica.OpenPartitioned[item](replica.Files{Path: filepath.Join(dir, "copy.db"), BackupPath: filepath.Join(dir, "good.db")}, 1, b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOptionalBackup(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		dir := t.TempDir()
		files := replica.Files{Path: filepath.Join(dir, "copy.db")}
		var s *replica.Store[item]
		var err error
		if partitioned {
			s, err = replica.OpenPartitioned[item](files, 1, &blocks{})
		} else {
			s, err = replica.Open[item](files, 1, itemLayout{})
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, changed := range []bool{true, false} {
			var result replica.SyncResult
			if partitioned {
				result, err = s.SynchronizePartitions(t.Context(), sample(), time.Now())
			} else {
				result, err = s.Synchronize(t.Context(), items("first"), time.Now())
			}
			if err != nil || result.Changed != changed || result.BackupError != nil || result.Rows == 0 {
				t.Fatal(result, err)
			}
			if err := s.CheckBackup(t.Context(), mustState(t, s).Digest); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "copy.db" {
			t.Fatal(entries, err)
		}
	}
}

func TestPartitionResumeAndIncrementalPublish(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := partitionStore(t, dir, &blocks{})
	src := sample()
	src.fail = "b"
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err == nil {
		t.Fatal("incomplete source accepted")
	}
	if err := s.Read(ctx, nil); !errors.Is(err, replica.ErrNoData) {
		t.Fatal("checkpoint became visible", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = partitionStore(t, dir, &blocks{})
	if mustState(t, s).HasData {
		t.Fatal("bootstrapping copy reported ready")
	}
	src.fail = ""
	monitor := &replica.Monitor{}
	syncer := replica.Syncer[item]{Store: s, Monitor: monitor, Partitions: func(context.Context) (replica.PartitionSource[item], error) { return src, nil }}
	sync := func(changed bool, want ...string) {
		t.Helper()
		result, err := syncer.Sync(ctx)
		if err != nil || result.BackupError != nil || result.Changed != changed || result.Rows != 3 || !slices.Equal(src.reads, want) {
			t.Fatalf("sync %+v %v reads %v", result, err, src.reads)
		}
		src.reads = nil
	}
	sync(true, "a", "b", "b", "c")
	first := mustState(t, s)
	initialBackup, err := os.Stat(filepath.Join(dir, "good.db"))
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(src.plan)
	sync(false)
	if mustState(t, s).DataChangedAt != first.DataChangedAt {
		t.Fatal("unchanged copy replaced")
	}
	src.plan[1].Revision = "2"
	src.data["b"][0].Value = "new"
	sync(true, "b")
	updatedBackup, err := os.Stat(filepath.Join(dir, "good.db"))
	if err != nil || !os.SameFile(initialBackup, updatedBackup) {
		t.Fatal("incremental backup replaced the whole file", err)
	}
	state := mustState(t, s)
	if state.Digest == first.Digest || src.closed != 3 || monitor.Snapshot().LastSuccessAt != state.LastSourceSuccessAt {
		t.Fatal("version or lifecycle")
	}
	if err := s.CheckBackup(ctx, state.Digest); err != nil {
		t.Fatal(err)
	}
	if err := s.ReadVersion(ctx, func(q replica.Queryer, digest string) error {
		var newRows int
		if err := q.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE value='new'`).Scan(&newRows); err != nil {
			return err
		}
		if digest != state.Digest || newRows != 1 {
			return errors.New("inconsistent snapshot")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	src.plan[1].Revision = ""
	sync(true, "b")
	sync(false, "b")
	src.fail = "b"
	if _, err := syncer.Sync(ctx); err == nil || src.closed != 6 || monitor.Snapshot().LastError == "" {
		t.Fatal("failed session not reported")
	}
}

func TestPartitionRollbackAndGuardrails(t *testing.T) {
	ctx := t.Context()
	b := &blocks{}
	s := partitionStore(t, t.TempDir(), b)
	if _, err := s.SynchronizePartitions(ctx, sample(), time.Now()); err != nil {
		t.Fatal(err)
	}
	before := mustState(t, s)
	reject := func(src *source) {
		t.Helper()
		if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err == nil || mustState(t, s) != before {
			t.Fatal("invalid update changed copy or watermark")
		}
	}
	for _, mutate := range []func(*source){
		func(x *source) { x.plan = nil },
		func(x *source) { x.plan = x.plan[:2] },
		func(x *source) { x.plan[1] = x.plan[0] },
		func(x *source) { x.plan[0].Rows-- },
		func(x *source) { x.plan[0].Rows++ },
		func(x *source) { x.plan[0].Revision = ""; x.data["a"][0].Group = "b" },
		func(x *source) { x.plan[0].Revision = ""; x.data["a"][0] = x.data["a"][1] },
		func(x *source) { x.plan[0].Revision = ""; x.data["a"][0].Name = "replacement" },
		func(x *source) { x.plan[0].Revision = ""; x.data["a"] = nil },
		func(x *source) { x.plan[0].Revision = ""; x.onFetch = func() { x.plan[1].Rows++ } },
	} {
		src := sample()
		mutate(src)
		reject(src)
	}
	src := sample()
	for i := range 2 {
		src.plan[i].Revision = "2"
		src.data[src.plan[i].ID][0].Value = "updated"
	}
	b.fail = "b"
	reject(src)
	b.fail = ""
	src.reads = nil
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err != nil || len(src.reads) != 0 {
		t.Fatal("did not reuse verified checkpoints", err)
	}
	if _, err := s.SynchronizePartitions(ctx, src, before.LastSourceSuccessAt); err == nil {
		t.Fatal("watermark regressed")
	}
	if _, err := s.Synchronize(ctx, items("bad"), time.Now()); err == nil {
		t.Fatal("wrong mode")
	}
}

func TestPartitionKeyContinuity(t *testing.T) {
	ctx := t.Context()
	s := partitionStore(t, t.TempDir(), &blocks{})
	src := sample()
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err != nil {
		t.Fatal(err)
	}
	before := mustState(t, s)
	src.plan[0] = replica.Partition{ID: "a", Revision: "2", Rows: 3}
	src.data["a"] = []item{{"a", "00", "new"}, {"a", "01", "old"}, {"a", "03", "new"}}
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err == nil || mustState(t, s) != before {
		t.Fatal("a larger partition displaced a published key")
	}
	src.plan[0].Revision = "3"
	src.data["a"][2].Name = "02"
	got, err := s.SynchronizePartitions(ctx, src, time.Now())
	if err != nil || got.BackupError != nil || got.Rows != 4 {
		t.Fatal(got, err)
	}
}

func TestReadOnlyReplicaAndBackupIsolation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.db")
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		for _, files := range []replica.Files{{Path: path, BackupPath: path + suffix}, {Path: path + suffix, BackupPath: path}} {
			if store, err := replica.OpenPartitioned[item](files, 1, &blocks{}); err == nil {
				_ = store.Close()
				t.Fatal("sidecar collision", suffix)
			}
		}
	}
	s := partitionStore(t, dir, &blocks{})
	src := sample()
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err != nil {
		t.Fatal(err)
	}
	before := mustState(t, s)
	err := s.ReadVersion(ctx, func(q replica.Queryer, _ string) error {
		var name string
		return q.QueryRowContext(ctx, `DELETE FROM items RETURNING name`).Scan(&name)
	})
	if err == nil || mustState(t, s) != before {
		t.Fatal("read handle allowed a write")
	}
	backup := filepath.Join(dir, "good.db")
	old, err := os.ReadFile(backup)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(backup+"-journal", []byte("pending"), 0600); err != nil {
		t.Fatal(err)
	}
	if s.CheckBackup(ctx, before.Digest) == nil {
		t.Fatal("accepted an unrecovered backup")
	}
	src.plan[1].Revision = "2"
	src.data["b"][0].Value = "new"
	result, err := s.SynchronizePartitions(ctx, src, time.Now())
	if err != nil || !result.Changed || result.BackupError == nil {
		t.Fatal(result, err)
	}
	current, err := os.ReadFile(backup)
	if err != nil || !slices.Equal(old, current) {
		t.Fatal("overwrote backup with active journal", err)
	}
}

func TestPartitionCorruptionAndIsolation(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	s := partitionStore(t, dir, &blocks{})
	src := sample()
	src.fail = "b"
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err == nil {
		t.Fatal("missing failure")
	}
	db := file(t, filepath.Join(dir, "copy.db"))
	if _, err := db.ExecContext(ctx, `UPDATE sync_pending SET digest='bad'`); err != nil {
		t.Fatal(err)
	}
	src.fail = ""
	src.reads = nil
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err != nil || len(src.reads) != 3 {
		t.Fatal("damaged checkpoint reused", err)
	}
	state := mustState(t, s)
	src.plan[0].Revision = "3"
	src.onFetch = func() {
		if got := mustState(t, s); got != state {
			t.Fatal("partially visible")
		}
		if _, err := s.SynchronizePartitions(ctx, sample(), time.Now()); !errors.Is(err, replica.ErrSyncInProgress) {
			t.Fatal(err)
		}
	}
	if _, err := s.SynchronizePartitions(ctx, src, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE items SET value='damaged' WHERE grp='a'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.State(ctx); err == nil {
		t.Fatal("accepted damaged copy")
	}
}

func TestPartitionWindow(t *testing.T) {
	ctx := t.Context()
	s := partitionStore(t, t.TempDir(), &blocks{})
	refresh := func(src *source, ids ...string) (replica.SyncResult, error) {
		return s.SynchronizePartitionWindow(ctx, src, time.Now(), ids)
	}
	if _, err := refresh(sample(), "a"); !errors.Is(err, replica.ErrNoData) {
		t.Fatal(err)
	}
	if _, err := s.SynchronizePartitions(ctx, sample(), time.Now()); err != nil {
		t.Fatal(err)
	}
	before := mustState(t, s)
	for _, ids := range [][]string{nil, {""}, {"a", "a"}, {"a"}, {"a", "b", "c"}} {
		src := sample()
		if len(ids) == 3 {
			src.plan = src.plan[:2]
		}
		if _, err := refresh(src, ids...); err == nil || mustState(t, s) != before {
			t.Fatal("invalid window accepted", ids)
		}
	}
	empty := &source{}
	if result, err := refresh(empty, "future"); err != nil || result.Changed || result.Rows != 3 {
		t.Fatal(result, err)
	}
	newer := sample()
	newer.plan = newer.plan[1:2]
	newer.plan[0].Revision = ""
	newer.data["b"][0].Value = "new"
	result, err := refresh(newer, "b", "future")
	if err != nil || !result.Changed || result.Rows != 3 || !slices.Equal(newer.reads, []string{"b"}) {
		t.Fatal(result, err, newer.reads)
	}
	after := mustState(t, s)
	if after.Digest == before.Digest || after.Rows != 3 {
		t.Fatal(after)
	}
	if _, err := refresh(empty, "b"); err == nil || mustState(t, s) != after {
		t.Fatal("published partition disappeared")
	}
	newer.data["b"][0].Name = "changed-key"
	if _, err := refresh(newer, "b"); err == nil || mustState(t, s) != after {
		t.Fatal("published key disappeared")
	}
	if result, err := s.SynchronizePartitions(ctx, sample(), time.Now()); err != nil || !result.Changed || mustState(t, s).Digest != before.Digest {
		t.Fatal("full refresh after window", result, err)
	}
}
