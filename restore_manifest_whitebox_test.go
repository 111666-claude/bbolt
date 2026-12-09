package bbolt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRestoreManifest_WriteFailureAtCommit injects a permanent write failure at
// the db.ops.writeAt seam (the same seam bbolt uses for data and meta pages)
// after a limited number of bytes have reached disk. It verifies that the
// failing batch leaves no partially visible commit, the database stays
// consistent, and a retry with healthy I/O restores the full manifest.
func TestRestoreManifest_WriteFailureAtCommit(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "db"), 0o600, nil)
	require.NoError(t, err)

	const n = 4000
	var buf bytes.Buffer
	mw := NewManifestWriter(&buf)
	require.NoError(t, mw.WriteHeader(n))
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("key-%08d", i))
		val := bytes.Repeat([]byte{byte(i)}, 200)
		require.NoError(t, mw.WriteRecord([]string{"wf"}, key, val))
	}
	require.NoError(t, mw.Flush())
	manifest := buf.Bytes()

	origWriteAt := db.ops.writeAt
	var bytesLeft atomic.Int64
	// Enough for roughly one committed batch (~270 KiB of pages) plus part of
	// the second batch, so the failure lands in a later batch's page writes.
	bytesLeft.Store(700 << 10)
	db.ops.writeAt = func(b []byte, off int64) (int, error) {
		if bytesLeft.Load() <= 0 {
			// Real ENOSPC: the write is not performed.
			return 0, errors.New("simulated ENOSPC")
		}
		written, werr := origWriteAt(b, off)
		if written > 0 {
			bytesLeft.Add(-int64(written))
		}
		if bytesLeft.Load() <= 0 {
			// The budget is exhausted by this successful write; fail the next
			// call rather than reporting an error for bytes already written.
		}
		return written, werr
	}

	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &RestoreOptions{
		BatchMaxRecords: 1000,
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "simulated ENOSPC")
	require.NotNil(t, stats)
	t.Logf("after injected write failure: committed batches=%d entries=%d", stats.Batches, stats.Entries)
	require.GreaterOrEqual(t, stats.Batches, int64(1), "first batch should have committed before the fault")

	// Restore the real I/O path.
	db.ops.writeAt = origWriteAt

	// The committed prefix must pass bbolt's consistency check.
	require.NoError(t, db.View(func(tx *Tx) error {
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}))

	// Retry the identical manifest: idempotent overwrite completes fully.
	stats, err = db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &RestoreOptions{
		BatchMaxRecords: 1000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(n), stats.Entries)

	require.NoError(t, db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("wf"))
		require.NotNil(t, b)
		var count int
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			count++
			require.Len(t, k, len("key-00000000"))
			require.Len(t, v, 200)
		}
		require.Equal(t, n, count)
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}))
	require.NoError(t, db.Close())
}

// TestRestoreManifest_RootBucketEmptyPath verifies that a manifest frame with
// an empty bucket path writes directly into the transaction root bucket and
// survives close/reopen.
func TestRestoreManifest_RootBucketEmptyPath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "root.db")
	db, err := Open(path, 0o600, nil)
	require.NoError(t, err)

	var buf bytes.Buffer
	mw := NewManifestWriter(&buf)
	require.NoError(t, mw.WriteHeader(2))
	require.NoError(t, mw.WriteRecord(nil, []byte("root-k1"), []byte("root-v1")))
	require.NoError(t, mw.WriteRecord([]string{"child"}, []byte("k"), []byte("v")))
	require.NoError(t, mw.Flush())

	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(buf.Bytes()), nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), stats.Entries)

	require.NoError(t, db.View(func(tx *Tx) error {
		// Root cursor sees the plain root key (with its value) and the child
		// bucket key.
		var sawRootKey, sawChildBucket bool
		c := tx.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if bytes.Equal(k, []byte("root-k1")) {
				sawRootKey = true
				require.Equal(t, []byte("root-v1"), v)
			}
			if bytes.Equal(k, []byte("child")) {
				sawChildBucket = true
			}
		}
		require.True(t, sawRootKey)
		require.True(t, sawChildBucket)
		b := tx.Bucket([]byte("child"))
		require.NotNil(t, b)
		v := b.Get([]byte("k"))
		require.Equal(t, []byte("v"), v)
		return nil
	}))
	require.NoError(t, db.Close())

	db2, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	defer db2.Close()
	require.NoError(t, db2.View(func(tx *Tx) error {
		_, v := tx.Cursor().Seek([]byte("root-k1"))
		require.Equal(t, []byte("root-v1"), v)
		return nil
	}))
}
