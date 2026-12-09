package bbolt_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
)

// manifestEntry is the test-side model of one manifest frame.
type manifestEntry struct {
	path       []string
	key        []byte
	value      []byte
	bucketOnly bool
}

func kv(path []string, key, value string) manifestEntry {
	return manifestEntry{path: path, key: []byte(key), value: []byte(value)}
}

func kvBytes(path []string, key, value []byte) manifestEntry {
	return manifestEntry{path: path, key: key, value: value}
}

func bucketFrame(path ...string) manifestEntry {
	return manifestEntry{path: path, bucketOnly: true}
}

// encodeManifest writes entries through the public ManifestWriter API.
func encodeManifest(t *testing.T, w io.Writer, entries []manifestEntry) {
	t.Helper()
	mw := bolt.NewManifestWriter(w)
	require.NoError(t, mw.WriteHeader(uint64(len(entries))))
	for _, e := range entries {
		if e.bucketOnly {
			require.NoError(t, mw.WriteBucket(e.path))
		} else {
			require.NoError(t, mw.WriteRecord(e.path, e.key, e.value))
		}
	}
	require.NoError(t, mw.Flush())
}

func encodeManifestBytes(t *testing.T, entries []manifestEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	encodeManifest(t, &buf, entries)
	return buf.Bytes()
}

// dbKV is one collected key/value in canonical cursor order.
type dbKV struct {
	path  []string
	key   []byte
	value []byte
}

// collectSnapshot recursively dumps every bucket reachable from the root using
// read-only transactions. Keys/values are copied so they survive the tx.
func collectSnapshot(t *testing.T, db *bolt.DB) (kvs []dbKV, buckets [][]string) {
	t.Helper()
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		var walkBucket func(b *bolt.Bucket, path []string) error
		walkBucket = func(b *bolt.Bucket, path []string) error {
			c := b.Cursor()
			for k, v := c.First(); k != nil; k, v = c.Next() {
				childPath := append(append([]string(nil), path...), string(k))
				if child := b.Bucket(k); child != nil {
					buckets = append(buckets, append([]string(nil), childPath...))
					if err := walkBucket(child, childPath); err != nil {
						return err
					}
					continue
				}
				kvs = append(kvs, dbKV{
					path:  append([]string(nil), path...),
					key:   append([]byte(nil), k...),
					value: append([]byte(nil), v...),
				})
			}
			return nil
		}

		// tx.Cursor is a cursor over the root bucket.
		rc := tx.Cursor()
		for k, v := rc.First(); k != nil; k, v = rc.Next() {
			if b := tx.Bucket(k); b != nil {
				bp := []string{string(k)}
				buckets = append(buckets, append([]string(nil), bp...))
				if err := walkBucket(b, bp); err != nil {
					return err
				}
				continue
			}
			// Plain key/value stored directly in the root bucket (the
			// RestoreManifest empty-path target).
			kvs = append(kvs, dbKV{
				path:  nil,
				key:   append([]byte(nil), k...),
				value: append([]byte(nil), v...),
			})
		}
		return nil
	}))
	return kvs, buckets
}

// snapshotMap indexes collected KVs by an unambiguous path+key encoding.
func snapshotMap(kvs []dbKV) map[string]dbKV {
	m := make(map[string]dbKV, len(kvs))
	for _, kv := range kvs {
		m[canonicalKey(kv.path, kv.key)] = kv
	}
	return m
}

func canonicalKey(path []string, key []byte) string {
	var buf bytes.Buffer
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(path)))
	buf.Write(l[:])
	for _, p := range path {
		binary.BigEndian.PutUint32(l[:], uint32(len(p)))
		buf.Write(l[:])
		buf.WriteString(p)
	}
	binary.BigEndian.PutUint32(l[:], uint32(len(key)))
	buf.Write(l[:])
	buf.Write(key)
	return buf.String()
}

func newTestDB(t *testing.T, opts *bolt.Options) *bolt.DB {
	t.Helper()
	db, err := bolt.Open(filepath.Join(t.TempDir(), "restore.db"), 0o600, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// expectedFinalState applies the manifest the way sequential Put calls would:
// bucket frames register bucket paths; KV frames overwrite prior values.
func expectedFinalState(entries []manifestEntry) (map[string][]byte, map[string]struct{}) {
	vals := make(map[string][]byte)
	bucketSet := make(map[string]struct{})
	for _, e := range entries {
		// Register every path prefix as an existing bucket.
		for i := 1; i <= len(e.path); i++ {
			bucketSet[canonicalKey(e.path[:i], nil)] = struct{}{}
		}
		if e.bucketOnly {
			continue
		}
		vals[canonicalKey(e.path, e.key)] = append([]byte(nil), e.value...)
	}
	return vals, bucketSet
}

func assertSnapshotMatches(t *testing.T, db *bolt.DB, entries []manifestEntry) {
	t.Helper()
	kvs, buckets := collectSnapshot(t, db)
	wantVals, wantBuckets := expectedFinalState(entries)

	got := snapshotMap(kvs)
	require.Len(t, kvs, len(wantVals), "number of KV records differs")
	for ck, wantVal := range wantVals {
		gotKV, ok := got[ck]
		require.True(t, ok, "missing restored record %s", ck)
		require.Equal(t, wantVal, gotKV.value, "value mismatch for %s", ck)
	}
	for _, kv := range kvs {
		ck := canonicalKey(kv.path, kv.key)
		wantVal, ok := wantVals[ck]
		require.True(t, ok, "unexpected restored record %s", ck)
		require.Equal(t, wantVal, kv.value)
	}

	gotBuckets := make(map[string]struct{}, len(buckets))
	for _, p := range buckets {
		gotBuckets[canonicalKey(p, nil)] = struct{}{}
	}
	require.Len(t, gotBuckets, len(wantBuckets), "bucket set differs: got=%v want=%v", gotBuckets, wantBuckets)
	for b := range wantBuckets {
		_, ok := gotBuckets[b]
		require.True(t, ok, "missing bucket %s", b)
	}

	// bbolt iteration order is lexicographic within each bucket; verify the
	// collector itself saw sorted keys.
	byPath := make(map[string][][]byte)
	for _, kv := range kvs {
		pk := canonicalKey(kv.path, nil)
		byPath[pk] = append(byPath[pk], kv.key)
	}
	for _, keys := range byPath {
		for i := 1; i < len(keys); i++ {
			require.True(t, bytes.Compare(keys[i-1], keys[i]) < 0,
				"keys not in bbolt order: %q before %q", keys[i-1], keys[i])
		}
	}
}

func TestRestoreManifest_Fidelity(t *testing.T) {
	entries := []manifestEntry{
		bucketFrame("app"),
		bucketFrame("app", "users"),
		bucketFrame("empty"),
		bucketFrame("a", "b", "c"),

		kv([]string{"app"}, "name", "bbolt"),
		kv([]string{"app"}, "version", "1.5.0"),
		// Duplicate key: later frame must win, exactly like Put.
		kv([]string{"app"}, "name", "old-name"),
		kv([]string{"app"}, "name", "bbolt-restored"),

		kvBytes([]string{"app", "users"}, []byte("alice"), []byte{0x00, 0x01, 0x02, 0xff}),
		kvBytes([]string{"app", "users"}, []byte("bob"), []byte("")), // empty value is valid
		kv([]string{"app", "users"}, "carol", "engineer"),

		// Binary key and value, including NUL bytes.
		kvBytes([]string{"binary"}, []byte{0x00, 0x01, 0x02, 0x03}, bytes.Repeat([]byte{0x7f}, 64)),
		// A large value forces overflow pages.
		kvBytes([]string{"big"}, []byte("large"), bytes.Repeat([]byte{'x'}, 256*1024)),
		// A large key near (but under) MaxKeySize.
		kvBytes([]string{"big"}, bytes.Repeat([]byte{'k'}, 4096), []byte("key-4k")),
		// Deep nested bucket receives a record.
		kv([]string{"a", "b", "c"}, "leaf", "deep"),
		// Implicit parent buckets created by KV frames.
		kv([]string{"x", "y", "z"}, "k", "v"),
		// Plain key/value stored directly in the root bucket (empty path).
		kv(nil, "root-key", "root-value"),
		kvBytes(nil, []byte{0xff, 0x00, 0x01}, []byte("root-binary")),
	}

	db := newTestDB(t, nil)
	manifest := encodeManifestBytes(t, entries)

	// Tiny batches force many transaction boundaries and cross-batch
	// duplicate resolution.
	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 7,
		BatchMaxBytes:   4096,
	})
	require.NoError(t, err)
	require.Equal(t, int64(len(entries)), stats.Entries)
	require.Equal(t, int64(4), stats.BucketEntries) // explicit bucket frames
	require.Equal(t, int64(len(entries)-4), stats.KVEntries)
	require.Greater(t, stats.Batches, int64(1))

	assertSnapshotMatches(t, db, entries)

	// Consistency check with no writer active.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}))

	// Re-running the same manifest on the same DB is idempotent.
	stats2, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 7,
		BatchMaxBytes:   4096,
	})
	require.NoError(t, err)
	require.Equal(t, stats.Entries, stats2.Entries)
	assertSnapshotMatches(t, db, entries)

	// Durability across close/reopen. Capture the path before Close, because
	// DB.Close clears DB.Path().
	dbPath := db.Path()
	require.NoError(t, db.Close())
	db2, err := bolt.Open(dbPath, 0o600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	assertSnapshotMatches(t, db2, entries)
}

func TestRestoreManifest_OrderedFileStream(t *testing.T) {
	const n = 20_000
	const buckets = 4
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "manifest.bin")
	f, err := os.Create(manifestPath)
	require.NoError(t, err)
	mw := bolt.NewManifestWriter(f)
	require.NoError(t, mw.WriteHeader(n))

	type orderedKey struct {
		bucket int
		key    string
	}
	var want []orderedKey
	for i := 0; i < n; i++ {
		b := i % buckets
		key := fmt.Sprintf("%010d", i) // fixed width => manifest order == lexicographic
		require.NoError(t, mw.WriteRecord([]string{fmt.Sprintf("seq%d", b)}, []byte(key), []byte(fmt.Sprintf("v%09d", i))))
		want = append(want, orderedKey{b, key})
	}
	require.NoError(t, mw.Flush())
	require.NoError(t, f.Close())

	db := newTestDB(t, nil)
	mf, err := os.Open(manifestPath)
	require.NoError(t, err)
	defer mf.Close()

	stats, err := db.RestoreManifest(context.Background(), mf, &bolt.RestoreOptions{
		BatchMaxRecords: 1000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(n), stats.Entries)

	// Per-bucket key sequence must equal the manifest's ordered sequence.
	for b := 0; b < buckets; b++ {
		bname := []byte(fmt.Sprintf("seq%d", b))
		var gotKeys []string
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			bk := tx.Bucket(bname)
			require.NotNil(t, bk)
			return bk.ForEach(func(k, v []byte) error {
				gotKeys = append(gotKeys, string(k))
				require.Len(t, v, 10)
				return nil
			})
		}))
		var wantKeys []string
		for _, w := range want {
			if w.bucket == b {
				wantKeys = append(wantKeys, w.key)
			}
		}
		require.Equal(t, wantKeys, gotKeys, "bucket %d order/content mismatch", b)
	}
}

func TestRestoreManifest_Cancel(t *testing.T) {
	const n = 50_000
	var entries []manifestEntry
	for i := 0; i < n; i++ {
		entries = append(entries, kv([]string{"cancel"}, fmt.Sprintf("%08d", i), "v"))
	}
	manifest := encodeManifestBytes(t, entries)

	t.Run("cancel after three committed batches", func(t *testing.T) {
		db := newTestDB(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		var cancelled atomic.Bool
		stats, err := db.RestoreManifest(ctx, bytes.NewReader(manifest), &bolt.RestoreOptions{
			BatchMaxRecords: 1000,
			OnProgress: func(s bolt.RestoreStats) {
				if s.Batches == 3 {
					cancelled.Store(true)
					cancel()
				}
			},
		})
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got %v", err)
		require.True(t, cancelled.Load())
		require.Equal(t, int64(3), stats.Batches)
		require.Equal(t, int64(3000), stats.Entries)

		// Exactly the first three complete batches are visible; the fourth
		// batch was rolled back and left no partial records.
		var count int
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("cancel"))
			require.NotNil(t, b)
			return b.ForEach(func(k, v []byte) error { count++; return nil })
		}))
		require.Equal(t, 3000, count)

		// Retry the whole manifest with a live context: idempotent success.
		stats, err = db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
			BatchMaxRecords: 1000,
		})
		require.NoError(t, err)
		require.Equal(t, int64(n), stats.Entries)
		assertSnapshotMatches(t, db, entries)
	})

	t.Run("already cancelled context", func(t *testing.T) {
		db := newTestDB(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		stats, err := db.RestoreManifest(ctx, bytes.NewReader(manifest), nil)
		require.ErrorIs(t, err, context.Canceled)
		require.NotNil(t, stats)
		require.Equal(t, int64(0), stats.Entries)
		var count int
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			if b := tx.Bucket([]byte("cancel")); b != nil {
				return b.ForEach(func(k, v []byte) error { count++; return nil })
			}
			return nil
		}))
		require.Equal(t, 0, count)
	})
}

// chunkedManifestBuilder encodes a header plus independently buffered frames so
// tests can truncate at exact frame boundaries or mid-frame.
type chunkedManifest struct {
	header []byte
	frames [][]byte
}

func buildChunkedManifest(t *testing.T, entries []manifestEntry) *chunkedManifest {
	t.Helper()
	cm := &chunkedManifest{}
	var hb bytes.Buffer
	hw := bolt.NewManifestWriter(&hb)
	require.NoError(t, hw.WriteHeader(uint64(len(entries))))
	require.NoError(t, hw.Flush())
	cm.header = hb.Bytes()
	for _, e := range entries {
		var fb bytes.Buffer
		fw := bolt.NewManifestWriter(&fb)
		if e.bucketOnly {
			require.NoError(t, fw.WriteBucket(e.path))
		} else {
			require.NoError(t, fw.WriteRecord(e.path, e.key, e.value))
		}
		require.NoError(t, fw.Flush())
		cm.frames = append(cm.frames, fb.Bytes())
	}
	return cm
}

func (cm *chunkedManifest) bytesBeforeFrame(frameIdx int) []byte {
	var out bytes.Buffer
	out.Write(cm.header)
	for i := 0; i < frameIdx && i < len(cm.frames); i++ {
		out.Write(cm.frames[i])
	}
	return out.Bytes()
}

func TestRestoreManifest_Truncated(t *testing.T) {
	const n = 2000
	var entries []manifestEntry
	for i := 0; i < n; i++ {
		entries = append(entries, kv([]string{"trunc"}, fmt.Sprintf("k%06d", i), "v"))
	}
	cm := buildChunkedManifest(t, entries)

	t.Run("tail cut mid final frame", func(t *testing.T) {
		db := newTestDB(t, nil)
		full := cm.bytesBeforeFrame(n) // header + all n complete frames
		// Drop the last 3 bytes of the final frame.
		truncated := full[:len(full)-3]
		stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(truncated), &bolt.RestoreOptions{
			BatchMaxRecords: 500,
		})
		require.Error(t, err)
		require.ErrorIs(t, err, bolt.ErrRestoreManifestTruncated)
		// Frames 1..1500 formed committed batches 1..3; frames 1501..1999 were
		// sitting in the uncommitted trailing batch when frame 2000 broke.
		require.Equal(t, int64(1500), stats.Entries)
		var count int
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("trunc")).ForEach(func(k, v []byte) error { count++; return nil })
		}))
		require.Equal(t, 1500, count)
	})

	t.Run("cut mid frame 751 leaves trailing partial batch uncommitted", func(t *testing.T) {
		db := newTestDB(t, nil)
		// Header + complete frames 0..749 (records 1..750), plus half of
		// frame index 750 (record 751).
		data := cm.bytesBeforeFrame(750)
		partial := cm.frames[750]
		data = append(data, partial[:len(partial)/2]...)
		stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(data), &bolt.RestoreOptions{
			BatchMaxRecords: 500,
		})
		require.Error(t, err)
		require.ErrorIs(t, err, bolt.ErrRestoreManifestTruncated)
		// Only batch 1 (records 1..500) committed; records 501..750 were in
		// the next not-yet-flushed batch.
		require.Equal(t, int64(500), stats.Entries)
		var count int
		require.NoError(t, db.View(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("trunc")).ForEach(func(k, v []byte) error { count++; return nil })
		}))
		require.Equal(t, 500, count)
	})

	t.Run("header truncated", func(t *testing.T) {
		db := newTestDB(t, nil)
		_, err := db.RestoreManifest(context.Background(), bytes.NewReader(cm.header[:10]), nil)
		require.Error(t, err)
		require.ErrorIs(t, err, bolt.ErrRestoreManifestTruncated)
	})

	t.Run("bad magic and version", func(t *testing.T) {
		db := newTestDB(t, nil)
		bad := encodeManifestBytes(t, entries[:10])
		bad[0] = 'X'
		_, err := db.RestoreManifest(context.Background(), bytes.NewReader(bad), nil)
		require.ErrorIs(t, err, bolt.ErrRestoreManifestFormat)

		var hdr [24]byte
		copy(hdr[:8], bolt.RestoreManifestMagic)
		hdr[8] = 0
		hdr[9] = 99 // version 99
		_, err = db.RestoreManifest(context.Background(), bytes.NewReader(hdr[:]), nil)
		require.ErrorIs(t, err, bolt.ErrRestoreManifestFormat)
	})

	t.Run("failing reader propagates io error", func(t *testing.T) {
		db := newTestDB(t, nil)
		manifest := encodeManifestBytes(t, entries[:1000])
		sentinel := errors.New("simulated read failure")
		r := &failReader{data: manifest, budget: 8192, err: sentinel}
		stats, err := db.RestoreManifest(context.Background(), r, &bolt.RestoreOptions{
			BatchMaxRecords: 100,
		})
		require.ErrorIs(t, err, sentinel)
		require.NotNil(t, stats)
	})
}

type failReader struct {
	data   []byte
	off    int
	budget int
	err    error
}

// Read returns at most budget bytes in total and then fails with err on the
// next read, so the failure is deterministic regardless of bufio read sizes.
func (r *failReader) Read(p []byte) (int, error) {
	if r.budget <= 0 {
		return 0, r.err
	}
	remaining := len(r.data) - r.off
	if remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if n > r.budget {
		n = r.budget
	}
	if n > remaining {
		n = remaining
	}
	got := copy(p[:n], r.data[r.off:r.off+n])
	r.off += got
	r.budget -= got
	return got, nil
}

func TestRestoreManifest_ConcurrentReads(t *testing.T) {
	const n = 300_000
	const buckets = 8
	var entries []manifestEntry
	for i := 0; i < n; i++ {
		b := i % buckets
		entries = append(entries, kvBytes(
			[]string{fmt.Sprintf("conc%d", b)},
			[]byte(fmt.Sprintf("k%09d", i)),
			makeValue(i, 64),
		))
	}
	manifest := encodeManifestBytes(t, entries)

	db := newTestDB(t, nil)
	var readers sync.WaitGroup
	var readErrs atomic.Int64
	var scans atomic.Int64
	stop := make(chan struct{})

	for g := 0; g < 8; g++ {
		readers.Add(1)
		go func(id int) {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := db.View(func(tx *bolt.Tx) error {
					var total int
					for b := 0; b < buckets; b++ {
						bk := tx.Bucket([]byte(fmt.Sprintf("conc%d", b)))
						if bk == nil {
							continue
						}
						err := bk.ForEach(func(k, v []byte) error {
							total++
							if len(v) != 64 {
								return fmt.Errorf("bad value length %d for %q", len(v), k)
							}
							return nil
						})
						if err != nil {
							return err
						}
					}
					scans.Add(1)
					_ = total
					return nil
				})
				if err != nil {
					readErrs.Add(1)
					t.Errorf("concurrent reader %d: %v", id, err)
					return
				}
			}
		}(g)
	}

	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 20_000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(n), stats.Entries)
	close(stop)
	readers.Wait()
	require.Equal(t, int64(0), readErrs.Load(), "concurrent readers observed errors")
	require.Greater(t, scans.Load(), int64(0), "readers never scanned")

	assertSnapshotMatches(t, db, entries)
}

func TestRestoreManifest_NoSpaceAndRetry(t *testing.T) {
	// ~272 bytes/record -> roughly 27 MiB of logical data, so an 8 MiB cap
	// allows one dense batch (~2 MiB payload) to commit and rejects a later
	// batch during page allocation.
	const n = 100_000
	var entries []manifestEntry
	for i := 0; i < n; i++ {
		entries = append(entries, kvBytes(
			[]string{"space"},
			[]byte(fmt.Sprintf("key-%012d", i)),
			bytes.Repeat([]byte{byte(i)}, 256),
		))
	}
	manifest := encodeManifestBytes(t, entries)

	// A small file cap forces bbolt's MaxSize guard to reject a later batch.
	db := newTestDB(t, &bolt.Options{MaxSize: 8 << 20})

	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 100_000, // byte cap is the binding limit
		BatchMaxBytes:   2 << 20,
	})
	require.Error(t, err)
	require.ErrorIs(t, err, berrors.ErrMaxSizeReached, "expected ErrMaxSizeReached, got %v", err)
	require.NotNil(t, stats)
	t.Logf("space failure: committed batches=%d entries=%d", stats.Batches, stats.Entries)
	require.Greater(t, stats.Batches, int64(0), "at least one batch should have committed")
	require.Equal(t, stats.Entries, stats.KVEntries)

	// The database must still pass consistency checks after the failed commit.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}))

	// Only the committed prefix is visible, and it matches the manifest.
	var count int
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("space")).ForEach(func(k, v []byte) error { count++; return nil })
	}))
	require.Equal(t, int(stats.Entries), count)

	// Operator frees/raises the limit and retries the same manifest. The
	// restore is idempotent: committed prefix Puts are overwritten identically.
	db.MaxSize = 0
	stats2, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 4000,
		BatchMaxBytes:   4 << 20,
	})
	require.NoError(t, err)
	require.Equal(t, int64(n), stats2.Entries)
	assertSnapshotMatches(t, db, entries)

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}))
}

func TestRestoreManifest_OptionsAndClosedDB(t *testing.T) {
	db := newTestDB(t, nil)

	_, err := db.RestoreManifest(context.Background(), bytes.NewReader(nil), &bolt.RestoreOptions{FillPercent: 2})
	require.ErrorIs(t, err, bolt.ErrRestoreOption)

	_, err = db.RestoreManifest(context.Background(), nil, nil)
	require.ErrorIs(t, err, bolt.ErrRestoreOption)

	require.NoError(t, db.Close())
	oneFrame := encodeManifestBytes(t, []manifestEntry{kv([]string{"x"}, "k", "v")})
	_, err = db.RestoreManifest(context.Background(), bytes.NewReader(oneFrame), nil)
	require.ErrorIs(t, err, bolt.ErrDatabaseNotOpen)

	var nilDB *bolt.DB
	_, err = nilDB.RestoreManifest(context.Background(), bytes.NewReader(nil), nil)
	require.ErrorIs(t, err, bolt.ErrDatabaseNotOpen)
}

func TestRestoreManifest_ProgressCallback(t *testing.T) {
	const n = 5000
	var entries []manifestEntry
	for i := 0; i < n; i++ {
		entries = append(entries, kv([]string{"prog"}, fmt.Sprintf("k%05d", i), "v"))
	}
	manifest := encodeManifestBytes(t, entries)
	db := newTestDB(t, nil)

	var callbacks atomic.Int64
	var last bolt.RestoreStats
	var mu sync.Mutex
	stats, err := db.RestoreManifest(context.Background(), bytes.NewReader(manifest), &bolt.RestoreOptions{
		BatchMaxRecords: 500,
		OnProgress: func(s bolt.RestoreStats) {
			callbacks.Add(1)
			mu.Lock()
			last = s
			mu.Unlock()
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(n/500), callbacks.Load())
	mu.Lock()
	require.Equal(t, *stats, last)
	mu.Unlock()
}

// makeValue builds a deterministic value of the requested size.
func makeValue(i int, size int) []byte {
	v := make([]byte, size)
	for j := range v {
		v[j] = byte(i>>uint((j%8)*8)) ^ byte(j*13+7)
	}
	return v
}

// TestRestoreManifest_Scale5M is the acceptance-scale verification. It is
// skipped unless BBOLT_RESTORE_SCALE=1 is set, because it writes ~640 MiB of
// manifest and ~720 MiB of database and asserts the 10s / 128MiB budgets.
func TestRestoreManifest_Scale5M(t *testing.T) {
	if os.Getenv("BBOLT_RESTORE_SCALE") == "" {
		t.Skip("set BBOLT_RESTORE_SCALE=1 to run the 5M/640MiB acceptance scale test")
	}

	const n = 5_000_000
	const keyLen = 16
	const valLen = 112 // 128 bytes of KV payload per record; framing brings the manifest near 640 MiB

	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "manifest.bin")
	mf, err := os.Create(manifestPath)
	require.NoError(t, err)
	mw := bolt.NewManifestWriter(mf)
	require.NoError(t, mw.WriteHeader(n))

	t.Logf("generating %d records ...", n)
	for i := uint64(1); i <= n; i++ {
		key := make([]byte, keyLen)
		copy(key[:8], "scalekey")
		binary.BigEndian.PutUint64(key[8:], i)
		val := make([]byte, valLen)
		binary.BigEndian.PutUint64(val[:8], i)
		for j := 8; j < valLen; j++ {
			val[j] = byte(i>>uint((j%8)*8)) ^ byte(j*7+1)
		}
		require.NoError(t, mw.WriteRecord([]string{"scale"}, key, val))
	}
	require.NoError(t, mw.Flush())
	require.NoError(t, mf.Close())

	manifestInfo, err := os.Stat(manifestPath)
	require.NoError(t, err)
	t.Logf("manifest size: %.1f MiB", float64(manifestInfo.Size())/1024/1024)

	dbPath := filepath.Join(dir, "scale.db")
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	defer db.Close()

	stopSampler := make(chan struct{})
	var maxHeap atomic.Uint64
	go func() {
		var ms runtime.MemStats
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampler:
				return
			case <-ticker.C:
				runtime.ReadMemStats(&ms)
				for {
					old := maxHeap.Load()
					if ms.HeapAlloc <= old || maxHeap.CompareAndSwap(old, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	start := time.Now()
	rf, err := os.Open(manifestPath)
	require.NoError(t, err)
	stats, err := db.RestoreManifest(context.Background(), rf, nil)
	restoreDur := time.Since(start)
	_ = rf.Close()
	close(stopSampler)
	require.NoError(t, err)
	require.Equal(t, int64(n), stats.Entries)

	heapPeakMiB := float64(maxHeap.Load()) / 1024 / 1024
	t.Logf("restore: %s (%.0f rec/s); heap peak ~%.1f MiB; batches=%d",
		restoreDur, float64(n)/restoreDur.Seconds(), heapPeakMiB, stats.Batches)

	require.Less(t, restoreDur, 10*time.Second, "restore exceeded 10s budget")
	require.Less(t, maxHeap.Load(), uint64(128<<20), "peak heap exceeded 128 MiB")

	// Full verification: count and per-record checksum.
	var count int64
	var checksum uint64
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("scale"))
		require.NotNil(t, b)
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			count++
			checksum += uint64(len(k)) + uint64(len(v))
			if len(k) != keyLen || len(v) != valLen {
				return fmt.Errorf("unexpected record sizes k=%d v=%d", len(k), len(v))
			}
			// Key encodes the 1-based index in big endian at bytes [8:16].
			idx := binary.BigEndian.Uint64(k[8:])
			if idx < 1 || idx > n {
				return fmt.Errorf("bad key index %d", idx)
			}
			if binary.BigEndian.Uint64(v[:8]) != idx {
				return fmt.Errorf("value index mismatch at %d", idx)
			}
		}
		return nil
	}))
	require.Equal(t, int64(n), count)
	require.Equal(t, uint64(n*(keyLen+valLen)), checksum)

	dbInfo, err := os.Stat(dbPath)
	require.NoError(t, err)
	t.Logf("db size: %.1f MiB", float64(dbInfo.Size())/1024/1024)
}
