package bbolt_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/btesting"
)

// cpBucketState is a recursive, value-copying snapshot of one bucket used to
// assert that a checkpoint reproduces the exact logical view.
type cpBucketState struct {
	Sequence uint64
	KV       map[string][]byte
	Buckets  map[string]*cpBucketState
}

func cpDumpBucket(tb testing.TB, b *bolt.Bucket) *cpBucketState {
	tb.Helper()
	st := &cpBucketState{
		Sequence: b.Sequence(),
		KV:       make(map[string][]byte),
		Buckets:  make(map[string]*cpBucketState),
	}
	require.NoError(tb, b.ForEach(func(k, v []byte) error {
		key := string(k)
		// A nested bucket entry has a nil/empty value and is discovered via
		// Bucket(); ordinary keys (including zero-length values) fall into KV.
		if child := b.Bucket(k); child != nil {
			st.Buckets[key] = cpDumpBucket(tb, child)
		} else {
			st.KV[key] = append([]byte(nil), v...)
		}
		return nil
	}))
	return st
}

// cpDumpDB dumps every top-level bucket recursively.
func cpDumpDB(tb testing.TB, db *bolt.DB) map[string]*cpBucketState {
	tb.Helper()
	out := make(map[string]*cpBucketState)
	require.NoError(tb, db.View(func(tx *bolt.Tx) error {
		c := tx.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			b := tx.Bucket(k)
			require.NotNil(tb, b, "top-level key %q is not a bucket", k)
			out[string(k)] = cpDumpBucket(tb, b)
		}
		return nil
	}))
	return out
}

// cpSeedRichData writes the semantic dataset that the acceptance criteria
// care about: ordinary keys, oversized (overflow-page) values, nested and
// empty buckets, bucket sequences and deleted keys/buckets.
func cpSeedRichData(tb testing.TB, db *bolt.DB) {
	tb.Helper()
	err := db.Update(func(tx *bolt.Tx) error {
		main, err := tx.CreateBucket([]byte("main"))
		if err != nil {
			return err
		}
		main.FillPercent = 1.0

		// Sequence state: SetSequence(777) followed by one NextSequence()
		// leaves the persisted sequence at 778.
		if err := main.SetSequence(777); err != nil {
			return err
		}
		seq, err := main.NextSequence()
		if err != nil {
			return err
		}
		if seq != 778 {
			return fmt.Errorf("unexpected NextSequence result %d", seq)
		}

		for i := 0; i < 200; i++ {
			key := []byte(fmt.Sprintf("k-%04d", i))
			val := []byte(fmt.Sprintf("value-%04d-%s", i, strings.Repeat("x", i%97)))
			if err := main.Put(key, val); err != nil {
				return err
			}
		}

		// A 256 KiB value forces overflow pages.
		if err := main.Put([]byte("big-value"), bytes.Repeat([]byte("B"), 256*1024)); err != nil {
			return err
		}

		// Keys inserted and then deleted must remain absent.
		for i := 0; i < 10; i++ {
			if err := main.Put([]byte(fmt.Sprintf("del-%02d", i)), []byte("gone")); err != nil {
				return err
			}
		}
		for i := 0; i < 10; i++ {
			if err := main.Delete([]byte(fmt.Sprintf("del-%02d", i))); err != nil {
				return err
			}
		}

		// Nested bucket with its own sequence and keys.
		nested, err := main.CreateBucket([]byte("nested"))
		if err != nil {
			return err
		}
		if err := nested.SetSequence(42); err != nil {
			return err
		}
		for i := 0; i < 50; i++ {
			if err := nested.Put([]byte(fmt.Sprintf("n-%03d", i)), []byte(fmt.Sprintf("nv-%d", i))); err != nil {
				return err
			}
		}

		// An empty bucket must be reproduced as an empty bucket.
		if _, err := tx.CreateBucket([]byte("empty")); err != nil {
			return err
		}

		// A bucket that is deleted entirely must not reappear.
		doomed, err := tx.CreateBucket([]byte("doomed"))
		if err != nil {
			return err
		}
		for i := 0; i < 20; i++ {
			if err := doomed.Put([]byte(fmt.Sprintf("d-%d", i)), []byte("x")); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket([]byte("doomed")); err != nil {
			return err
		}

		alpha, err := tx.CreateBucket([]byte("alpha"))
		if err != nil {
			return err
		}
		for i := 0; i < 30; i++ {
			if err := alpha.Put([]byte(fmt.Sprintf("a-%02d", i)), []byte(fmt.Sprintf("av-%d", i))); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(tb, err)
}

// cpSeedFiller adds a dense "filler" bucket of approximately approxBytes so
// that an export has many chunks and a concurrent writer can overlap the
// copy without triggering an mmap remap (the mapping is already much larger
// than the small write).
func cpSeedFiller(tb testing.TB, db *bolt.DB, approxBytes int64) {
	tb.Helper()
	const valSize = 4096
	const keysPerTx = 2000
	var written int64
	i := 0
	for written < approxBytes {
		err := db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("filler"))
			if err != nil {
				return err
			}
			b.FillPercent = 1.0
			for j := 0; j < keysPerTx; j++ {
				key := []byte(fmt.Sprintf("f-%08d", i))
				v := make([]byte, valSize)
				for k := 8; k < valSize; k++ {
					v[k] = byte(k ^ i)
				}
				if err := b.Put(key, v); err != nil {
					return err
				}
				i++
			}
			return nil
		})
		require.NoError(tb, err)
		written += int64(keysPerTx) * valSize
	}
}

func cpCopyFile(tb testing.TB, src, dst string) {
	tb.Helper()
	in, err := os.Open(src)
	require.NoError(tb, err)
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	require.NoError(tb, err)
	_, err = io.Copy(out, in)
	require.NoError(tb, err)
	require.NoError(tb, out.Close())
}

func cpCheckCheckpoint(tb testing.TB, path string) {
	tb.Helper()
	cpDB, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(tb, err)
	defer cpDB.Close()
	require.NoError(tb, cpDB.View(func(tx *bolt.Tx) error {
		ch := tx.Check()
		var errs []error
		for e := range ch {
			errs = append(errs, e)
		}
		return errors.Join(errs...)
	}))
}

// cpVerify fails the test if the checkpoint bundle at path does not verify.
func cpVerify(tb testing.TB, path string) *bolt.CheckpointInfo {
	tb.Helper()
	info, err := bolt.VerifyCheckpoint(context.Background(), path)
	require.NoError(tb, err)
	return info
}

// TestExportCheckpoint_RoundTrip covers acceptance criterion 1 for a static
// snapshot: the exported file reopens read-only and reproduces every
// key/value, nested and empty bucket, sequence and deletion exactly, its
// digest verifies independently, and Tx.Check passes.
func TestExportCheckpoint_RoundTrip(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
	cpSeedRichData(t, db.DB)
	want := cpDumpDB(t, db.DB)

	dir := t.TempDir()
	target := filepath.Join(dir, "checkpoint.db")

	start := time.Now()
	info, err := db.ExportCheckpoint(context.Background(), target, nil)
	require.NoError(t, err)
	t.Logf("exported %d bytes in %s (txid=%d pageSize=%d)", info.Size, time.Since(start), info.TxID, info.PageSize)

	require.Equal(t, target, info.Path)
	require.Equal(t, target+bolt.CheckpointManifestSuffix, info.ManifestPath)
	require.Equal(t, bolt.CheckpointManifestMagic, info.Magic)
	require.Equal(t, bolt.CheckpointManifestVersionV1, info.Version)
	require.Equal(t, bolt.CheckpointDigestSHA256, info.DigestAlgorithm)
	require.Len(t, info.Digest, sha256.Size*2)
	require.Equal(t, db.Path(), info.SourcePath)
	require.False(t, info.CreatedAt.IsZero())

	imgFI, err := os.Stat(target)
	require.NoError(t, err)
	require.True(t, imgFI.Mode().IsRegular())
	require.Equal(t, os.FileMode(0o600), imgFI.Mode().Perm())
	manFI, err := os.Stat(info.ManifestPath)
	require.NoError(t, err)
	require.True(t, manFI.Mode().IsRegular())
	require.Equal(t, info.Size, imgFI.Size())

	// Independently recompute the SHA-256 over the published image.
	h := sha256.New()
	f, err := os.Open(target)
	require.NoError(t, err)
	_, err = io.CopyBuffer(h, f, make([]byte, 1<<20))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Equal(t, hex.EncodeToString(h.Sum(nil)), info.Digest)

	verified, err := bolt.VerifyCheckpoint(context.Background(), target)
	require.NoError(t, err)
	require.Equal(t, info.Digest, verified.Digest)
	require.Equal(t, info.TxID, verified.TxID)

	// Reopen the checkpoint read-only and compare the full recursive view.
	cpDB, err := bolt.Open(target, 0600, &bolt.Options{ReadOnly: true, PageSize: 4096})
	require.NoError(t, err)
	got := cpDumpDB(t, cpDB)
	require.True(t, reflect.DeepEqual(want, got), "checkpoint view does not match the export-time snapshot")
	require.NoError(t, cpDB.Close())

	// The checkpoint must pass bbolt's own consistency checker.
	cpCheckCheckpoint(t, target)

	// The source database remains usable after the export.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("post-export"))
		if err != nil {
			return err
		}
		return b.Put([]byte("ok"), []byte("yes"))
	}))
}

// TestExportCheckpoint_EmptyDatabase ensures an empty (just initialized)
// database exports and reopens correctly.
func TestExportCheckpoint_EmptyDatabase(t *testing.T) {
	db := btesting.MustCreateDB(t)
	target := filepath.Join(t.TempDir(), "empty.db")

	info, err := db.ExportCheckpoint(context.Background(), target, &bolt.CheckpointOptions{BufferSize: 4096})
	require.NoError(t, err)
	require.GreaterOrEqual(t, info.Size, int64(info.PageSize)*2)

	cpVerify(t, target)

	cpDB, err := bolt.Open(target, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, cpDB.View(func(tx *bolt.Tx) error {
		c := tx.Cursor()
		k, _ := c.First()
		require.Nil(t, k, "empty checkpoint must have no top-level buckets")
		return nil
	}))
	require.NoError(t, cpDB.Close())
	cpCheckCheckpoint(t, target)
}

// TestExportCheckpoint_ConcurrentWritesAreNotIncluded proves criterion 1's
// snapshot isolation under a continuously writing source: a writer commits
// while the export stream is in flight (the progress callback holds the
// exporter at the first chunk until the write commits), and the checkpoint
// must contain exactly the pre-write view while the source contains the new
// writes.
func TestExportCheckpoint_ConcurrentWritesAreNotIncluded(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
	cpSeedRichData(t, db.DB)
	cpSeedFiller(t, db.DB, 8<<20) // ~8 MiB headroom so the small write does not remap
	want := cpDumpDB(t, db.DB)

	firstChunk := make(chan struct{})
	writerDone := make(chan struct{})
	writerErr := make(chan error, 1)
	var once sync.Once

	go func() {
		<-firstChunk
		err := db.Update(func(tx *bolt.Tx) error {
			if _, err := tx.CreateBucket([]byte("late-bucket")); err != nil {
				return err
			}
			main := tx.Bucket([]byte("main"))
			if main == nil {
				return errors.New("main bucket missing in source")
			}
			if err := main.Put([]byte("late-key"), []byte("late-value")); err != nil {
				return err
			}
			return main.SetSequence(999999)
		})
		writerErr <- err
		close(writerDone)
	}()

	target := filepath.Join(t.TempDir(), "concurrent.db")
	info, err := db.ExportCheckpoint(context.Background(), target, &bolt.CheckpointOptions{
		BufferSize: 4096, // tiny chunks => many progress points and a wide overlap window
		OnProgress: func(p bolt.CheckpointProgress) {
			once.Do(func() { close(firstChunk) })
			// Block the streaming loop until the concurrent writer has
			// committed. The export holds only a read transaction, so the
			// writer is not blocked by the exporter; the filler keeps the
			// mmap large enough that the commit needs no remap lock.
			<-writerDone
		},
	})
	require.NoError(t, err)
	require.NoError(t, <-writerErr)

	// The checkpoint is the snapshot taken before the late commit.
	cpVerify(t, target)
	cpDB, err := bolt.Open(target, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	got := cpDumpDB(t, cpDB)
	require.True(t, reflect.DeepEqual(want, got), "checkpoint mixed in concurrent later writes")
	require.NoError(t, cpDB.Close())
	cpCheckCheckpoint(t, target)

	// Explicit assertions on the late mutations via a fresh read-only handle.
	cpDB, err = bolt.Open(target, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, cpDB.View(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket([]byte("late-bucket")))
		main := tx.Bucket([]byte("main"))
		require.NotNil(t, main)
		require.Nil(t, main.Get([]byte("late-key")))
		require.Equal(t, uint64(778), main.Sequence(), "snapshot sequence must be 778, not the later 999999")
		require.Nil(t, main.Get([]byte("del-00")), "deleted key must stay deleted in the snapshot")
		require.NotNil(t, main.Bucket([]byte("nested")))
		return nil
	}))
	require.NoError(t, cpDB.Close())

	// The source database did receive and persist the concurrent writes.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		require.NotNil(t, tx.Bucket([]byte("late-bucket")))
		main := tx.Bucket([]byte("main"))
		require.NotNil(t, main)
		require.Equal(t, []byte("late-value"), main.Get([]byte("late-key")))
		require.Equal(t, uint64(999999), main.Sequence())
		return nil
	}))

	_ = info
}

// TestExportCheckpoint_Cancel covers graceful cancellation: canceling the
// context mid-stream aborts the export, classifies the error, removes every
// temporary artifact, leaves no target/manifest, and allows a clean retry.
func TestExportCheckpoint_Cancel(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
	cpSeedRichData(t, db.DB)
	cpSeedFiller(t, db.DB, 2<<20)

	dir := t.TempDir()
	target := filepath.Join(dir, "cancel.db")

	t.Run("pre-canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := db.ExportCheckpoint(ctx, target, nil)
		require.ErrorIs(t, err, bolt.ErrCheckpointCanceled)
		require.ErrorIs(t, err, context.Canceled)
		cpAssertNoCheckpointArtifacts(t, dir, filepath.Base(target))
	})

	t.Run("cancel mid-stream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var callbacks int32
		_, err := db.ExportCheckpoint(ctx, target, &bolt.CheckpointOptions{
			BufferSize: 4096,
			OnProgress: func(p bolt.CheckpointProgress) {
				if atomic.AddInt32(&callbacks, 1) == 50 {
					cancel()
				}
			},
		})
		require.ErrorIs(t, err, bolt.ErrCheckpointCanceled)
		require.ErrorIs(t, err, context.Canceled)
		cpAssertNoCheckpointArtifacts(t, dir, filepath.Base(target))

		// The source is still writable after the canceled export.
		require.NoError(t, db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("after-cancel"))
			if err != nil {
				return err
			}
			return b.Put([]byte("k"), []byte("v"))
		}))

		// A retry with a fresh context succeeds at the same path.
		want := cpDumpDB(t, db.DB)
		info, err := db.ExportCheckpoint(context.Background(), target, &bolt.CheckpointOptions{BufferSize: 4096})
		require.NoError(t, err)
		cpVerify(t, target)
		cpDB, err := bolt.Open(target, 0600, &bolt.Options{ReadOnly: true})
		require.NoError(t, err)
		got := cpDumpDB(t, cpDB)
		require.True(t, reflect.DeepEqual(want, got))
		require.NoError(t, cpDB.Close())
		_ = info
	})
}

// TestExportCheckpoint_TargetExists verifies the no-overwrite boundary for
// the image path, the manifest path and an existing directory.
func TestExportCheckpoint_TargetExists(t *testing.T) {
	db := btesting.MustCreateDB(t)
	cpSeedRichData(t, db.DB)
	dir := t.TempDir()

	target := filepath.Join(dir, "exists.db")
	info, err := db.ExportCheckpoint(context.Background(), target, nil)
	require.NoError(t, err)
	imageBefore, err := os.ReadFile(target)
	require.NoError(t, err)
	manifestBefore, err := os.ReadFile(info.ManifestPath)
	require.NoError(t, err)

	// Re-export to the same image path must fail with ErrCheckpointExists
	// and must not touch the published files.
	_, err = db.ExportCheckpoint(context.Background(), target, nil)
	require.ErrorIs(t, err, bolt.ErrCheckpointExists)
	imageAfter, err := os.ReadFile(target)
	require.NoError(t, err)
	require.True(t, bytes.Equal(imageBefore, imageAfter))
	manifestAfter, err := os.ReadFile(info.ManifestPath)
	require.NoError(t, err)
	require.True(t, bytes.Equal(manifestBefore, manifestAfter))

	// An existing manifest without its image still blocks the path.
	manifestOnly := filepath.Join(dir, "manifest-only.db")
	info2, err := db.ExportCheckpoint(context.Background(), manifestOnly, nil)
	require.NoError(t, err)
	require.NoError(t, os.Remove(manifestOnly))
	_, err = db.ExportCheckpoint(context.Background(), manifestOnly, nil)
	require.ErrorIs(t, err, bolt.ErrCheckpointExists)
	// The orphan manifest from the first export of info2 is still there.
	_, err = os.Stat(info2.ManifestPath)
	require.NoError(t, err)

	// An existing directory at the target is an existing target.
	dirTarget := filepath.Join(dir, "a-directory")
	require.NoError(t, os.Mkdir(dirTarget, 0o755))
	_, err = db.ExportCheckpoint(context.Background(), dirTarget, nil)
	require.ErrorIs(t, err, bolt.ErrCheckpointExists)

	// Invalid options are reported before any file is created.
	_, err = db.ExportCheckpoint(context.Background(), filepath.Join(dir, "bad-opt.db"), &bolt.CheckpointOptions{BufferSize: -1})
	require.ErrorIs(t, err, bolt.ErrCheckpointOption)
	_, err = os.Stat(filepath.Join(dir, "bad-opt.db"))
	require.True(t, os.IsNotExist(err))

	// Nil DB and empty target are rejected.
	var nilDB *bolt.DB
	_, err = nilDB.ExportCheckpoint(context.Background(), filepath.Join(dir, "nil.db"), nil)
	require.ErrorIs(t, err, bolt.ErrDatabaseNotOpen)
	_, err = db.ExportCheckpoint(context.Background(), "", nil)
	require.ErrorIs(t, err, bolt.ErrCheckpointOption)
}

// TestVerifyCheckpoint_Corruption covers the digest-corruption acceptance
// row: tampered image bytes, a tampered digest record, a truncated manifest
// and missing bundle members are all rejected, and a corrupted bundle is
// never reported as a valid checkpoint.
func TestVerifyCheckpoint_Corruption(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
	cpSeedRichData(t, db.DB)
	dir := t.TempDir()
	target := filepath.Join(dir, "cp.db")
	info, err := db.ExportCheckpoint(context.Background(), target, nil)
	require.NoError(t, err)

	newBundle := func(t *testing.T, name string) (string, string) {
		t.Helper()
		bDir := t.TempDir()
		dst := filepath.Join(bDir, name)
		cpCopyFile(t, target, dst)
		cpCopyFile(t, info.ManifestPath, dst+bolt.CheckpointManifestSuffix)
		return dst, dst + bolt.CheckpointManifestSuffix
	}

	t.Run("tampered image byte", func(t *testing.T) {
		dst, _ := newBundle(t, "bad-image.db")
		f, err := os.OpenFile(dst, os.O_RDWR, 0)
		require.NoError(t, err)
		off := int64(info.PageSize*3 + 7)
		b := []byte{0}
		_, err = f.ReadAt(b, off)
		require.NoError(t, err)
		b[0] ^= 0xff
		_, err = f.WriteAt(b, off)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		_, err = bolt.VerifyCheckpoint(context.Background(), dst)
		require.ErrorIs(t, err, bolt.ErrCheckpointDigest)
	})

	t.Run("tampered digest record", func(t *testing.T) {
		_, manifest := newBundle(t, "bad-digest.db")
		raw, err := os.ReadFile(manifest)
		require.NoError(t, err)
		var m map[string]any
		require.NoError(t, json.Unmarshal(raw, &m))
		m["digest"] = strings.Repeat("00", sha256.Size)
		out, err := json.MarshalIndent(m, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(manifest, out, 0o600))

		imagePath := strings.TrimSuffix(manifest, bolt.CheckpointManifestSuffix)
		_, err = bolt.VerifyCheckpoint(context.Background(), imagePath)
		require.ErrorIs(t, err, bolt.ErrCheckpointDigest)
	})

	t.Run("truncated manifest", func(t *testing.T) {
		_, manifest := newBundle(t, "trunc.db")
		raw, err := os.ReadFile(manifest)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(manifest, raw[:len(raw)/2], 0o600))
		_, err = bolt.VerifyCheckpoint(context.Background(), strings.TrimSuffix(manifest, bolt.CheckpointManifestSuffix))
		require.ErrorIs(t, err, bolt.ErrCheckpointManifest)
	})

	t.Run("missing manifest", func(t *testing.T) {
		dst, manifest := newBundle(t, "no-manifest.db")
		require.NoError(t, os.Remove(manifest))
		_, err := bolt.VerifyCheckpoint(context.Background(), dst)
		require.ErrorIs(t, err, bolt.ErrCheckpointManifest)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("missing image", func(t *testing.T) {
		dst, _ := newBundle(t, "no-image.db")
		require.NoError(t, os.Remove(dst))
		_, err := bolt.VerifyCheckpoint(context.Background(), dst)
		require.ErrorIs(t, err, bolt.ErrCheckpointDigest)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("context cancellation while verifying", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := bolt.VerifyCheckpoint(ctx, target)
		require.ErrorIs(t, err, bolt.ErrCheckpointCanceled)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// cpAssertNoCheckpointArtifacts fails if dir contains the target image, its
// manifest or any temporary file belonging to targetBase.
func cpAssertNoCheckpointArtifacts(t *testing.T, dir, targetBase string) {
	t.Helper()
	_, err := os.Stat(filepath.Join(dir, targetBase))
	require.True(t, os.IsNotExist(err), "target image must be removed after cancellation")
	_, err = os.Stat(filepath.Join(dir, targetBase+bolt.CheckpointManifestSuffix))
	require.True(t, os.IsNotExist(err), "manifest must be removed after cancellation")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.False(t, strings.HasPrefix(e.Name(), targetBase+"."),
			"temporary artifact %q left behind after failed export", e.Name())
	}
}

// cpRemoveCheckpointArtifacts removes every file in dir whose name starts
// with targetBase (image, manifest and temp files).
func cpRemoveCheckpointArtifacts(t *testing.T, dir, targetBase string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), targetBase) {
			require.NoError(t, os.Remove(filepath.Join(dir, e.Name())))
		}
	}
}
