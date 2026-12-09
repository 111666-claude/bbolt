//go:build !windows

package bbolt_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
)

// cpScaleEnv gates the heavy 512 MiB performance acceptance test and the
// 512 MiB benchmark. The default test suite stays fast and memory-light; run
// the scale acceptance explicitly:
//
//	BBOLT_CHECKPOINT_SCALE=1 go test . -run TestExportCheckpoint_Performance512MiB -v
const cpScaleEnv = "BBOLT_CHECKPOINT_SCALE"

const (
	cpScaleTargetBytes int64 = 512 << 20
	cpScaleValueSize         = 6400
	cpScaleKeysPerTx         = 8000 // ~51 MiB of payload per transaction
)

// buildCP512Source creates a dense, deterministic database of at least
// targetBytes on disk using sequential keys and FillPercent=1.0 so the
// file is close to its logical payload size.
func buildCP512Source(tb testing.TB, path string) {
	tb.Helper()
	db, err := bolt.Open(path, 0o600, &bolt.Options{PageSize: 4096})
	require.NoError(tb, err)

	keyIndex := 0
	for {
		err := db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("data"))
			if err != nil {
				return err
			}
			b.FillPercent = 1.0
			for j := 0; j < cpScaleKeysPerTx; j++ {
				key := []byte(fmt.Sprintf("key-%010d", keyIndex))
				v := make([]byte, cpScaleValueSize)
				binary.LittleEndian.PutUint64(v, uint64(keyIndex))
				for k := 8; k < len(v); k++ {
					v[k] = byte(k ^ keyIndex)
				}
				if err := b.Put(key, v); err != nil {
					return err
				}
				keyIndex++
			}
			return nil
		})
		require.NoError(tb, err)

		fi, err := os.Stat(path)
		require.NoError(tb, err)
		if fi.Size() >= cpScaleTargetBytes {
			tb.Logf("source database built: %.1f MiB on disk, %d keys",
				float64(fi.Size())/(1<<20), keyIndex)
			break
		}
		if keyIndex > 300000 {
			tb.Fatalf("could not reach %d bytes (now %d)", cpScaleTargetBytes, keyIndex)
		}
	}
	require.NoError(tb, db.Close())
}

// TestExportCheckpoint_Performance512MiB verifies acceptance criterion 2:
// a ~512 MiB database exports within 10 seconds and the exporter adds at
// most 32 MiB of peak RSS. The export runs in a re-executed helper process
// whose Rusage.Maxrss is compared against a baseline process that only opens
// the same database read-only, isolating the exporter's additional memory.
func TestExportCheckpoint_Performance512MiB(t *testing.T) {
	if os.Getenv(cpScaleEnv) != "1" {
		t.Skipf("set %s=1 to run the 512 MiB checkpoint performance acceptance test", cpScaleEnv)
	}

	dir := t.TempDir()
	src := filepath.Join(dir, "source-512.db")
	buildCP512Source(t, src)

	dst := filepath.Join(dir, "checkpoint-512.db")
	stdout, stderr, _, code := cpRunHelper(t, cpHelperModePerfExport, map[string]string{
		cpHelperEnvSrc: src,
		cpHelperEnvDst: dst,
	})
	require.Equal(t, 0, code, "perf helper exited non-zero: stdout=%s stderr=%s", stdout, stderr)
	t.Logf("perf helper stderr: %s", strings.TrimSpace(stderr))
	res := cpParsePerfResult(t, stdout)

	exportDur := time.Duration(res.DurationNs)
	t.Logf("export: %d bytes (%.1f MiB) in %s (%.1f MiB/s), helper peak RSS=%d KiB",
		res.Bytes, float64(res.Bytes)/(1<<20), exportDur,
		float64(res.Bytes)/(1<<20)/exportDur.Seconds(), res.MaxRSSKiB)
	require.Less(t, res.DurationNs, int64(10*time.Second), "512 MiB export exceeded the 10 s budget")
	require.Greater(t, res.MaxRSSKiB, int64(0), "helper did not report peak RSS")

	// Baseline subprocess: open the same source read-only and exit. Its own
	// getrusage peak RSS isolates the exporter's additional memory.
	baseStdout, baseStderr, _, baseCode := cpRunHelper(t, cpHelperModeBaselineOpen, map[string]string{
		cpHelperEnvSrc: src,
	})
	require.Equal(t, 0, baseCode, "baseline helper failed: %s", baseStderr)
	t.Logf("baseline helper stderr: %s", strings.TrimSpace(baseStderr))
	base := cpParsePerfResult(t, baseStdout)
	addedRSSKiB := res.MaxRSSKiB - base.MaxRSSKiB
	if addedRSSKiB < 0 {
		addedRSSKiB = 0
	}
	t.Logf("peak RSS self-reported: export=%d KiB baseline=%d KiB additional=%d KiB (budget 32768 KiB)",
		res.MaxRSSKiB, base.MaxRSSKiB, addedRSSKiB)
	require.LessOrEqual(t, addedRSSKiB, int64(32*1024),
		"checkpoint export added %d KiB peak RSS, exceeding the 32 MiB budget", addedRSSKiB)

	// The exported artifact must be a complete, verifiable, consistent DB.
	info, err := bolt.VerifyCheckpoint(context.Background(), dst)
	require.NoError(t, err)
	require.Equal(t, res.Digest, info.Digest)
	cpCheckCheckpoint(t, dst)
}

// BenchmarkExportCheckpoint_Small measures the default streaming path on a
// modest database for quick regression checks.
func BenchmarkExportCheckpoint_Small(b *testing.B) {
	dir := b.TempDir()
	src := filepath.Join(dir, "source.db")
	db, err := bolt.Open(src, 0o600, &bolt.Options{PageSize: 4096})
	require.NoError(b, err)
	cpSeedRichData(b, db)
	cpSeedFiller(b, db, 16<<20)
	b.Cleanup(func() { _ = db.Close() })

	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		dst := filepath.Join(dir, fmt.Sprintf("cp-%d.db", n))
		info, err := db.ExportCheckpoint(context.Background(), dst, nil)
		require.NoError(b, err)
		b.SetBytes(info.Size)
		_ = os.Remove(dst)
		_ = os.Remove(dst + bolt.CheckpointManifestSuffix)
	}
}

// BenchmarkExportCheckpoint_512MiB is the repeatable form of the acceptance
// perf test. It only builds the half-gigabyte fixture when
// BBOLT_CHECKPOINT_SCALE=1 is set.
func BenchmarkExportCheckpoint_512MiB(b *testing.B) {
	if os.Getenv(cpScaleEnv) != "1" {
		b.Skipf("set %s=1 to benchmark the 512 MiB export", cpScaleEnv)
	}
	dir := b.TempDir()
	src := filepath.Join(dir, "source-512.db")
	buildCP512Source(b, src)

	db, err := bolt.Open(src, 0o600, &bolt.Options{ReadOnly: true, PageSize: 4096})
	require.NoError(b, err)
	b.Cleanup(func() { _ = db.Close() })

	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		dst := filepath.Join(dir, fmt.Sprintf("cp-512-%d.db", n))
		info, err := db.ExportCheckpoint(context.Background(), dst, nil)
		require.NoError(b, err)
		b.SetBytes(info.Size)
		if _, err := bolt.VerifyCheckpoint(context.Background(), dst); err != nil {
			b.Fatal(err)
		}
		_ = os.Remove(dst)
		_ = os.Remove(dst + bolt.CheckpointManifestSuffix)
	}
}
