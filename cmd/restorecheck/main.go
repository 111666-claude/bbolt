// Command restorecheck is an acceptance verifier for bbolt's streaming
// bounded-batch manifest restore (DB.RestoreManifest).
//
// It generates a deterministic ordered manifest of N key/value records sized
// to approximately target MiB (default 5,000,000 records / 640 MiB), restores
// it into a fresh bbolt database with the public API while sampling peak heap
// and RSS, verifies every record, runs bbolt Check, and exits non-zero if the
// 10 second / 128 MiB extra-memory budgets or the data fidelity checks fail.
//
// Example:
//
//	go run ./cmd/restorecheck
//	go run ./cmd/restorecheck -n 5000000 -manifest-mib 640 -keep
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

type memorySampler struct {
	stop    chan struct{}
	maxHeap atomic.Uint64
	maxRSS  atomic.Uint64
}

func startMemorySampler() *memorySampler {
	m := &memorySampler{stop: make(chan struct{})}
	go func() {
		var ms runtime.MemStats
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-m.stop:
				return
			case <-ticker.C:
				runtime.ReadMemStats(&ms)
				for {
					old := m.maxHeap.Load()
					if ms.HeapAlloc <= old || m.maxHeap.CompareAndSwap(old, ms.HeapAlloc) {
						break
					}
				}
				if rss := readRSSBytes(); rss > 0 {
					for {
						old := m.maxRSS.Load()
						if rss <= old || m.maxRSS.CompareAndSwap(old, rss) {
							break
						}
					}
				}
			}
		}
	}()
	return m
}

func (m *memorySampler) stop2() { close(m.stop) }

func readRSSBytes() uint64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				v, err := strconv.ParseUint(f[1], 10, 64)
				if err == nil {
					return v * 1024
				}
			}
		}
	}
	return 0
}

func main() {
	n := flag.Int("n", 5_000_000, "number of manifest records")
	manifestMiB := flag.Int("manifest-mib", 640, "target manifest file size in MiB")
	keyLen := flag.Int("key-len", 16, "key length in bytes (first 8 bytes fixed prefix, last 8 big-endian index)")
	bucket := flag.String("bucket", "scale", "target bucket name")
	batchRecords := flag.Int("batch-records", 0, "RestoreOptions.BatchMaxRecords (0 = library default)")
	batchBytesMiB := flag.Int("batch-bytes-mib", 0, "RestoreOptions.BatchMaxBytes in MiB (0 = library default)")
	keep := flag.Bool("keep", false, "keep the generated manifest and database directory")
	flag.Parse()

	if *keyLen < 16 {
		fmt.Fprintln(os.Stderr, "key-len must be >= 16 so the index fits in the last 8 bytes")
		os.Exit(2)
	}

	workDir, err := os.MkdirTemp("", "bbolt-restorecheck-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
		os.Exit(2)
	}
	if *keep {
		fmt.Printf("work dir (kept): %s\n", workDir)
	} else {
		defer os.RemoveAll(workDir)
	}

	manifestPath := filepath.Join(workDir, "manifest.bin")
	dbPath := filepath.Join(workDir, "restore.db")

	// Choose the value length so the encoded manifest lands at approximately
	// the requested size. Per-frame fixed overhead for one bucket path and a
	// key of keyLen is 17 + len(bucket) + keyLen bytes before the value.
	targetBytes := uint64(*manifestMiB) << 20
	fixedPerFrame := uint64(17 + len(*bucket) + *keyLen)
	valLen := int((targetBytes-24+uint64(*n)-1)/uint64(*n)) - int(fixedPerFrame)
	if valLen < 8 {
		valLen = 8
	}

	if err := generateManifest(manifestPath, *n, *bucket, *keyLen, valLen); err != nil {
		fmt.Fprintf(os.Stderr, "generate manifest: %v\n", err)
		os.Exit(2)
	}
	mi, err := os.Stat(manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "stat manifest: %v\n", err)
		os.Exit(2)
	}
	manifestMiBActual := float64(mi.Size()) / (1024 * 1024)
	kvPerRecord := *keyLen + valLen
	fmt.Printf("manifest: %s  records=%d  actual=%.1f MiB  (key=%d B value=%d B, KV payload=%d B/rec)\n",
		manifestPath, *n, manifestMiBActual, *keyLen, valLen, kvPerRecord)

	db, err := bolt.Open(dbPath, 0o600, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open db: %v\n", err)
		os.Exit(2)
	}

	opts := &bolt.RestoreOptions{}
	if *batchRecords > 0 {
		opts.BatchMaxRecords = *batchRecords
	}
	if *batchBytesMiB > 0 {
		opts.BatchMaxBytes = int64(*batchBytesMiB) << 20
	}

	sampler := startMemorySampler()
	start := time.Now()
	mf, err := os.Open(manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open manifest: %v\n", err)
		os.Exit(2)
	}
	stats, restoreErr := db.RestoreManifest(context.Background(), mf, opts)
	restoreDur := time.Since(start)
	_ = mf.Close()
	sampler.stop2()

	if restoreErr != nil {
		fmt.Fprintf(os.Stderr, "RESTORE FAILED after %s: %v\n", restoreDur, restoreErr)
		_ = db.Close()
		os.Exit(1)
	}
	fmt.Printf("restore:   %s  (%.0f records/s, %.1f MiB/s manifest)  batches=%d  txid=%d\n",
		restoreDur, float64(*n)/restoreDur.Seconds(), manifestMiBActual/restoreDur.Seconds(),
		stats.Batches, stats.LastTxID)
	fmt.Printf("memory:    peak HeapAlloc=%.1f MiB  peak RSS=%.1f MiB (sampled during restore)\n",
		float64(sampler.maxHeap.Load())/1024/1024, float64(sampler.maxRSS.Load())/1024/1024)

	// Fidelity verification (not counted against the restore time budget).
	if err := verifyDB(db, *n, *bucket, *keyLen, valLen); err != nil {
		fmt.Fprintf(os.Stderr, "VERIFY FAILED: %v\n", err)
		_ = db.Close()
		os.Exit(1)
	}
	fmt.Println("verify:    all records match the manifest (count, key index, value index, sizes)")

	if err := db.View(func(tx *bolt.Tx) error {
		for e := range tx.Check() {
			if e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		fmt.Fprintf(os.Stderr, "CHECK FAILED: %v\n", err)
		_ = db.Close()
		os.Exit(1)
	}
	fmt.Println("check:     bbolt Check passed")

	di, _ := os.Stat(dbPath)
	fmt.Printf("database:   %s  size=%.1f MiB\n", dbPath, float64(di.Size())/(1024*1024))

	if err := db.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close db: %v\n", err)
		os.Exit(2)
	}

	failed := false
	if restoreDur >= 10*time.Second {
		fmt.Printf("BUDGET FAIL: restore %s >= 10s\n", restoreDur)
		failed = true
	} else {
		fmt.Printf("BUDGET OK:  restore %s < 10s (margin %.1fs)\n", restoreDur, (10*time.Second - restoreDur).Seconds())
	}
	if sampler.maxHeap.Load() > 128<<20 {
		fmt.Printf("BUDGET FAIL: peak HeapAlloc %.1f MiB > 128 MiB\n", float64(sampler.maxHeap.Load())/1024/1024)
		failed = true
	} else {
		fmt.Printf("BUDGET OK:  peak HeapAlloc %.1f MiB <= 128 MiB (margin %.1f MiB)\n",
			float64(sampler.maxHeap.Load())/1024/1024, float64((128<<20)-sampler.maxHeap.Load())/1024/1024)
	}
	if failed {
		os.Exit(1)
	}
	fmt.Println("SCALE ACCEPTANCE PASSED")
}

func generateManifest(path string, n int, bucket string, keyLen, valLen int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	mw := bolt.NewManifestWriter(f)
	if err := mw.WriteHeader(uint64(n)); err != nil {
		return err
	}

	prefix := make([]byte, 8)
	copy(prefix, "scalekys") // 8-byte fixed key prefix

	key := make([]byte, keyLen)
	val := make([]byte, valLen)
	for i := uint64(1); i <= uint64(n); i++ {
		copy(key[:8], prefix)
		binary.BigEndian.PutUint64(key[8:], i)
		binary.BigEndian.PutUint64(val[:8], i)
		for j := 8; j < valLen; j++ {
			val[j] = byte(i>>uint((j%8)*8)) ^ byte(j*7+1)
		}
		if err := mw.WriteRecord([]string{bucket}, key, val); err != nil {
			return err
		}
	}
	if err := mw.Flush(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return nil
}

func verifyDB(db *bolt.DB, n int, bucket string, keyLen, valLen int) error {
	var count int64
	var payloadBytes uint64
	return db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return fmt.Errorf("bucket %q missing", bucket)
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			count++
			payloadBytes += uint64(len(k) + len(v))
			if len(k) != keyLen || len(v) != valLen {
				return fmt.Errorf("record %d: size mismatch key=%d value=%d", count, len(k), len(v))
			}
			idx := binary.BigEndian.Uint64(k[8:])
			if idx < 1 || idx > uint64(n) {
				return fmt.Errorf("record %d: bad key index %d", count, idx)
			}
			if binary.BigEndian.Uint64(v[:8]) != idx {
				return fmt.Errorf("record %d: value index %d does not match key index %d", count, binary.BigEndian.Uint64(v[:8]), idx)
			}
		}
		if count != int64(n) {
			return fmt.Errorf("count %d != expected %d", count, n)
		}
		if want := uint64(n) * uint64(keyLen+valLen); payloadBytes != want {
			return fmt.Errorf("payload bytes %d != %d", payloadBytes, want)
		}
		return nil
	})
}
