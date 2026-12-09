// Command checkpointcheck is a self-contained acceptance verifier for the
// cancellable streaming checkpoint export implemented by
// (*bbolt.DB).ExportCheckpoint.
//
// By default it builds a deterministic ~512 MiB database (sequential keys,
// 6.4 KiB values, fill factor 1.0), exports it to a checkpoint, verifies
// the SHA-256 manifest, reopens the checkpoint read-only and runs
// bbolt's consistency checker, and reports export throughput and memory
// figures. It exits non-zero when the export exceeds the time budget or the
// exporter's sampled resident-memory growth exceeds the memory budget.
//
// A pre-existing source database can be supplied with --source; in that
// case the build step is skipped and only the export/verify steps run.
//
// Example:
//
//	go run ./cmd/checkpointcheck
//	go run ./cmd/checkpointcheck --source /var/lib/bbolt/live.db --target /tmp/cp.db
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	defaultSizeMiB        = 512
	defaultValueSize      = 6400
	defaultKeysPerTx      = 8000
	defaultMaxSeconds     = 10.0
	defaultMaxAddedRSSMiB = 32
)

type options struct {
	source         string
	target         string
	sizeMiB        int
	valueSize      int
	keysPerTx      int
	bufferSize     int
	maxSeconds     float64
	maxAddedRSSMiB int
	keepSource     bool
}

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("checkpointcheck", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)
	var o options
	fs.StringVar(&o.source, "source", "", "existing source bbolt file; if empty a deterministic fixture is built")
	fs.StringVar(&o.target, "target", "", "checkpoint output path (default: <tempdir>/checkpoint.db)")
	fs.IntVar(&o.sizeMiB, "size-mib", defaultSizeMiB, "fixture size target in MiB when building")
	fs.IntVar(&o.valueSize, "value-size", defaultValueSize, "fixture value size in bytes")
	fs.IntVar(&o.keysPerTx, "keys-per-tx", defaultKeysPerTx, "keys per write transaction while building")
	fs.IntVar(&o.bufferSize, "buffer-size", bolt.DefaultCheckpointBufferSize, "streaming copy buffer size in bytes")
	fs.Float64Var(&o.maxSeconds, "max-seconds", defaultMaxSeconds, "export time budget in seconds")
	fs.IntVar(&o.maxAddedRSSMiB, "max-added-rss-mib", defaultMaxAddedRSSMiB, "maximum exporter RSS growth budget in MiB")
	fs.BoolVar(&o.keepSource, "keep-source", false, "keep the built fixture and print its path (default: remove on exit)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if o.sizeMiB <= 0 || o.valueSize <= 0 || o.keysPerTx <= 0 || o.bufferSize <= 0 || o.maxSeconds <= 0 || o.maxAddedRSSMiB <= 0 {
		fmt.Fprintln(os.Stderr, "invalid numeric flags")
		return 2
	}

	cleanupSource := false
	if o.source == "" {
		dir, err := os.MkdirTemp("", "checkpointcheck-")
		if err != nil {
			fmt.Fprintf(os.Stderr, "create temp dir: %v\n", err)
			return 1
		}
		o.source = filepath.Join(dir, "source.db")
		o.target = filepath.Join(dir, "checkpoint.db")
		cleanupSource = !o.keepSource
		if o.keepSource {
			fmt.Printf("built fixture will be kept at %s\n", o.source)
		}
	}
	if o.target == "" {
		o.target = filepath.Join(os.TempDir(), "checkpointcheck-"+time.Now().Format("20060102-150405")+".db")
	}
	defer func() {
		if cleanupSource {
			_ = os.RemoveAll(filepath.Dir(o.source))
		}
	}()

	if _, err := os.Stat(o.source); os.IsNotExist(err) {
		if err := buildFixture(o.source, int64(o.sizeMiB)<<20, o.valueSize, o.keysPerTx); err != nil {
			fmt.Fprintf(os.Stderr, "build fixture: %v\n", err)
			return 1
		}
	} else if err != nil {
		fmt.Fprintf(os.Stderr, "stat source: %v\n", err)
		return 1
	}

	srcFI, err := os.Stat(o.source)
	if err != nil {
		fmt.Fprintf(os.Stderr, "stat source: %v\n", err)
		return 1
	}
	fmt.Printf("source: %s (%.1f MiB on disk)\n", o.source, float64(srcFI.Size())/(1<<20))

	// Open the source read-only exactly like the on-call CLI does.
	db, err := bolt.Open(o.source, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open source: %v\n", err)
		return 1
	}

	// Establish a memory baseline after any build activity and GC.
	runtime.GC()
	debug.FreeOSMemory()
	var ms0 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	baseRSS := readRSSBytes()

	// Sample resident memory while exporting.
	var peakRSS int64
	stopSampler := make(chan struct{})
	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampler:
				return
			case <-ticker.C:
				if rss := readRSSBytes(); rss > atomic.LoadInt64(&peakRSS) {
					atomic.StoreInt64(&peakRSS, rss)
				}
			}
		}
	}()

	var lastPercent int64 = -1
	start := time.Now()
	info, err := db.ExportCheckpoint(context.Background(), o.target, &bolt.CheckpointOptions{
		BufferSize: o.bufferSize,
		OnProgress: func(p bolt.CheckpointProgress) {
			pct := p.BytesWritten * 100 / p.TotalBytes
			if pct != lastPercent && pct%10 == 0 {
				lastPercent = pct
				fmt.Printf("\rexport progress: %3d%%", pct)
			}
		},
	})
	elapsed := time.Since(start)
	close(stopSampler)
	// Give the sampler one final observation.
	time.Sleep(5 * time.Millisecond)
	if rss := readRSSBytes(); rss > atomic.LoadInt64(&peakRSS) {
		atomic.StoreInt64(&peakRSS, rss)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "\nexport failed: %v\n", err)
		_ = db.Close()
		return 1
	}
	fmt.Printf("\rexport finished: %d bytes (%.1f MiB) in %s (%.1f MiB/s)\n",
		info.Size, float64(info.Size)/(1<<20), elapsed,
		float64(info.Size)/(1<<20)/elapsed.Seconds())

	if err := db.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close source: %v\n", err)
		return 1
	}

	// Verify the digest manifest.
	verified, err := bolt.VerifyCheckpoint(context.Background(), o.target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify checkpoint: %v\n", err)
		return 1
	}
	fmt.Printf("manifest verified: txid=%d pageSize=%d sha256=%s\n",
		verified.TxID, verified.PageSize, verified.Digest)

	// Reopen read-only and run the full consistency check.
	cpDB, err := bolt.Open(o.target, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		fmt.Fprintf(os.Stderr, "reopen checkpoint read-only: %v\n", err)
		return 1
	}
	checkStart := time.Now()
	checkErrs := 0
	if err := cpDB.View(func(tx *bolt.Tx) error {
		for e := range tx.Check() {
			checkErrs++
			fmt.Fprintf(os.Stderr, "check error: %v\n", e)
		}
		return nil
	}); err != nil {
		fmt.Fprintf(os.Stderr, "check view: %v\n", err)
		_ = cpDB.Close()
		return 1
	}
	if err := cpDB.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close checkpoint: %v\n", err)
		return 1
	}
	fmt.Printf("Tx.Check: %d errors in %s\n", checkErrs, time.Since(checkStart))
	if checkErrs != 0 {
		return 1
	}

	var ms1 runtime.MemStats
	runtime.ReadMemStats(&ms1)
	addedRSS := atomic.LoadInt64(&peakRSS) - baseRSS
	if addedRSS < 0 {
		addedRSS = 0
	}
	fmt.Printf("memory: heapAlloc before=%d MiB after=%d MiB; RSS baseline=%.1f MiB peak=%.1f MiB added≈%.1f MiB (budget %d MiB)\n",
		ms0.HeapAlloc>>20, ms1.HeapAlloc>>20,
		float64(baseRSS)/(1<<20), float64(atomic.LoadInt64(&peakRSS))/(1<<20), float64(addedRSS)/(1<<20), o.maxAddedRSSMiB)

	failed := false
	if elapsed.Seconds() > o.maxSeconds {
		fmt.Fprintf(os.Stderr, "BUDGET FAIL: export took %.2fs > %.1fs\n", elapsed.Seconds(), o.maxSeconds)
		failed = true
	} else {
		fmt.Printf("time budget OK: %.2fs <= %.1fs\n", elapsed.Seconds(), o.maxSeconds)
	}
	if addedRSS > int64(o.maxAddedRSSMiB)<<20 {
		fmt.Fprintf(os.Stderr, "BUDGET FAIL: exporter RSS growth ≈ %.1f MiB > %d MiB\n",
			float64(addedRSS)/(1<<20), o.maxAddedRSSMiB)
		failed = true
	} else {
		fmt.Printf("memory budget OK: RSS growth ≈ %.1f MiB <= %d MiB\n",
			float64(addedRSS)/(1<<20), o.maxAddedRSSMiB)
	}

	fmt.Printf("checkpoint: %s\n", o.target)
	fmt.Printf("manifest:   %s\n", info.ManifestPath)
	if failed {
		return 1
	}
	fmt.Println("CHECKPOINT ACCEPTANCE VERIFIED")
	return 0
}

// buildFixture creates a dense deterministic database of at least targetBytes
// on disk, mirroring the 512 MiB acceptance workload.
func buildFixture(path string, targetBytes int64, valueSize, keysPerTx int) error {
	db, err := bolt.Open(path, 0o600, &bolt.Options{PageSize: 4096})
	if err != nil {
		return err
	}
	keyIndex := 0
	for {
		err := db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte("data"))
			if err != nil {
				return err
			}
			b.FillPercent = 1.0
			for j := 0; j < keysPerTx; j++ {
				key := []byte(fmt.Sprintf("key-%010d", keyIndex))
				v := make([]byte, valueSize)
				binary.LittleEndian.PutUint64(v, uint64(keyIndex))
				for k := 8; k < valueSize; k++ {
					v[k] = byte(k ^ keyIndex)
				}
				if err := b.Put(key, v); err != nil {
					return err
				}
				keyIndex++
			}
			return nil
		})
		if err != nil {
			_ = db.Close()
			return err
		}
		fi, err := os.Stat(path)
		if err != nil {
			_ = db.Close()
			return err
		}
		if fi.Size() >= targetBytes {
			fmt.Printf("fixture built: %.1f MiB, %d keys\n", float64(fi.Size())/(1<<20), keyIndex)
			break
		}
		if keyIndex > 300000 {
			_ = db.Close()
			return fmt.Errorf("could not reach %d bytes after %d keys", targetBytes, keyIndex)
		}
	}
	return db.Close()
}

// readRSSBytes returns the current process resident set size in bytes by
// reading /proc/self/status (Linux). It returns 0 on other platforms or when
// the information is unavailable.
func readRSSBytes() int64 {
	if runtime.GOOS != "linux" {
		return 0
	}
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				var kb int64
				if _, err := fmt.Sscanf(fields[1], "%d", &kb); err == nil {
					return kb << 10
				}
			}
		}
	}
	return 0
}
