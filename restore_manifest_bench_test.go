package bbolt_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// BenchmarkRestoreManifest measures the streaming batch restore on a moderate
// ordered manifest. The same manifest is re-restored into one database per
// benchmark iteration; because Puts overwrite and bucket creation is
// if-not-exists, each iteration converges to the same state (the same path the
// failure-retry flow takes).
func BenchmarkRestoreManifest(b *testing.B) {
	const n = 200_000

	var manifest bytes.Buffer
	mw := bolt.NewManifestWriter(&manifest)
	if err := mw.WriteHeader(n); err != nil {
		b.Fatal(err)
	}
	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("%010d", i))
		if err := mw.WriteRecord([]string{"bench"}, key, val); err != nil {
			b.Fatal(err)
		}
	}
	if err := mw.Flush(); err != nil {
		b.Fatal(err)
	}
	manifestBytes := manifest.Bytes()

	dbPath := b.TempDir() + "/bench.db"
	database, err := bolt.Open(dbPath, 0o600, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = database.Close() })

	opts := &bolt.RestoreOptions{BatchMaxRecords: 10_000}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := database.RestoreManifest(context.Background(), bytes.NewReader(manifestBytes), opts)
		if err != nil {
			b.Fatal(err)
		}
		if stats.Entries != n {
			b.Fatalf("entries=%d want %d", stats.Entries, n)
		}
	}
}
