package command

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	bolt "go.etcd.io/bbolt"
)

type restoreManifestOptions struct {
	batchRecords  int
	batchBytesMiB int
	maxAttempts   int
	fillPercent   float64
	progress      bool
}

func newRestoreManifestCommand() *cobra.Command {
	var opts restoreManifestOptions

	cmd := &cobra.Command{
		Use:   "restore-manifest MANIFEST DB",
		Short: "stream an ordered bbolt restore manifest into a database in bounded atomic batches",
		Long: `Restore a manifest produced by bbolt.ManifestWriter (the BBLTRST1 length-prefixed
stream format) into DB.

The manifest is decoded and applied in bounded batches, each committed as its
own read-write transaction with bbolt's normal durability guarantees. A
failed or cancelled batch is rolled back completely; previously committed
batches remain durable. Re-running the command against the same DB is
idempotent because bucket creation uses CreateBucketIfNotExists and keys are
written with Put (duplicate keys overwrite in manifest order).

Press Ctrl-C to cancel: the batch in flight is rolled back and the command
returns; committed batches stay in the database and the command can be
re-run.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			manifestPath := args[0]
			dbPath := args[1]
			if manifestPath == "" {
				return ErrPathRequired
			}

			// Graceful cancellation on SIGINT (Ctrl-C).
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stop()

			return restoreManifestFunc(cmd, ctx, manifestPath, dbPath, opts)
		},
	}
	opts.AddFlags(cmd.Flags())
	return cmd
}

func (o *restoreManifestOptions) AddFlags(fs *pflag.FlagSet) {
	fs.IntVar(&o.batchRecords, "batch-records", 0,
		"maximum manifest entries per transaction (0 = bbolt default 64000)")
	fs.IntVar(&o.batchBytesMiB, "batch-bytes-mib", 0,
		"maximum decoded payload bytes per batch in MiB (0 = bbolt default 16)")
	fs.IntVar(&o.maxAttempts, "max-attempts", 1,
		"attempts per batch before failing (failed batches are always rolled back)")
	fs.Float64Var(&o.fillPercent, "fill-percent", bolt.DefaultRestoreFillPercent,
		"Bucket.FillPercent used while loading, in [0.1,1]; 1 is optimal for ordered append")
	fs.BoolVar(&o.progress, "progress", true, "print per-batch progress to stderr")
}

// restoreManifestFunc opens DB and streams the manifest through
// DB.RestoreManifest.
func restoreManifestFunc(cmd *cobra.Command, ctx context.Context, manifestPath, dbPath string, opts restoreManifestOptions) error {
	mf, err := os.Open(manifestPath)
	if err != nil {
		return fmt.Errorf("open manifest %q: %w", manifestPath, err)
	}
	defer mf.Close()

	db, err := bolt.Open(dbPath, 0o600, nil)
	if err != nil {
		return fmt.Errorf("open database %q: %w", dbPath, err)
	}
	defer db.Close()

	restoreOpts := &bolt.RestoreOptions{
		MaxBatchAttempts: opts.maxAttempts,
		FillPercent:      opts.fillPercent,
	}
	if opts.batchRecords > 0 {
		restoreOpts.BatchMaxRecords = opts.batchRecords
	}
	if opts.batchBytesMiB > 0 {
		restoreOpts.BatchMaxBytes = int64(opts.batchBytesMiB) << 20
	}
	if opts.progress {
		var lastBatch int64
		restoreOpts.OnProgress = func(s bolt.RestoreStats) {
			if s.Batches != lastBatch {
				lastBatch = s.Batches
				fmt.Fprintf(cmd.ErrOrStderr(),
					"committed batch %d: entries=%d (kv=%d buckets=%d) payload=%d bytes txid=%d\n",
					s.Batches, s.Entries, s.KVEntries, s.BucketEntries, s.PayloadBytes, s.LastTxID)
			}
		}
	}

	start := time.Now()
	stats, err := db.RestoreManifest(ctx, mf, restoreOpts)
	elapsed := time.Since(start)
	if err != nil {
		if stats != nil {
			fmt.Fprintf(cmd.ErrOrStderr(),
				"restore failed after %s; committed batches=%d entries=%d: %v\n",
				elapsed, stats.Batches, stats.Entries, err)
		} else {
			fmt.Fprintf(cmd.ErrOrStderr(), "restore failed after %s: %v\n", elapsed, err)
		}
		return err
	}

	fmt.Fprintf(cmd.OutOrStdout(),
		"restored %d entries (%d key/value, %d bucket frames) in %d batches, %d payload bytes, %s\n",
		stats.Entries, stats.KVEntries, stats.BucketEntries, stats.Batches, stats.PayloadBytes, elapsed)
	return nil
}
