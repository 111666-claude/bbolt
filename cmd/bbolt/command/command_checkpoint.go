package command

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	bolt "go.etcd.io/bbolt"
)

type checkpointExportOptions struct {
	bufferSize int
}

func (o *checkpointExportOptions) AddFlags(fs *pflag.FlagSet) {
	fs.IntVar(&o.bufferSize, "buffer-size", bolt.DefaultCheckpointBufferSize,
		"streaming copy buffer size in bytes; peak extra memory is O(buffer-size)")
}

// newCheckpointCommand groups the checkpoint export and verification entry
// points for the on-call tooling.
func newCheckpointCommand() *cobra.Command {
	checkpointCmd := &cobra.Command{
		Use:   "checkpoint",
		Short: "export and verify cancellable, checksummed streaming checkpoints",
	}
	checkpointCmd.AddCommand(newCheckpointExportCommand())
	checkpointCmd.AddCommand(newCheckpointVerifyCommand())
	return checkpointCmd
}

func newCheckpointExportCommand() *cobra.Command {
	var o checkpointExportOptions
	exportCmd := &cobra.Command{
		Use:   "export <source-db> <checkpoint-path>",
		Short: "stream a consistent, cancellable checkpoint of a live bbolt database",
		Long: `Export a read-only-reopenable checkpoint of <source-db> to
<checkpoint-path>. The export captures the committed view of a single
read-only transaction (keys, values, buckets, sequences and deletions);
concurrent writes to the source are not mixed into the checkpoint and the
source stays writable.

The checkpoint image is a pristine bbolt file. A SHA-256 digest and the
snapshot metadata are written to <checkpoint-path>.manifest and atomically
published together with the image; the manifest is the completion boundary.
The destination must not already exist.

Sending SIGINT or SIGTERM cancels the export: partial files are removed and
the command exits with an error.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCheckpointExport(cmd, args[0], args[1], o)
		},
	}
	o.AddFlags(exportCmd.Flags())
	return exportCmd
}

func runCheckpointExport(cmd *cobra.Command, sourcePath, targetPath string, o checkpointExportOptions) error {
	if _, err := checkSourceDBPath(sourcePath); err != nil {
		return err
	}
	if o.bufferSize <= 0 {
		return fmt.Errorf("invalid --buffer-size %d: must be positive", o.bufferSize)
	}

	// Open the source read-only so the export never takes the exclusive
	// writer lock and never triggers the write-mode freelist initialization
	// path; a live service may keep writing to the same file.
	db, err := bolt.Open(sourcePath, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open source database %q: %w", sourcePath, err)
	}
	defer db.Close()

	// Cancellation from the terminal / process supervisor.
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var lastReportedPercent int64 = -1
	info, err := db.ExportCheckpoint(ctx, targetPath, &bolt.CheckpointOptions{
		BufferSize: o.bufferSize,
		OnProgress: func(p bolt.CheckpointProgress) {
			if p.TotalBytes <= 0 {
				return
			}
			percent := p.BytesWritten * 100 / p.TotalBytes
			if percent < 0 || percent > 100 {
				return
			}
			// Report at most every 5%.
			if percent != lastReportedPercent && percent%5 == 0 {
				lastReportedPercent = percent
				fmt.Fprintf(cmd.ErrOrStderr(), "checkpoint export: %3d%%  %s / %s\n",
					percent, formatCheckpointBytes(p.BytesWritten), formatCheckpointBytes(p.TotalBytes))
			}
		},
	})
	if err != nil {
		return err
	}

	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "checkpoint exported: %s\n", info.Path)
	fmt.Fprintf(out, "manifest:           %s\n", info.ManifestPath)
	fmt.Fprintf(out, "source txid:        %d\n", info.TxID)
	fmt.Fprintf(out, "page size:          %d\n", info.PageSize)
	fmt.Fprintf(out, "image bytes:        %d (%s)\n", info.Size, formatCheckpointBytes(info.Size))
	fmt.Fprintf(out, "digest (%s):     %s\n", info.DigestAlgorithm, info.Digest)
	fmt.Fprintln(out, "verify with: bbolt checkpoint verify "+info.Path)
	return nil
}

func newCheckpointVerifyCommand() *cobra.Command {
	verifyCmd := &cobra.Command{
		Use:   "verify <checkpoint-path>",
		Short: "verify a checkpoint manifest and its SHA-256 digest",
		Long: `Verify the checkpoint bundle at <checkpoint-path>: read
<checkpoint-path>.manifest, stream the image through SHA-256 and compare the
digest and size. Exits non-zero when the manifest is missing/malformed or
the image is truncated or tampered with.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			info, err := bolt.VerifyCheckpoint(context.Background(), args[0])
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "OK: %s\n", info.Path)
			fmt.Fprintf(out, "manifest:    %s\n", info.ManifestPath)
			fmt.Fprintf(out, "source txid: %d\n", info.TxID)
			fmt.Fprintf(out, "page size:   %d\n", info.PageSize)
			fmt.Fprintf(out, "image bytes: %d (%s)\n", info.Size, formatCheckpointBytes(info.Size))
			fmt.Fprintf(out, "digest (%s): %s\n", info.DigestAlgorithm, info.Digest)
			return nil
		},
	}
	return verifyCmd
}

// formatCheckpointBytes renders a byte count with binary units (B/KiB/MiB/...).
func formatCheckpointBytes(n int64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	value := float64(n)
	unit := 0
	for value >= 1024 && unit < len(units)-1 {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.1f %s", value, units[unit])
}
