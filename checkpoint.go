package bbolt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"time"
	"unsafe"

	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
)

// This file implements cancellable, streaming checkpoint export for a live
// bbolt database.
//
// A checkpoint is a byte-for-byte copy of the database image as seen by a
// single read-only transaction: the two synthesized meta pages carry the
// snapshot transaction id and the data range is copied verbatim from the
// source file prefix up to the snapshot's high-water page id. The read
// transaction is registered with the freelist's read-only transaction
// tracking, so pages reachable from the snapshot cannot be reallocated or
// overwritten by concurrent writers while the export runs; writes that
// commit after the snapshot only extend the file or use pages that belong to
// newer transactions and therefore never mix into the checkpoint.
//
// The export is streamed through a fixed-size buffer (the peak extra memory
// is O(CheckpointOptions.BufferSize)) and every byte written is fed to a
// SHA-256 digest. The digest and the checkpoint metadata are persisted in a
// JSON manifest at <target><CheckpointManifestSuffix>. The checkpoint image
// itself is a pristine bbolt file that can be opened read-only directly; the
// manifest is the completion boundary: a checkpoint is only considered
// complete once both the image and the manifest have been fsynced and
// atomically renamed into place.
//
// Publication protocol (all artifacts live in the target directory so the
// renames are atomic):
//
//  1. refuse if the target image or its manifest already exists;
//  2. stream the snapshot into a unique temporary image file, hashing it and
//     polling the context between chunks;
//  3. fsync and close the temporary image;
//  4. write the manifest to a unique temporary file and fsync it;
//  5. rename the temporary image to the target, then the temporary manifest
//     to the manifest path (the manifest rename is the commit marker);
//  6. best-effort fsync the containing directory.
//
// On cancellation or any failure before publication, all temporary files
// and any image that was renamed but never crowned by a manifest are
// removed, so a failed export never leaves a path that VerifyCheckpoint
// would accept as a complete checkpoint. A hard process crash (SIGKILL / power
// loss) may leave *.tmp-* files or an image without a manifest behind; such
// artifacts fail VerifyCheckpoint and are never treated as complete
// checkpoints.
const (
	// CheckpointManifestSuffix is appended to the checkpoint target path to
	// form the path of the checkpoint manifest (digest + metadata).
	CheckpointManifestSuffix = ".manifest"

	// CheckpointManifestMagic prefixes every checkpoint manifest.
	CheckpointManifestMagic = "BBLTCHKP1"

	// CheckpointManifestVersionV1 is the only manifest version supported.
	CheckpointManifestVersionV1 int = 1

	// CheckpointDigestSHA256 identifies the SHA-256 digest over the exact
	// checkpoint image bytes.
	CheckpointDigestSHA256 = "sha256"

	// DefaultCheckpointBufferSize is the default streaming copy buffer. The
	// exporter's peak extra heap is dominated by this buffer plus a single
	// page-sized meta buffer.
	DefaultCheckpointBufferSize = 1 << 20 // 1 MiB

	// checkpointTempPrefix is the prefix of temporary files created next to
	// the target. os.CreateTemp appends a random suffix.
	checkpointTempPrefix = ".tmp-"
)

// Sentinel errors returned by the checkpoint export and verification APIs.
var (
	// ErrCheckpointExists is returned when the checkpoint target image or
	// its manifest already exists. Exports never overwrite an existing
	// checkpoint; remove or choose a new path first.
	ErrCheckpointExists = errors.New("bbolt: checkpoint target already exists")

	// ErrCheckpointCanceled is returned when the export context is canceled
	// or its deadline expires. The wrapped cause is the context error
	// (context.Canceled or context.DeadlineExceeded).
	ErrCheckpointCanceled = errors.New("bbolt: checkpoint export canceled")

	// ErrCheckpointOption is returned when CheckpointOptions contain invalid
	// values.
	ErrCheckpointOption = errors.New("bbolt: invalid checkpoint option")

	// ErrCheckpointManifest is returned when a checkpoint manifest is
	// missing, unreadable, malformed, or uses an unsupported format version or
	// digest algorithm.
	ErrCheckpointManifest = errors.New("bbolt: invalid checkpoint manifest")

	// ErrCheckpointDigest is returned when a checkpoint image's size or
	// SHA-256 digest does not match its manifest, or when the image cannot
	// be read.
	ErrCheckpointDigest = errors.New("bbolt: checkpoint digest verification failed")
)

// CheckpointProgress describes the streaming export progress.
type CheckpointProgress struct {
	// BytesWritten is the number of checkpoint image bytes written so far,
	// including the two synthesized meta pages.
	BytesWritten int64

	// TotalBytes is the exact final checkpoint image size in bytes, equal to
	// the snapshot transaction's Tx.Size().
	TotalBytes int64
}

// CheckpointOptions configures an ExportCheckpoint call. A nil
// *CheckpointOptions uses the defaults. Cancellation is controlled by the
// context.Context passed to ExportCheckpoint (not by an option).
type CheckpointOptions struct {
	// BufferSize is the size in bytes of the bounded streaming copy buffer.
	// Peak extra memory is O(BufferSize); the default
	// DefaultCheckpointBufferSize (1 MiB) keeps the exporter well below the
	// 32 MiB budget even for a 512 MiB database. A value <= 0 selects the
	// default; a negative value is an option error.
	BufferSize int

	// FileMode is the permission bits applied to the published checkpoint
	// image. The manifest is always created with mode 0600. A zero value
	// selects 0600, matching Tx.CopyFile's usual mode.
	FileMode os.FileMode

	// OnProgress, if non-nil, is called synchronously after each chunk is
	// written. It must not block for long and must not call ExportCheckpoint
	// on the same DB. Read-only checks (db.View) are safe.
	OnProgress func(CheckpointProgress)
}

// CheckpointInfo describes a successfully exported or verified checkpoint.
type CheckpointInfo struct {
	// Path is the checkpoint database file path. It is a pristine bbolt
	// file and can be opened read-only with bbolt.Open(..., ReadOnly: true).
	Path string

	// ManifestPath is the sidecar manifest path (Path +
	// CheckpointManifestSuffix) holding the digest and snapshot metadata.
	ManifestPath string

	// Magic is the manifest magic.
	Magic string

	// Version is the manifest format version.
	Version int

	// DigestAlgorithm is the digest algorithm used (CheckpointDigestSHA256).
	DigestAlgorithm string

	// Digest is the hex-encoded digest of the exact checkpoint image bytes.
	Digest string

	// Size is the exact checkpoint image size in bytes.
	Size int64

	// TxID is the source read-only transaction id of the exported view.
	TxID int

	// PageSize is the bbolt page size of the checkpoint image in bytes.
	PageSize int

	// SourcePath is the path of the source database the checkpoint was
	// exported from.
	SourcePath string

	// CreatedAt is the UTC time at which the export completed.
	CreatedAt time.Time
}

// checkpointManifest is the on-disk JSON manifest. It is the durable
// completion record for a checkpoint bundle.
type checkpointManifest struct {
	Magic           string    `json:"magic"`
	Version         int       `json:"version"`
	DigestAlgorithm string    `json:"digest_algorithm"`
	Digest          string    `json:"digest"`
	Size            int64     `json:"size"`
	TxID            int       `json:"txid"`
	PageSize        int       `json:"page_size"`
	SourcePath      string    `json:"source_path,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// checkpointConfig is the normalized CheckpointOptions.
type checkpointConfig struct {
	bufferSize int
	fileMode   os.FileMode
	onProgress func(CheckpointProgress)
}

func (o *CheckpointOptions) normalize() (checkpointConfig, error) {
	cfg := checkpointConfig{
		bufferSize: DefaultCheckpointBufferSize,
		fileMode:   0o600,
	}
	if o == nil {
		return cfg, nil
	}
	switch {
	case o.BufferSize == 0:
		// keep default
	case o.BufferSize < 0:
		return cfg, fmt.Errorf("%w: BufferSize must be positive or zero (default), got %d", ErrCheckpointOption, o.BufferSize)
	default:
		cfg.bufferSize = o.BufferSize
	}
	if o.FileMode != 0 {
		cfg.fileMode = o.FileMode.Perm()
	}
	cfg.onProgress = o.OnProgress
	return cfg, nil
}

// ExportCheckpoint streams a consistent, cancellable checkpoint of the
// database at target.
//
// The checkpoint captures the committed state of a single read-only
// transaction: every committed key/value pair, bucket (including nested
// buckets and empty buckets), bucket sequence and deletion is reproduced
// exactly. Writes committed concurrently after the snapshot began are not
// included; source database writes remain available for the whole duration
// of the export (the export only takes a read transaction).
//
// The target path must not already exist; use VerifyCheckpoint to validate an
// existing checkpoint and remove or choose another path to re-export. On
// success the returned *CheckpointInfo contains the SHA-256 digest and the
// manifest path; the target file itself is directly openable read-only.
//
// Cancellation via ctx aborts the export and cleans up all partial files;
// the returned error wraps ErrCheckpointCanceled and context.Canceled (or
// context.DeadlineExceeded). Pass context.Background when cancellation is
// not needed.
//
// ExportCheckpoint is safe to call concurrently with other readers and with
// writers on db. Only one export should target the same path at a time.
func (db *DB) ExportCheckpoint(ctx context.Context, target string, opts *CheckpointOptions) (*CheckpointInfo, error) {
	if db == nil {
		return nil, berrors.ErrDatabaseNotOpen
	}
	if target == "" {
		return nil, fmt.Errorf("%w: target path is empty", ErrCheckpointOption)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, checkpointCanceledError(err)
	}

	manifestPath := target + CheckpointManifestSuffix
	dir := filepath.Dir(target)

	// Never overwrite an existing checkpoint image or manifest. This is the
	// first half of the completion boundary: a published checkpoint is
	// immutable and a retry must use a fresh path or explicit cleanup.
	if err := ensureCheckpointTargetAbsent(target); err != nil {
		return nil, err
	}
	if err := ensureCheckpointTargetAbsent(manifestPath); err != nil {
		return nil, err
	}

	// Hold the snapshot read transaction for the entire image copy. beginTx
	// registers tx.meta.Txid() with the freelist so pages visible to this
	// view stay allocated and unmodified under concurrent writes.
	tx, err := db.Begin(false)
	if err != nil {
		return nil, err
	}
	txDone := false
	releaseTx := func() {
		if !txDone {
			txDone = true
			_ = tx.Rollback()
		}
	}
	defer releaseTx()

	totalSize := tx.Size()
	pageSize := tx.db.pageSize
	if pageSize <= 0 {
		return nil, fmt.Errorf("checkpoint export: invalid source page size %d", pageSize)
	}
	if totalSize < int64(pageSize)*2 {
		return nil, fmt.Errorf("checkpoint export: snapshot size %d is smaller than two meta pages (%d)", totalSize, pageSize*2)
	}

	// Temporary image in the target directory so the final publication is a
	// same-filesystem atomic rename.
	imageTmp, err := os.CreateTemp(dir, filepath.Base(target)+checkpointTempPrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("checkpoint export: create temporary image in %q: %w", dir, err)
	}
	imageTmpPath := imageTmp.Name()
	if err := imageTmp.Chmod(cfg.fileMode); err != nil {
		_ = imageTmp.Close()
		_ = os.Remove(imageTmpPath)
		return nil, fmt.Errorf("checkpoint export: set image mode %o: %w", cfg.fileMode, err)
	}

	var manifestTmpPath string
	imagePublished := false
	completed := false
	defer func() {
		if completed {
			return
		}
		// Best-effort cleanup of every artifact this call may have left.
		_ = imageTmp.Close()
		_ = os.Remove(imageTmpPath)
		if manifestTmpPath != "" {
			_ = os.Remove(manifestTmpPath)
		}
		// If the image was renamed into place but the manifest was never
		// published, the target is not a complete checkpoint: remove it so a
		// later export to the same path is not blocked and nobody mistakes
		// the orphan image for a finished checkpoint.
		if imagePublished {
			_ = os.Remove(target)
		}
	}()

	digest := sha256.New()
	buf := make([]byte, cfg.bufferSize)
	if err := writeCheckpointImage(ctx, tx, imageTmp, digest, buf, totalSize, cfg.onProgress); err != nil {
		return nil, err
	}

	// Durably persist the image bytes before recording their digest.
	if err := imageTmp.Sync(); err != nil {
		return nil, fmt.Errorf("checkpoint export: fsync image %q: %w", imageTmpPath, err)
	}
	if err := imageTmp.Close(); err != nil {
		return nil, fmt.Errorf("checkpoint export: close image %q: %w", imageTmpPath, err)
	}

	manifest := checkpointManifest{
		Magic:           CheckpointManifestMagic,
		Version:         CheckpointManifestVersionV1,
		DigestAlgorithm: CheckpointDigestSHA256,
		Digest:          hex.EncodeToString(digest.Sum(nil)),
		Size:            totalSize,
		TxID:            tx.ID(),
		PageSize:        pageSize,
		SourcePath:      db.Path(),
		CreatedAt:       time.Now().UTC(),
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("checkpoint export: encode manifest: %w", err)
	}

	manifestTmp, err := os.CreateTemp(dir, filepath.Base(manifestPath)+checkpointTempPrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("checkpoint export: create temporary manifest in %q: %w", dir, err)
	}
	manifestTmpPath = manifestTmp.Name()
	if _, err := manifestTmp.Write(manifestBytes); err != nil {
		_ = manifestTmp.Close()
		return nil, fmt.Errorf("checkpoint export: write manifest %q: %w", manifestTmpPath, err)
	}
	if err := manifestTmp.Sync(); err != nil {
		_ = manifestTmp.Close()
		return nil, fmt.Errorf("checkpoint export: fsync manifest %q: %w", manifestTmpPath, err)
	}
	if err := manifestTmp.Close(); err != nil {
		return nil, fmt.Errorf("checkpoint export: close manifest %q: %w", manifestTmpPath, err)
	}

	// Publish the image first. The manifest rename below is the completion
	// marker: VerifyCheckpoint only accepts a bundle whose manifest parses
	// and whose image digest matches.
	if err := os.Rename(imageTmpPath, target); err != nil {
		return nil, fmt.Errorf("checkpoint export: publish image to %q: %w", target, err)
	}
	imagePublished = true

	if err := os.Rename(manifestTmpPath, manifestPath); err != nil {
		return nil, fmt.Errorf("checkpoint export: publish manifest to %q: %w", manifestPath, err)
	}
	manifestTmpPath = "" // the temporary path no longer exists

	// Persist the directory entries so the renames survive a power failure.
	// This is best-effort: the file contents and their inodes were already
	// fsynced, and a directory fsync failure does not invalidate the bundle.
	if dirFD, err := os.Open(dir); err == nil {
		if err := dirFD.Sync(); err != nil {
			db.Logger().Warningf("checkpoint export: fsync directory %q failed: %v", dir, err)
		}
		_ = dirFD.Close()
	} else {
		db.Logger().Warningf("checkpoint export: open directory %q for fsync failed: %v", dir, err)
	}

	completed = true
	releaseTx()

	return &CheckpointInfo{
		Path:            target,
		ManifestPath:    manifestPath,
		Magic:           manifest.Magic,
		Version:         manifest.Version,
		DigestAlgorithm: manifest.DigestAlgorithm,
		Digest:          manifest.Digest,
		Size:            manifest.Size,
		TxID:            manifest.TxID,
		PageSize:        manifest.PageSize,
		SourcePath:      manifest.SourcePath,
		CreatedAt:       manifest.CreatedAt,
	}, nil
}

// VerifyCheckpoint validates a checkpoint bundle produced by
// ExportCheckpoint: it reads the manifest at target+CheckpointManifestSuffix,
// streams the target image through SHA-256 with a bounded buffer and compares
// the digest and size. It returns the parsed *CheckpointInfo on success.
//
// A missing or malformed manifest returns an error wrapping
// ErrCheckpointManifest; a missing, truncated or tampered image (or a
// corrupted digest record) returns an error wrapping ErrCheckpointDigest.
// Verification honors ctx for cancellation while hashing.
func VerifyCheckpoint(ctx context.Context, target string) (*CheckpointInfo, error) {
	if target == "" {
		return nil, fmt.Errorf("%w: target path is empty", ErrCheckpointManifest)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	manifestPath := target + CheckpointManifestSuffix
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read manifest %q: %w", ErrCheckpointManifest, manifestPath, err)
	}

	var manifest checkpointManifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&manifest); err != nil {
		return nil, fmt.Errorf("%w: parse %q: %w", ErrCheckpointManifest, manifestPath, err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data in %q", ErrCheckpointManifest, manifestPath)
	}

	if manifest.Magic != CheckpointManifestMagic || manifest.Version != CheckpointManifestVersionV1 {
		return nil, fmt.Errorf("%w: unsupported magic/version in %q (magic=%q version=%d)",
			ErrCheckpointManifest, manifestPath, manifest.Magic, manifest.Version)
	}
	if manifest.DigestAlgorithm != CheckpointDigestSHA256 {
		return nil, fmt.Errorf("%w: unsupported digest algorithm %q in %q",
			ErrCheckpointManifest, manifest.DigestAlgorithm, manifestPath)
	}
	recorded, err := hex.DecodeString(manifest.Digest)
	if err != nil || len(recorded) != sha256.Size {
		return nil, fmt.Errorf("%w: malformed sha256 digest %q in %q",
			ErrCheckpointManifest, manifest.Digest, manifestPath)
	}
	if manifest.Size < int64(2*manifest.PageSize) {
		return nil, fmt.Errorf("%w: implausible image size %d in %q",
			ErrCheckpointManifest, manifest.Size, manifestPath)
	}

	fi, err := os.Stat(target)
	if err != nil {
		return nil, fmt.Errorf("%w: stat image %q: %w", ErrCheckpointDigest, target, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: image %q is not a regular file", ErrCheckpointDigest, target)
	}

	f, err := os.Open(target)
	if err != nil {
		return nil, fmt.Errorf("%w: open image %q: %w", ErrCheckpointDigest, target, err)
	}
	defer f.Close()

	h := sha256.New()
	buf := make([]byte, DefaultCheckpointBufferSize)
	var hashed int64
	for {
		if err := ctx.Err(); err != nil {
			return nil, checkpointCanceledError(err)
		}
		n, readErr := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
			hashed += int64(n)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, fmt.Errorf("%w: read image %q: %w", ErrCheckpointDigest, target, readErr)
		}
	}

	if fi.Size() != manifest.Size || hashed != manifest.Size {
		return nil, fmt.Errorf("%w: size mismatch for %q: manifest=%d stat=%d hashed=%d",
			ErrCheckpointDigest, target, manifest.Size, fi.Size(), hashed)
	}
	actual := h.Sum(nil)
	if subtle.ConstantTimeCompare(actual, recorded) != 1 {
		return nil, fmt.Errorf("%w: sha256 of %q does not match manifest %q",
			ErrCheckpointDigest, target, manifestPath)
	}

	return &CheckpointInfo{
		Path:            target,
		ManifestPath:    manifestPath,
		Magic:           manifest.Magic,
		Version:         manifest.Version,
		DigestAlgorithm: manifest.DigestAlgorithm,
		Digest:          manifest.Digest,
		Size:            manifest.Size,
		TxID:            manifest.TxID,
		PageSize:        manifest.PageSize,
		SourcePath:      manifest.SourcePath,
		CreatedAt:       manifest.CreatedAt,
	}, nil
}

// ensureCheckpointTargetAbsent returns an ErrCheckpointExists-wrapped error
// if path already exists. Any other stat error is returned unwrapped.
func ensureCheckpointTargetAbsent(path string) error {
	_, err := os.Stat(path)
	if err == nil {
		return fmt.Errorf("%w: %s", ErrCheckpointExists, path)
	}
	if os.IsNotExist(err) {
		return nil
	}
	return fmt.Errorf("checkpoint export: stat %q: %w", path, err)
}

// checkpointCanceledError wraps both the package sentinel and the context
// error so callers can use errors.Is against either.
func checkpointCanceledError(cause error) error {
	if cause == nil {
		cause = context.Canceled
	}
	return fmt.Errorf("%w: %w", ErrCheckpointCanceled, cause)
}

// writeCheckpointImage streams the exact snapshot image (two synthesized
// meta pages followed by the verbatim data-page range) to w. Every written
// byte is also written to digest. The context is polled before each chunk
// and progress is reported after each successful chunk. The routine is
// adapted from Tx.WriteTo so the emitted image has the same proven layout
// that CopyFile produces.
func writeCheckpointImage(
	ctx context.Context,
	tx *Tx,
	w io.Writer,
	digest hash.Hash,
	buf []byte,
	totalSize int64,
	onProgress func(CheckpointProgress),
) error {
	pageSize := tx.db.pageSize

	// Reuse a single page-sized buffer for both meta pages, mirroring
	// Tx.WriteTo: the same meta content is emitted at slot 0 with the
	// snapshot txid and at slot 1 with the txid decremented, each with a
	// recomputed checksum. A reader selecting the highest valid meta then
	// sees exactly the snapshot view.
	metaBuf := make([]byte, pageSize)
	page := (*common.Page)(unsafe.Pointer(&metaBuf[0]))
	page.SetFlags(common.MetaPageFlag)
	*page.Meta() = *tx.meta

	written := int64(0)
	writeChunk := func(chunk []byte) error {
		if err := ctx.Err(); err != nil {
			return checkpointCanceledError(err)
		}
		if _, err := digest.Write(chunk); err != nil {
			return fmt.Errorf("checkpoint export: hash: %w", err)
		}
		for len(chunk) > 0 {
			if err := ctx.Err(); err != nil {
				return checkpointCanceledError(err)
			}
			n, err := w.Write(chunk)
			if n > 0 {
				chunk = chunk[n:]
				written += int64(n)
			}
			if err != nil {
				return fmt.Errorf("checkpoint export: write image: %w", err)
			}
			if n == 0 {
				return io.ErrShortWrite
			}
		}
		if onProgress != nil {
			onProgress(CheckpointProgress{BytesWritten: written, TotalBytes: totalSize})
		}
		return nil
	}

	// Write meta 0 (snapshot txid).
	page.SetId(0)
	page.Meta().SetChecksum(page.Meta().Sum64())
	if err := writeChunk(metaBuf); err != nil {
		return err
	}

	// Write meta 1 with a lower transaction id.
	page.SetId(1)
	page.Meta().DecTxid()
	page.Meta().SetChecksum(page.Meta().Sum64())
	if err := writeChunk(metaBuf); err != nil {
		return err
	}

	// Copy the data pages from the source file prefix. A SectionReader uses
	// ReadAt (pread), so it does not disturb the source file's shared offset
	// and is safe alongside other readers and the writer.
	dataOffset := int64(pageSize * 2)
	dataSize := totalSize - dataOffset
	src := io.NewSectionReader(tx.db.file, dataOffset, dataSize)

	var dataCopied int64
	for dataCopied < dataSize {
		if err := ctx.Err(); err != nil {
			return checkpointCanceledError(err)
		}
		n, readErr := src.Read(buf)
		if n > 0 {
			if err := writeChunk(buf[:n]); err != nil {
				return err
			}
			dataCopied += int64(n)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) && dataCopied == dataSize {
				break
			}
			return fmt.Errorf("checkpoint export: read source data pages at offset %d: %w",
				dataOffset+dataCopied, readErr)
		}
	}

	if written != totalSize {
		return fmt.Errorf("checkpoint export: wrote %d bytes but snapshot size is %d", written, totalSize)
	}
	return nil
}
