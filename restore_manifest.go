package bbolt

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"
)

// This file implements a streaming, bounded-memory, cancellable bulk restore
// of an ordered logical manifest of buckets and key/value pairs.
//
// The manifest format (see RestoreManifestMagic / ManifestWriter) is a
// length-prefixed binary stream. Every manifest entry is applied, in order,
// through ordinary bbolt bucket operations:
//
//   - a bucket frame ensures a bucket path exists with
//     Bucket.CreateBucketIfNotExists (so empty buckets are restored too);
//   - a key/value frame resolves the bucket path and calls Bucket.Put, so
//     duplicate keys follow the exact same last-write-wins semantics as a
//     sequential Put stream.
//
// Entries are grouped into bounded batches and each batch is applied inside a
// single read-write transaction that is committed with bbolt's normal commit
// path (including its durability syncs). Consequently:
//
//   - a batch is atomic: if applying or committing it fails, the whole batch
//     is rolled back and no part of it becomes visible;
//   - batches already committed are durable and remain visible;
//   - memory use is bounded by the batch limits (BatchMaxRecords and
//     BatchMaxBytes) rather than by the total manifest size;
//   - the stream is cancelled through the context, which is checked between
//     entries and batches; cancelling rolls back the batch currently in
//     flight;
//   - re-running the same manifest against the same database is idempotent
//     (buckets are created if missing and Puts overwrite), which makes
//     retry-after-failure a safe recovery procedure.
//
// The restore is safe to run while other goroutines hold read-only
// transactions (for example concurrent verification scans). bbolt serializes
// read-write transactions, so only one RestoreManifest call should run against
// a DB at a time; other writers may interleave between batches but that is
// the caller's responsibility, exactly as with any other use of DB.Update.

const (
	// RestoreManifestMagic is the 8-byte magic prefix of a restore manifest.
	RestoreManifestMagic = "BBLTRST1"

	// RestoreManifestVersionV1 is the only manifest format version supported.
	RestoreManifestVersionV1 uint16 = 1

	// DefaultRestoreBatchRecords is the default maximum number of manifest
	// entries grouped into one transaction.
	DefaultRestoreBatchRecords = 64_000

	// DefaultRestoreBatchBytes is the default maximum summed decoded size
	// (bucket path names + keys + values) of a batch.
	DefaultRestoreBatchBytes int64 = 16 << 20 // 16 MiB

	// DefaultRestoreFillPercent is the Bucket.FillPercent used while loading.
	// An ordered manifest is appended sequentially, so a full fill produces
	// denser pages and less write amplification than the 0.5 interactive
	// default. This is only a page-splitting hint: it changes neither the
	// logical contents nor the persistence guarantees, and it is not persisted
	// on the bucket.
	DefaultRestoreFillPercent = 1.0

	// restoreManifestBufSize is the decode/encode buffer size.
	restoreManifestBufSize = 256 << 10 // 256 KiB

	// restoreMaxPathComponents bounds the number of nested bucket names in a
	// single frame. It only guards against corrupt length prefixes; legitimate
	// bucket hierarchies are far shallower.
	restoreMaxPathComponents = 1024

	// restoreCtxCheckEvery is how often (in entries) the context is polled
	// inside a batch.
	restoreCtxCheckEvery = 128
)

// Sentinel errors returned by RestoreManifest and the manifest codec.
var (
	// ErrRestoreManifestFormat is returned when the stream does not start
	// with a supported restore manifest header or contains an unknown frame
	// type / implausible length.
	ErrRestoreManifestFormat = errors.New("bbolt: invalid restore manifest format")

	// ErrRestoreManifestTruncated is returned when the manifest ends in the
	// middle of its header or a frame. A truncated trailing frame is never
	// applied because it belongs to a batch that has not committed.
	ErrRestoreManifestTruncated = errors.New("bbolt: restore manifest is truncated")

	// ErrRestoreOption is returned when RestoreOptions contain invalid values.
	ErrRestoreOption = errors.New("bbolt: invalid restore option")
)

// RestoreOptions configures a streaming bounded-batch restore. A nil
// *RestoreOptions uses the defaults.
type RestoreOptions struct {
	// BatchMaxRecords is the maximum number of manifest entries applied in one
	// transaction. A value <= 0 selects DefaultRestoreBatchRecords.
	BatchMaxRecords int

	// BatchMaxBytes bounds the summed decoded byte size of the bucket path
	// names, keys and values accumulated in one batch. A value <= 0 selects
	// DefaultRestoreBatchBytes.
	//
	// A single entry larger than this limit is still applied by itself (a
	// value cannot be split across transactions); the limit bounds the common
	// case and the batch working set.
	BatchMaxBytes int64

	// MaxBatchAttempts is the number of attempts made for each batch
	// transaction (including the first). The default (0 or 1) means no
	// in-call retries: a failed batch aborts RestoreManifest and the caller
	// can re-run the whole manifest, which is idempotent. Values > 1 retry a
	// rolled-back batch with exponential backoff; context cancellation is
	// never retried.
	MaxBatchAttempts int

	// RetryBackoff is the initial delay between batch attempts; the delay is
	// doubled after each attempt and capped at one second. A value <= 0
	// selects 20ms.
	RetryBackoff time.Duration

	// FillPercent is assigned to every bucket written by the restore and must
	// be in [0.1, 1.0]. A value of 0 selects DefaultRestoreFillPercent.
	FillPercent float64

	// OnProgress, if non-nil, is called synchronously after each batch is
	// committed with the cumulative RestoreStats. It must not block for long
	// and must not call RestoreManifest on the same DB. Read-only checks
	// (db.View) are safe.
	OnProgress func(RestoreStats)
}

// RestoreStats describes the committed progress and final result of a
// RestoreManifest call. The same struct is passed to RestoreOptions.OnProgress.
type RestoreStats struct {
	// Batches is the number of batch transactions successfully committed.
	Batches int64

	// Entries is the total number of manifest entries contained in committed
	// batches (both key/value and bucket frames).
	Entries int64

	// KVEntries is the number of committed key/value frames.
	KVEntries int64

	// BucketEntries is the number of committed bucket-only frames.
	BucketEntries int64

	// PayloadBytes is the summed decoded size of path names, keys and values
	// in committed entries.
	PayloadBytes int64

	// LastTxID is the transaction id of the last committed batch.
	LastTxID int
}

// restoreConfig is the normalized, validated options used by the engine.
type restoreConfig struct {
	maxRecords int
	maxBytes   int64
	attempts   int
	backoff    time.Duration
	fill       float64
	onProgress func(RestoreStats)
}

func (o *RestoreOptions) normalize() (restoreConfig, error) {
	c := restoreConfig{
		maxRecords: DefaultRestoreBatchRecords,
		maxBytes:   DefaultRestoreBatchBytes,
		attempts:   1,
		backoff:    20 * time.Millisecond,
		fill:       DefaultRestoreFillPercent,
	}
	if o != nil {
		if o.BatchMaxRecords > 0 {
			c.maxRecords = o.BatchMaxRecords
		}
		if o.BatchMaxBytes > 0 {
			c.maxBytes = o.BatchMaxBytes
		}
		if o.MaxBatchAttempts > 0 {
			c.attempts = o.MaxBatchAttempts
		}
		if o.RetryBackoff > 0 {
			c.backoff = o.RetryBackoff
		}
		if o.FillPercent != 0 {
			if o.FillPercent < minFillPercent || o.FillPercent > maxFillPercent {
				return c, fmt.Errorf("%w: FillPercent must be in [%g, %g], got %g",
					ErrRestoreOption, minFillPercent, maxFillPercent, o.FillPercent)
			}
			c.fill = o.FillPercent
		}
		c.onProgress = o.OnProgress
	}
	return c, nil
}

// RestoreManifest streams an ordered restore manifest from r into the
// database. The manifest must have been written by ManifestWriter (or use the
// documented binary framing).
//
// It returns the cumulative stats of committed batches; when an error is
// returned the stats describe exactly the batches that committed before the
// failure. The current (failed or cancelled) batch is never partially
// visible. RestoreManifest is safe for concurrent use with read-only
// transactions on db.
func (db *DB) RestoreManifest(ctx context.Context, r io.Reader, opts *RestoreOptions) (*RestoreStats, error) {
	if db == nil {
		return nil, ErrDatabaseNotOpen
	}
	if r == nil {
		return nil, fmt.Errorf("%w: nil manifest reader", ErrRestoreOption)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := opts.normalize()
	if err != nil {
		return nil, err
	}

	rr := &manifestRestorer{
		db:  db,
		ctx: ctx,
		cfg: cfg,
		dec: newManifestDecoder(r),
	}
	return rr.run()
}

// restoreEntry is one decoded manifest frame. Slices are owned by the entry
// and remain valid until the batch transaction that applies the entry has
// finished.
type restoreEntry struct {
	// path is the sequence of bucket names from the root bucket. An empty
	// path targets the database root bucket.
	path []string
	key  []byte
	val  []byte
	// bucketOnly is true for a bucket frame (ensure path exists, no Put).
	bucketOnly bool
}

func (e *restoreEntry) size() int64 {
	var n int64 = int64(len(e.key) + len(e.val))
	for _, p := range e.path {
		n += int64(len(p))
	}
	return n
}

// manifestRestorer drives the decode -> batch -> commit loop.
type manifestRestorer struct {
	db         *DB
	ctx        context.Context
	cfg        restoreConfig
	dec        *manifestDecoder
	stats      RestoreStats
	batch      []restoreEntry
	batchBytes int64
	batchSeq   int64
}

func (r *manifestRestorer) run() (*RestoreStats, error) {
	if err := r.dec.readHeader(); err != nil {
		return &r.stats, err
	}

	for {
		e, err := r.dec.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return &r.stats, err
		}

		entryBytes := e.size()
		// Flush a full batch before appending when either limit is reached.
		// A single oversized entry starts its own batch because the current
		// batch is empty here.
		if len(r.batch) > 0 &&
			(len(r.batch) >= r.cfg.maxRecords || r.batchBytes+entryBytes > r.cfg.maxBytes) {
			if err := r.flush(); err != nil {
				return &r.stats, err
			}
		}
		r.batch = append(r.batch, *e)
		r.batchBytes += entryBytes
	}

	if err := r.flush(); err != nil {
		return &r.stats, err
	}
	return &r.stats, nil
}

// flush applies and commits the accumulated batch. It is a no-op for an empty
// batch.
func (r *manifestRestorer) flush() error {
	if len(r.batch) == 0 {
		return nil
	}
	r.batchSeq++
	seq := r.batchSeq
	entries := r.batch

	var lastErr error
	backoff := r.cfg.backoff
	for attempt := 1; attempt <= r.cfg.attempts; attempt++ {
		if err := r.ctx.Err(); err != nil {
			return err
		}

		txID, err := commitRestoreBatch(r.db, r.ctx, entries, r.cfg.fill)
		if err == nil {
			r.stats.Batches++
			r.stats.LastTxID = txID
			for i := range entries {
				e := &entries[i]
				r.stats.Entries++
				r.stats.PayloadBytes += e.size()
				if e.bucketOnly {
					r.stats.BucketEntries++
				} else {
					r.stats.KVEntries++
				}
			}
			if r.cfg.onProgress != nil {
				r.cfg.onProgress(r.stats)
			}
			// Release the decoded byte slices referenced by the reused backing
			// array before the next batch reuses it.
			clear(entries)
			r.batch = entries[:0]
			r.batchBytes = 0
			return nil
		}
		lastErr = err

		if r.ctx.Err() != nil {
			return r.ctx.Err()
		}
		if attempt < r.cfg.attempts {
			select {
			case <-r.ctx.Done():
				return r.ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < time.Second {
				backoff *= 2
				if backoff > time.Second {
					backoff = time.Second
				}
			}
		}
	}

	return fmt.Errorf("bbolt: restore batch %d failed after %d attempt(s): %w",
		seq, r.cfg.attempts, lastErr)
}

// commitRestoreBatch runs one batch in a fresh read-write transaction and
// commits it. Any error rolls the transaction back; a failed Commit has
// already performed bbolt's internal physical rollback, and the deferred
// Rollback is then a no-op.
func commitRestoreBatch(db *DB, ctx context.Context, entries []restoreEntry, fillPercent float64) (txID int, err error) {
	tx, err := db.Begin(true)
	if err != nil {
		return 0, err
	}
	txID = tx.ID()

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err = applyRestoreEntries(ctx, tx, entries, fillPercent); err != nil {
		return txID, err
	}
	if err = tx.Commit(); err != nil {
		return txID, err
	}
	committed = true
	return txID, nil
}

// applyRestoreEntries applies an ordered batch inside tx. Bucket resolution
// uses each Bucket's per-transaction sub-bucket cache so the common
// single-bucket workload pays a single map lookup per entry instead of
// re-walking and re-cloning the path.
func applyRestoreEntries(ctx context.Context, tx *Tx, entries []restoreEntry, fillPercent float64) error {
	for i := range entries {
		if i%restoreCtxCheckEvery == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}

		e := &entries[i]
		b, err := restoreBucketForPath(tx, e.path, fillPercent)
		if err != nil {
			return err
		}
		if e.bucketOnly {
			continue
		}
		if err := b.Put(e.key, e.val); err != nil {
			return err
		}
	}
	return nil
}

// restoreBucketForPath returns the bucket addressed by path, creating any
// missing nested buckets with CreateBucketIfNotExists semantics. An empty
// path returns the transaction root bucket.
func restoreBucketForPath(tx *Tx, path []string, fillPercent float64) (*Bucket, error) {
	cur := tx.root
	cur.FillPercent = fillPercent

	for _, name := range path {
		// Fast path: the per-transaction sub-bucket cache. The string([]byte)
		// map lookup is allocation-free for the common case.
		if child := cur.buckets[string(name)]; child != nil {
			cur = child
			cur.FillPercent = fillPercent
			continue
		}

		child, err := cur.CreateBucketIfNotExists([]byte(name))
		if err != nil {
			return nil, err
		}
		child.FillPercent = fillPercent
		cur = child
	}
	return cur, nil
}

// manifestDecoder decodes the length-prefixed restore manifest stream.
type manifestDecoder struct {
	r *bufio.Reader
}

func newManifestDecoder(r io.Reader) *manifestDecoder {
	return &manifestDecoder{r: bufio.NewReaderSize(r, restoreManifestBufSize)}
}

// readFull fills buf exactly or returns a wrapped truncation error. Raw
// reader errors (for example an injected I/O failure) are returned as-is.
func (d *manifestDecoder) readFull(buf []byte) error {
	_, err := io.ReadFull(d.r, buf)
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %v", ErrRestoreManifestTruncated, err)
	}
	return err
}

func (d *manifestDecoder) readUint32() (uint32, error) {
	var b [4]byte
	if err := d.readFull(b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b[:]), nil
}

func (d *manifestDecoder) readBytes(n uint32, limit int) ([]byte, error) {
	if int(n) > limit {
		return nil, fmt.Errorf("%w: length %d exceeds limit %d", ErrRestoreManifestFormat, n, limit)
	}
	b := make([]byte, n)
	if err := d.readFull(b); err != nil {
		return nil, err
	}
	return b, nil
}

// readHeader validates the fixed 24-byte manifest header.
func (d *manifestDecoder) readHeader() error {
	var h [24]byte
	if err := d.readFull(h[:]); err != nil {
		return err
	}
	if string(h[:8]) != RestoreManifestMagic {
		return fmt.Errorf("%w: bad magic %q", ErrRestoreManifestFormat, h[:8])
	}
	version := binary.BigEndian.Uint16(h[8:10])
	if version != RestoreManifestVersionV1 {
		return fmt.Errorf("%w: unsupported version %d", ErrRestoreManifestFormat, version)
	}
	// h[10:12] flags (reserved, must be zero for v1), h[12:20] total entry
	// hint (unused for streaming validation), h[20:24] reserved.
	if binary.BigEndian.Uint16(h[10:12]) != 0 {
		return fmt.Errorf("%w: unsupported flags %d", ErrRestoreManifestFormat, binary.BigEndian.Uint16(h[10:12]))
	}
	return nil
}

// next decodes the next frame. io.EOF is returned at a clean end of stream.
func (d *manifestDecoder) next() (*restoreEntry, error) {
	var typeBuf [1]byte
	n, err := d.r.Read(typeBuf[:])
	if n == 0 {
		if errors.Is(err, io.EOF) || err == nil {
			return nil, io.EOF
		}
		return nil, err
	}

	e := &restoreEntry{}
	switch restoreFrameType(typeBuf[0]) {
	case restoreFrameKV:
		// Key/value frames decode the common path plus key/value below.
	case restoreFrameBucket:
		e.bucketOnly = true
	default:
		return nil, fmt.Errorf("%w: unknown frame type %d", ErrRestoreManifestFormat, typeBuf[0])
	}

	pathCount, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	if pathCount > restoreMaxPathComponents {
		return nil, fmt.Errorf("%w: bucket path depth %d exceeds %d",
			ErrRestoreManifestFormat, pathCount, restoreMaxPathComponents)
	}
	e.path = make([]string, 0, pathCount)
	for i := uint32(0); i < pathCount; i++ {
		nameLen, err := d.readUint32()
		if err != nil {
			return nil, err
		}
		name, err := d.readBytes(nameLen, MaxKeySize)
		if err != nil {
			return nil, err
		}
		if len(name) == 0 {
			return nil, fmt.Errorf("%w: empty bucket name in path", ErrRestoreManifestFormat)
		}
		e.path = append(e.path, string(name))
	}

	if e.bucketOnly {
		return e, nil
	}

	keyLen, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	e.key, err = d.readBytes(keyLen, MaxKeySize)
	if err != nil {
		return nil, err
	}
	if len(e.key) == 0 {
		return nil, fmt.Errorf("%w: empty key", ErrRestoreManifestFormat)
	}

	valLen, err := d.readUint32()
	if err != nil {
		return nil, err
	}
	// MaxValueSize is 2^31-2 and fits in uint32.
	e.val, err = d.readBytes(valLen, MaxValueSize)
	if err != nil {
		return nil, err
	}
	return e, nil
}

type restoreFrameType byte

const (
	restoreFrameKV     restoreFrameType = 1
	restoreFrameBucket restoreFrameType = 2
)

// ManifestWriter writes a RestoreManifestFormat v1 stream. It buffers writes;
// call Flush (or close the underlying sink appropriately) after the last
// frame. The writer is not safe for concurrent use.
type ManifestWriter struct {
	w *bufio.Writer
}

// NewManifestWriter wraps w as a manifest encoder.
func NewManifestWriter(w io.Writer) *ManifestWriter {
	return &ManifestWriter{w: bufio.NewWriterSize(w, restoreManifestBufSize)}
}

// WriteHeader writes the manifest header. totalEntries is an optional hint
// (the number of frames that will follow); pass 0 when unknown. The restore
// path does not require the hint to be exact.
func (mw *ManifestWriter) WriteHeader(totalEntries uint64) error {
	var h [24]byte
	copy(h[:8], RestoreManifestMagic)
	binary.BigEndian.PutUint16(h[8:10], RestoreManifestVersionV1)
	// flags h[10:12] = 0
	binary.BigEndian.PutUint64(h[12:20], totalEntries)
	// reserved h[20:24] = 0
	_, err := mw.w.Write(h[:])
	return err
}

// WriteBucket writes a bucket frame ensuring the bucket path exists.
func (mw *ManifestWriter) WriteBucket(path []string) error {
	return mw.writeFrame(restoreFrameBucket, path, nil, nil)
}

// WriteRecord writes a key/value frame addressed to the bucket path. An empty
// path addresses the database root bucket.
func (mw *ManifestWriter) WriteRecord(path []string, key, value []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: empty key", ErrRestoreOption)
	}
	if len(key) > MaxKeySize {
		return fmt.Errorf("%w: key length %d exceeds MaxKeySize %d", ErrRestoreOption, len(key), MaxKeySize)
	}
	if len(value) > MaxValueSize {
		return fmt.Errorf("%w: value length %d exceeds MaxValueSize %d", ErrRestoreOption, len(value), MaxValueSize)
	}
	return mw.writeFrame(restoreFrameKV, path, key, value)
}

// Flush flushes buffered encoded bytes to the underlying writer.
func (mw *ManifestWriter) Flush() error {
	return mw.w.Flush()
}

func (mw *ManifestWriter) writeFrame(typ restoreFrameType, path []string, key, value []byte) error {
	if len(path) > restoreMaxPathComponents {
		return fmt.Errorf("%w: bucket path depth %d exceeds %d",
			ErrRestoreOption, len(path), restoreMaxPathComponents)
	}
	for _, name := range path {
		if len(name) == 0 {
			return fmt.Errorf("%w: empty bucket name", ErrRestoreOption)
		}
		if len(name) > MaxKeySize {
			return fmt.Errorf("%w: bucket name length %d exceeds MaxKeySize %d",
				ErrRestoreOption, len(name), MaxKeySize)
		}
	}

	var buf [4]byte
	if err := mw.w.WriteByte(byte(typ)); err != nil {
		return err
	}
	binary.BigEndian.PutUint32(buf[:], uint32(len(path)))
	if _, err := mw.w.Write(buf[:]); err != nil {
		return err
	}
	for _, name := range path {
		binary.BigEndian.PutUint32(buf[:], uint32(len(name)))
		if _, err := mw.w.Write(buf[:]); err != nil {
			return err
		}
		if _, err := mw.w.WriteString(name); err != nil {
			return err
		}
	}

	if typ == restoreFrameBucket {
		return nil
	}

	binary.BigEndian.PutUint32(buf[:], uint32(len(key)))
	if _, err := mw.w.Write(buf[:]); err != nil {
		return err
	}
	if _, err := mw.w.Write(key); err != nil {
		return err
	}
	binary.BigEndian.PutUint32(buf[:], uint32(len(value)))
	if _, err := mw.w.Write(buf[:]); err != nil {
		return err
	}
	if _, err := mw.w.Write(value); err != nil {
		return err
	}
	return nil
}
