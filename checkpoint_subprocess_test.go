//go:build !windows

package bbolt_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
)

// Re-exec protocol for crash and subprocess-memory tests. A parent test
// re-runs the test binary with -test.run=^TestCheckpointSubprocessHelper$
// and selects the scenario via BBOLT_CP_HELPER_MODE.
const (
	cpHelperEnvMode = "BBOLT_CP_HELPER_MODE"
	cpHelperEnvSrc  = "BBOLT_CP_SRC"
	cpHelperEnvDst  = "BBOLT_CP_DST"

	cpHelperModeCrashMid           = "crash-mid-export"
	cpHelperModeCrashAfterComplete = "crash-after-complete"
	cpHelperModePerfExport         = "perf-export"
	cpHelperModeBaselineOpen       = "baseline-open"

	cpResultPrefix = "CPRESULT "
)

// TestCheckpointSubprocessHelper is the re-exec entry point. When the helper
// environment variable is unset it is an ordinary no-op test.
func TestCheckpointSubprocessHelper(t *testing.T) {
	mode := os.Getenv(cpHelperEnvMode)
	if mode == "" {
		return
	}
	src := os.Getenv(cpHelperEnvSrc)
	dst := os.Getenv(cpHelperEnvDst)
	switch mode {
	case cpHelperModeCrashMid:
		cpHelperCrashMidExport(t, src, dst)
	case cpHelperModeCrashAfterComplete:
		cpHelperCrashAfterComplete(t, src, dst)
	case cpHelperModePerfExport:
		cpHelperPerfExport(t, src, dst)
	case cpHelperModeBaselineOpen:
		cpHelperBaselineOpen(t, src)
	default:
		t.Fatalf("unknown checkpoint helper mode %q", mode)
	}
}

func cpHelperOpenRO(t *testing.T, src string) *bolt.DB {
	t.Helper()
	db, err := bolt.Open(src, 0600, &bolt.Options{ReadOnly: true, PageSize: 4096})
	if err != nil {
		t.Fatalf("helper open source %q: %v", src, err)
	}
	return db
}

// cpHelperCrashMidExport exports with a small buffer so the copy spans many
// chunks; the parent SIGKILLs the process as soon as the temp image appears.
func cpHelperCrashMidExport(t *testing.T, src, dst string) {
	db := cpHelperOpenRO(t, src)
	defer db.Close()
	if _, err := db.ExportCheckpoint(context.Background(), dst, &bolt.CheckpointOptions{BufferSize: 64 << 10}); err != nil {
		fmt.Fprintf(os.Stderr, "crash-mid helper export returned: %v\n", err)
	}
}

// cpHelperCrashAfterComplete exports successfully and then kills itself with
// SIGKILL, simulating a hard crash of the on-call tool immediately after the
// checkpoint was published and synced.
func cpHelperCrashAfterComplete(t *testing.T, src, dst string) {
	db := cpHelperOpenRO(t, src)
	if _, err := db.ExportCheckpoint(context.Background(), dst, nil); err != nil {
		t.Fatalf("helper export: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("helper close: %v", err)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatalf("self SIGKILL: %v", err)
	}
	select {} // unreachable; keeps the process alive until the signal arrives
}

type cpPerfResult struct {
	DurationNs int64  `json:"duration_ns"`
	Bytes      int64  `json:"bytes"`
	Digest     string `json:"digest"`
	// MaxRSSKiB is the helper process's own peak resident set size from
	// getrusage(RUSAGE_SELF), in KiB (Linux units).
	MaxRSSKiB int64 `json:"maxrss_kib"`
}

// cpVmHWMBKiB returns the process peak resident set size from
// /proc/self/status VmHWM, in KiB. We deliberately do not use
// getrusage(RUSAGE_SELF).ru_maxrss here: when this helper is re-exec'd from
// the scale test parent (which builds a half-gigabyte fixture in-process),
// the forked child inherits the parent's rusage high-water mark across
// exec, which reports the parent's ~hundreds of MiB instead of the helper's
// own footprint. VmHWM tracks the post-exec memory map and is accurate.
func cpVmHWMBKiB() int64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				var kb int64
				if _, err := fmt.Sscanf(fields[1], "%d", &kb); err == nil {
					return kb
				}
			}
		}
	}
	return 0
}

func cpHelperPerfExport(t *testing.T, src, dst string) {
	db := cpHelperOpenRO(t, src)
	defer db.Close()
	start := time.Now()
	info, err := db.ExportCheckpoint(context.Background(), dst, nil)
	if err != nil {
		t.Fatalf("perf helper export: %v", err)
	}
	res := cpPerfResult{
		DurationNs: time.Since(start).Nanoseconds(),
		Bytes:      info.Size,
		Digest:     info.Digest,
		MaxRSSKiB:  cpVmHWMBKiB(),
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(cpResultPrefix + string(b))
}

func cpHelperBaselineOpen(t *testing.T, src string) {
	db := cpHelperOpenRO(t, src)
	// Mirror the export's transaction setup cost (meta copy + txid).
	if err := db.View(func(tx *bolt.Tx) error {
		_ = tx.ID()
		return nil
	}); err != nil {
		t.Fatalf("baseline view: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("baseline close: %v", err)
	}
	res := cpPerfResult{MaxRSSKiB: cpVmHWMBKiB()}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(cpResultPrefix + string(b))
}

// cpRunHelper re-executes the test binary in the given helper mode and returns
// its stdout/stderr, the child's Rusage (including peak RSS on Linux) and
// its exit status.
func cpRunHelper(t *testing.T, mode string, extraEnv map[string]string) (string, string, syscall.Rusage, int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCheckpointSubprocessHelper$", "-test.v=false")
	cmd.Env = append(os.Environ(), cpHelperEnvMode+"="+mode)
	for k, v := range extraEnv {
		cmd.Env = append(cmd.Env, k+"="+v)
	}

	outR, outW, err := os.Pipe()
	require.NoError(t, err)
	errR, errW, err := os.Pipe()
	require.NoError(t, err)
	cmd.Stdout = outW
	cmd.Stderr = errW

	require.NoError(t, cmd.Start())
	_ = outW.Close()
	_ = errW.Close()

	var status syscall.WaitStatus
	var ru syscall.Rusage
	_, waitErr := syscall.Wait4(cmd.Process.Pid, &status, 0, &ru)
	require.NoError(t, waitErr)

	stdout, _ := io.ReadAll(outR)
	stderr, _ := io.ReadAll(errR)
	_ = outR.Close()
	_ = errR.Close()

	exitCode := -1
	if status.Exited() {
		exitCode = status.ExitStatus()
	}
	return string(stdout), string(stderr), ru, exitCode
}

func cpParsePerfResult(t *testing.T, stdout string) cpPerfResult {
	t.Helper()
	for _, line := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(line, cpResultPrefix) {
			var res cpPerfResult
			require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(line, cpResultPrefix)), &res))
			return res
		}
	}
	t.Fatalf("no %s result line in helper stdout:\n%s", cpResultPrefix, stdout)
	return cpPerfResult{}
}

// TestExportCheckpoint_CrashDuringExport verifies the crash row of
// acceptance 3: a SIGKILL delivered while the export is streaming leaves no
// manifest-complete checkpoint (VerifyCheckpoint rejects the leftovers), and
// cleaning the partial artifacts and re-exporting to the same path recovers
// the exact snapshot.
func TestExportCheckpoint_CrashDuringExport(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("subprocess SIGKILL crash test is Unix-only")
	}

	dir := t.TempDir()
	src := filepath.Join(dir, "source.db")
	srcDB, err := bolt.Open(src, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	cpSeedRichData(t, srcDB)
	cpSeedFiller(t, srcDB, 32<<20)
	want := cpDumpDB(t, srcDB)
	require.NoError(t, srcDB.Close())

	dst := filepath.Join(dir, "checkpoint.db")
	cmd := exec.Command(os.Args[0], "-test.run=^TestCheckpointSubprocessHelper$", "-test.v=false")
	cmd.Env = append(os.Environ(),
		cpHelperEnvMode+"="+cpHelperModeCrashMid,
		cpHelperEnvSrc+"="+src,
		cpHelperEnvDst+"="+dst,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())

	// Kill the exporter as soon as its temporary image appears.
	tmpPrefix := filepath.Base(dst) + ".tmp-"
	deadline := time.Now().Add(60 * time.Second)
	killed := false
	for time.Now().Before(deadline) && !killed {
		entries, readErr := os.ReadDir(dir)
		if readErr == nil {
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), tmpPrefix) {
					if killErr := cmd.Process.Kill(); killErr != nil {
						t.Fatalf("kill helper: %v", killErr)
					}
					killed = true
					break
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Wait for the process and for os/exec's stderr-copy goroutine to finish
	// before reading the buffer.
	_ = cmd.Wait()
	if !killed {
		t.Fatalf("timed out waiting for the export temporary file; stderr: %s", stderr.String())
	}

	// The hard-crashed attempt must not be accepted as a complete checkpoint.
	_, verifyErr := bolt.VerifyCheckpoint(context.Background(), dst)
	if _, statErr := os.Stat(dst + bolt.CheckpointManifestSuffix); statErr == nil {
		// Extremely unlikely race: the export finished between temp creation
		// and the kill; in that case the bundle must be valid.
		require.NoError(t, verifyErr, "a fully published checkpoint must verify after the crash")
	} else {
		require.Error(t, verifyErr, "incomplete crashed export must fail verification")
	}

	// Recovery: remove every artifact of the crashed attempt and export the
	// same source to the same target path in-process.
	cpRemoveCheckpointArtifacts(t, dir, filepath.Base(dst))
	roDB, err := bolt.Open(src, 0600, &bolt.Options{ReadOnly: true, PageSize: 4096})
	require.NoError(t, err)
	info, err := roDB.ExportCheckpoint(context.Background(), dst, nil)
	require.NoError(t, err)
	require.NoError(t, roDB.Close())

	verified, err := bolt.VerifyCheckpoint(context.Background(), dst)
	require.NoError(t, err)
	require.Equal(t, info.Digest, verified.Digest)

	cpDB, err := bolt.Open(dst, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	got := cpDumpDB(t, cpDB)
	require.True(t, reflect.DeepEqual(want, got), "recovered checkpoint does not match the source snapshot")
	require.NoError(t, cpDB.Close())
	cpCheckCheckpoint(t, dst)
}

// TestExportCheckpoint_CrashAfterCompletion verifies that a hard crash of
// the exporting process after a successful export does not damage the
// checkpoint: the published bundle verifies and reopens with the exact
// snapshot.
func TestExportCheckpoint_CrashAfterCompletion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("subprocess SIGKILL crash test is Unix-only")
	}

	dir := t.TempDir()
	src := filepath.Join(dir, "source.db")
	srcDB, err := bolt.Open(src, 0600, &bolt.Options{PageSize: 4096})
	require.NoError(t, err)
	cpSeedRichData(t, srcDB)
	want := cpDumpDB(t, srcDB)
	require.NoError(t, srcDB.Close())

	dst := filepath.Join(dir, "checkpoint.db")
	stdout, stderr, _, code := cpRunHelper(t, cpHelperModeCrashAfterComplete, map[string]string{
		cpHelperEnvSrc: src,
		cpHelperEnvDst: dst,
	})
	// The helper kills itself with SIGKILL, so Wait4 reports a signal exit
	// (code == -1 via status.Exited() being false).
	if code != -1 {
		t.Fatalf("helper was expected to die from SIGKILL, exit code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}

	info, err := bolt.VerifyCheckpoint(context.Background(), dst)
	require.NoError(t, err, "checkpoint published before the crash must remain verifiable; stderr=%s", stderr)
	require.NotEmpty(t, info.Digest)

	cpDB, err := bolt.Open(dst, 0600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	got := cpDumpDB(t, cpDB)
	require.True(t, reflect.DeepEqual(want, got), "post-crash checkpoint does not match the snapshot")
	require.NoError(t, cpDB.Close())
	cpCheckCheckpoint(t, dst)
}
