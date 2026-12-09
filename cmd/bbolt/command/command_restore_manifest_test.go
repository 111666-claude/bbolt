package command_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/cmd/bbolt/command"
)

func writeRestoreManifestForCLI(t *testing.T, path string) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	mw := bolt.NewManifestWriter(f)
	require.NoError(t, mw.WriteHeader(6))
	require.NoError(t, mw.WriteBucket([]string{"cli-bucket"}))
	require.NoError(t, mw.WriteRecord([]string{"cli-bucket"}, []byte("k1"), []byte("v1")))
	// Duplicate key: later frame wins.
	require.NoError(t, mw.WriteRecord([]string{"cli-bucket"}, []byte("k1"), []byte("v1-final")))
	require.NoError(t, mw.WriteRecord([]string{"cli-bucket", "nested"}, []byte("k2"), []byte("v2")))
	require.NoError(t, mw.WriteRecord(nil, []byte("root-k"), []byte("root-v")))
	require.NoError(t, mw.Flush())
	require.NoError(t, f.Close())
}

func TestRestoreManifestCommand_Run(t *testing.T) {
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "manifest.bin")
	dbPath := filepath.Join(dir, "db")
	writeRestoreManifestForCLI(t, manifestPath)

	run := func(args ...string) (string, error) {
		rootCmd := command.NewRootCommand()
		stdout := &bytes.Buffer{}
		stderr := &bytes.Buffer{}
		rootCmd.SetOut(stdout)
		rootCmd.SetErr(stderr)
		rootCmd.SetArgs(args)
		err := rootCmd.Execute()
		return stdout.String(), err
	}

	out, err := run("restore-manifest", manifestPath, dbPath,
		"--batch-records", "2", "--batch-bytes-mib", "1", "--progress=false")
	require.NoError(t, err)
	require.Contains(t, out, "restored 5 entries (4 key/value, 1 bucket frames) in")

	verifyCLIRestoredDB(t, dbPath)

	// Re-running the CLI against the same DB is idempotent.
	out, err = run("restore-manifest", manifestPath, dbPath, "--progress=false")
	require.NoError(t, err)
	require.Contains(t, out, "restored 5 entries")
	verifyCLIRestoredDB(t, dbPath)
}

func TestRestoreManifestCommand_MissingManifest(t *testing.T) {
	dir := t.TempDir()
	rootCmd := command.NewRootCommand()
	rootCmd.SetArgs([]string{"restore-manifest", filepath.Join(dir, "missing.bin"), filepath.Join(dir, "db")})
	err := rootCmd.Execute()
	require.Error(t, err)
}

func verifyCLIRestoredDB(t *testing.T, dbPath string) {
	t.Helper()
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("cli-bucket"))
		require.NotNil(t, b)
		require.Equal(t, []byte("v1-final"), b.Get([]byte("k1")))
		nb := b.Bucket([]byte("nested"))
		require.NotNil(t, nb)
		require.Equal(t, []byte("v2"), nb.Get([]byte("k2")))
		// Root-level record from the empty-path frame.
		k, v := tx.Cursor().Seek([]byte("root-k"))
		require.Equal(t, []byte("root-k"), k)
		require.Equal(t, []byte("root-v"), v)
		return nil
	}))
}
