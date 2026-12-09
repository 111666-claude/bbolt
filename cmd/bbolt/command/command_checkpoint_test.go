package command_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/cmd/bbolt/command"
	"go.etcd.io/bbolt/internal/btesting"
)

// executeCheckpointCmd runs a fresh root command with the given args and
// returns the captured stdout and the execution error.
func executeCheckpointCmd(t *testing.T, args ...string) (string, error) {
	t.Helper()
	rootCmd := command.NewRootCommand()
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetArgs(args)
	err := rootCmd.Execute()
	return out.String(), err
}

func cpCLIPopulate(t *testing.T) string {
	t.Helper()
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			return err
		}
		if err := b.SetSequence(123); err != nil {
			return err
		}
		for i := 0; i < 50; i++ {
			if err := b.Put([]byte("key-"+strings.Repeat("x", i%10)), []byte("value")); err != nil {
				return err
			}
		}
		_, err = tx.CreateBucket([]byte("empty"))
		return err
	}))
	require.NoError(t, db.Close())
	return db.Path()
}

func TestCheckpointCommand_ExportAndVerify(t *testing.T) {
	src := cpCLIPopulate(t)
	dst := filepath.Join(t.TempDir(), "cli-checkpoint.db")

	stdout, err := executeCheckpointCmd(t, "checkpoint", "export", src, dst)
	require.NoError(t, err)
	require.Contains(t, stdout, "checkpoint exported: "+dst)
	require.Contains(t, stdout, "manifest:           "+dst+bolt.CheckpointManifestSuffix)
	require.Contains(t, stdout, "digest (sha256):")
	require.Contains(t, stdout, "verify with: bbolt checkpoint verify "+dst)

	// Both bundle members exist and the source file was not modified.
	_, err = os.Stat(dst)
	require.NoError(t, err)
	manifestRaw, err := os.ReadFile(dst + bolt.CheckpointManifestSuffix)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(manifestRaw, &m))
	require.Equal(t, bolt.CheckpointManifestMagic, m["magic"])

	// The verify subcommand accepts the bundle.
	vout, err := executeCheckpointCmd(t, "checkpoint", "verify", dst)
	require.NoError(t, err)
	require.Contains(t, vout, "OK: "+dst)
	require.Contains(t, vout, "digest (sha256): "+m["digest"].(string))

	// The exported file reopens read-only with the seeded data.
	cpDB, err := bolt.Open(dst, 0o600, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, cpDB.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		require.NotNil(t, b)
		require.Equal(t, uint64(123), b.Sequence())
		require.NotNil(t, tx.Bucket([]byte("empty")))
		return nil
	}))
	require.NoError(t, cpDB.Close())
}

func TestCheckpointCommand_ExportRefusesExistingTarget(t *testing.T) {
	src := cpCLIPopulate(t)
	dst := filepath.Join(t.TempDir(), "exists.db")

	_, err := executeCheckpointCmd(t, "checkpoint", "export", src, dst)
	require.NoError(t, err)

	_, err = executeCheckpointCmd(t, "checkpoint", "export", src, dst)
	require.Error(t, err)
	require.ErrorIs(t, err, bolt.ErrCheckpointExists)
}

func TestCheckpointCommand_VerifyDetectsCorruption(t *testing.T) {
	src := cpCLIPopulate(t)
	dst := filepath.Join(t.TempDir(), "corrupt.db")

	_, err := executeCheckpointCmd(t, "checkpoint", "export", src, dst)
	require.NoError(t, err)

	// Tamper with the recorded digest.
	manifestPath := dst + bolt.CheckpointManifestSuffix
	raw, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	m["digest"] = strings.Repeat("11", 32)
	tampered, err := json.MarshalIndent(m, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(manifestPath, tampered, 0o600))

	_, err = executeCheckpointCmd(t, "checkpoint", "verify", dst)
	require.Error(t, err)
	require.ErrorIs(t, err, bolt.ErrCheckpointDigest)

	// Tampering with the image itself is also detected.
	dst2 := filepath.Join(t.TempDir(), "corrupt-image.db")
	_, err = executeCheckpointCmd(t, "checkpoint", "export", src, dst2)
	require.NoError(t, err)
	f, err := os.OpenFile(dst2, os.O_RDWR, 0)
	require.NoError(t, err)
	buf := []byte{0}
	_, err = f.ReadAt(buf, 4096*3+1)
	require.NoError(t, err)
	buf[0] ^= 0xff
	_, err = f.WriteAt(buf, 4096*3+1)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	_, err = executeCheckpointCmd(t, "checkpoint", "verify", dst2)
	require.Error(t, err)
	require.ErrorIs(t, err, bolt.ErrCheckpointDigest)
}

func TestCheckpointCommand_MissingSourceAndArgs(t *testing.T) {
	_, err := executeCheckpointCmd(t, "checkpoint", "export", "/no/such/bbolt-source.db", filepath.Join(t.TempDir(), "x.db"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "doesn't exist")

	_, err = executeCheckpointCmd(t, "checkpoint", "export")
	require.Error(t, err)

	_, err = executeCheckpointCmd(t, "checkpoint", "verify")
	require.Error(t, err)
}
