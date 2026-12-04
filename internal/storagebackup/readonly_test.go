package storagebackup_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/oteldb/storage"
	backendfile "github.com/oteldb/storage/backend/file"

	"github.com/oteldb/oteldb/internal/storagebackend"
	"github.com/oteldb/oteldb/internal/storagebackup"
)

// openFileStore opens a durable engine over dir, laid out like a node's, with no maintenance loop
// so nothing happens on a timer.
func openFileStore(tb testing.TB, dir string) *storage.Storage {
	tb.Helper()

	cfg := storagebackend.Config{Backend: "file", Dir: dir}
	layout, err := cfg.Layout()
	require.NoError(tb, err)

	fb, err := backendfile.New(layout.Parts)
	require.NoError(tb, err)

	store, err := storage.Open(tb.Context(), storage.Options{},
		storage.WithBackend(fb),
		storage.WithWALDir(layout.WAL),
		storage.WithFlushInterval(-1),
	)
	require.NoError(tb, err)
	return store
}

// liveNodeDir builds a data directory with flushed parts and pending WAL data.
func liveNodeDir(tb testing.TB) string {
	tb.Helper()

	dir := tb.TempDir()

	flushed := openFileStore(tb, dir)
	writeSample(tb, flushed)
	require.NoError(tb, flushed.Close(context.WithoutCancel(tb.Context())))

	unflushed := openFileStore(tb, dir)
	writeSample(tb, unflushed)
	tb.Cleanup(func() {
		require.NoError(tb, unflushed.Close(context.WithoutCancel(tb.Context())))
	})

	return dir
}

// treeState fingerprints every file under dir, so any write — a new part, a rewritten bucket index,
// a WAL checkpoint — shows up as a difference.
func treeState(tb testing.TB, dir string) map[string]string {
	tb.Helper()

	out := map[string]string{}
	require.NoError(tb, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		return nil
	}))
	return out
}

func TestBackupDoesNotWriteToDataDir(t *testing.T) {
	t.Parallel()

	lg := zaptest.NewLogger(t)
	dir := liveNodeDir(t)

	// An unreferenced part object, as left by an interrupted flush.
	orphan := filepath.Join(dir, "parts", "default", "logs", "01M1FGJ51CVRFV96490N2AD7AH", "c", "0")
	require.NoError(t, os.MkdirAll(filepath.Dir(orphan), 0o750))
	require.NoError(t, os.WriteFile(orphan, []byte("unreferenced"), 0o600))

	before := treeState(t, dir)

	back, stop, err := storagebackup.OpenEngine(t.Context(), storagebackup.EngineConfig{
		Dir:      dir,
		ReadOnly: true,
	}, lg)
	require.NoError(t, err)
	t.Cleanup(func() {
		if stop != nil {
			require.NoError(t, stop(context.WithoutCancel(t.Context())))
		}
	})
	require.FileExists(t, orphan, "open must leave unreferenced objects alone")

	store := back.Store()
	require.NotNil(t, store)

	stats, err := storagebackup.NewBackup(store, lg, backupOptions()).Create(t.Context(), t.TempDir())
	require.NoError(t, err)
	require.Positive(t, stats.Rows, "the backup must have read the flushed parts")
	err = stop(context.WithoutCancel(t.Context()))
	stop = nil
	require.NoError(t, err)

	require.Equal(t, before, treeState(t, dir), "a backup must not write to the data directory")
}

func TestBackupDoesNotCreateSource(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "missing")
	_, stop, err := storagebackup.OpenEngine(t.Context(), storagebackup.EngineConfig{
		Dir:      dir,
		ReadOnly: true,
	}, zaptest.NewLogger(t))
	if stop != nil {
		require.NoError(t, stop(context.WithoutCancel(t.Context())))
	}
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.NoDirExists(t, dir)
}
