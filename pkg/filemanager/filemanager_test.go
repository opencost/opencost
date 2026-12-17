package filemanager

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func Test_NewFileManager(t *testing.T) {
	t.Run("file system", func(t *testing.T) {
		// Create File Manager
		tmpPath := filepath.Join(os.TempDir(), fmt.Sprintf("opencost-test-file-manager-%d", rand.Int31()))
		defer os.Remove(tmpPath) // remove managed file on completion to ensure it does not exist for next run
		fm, err := NewFileManager(tmpPath)
		require.NoError(t, err)

		// Attempt to download Managed file into a new file, this should fail because managed file has not been initalized
		downloadFile, err := os.CreateTemp("", "opencost-test-file-manager-*")
		require.NoError(t, err)
		err = fm.Download(context.TODO(), downloadFile)
		require.ErrorIs(t, err, ErrNotFound)

		// Create a file and add content to it
		uploadFile, err := os.CreateTemp("", "opencost-test-file-manager-*")
		require.NoError(t, err)
		_, err = uploadFile.WriteString("test-content")
		require.NoError(t, err)

		// Upload file to managed file
		err = fm.Upload(context.TODO(), uploadFile)
		require.NoError(t, err)

		// Download managed file to original file
		err = fm.Download(context.TODO(), downloadFile)
		require.NoError(t, err)

		// Check that content matches
		_, err = downloadFile.Seek(0, io.SeekStart)
		require.NoError(t, err)
		data, err := io.ReadAll(downloadFile)
		require.NoError(t, err)
		require.Equal(t, "test-content", string(data))
	})
}

// The local export is written through a temporary file in the export directory, which is renamed
// over the target and leaves nothing else behind.
func TestSystemFileUploadLeavesOnlyTheTarget(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "export.csv")
	fm := NewSystemFile(target)

	for _, content := range []string{"first", "second"} {
		src, err := os.CreateTemp(t.TempDir(), "upload-*")
		require.NoError(t, err)
		_, err = src.WriteString(content)
		require.NoError(t, err)
		require.NoError(t, fm.Upload(context.TODO(), src))
		src.Close()

		got, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, content, string(got))
	}

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the export file may remain in the export directory")
}

func TestSystemFileUploadMissingDirectory(t *testing.T) {
	fm := NewSystemFile(filepath.Join(t.TempDir(), "missing", "export.csv"))
	src, err := os.CreateTemp(t.TempDir(), "upload-*")
	require.NoError(t, err)
	defer src.Close()
	require.Error(t, fm.Upload(context.TODO(), src))
}
