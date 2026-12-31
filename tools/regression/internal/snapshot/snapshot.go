// Package snapshot captures a reproducible archive of a checked-out source tree and the
// SHA-256 of every file in it.
package snapshot

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

// Entry is one captured file: a regular file with its hash, or a symbolic link with its target.
type Entry struct {
	Path    string `json:"path"`
	SHA256  string `json:"sha256,omitempty"`
	Symlink string `json:"symlink,omitempty"`
}

// Manifest is what the capture records beside the archive.
type Manifest struct {
	Head             string  `json:"head"`
	WorkingTreeDirty bool    `json:"workingTreeDirty"`
	Files            []Entry `json:"files"`
}

// Capture archives every tracked and untracked, not-ignored file under root and writes the
// manifest. Both outputs must be new files outside root. It fails, removing what it wrote, if
// a file, the commit or the working-tree status changes while it runs.
func Capture(root, archivePath, manifestPath string, git probe.Commander) (m *Manifest, err error) {
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	archivePath, manifestPath = absolute(archivePath), absolute(manifestPath)
	if archivePath == manifestPath {
		return nil, errors.New("archive and manifest must be different files")
	}
	for _, path := range []string{archivePath, manifestPath} {
		if inside(root, path) {
			return nil, errors.New("snapshot artifacts must be outside the working tree")
		}
		if _, err := os.Lstat(path); err == nil {
			return nil, errors.New("snapshot artifacts must not already exist")
		}
	}
	head, status, err := state(git)
	if err != nil {
		return nil, err
	}
	listing, err := git.Run("git", "ls-files", "--cached", "--others", "--exclude-standard", "-z")
	if err != nil {
		return nil, err
	}
	var written []string
	defer func() {
		if err != nil {
			for _, path := range written {
				os.Remove(path)
			}
		}
	}()
	archive, err := os.OpenFile(archivePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	written = append(written, archivePath)
	files, err := writeArchive(root, names(listing), archive)
	if err = errors.Join(err, archive.Close()); err != nil {
		return nil, err
	}
	if err := recheck(root, files); err != nil {
		return nil, err
	}
	if h, s, err := state(git); err != nil {
		return nil, err
	} else if h != head || !bytes.Equal(s, status) {
		return nil, errors.New("working tree changed while snapshotting")
	}
	m = &Manifest{Head: head, WorkingTreeDirty: len(status) > 0, Files: files}
	manifest, err := os.OpenFile(manifestPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	written = append(written, manifestPath)
	encoder := json.NewEncoder(manifest)
	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)
	if err = errors.Join(encoder.Encode(m), manifest.Close()); err != nil {
		return nil, err
	}
	return m, nil
}

func state(git probe.Commander) (head string, status []byte, err error) {
	out, err := git.Run("git", "rev-parse", "HEAD")
	if err != nil {
		return "", nil, err
	}
	status, err = git.Run("git", "status", "--porcelain=v1", "-z")
	return strings.TrimSpace(string(out)), status, err
}

func names(listing []byte) []string {
	seen := map[string]bool{}
	var all []string
	for _, name := range strings.Split(string(listing), "\x00") {
		if name != "" && !seen[name] {
			seen[name] = true
			all = append(all, name)
		}
	}
	sort.Strings(all)
	return all
}

// writeArchive writes the tar with ownership and times cleared, so the same tree always
// produces the same bytes.
func writeArchive(root string, names []string, out io.Writer) ([]Entry, error) {
	writer := tar.NewWriter(out)
	var files []Entry
	for _, name := range names {
		source := filepath.Join(root, name)
		before, err := os.Lstat(source)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		link := ""
		if before.Mode()&os.ModeSymlink != 0 {
			if link, err = os.Readlink(source); err != nil {
				return nil, err
			}
			resolved, err := filepath.EvalSymlinks(source)
			if err != nil {
				return nil, err
			}
			if !inside(root, resolved) {
				return nil, fmt.Errorf("source link leaves working tree: %s", name)
			}
		}
		header, err := tar.FileInfoHeader(before, link)
		if err != nil {
			return nil, err
		}
		header.Name = name
		header.Uid, header.Gid, header.Uname, header.Gname = 0, 0, "", ""
		header.ModTime, header.AccessTime, header.ChangeTime = time.Unix(0, 0), time.Time{}, time.Time{}
		header.Format = tar.FormatPAX
		switch {
		case before.Mode().IsRegular():
			digest, err := addFile(writer, header, source, before)
			if err != nil {
				return nil, err
			}
			files = append(files, Entry{Path: name, SHA256: digest})
		case header.Typeflag == tar.TypeSymlink:
			if err := writer.WriteHeader(header); err != nil {
				return nil, err
			}
			files = append(files, Entry{Path: name, Symlink: link})
		default:
			return nil, fmt.Errorf("unsupported source file type: %s", name)
		}
	}
	return files, writer.Close()
}

func addFile(writer *tar.Writer, header *tar.Header, source string, before os.FileInfo) (string, error) {
	stream, err := os.Open(source)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	if err := writer.WriteHeader(header); err != nil {
		return "", err
	}
	digest := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(writer, digest), stream)
	after, err := os.Lstat(source)
	if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return "", fmt.Errorf("source changed while snapshotting: %s", header.Name)
	}
	if copyErr != nil {
		return "", copyErr
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func recheck(root string, files []Entry) error {
	for _, entry := range files {
		source := filepath.Join(root, entry.Path)
		if entry.SHA256 != "" {
			data, err := os.ReadFile(source)
			sum := sha256.Sum256(data)
			if err != nil || hex.EncodeToString(sum[:]) != entry.SHA256 {
				return fmt.Errorf("source changed while snapshotting: %s", entry.Path)
			}
		} else if target, err := os.Readlink(source); err != nil || target != entry.Symlink {
			return fmt.Errorf("source link changed while snapshotting: %s", entry.Path)
		}
	}
	return nil
}

// absolute resolves symbolic links in the part of path that exists, so a link cannot hide
// an output inside the tree.
func absolute(path string) string {
	path, err := filepath.Abs(path)
	if err != nil {
		return path
	}
	if resolved, err := filepath.EvalSymlinks(filepath.Dir(path)); err == nil {
		return filepath.Join(resolved, filepath.Base(path))
	}
	return path
}

func inside(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}
