package snapshot

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opencost/opencost/tools/regression/internal/fakeshell"
	"github.com/opencost/opencost/tools/regression/internal/probe"
)

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	command := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"}, args...)...)
	command.Dir = dir
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func write(t *testing.T, root, name, content string) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// repository makes a committed tree: a tracked file, a nested one and an ignored one.
func repository(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	git(t, root, "init", "-q")
	write(t, root, ".gitignore", "ignored.txt\n")
	write(t, root, "a.txt", "alpha")
	write(t, root, "dir/b.txt", "bravo")
	write(t, root, "ignored.txt", "secret")
	git(t, root, "add", ".")
	git(t, root, "commit", "-q", "-m", "init")
	return root
}

func shell(root string) probe.Commander {
	return &probe.Shell{Env: os.Environ(), Dir: root}
}

func capture(t *testing.T, root string) (archive, manifest string, m *Manifest, err error) {
	t.Helper()
	out := t.TempDir()
	archive, manifest = filepath.Join(out, "source.tar"), filepath.Join(out, "source.json")
	m, err = Capture(root, archive, manifest, shell(root))
	return
}

func readArchive(t *testing.T, path string) map[string]*tar.Header {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	headers := map[string]*tar.Header{}
	reader := tar.NewReader(file)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return headers
		}
		if err != nil {
			t.Fatal(err)
		}
		headers[header.Name] = header
	}
}

func TestCaptureArchivesTrackedAndUntrackedButNotIgnoredFiles(t *testing.T) {
	root := repository(t)
	write(t, root, "new.txt", "untracked")
	archive, manifest, m, err := capture(t, root)
	if err != nil {
		t.Fatal(err)
	}
	headers := readArchive(t, archive)
	var names []string
	for _, entry := range m.Files {
		names = append(names, entry.Path)
	}
	if got, want := strings.Join(names, " "), ".gitignore a.txt dir/b.txt new.txt"; got != want {
		t.Fatalf("captured %q, want %q", got, want)
	}
	if len(headers) != len(names) {
		t.Fatalf("archive holds %d entries, manifest %d", len(headers), len(names))
	}
	sum := sha256.Sum256([]byte("alpha"))
	if m.Files[1].SHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("a.txt hash %s does not match its content", m.Files[1].SHA256)
	}
	if !m.WorkingTreeDirty {
		t.Error("an untracked file must mark the working tree dirty")
	}
	var recorded Manifest
	data, _ := os.ReadFile(manifest)
	if err := json.Unmarshal(data, &recorded); err != nil || recorded.Head != m.Head || len(recorded.Files) != 4 || !bytes.HasSuffix(data, []byte("}\n")) {
		t.Errorf("manifest %q does not match the capture: %v", data, err)
	}
}

func TestCaptureOfCleanTreeIsNotDirtyAndIsReproducible(t *testing.T) {
	root := repository(t)
	first, _, m, err := capture(t, root)
	if err != nil || m.WorkingTreeDirty {
		t.Fatalf("clean tree: dirty=%v err=%v", m != nil && m.WorkingTreeDirty, err)
	}
	second, _, _, err := capture(t, root)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := os.ReadFile(first)
	b, _ := os.ReadFile(second)
	if !bytes.Equal(a, b) {
		t.Fatal("two captures of the same tree differ")
	}
	for name, header := range readArchive(t, first) {
		if header.Uid != 0 || header.Gid != 0 || header.Uname != "" || header.Gname != "" || header.ModTime.Unix() != 0 {
			t.Errorf("%s keeps ownership or a time: %+v", name, header)
		}
	}
}

func TestCaptureRecordsSymlinkAndSkipsDeletedTrackedFile(t *testing.T) {
	root := repository(t)
	if err := os.Symlink("a.txt", filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(root, "dir", "b.txt"))
	archive, _, m, err := capture(t, root)
	if err != nil {
		t.Fatal(err)
	}
	if header := readArchive(t, archive)["link"]; header == nil || header.Typeflag != tar.TypeSymlink || header.Linkname != "a.txt" {
		t.Errorf("link archived as %+v", header)
	}
	for _, entry := range m.Files {
		if entry.Path == "link" && entry.Symlink != "a.txt" || entry.Path == "dir/b.txt" {
			t.Errorf("unexpected manifest entry %+v", entry)
		}
	}
}

func TestCaptureRefusals(t *testing.T) {
	root := repository(t)
	outside := t.TempDir()
	existing := filepath.Join(outside, "exists")
	os.WriteFile(existing, nil, 0o644)
	tests := []struct {
		name              string
		archive, manifest string
		want              string
	}{
		{"same file", filepath.Join(outside, "x"), filepath.Join(outside, "x"), "archive and manifest must be different files"},
		{"archive inside tree", filepath.Join(root, "s.tar"), filepath.Join(outside, "m.json"), "snapshot artifacts must be outside the working tree"},
		{"manifest inside tree", filepath.Join(outside, "s.tar"), filepath.Join(root, "dir", "m.json"), "snapshot artifacts must be outside the working tree"},
		{"existing archive", existing, filepath.Join(outside, "m.json"), "snapshot artifacts must not already exist"},
		{"existing manifest", filepath.Join(outside, "s.tar"), existing, "snapshot artifacts must not already exist"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Capture(root, test.archive, test.manifest, shell(root))
			if err == nil || err.Error() != test.want {
				t.Fatalf("error %v, want %q", err, test.want)
			}
		})
	}
}

func TestCaptureRefusesLinkLeavingTreeAndRemovesOutputs(t *testing.T) {
	root := repository(t)
	target := filepath.Join(t.TempDir(), "elsewhere")
	os.WriteFile(target, []byte("x"), 0o644)
	os.Symlink(target, filepath.Join(root, "leak"))
	archive, manifest, _, err := capture(t, root)
	if err == nil || err.Error() != "source link leaves working tree: leak" {
		t.Fatalf("error %v", err)
	}
	for _, path := range []string{archive, manifest} {
		if _, err := os.Lstat(path); err == nil {
			t.Errorf("%s survived a failed capture", path)
		}
	}
}

func TestCaptureRefusesNestedRepositoryEntry(t *testing.T) {
	root := repository(t)
	if err := os.Mkdir(filepath.Join(root, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	git(t, root, "update-index", "--add", "--cacheinfo", "160000,"+strings.Repeat("a", 40)+",sub")
	if _, _, _, err := capture(t, root); err == nil || err.Error() != "unsupported source file type: sub" {
		t.Fatalf("error %v", err)
	}
}

func TestCaptureDetectsChangeOfCommitOrStatusWhileRunning(t *testing.T) {
	for name, second := range map[string]func(command string) probe.Result{
		"new commit":     func(c string) probe.Result { return probe.Result{Stdout: []byte("def456\n")} },
		"changed status": func(c string) probe.Result { return probe.Result{Stdout: []byte(" M a.txt\x00")} },
	} {
		t.Run(name, func(t *testing.T) {
			root := repository(t)
			real := shell(root)
			calls := map[string]int{}
			sh := &fakeshell.Shell{Respond: func(command string) probe.Result {
				calls[command]++
				if calls[command] == 2 && (name == "new commit") == strings.HasPrefix(command, "git rev-parse") {
					return second(command)
				}
				args := strings.Fields(command)
				return real.(*probe.Shell).Try(args...)
			}}
			archive, manifest, _, err := capture2(t, root, sh.Factory()(nil, root))
			if err == nil || err.Error() != "working tree changed while snapshotting" {
				t.Fatalf("error %v", err)
			}
			for _, path := range []string{archive, manifest} {
				if _, err := os.Lstat(path); err == nil {
					t.Errorf("%s survived", path)
				}
			}
		})
	}
}

func capture2(t *testing.T, root string, sh probe.Commander) (archive, manifest string, m *Manifest, err error) {
	t.Helper()
	out := t.TempDir()
	archive, manifest = filepath.Join(out, "source.tar"), filepath.Join(out, "source.json")
	m, err = Capture(root, archive, manifest, sh)
	return
}

func TestRecheckDetectsFileAndLinkChanges(t *testing.T) {
	root := t.TempDir()
	write(t, root, "f", "one")
	os.Symlink("f", filepath.Join(root, "l"))
	sum := sha256.Sum256([]byte("one"))
	entries := []Entry{{Path: "f", SHA256: hex.EncodeToString(sum[:])}, {Path: "l", Symlink: "f"}}
	if err := recheck(root, entries); err != nil {
		t.Fatalf("unchanged tree: %v", err)
	}
	write(t, root, "f", "two")
	if err := recheck(root, entries); err == nil || err.Error() != "source changed while snapshotting: f" {
		t.Errorf("changed file: %v", err)
	}
	os.Remove(filepath.Join(root, "l"))
	os.Symlink("g", filepath.Join(root, "l"))
	write(t, root, "f", "one")
	if err := recheck(root, entries); err == nil || err.Error() != "source link changed while snapshotting: l" {
		t.Errorf("retargeted link: %v", err)
	}
}

func TestAddFileDetectsFileChangedAfterItWasStatted(t *testing.T) {
	root := t.TempDir()
	write(t, root, "f", "one")
	path := filepath.Join(root, "f")
	before, _ := os.Lstat(path)
	write(t, root, "f", "longer content")
	header, _ := tar.FileInfoHeader(before, "")
	header.Name = "f"
	if _, err := addFile(tar.NewWriter(io.Discard), header, path, before); err == nil || err.Error() != "source changed while snapshotting: f" {
		t.Fatalf("error %v", err)
	}
}
