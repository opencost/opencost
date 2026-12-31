// Package probe drives a disposable KWOK cluster through the docker, kwokctl and kubectl
// command line tools and runs one regression scenario against an OpenCost agent in it.
package probe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Result is the outcome of a command whose failure is an answer rather than an error.
type Result struct {
	Stdout, Stderr []byte
	Code           int
}

// Output is both streams, as the Python probe wrote them into result files.
func (r Result) Output() string { return string(r.Stdout) + string(r.Stderr) }

// Commander runs external programs for a probe. Run fails on a nonzero exit and
// returns standard output; Try reports the exit code instead.
type Commander interface {
	Run(args ...string) ([]byte, error)
	Try(args ...string) Result
}

// Shell runs commands with a fixed environment. The environment is complete: nothing is
// inherited, so a probe cannot reach a Docker daemon or proxy other than the one chosen.
type Shell struct {
	Env    []string
	Dir    string
	Stderr io.Writer
	// Context, when cancelled, kills the command in flight; nil means never.
	Context context.Context
}

func (s *Shell) Try(args ...string) Result {
	var stdout, stderr bytes.Buffer
	ctx := s.Context
	if ctx == nil {
		ctx = context.Background()
	}
	command := exec.CommandContext(ctx, args[0], args[1:]...)
	command.Env = s.Env
	command.Dir = s.Dir
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	result := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	var exit *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exit):
		result.Code = exit.ExitCode()
	default:
		result.Code = -1
		result.Stderr = append(result.Stderr, err.Error()...)
	}
	return result
}

func (s *Shell) Run(args ...string) ([]byte, error) {
	result := s.Try(args...)
	if s.Stderr != nil {
		s.Stderr.Write(result.Stderr)
	}
	if result.Code != 0 {
		return result.Stdout, fmt.Errorf("%s exited with %d: %s", strings.Join(args[:min(len(args), 3)], " "), result.Code, strings.TrimSpace(string(result.Stderr)))
	}
	return result.Stdout, nil
}

// Object is a decoded JSON object.
type Object = map[string]any

func readObject(path string) (Object, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return decodeObject(data)
}

func decodeObject(data []byte) (Object, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value Object
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return value, nil
}

// writeJSON writes indented JSON with a trailing newline.
func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// normalized round-trips a value through JSON so that it holds only the types the
// validators decode, whatever built it.
func normalized(value any) (Object, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var out Object
	return out, json.Unmarshal(data, &out)
}

// dig follows keys through nested objects and returns the string found, or "".
func dig(value any, keys ...string) string {
	for _, key := range keys {
		object, ok := value.(Object)
		if !ok {
			return ""
		}
		value = object[key]
	}
	text, _ := value.(string)
	return text
}

func digAny(value any, keys ...string) any {
	for _, key := range keys {
		object, ok := value.(Object)
		if !ok {
			return nil
		}
		value = object[key]
	}
	return value
}

// poll calls step until it reports done or the timeout passes. It returns false on timeout.
func poll(now func() time.Time, sleep func(time.Duration), timeout, interval time.Duration, step func() (bool, error)) (bool, error) {
	deadline := now().Add(timeout)
	for {
		done, err := step()
		if err != nil || done {
			return done, err
		}
		if !now().Before(deadline) {
			return false, nil
		}
		sleep(interval)
	}
}

// quote percent-encodes like Python's urllib.parse.quote: letters, digits and "_.-~" stay,
// as does every byte of safe.
func quote(text, safe string) string {
	var out strings.Builder
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', strings.IndexByte("_.-~", c) >= 0, strings.IndexByte(safe, c) >= 0:
			out.WriteByte(c)
		default:
			fmt.Fprintf(&out, "%%%02X", c)
		}
	}
	return out.String()
}

func isoSecond(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

func marshalJSON(value any) ([]byte, error) { return json.Marshal(value) }

func trim(b []byte) []byte { return bytes.TrimSpace(b) }

func containsText(haystack, needle string) bool { return strings.Contains(haystack, needle) }

// ShellFactory makes a Commander with a complete environment and working directory, so tests
// can replace every external program a staging step runs.
type ShellFactory func(env []string, dir string) Commander

// ShellFor returns the factory of real shells that stop their command when ctx is cancelled.
func ShellFor(ctx context.Context, stderr io.Writer) ShellFactory {
	return func(env []string, dir string) Commander {
		return &Shell{Env: env, Dir: dir, Stderr: stderr, Context: ctx}
	}
}
