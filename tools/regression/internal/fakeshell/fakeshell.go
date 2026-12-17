// Package fakeshell is a probe.Commander that answers from a script and records each call,
// so a test states what Docker, Go or git said without running them.
package fakeshell

import (
	"errors"
	"strings"
	"sync"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

// Call is one command a step ran, with the environment and directory it ran in.
type Call struct {
	Command string
	Env     []string
	Dir     string
}

// Shell answers each command through Respond; a nil Respond answers success with no output.
type Shell struct {
	mu      sync.Mutex
	Calls   []Call
	Respond func(command string) probe.Result
	env     []string
	dir     string
	root    *Shell
}

// Factory returns a probe.ShellFactory whose shells all record into s.
func (s *Shell) Factory() probe.ShellFactory {
	return func(env []string, dir string) probe.Commander {
		return &Shell{env: env, dir: dir, root: s}
	}
}

func (s *Shell) Try(args ...string) probe.Result {
	owner := s
	if s.root != nil {
		owner = s.root
	}
	command := strings.Join(args, " ")
	owner.mu.Lock()
	owner.Calls = append(owner.Calls, Call{Command: command, Env: s.env, Dir: s.dir})
	owner.mu.Unlock()
	if owner.Respond == nil {
		return probe.Result{}
	}
	return owner.Respond(command)
}

func (s *Shell) Run(args ...string) ([]byte, error) {
	result := s.Try(args...)
	if result.Code != 0 {
		return result.Stdout, errors.New(strings.TrimSpace(string(result.Stderr)))
	}
	return result.Stdout, nil
}

// Commands lists the recorded commands in order.
func (s *Shell) Commands() []string {
	var all []string
	for _, call := range s.Calls {
		all = append(all, call.Command)
	}
	return all
}

// Count is how many recorded commands start with prefix.
func (s *Shell) Count(prefix string) int {
	n := 0
	for _, call := range s.Calls {
		if strings.HasPrefix(call.Command, prefix) {
			n++
		}
	}
	return n
}
