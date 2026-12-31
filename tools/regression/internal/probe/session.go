package probe

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Session is one running probe cluster: the simulated API server, the internal-only network
// and the helper container from which kubectl and wget reach it.
type Session struct {
	Sh         Commander
	Name       string
	Network    string
	Client     string
	Images     map[string]string
	Temp       string
	Output     string
	Root       string
	RepoRoot   string
	Containers []string
	ImageTags  []string
	Now        func() time.Time
	Sleep      func(time.Duration)
}

func (s *Session) docker(args ...string) ([]byte, error) {
	return s.Sh.Run(append([]string{"docker"}, args...)...)
}

// kubectl runs the pinned Linux kubectl inside the helper container.
func (s *Session) kubectl(args ...string) ([]byte, error) {
	return s.Sh.Run(append([]string{"docker", "exec", s.Client, "/kubectl", "--kubeconfig", "/kubeconfig", "--request-timeout=3s"}, args...)...)
}

func (s *Session) kubectlTry(args ...string) Result {
	return s.Sh.Try(append([]string{"docker", "exec", s.Client, "/kubectl", "--kubeconfig", "/kubeconfig", "--request-timeout=3s"}, args...)...)
}

func (s *Session) readResource(args ...string) (Object, error) {
	out, err := s.kubectl(append(append([]string{"get"}, args...), "-o", "json")...)
	if err != nil {
		return nil, err
	}
	return decodeObject(out)
}

// wget fetches a URL from inside the helper container, which shares the cluster network.
func (s *Session) wget(args ...string) ([]byte, error) {
	return s.Sh.Run(append([]string{"docker", "exec", s.Client, "wget"}, args...)...)
}

func (s *Session) wgetTry(args ...string) Result {
	return s.Sh.Try(append([]string{"docker", "exec", s.Client, "wget"}, args...)...)
}

// create makes a container on the cluster network and tracks it for log capture and removal.
func (s *Session) create(name string, args ...string) error {
	return s.createOn(s.Network, name, args...)
}

func (s *Session) createOn(network, name string, args ...string) error {
	if _, err := s.docker(append([]string{"create", "--name", name, "--network", network}, args...)...); err != nil {
		return err
	}
	s.Containers = append(s.Containers, name)
	return nil
}

func (s *Session) track(name string) { s.Containers = append(s.Containers, name) }

func (s *Session) isRunning(container string) (bool, error) {
	out, err := s.docker("inspect", "--format", "{{.State.Running}}", container)
	return string(trim(out)) == "true", err
}

func (s *Session) logs(container string) Result { return s.Sh.Try("docker", "logs", container) }

func (s *Session) poll(timeout, interval time.Duration, step func() (bool, error)) (bool, error) {
	return poll(s.Now, s.Sleep, timeout, interval, step)
}

func (s *Session) copyTo(source, container, destination string) error {
	_, err := s.docker("cp", source, container+":"+destination)
	return err
}

func (s *Session) write(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o644)
}

func (s *Session) tempPath(parts ...string) string {
	return filepath.Join(append([]string{s.Temp}, parts...)...)
}

func (s *Session) outPath(parts ...string) string {
	return filepath.Join(append([]string{s.Output}, parts...)...)
}

// applyList applies Kubernetes objects through a List manifest copied into the helper container.
func (s *Session) applyList(label string, items any) error {
	path := s.tempPath(label + ".json")
	data, err := marshalJSON(Object{"apiVersion": "v1", "kind": "List", "items": items})
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return err
	}
	if err := s.copyTo(path, s.Client, "/"+label+".json"); err != nil {
		return err
	}
	_, err = s.kubectl("apply", "-f", "/"+label+".json")
	return err
}

// applyListToleratingRace applies a List that the cluster's own controllers may create at the same
// moment, such as a namespace's default service account: kubectl apply reads, finds nothing,
// then loses the create to the controller and reports AlreadyExists. Applying again sees it.
func (s *Session) applyListToleratingRace(label string, items any) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = s.applyList(label, items); err == nil || !strings.Contains(err.Error(), "AlreadyExists") {
			return err
		}
		s.Sleep(time.Second)
	}
	return err
}

func (s *Session) patchNodeStatus(resources any) error {
	patch, err := marshalJSON(Object{"status": Object{"capacity": resources, "allocatable": resources}})
	if err != nil {
		return err
	}
	_, err = s.kubectl("patch", "node", NodeName, "--subresource=status", "--type=merge", "-p", string(patch))
	return err
}

// NodeName is the simulated node every scenario schedules onto.
const NodeName = "node-000000"

func fail(format string, args ...any) error { return fmt.Errorf(format, args...) }
