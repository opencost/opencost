// Package offline runs the regression gates inside Docker containers that have no network,
// from a captured source archive and staged inputs.
package offline

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

//go:embed unit.sh
var unitScript string

//go:embed controller.sh
var controllerScript string

// Shells makes the commands of one probe. Run is stopped by an interrupt; Cleanup is not, so
// the containers a cancelled probe left behind are still removed.
type Shells struct {
	Run, Cleanup probe.ShellFactory
}

func token() (string, error) {
	random := make([]byte, 6)
	_, err := rand.Read(random)
	return hex.EncodeToString(random), err
}

// dockerEnv is the whole environment of every docker command: no inherited credentials and
// no daemon other than the dedicated one.
func dockerEnv(home, host string) []string {
	return []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "DOCKER_CONFIG=" + home, "DOCKER_HOST=" + host}
}

func absent(stderr []byte) bool {
	text := strings.ToLower(string(stderr))
	return strings.Contains(text, "no such") || strings.Contains(text, "not found")
}

// removeIfPresent removes a container, image or network that may not exist, and reports a
// failure to inspect or remove one that does.
func removeIfPresent(docker probe.Commander, kind string, remove []string, name string) error {
	inspect := docker.Try("docker", kind, "inspect", name)
	if inspect.Code != 0 {
		if absent(inspect.Stderr) {
			return nil
		}
		return fmt.Errorf("inspecting %s %s: %s", kind, name, strings.TrimSpace(string(inspect.Stderr)))
	}
	if result := docker.Try(append([]string{"docker"}, remove...)...); result.Code != 0 {
		return fmt.Errorf("%s %s: %s", kind, name, strings.TrimSpace(string(result.Stderr)))
	}
	return nil
}

func hasOnlyNoneNetwork(inspection []byte) bool {
	var containers []struct {
		NetworkSettings struct{ Networks map[string]json.RawMessage }
	}
	if json.Unmarshal(inspection, &containers) != nil || len(containers) != 1 {
		return false
	}
	networks := containers[0].NetworkSettings.Networks
	_, none := networks["none"]
	return len(networks) == 1 && none
}

func copyExecutable(source, destination string) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	return os.WriteFile(destination, data, 0o755)
}

func newDirectory(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o755); err != nil {
		return "", err
	}
	return absolute, os.Mkdir(absolute, 0o755)
}

var errChecksFailed = errors.New("checks failed")
