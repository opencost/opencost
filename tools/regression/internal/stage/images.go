// Package stage downloads and prepares the pinned inputs the offline regression probes need.
package stage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/opencost/opencost/tools/regression/internal/probe"
)

const (
	KwokBase = "https://github.com/kubernetes-sigs/kwok/releases/download"
	KubeBase = "https://dl.k8s.io/release"
)

// ImageOptions say where the pinned binaries go and which Docker daemon pulls the images.
type ImageOptions struct {
	Root       string // tools/regression, which holds versions.json
	DockerHost string
	Output     string
	// LinuxArch is the container architecture; empty means the host's.
	LinuxArch string
	HostOS    string
	HostArch  string
	HTTP      *http.Client
	KwokBase  string
	KubeBase  string
	NewShell  probe.ShellFactory
	Stdout    io.Writer
}

// download is one pinned file and where it is staged.
type download struct{ url, checksum, name string }

// StageImages downloads kwokctl and kubectl for the host and for Linux containers, each checked
// against its pinned SHA-256, and pulls the pinned images with an empty Docker credential
// configuration. Nothing is written to Output unless every download and pull succeeded.
func StageImages(ctx context.Context, o ImageOptions) error {
	if !strings.HasPrefix(o.DockerHost, "unix://") {
		return errors.New("docker-host must be a local Unix socket URI")
	}
	versions, err := probe.LoadVersions(o.Root)
	if err != nil {
		return err
	}
	machine := map[string]string{"arm64": "arm64", "amd64": "amd64"}[o.HostArch]
	target := o.HostOS + "-" + machine
	hostKwok, ok := versions.Kwokctl.SHA256[target]
	if !ok || machine == "" {
		return fmt.Errorf("unsupported kwokctl platform: %s", target)
	}
	linuxArch := o.LinuxArch
	if linuxArch == "" {
		linuxArch = machine
	}
	if linuxArch != "amd64" && linuxArch != "arm64" {
		return fmt.Errorf("invalid linux-arch %q", linuxArch)
	}
	kwokBase, kubeBase := or(o.KwokBase, KwokBase), or(o.KubeBase, KubeBase)
	kwok, kube := versions.Kwokctl.Version, versions.Kubectl.Version
	downloads := []download{
		{fmt.Sprintf("%s/%s/kwokctl-%s", kwokBase, kwok, target), hostKwok, "kwokctl"},
		{fmt.Sprintf("%s/%s/bin/%s/%s/kubectl", kubeBase, kube, o.HostOS, machine), versions.Kubectl.SHA256[target], "kubectl"},
		{fmt.Sprintf("%s/%s/bin/linux/%s/kubectl", kubeBase, kube, linuxArch), versions.Kubectl.SHA256["linux-"+linuxArch], "kubectl-linux"},
		{fmt.Sprintf("%s/%s/kwokctl-linux-%s", kwokBase, kwok, linuxArch), versions.Kwokctl.SHA256["linux-"+linuxArch], "kwokctl-linux"},
	}
	for _, d := range downloads {
		if d.checksum == "" {
			return fmt.Errorf("versions.json pins no SHA-256 for %s", d.name)
		}
	}
	if err := os.MkdirAll(o.Output, 0o755); err != nil {
		return err
	}
	for _, d := range downloads {
		if _, err := os.Lstat(filepath.Join(o.Output, d.name)); err == nil {
			return fmt.Errorf("refusing to overwrite %s", filepath.Join(o.Output, d.name))
		}
	}
	temporary, err := os.MkdirTemp("", "opencost-regression-stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temporary)
	client := o.HTTP
	if client == nil {
		client = &http.Client{Timeout: 120 * time.Second}
	}
	for _, d := range downloads {
		if err := downloadVerified(ctx, client, d.url, filepath.Join(temporary, d.name), d.checksum); err != nil {
			return err
		}
	}
	configDir := filepath.Join(temporary, "docker-config")
	if err := os.Mkdir(configDir, 0o755); err != nil {
		return err
	}
	docker := o.NewShell(dockerEnv(temporary, configDir, o.DockerHost), "")
	names := make([]string, 0, len(versions.Images))
	for name := range versions.Images {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if _, err := docker.Run("docker", "pull", versions.Images[name]); err != nil {
			return err
		}
	}
	var created []string
	for _, d := range downloads {
		destination := filepath.Join(o.Output, d.name)
		if err := install(filepath.Join(temporary, d.name), destination, &created); err != nil {
			for _, path := range created {
				os.Remove(path)
			}
			return err
		}
	}
	fmt.Fprintln(o.Stdout, "Pinned images and host/Linux kwokctl and kubectl binaries staged")
	return nil
}

func or(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func dockerEnv(home, config, host string) []string {
	return []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "DOCKER_CONFIG=" + config, "DOCKER_HOST=" + host}
}

func install(source, destination string, created *[]string) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755)
	if err != nil {
		return err
	}
	*created = append(*created, destination)
	_, err = file.Write(data)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Chmod(destination, 0o755)
}

func downloadVerified(ctx context.Context, client *http.Client, url, destination, checksum string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("download failed with %s: %s", response.Status, url)
	}
	file, err := os.Create(destination)
	if err != nil {
		return err
	}
	digest := sha256.New()
	_, err = io.Copy(io.MultiWriter(file, digest), response.Body)
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if hex.EncodeToString(digest.Sum(nil)) != checksum {
		return fmt.Errorf("download did not match the pinned SHA-256: %s", url)
	}
	return nil
}
