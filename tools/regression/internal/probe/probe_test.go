package probe

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These tests own the probe's own rules: what a run refuses to start, and what each check accepts or
// rejects. The Docker-facing steps are exercised with a scripted Commander.

func TestConfigValidate(t *testing.T) {
	valid := func() Config {
		return Config{DockerHost: "unix:///var/run/docker.sock", LinuxArch: "amd64", Scenario: Options{Source: "prometheus", Scenario: "baseline"}}
	}
	with := func(edit func(*Config)) Config {
		cfg := valid()
		edit(&cfg)
		return cfg
	}
	baselined := func(c *Config) { c.Scenario.AgentBinary, c.Scenario.Anchor = "agent", "2026-12-16T00:00:00Z" }
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{"no baseline", valid(), ""},
		{"agent without anchor", with(func(c *Config) { c.Scenario.AgentBinary = "agent" }), "--agent-binary and --anchor must be provided together"},
		{"anchor without agent", with(func(c *Config) { c.Scenario.Anchor = "2026-12-16T00:00:00Z" }), "--agent-binary and --anchor must be provided together"},
		{"omit cpu without baseline", with(func(c *Config) { c.Scenario.OmitCPUUsage = true }), "--omit-cpu-usage requires the Prometheus baseline"},
		{"omit cpu on collector", with(func(c *Config) {
			baselined(c)
			c.Scenario.Source = "collector"
			c.Scenario.CollectorFixture = "f"
			c.Scenario.OmitCPUUsage = true
		}), "--omit-cpu-usage requires the Prometheus baseline"},
		{"collector without fixture", with(func(c *Config) { baselined(c); c.Scenario.Source = "collector" }), "the Collector baseline requires --collector-fixture"},
		{"export without inspect", with(func(c *Config) { baselined(c); c.Scenario.BingenExport = "e" }), "--bingen-export requires --bingen-inspect"},
		{"acquisition without inspect", with(func(c *Config) { c.Scenario.Scenario = "collector-acquisition" }), "collector acquisition requires --bingen-inspect"},
		{"export on other scenario", with(func(c *Config) {
			baselined(c)
			c.Scenario.BingenExport, c.Scenario.BingenInspect, c.Scenario.Scenario = "e", "i", "csv-all"
		}), "--bingen-export requires a baseline or network-cost scenario"},
		{"export on network-cost", with(func(c *Config) {
			baselined(c)
			c.Scenario.BingenExport, c.Scenario.BingenInspect, c.Scenario.Scenario = "e", "i", "network-cost"
		}), ""},
		{"zero collector cpu on prometheus", with(func(c *Config) { baselined(c); c.Scenario.ZeroCollectorCPU = true }), "--zero-collector-cpu requires the Collector baseline"},
		{"csv labels without baseline", with(func(c *Config) { c.Scenario.CSVLabels = true }), "CSV label and restart checks require a baseline"},
		{"restart check without baseline", with(func(c *Config) { c.Scenario.RestartCheck = true }), "CSV label and restart checks require a baseline"},
		{"remote docker host", with(func(c *Config) { c.DockerHost = "tcp://127.0.0.1:2375" }), "docker-host must be a local Unix socket URI"},
		{"bad run id", with(func(c *Config) { c.RunID = "ABCDEF12" }), "run-id must be eight lowercase hexadecimal characters"},
		{"good run id", with(func(c *Config) { c.RunID = "0123abcd" }), ""},
		{"unknown scenario", with(func(c *Config) { c.Scenario.Scenario = "nope" }), `invalid --scenario "nope"`},
		{"unknown source", with(func(c *Config) { c.Scenario.Source = "other" }), `invalid --source "other"`},
		{"unknown arch", with(func(c *Config) { c.LinuxArch = "riscv" }), `invalid --linux-arch "riscv"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.cfg.Validate()
			if test.want == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || err.Error() != test.want {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
}

func TestVerifyStagedBinaries(t *testing.T) {
	stage := t.TempDir()
	digest := func(content string) string {
		sum := sha256.Sum256([]byte(content))
		return hex.EncodeToString(sum[:])
	}
	for name, content := range map[string]string{"kwokctl": "kwok", "kubectl": "ctl", "kubectl-linux": "linux"} {
		os.WriteFile(filepath.Join(stage, name), []byte(content), 0o755)
	}
	versions := func() *Versions {
		v := &Versions{}
		v.Kwokctl.SHA256 = map[string]string{"linux-amd64": digest("kwok")}
		v.Kubectl.SHA256 = map[string]string{"linux-amd64": digest("ctl")}
		return v
	}
	if err := VerifyStagedBinaries(stage, versions(), "linux-amd64", "amd64"); err == nil || err.Error() != "kubectl-linux is missing or does not match its pinned SHA-256" {
		t.Fatalf("a missing linux pin must be refused: %v", err)
	}
	pinned := versions()
	pinned.Kubectl.SHA256["linux-amd64"] = digest("ctl")
	if err := VerifyStagedBinaries(stage, pinned, "linux-amd64", "amd64"); err == nil {
		t.Fatal("kubectl-linux pins the host kubectl hash, not the staged linux file, and must differ")
	}
	pinned.Kubectl.SHA256["linux-arm64"] = digest("linux")
	if err := VerifyStagedBinaries(stage, pinned, "linux-amd64", "arm64"); err != nil {
		t.Fatalf("matching pins were refused: %v", err)
	}
	for _, test := range []struct{ name, file, want string }{
		{"altered", "kwokctl", "kwokctl is missing or does not match its pinned SHA-256"},
		{"removed", "kubectl", "kubectl is missing or does not match its pinned SHA-256"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range []string{"kwokctl", "kubectl", "kubectl-linux"} {
				data, _ := os.ReadFile(filepath.Join(stage, name))
				os.WriteFile(filepath.Join(dir, name), data, 0o755)
			}
			if test.name == "altered" {
				os.WriteFile(filepath.Join(dir, test.file), []byte("tampered"), 0o755)
			} else {
				os.Remove(filepath.Join(dir, test.file))
			}
			if err := VerifyStagedBinaries(dir, pinned, "linux-amd64", "arm64"); err == nil || err.Error() != test.want {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
	if err := VerifyStagedBinaries(stage, pinned, "darwin-arm64", "arm64"); err == nil || !strings.HasPrefix(err.Error(), "kwokctl") {
		t.Fatalf("a host target with no pin must be refused: %v", err)
	}
}

func TestRewriteKubeconfig(t *testing.T) {
	config := "clusters:\n- cluster:\n    server: https://127.0.0.1:32891\n  name: kwok\n"
	got, err := RewriteKubeconfig(config, "r-0123abcd")
	if err != nil {
		t.Fatal(err)
	}
	want := "clusters:\n- cluster:\n    server: https://kwok-r-0123abcd-kube-apiserver:6443\n    tls-server-name: 127.0.0.1\n  name: kwok\n"
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	for name, input := range map[string]string{
		"no endpoint":  "clusters: []\n",
		"two endpoint": config + "    server: https://127.0.0.1:1\n",
		"other host":   "    server: https://10.0.0.1:6443\n",
	} {
		if _, err := RewriteKubeconfig(input, "r-0123abcd"); err == nil || err.Error() != "could not locate the single simulated API endpoint" {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestCheckNodeResources(t *testing.T) {
	want := map[string]string{"cpu": "2", "memory": "4Gi", "pods": "110"}
	node := func(capacity, allocatable string) []byte {
		return []byte(`{"status":{"addresses":[{"type":"InternalIP","address":"10.0.0.1"}],"conditions":[{"type":"Ready","status":"True"}],"capacity":` + capacity + `,"allocatable":` + allocatable + `,"nodeInfo":{"kubeletVersion":"v1.33.0"}}}`)
	}
	exact := `{"cpu":"2","memory":"4Gi","pods":"110"}`
	if err := CheckNodeResources(node(exact, exact), want); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"capacity differs":    node(`{"cpu":"4","memory":"4Gi","pods":"110"}`, exact),
		"allocatable differs": node(exact, `{"cpu":"2","memory":"8Gi","pods":"110"}`),
		"extra resource":      node(exact, `{"cpu":"2","memory":"4Gi","pods":"110","nvidia.com/gpu":"1"}`),
		"missing resource":    node(`{"cpu":"2","memory":"4Gi"}`, exact),
	} {
		if err := CheckNodeResources(data, want); err == nil || err.Error() != "simulated node capacity does not match the baseline fixture" {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestEnvironmentBlocksOutboundTraffic(t *testing.T) {
	env := strings.Join(Environment("/stage", "/tmp/x", "unix:///d.sock"), "\n")
	for _, want := range []string{"PATH=/stage:", "HOME=/tmp/x", "DOCKER_HOST=unix:///d.sock", "DOCKER_CONFIG=/tmp/x/docker", "HTTPS_PROXY=http://127.0.0.1:9", "ALL_PROXY=http://127.0.0.1:9", "NO_PROXY=localhost,127.0.0.1,::1", "KWOK_WORKDIR=/tmp/x/kwok"} {
		if !strings.Contains(env, want) {
			t.Errorf("environment lacks %q", want)
		}
	}
}

func TestCheckNodePrice(t *testing.T) {
	metrics := strings.Join([]string{
		`# TYPE node_cpu_hourly_cost gauge`,
		`node_cpu_hourly_cost{instance="node-000000",node="node-000000",uid="u-1"} 0.031611`,
		`node_total_hourly_cost{node="node-000000",uid="u-1"} 0.08017`,
		`node_total_hourly_cost{node="node-000000",uid="u-2"} 0.08017`,
		`kubecost_node_is_spot{node="node-000000",uid="u-1"} 0`,
		`node_ram_hourly_cost{node="other",uid="u-1"} 0.004237`,
		`node_gpu_hourly_cost{node="node-000000",uid="u-9"} 0.75`,
	}, "\n")
	tests := []struct {
		name     string
		metric   string
		expected float64
		want     string
	}{
		{"exact price", "node_cpu_hourly_cost", 0.031611, ""},
		{"within tolerance", "node_cpu_hourly_cost", 0.031611 + 5e-10, ""},
		{"other price", "node_cpu_hourly_cost", 0.063222, "emitted node_cpu_hourly_cost price 0.031611 differs from 0.063222"},
		{"outside tolerance", "node_cpu_hourly_cost", 0.031611 + 2e-9, "emitted node_cpu_hourly_cost price 0.031611 differs from 0.031611002"},
		{"absent series", "node_gpu_count", 1, "emitted node_gpu_count identity mismatch"},
		{"two series", "node_total_hourly_cost", 0.08017, "emitted node_total_hourly_cost identity mismatch"},
		{"wrong node", "node_ram_hourly_cost", 0.004237, "emitted node_ram_hourly_cost identity mismatch"},
		{"wrong uid", "node_gpu_hourly_cost", 0.75, "emitted node_gpu_hourly_cost identity mismatch"},
		{"integer zero reads as 0.0", "kubecost_node_is_spot", 1, spotIndicatorFailure},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := CheckNodePrice(metrics, test.metric, "u-1", test.expected)
			if test.want == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || err.Error() != test.want {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestClassifyCSVRestart(t *testing.T) {
	const header = "Date,Namespace,Cluster,Pod,Container,TotalCost\n"
	complete := "2026-12-16,default,pilot,pod-000000,container-0,0.47935\n"
	tests := []struct {
		name          string
		source        string
		before, after string
		want          string
		wantErr       bool
	}{
		{"identical", "prometheus", header + complete, header + complete, CSVUnchanged, false},
		{"row order differs", "collector", header + complete + "2026-12-15,default,pilot,pod-000000,container-0,1\n", header + "2026-12-15,default,pilot,pod-000000,container-0,1\n" + complete, CSVUnchanged, false},
		{"collector appends current day", "collector", header + complete, header + complete + "2026-12-17,default,pilot,pod-000000,container-0,0.1\n", CSVIncompleteCurrentDay, false},
		{"prometheus appends current day", "prometheus", header + complete, header + complete + "2026-12-17,default,pilot,pod-000000,container-0,0.1\n", "", true},
		{"collector appends another day", "collector", header + complete, header + complete + "2026-12-18,default,pilot,pod-000000,container-0,0.1\n", "", true},
		{"collector appends another pod", "collector", header + complete, header + complete + "2026-12-17,default,pilot,pod-000001,container-0,0.1\n", "", true},
		{"completed row rewritten", "collector", header + complete, header + "2026-12-16,default,pilot,pod-000000,container-0,9\n", "", true},
		{"two rows appended", "collector", header + complete, header + complete + "2026-12-17,default,pilot,pod-000000,container-0,0.1\n2026-12-17,default,pilot,pod-000001,container-0,0.1\n", "", true},
		{"header changed", "collector", header + complete, "Date,Namespace,Cluster,Pod,Container,Total\n" + complete + "2026-12-17,default,pilot,pod-000000,container-0,0.1\n", "", true},
		{"row removed", "collector", header + complete, header, "", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			got, err := ClassifyCSVRestart(writeFile(t, dir, "before.csv", test.before), writeFile(t, dir, "after.csv", test.after), test.source, "2026-12-17")
			if test.wantErr {
				if err == nil || err.Error() != "native CSV changed after restart without a new completed day" {
					t.Fatalf("got %q, %v", got, err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("got %q, %v; want %q", got, err, test.want)
			}
		})
	}
}

func TestQuoteMatchesPython(t *testing.T) {
	for _, test := range []struct{ in, safe, want string }{
		{"2026-12-16T00:00:00Z,2026-12-17T00:00:00Z", ":,-", "2026-12-16T00:00:00Z,2026-12-17T00:00:00Z"},
		{`label[team]:"payments.core"`, "", "label%5Bteam%5D%3A%22payments.core%22"},
		{`namespace:"default"`, "", "namespace%3A%22default%22"},
		{"a b/c~d_e", "", "a%20b%2Fc~d_e"},
	} {
		if got := quote(test.in, test.safe); got != test.want {
			t.Errorf("quote(%q, %q) = %q, want %q", test.in, test.safe, got, test.want)
		}
	}
}

func TestSeedRow(t *testing.T) {
	row := SeedRow("2026-12-15", "seeded-earlier-export", "9.99999")
	if len(row) != len(csvHeader) {
		t.Fatalf("seed row has %d columns, header has %d", len(row), len(csvHeader))
	}
	for column, want := range map[string]string{"Date": "2026-12-15", "Namespace": "default", "Cluster": "pilot", "Pod": "seeded-earlier-export",
		"Container": "container-0", "TotalCost": "9.99999", "CPUCost": "0", "GPUs": "0"} {
		if row[column] != want {
			t.Errorf("%s = %q, want %q", column, row[column], want)
		}
	}
}

func TestCheckRestoredAllocation(t *testing.T) {
	const key = "default/pod-000000 uid-1/container-0"
	response := func(code int, sets string) []byte {
		return []byte(`{"code":` + strconv.Itoa(code) + `,"data":` + sets + `}`)
	}
	one := `[{"` + key + `":{"cpuCoreRequestAverage":0.5}}]`
	tests := []struct {
		name string
		mode string
		body []byte
		want string
	}{
		{"restored", "restored", response(200, one), ""},
		{"empty has no pod", "empty", response(200, `[{}]`), ""},
		{"empty returns pod", "empty", response(200, one), "empty-WAL agent unexpectedly returned the captured pod"},
		{"error code", "restored", response(500, one), "restored agent returned an invalid restored allocation response"},
		{"two sets", "restored", response(200, `[{},{}]`), "restored agent returned an invalid restored allocation response"},
		{"not json", "empty", []byte("<html>"), "empty agent returned an invalid restored allocation response"},
		{"wrong identity", "restored", response(200, `[{"default/other uid/c":{"cpuCoreRequestAverage":0.5}}]`), `restored live allocation identities: expected "` + key + `", got ["default/other uid/c"]`},
		{"extra identity", "restored", response(200, `[{"`+key+`":{"cpuCoreRequestAverage":0.5},"__idle__":{}}]`), `restored live allocation identities: expected "` + key + `", got ["__idle__" "` + key + `"]`},
		{"wrong request", "restored", response(200, `[{"`+key+`":{"cpuCoreRequestAverage":0.25}}]`), "restored live CPU request: expected 0.5, got 0.25"},
		{"missing request", "restored", response(200, `[{"`+key+`":{}}]`), "restored live CPU request: expected 0.5, got <nil>"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := CheckRestoredAllocation(test.mode, test.body, key, 0.5)
			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestCheckRecoveredAllocation(t *testing.T) {
	const key = "default/pod-000000 uid-1/container-0"
	cases := []struct {
		name, body, want string
	}{
		{"recovered", `{"code":200,"data":[{"` + key + `":{"totalCost":0.47935}}]}`, ""},
		{"server error", `{"code":500,"data":[{"` + key + `":{"totalCost":0.47935}}]}`, "allocation did not recover the same window and identity after Prometheus restart"},
		{"other identity", `{"code":200,"data":[{"default/pod-000000 uid-2/container-0":{"totalCost":0.47935}}]}`, "allocation did not recover the same window and identity after Prometheus restart"},
		{"extra identity", `{"code":200,"data":[{"` + key + `":{"totalCost":0.47935},"x":{}}]}`, "allocation did not recover the same window and identity after Prometheus restart"},
		{"cost off", `{"code":200,"data":[{"` + key + `":{"totalCost":0.5}}]}`, "recovered 23-hour-55-minute allocation cost mismatch"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			path := writeFile(t, t.TempDir(), "r.json", test.body)
			err := checkRecoveredAllocation(path, "uid-1", "container-0")
			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestPollStopsAtDeadline(t *testing.T) {
	clock := time.Unix(0, 0)
	now := func() time.Time { return clock }
	sleep := func(d time.Duration) { clock = clock.Add(d) }
	calls := 0
	ok, err := poll(now, sleep, 3*time.Second, time.Second, func() (bool, error) { calls++; return false, nil })
	if ok || err != nil || calls != 4 {
		t.Fatalf("ok=%v err=%v calls=%d; want a final check at the deadline", ok, err, calls)
	}
	ok, err = poll(now, sleep, time.Minute, time.Second, func() (bool, error) { return true, nil })
	if !ok || err != nil {
		t.Fatalf("an immediate success was %v, %v", ok, err)
	}
	boom := json.Unmarshal([]byte("{"), new(any))
	if ok, err := poll(now, sleep, time.Minute, time.Second, func() (bool, error) { return false, boom }); ok || err != boom {
		t.Fatalf("an error must end the wait, got %v %v", ok, err)
	}
}
