package bingen

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type nativeHarness struct {
	t        *testing.T
	o        outputs
	now      time.Time
	step     time.Duration
	commands []string
	tracked  []string
	running  string
	export   func(now time.Time) (Object, time.Time, bool)
	onStart  func(h *nativeHarness)
	check    NativeCheck
}

func newNativeHarness(t *testing.T, source string, now time.Time) *nativeHarness {
	o := newOutputs(t, "baseline.json")
	day := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	store := t.TempDir()
	hour := time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC)
	for path, model := range map[string]Object{
		nativePath("1h", hour):                   kubemodelFor(t, o, hour, hour.Add(time.Hour)),
		nativePath("1d", day.Add(-24*time.Hour)): kubemodelFor(t, o, day.Add(-24*time.Hour), day),
	} {
		writeJSON(t, filepath.Join(store, filepath.FromSlash(path)), model)
	}
	h := &nativeHarness{t: t, o: o, now: now, step: 30 * time.Minute, running: "true"}
	h.export = func(time.Time) (Object, time.Time, bool) {
		return kubemodelFor(t, o, hour, hour.Add(time.Hour)), h.now, true
	}
	temporary, output := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(temporary, "helper-config"), []byte("kubeconfig"), 0o644); err != nil {
		t.Fatal(err)
	}
	h.check = NativeCheck{
		ClusterName: "probe", Temporary: temporary, Output: output, Source: source, StatsHost: "stats", ImageTag: "agent:test",
		Images:      map[string]string{"prometheus": "prom:test", "busybox": "busybox:test"},
		FixturePath: "../../baseline.json", Decoder: fakeDecoder(t),
		Objects: Object{"clusterUid": "cluster-uid-1", "nodeUid": "node-uid-1", "podUid": "pod-uid-1", "namespaceUid": "ns-uid-1", "container": testContainer},
		Now:     func() time.Time { return h.now },
		Sleep:   func(d time.Duration) { h.now = h.now.Add(h.step) },
		Run: func(args ...string) ([]byte, error) {
			h.commands = append(h.commands, strings.Join(args, " "))
			switch {
			case args[1] == "inspect":
				return []byte(h.running + "\n"), nil
			case args[1] == "start" && len(args) == 3 && strings.HasSuffix(args[2], "-native-agent") && h.onStart != nil:
				h.onStart(h)
			case args[1] == "cp" && strings.HasSuffix(args[2], "/kubemodel"):
				return nil, exec.Command("cp", "-r", store, args[3]).Run()
			}
			return nil, nil
		},
		Create: func(name string, args ...string) error {
			h.commands = append(h.commands, "create "+name+" "+strings.Join(args, " "))
			return nil
		},
		Track: func(name string) { h.tracked = append(h.tracked, name) },
		Try: func(args ...string) error {
			model, modified, ok := h.export(h.now)
			if !ok {
				return errors.New("no such file")
			}
			writeJSON(t, args[3], model)
			return os.Chtimes(args[3], modified, modified)
		},
		Logs: func(string) ([]byte, error) { return []byte("agent log\n"), nil },
	}
	return h
}

func (h *nativeHarness) commandsMatching(fragment string) int {
	n := 0
	for _, c := range h.commands {
		if strings.Contains(c, fragment) {
			n++
		}
	}
	return n
}

// Source: bingen_native.py check_native.
func TestNativeCheck(t *testing.T) {
	start := time.Date(2026, 12, 13, 10, 5, 0, 0, time.UTC)
	for _, source := range []string{"prometheus", "collector"} {
		t.Run(source+" export of the completed hour is validated", func(t *testing.T) {
			h := newNativeHarness(t, source, start)
			if err := h.check.Exec(); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"native-kubemodel", "native-kubemodel.json", "native-kubemodel-store-manifest.json", "native-kubemodel-agent.log"} {
				if _, err := os.Stat(filepath.Join(h.check.Output, name)); err != nil {
					t.Error(err)
				}
			}
			if h.commandsMatching("docker stop --time 10 probe-native-agent") != 1 {
				t.Errorf("agent not stopped: %v", h.commands)
			}
			if got := h.commandsMatching("--entrypoint /bin/promtool"); (source == "prometheus") != (got == 1) {
				t.Errorf("promtool import count %d for %s", got, source)
			}
			if source == "collector" {
				if len(h.tracked) != 1 || h.tracked[0] != "probe-native-collector-fixture" {
					t.Errorf("tracked = %v", h.tracked)
				}
				if h.commandsMatching("COLLECTOR_DATA_SOURCE_ENABLED=true") != 1 || h.commandsMatching("NODESTATS_LOCAL_PROXY=http://stats:19080") != 1 {
					t.Errorf("collector agent not configured: %v", h.commands)
				}
				if h.commandsMatching("--anchor 2026-12-14T00:00:00Z") != 1 {
					t.Errorf("replay anchor: %v", h.commands)
				}
			} else if h.commandsMatching("COLLECTOR_DATA_SOURCE_ENABLED=false") != 1 || h.commandsMatching("NODESTATS") != 0 {
				t.Errorf("prometheus agent not configured: %v", h.commands)
			}
		})
	}
	cases := []struct {
		name   string
		setup  func(h *nativeHarness)
		failed string
	}{
		{"agent starts after the target hour began", func(h *nativeHarness) {
			h.onStart = func(h *nativeHarness) { h.now = time.Date(2026, 12, 13, 11, 0, 1, 0, time.UTC) }
		}, "started too late"},
		{"agent stops before exporting", func(h *nativeHarness) {
			h.running = "false"
			h.step = time.Second
			h.check.Sleep = func(time.Duration) {
				h.now = h.now.Add(h.step)
				h.t.Helper()
				if h.now.After(time.Date(2026, 12, 13, 10, 6, 0, 0, time.UTC)) {
					h.t.Fatal("kept polling a stopped agent")
				}
			}
			h.export = func(time.Time) (Object, time.Time, bool) { return nil, time.Time{}, false }
		}, "did not export the completed UTC hour"},
		{"export never appears before the deadline", func(h *nativeHarness) {
			h.export = func(time.Time) (Object, time.Time, bool) { return nil, time.Time{}, false }
		}, "did not export the completed UTC hour"},
		{"export written before the hour closed is not accepted", func(h *nativeHarness) {
			h.export = func(time.Time) (Object, time.Time, bool) {
				return kubemodelFor(h.t, h.o, time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)), time.Date(2026, 12, 13, 11, 59, 0, 0, time.UTC), true
			}
		}, "did not export the completed UTC hour"},
		{"export first seen after the hour closed is not accepted", func(h *nativeHarness) {
			h.step = 2 * time.Hour
			h.export = func(now time.Time) (Object, time.Time, bool) {
				if now.Before(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)) {
					return nil, time.Time{}, false
				}
				return kubemodelFor(h.t, h.o, time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)), now, true
			}
		}, "did not export the completed UTC hour"},
		{"export covers the wrong window", func(h *nativeHarness) {
			h.export = func(time.Time) (Object, time.Time, bool) {
				return kubemodelFor(h.t, h.o, time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC)), h.now, true
			}
		}, "wrong completed window"},
		{"export has the wrong content", func(h *nativeHarness) {
			h.export = func(time.Time) (Object, time.Time, bool) {
				model := kubemodelFor(h.t, h.o, time.Date(2026, 12, 13, 11, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
				model["cluster"].(Object)["uid"] = "x"
				return model, h.now, true
			}
		}, "KubeModel cluster uid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newNativeHarness(t, "prometheus", start)
			tc.setup(h)
			mustFail(t, h.check.Exec(), tc.failed)
		})
	}
}
