package probe

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// file is a local file copied into a container at dest.
type file struct{ src, dest string }

// startPricingAgent runs an agent with only custom or CSV pricing inputs, no replayed history.
func (r *baselineRun) startPricingAgent(name string, extra []string, files []file) error {
	env := r.baseEnv()
	if r.o.Source == "collector" {
		env = append(env, r.nodeStatsEnvList()...)
	}
	args := append(append([]string{"--tmpfs", "/tmp"}, envFlags(env)...), extra...)
	if err := r.create(name, append(args, r.imageTag)...); err != nil {
		return err
	}
	if err := r.copyTo(r.tempPath("helper-config"), name, "/kubeconfig"); err != nil {
		return err
	}
	for _, f := range files {
		if err := r.copyTo(f.src, name, f.dest); err != nil {
			return err
		}
	}
	_, err := r.docker("start", name)
	return err
}

func (r *baselineRun) nodeStatsEnvList() []string {
	return []string{"NODESTATS_INSECURE=true", "NODESTATS_FORCE_KUBE_PROXY=true", "NODESTATS_LOCAL_PROXY=http://" + r.stats + ":" + statsPort}
}

func csvEnv() []string {
	return []string{"-e", "USE_CSV_PROVIDER=true", "-e", "CSV_PATH=/models/pricing.csv"}
}

// pricingMetrics waits for an agent to emit every required series and returns its /metrics.
func (r *baselineRun) pricingMetrics(name string, required []string, description string) (string, error) {
	var metrics string
	ok, err := r.poll(120*time.Second, time.Second, func() (bool, error) {
		result := r.wgetTry("-q", "-O", "-", "http://"+name+":9003/metrics")
		if result.Code == 0 {
			all := true
			for _, metric := range required {
				all = all && strings.Contains(string(result.Stdout), metric+"{")
			}
			if all {
				metrics = string(result.Stdout)
				return true, nil
			}
		}
		running, err := r.isRunning(name)
		if err == nil && !running {
			err = errAgentDown
		}
		return false, err
	})
	if err != nil && !errors.Is(err, errAgentDown) {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%s agent did not emit required pricing", description)
	}
	return metrics, nil
}

func (r *baselineRun) stop(name string) error {
	_, err := r.docker("stop", "--time", "10", name)
	return err
}

// rejects runs a price check that must fail and records its message, so a check that
// accepts anything cannot pass for one that distinguishes the values.
func (r *baselineRun) rejects(metrics, metric string, wrong float64, evidence, failure string) error {
	err := CheckNodePrice(metrics, metric, r.nodeUID, wrong)
	if err == nil {
		return errors.New(failure)
	}
	return os.WriteFile(r.outPath(evidence), []byte(err.Error()+"\n"), 0o644)
}

func (r *baselineRun) saveMetrics(name, metrics string) error {
	return os.WriteFile(r.outPath(name), []byte(metrics), 0o644)
}

const (
	spotIssue     = "issue #3769"
	spotAssertion = "custom-provider spot node emits indicator 0 instead of 1"
	// spotIndicatorFailure is the one indicator mismatch the known defect produces.
	spotIndicatorFailure = "emitted kubecost_node_is_spot price 0.0 differs from 1"
)

func (r *baselineRun) spotPrice() error {
	config, err := r.defaultPricing()
	if err != nil {
		return err
	}
	config["spotLabel"], config["spotLabelValue"] = "cost.example.com/lifecycle", "spot"
	configFile := r.outPath("spot-provider.json")
	if err := writeJSON(configFile, config); err != nil {
		return err
	}
	var indicatorErrors []string
	for _, mode := range []struct {
		name, lifecycle string
		cpu, ram        float64
	}{{"on-demand", "regular", 0.031611, 0.004237}, {"spot", "spot", 0.006655, 0.000892}, {"restored", "regular", 0.031611, 0.004237}} {
		if _, err := r.kubectl("label", "node", NodeName, "cost.example.com/lifecycle="+mode.lifecycle, "--overwrite"); err != nil {
			return err
		}
		agent := r.Name + "-spot-" + mode.name
		if err := r.startPricingAgent(agent, nil, []file{{configFile, "/models/default.json"}}); err != nil {
			return err
		}
		metrics, err := r.pricingMetrics(agent, []string{"node_cpu_hourly_cost", "node_ram_hourly_cost"}, "custom "+mode.name)
		if err != nil {
			return err
		}
		if err := r.saveMetrics("spot-price-"+mode.name+".metrics", metrics); err != nil {
			return err
		}
		for _, check := range []struct {
			metric   string
			expected float64
		}{{"node_cpu_hourly_cost", mode.cpu}, {"node_ram_hourly_cost", mode.ram}, {"node_total_hourly_cost", 2*mode.cpu + 4*mode.ram}} {
			if err := CheckNodePrice(metrics, check.metric, r.nodeUID, check.expected); err != nil {
				return err
			}
		}
		indicator := 0.0
		if mode.name == "spot" {
			indicator = 1
		}
		if err := CheckNodePrice(metrics, "kubecost_node_is_spot", r.nodeUID, indicator); err != nil {
			indicatorErrors = append(indicatorErrors, err.Error())
		}
		if mode.name == "spot" {
			if err := r.rejects(metrics, "node_cpu_hourly_cost", 0.031611, "spot-price-rejection.txt", "on-demand CPU price assertion accepted spot pricing"); err != nil {
				return err
			}
		}
		if err := r.stop(agent); err != nil {
			return err
		}
	}
	if _, err := r.kubectl("label", "node", NodeName, "cost.example.com/lifecycle-"); err != nil {
		return err
	}
	switch {
	case len(indicatorErrors) == 0:
		return nil
	case len(indicatorErrors) == 1 && indicatorErrors[0] == spotIndicatorFailure:
		return r.record(spotIssue, spotAssertion)
	}
	return errors.New("custom-provider spot indicator mismatch: " + strings.Join(indicatorErrors, "; "))
}

func (r *baselineRun) csvGPU() error {
	if _, err := r.kubectl("label", "node", NodeName, "nvidia.com/gpu_type=Quadro_RTX_4000", "--overwrite"); err != nil {
		return err
	}
	if err := r.patchNodeStatus(map[string]string{"nvidia.com/gpu": "1"}); err != nil {
		return err
	}
	fields, rows, err := readCSV(filepath.Join(r.Root, "pricing-gpu.csv"))
	if err != nil {
		return err
	}
	if fields == nil || len(rows) != 4 {
		return errors.New("CSV GPU pricing fixture must contain one node and three GPU prices")
	}
	for _, mode := range []struct {
		name  string
		price float64
	}{{"regional", 0.75}, {"fallback", 0.25}, {"restored", 0.75}} {
		selected := rows
		if mode.name == "fallback" {
			selected = nil
			for _, row := range rows {
				if !(row["AssetClass"] == "gpu" && row["Region"] == "test-region") {
					selected = append(selected, row)
				}
			}
		}
		priceFile := r.outPath("csv-gpu-" + mode.name + ".csv")
		if err := writeCSV(priceFile, fields, selected); err != nil {
			return err
		}
		agent := r.Name + "-gpu-" + mode.name
		if err := r.startPricingAgent(agent, csvEnv(), []file{{priceFile, "/models/pricing.csv"}}); err != nil {
			return err
		}
		metrics, err := r.pricingMetrics(agent, []string{"node_gpu_hourly_cost", "node_gpu_count"}, "CSV GPU "+mode.name)
		if err != nil {
			return err
		}
		if err := r.saveMetrics("csv-gpu-"+mode.name+".metrics", metrics); err != nil {
			return err
		}
		for _, check := range []struct {
			metric   string
			expected float64
		}{{"node_gpu_count", 1}, {"node_gpu_hourly_cost", mode.price}, {"node_total_hourly_cost", 0.08017 + mode.price}} {
			if err := CheckNodePrice(metrics, check.metric, r.nodeUID, check.expected); err != nil {
				return err
			}
		}
		if mode.name == "fallback" {
			if err := r.rejects(metrics, "node_gpu_hourly_cost", 0.75, "csv-gpu-rejection.txt", "regional GPU price assertion accepted the fallback value"); err != nil {
				return err
			}
		}
		if err := r.stop(agent); err != nil {
			return err
		}
	}
	if _, err := r.kubectl("label", "node", NodeName, "nvidia.com/gpu_type-"); err != nil {
		return err
	}
	_, err = r.kubectl("patch", "node", NodeName, "--subresource=status", "--type=merge", "-p", `{"status":{"capacity":{"nvidia.com/gpu":null},"allocatable":{"nvidia.com/gpu":null}}}`)
	return err
}

func (r *baselineRun) baselinePriceRow() ([]string, []map[string]string, error) {
	fields, rows, err := readCSV(filepath.Join(r.Root, "pricing-baseline.csv"))
	if err != nil {
		return nil, nil, err
	}
	if fields == nil || len(rows) != 1 {
		return nil, nil, errors.New("pricing fixture must contain one node price")
	}
	return fields, rows, nil
}

func (r *baselineRun) csvProvider() error {
	fields, rows, err := r.baselinePriceRow()
	if err != nil {
		return err
	}
	if rows[0]["MarketPriceHourly"] != "0.08017" {
		return errors.New("CSV provider fixture does not have the required baseline node price")
	}
	for _, mode := range []struct {
		name  string
		price float64
	}{{"original", 0.08017}, {"changed", 0.16034}, {"restored", 0.08017}} {
		rows[0]["MarketPriceHourly"] = strconv.FormatFloat(mode.price, 'f', 5, 64)
		priceFile := r.outPath("csv-provider-" + mode.name + ".csv")
		if err := writeCSV(priceFile, fields, rows); err != nil {
			return err
		}
		agent := r.Name + "-csv-" + mode.name
		if err := r.startPricingAgent(agent, csvEnv(), []file{{priceFile, "/models/pricing.csv"}}); err != nil {
			return err
		}
		metrics, err := r.pricingMetrics(agent, []string{"node_total_hourly_cost"}, "CSV-priced "+mode.name)
		if err != nil {
			return err
		}
		if err := r.saveMetrics("csv-provider-"+mode.name+".metrics", metrics); err != nil {
			return err
		}
		if err := CheckNodePrice(metrics, "node_total_hourly_cost", r.nodeUID, mode.price); err != nil {
			return err
		}
		if mode.name == "changed" {
			if err := r.rejects(metrics, "node_total_hourly_cost", 0.08017, "csv-provider-rejection.txt", "baseline CSV price assertion accepted the changed price"); err != nil {
				return err
			}
		}
		if err := r.stop(agent); err != nil {
			return err
		}
	}
	return nil
}

func (r *baselineRun) priceDouble() error {
	metrics, err := os.ReadFile(r.outPath("metrics.txt"))
	if err != nil {
		return err
	}
	if err := CheckNodePrice(string(metrics), "node_cpu_hourly_cost", r.nodeUID, 0.031611); err != nil {
		return err
	}
	config, err := r.defaultPricing()
	if err != nil {
		return err
	}
	config["CPU"] = "0.063222"
	doubled := r.tempPath("double-default.json")
	if err := writeCompact(doubled, config); err != nil {
		return err
	}
	mutant := r.Name + "-price-control"
	if err := r.startPricingAgent(mutant, nil, []file{{doubled, "/models/default.json"}}); err != nil {
		return err
	}
	observed, err := r.pricingMetrics(mutant, []string{"node_cpu_hourly_cost"}, "doubled-price")
	if err != nil {
		return err
	}
	if err := r.saveMetrics("price-control.metrics", observed); err != nil {
		return err
	}
	if err := CheckNodePrice(observed, "node_cpu_hourly_cost", r.nodeUID, 0.063222); err != nil {
		return err
	}
	return r.rejects(observed, "node_cpu_hourly_cost", 0.031611, "price-control-rejection.txt", "baseline CPU price assertion accepted the doubled local rate")
}

func (r *baselineRun) pricingFallback() error {
	fields, rows, err := r.baselinePriceRow()
	if err != nil {
		return err
	}
	config, err := r.defaultPricing()
	if err != nil {
		return err
	}
	defaultCPU, err := pricingRate(config, "CPU")
	if err != nil {
		return err
	}
	defaultRAM, err := pricingRate(config, "RAM")
	if err != nil {
		return err
	}
	const listed = 0.5
	for _, mode := range []struct {
		name, instance, region string
		total                  float64
	}{
		// A row without an instance type is a class row that every node in its region matches, so the
		// unlisted row sits in another region to match neither by id nor by class.
		{"unlisted", "some-other-node", "other-region", 2*defaultCPU + 4*defaultRAM},
		{"listed", NodeName, "test-region", listed},
	} {
		rows[0]["InstanceID"], rows[0]["Region"], rows[0]["MarketPriceHourly"] = mode.instance, mode.region, strconv.FormatFloat(listed, 'f', 5, 64)
		priceFile := r.outPath("pricing-fallback-" + mode.name + ".csv")
		if err := writeCSV(priceFile, fields, rows); err != nil {
			return err
		}
		agent := r.Name + "-fallback-" + mode.name
		if err := r.startPricingAgent(agent, csvEnv(), []file{{priceFile, "/models/pricing.csv"}}); err != nil {
			return err
		}
		metrics, err := r.pricingMetrics(agent, []string{"node_total_hourly_cost", "node_cpu_hourly_cost", "node_ram_hourly_cost"}, "CSV fallback "+mode.name)
		if err != nil {
			return err
		}
		if err := r.saveMetrics("pricing-fallback-"+mode.name+".metrics", metrics); err != nil {
			return err
		}
		if err := CheckNodePrice(metrics, "node_total_hourly_cost", r.nodeUID, mode.total); err != nil {
			return err
		}
		if mode.name == "unlisted" {
			if err := CheckNodePrice(metrics, "node_cpu_hourly_cost", r.nodeUID, defaultCPU); err != nil {
				return err
			}
			if err := CheckNodePrice(metrics, "node_ram_hourly_cost", r.nodeUID, defaultRAM); err != nil {
				return err
			}
			if err := r.rejects(metrics, "node_total_hourly_cost", listed, "pricing-fallback-rejection.txt", "CSV price assertion accepted a node the CSV does not list"); err != nil {
				return err
			}
		}
		if err := r.stop(agent); err != nil {
			return err
		}
	}
	return nil
}

func pricingRate(config Object, key string) (float64, error) {
	text, _ := config[key].(string)
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, fmt.Errorf("default pricing %s is not a number: %q", key, text)
	}
	return value, nil
}

const reloadToken = "disposable-regression-token"

func (r *baselineRun) pricingReload() error {
	config, err := r.defaultPricing()
	if err != nil {
		return err
	}
	original, err := pricingRate(config, "CPU")
	if err != nil {
		return err
	}
	const namespace, configmap = "pricing-regression", "pricing-configs"
	agent := r.Name + "-reload"
	if _, err := r.kubectl("create", "namespace", namespace); err != nil {
		return err
	}
	if err := r.startPricingAgent(agent, []string{"-e", "ADMIN_TOKEN=" + reloadToken, "-e", "INSTALL_NAMESPACE=" + namespace}, nil); err != nil {
		return err
	}
	metrics, err := r.pricingMetrics(agent, []string{"node_cpu_hourly_cost"}, "reload baseline")
	if err != nil {
		return err
	}
	if err := CheckNodePrice(metrics, "node_cpu_hourly_cost", r.nodeUID, original); err != nil {
		return err
	}
	for _, mode := range []struct {
		name string
		cpu  float64
	}{{"changed", 2 * original}, {"restored", original}} {
		value := strconv.FormatFloat(mode.cpu, 'f', 6, 64)
		if mode.name == "changed" {
			_, err = r.kubectl("create", "configmap", configmap, "-n", namespace, "--from-literal=CPU="+value)
		} else {
			_, err = r.kubectl("patch", "configmap", configmap, "-n", namespace, "--type=merge", "-p", `{"data":{"CPU":"`+value+`"}}`)
		}
		if err != nil {
			return err
		}
		// The pricing ConfigMap watcher updates the stored configuration; the admin refresh then
		// rebuilds the custom provider's price table without waiting on a background cycle.
		r.Sleep(15 * time.Second)
		if _, err := r.wget("-q", "-O", "-", "--header=Authorization: Bearer "+reloadToken, "--post-data=", "http://"+agent+":9003/refreshPricing"); err != nil {
			return err
		}
		observed, err := r.awaitCPUPrice(agent, mode.cpu, "reload "+mode.name)
		if err != nil {
			return err
		}
		if err := r.saveMetrics("pricing-reload-"+mode.name+".metrics", observed); err != nil {
			return err
		}
		if err := os.WriteFile(r.outPath("pricing-reload-"+mode.name+".log"), []byte(r.logs(agent).Output()), 0o644); err != nil {
			return err
		}
		if mode.name == "changed" {
			if err := r.rejects(observed, "node_cpu_hourly_cost", original, "pricing-reload-rejection.txt", "original CPU price assertion accepted the reloaded rate"); err != nil {
				return err
			}
		}
	}
	return r.stop(agent)
}

func (r *baselineRun) awaitCPUPrice(agent string, expected float64, description string) (string, error) {
	var observed string
	var last error
	ok, err := r.poll(240*time.Second, 5*time.Second, func() (bool, error) {
		metrics, err := r.pricingMetrics(agent, []string{"node_cpu_hourly_cost"}, description)
		if err != nil {
			return false, err
		}
		observed = metrics
		last = CheckNodePrice(metrics, "node_cpu_hourly_cost", r.nodeUID, expected)
		return last == nil, nil
	})
	if err != nil {
		return "", err
	}
	if !ok {
		return "", last
	}
	return observed, nil
}
