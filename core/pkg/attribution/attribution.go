// Package attribution defines the producer-mapping configuration shared by
// the inference-cost collector and the metrics sources that query
// attribution series. Both consume the same YAML file format; keeping one
// definition here prevents the copies from diverging (an earlier divergence
// already dropped estimated-only producers on one side but not the other).
package attribution

import (
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"gopkg.in/yaml.v2"
)

// ProducerScope defines scope filtering for an attribution producer.
type ProducerScope struct {
	ServingModels        []string `yaml:"servingModels" json:"servingModels"`
	ExcludeServingModels []string `yaml:"excludeServingModels" json:"excludeServingModels"`
	Namespaces           []string `yaml:"namespaces" json:"namespaces"`
}

// ProducerMapping defines the configuration for a single attribution producer.
type ProducerMapping struct {
	Name                        string        `yaml:"name" json:"name"`
	InputTokensSeries           string        `yaml:"inputTokensSeries" json:"inputTokensSeries"`
	OutputTokensSeries          string        `yaml:"outputTokensSeries" json:"outputTokensSeries"`
	InputTokensEstimatedSeries  string        `yaml:"inputTokensEstimatedSeries" json:"inputTokensEstimatedSeries"`
	OutputTokensEstimatedSeries string        `yaml:"outputTokensEstimatedSeries" json:"outputTokensEstimatedSeries"`
	TenantLabel                 string        `yaml:"tenantLabel" json:"tenantLabel"`
	WorkloadLabel               string        `yaml:"workloadLabel" json:"workloadLabel"`
	UserLabel                   string        `yaml:"userLabel" json:"userLabel"`
	ModelLabel                  string        `yaml:"modelLabel" json:"modelLabel"`
	NamespaceLabel              string        `yaml:"namespaceLabel" json:"namespaceLabel"`
	IdentitySentinel            string        `yaml:"identitySentinel" json:"identitySentinel"`
	UserSentinel                string        `yaml:"userSentinel" json:"userSentinel"`
	Scope                       ProducerScope `yaml:"scope" json:"scope"`
}

// ApplyDefaults fills the default values for a mapping's optional fields.
func ApplyDefaults(p *ProducerMapping) {
	if p.Name == "" {
		p.Name = "default"
	}
	if p.TenantLabel == "" {
		p.TenantLabel = "tenant_id"
	}
	if p.ModelLabel == "" {
		p.ModelLabel = "serving_model"
	}
	if p.NamespaceLabel == "" {
		p.NamespaceLabel = "deployment_namespace"
	}
	if p.IdentitySentinel == "" {
		p.IdentitySentinel = "unattributed"
	}
}

// configFile mirrors the YAML document holding multiple producers.
type configFile struct {
	Producers []ProducerMapping `yaml:"producers"`
}

// cache memoizes the last successfully parsed file, keyed by path and the
// file's modification time. Attribution runs per sub-window (and per
// collection tick), so without it a long attribution query would read and
// parse the file hundreds of times.
var cache = struct {
	sync.Mutex
	path     string
	modTime  time.Time
	mappings []*ProducerMapping
	valid    bool
}{}

// LoadFileCached returns the producer mappings parsed from the YAML file at
// path, memoized on the file's modification time so an unchanged file is not
// re-read or re-parsed. The file is reloaded when its modification time
// changes.
//
// When a changed file cannot be re-read or parsed (removed mid-update,
// partially written, invalid YAML), the last successfully parsed mappings
// are returned with a warning: serving the last good configuration beats
// silently dropping all attribution for the call. An error is returned only
// when the file has never been parsed successfully.
func LoadFileCached(path string) ([]*ProducerMapping, error) {
	cache.Lock()
	defer cache.Unlock()

	info, statErr := os.Stat(path)
	if statErr == nil && cache.valid && cache.path == path && info.ModTime() == cache.modTime {
		return cache.mappings, nil
	}

	if statErr == nil {
		mappings, err := parseFile(path)
		if err != nil {
			if cache.valid && cache.path == path {
				log.Warnf("InferenceCost: failed to reload attribution config at %s, serving the previous configuration: %v", path, err)
				return cache.mappings, nil
			}
			return nil, err
		}
		cache.path = path
		cache.modTime = info.ModTime()
		cache.mappings = mappings
		cache.valid = true
		return mappings, nil
	}

	if cache.valid && cache.path == path {
		log.Warnf("InferenceCost: attribution config at %s is no longer readable, serving the previous configuration: %v", path, statErr)
		return cache.mappings, nil
	}
	return nil, fmt.Errorf("reading attribution config file at %s: %w", path, statErr)
}

// parseFile reads and parses the producer mappings, applying defaults.
// Producer names must be unique after defaults are applied: dimension keys
// are stamped with the producer name, so two producers sharing one would
// have their traffic and counters merged while only the last mapping's
// scope and sentinel settings survive — silently dropping valid traffic or
// treating one producer's missing-identity sentinel as another's real
// tenant. Duplicates are rejected here, before the result is cached.
func parseFile(path string) ([]*ProducerMapping, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading attribution config file at %s: %w", path, err)
	}
	var cfg configFile
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing attribution config YAML: %w", err)
	}
	mappings := make([]*ProducerMapping, 0, len(cfg.Producers))
	seen := make(map[string]bool, len(cfg.Producers))
	for i := range cfg.Producers {
		p := cfg.Producers[i]
		ApplyDefaults(&p)
		if seen[p.Name] {
			return nil, fmt.Errorf("duplicate producer name %q in attribution config at %s: producer names must be unique after defaults (unnamed producers default to %q)", p.Name, path, "default")
		}
		seen[p.Name] = true
		mappings = append(mappings, &p)
	}
	return mappings, nil
}
