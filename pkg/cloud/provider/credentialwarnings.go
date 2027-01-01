package provider

import (
	"strings"
	"sync"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/cloud/models"
)

// credentialFields lists the CustomPricing fields that hold cloud credentials, by the key used
// in the pricing ConfigMap and the JSON config file.
var credentialFields = []struct {
	key   string
	value func(*models.CustomPricing) string
}{
	{"awsServiceKeySecret", func(c *models.CustomPricing) string { return c.AwsServiceKeySecret }},
	{"azureClientSecret", func(c *models.CustomPricing) string { return c.AzureClientSecret }},
	{"alibabaServiceKeySecret", func(c *models.CustomPricing) string { return c.AlibabaServiceKeySecret }},
}

// credentialWarnings records which (source kind, field) warnings have been logged, so that each
// is logged once per process.
var credentialWarnings sync.Map

const (
	credentialSourceConfigMap  = "configmap"
	credentialSourceConfigFile = "file"
)

// warnCredentialOnce logs the formatted warning the first time it is called for a given source
// kind and field. Callers name the field and its source, never its value.
func warnCredentialOnce(sourceKind, field, format string, args ...any) {
	if _, logged := credentialWarnings.LoadOrStore(sourceKind+"/"+field, struct{}{}); logged {
		return
	}
	log.Warnf(format, args...)
}

// configMapKeyMatches reports whether a pricing ConfigMap key sets the given field. UpdateFromMap
// upper-cases the first letter of a key and then needs the exact field name, so only the first
// letter may differ in case. strings.EqualFold is used instead of a shared cases.Caser, which is
// not safe for concurrent use.
func configMapKeyMatches(key, field string) bool {
	return len(key) == len(field) && len(key) > 0 &&
		strings.EqualFold(key[:1], field[:1]) && key[1:] == field[1:]
}

// warnOnConfigMapCredentials logs a warning for each credential field set in the pricing
// ConfigMap data. Keys are matched the same way UpdateFromMap matches them to fields.
func warnOnConfigMapCredentials(configMapName string, data map[string]string) {
	for key, value := range data {
		if value == "" {
			continue
		}
		for _, field := range credentialFields {
			if configMapKeyMatches(key, field.key) {
				warnCredentialOnce(credentialSourceConfigMap, field.key,
					"%s is set in the pricing ConfigMap %q. Cloud credentials in ConfigMaps are deprecated and a later release will stop reading them; store them in a Kubernetes Secret or use workload identity instead",
					field.key, configMapName)
			}
		}
	}
}

// warnOnConfigFileCredentials logs a warning for each credential field set in a pricing config
// file. The file may be a mounted ConfigMap, a mounted Secret, or a file that OpenCost wrote after
// a configuration update; its path does not tell these apart.
func warnOnConfigFileCredentials(path string, pricing *models.CustomPricing) {
	if pricing == nil {
		return
	}
	for _, field := range credentialFields {
		if field.value(pricing) != "" {
			warnCredentialOnce(credentialSourceConfigFile, field.key,
				"%s is set in the pricing config file %s. If that file comes from a ConfigMap, note that cloud credentials in ConfigMaps are deprecated and a later release will stop reading them; store them in a Kubernetes Secret or use workload identity instead",
				field.key, path)
		}
	}
}
