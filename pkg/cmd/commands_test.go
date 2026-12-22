package cmd

import (
	"os"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/pkg/cmd/costmodel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApplyPortFlag(t *testing.T) {
	// distinct from every port below, so an unwanted write to the config or env shows up
	const untouchedPort = 1234

	tests := []struct {
		name           string
		apiPortEnv     string // empty means API_PORT is unset
		portFlag       string // empty means --port is not passed
		wantConfigPort int
		wantAPIPort    int
	}{
		{
			name:           "flag set with API_PORT unset",
			portFlag:       "9100",
			wantConfigPort: 9100,
			wantAPIPort:    9100,
		},
		{
			name:           "flag wins over API_PORT",
			apiPortEnv:     "9100",
			portFlag:       "9003",
			wantConfigPort: 9003,
			wantAPIPort:    9003,
		},
		{
			name:           "flag not set leaves config and API_PORT alone",
			apiPortEnv:     "9100",
			wantConfigPort: untouchedPort,
			wantAPIPort:    9100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// t.Setenv restores the original value, or unsets it, after applyPortFlag writes to it
			t.Setenv(coreenv.APIPortEnvVar, tt.apiPortEnv)
			if tt.apiPortEnv == "" {
				require.NoError(t, os.Unsetenv(coreenv.APIPortEnvVar))
			}

			cmd := newCostModelCommand()
			if tt.portFlag != "" {
				require.NoError(t, cmd.Flags().Set("port", tt.portFlag))
			}
			config := &costmodel.Config{Port: untouchedPort}

			require.NoError(t, applyPortFlag(cmd, config))

			assert.Equal(t, tt.wantConfigPort, config.Port)
			assert.Equal(t, tt.wantAPIPort, coreenv.GetAPIPortWithDefault(9003))
		})
	}
}
