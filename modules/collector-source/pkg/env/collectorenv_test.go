package env

import "testing"

func TestGetDCGMExporterPort(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int
	}{
		{name: "unset", value: "", want: DefaultDCGMExporterPort},
		{name: "valid", value: "9500", want: 9500},
		{name: "surrounding spaces", value: " 9500 ", want: 9500},
		{name: "lowest port", value: "1", want: 1},
		{name: "highest port", value: "65535", want: 65535},
		{name: "not a number", value: "abc", want: DefaultDCGMExporterPort},
		{name: "zero", value: "0", want: DefaultDCGMExporterPort},
		{name: "negative", value: "-1", want: DefaultDCGMExporterPort},
		{name: "too large", value: "65536", want: DefaultDCGMExporterPort},
		{name: "overflows int", value: "99999999999999999999", want: DefaultDCGMExporterPort},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(DCGMExporterPortEnvVar, tt.value)

			if got := GetDCGMExporterPort(); got != tt.want {
				t.Errorf("GetDCGMExporterPort() = %d, want %d", got, tt.want)
			}
		})
	}
}
