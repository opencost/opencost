package cloud

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/opencost/opencost/core/pkg/util/json"
)

func TestRedactJSONError(t *testing.T) {
	const secret = "SUPERSECRETPRIVATEKEYMATERIAL"
	inputs := map[string]string{
		"syntax error":      `{"type":"service_account","private_key":"` + secret + `","x" 1}`,
		"type error":        `{"private_key":123,"note":"` + secret + `"}`,
		"truncated input":   `{"private_key":"` + secret,
		"unexpected symbol": `{"private_key":"` + secret + `"}}}`,
	}
	for name, input := range inputs {
		t.Run(name, func(t *testing.T) {
			var m map[string]string
			err := json.Unmarshal([]byte(input), &m)
			if err == nil {
				t.Fatal("expected a decode error")
			}
			if name != "unexpected symbol" && !strings.Contains(err.Error(), "SUPERSECRET") {
				// documents why the redaction exists; the library may change its messages
				t.Logf("decoder error no longer carries the input: %s", err)
			}

			redacted := RedactJSONError(err)
			if strings.Contains(redacted.Error(), "SUPERSECRET") || strings.Contains(redacted.Error(), "bigger context") {
				t.Errorf("redacted error still carries the input: %s", redacted)
			}
			if !strings.Contains(redacted.Error(), "input omitted") {
				t.Errorf("redacted error should say that the input was omitted: %s", redacted)
			}
			wrapped := fmt.Errorf("outer: %w", redacted)
			if strings.Contains(wrapped.Error(), "SUPERSECRET") {
				t.Errorf("wrapped error leaks the input: %s", wrapped)
			}
			if !errors.Is(wrapped, err) {
				t.Error("the original error must stay reachable through errors.Is")
			}
		})
	}

	if RedactJSONError(nil) != nil {
		t.Error("nil must stay nil")
	}
	plain := errors.New("no excerpt here")
	if RedactJSONError(plain) != plain {
		t.Error("errors without an input excerpt must be returned unchanged")
	}
}

type testAuthorizer struct {
	Config
	Secret string `json:"secret"`
}

func (a *testAuthorizer) MarshalJSON() ([]byte, error) { return json.Marshal(map[string]string{}) }
func (a *testAuthorizer) UnmarshalJSON(b []byte) error {
	return fmt.Errorf("always fails: %s", "boom")
}

func TestAuthorizerFromInterface_ErrorsDoNotCarryValues(t *testing.T) {
	selector := func(string) (*testAuthorizer, error) { return &testAuthorizer{}, nil }
	value := map[string]interface{}{
		AuthorizerTypeProperty: "test",
		"private_key":          "SUPERSECRETPRIVATEKEYMATERIAL",
	}
	_, err := AuthorizerFromInterface[*testAuthorizer](value, selector)
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "SUPERSECRET") {
		t.Errorf("error leaks the authorizer value: %s", err)
	}
}
