package validate

import (
	"encoding/json"
	"fmt"
	"os"
)

// RecordDefect appends one JSON line and prints the expected-failure line.
// An empty path rejects the assertion, matching a run that did not ask to record defects.
func RecordDefect(path string) Defect {
	return func(issue, assertion string) error {
		if path == "" {
			return fmt.Errorf("%s", assertion)
		}
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		line, err := json.Marshal(map[string]string{"issue": issue, "assertion": assertion})
		if err != nil {
			return err
		}
		if _, err := f.Write(append(line, '\n')); err != nil {
			return err
		}
		fmt.Printf("EXPECTED FAILURE %s: %s\n", issue, assertion)
		return nil
	}
}
