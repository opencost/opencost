// Package repo finds the OpenCost checkout a regression command works on.
package repo

import (
	"errors"
	"os"
	"path/filepath"
)

// Find returns the nearest directory at or above start that holds tools/regression/versions.json.
func Find(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "tools", "regression", "versions.json")); err == nil {
			return dir, nil
		}
		if filepath.Dir(dir) == dir {
			return "", errors.New("run from the OpenCost checkout or pass --repo-root")
		}
		dir = filepath.Dir(dir)
	}
}

// Resolve returns given when a command was told the checkout, and otherwise the checkout
// found from the working directory.
func Resolve(given string) (string, error) {
	if given != "" {
		return given, nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	return Find(dir)
}
