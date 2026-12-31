package bingen

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
)

// invalidJSON marks a decoder that succeeded but printed something that is not JSON.
type invalidJSON struct{ error }

// Decode runs the bingen-inspect decoder over one persisted file and returns its JSON.
func Decode(decoder, kind, input string) (Object, []byte, error) {
	var stdout, stderr bytes.Buffer
	command := exec.Command(decoder, "--type", kind, "--input", input)
	command.Stdout, command.Stderr = &stdout, &stderr
	if err := command.Run(); err != nil {
		return nil, nil, errors.New(stderr.String())
	}
	var data Object
	if err := json.Unmarshal(stdout.Bytes(), &data); err != nil {
		return nil, stdout.Bytes(), invalidJSON{fmt.Errorf("%s decoded JSON is invalid: %w", kind, err)}
	}
	return data, stdout.Bytes(), nil
}

func indented(v any) []byte {
	encoded, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fail("encode: %v", err)
	}
	return append(encoded, '\n')
}
