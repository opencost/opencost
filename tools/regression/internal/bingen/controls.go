package bingen

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Validator checks one decoded set of outputs and returns its first rejection.
type Validator func(decoded map[string]Object) error

// CheckControls proves a validator rejects a truncated export and a validly encoded
// wrong value. rejection is the text the wrong-value failure must contain, so an
// unrelated failure cannot pass for the intended one.
func CheckControls(decoder, kind, source string, decoded map[string]Object, validate Validator, rejection, output string) (err error) {
	defer guard(&err)
	if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
		fail("%v", err)
	}
	if err := os.Mkdir(output, 0o755); err != nil {
		fail("%v", err)
	}
	if err := validate(decoded); err != nil {
		return err
	}
	data, rerr := os.ReadFile(source)
	if rerr != nil {
		fail("%v", rerr)
	}
	if len(data) < 2 {
		fail("%s: original export is too short for the truncation control", kind)
	}
	truncated := filepath.Join(output, "truncated")
	if werr := os.WriteFile(truncated, data[:len(data)/2], 0o644); werr != nil {
		fail("%v", werr)
	}
	var message string
	if value, _, derr := Decode(decoder, kind, truncated); derr != nil {
		message = derr.Error()
	} else {
		if verr := validate(withKind(decoded, kind, value)); verr == nil {
			fail("%s: truncated export passed semantic validation", kind)
		} else {
			message = "decoded truncated data rejected by semantic validation: " + verr.Error() + "\n"
		}
	}
	if werr := os.WriteFile(filepath.Join(output, "truncation.txt"), []byte(message), 0o644); werr != nil {
		fail("%v", werr)
	}
	mutation := filepath.Join(output, "mutated")
	if out, merr := exec.Command(decoder, "--type", kind, "--input", source, "--mutate-output", mutation).CombinedOutput(); merr != nil {
		fail("%s: failed to encode mutation: %s", kind, strings.TrimSpace(string(out)))
	}
	changed, _, derr := Decode(decoder, kind, mutation)
	if derr != nil {
		fail("%s: mutated export did not decode: %s", kind, strings.TrimSpace(derr.Error()))
	}
	if werr := os.WriteFile(filepath.Join(output, "mutated.json"), indented(changed), 0o644); werr != nil {
		fail("%v", werr)
	}
	switch verr := validate(withKind(decoded, kind, changed)); {
	case verr == nil:
		fail("%s: validly encoded wrong value passed validation", kind)
	case !strings.Contains(verr.Error(), rejection):
		fail("%s: mutation failed for an unrelated reason: %v", kind, verr)
	default:
		if werr := os.WriteFile(filepath.Join(output, "mutation-rejection.txt"), []byte(verr.Error()+"\n"), 0o644); werr != nil {
			fail("%v", werr)
		}
	}
	return validate(decoded)
}

func withKind(decoded map[string]Object, kind string, value Object) map[string]Object {
	trial := make(map[string]Object, len(decoded)+1)
	for k, v := range decoded {
		trial[k] = v
	}
	trial[kind] = value
	return trial
}
