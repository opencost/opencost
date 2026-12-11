package cloud

import "regexp"

// jsonContextRx matches the excerpt of the input that json-iterator appends to its decode errors, for example
// `..., error found in #10 byte of ...|<input>|..., bigger context ...|<input>|...`.
var jsonContextRx = regexp.MustCompile(`(?s),? ?error found in #\d+ byte of .*$`)

// RedactJSONError removes the excerpt of the decoded input from a JSON decode error. Cloud configurations and key
// files carry credentials, and the excerpt would put them into logs and API responses. The result keeps the
// position and the reason of the failure. A nil error stays nil.
func RedactJSONError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := jsonContextRx.ReplaceAllString(msg, "")
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted + " (input omitted)", err: err}
}
