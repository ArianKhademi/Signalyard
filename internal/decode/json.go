package decode

import (
	"bytes"
	"encoding/json"
)

// jsonMarshal is json.Marshal without HTML escaping, so log bodies containing
// <, > or & are stored as written.
func jsonMarshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	return b[:len(b)-1], nil // drop trailing newline
}
