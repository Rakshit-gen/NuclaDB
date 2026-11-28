package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Metadata is a metadata map that reads and writes typed JSON values:
// a string, a number, true or false, or a list of strings.
type Metadata map[string]string

func (m *Metadata) UnmarshalJSON(b []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	out := make(Metadata, len(raw))
	for k, v := range raw {
		s, err := ValueFromJSON(v)
		if err != nil {
			return fmt.Errorf("metadata %q: %w", k, err)
		}
		out[k] = s
	}
	*m = out
	return nil
}

// ValueFromJSON is the stored form of one JSON metadata value.
func ValueFromJSON(v json.RawMessage) (string, error) {
	v = bytes.TrimSpace(v)
	if len(v) == 0 {
		return "", fmt.Errorf("empty value")
	}
	switch v[0] {
	case '"':
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return "", err
		}
		if strings.HasPrefix(s, typedMark) {
			return "", fmt.Errorf("a string can't start with the byte 0x1e")
		}
		return s, nil
	case '[':
		var items []string
		if err := json.Unmarshal(v, &items); err != nil {
			return "", fmt.Errorf("a list can only hold strings")
		}
		for _, it := range items {
			if strings.ContainsAny(it, typedMark+listSep) {
				return "", fmt.Errorf("a list item can't contain the bytes 0x1e or 0x1f")
			}
		}
		return EncodeList(items), nil
	case 't', 'f':
		var b bool
		if err := json.Unmarshal(v, &b); err != nil {
			return "", err
		}
		return EncodeBool(b), nil
	case '{':
		return "", fmt.Errorf("nested objects aren't supported; use a dotted key such as author.name")
	case 'n':
		return "", fmt.Errorf("null isn't a value; leave the key out")
	}
	x, err := strconv.ParseFloat(string(v), 64)
	if err != nil {
		return "", fmt.Errorf("not a string, number, bool or list of strings")
	}
	return EncodeNumber(x), nil
}

// JSONValue is v as the JSON value it was written as. Numbers come back
// as json.Number so their digits are kept exactly.
func JSONValue(v string) any {
	switch k, text, items := Decode(v); k {
	case KindNumber:
		return json.Number(text)
	case KindBool:
		return text == "true"
	case KindList:
		return items
	default:
		return text
	}
}

func (m Metadata) MarshalJSON() ([]byte, error) {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = JSONValue(v)
	}
	return json.Marshal(out)
}

// FilterValue is a filter operand: a JSON string, number or bool, read as
// the text eq, in and the numeric comparisons use.
type FilterValue string

func (f *FilterValue) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	switch {
	case len(b) > 0 && b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = FilterValue(s)
	case bytes.Equal(b, []byte("true")) || bytes.Equal(b, []byte("false")):
		*f = FilterValue(b)
	default:
		x, err := strconv.ParseFloat(string(b), 64)
		if err != nil {
			return fmt.Errorf("filter value %s isn't a string, number or bool", b)
		}
		*f = FilterValue(NumberText(x))
	}
	return nil
}
