package engine

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Metadata values are strings on disk and in the WAL. A typed value (a
// number, a bool or a list of strings) is stored as a string starting with
// typedMark and a type letter, so data written before types existed reads
// back unchanged as plain strings. Values are encoded and decoded at the
// API boundary with EncodeNumber, EncodeBool, EncodeList and Decode.
const (
	typedMark = "\x1e"
	listSep   = "\x1f"
)

// EncodeNumber stores x as a number.
func EncodeNumber(x float64) string { return typedMark + "n" + NumberText(x) }

// NumberText is the canonical text of x, the form eq filters compare
// against: 5 for 5.0, 0.25, 1e+21.
func NumberText(x float64) string {
	if math.Abs(x) < 1e21 {
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return strconv.FormatFloat(x, 'g', -1, 64)
}

func EncodeBool(b bool) string { return typedMark + "b" + strconv.FormatBool(b) }

func EncodeList(items []string) string {
	return typedMark + "l" + strings.Join(items, listSep)
}

// Kind is what a stored metadata value holds.
type Kind byte

const (
	KindString Kind = iota
	KindNumber
	KindBool
	KindList
)

// Decode returns what v holds. The string form is v itself for a plain
// string, the canonical text of a number or bool ("5", "true"), and nil
// for a list, whose items are returned instead.
func Decode(v string) (kind Kind, text string, items []string) {
	if !strings.HasPrefix(v, typedMark) || len(v) < 2 {
		return KindString, v, nil
	}
	body := v[2:]
	switch v[1] {
	case 'n':
		return KindNumber, body, nil
	case 'b':
		return KindBool, body, nil
	case 'l':
		if body == "" {
			return KindList, "", []string{}
		}
		return KindList, "", strings.Split(body, listSep)
	default:
		// A type this version doesn't know (writes refuse one) reads as
		// the raw string rather than being misread as another type.
		return KindString, v, nil
	}
}

// scalars is what filters and the postings index see: a list's items, or
// the single value of anything else.
func scalars(v string) []string {
	k, text, items := Decode(v)
	if k == KindList {
		return items
	}
	return []string{text}
}

func checkValue(k, v string) error {
	if !strings.HasPrefix(v, typedMark) {
		return nil
	}
	bad := func(why string) error { return fmt.Errorf("%w: metadata %q: %s", ErrBadMetadata, k, why) }
	if len(v) < 2 {
		return bad("starts with the reserved byte 0x1e")
	}
	body := v[2:]
	switch v[1] {
	case 'n':
		x, err := strconv.ParseFloat(body, 64)
		if err != nil || math.IsNaN(x) || math.IsInf(x, 0) {
			return bad("not a finite number")
		}
	case 'b':
		if body != "true" && body != "false" {
			return bad("not a bool")
		}
	case 'l':
		if strings.Contains(body, typedMark) {
			return bad("a list item contains the reserved byte 0x1e")
		}
	default:
		return bad("starts with the reserved byte 0x1e")
	}
	return nil
}
