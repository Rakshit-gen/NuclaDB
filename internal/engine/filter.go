package engine

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
)

// FilterOp is how a Filter compares a metadata value.
type FilterOp int

const (
	OpEq     FilterOp = iota // value equals Values[0]
	OpNe                     // key missing, or value differs from Values[0]
	OpIn                     // value is one of Values
	OpNotIn                  // key missing, or value is none of Values
	OpGt                     // value, read as a number, > Values[0]
	OpGte                    // >=
	OpLt                     // <
	OpLte                    // <=
	OpExists                 // key is present, any value
)

// Filter is one condition on a vector's metadata. Search keeps vectors that
// match every filter it's given.
type Filter struct {
	Key    string
	Op     FilterOp
	Values []string
}

// Eq is the common case: key must equal value.
func Eq(key, value string) Filter { return Filter{Key: key, Op: OpEq, Values: []string{value}} }

// ErrBadFilter is returned for a filter with the wrong number of values or
// a non-numeric value on a numeric comparison.
var ErrBadFilter = errors.New("engine: bad filter")

// MaxFilters and MaxFilterValues bound the work one search's filter can ask for.
const (
	MaxFilters      = 32
	MaxFilterValues = 1024
)

func (f Filter) validate() error {
	switch f.Op {
	case OpEq, OpNe:
		if len(f.Values) != 1 {
			return fmt.Errorf("%w: %q needs exactly one value", ErrBadFilter, f.Key)
		}
	case OpIn, OpNotIn:
		if len(f.Values) == 0 || len(f.Values) > MaxFilterValues {
			return fmt.Errorf("%w: %q needs 1 to %d values", ErrBadFilter, f.Key, MaxFilterValues)
		}
	case OpGt, OpGte, OpLt, OpLte:
		if len(f.Values) != 1 {
			return fmt.Errorf("%w: %q needs exactly one value", ErrBadFilter, f.Key)
		}
		if _, err := strconv.ParseFloat(f.Values[0], 64); err != nil {
			return fmt.Errorf("%w: %q compares against non-number %q", ErrBadFilter, f.Key, f.Values[0])
		}
	case OpExists:
	default:
		return fmt.Errorf("%w: unknown op %d", ErrBadFilter, f.Op)
	}
	return nil
}

// match tests md against f. A list value matches eq, in and the numeric
// ops when any of its items does, and ne and not_in when none does.
func (f Filter) match(md map[string]string) bool {
	v, ok := md[f.Key]
	if f.Op == OpExists {
		return ok
	}
	if !ok {
		return f.Op == OpNe || f.Op == OpNotIn
	}
	any := slices.ContainsFunc(scalars(v), func(s string) bool { return f.matchOne(s) })
	if f.Op == OpNe || f.Op == OpNotIn {
		return !any
	}
	return any
}

// matchOne tests one value; ne and not_in are tested as eq and in.
func (f Filter) matchOne(v string) bool {
	switch f.Op {
	case OpEq, OpNe:
		return v == f.Values[0]
	case OpIn, OpNotIn:
		return slices.Contains(f.Values, v)
	}
	// Numeric comparison. A value that isn't a number never matches.
	x, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return false
	}
	want, _ := strconv.ParseFloat(f.Values[0], 64)
	switch f.Op {
	case OpGt:
		return x > want
	case OpGte:
		return x >= want
	case OpLt:
		return x < want
	default:
		return x <= want
	}
}

func matchesFilters(md map[string]string, filters []Filter) bool {
	for _, f := range filters {
		if !f.match(md) {
			return false
		}
	}
	return true
}
