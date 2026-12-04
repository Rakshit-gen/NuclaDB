package main

import (
	"flag"
	"fmt"
	"sort"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// parseArgs parses fs's flags wherever they appear in args and returns the
// other arguments in order, so "insert 1 0.5,0.1 -tenant docs" and
// "insert -tenant docs -id 1 -vector 0.5,0.1" both work. An argument that
// starts with "-" followed by a digit or "." is a value (a vector such as
// -0.5,0.1), not a flag.
func parseArgs(fs *flag.FlagSet, args []string) []string {
	var pos []string
	for {
		for len(args) > 0 && isNegativeNumber(args[0]) {
			pos, args = append(pos, args[0]), args[1:]
		}
		_ = fs.Parse(args) // flag.ExitOnError: Parse exits on a bad flag
		args = fs.Args()
		if len(args) == 0 {
			return pos
		}
		if !isNegativeNumber(args[0]) {
			pos, args = append(pos, args[0]), args[1:]
		}
	}
}

func isNegativeNumber(s string) bool {
	return len(s) > 1 && s[0] == '-' && (s[1] == '.' || (s[1] >= '0' && s[1] <= '9'))
}

// orArg returns flagVal, or else the first of pos, or else "".
func orArg(flagVal string, pos []string) string {
	if flagVal != "" || len(pos) == 0 {
		return flagVal
	}
	return pos[0]
}

// oneArg is orArg for a command that takes a single argument. It fails on
// any more, so "delete 1 2" can't delete just 1 and report success.
func oneArg(flagVal string, pos []string) (string, error) {
	val := orArg(flagVal, pos)
	if flagVal == "" && len(pos) > 0 {
		pos = pos[1:]
	}
	if len(pos) > 0 {
		return "", fmt.Errorf("unexpected argument %q: this command takes one", pos[0])
	}
	return val, nil
}

// commands lists every subcommand, for suggestions.
var commands = []string{
	"quickstart", "create-tenant", "tenants", "set-quota", "delete-tenant",
	"create-key", "keys", "revoke-key", "insert", "batch-upsert", "import",
	"get", "update-metadata", "list", "count", "search", "delete", "ping",
	"version", "completion", "help",
}

// suggest returns the commands within two edits of s, closest first.
func suggest(s string) []string {
	type hit struct {
		cmd string
		d   int
	}
	var hits []hit
	for _, c := range commands {
		if d := editDistance(s, c); d <= 2 || strings.HasPrefix(c, s) {
			hits = append(hits, hit{c, d})
		}
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].d < hits[j].d })
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.cmd
	}
	return out
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}

// hint returns a line of advice for a server error, or "".
func hint(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	msg := strings.ToLower(st.Message())
	switch {
	case st.Code() == codes.InvalidArgument && strings.Contains(msg, "dimension"):
		return "Every vector in a tenant has the same length. See each tenant's dim with\n" +
			"  \"nucladb-cli tenants\", or pass -tenant <new-name> to make one sized for this vector."
	case st.Code() == codes.NotFound && strings.Contains(msg, "tenant"):
		return "Create it with \"nucladb-cli create-tenant <name>\", or list them with \"nucladb-cli tenants\"."
	case st.Code() == codes.Unauthenticated:
		return "This server needs an API key: export NUCLADB_API_KEY=<key>"
	case st.Code() == codes.PermissionDenied:
		return "Your API key doesn't cover this tenant or command."
	}
	return ""
}

// connFailure reports whether err means this client couldn't connect,
// as opposed to a server answering Unavailable for something behind it,
// such as a cluster shard whose leader is down.
func connFailure(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		return false
	}
	msg := st.Message()
	for _, s := range []string{"connection error", "transport:", "dial tcp", "no such host", "connection refused"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// errorText is err without gRPC's "rpc error: code = X desc =" prefix.
func errorText(err error) string {
	if st, ok := status.FromError(err); ok {
		return st.Message()
	}
	return err.Error()
}

// usageError is returned for a missing argument; main prints the
// command's usage line with it.
func usageError(usage string) error {
	return fmt.Errorf("usage: nucladb-cli %s", usage)
}
