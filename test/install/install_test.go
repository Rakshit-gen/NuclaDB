// Package install tests install.sh against fake releases served from
// disk, with stand-in cosign and gh commands, so each way a release can
// be forged or a check skipped is covered without the network.
package install

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The fake cosign accepts a bundle only when it reads "signed:<tag>" for
// the tag in the certificate identity it was asked to check, so a
// signature made for another tag fails like the real one would.
const fakeCosign = `#!/bin/sh
bundle= ident=
while [ $# -gt 0 ]; do
  case $1 in --bundle) bundle=$2; shift ;; --certificate-identity) ident=$2; shift ;; esac
  shift
done
case $ident in https://github.com/Rakshit-gen/NuclaDB/.github/workflows/release.yml@refs/tags/*) ;; *) exit 1 ;; esac
[ "$(cat "$bundle")" = "signed:${ident##*@refs/tags/}" ]
`

// The fake gh is logged in and has an attestation for the ref in
// $GH_ATTESTED_REF only.
const fakeGh = `#!/bin/sh
[ "$1 $2" = "auth status" ] && exit 0
[ "$1 $2" = "attestation verify" ] || exit 1
ref=
while [ $# -gt 0 ]; do
  case $1 in --source-ref) ref=$2; shift ;; esac
  shift
done
[ -n "$ref" ] && [ "$ref" = "$GH_ATTESTED_REF" ]
`

type release struct {
	tag        string
	bundle     string // checksums.txt.sigstore.json contents; empty: none
	badSum     bool   // checksums.txt lists the wrong hash
	cosign, gh bool   // which verifiers are on PATH
	ghRef      string // the ref gh has an attestation for
	env        []string
}

// run installs from a fake release and returns install.sh's output and
// whether it installed the binaries.
func run(t *testing.T, r release) (string, bool) {
	t.Helper()
	dir := t.TempDir()
	rel := filepath.Join(dir, "release")
	bin := filepath.Join(dir, "bin")
	path := filepath.Join(dir, "path")
	for _, d := range []string{rel, path} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	archive := fmt.Sprintf("nucladb_%s_%s_%s.tar.gz", strings.TrimPrefix(r.tag, "v"), runtime.GOOS, runtime.GOARCH)
	data := tarball(t, map[string]string{"nucladbd": "#!/bin/sh\n", "nucladb-cli": "#!/bin/sh\n"})
	write(t, filepath.Join(rel, archive), data, 0o644)
	sum := fmt.Sprintf("%x", sha256.Sum256(data))
	if r.badSum {
		sum = fmt.Sprintf("%x", sha256.Sum256([]byte("something else")))
	}
	write(t, filepath.Join(rel, "checksums.txt"), []byte(sum+"  "+archive+"\n"), 0o644)
	if r.bundle != "" {
		write(t, filepath.Join(rel, "checksums.txt.sigstore.json"), []byte(r.bundle), 0o644)
	}

	// PATH holds only the tools install.sh needs, so a real cosign or gh
	// on this machine can't stand in for the fakes.
	for _, tool := range []string{"curl", "tar", "gzip", "grep", "awk", "sed", "head", "cat", "mkdir", "mktemp", "mv", "chmod", "rm", "uname", "sha256sum", "shasum", "perl"} {
		if p, err := exec.LookPath(tool); err == nil {
			if err := os.Symlink(p, filepath.Join(path, tool)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if r.cosign {
		write(t, filepath.Join(path, "cosign"), []byte(fakeCosign), 0o755)
	}
	if r.gh {
		write(t, filepath.Join(path, "gh"), []byte(fakeGh), 0o755)
	}

	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs("../../install.sh")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(sh, script)
	cmd.Env = append([]string{
		"PATH=" + path,
		"HOME=" + dir,
		"TMPDIR=" + dir,
		"NUCLADB_VERSION=" + r.tag,
		"NUCLADB_BIN_DIR=" + bin,
		"NUCLADB_RELEASE_URL=file://" + rel,
		"GH_ATTESTED_REF=" + r.ghRef,
	}, r.env...)
	out, _ := cmd.CombinedOutput()
	_, statErr := os.Stat(filepath.Join(bin, "nucladbd"))
	return string(out), statErr == nil
}

func tarball(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var b strings.Builder
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for name, body := range files {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o755, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return []byte(b.String())
}

func write(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

func TestInstall(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("install.sh is for Linux and macOS")
	}
	const tag = "v9.0.0" // after signing began
	cases := []struct {
		name    string
		r       release
		install bool
		output  string // must appear in the output
	}{
		{"cosign accepts a valid signature",
			release{tag: tag, bundle: "signed:" + tag, cosign: true}, true, "signature checked with cosign"},
		{"gh accepts an attestation for the tag",
			release{tag: tag, gh: true, ghRef: "refs/tags/" + tag}, true, "signature checked with gh"},
		{"cosign rejects an invalid signature",
			release{tag: tag, bundle: "garbage", cosign: true}, false, "not signed by"},
		{"cosign rejects a signature for another tag",
			release{tag: tag, bundle: "signed:v8.0.0", cosign: true}, false, "not signed by"},
		{"gh rejects an attestation for another tag",
			release{tag: tag, gh: true, ghRef: "refs/tags/v8.0.0"}, false, "no attestation"},
		{"a signed-era release with no signature fails",
			release{tag: tag, cosign: true}, false, "has no signature"},
		{"no way to check the signature fails by default",
			release{tag: tag, bundle: "signed:" + tag}, false, "can't check the signature"},
		{"NUCLADB_VERIFY=none opts out",
			release{tag: tag, env: []string{"NUCLADB_VERIFY=none"}}, true, "not checking the signature"},
		{"a checksum mismatch fails even when signed",
			release{tag: tag, bundle: "signed:" + tag, cosign: true, badSum: true}, false, "checksum mismatch"},
		{"a checksum mismatch fails on an unsigned release",
			release{tag: "v0.5.1", badSum: true}, false, "checksum mismatch"},
		{"an unsigned old release installs with a warning",
			release{tag: "v0.5.1"}, true, "predates signed releases"},
		{"NUCLADB_VERIFY=require refuses an unsigned old release",
			release{tag: "v0.5.1", env: []string{"NUCLADB_VERIFY=require"}}, false, "refuses it"},
		{"NUCLADB_VERIFY=require can't be bypassed by building from source",
			release{tag: tag, env: []string{"NUCLADB_VERIFY=require", "NUCLADB_BUILD_FROM_SOURCE=1"}}, false, "can't be used with NUCLADB_VERIFY=require"},
		{"an unknown NUCLADB_VERIFY value fails",
			release{tag: tag, bundle: "signed:" + tag, cosign: true, env: []string{"NUCLADB_VERIFY=maybe"}}, false, "NUCLADB_VERIFY must be"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, installed := run(t, c.r)
			if installed != c.install {
				t.Fatalf("installed=%v, want %v; output:\n%s", installed, c.install, out)
			}
			if !strings.Contains(out, c.output) {
				t.Fatalf("output doesn't mention %q:\n%s", c.output, out)
			}
		})
	}
}
