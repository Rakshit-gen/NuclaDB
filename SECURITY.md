# Security policy

## Reporting a vulnerability

Please don't report an exploitable vulnerability in a public issue, pull
request or discussion. Report it privately through GitHub:

https://github.com/Rakshit-gen/NuclaDB/security/advisories/new

That opens a private advisory only you and the maintainer can see. Include
what you found, the version (`nucladbd -version`), how to reproduce it,
and what an attacker could do with it. A proof of concept helps but isn't
required.

What to expect:

- An acknowledgement within 3 days.
- An assessment, and a fix plan if it's confirmed, within 14 days.
- A fixed release, then a published advisory (with a CVE where one
  applies) crediting you unless you'd rather not be named.

Please give us a chance to ship a fix before disclosing it elsewhere.

## Supported versions

Only the latest release gets security fixes. NuclaDB is pre-1.0, so a fix
ships as a new patch or minor release, not a backport.

## Checking a release

Each release signs `checksums.txt` with Sigstore from the release
workflow, and each archive has a GitHub build provenance attestation.
The release notes show the commands; in short:

```sh
cosign verify-blob --bundle checksums.txt.sigstore.json \
  --certificate-identity https://github.com/Rakshit-gen/NuclaDB/.github/workflows/release.yml@refs/tags/vX.Y.Z \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com checksums.txt
gh attestation verify nucladb_X.Y.Z_linux_amd64.tar.gz --repo Rakshit-gen/NuclaDB
```

`install.sh` runs one of these checks with `cosign` or a logged-in `gh`,
and refuses a release after v0.5.1 that fails it or that it can't check
(unless `NUCLADB_VERIFY=none`). v0.5.1 and earlier are checksum only.
