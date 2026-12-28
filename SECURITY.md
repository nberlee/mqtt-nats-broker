# Security Policy

## Reporting a vulnerability

Please report security issues privately via GitHub's **"Report a vulnerability"**
(Security Advisories) on this repository, rather than opening a public issue.

Include a description, affected version/commit, and reproduction steps. We aim to
acknowledge within 5 business days and to coordinate a fix and disclosure
timeline with you.

## Scope

- The MQTT listener and its auth-passthrough handling.
- Handling of untrusted MQTT packet input.
- The container image and release artifacts.

NATS cluster hardening itself is out of scope — see the NATS security docs.

## Scans of the code

CI scans the broker's Go code and the workflow files with CodeQL on every change and weekly
on `main` (`CONTRIBUTING.md`, "Code scanning"). It does not scan tests, shell scripts or
Python.

## Known vulnerabilities in dependencies

CI scans the broker's Go code, its dependencies and the Go standard library with
`govulncheck` on every change and weekly on `main` (`CONTRIBUTING.md`, "Known
vulnerabilities"). A pull request that adds a Go module or npm package with a published
vulnerability fails as well. Neither covers:

- an already published release: compare it with `main` when an advisory appears;
- the MQTT core in `internal/mqtt`, which derives from nats-server's
  (`docs/PROVENANCE.md`). An advisory against nats-server names nats-server's module, so
  the scan cannot see that the same code is here. Each nats-server advisory has to be
  checked against `internal/mqtt` by hand;
- the container base images and the tools CI installs. They are pinned (`CONTRIBUTING.md`,
  "Pinned CI dependencies"), which keeps them from changing unseen, not from having a
  known vulnerability. The npm packages of the Markdown linter are checked when a pull
  request changes them, and not again after that.

## Supported versions

Until a `1.0` release, only the latest tagged release receives security fixes.
