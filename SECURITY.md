# Security Policy

## Supported Versions

Security fixes are provided for the latest release line of GooseDB (`v1.0.x` and pre-release candidates leading to `v1.0.0`). Earlier pre-1.0 releases are not maintained.

| Version | Supported |
| --- | --- |
| `1.0.x` / `1.0.0-rc*` | Yes |
| `< 1.0.0-rc1` | No |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues, discussions, or pull requests.

Instead, report suspected vulnerabilities privately using GitHub Security Advisories:

- https://github.com/GeeseLabs/goosedb/security/advisories/new

Include as much of the following as you can so we can reproduce and triage the issue quickly:

- GooseDB version or commit SHA, deployment mode (`serve`, `worker`, `ui`, embedded SDK/C ABI), and OS/architecture.
- A clear description of the vulnerability, affected component, and security impact.
- Minimal reproduction steps, proof-of-concept SQL/HTTP requests, or configuration snippets (with any real secrets redacted).

## Response Process

- We aim to acknowledge private reports within **3 business days**.
- After confirmation, we will work with you on a fix, coordinate a release, and publish a security advisory crediting reporters who wish to be acknowledged.

## Security Architecture

For details on GooseDB's authentication, authorization scopes, local path confinement, outbound SSRF protections, and deployment hardening, see:

- [Security & Deployment Guide](docs/guide/cluster/security-and-deployment.md)
- [Security Architecture](docs/architecture/security.md)
