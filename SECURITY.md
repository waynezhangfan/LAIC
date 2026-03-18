# Security Policy

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.1.x   | ✅ Yes    |

## Reporting a Vulnerability

Please do **not** report security vulnerabilities through public GitHub issues.

Instead, report them by emailing the maintainers directly. You can find contact information in the repository's GitHub profile.

Please include:

- A description of the vulnerability
- Steps to reproduce
- Potential impact
- Any suggested mitigations

You will receive a response within 72 hours. We will work with you to understand and address the issue before any public disclosure.

## Security Scope

### In scope

- Authentication bypass in the remote gateway
- Information leakage via shared memory (cross-process boundary violations)
- TLS/mTLS configuration weaknesses
- Denial of service via malformed messages

### Out of scope

- Vulnerabilities in dependencies (report to the upstream project)
- Issues requiring physical access to the machine
- Social engineering

## Security Design Notes

- Local IPC has no authentication layer. Trust is established at the OS process boundary. Only processes with appropriate OS permissions can access the shared memory segments.
- The remote gateway enforces authentication before any skill invocation. Token comparison uses constant-time comparison to prevent timing attacks.
- mTLS is available for environments requiring mutual authentication.
- Blob transfer checksums (CRC32) detect accidental corruption but are not a security mechanism.
