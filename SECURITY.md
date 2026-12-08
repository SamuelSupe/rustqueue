# Security Policy

## Supported Versions

Security fixes are maintained for the current minor release line and the
immediately preceding minor release line once `1.0.0` is published. During the
`0.x` pre-1.0 series, security fixes are released on the latest `0.x` minor
branch.

| Version | Supported |
| --- | --- |
| `1.x` (latest and N-1 minor) | Yes (once released) |
| `0.11.x` / `0.12.x` | Latest patch release |
| `< 0.11.0` | No |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately through GitHub Security Advisories:

- <https://github.com/SamuelSupe/rustqueue/security/advisories/new>

Include, where possible:

- Affected component(s) (`rustqueued`, `rustqueue-proxy`, `rustqueue-discovery`,
  `rustqueue-operator`, `rustqueue-console`, `rustqueuectl`, or Helm chart).
- Exact version or commit SHA and Kubernetes/OS configuration.
- Reproduction steps, proof of concept, or failing input (for parser/fuzz bugs).
- Potential impact (authentication bypass, cross-tenant data access, DoS,
  storage corruption, privilege escalation, etc.).

We aim to acknowledge reports within 3 business days and provide a remediation
timeline or advisory coordination plan within 7 business days.

## Security Model and Trust Boundaries

RustQueue is designed for **trusted internal networks** (typically a private
Kubernetes cluster):

- **NSQ TCP clients**: Optional TLS/mTLS (`security.tls.required`,
  `security.tls.require_client_certificate`) and optional external NSQ `AUTH`
  (`security.auth_http_addresses`). Certificates are supplied by the cluster
  operator; RustQueue does not run an internal CA.
- **HTTP, WebSocket, and control plane**: Broker HTTP (`:4151`), Discovery
  (`:4161`), Proxy HTTP (`:4151`), and Console (`:4180`) serve plain HTTP inside
  the cluster and rely on scoped bearer tokens (`admin-token`, `registry-token`,
  `console-token`, optional `publish-token`), Kubernetes `NetworkPolicy`, and
  RBAC. Expose HTTP/WebSocket or Console externally only behind TLS-terminating
  Ingress, Gateway, VPN, or service mesh (and set `console.secureCookie=true`
  when Console is accessed over HTTPS).
- **Console**: Never reads message bodies, Kubernetes Secrets, or container
  logs. Topic/Channel mutations are disabled by default and guarded by
  same-origin checks, `HttpOnly` + `SameSite=Strict` session cookies, CSRF
  tokens, and single-use resource-bound action challenges.
- **Container hardening**: All runtime and operator pods run as non-root
  (`65532:65532`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation:
  false`, `capabilities.drop: ["ALL"]`, and `RuntimeDefault` seccomp (or an
  explicit node-local profile only when `io_uring` is opted in).
