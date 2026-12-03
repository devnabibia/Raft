# Security Policy

## Scope

RaftKV is an educational implementation of the Raft consensus algorithm. It is
not currently hardened for deployment on untrusted networks or for storing
sensitive production data.

The current implementation has important limitations:

- Client-facing routes require a shared bearer token of at least 32 bytes.
  This is cluster-wide authentication only: there are no individual identities,
  roles, key-level permissions, or token rotation. Protect the token as a secret.
- Inter-node traffic uses a shared secret but plain HTTP; it is not encrypted.
- The cluster secret and client bearer token must each be at least 32 bytes. The daemon now refuses to start
  when it is missing or too short. Generate it with a cryptographically secure
  random generator, share it only among cluster nodes, and keep it out of source
  control and command history.
- There is no built-in TLS termination, rate limiting, audit log, or secrets
  rotation mechanism.
- Cluster membership is static and must be configured consistently on every
  node.
- The HTTP client API and operational endpoints (including `/status`) are not
  access-controlled. HTTP redirects between nodes are also plain HTTP.

Do not expose node ports directly to the public internet. For any non-local
deployment, use a private network or VPN for node-to-node communication, and
place a separately authenticated and TLS-terminating gateway in front of the
client API. Restrict firewall rules so only trusted clients and cluster peers
can reach the relevant ports. This is a containment measure, not a substitute
for native authentication and TLS.

## Reporting a vulnerability

Please do not publish exploitable details in a public issue. Contact the
repository owner privately through GitHub's
[private vulnerability reporting](https://github.com/devnabibia/Raft/security/advisories/new)
feature when it is enabled. Include the affected commit, impact, reproduction
steps, and any suggested mitigation.

Please allow reasonable time to investigate and prepare a fix before public
disclosure.
