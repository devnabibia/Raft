# Security Policy

## Scope

RaftKV is an educational implementation of the Raft consensus algorithm. It is
not currently hardened for deployment on untrusted networks or for storing
sensitive production data.

The current implementation has important limitations:

- Client-facing HTTP endpoints do not provide authentication or authorization.
- Inter-node traffic uses a shared secret but plain HTTP; it is not encrypted.
- There is no built-in TLS termination, rate limiting, audit log, or secrets
  rotation mechanism.
- Cluster membership is static and must be configured consistently on every
  node.

Do not expose node ports directly to the public internet. Run nodes only on a
trusted private network and place authenticated, encrypted access controls in
front of any client-facing endpoint.

## Reporting a vulnerability

Please do not publish exploitable details in a public issue. Contact the
repository owner privately through GitHub's
[private vulnerability reporting](https://github.com/devnabibia/Raft/security/advisories/new)
feature when it is enabled. Include the affected commit, impact, reproduction
steps, and any suggested mitigation.

Please allow reasonable time to investigate and prepare a fix before public
disclosure.
