# Changelog

## Unreleased

- **Kaggle:** `--provider kaggle` starts a Kaggle kernel on demand and ends its session when idle.
- **Proxy token:** `--proxy-token-header` renames the header that carries the proxy token.
- **Container image:** a `Dockerfile` builds a static image.

## 0.3.0

- **Strict upstream:** `--forward-header` names further request headers that the VM may receive.
- **TLS:** the proxy can serve HTTPS with `--tls-cert-file` and `--tls-key-file`, and trust one private certificate for the VM with `--upstream-ca-file`.
- **Fixed:** a window whose start is unresolved keeps blocking new windows after its file was renamed. The 0.2.1 README wrongly suggested that rename.

## 0.2.1

- **Fixed:** `serverlessify window open` accepted a VM or deployment name from an older window, just not from the last one. A proxy still running for the older window could then stop the new VM. Names now work once.

## 0.2.0

- **Metadata wake:** `--wake-on-model-metadata` lets an authenticated `GET /model-metadata` start the VM. Callers get `503` with `Retry-After: 5` while it starts.
- **Strict upstream:** `--strict-upstream` requires an authenticated `200` before the VM counts as ready and sends only a fixed set of headers upstream. On Azure it signs in with a managed identity and creates the VM through one named deployment.
- **Activation windows:** `serverlessify window` permits one start of a one-time Azure VM until a fixed cutoff. The record survives restarts and lost replies.
- **Changed:** if the `--daily-state-file` exists but cannot be read, the proxy acts as if the daily limit were reached. Before, it silently reset the day's usage to zero.
- **Changed:** building from source needs Rust 1.89 or later.
