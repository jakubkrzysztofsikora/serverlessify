# Registration and Lifecycle Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close unsafe registration and VM lifecycle gaps with acceptance tests.

**Architecture:** Keep cloud operations behind `CloudProvider`. Protect registration, constrain its destination to detected VM metadata and the configured port, coordinate stop/start states, and reject unsafe provider states without starting them.

**Tech Stack:** Rust 2021, Axum 0.7, Tokio, Reqwest, Bash.

**Spec:** Current user request and prior review findings; no separate spec file.

## Global Constraints

- Preserve existing Azure CLI routing through `jakubs-macbook-pro`.
- Keep Azure and Scaleway CLI checks read-only.
- Add no dependencies.
- Do not change cloud resources or run provider power transitions.
- Preserve explicit `--listen 0.0.0.0:8080` in Quick Start.

## Review Focus

- Missing registration authorization returns 403 and changes no target.
- Mismatched host, port, scheme, path, or URL credentials leave target unchanged.
- Requests arriving during idle stop wait until provider reports `Stopped`, then cold-start.
- Concurrent cold-start requests complete after one provider start.
- Unknown and stopping provider states never issue a start action.
- Scaleway `locked` maps to `Unknown`, which never starts a VM.
- Upstream errors cannot overwrite an active cold-start lifecycle state.
- Cancellation of the first request does not cancel a shared cold start.
- Streaming response bodies remain active until completion; idle shutdown waits for active streams.
- Default proxy binding uses loopback; explicit network binding remains supported.

---

### Task 1: Secure VM Registration

**Files:** `src/proxy.rs`, `README.md`

**Interfaces:** Registration continues using `RegisterPayload` and existing `admin_token` configuration.

- [x] Add failing acceptance tests `registration_requires_authorization` and `registration_rejects_untrusted_target`.
- [x] Run `cargo test proxy::tests::registration_`; expected failures: unauthenticated registration succeeds, and an unrelated target is accepted.
- [x] Require configured authorization and validate HTTP origin, detected IP, configured port, and root path before changing `target_url`.
- [x] Run `cargo test proxy::tests::registration_`; expected result: both tests pass.
- [x] Document fail-closed registration behavior.

### Task 2: Serialize Idle Stop and Cold Start

**Files:** `src/proxy.rs`

**Interfaces:** Keep the existing request handler and provider trait.

- [x] Add failing acceptance tests for idle-stop wait, stale upstream failure, streamed response lifetime/drop, stop retries, confirmation timeout/reconciliation, slow status polling, bounded stop requests, and idle shutdown after upstream failure.
- [x] Verify regressions fail against the previous lifecycle, response-guard, timeout, and idle-retry behavior.
- [x] Keep lifecycle `Stopping` until provider reports `Stopped`; bound stop request and confirmation together by configured timeout. Enter `Uncertain` on ambiguous outcomes; fail closed until provider status confirms `Running` or `Stopped`. Retry idle shutdown after confirming `Running`.
- [x] Keep streamed response bodies in-flight until completion so idle shutdown cannot interrupt them.
- [x] Verify concurrent cold-start requests wait for one provider start; assert all remain pending until release.

### Task 3: Fail Closed on Unsafe VM States and Bind Default

**Files:** `src/proxy.rs`, `src/main.rs`, `tests/test_scw.sh`

- [x] Add failing acceptance test `unknown_or_stopping_vm_never_triggers_start` and CLI test `proxy_default_bind_is_loopback`.
- [x] Run those tests; expected failures: unknown/stopping state starts VM, and default listener binds all interfaces.
- [x] Add `locked_scaleway_state_maps_to_unknown` coverage for the provider state contract.
- [x] Start only for `Stopped`; reject `Unknown` and `Stopping` without a provider start call.
- [x] Set default listener to `127.0.0.1:8080`; keep explicit network bind behavior.
- [x] Accept Scaleway's `locked` state in the read-only CLI state contract.
- [x] Run focused tests; expected result: all pass.

### Task 4: Full Verification

**Files:** `README.md`, existing CLI tests.

- [x] Run scoped rustfmt check and `cargo test`; record pre-existing formatting drift outside changed files.
- [x] Run `bash tests/run_all.sh` and `bash -n tests/*.sh`.
- [x] Run `cargo check` and `cargo run -- proxy --help`.
- [x] Confirm CLI tests issue no provider methods or power transitions.
