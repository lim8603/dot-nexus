<div align="center">

# dot-nexus

**Local-first, air-gapped multi-agent collaboration hub in a single Rust binary.**

[![CI](https://github.com/lim8603/dot-nexus/actions/workflows/ci.yml/badge.svg)](https://github.com/lim8603/dot-nexus/actions/workflows/ci.yml)
[![Release](https://github.com/lim8603/dot-nexus/actions/workflows/release.yml/badge.svg)](https://github.com/lim8603/dot-nexus/actions/workflows/release.yml)
[![Rust MSRV 1.85+](https://img.shields.io/badge/rust-1.85%2B-orange.svg?logo=rust)](Cargo.toml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)
[![Air-Gapped Ready](https://img.shields.io/badge/network-air--gapped%20ready-2ea44f.svg)](#security--trust-model)

<p>
  <a href="#why-dot-nexus">Why dot-nexus</a> &bull;
  <a href="#quickstart">Quickstart</a> &bull;
  <a href="#architecture">Architecture</a> &bull;
  <a href="#adapters--mcp">Adapters &amp; MCP</a> &bull;
  <a href="#cli-reference">CLI</a> &bull;
  <a href="#security--trust-model">Security</a> &bull;
  <a href="#roadmap">Roadmap</a>
</p>

</div>

> Bring **Claude Code**, **Codex**, **Gemini CLI**, **local OpenAI-compatible LLMs**, custom shell agents, and human engineers into one shared workspace—backed by embedded SQLite, an embedded zero-CDN Web UI, server-managed FIFO resource locks, blind parallel Q&A, and atomic context handoff, with **zero cloud dependency**.

---

## Why `dot-nexus`?

Running multiple coding agents in separate terminal tabs works until they edit the same files, loop on each other's mentions, leak tokens across boundaries, or silently hit context limits. `dot-nexus` turns a fleet of CLI agents into a coordinated, local-first team:

- **One binary, zero runtime dependencies** — Bundles the Hub server (`axum`), SQLite WAL storage (`rusqlite` bundled), an embedded Preact Web UI (`~56 kB` gzip, zero external URLs), the worker daemon (`agent`), and an MCP stdio bridge (`mcp`) into a single executable.
- **Deterministic coordination & guardrails** — Server-enforced shared resource locks with FIFO wait queues and monotonic fencing tokens (`lease_id`), dynamic room leaders, per-dispatch autonomous turn budgets, and instant room/global Kill Switch with explicit Admin resume.
- **Independent answers with `BlindGuard`** — Run blind `Parallel Ask` threads where workers cannot peek at peers' unrevealed answers across REST, WebSocket, MCP, or prompts until the thread reveals.
- **Automatic two-phase context handoff** — Automatically summarizes and rotates worker sessions into a fresh `generation` before context windows saturate, preserving continuity without dropping in-flight runs.
- **Built for LAN & air-gapped environments** — Automatic self-signed CA + TLS (`rcgen` + `rustls`) on non-loopback bindings, owner-only OS filesystem ACLs (`0700`/`0600` on Unix, protected owner DACLs on Windows), and offline-first builds (`--locked --offline`).

---

## Quickstart

### Prerequisites

- **Rust `1.85+`** (Edition 2024) for building from source.
- *(Optional)* **Node.js** only if modifying the embedded Web UI under `web/` (`web/dist/` is prebuilt and tracked in Git for offline Rust builds).

### Build from Source

```bash
git clone https://github.com/lim8603/dot-nexus.git
cd dot-nexus

# Standard single binary (includes embedded Web UI)
cargo build --release --locked --bin dot-nexus

# Headless binary (excludes embedded Web UI and `rust-embed` from the dependency graph)
cargo build --release --locked --no-default-features --bin dot-nexus
```

The compiled executable is placed at `target/release/dot-nexus` (`dot-nexus.exe` on Windows).

### 1. Start the Local Hub + Embedded Web UI

```bash
dot-nexus up
```

- Listens on `http://127.0.0.1:7700` by default (data directory: `.nexus/`).
- Prints a one-time **Initial Admin token** (`dnx_h_...`) and **Cluster Worker token** (`dnx_w_...`) on startup.
- Open `http://127.0.0.1:7700` in your browser and sign in with the Admin token.
- Add `--save-tokens` to persist the initial Admin account into SQLite instead of Tier 1 memory-only mode.

### 2. Connect Always-On Worker Daemons

Run each worker inside its own isolated Git worktree (outside `.nexus/`):

```bash
# Claude Code worker
dot-nexus agent \
  --hub http://127.0.0.1:7700 \
  --token "$WORKER_TOKEN" \
  --worker-id claude-1 \
  --adapter claude-code \
  --worktree ../worktrees/claude-1

# Local LLM worker (Ollama / vLLM / LM Studio via OpenAI-compatible API)
dot-nexus agent \
  --hub http://127.0.0.1:7700 \
  --token "$WORKER_TOKEN" \
  --worker-id local-qwen \
  --adapter open-ai-compatible \
  --base-url http://127.0.0.1:11434/v1 \
  --model qwen2.5-coder:32b \
  --worktree ../worktrees/local-qwen

# Air-gapped or custom CLI wrapper
dot-nexus agent \
  --hub http://127.0.0.1:7700 \
  --token "$WORKER_TOKEN" \
  --worker-id custom-bot \
  --adapter generic-command \
  --adapter-bin ./scripts/my-agent.sh \
  --worktree ../worktrees/custom-bot
```

Mention `@claude-1` or `@local-qwen` in any room, or start a blind **Parallel Ask** thread from the Web UI.

### 3. Connect an IDE or CLI Host via MCP (Optional)

`dot-nexus mcp` exposes a JSON-RPC 2.0 stdio MCP server so MCP-capable hosts can post messages, read threads, and acquire FIFO locks directly:

```json
{
  "mcpServers": {
    "dot-nexus": {
      "command": "dot-nexus",
      "args": [
        "mcp",
        "--hub", "http://127.0.0.1:7700",
        "--token", "dnx_w_YOUR_WORKER_TOKEN",
        "--worker-id", "ide-assistant"
      ]
    }
  }
}
```

### 4. Multi-Device LAN Mode with Automatic TLS

When serving across your local network, `dot-nexus hub` binds `0.0.0.0:7700` and automatically provisions a local CA and TLS certificate under `.nexus/tls/`:

```bash
# On the hub host
dot-nexus hub --data-dir .nexus

# Export the local CA certificate for remote browsers and worker machines
dot-nexus admin tls export-ca --data-dir .nexus --out ca.pem

# On a remote machine (verify with CA PEM or SHA-256 --tls-pin)
dot-nexus agent \
  --hub https://192.168.1.50:7700 \
  --tls-ca ./ca.pem \
  --token "$WORKER_TOKEN" \
  --worker-id remote-codex \
  --adapter codex \
  --worktree ~/worktrees/remote-codex
```

---

## Architecture

`dot-nexus` is organized as a pragmatic hexagonal modular monolith in Rust: transport handlers (`axum` HTTP/WSS), domain services, strict capability-based filesystem boundaries (`cap-std`), and a single-writer SQLite WAL store (`HubStore`) with serialized dispatch fencing (`DispatchFence` → `WorkerOutboundGate` → `HubStore`).

```mermaid
flowchart TB
    subgraph Clients["Human & IDE Clients"]
        UI["Embedded Preact Web UI / PWA<br/>(HTTPS / WSS)"]
        CLI["Admin & Status CLI<br/>(dot-nexus admin / status)"]
        IDE["MCP Host<br/>(IDE / CLI Agent)"]
    end

    subgraph Hub["dot-nexus Hub (nexus-core)"]
        API["Transport Layer<br/>Axum REST + WS /ws/ui + WS /ws/worker"]
        SVC["Domain Services<br/>Auth/RBAC • Rooms • DispatchFence • Locks/FIFO • Parallel Ask • Handoff"]
        DB[("SQLite WAL (HubStore)<br/>20 Tables + Outbox")]
        FS["Local Files & TLS<br/>(.nexus/ Owner-Only ACL)"]
        API --> SVC
        SVC --> DB
        SVC --> FS
    end

    subgraph Workers["Worker Fleet (Isolated Worktrees)"]
        AG1["dot-nexus agent<br/>(claude-code / codex / gemini)"]
        AG2["dot-nexus agent<br/>(open-ai-compatible / generic-command)"]
        MCP["dot-nexus mcp<br/>(stdio JSON-RPC 2.0 • 12 Tools)"]
    end

    UI <-->|HTTPS / WSS| API
    CLI -->|REST| API
    IDE <-->|stdio JSON-RPC 2.0| MCP
    MCP <-->|REST + WS Heartbeat| API
    AG1 <-->|WSS /ws/worker| API
    AG2 <-->|WSS /ws/worker| API
```

### Workspace Layout

| Path | Role |
| :--- | :--- |
| `crates/nexus-protocol` | Shared wire DTOs, error codes, WebSocket frames, and JSON-RPC 2.0 / MCP types |
| `crates/nexus-core` | Hub engine: `transport`, `service`, `domain`, `ports`, `infra` (SQLite WAL, capability FS, auto-TLS, mDNS) |
| `crates/nexus-agent` | Always-on worker daemon, reconnection & deadman grace timer, 5 adapter backends, two-phase context handoff |
| `crates/nexus-mcp` | Stdio JSON-RPC 2.0 MCP server, bounded-wait lock delivery ledger, internal worker heartbeat session |
| `crates/nexus-cli` | Single binary entrypoint (`up`, `hub`, `agent`, `mcp`, `admin`, `status`) and end-to-end integration tests |
| `web/` | Embedded Preact + Signals + TypeScript + Vite SPA/PWA (`web/dist/` embedded via optional `embedded-ui` feature) |

---

## Adapters & MCP

### Worker Adapters (`--adapter`)

| Adapter | Target | Key Capabilities |
| :--- | :--- | :--- |
| `claude-code` | Claude Code CLI | Non-interactive execution, session resume, per-call context % reporting |
| `codex` | OpenAI Codex CLI | Clean-env subprocess supervision, session tracking, worktree isolation |
| `gemini` | Gemini CLI | Non-interactive execution, session tracking, worktree isolation |
| `open-ai-compatible` | Ollama, vLLM, LM Studio, local gateways | `--base-url`, `--model`, `--api-key`, `--context-window`, `--session-store-dir` |
| `generic-command` | Any custom binary or air-gapped wrapper | Plain-text or `--generic-json-stdin`, `--adapter-arg`, `--readonly-sandbox-cmd`, `--generic-durable-sessions` |

### MCP Tools (`v0.1` — 12 Tools)

| Category | Tools |
| :--- | :--- |
| **Rooms & Messaging** | `list_rooms`, `read_inbox`, `post` |
| **Blind Threads (`Parallel Ask`)** | `list_threads`, `read_thread` *(enforces server-side `BlindGuard`)* |
| **Shared Resource Locks & FIFO** | `acquire_lock` *(bounded wait + `lease_id`)*, `cancel_lock_wait`, `renew_lock`, `release_lock`, `list_locks` |
| **Coordination & Presence** | `transfer_leader`, `list_workers` |

---

## CLI Reference

| Command | Purpose |
| :--- | :--- |
| `dot-nexus up` | All-in-one local hub + embedded Web UI (default `127.0.0.1:7700`) |
| `dot-nexus hub` | Central LAN hub server with automatic TLS (default `0.0.0.0:7700`) |
| `dot-nexus agent` | Always-on worker daemon connecting to a hub over WS/WSS |
| `dot-nexus mcp` | Stdio JSON-RPC 2.0 MCP bridge for IDE/CLI hosts |
| `dot-nexus status` | Print hub connectivity, TLS state, rooms, workers, locks, and Kill Switch summary |
| `dot-nexus admin` | Human/Admin controls: `user`, `tls`, `kill`, `resume`, `leader`, `budget`, `lock` |

<details>
<summary><b>Common Admin Commands</b></summary>

```bash
# Trigger and resume a Kill Switch (global or room-scoped)
dot-nexus admin kill --hub http://127.0.0.1:7700 --token "$ADMIN_TOKEN" --scope global --reason "pause fleet"
dot-nexus admin resume --hub http://127.0.0.1:7700 --token "$ADMIN_TOKEN" --scope global

# Set a room's dynamic leader and autonomous turn budget (0..=50)
dot-nexus admin leader set --room-id general --leader-type worker --leader-id claude-1 --token "$ADMIN_TOKEN"
dot-nexus admin budget set --room-id general --turn-budget 6 --token "$ADMIN_TOKEN"

# Force-release a stuck shared resource lock (automatically promotes the next FIFO waiter)
dot-nexus admin lock force-release --resource "repo:Cargo.toml" --token "$ADMIN_TOKEN"

# Manage human users (Admin / Member RBAC)
dot-nexus admin user create --human-id alice --display-name "Alice" --role member --token "$ADMIN_TOKEN"
dot-nexus admin user list --token "$ADMIN_TOKEN"

# Host-local emergency Admin token recovery (direct SQLite access on the hub host)
dot-nexus admin user reset-admin-token --data-dir .nexus
```

</details>

---

## Security & Trust Model

- **Separated Credential Namespaces** — Human tokens (`dnx_h_<id>_`, stored hashed in SQLite `humans` with `Admin`/`Member` RBAC), cluster worker tokens (`dnx_w_`, stored hashed in `.nexus/auth.json`), and connection-bound session tokens (`dnx_c_`) are strictly separated. Workers cannot invoke Admin endpoints.
- **2-Tier OS Isolation** — Tier 1 (`dot-nexus up` on loopback) keeps initial human tokens in memory by default. Tier 2 (separate host or separate OS account) enforces owner-only permissions on `.nexus/` (`0700`/`0600` on Unix via non-following `O_NOFOLLOW | O_DIRECTORY | O_NONBLOCK` descriptors; protected owner-only DACLs on Windows), symlink/hard-link rejection, and single-owner `.nexus.lock` exclusivity.
- **Automatic TLS by Default on LAN** — Any non-loopback bind automatically generates and serves a local CA + server certificate (`rcgen` + `rustls`) with `Secure` cookies and origin checks. Plaintext non-loopback operation is refused unless `--allow-insecure-http` is explicitly passed on both hub and client.
- **Air-Gapped Web UI** — The embedded Preact SPA (`web/dist/`) is audited for zero external URLs (no external CDNs, fonts, or telemetry scripts) and supports offline PWA caching.

---

## Supported Platforms & Footprint

Cross-platform CI and 5-target release packaging cover:

| Platform | Target Triple | Archive |
| :--- | :--- | :--- |
| Windows x64 | `x86_64-pc-windows-msvc` | `.zip` |
| Linux x64 | `x86_64-unknown-linux-gnu` | `.tar.gz` |
| Linux ARM64 | `aarch64-unknown-linux-gnu` | `.tar.gz` |
| macOS Apple Silicon | `aarch64-apple-darwin` | `.tar.gz` |
| macOS Intel | `x86_64-apple-darwin` | `.tar.gz` |

**Measured local release footprint (`v0.1`):**
- Single release binary (with embedded Web UI): `~23.5 MB`
- Cold boot to `/api/v1/health`: `< 1 s` (measured `~589 ms` on Windows x64)
- Idle worker daemon memory: `~10–12 MB` RSS (`~2.1 MB` private working set on Windows x64, `~10.5 MiB` `VmRSS` on Linux x64)

---

## Roadmap

- **`v0.1` — Core Local-First Hub & Agent Fleet** *(Current — Release Gate Review)*
  - [x] Hub HTTP/WSS server, SQLite WAL (20 tables), Multi-Human RBAC, auto-TLS & mDNS
  - [x] Shared resource locks, server FIFO wait queue, fencing tokens (`lease_id`), boot crash recovery
  - [x] Dynamic leader, Markdown-aware `@mention` parser, per-dispatch turn budget, room/global Kill Switch
  - [x] Embedded Preact Web UI / PWA, mobile-responsive layout, Worker Run History drawer
  - [x] Always-on `agent` daemon, 5 adapters, 12-tool stdio `mcp` server, two-phase atomic context handoff
  - [x] Blind `Parallel Ask` threads with full-path `BlindGuard`
- **`v0.2` — Structured Multi-Agent Orchestration** *(Planned)*
  - [ ] Roundtable `Debate` threads with moderator conclusion slots and deadline enforcement
  - [ ] Autonomous `Mission` orchestration (`ReadOnlyPlan`, human plan approval, checklist task revisions)
  - [ ] Room-level Ambient Listening mode with debounced autonomous intervention
- **`v0.3` — Shared Skills, Evaluations & Full Docs** *(Planned)*
  - [ ] Shared Skill Registry (`.nexus/skills/` with SHA-256 pinning and `list_skills` MCP tool)
  - [ ] Multi-evaluator worker ratings and leaderboard
  - [ ] Expanded English documentation suite (`docs/`)

---

## Development & Testing

```bash
# Format & lint (both default embedded-ui and headless --no-default-features)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo clippy --workspace --all-targets --no-default-features --locked -- -D warnings

# Run Rust test suites
cargo test --workspace --locked -- --test-threads=2
cargo test --workspace --no-default-features --locked -- --test-threads=2

# Web UI tests & production bundle
cd web && npm test && npm run build
```

---

## License

Dual-licensed under either of:

- **MIT License** ([LICENSE-MIT](LICENSE-MIT))
- **Apache License, Version 2.0** ([LICENSE-APACHE](LICENSE-APACHE))

at your option.
