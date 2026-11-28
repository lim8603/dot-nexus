# Tech Stack Registry

> 기술스택 등록부 — `dot-nexus`에서 사용하는 기술의 확정 목록과 선정 근거

---

## 문서 정보

| 항목 | 내용 |
|---|---|
| 관련 Intent | `INT-001` |
| 버전 | v1.1 (Approved — 2026-11-27 Human Design Gate 3 승인; `ADR-001` 실용적 헥사고날 모듈러 모놀리스 및 다중 Human RBAC 반영) |
| 마지막 갱신일 | 2026-11-27 |

---

## 확정 기술스택

| 영역 | 기술 | 버전/사양 | 선정 ADR | 비고 |
|---|---|---|---|---|
| 주 언어 (Backend / CLI / Daemon / MCP) | Rust (Edition 2024, MSRV 1.85+) | 현재 개발 환경 `rustc 1.100.0` | `ADR-001` | Cargo 워크스페이스 5개 크레이트 → 단일 바이너리 `dot-nexus` |
| 보조 언어 (Embedded Web UI) | TypeScript | 5.x (strict mode) | `ADR-001` | 정적 번들 빌드 전용(런타임 Node 불필요) |
| 백엔드 HTTP / WS / TLS 프레임워크 | `axum` + `axum-server` (`tls-rustls`) + `tokio` + `tower-http` | `axum 0.8`, `tokio 1.x`, `rustls` | `ADR-001`, `ADR-002` | HTTP/1.1, HTTPS/WSS 자동 바인딩, WebSocket, Multipart, Range 스트리밍, 보안 헤더 |
| 내장 자체서명 TLS / 로컬 CA | `rcgen` (pure Rust X.509) | OpenSSL 무의존 | `ADR-002` | 비루프백 LAN 최초 기동 시 `.nexus/tls/` 로컬 CA+SAN 인증서 자동 생성(`R11`, 폐쇄망 자립) |
| CLI 인자 파싱 | `clap` | 4.x (`derive`) | `ADR-001` | 서브커맨드: `up`, `hub`, `agent`, `mcp`, `admin`, `status` |
| 데이터 저장소 | 내장 SQLite (`rusqlite` `bundled` + WAL) | SQLite 3.x 정적 링크 | `ADR-001`, `ADR-004` | 외부 DB/DLL 0개, 단일 쓰기 `BEGIN IMMEDIATE` 직렬화 + 내장 SQL 마이그레이션 |
| 로컬 미디어/스킬/핸드오프 저장소 | 로컬 파일시스템 (`.nexus/files/`, `.nexus/handoffs/`, `.nexus/skills/`) | OS 파일시스템 + atomic rename | `ADR-001`, `ADR-005` | 경로 정규화 및 UUID 기반 저장으로 Path Traversal 원천 차단 |
| 정적 자산 내장 | `rust-embed` | 8.x | `ADR-001` | `web/dist`를 바이너리에 내장, 외부 CDN/폰트 요청 0건 |
| Web UI 프레임워크 | Preact + `@preact/signals` | Preact 10.x, Signals 2.x | `ADR-001` | ~4 KB gzip, WS 실시간 스트림 부분 렌더링 최적화 |
| Web UI 빌드 / 번들러 | Vite + pnpm (또는 npm) | Vite 6.x | `ADR-001` | 빌드 머신 전용, 오프라인 번들 + PWA `manifest.webmanifest` + Service Worker |
| Web UI 마크다운·XSS 방어 | `marked` + `dompurify` | 로컬 정적 번들 | `ADR-001` | 모든 마크다운 HTML sanitize, 첨부 `.html`/`.svg` 인라인 실행 금지 |
| 통신 프로토콜 | REST HTTP/JSON + WebSocket(JSON 프레임) + MCP(JSON-RPC 2.0 over stdio) | HTTP/1.1, WS RFC 6455, MCP 2025-03-26 | `ADR-002`, `ADR-004` | Post-MVP 확장 클라이언트(TUI/VS Code/LAN 모바일)와 호환되는 클라이언트 비종속 스키마 |
| HTTP / WS 클라이언트 (`agent`, `mcp`) | `reqwest` (`rustls-tls`) + `tokio-tungstenite` (`rustls`) | OpenSSL 무의존 | `ADR-001`, `ADR-003` | `OpenAiCompatibleAdapter` SSE 스트리밍 및 Windows/Linux `arm64`/macOS(`aarch64`/`x86_64`) 교차 컴파일 안정성 |
| LAN 자동 발견 (선택) | `mdns-sd` (pure Rust mDNS) | `_dot-nexus._tcp.local.` | `ADR-001` | `--no-mdns` 비활성화 가능, 차단망 시 `--hub` 명시 폴백(`FR-012`) |
| 보안 / 암호 유틸 | `rand` (CSPRNG) + `sha2` + `subtle` | 256-bit 토큰, 상수 시간 비교 | `ADR-002` | `dnx_h_`/`dnx_w_` 이중 토큰, 첨부/스킬 SHA-256 검증 |
| 로깅 / 관측성 | `tracing` + `tracing-subscriber` | 구조화 로그(토큰 마스킹) | `ADR-001` | 민감 토큰 원문 로그 출력 금지 |
| 테스트 프레임워크 | `cargo test` + `tokio::test` + `wiremock`(Mock HTTP) + Vitest(UI) | 단위·통합·폐쇄망 E2E | `ADR-003` | `OpenAiCompatibleAdapter` Mock HTTP 및 `GenericCommandAdapter` 오프라인 E2E 자동화 |
| CI/CD 및 배포 환경 | GitHub Actions (`windows-latest`, `ubuntu-latest`, `macos-latest`, `aarch64`/`x86_64` 교차 빌드) | `Windows x64`, `Linux x64`, `Linux arm64`, `macOS aarch64-apple-darwin`, `macOS x86_64-apple-darwin` | `ADR-001` | `NFR-004`: Win/Linux/macOS 빌드·테스트 (`macos-latest` 네이티브 `aarch64` 테스트 + `x86_64-apple-darwin` 교차 빌드 포함) |
| 오픈소스 라이선스 | `MIT OR Apache-2.0` | `LICENSE-MIT`, `LICENSE-APACHE` | `DEC-006` | `dot-logger` 생태계와 통일 |

---

## 워크스페이스 크레이트 구조

```text
dot-nexus/
├── Cargo.toml                 # Cargo workspace root
├── crates/
│   ├── nexus-protocol/        # Shared DTOs, HTTP/WS frames, MCP schemas, error codes
│   ├── nexus-core/            # Hub server (axum), SQLite WAL store, Lock/FIFO, Thread Orchestrator, Skill loader, rust-embed UI
│   ├── nexus-agent/           # Agent daemon, WS client, 5 AgentAdapters, two-phase Handoff runner
│   ├── nexus-mcp/             # MCP stdio server (JSON-RPC 2.0) + background hub WS heartbeat + Bounded Wait
│   └── nexus-cli/             # Single binary entrypoint (`dot-nexus`: up | hub | agent | mcp | admin | status)
└── web/                       # Preact + @preact/signals + TypeScript + Vite SPA -> dist/ embedded by nexus-core
```

---

## 검토했으나 채택하지 않은 기술

| 기술 | 검토 사유 | 미채택 사유 | 관련 ADR |
|---|---|---|---|
| Svelte 5 | 초경량 컴파일러 기반 Web UI 후보(`OQ-005`) | Runes 전환기 문법 혼용 리스크 및 Preact 대비 작은 생태계 | `ADR-001` |
| `sqlx` (SQLite) | 비동기 SQLite ORM/쿼리 후보 | 단일 쓰기 `BEGIN IMMEDIATE` 직렬화 제어 및 오프라인 컴파일 단순성에서 `rusqlite(bundled)`가 유리 | `ADR-001`, `ADR-004` |
| OpenSSL (`native-tls`) | HTTP/WS 클라이언트 TLS 백엔드 후보 | `Linux arm64` 교차 빌드 및 폐쇄망 OS 라이브러리 호환성 리스크(`RSK-004`) | `ADR-001` |
| Electron / Tauri / Node 백엔드 | 데스크톱/웹 통합 배포 후보 | 유휴 에이전트 RSS <= 20 MB(`NFR-003`) 및 초경량 단일 CLI 바이너리 목표에 부적합 | `ADR-001` |
| 외부 DB (PostgreSQL / Redis) | 락·메시징·큐 백엔드 후보 | 폐쇄망 외부 인프라 0개 자립 원칙(`NFR-001`, `CON-001`) 위반 | `ADR-001`, `ADR-004` |
