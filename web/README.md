# dot-nexus Embedded Web UI (`web/`)

Lightweight local-first Preact 10 + `@preact/signals` + TypeScript + Vite SPA embedded into the
`dot-nexus` single binary via `rust-embed` (`default = ["embedded-ui"]`).

## Build & Verify

```bash
cd web
npm ci
npm test        # Vitest unit & XSS/sync tests
npm run build   # TypeScript typecheck + production Vite bundle -> web/dist/
```

`web/dist/` is committed to the repository so clean offline Rust checkouts (`cargo check --locked --offline` / `cargo build --locked`) succeed without requiring Node.js. Whenever `web/src/` changes, run `npm run build` and commit the updated `web/dist/` alongside source edits (`crates/nexus-core/build.rs` watches `web/dist/` automatically).

To build pure API mode without embedding `web/dist/`:

```bash
cargo build -p nexus-cli --no-default-features --locked
```
