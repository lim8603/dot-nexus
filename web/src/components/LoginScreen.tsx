import { useState } from "preact/hooks";
import {
  authError,
  authMode,
  sessionNotice,
  signInWithHumanToken,
  theme,
  toggleTheme,
} from "../state/store";

/**
 * `SCR-001`: Individual Human token login screen (`FR-001`, `FR-019`, `ADR-002`, `ui_spec.md` §3).
 */
export function LoginScreen() {
  const [token, setToken] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const mode = authMode.value;
  const errMsg = authError.value;
  const notice = sessionNotice.value;

  const onSubmit = async (e: Event) => {
    e.preventDefault();
    if (submitting) return;
    setSubmitting(true);
    try {
      await signInWithHumanToken(token);
      setToken("");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div class="login-shell">
      <div class="login-card">
        <div class="login-header">
          <div class="brand-row">
            <img src="/icons/icon.svg" alt="dot-nexus" class="brand-logo" />
            <div>
              <h1 class="brand-title">dot-nexus</h1>
              <p class="brand-subtitle">Local-First Multi-Agent Collaboration Hub</p>
            </div>
          </div>
          <button
            type="button"
            class="btn btn-ghost btn-sm"
            onClick={toggleTheme}
            title="Toggle color theme"
          >
            {theme.value === "dark" ? "Light" : "Dark"}
          </button>
        </div>

        <div class="login-badges">
          {mode.tls_enabled ? (
            <span class="badge badge-ok">HTTPS / WSS Active</span>
          ) : (
            <span class="badge badge-muted">Loopback HTTP</span>
          )}
          {mode.is_up_mode && (
            <span class="badge badge-warn">
              Tier 1 (Same OS user local workers — use hub/agent split for OS isolation)
            </span>
          )}
        </div>

        {notice && (
          <div class="alert alert-warn" role="status">
            {notice}
          </div>
        )}

        {errMsg && (
          <div class="alert alert-error" role="alert">
            {errMsg}
          </div>
        )}

        <form onSubmit={onSubmit} class="login-form">
          <label class="field-label" for="nexus-human-token">
            Individual Human Token (<code>dnx_h_&lt;id&gt;_...</code>)
          </label>
          <input
            id="nexus-human-token"
            type="password"
            class="input"
            autocomplete="current-password"
            placeholder="dnx_h_admin_..."
            value={token}
            onInput={(e) => setToken((e.currentTarget as HTMLInputElement).value)}
            disabled={submitting}
            autoFocus
          />
          <button type="submit" class="btn btn-primary btn-full" disabled={submitting}>
            {submitting ? "Signing in..." : "Sign In"}
          </button>
        </form>

        <div class="login-hint">
          <p>
            Use the individual <code>dnx_h_</code> token printed on hub startup or issued by an
            Admin. Worker tokens (<code>dnx_w_</code>) are rejected on the Web UI.
          </p>
          {mode.tls_enabled && (
            <p class="muted">
              For LAN browsers trusting the built-in CA, export <code>ca.pem</code> locally with{" "}
              <code>dot-nexus admin tls export-ca --data-dir .nexus --out ca.pem</code>.
            </p>
          )}
        </div>
      </div>
    </div>
  );
}
