import { useCallback, useEffect, useState } from "preact/hooks";
import {
  ApiClientError,
  adminCreateHuman,
  adminListHumans,
  adminRevokeHuman,
  adminRotateHumanToken,
  adminUpdateHuman,
} from "../lib/api";
import { adminUsersModalOpen, me } from "../state/store";
import type { HumanAccountDto, HumanRole } from "../types";

/**
 * `SCR-004` Admin-only Human account management modal (`FR-019`, `ADR-002`, `REQ-030 R5`):
 * create accounts (one-time `dnx_h_` token display), edit display name/role,
 * rotate individual tokens, and revoke accounts (with `ERR_LAST_ADMIN_PROTECTED` surfacing).
 */
export function AdminUsersModal() {
  const [humans, setHumans] = useState<HumanAccountDto[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);

  const [newHumanId, setNewHumanId] = useState("");
  const [newDisplayName, setNewDisplayName] = useState("");
  const [newRole, setNewRole] = useState<HumanRole>("member");
  const [creating, setCreating] = useState(false);

  const [revealedToken, setRevealedToken] = useState<{
    humanId: string;
    token: string;
    label: string;
  } | null>(null);
  const [copied, setCopied] = useState(false);

  const currentMe = me.value;
  const isOpen = adminUsersModalOpen.value && currentMe?.role === "admin";

  const refresh = useCallback(async (isCancelled?: () => boolean) => {
    setLoading(true);
    setError(null);
    try {
      const resp = await adminListHumans();
      if (!isCancelled?.()) {
        setHumans(resp.humans);
      }
    } catch (err) {
      if (!isCancelled?.()) {
        setError(err instanceof Error ? err.message : "Failed to load Human accounts.");
      }
    } finally {
      if (!isCancelled?.()) {
        setLoading(false);
      }
    }
  }, []);

  // Always declare hooks unconditionally BEFORE any early return, and refresh on EVERY reopen (`REQ-030 R5`).
  useEffect(() => {
    if (!isOpen) {
      setRevealedToken(null);
      setError(null);
      return;
    }
    let cancelled = false;
    void refresh(() => cancelled);
    return () => {
      cancelled = true;
    };
  }, [isOpen, currentMe?.human_id, currentMe?.role, refresh]);

  if (!isOpen) {
    return null;
  }

  const onCreate = async (e: Event) => {
    e.preventDefault();
    setError(null);
    const slug = newHumanId.trim().toLowerCase();
    const display = newDisplayName.trim();
    if (!slug || !display) {
      setError("Both human_id and display name are required.");
      return;
    }
    setCreating(true);
    try {
      const created = await adminCreateHuman({
        human_id: slug,
        display_name: display,
        role: newRole,
      });
      setRevealedToken({
        humanId: created.human.human_id,
        token: created.token,
        label: "New account token (shown once)",
      });
      setCopied(false);
      setNewHumanId("");
      setNewDisplayName("");
      setNewRole("member");
      await refresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to create account.");
    } finally {
      setCreating(false);
    }
  };

  const onToggleRole = async (acc: HumanAccountDto) => {
    const nextRole: HumanRole = acc.role === "admin" ? "member" : "admin";
    setBusyId(acc.human_id);
    setError(null);
    try {
      await adminUpdateHuman(acc.human_id, { role: nextRole });
      await refresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to update role.");
    } finally {
      setBusyId(null);
    }
  };

  const onRotate = async (acc: HumanAccountDto) => {
    if (
      !window.confirm(
        `Rotate token for '${acc.human_id}'? Existing sessions and WebSockets will disconnect immediately.`,
      )
    ) {
      return;
    }
    setBusyId(acc.human_id);
    setError(null);
    try {
      const rotated = await adminRotateHumanToken(acc.human_id);
      setRevealedToken({
        humanId: rotated.human.human_id,
        token: rotated.token,
        label: "Rotated token (shown once — previous sessions revoked)",
      });
      setCopied(false);
      await refresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to rotate token.");
    } finally {
      setBusyId(null);
    }
  };

  const onRevoke = async (acc: HumanAccountDto) => {
    if (
      !window.confirm(
        `Revoke account '${acc.human_id}'? Active sessions will terminate immediately while history is preserved.`,
      )
    ) {
      return;
    }
    setBusyId(acc.human_id);
    setError(null);
    try {
      await adminRevokeHuman(acc.human_id);
      await refresh();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "Failed to revoke account.");
    } finally {
      setBusyId(null);
    }
  };

  const copyToken = async () => {
    if (!revealedToken) return;
    try {
      await navigator.clipboard.writeText(revealedToken.token);
      setCopied(true);
    } catch {
      setCopied(false);
    }
  };

  const close = () => {
    setRevealedToken(null);
    adminUsersModalOpen.value = false;
  };

  return (
    <div class="modal-backdrop" onClick={close}>
      <div
        class="modal-card"
        role="dialog"
        aria-modal="true"
        aria-label="Human Account Management"
        onClick={(e) => e.stopPropagation()}
      >
        <div class="modal-header">
          <h2>Human Account Management</h2>
          <button type="button" class="btn btn-ghost btn-sm" onClick={close}>
            Close
          </button>
        </div>

        {error && (
          <div class="alert alert-error" role="alert">
            {error}
          </div>
        )}

        {revealedToken && (
          <div class="token-reveal" role="status">
            <div class="token-reveal-head">
              <strong>
                {revealedToken.label} — @{revealedToken.humanId}
              </strong>
              <button type="button" class="btn btn-sm btn-primary" onClick={copyToken}>
                {copied ? "Copied" : "Copy Token"}
              </button>
            </div>
            <code class="token-value">{revealedToken.token}</code>
            <p class="muted">Store this token securely now. It will not be shown again.</p>
          </div>
        )}

        <form class="admin-create-form" onSubmit={onCreate}>
          <input
            type="text"
            class="input"
            placeholder="human_id (e.g. alice)"
            value={newHumanId}
            onInput={(e) => setNewHumanId((e.currentTarget as HTMLInputElement).value)}
            disabled={creating}
          />
          <input
            type="text"
            class="input"
            placeholder="Display Name (e.g. Alice)"
            value={newDisplayName}
            onInput={(e) => setNewDisplayName((e.currentTarget as HTMLInputElement).value)}
            disabled={creating}
          />
          <select
            class="input"
            value={newRole}
            onChange={(e) =>
              setNewRole((e.currentTarget as HTMLSelectElement).value as HumanRole)
            }
            disabled={creating}
          >
            <option value="member">Member</option>
            <option value="admin">Admin</option>
          </select>
          <button type="submit" class="btn btn-primary" disabled={creating}>
            {creating ? "Creating..." : "+ Add User"}
          </button>
        </form>

        <div class="admin-table-wrap">
          {loading ? (
            <p class="muted">Loading accounts...</p>
          ) : (
            <table class="admin-table">
              <thead>
                <tr>
                  <th>ID</th>
                  <th>Name</th>
                  <th>Role</th>
                  <th>Status</th>
                  <th>Actions</th>
                </tr>
              </thead>
              <tbody>
                {humans.map((acc) => {
                  const isBusy = busyId === acc.human_id;
                  return (
                    <tr key={acc.human_id} class={acc.is_active ? "" : "row-revoked"}>
                      <td>
                        <code>{acc.human_id}</code>
                      </td>
                      <td>{acc.display_name}</td>
                      <td>
                        <span
                          class={`badge ${
                            acc.role === "admin" ? "badge-accent" : "badge-muted"
                          }`}
                        >
                          {acc.role}
                        </span>
                      </td>
                      <td>
                        <span class={`badge ${acc.is_active ? "badge-ok" : "badge-error"}`}>
                          {acc.is_active ? "Active" : "Revoked"}
                        </span>
                      </td>
                      <td class="action-cell">
                        {acc.is_active ? (
                          <>
                            <button
                              type="button"
                              class="btn btn-ghost btn-xs"
                              disabled={isBusy}
                              onClick={() => onToggleRole(acc)}
                            >
                              {acc.role === "admin" ? "Demote" : "Promote"}
                            </button>
                            <button
                              type="button"
                              class="btn btn-ghost btn-xs"
                              disabled={isBusy}
                              onClick={() => onRotate(acc)}
                            >
                              Rotate Token
                            </button>
                            <button
                              type="button"
                              class="btn btn-danger btn-xs"
                              disabled={isBusy}
                              onClick={() => onRevoke(acc)}
                            >
                              Revoke
                            </button>
                          </>
                        ) : (
                          <span class="muted">—</span>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  );
}
