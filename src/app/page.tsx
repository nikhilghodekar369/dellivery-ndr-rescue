"use client";

import { useCallback, useEffect, useState, type FormEvent } from "react";

interface OpsSummary {
  totalConversations: number;
  byState: Record<string, number>;
  aiPausedCount: number;
  pendingOperations: number;
  unknownOperations: number;
  failedOperations: number;
  unresolvedConflicts: number;
  contactedCount?: number;
  resolvedCount?: number;
  verifiedRescuedCount?: number;
  submittedUnverifiedCount?: number;
  rescuedRatePct?: number | null;
  avgTimeToResolveMinutes?: number | null;
}

interface OpsQueueItem {
  id: string;
  ndrId: string;
  awb: string;
  brandId: string;
  reasonCode: string;
  state: string;
  aiPaused: boolean;
  reminderStatus: string;
  latestOperationStatus: string | null;
  latestOperationAction: string | null;
  latestOperationVerified: boolean;
  updatedAt: string;
}

interface OpsCaseDetail {
  conversation: {
    id: string;
    ndrId: string;
    awb: string;
    brandId: string;
    reasonCode: string;
    state: string;
    aiPaused: boolean;
    reminderCount: number;
    reminderStatus: string;
    updatedAt: string;
  };
  messages: Array<{
    id: string;
    direction: string;
    language: string | null;
    deliveryStatus: string | null;
    suppressedByControl: boolean;
    text: string;
    createdAt: string;
  }>;
  operations: Array<{
    id: string;
    action: string;
    status: string;
    disposition?: string;
    verificationStatus: string;
    tmsVerified: boolean;
    attempts: number;
    lastErrorCode: string | null;
    suppressedByWithdrawal: boolean;
    firstDispatchIntentAt?: string | null;
    lastAttemptOutcome?: string | null;
    lastAttemptHttpStatus?: number | null;
    externalStateNote?: string | null;
    createdAt: string;
    updatedAt: string;
  }>;
  timeline: Array<{
    id: string;
    eventType: string;
    payload: Record<string, unknown>;
    createdAt: string;
  }>;
}

const NON_TAKEOVER_STATES = new Set([
  "OPTED_OUT",
  "HUMAN_TAKEOVER",
  "RESOLVED",
  "CLOSED",
  "ESCALATED",
  "EXPIRED",
  "FAILED",
]);

const STATE_OPTIONS = [
  "",
  "CONTACT_PENDING",
  "AWAITING_CUSTOMER",
  "COLLECTING_INFORMATION",
  "AWAITING_CONFIRMATION",
  "ACTION_PENDING",
  "ACTION_SUCCEEDED",
  "REMINDER_SCHEDULED",
  "RESOLVED",
  "HUMAN_TAKEOVER",
  "OPTED_OUT",
  "CLOSED",
  "ESCALATED",
  "FAILED",
];

const OP_STATUS_OPTIONS = [
  "",
  "pending",
  "in_flight",
  "verifying",
  "blocked",
  "unknown",
  "failed",
  "succeeded",
  "cancelled",
  "skipped",
];

const REASON_OPTIONS = [
  "",
  "CUSTOMER_NOT_REACHABLE",
  "ADDRESS_ISSUE",
  "FUTURE_DELIVERY_REQUESTED",
  "CUSTOMER_REFUSED",
  "COD_NOT_READY",
];

function opBadgeClass(status: string, verified: boolean): string {
  if (status === "succeeded" && verified) {
    return "bg-emerald-100 text-emerald-900 border-emerald-300";
  }
  if (status === "succeeded" && !verified) {
    return "bg-teal-50 text-teal-900 border-teal-300";
  }
  if (status === "failed" || status === "blocked") {
    return "bg-rose-100 text-rose-900 border-rose-300";
  }
  if (status === "unknown") {
    return "bg-amber-100 text-amber-900 border-amber-300";
  }
  if (status === "cancelled" || status === "skipped") {
    return "bg-slate-100 text-slate-600 border-slate-300";
  }
  return "bg-sky-50 text-sky-900 border-sky-200";
}

function opStatusLabel(status: string, verified: boolean): string {
  if (status === "succeeded" && verified) return "verified";
  if (status === "succeeded" && !verified) return "succeeded (unverified)";
  return status;
}

export default function OpsDashboardPage() {
  const [summary, setSummary] = useState<OpsSummary | null>(null);
  const [items, setItems] = useState<OpsQueueItem[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [authChecked, setAuthChecked] = useState(false);
  const [unauthenticated, setUnauthenticated] = useState(false);
  const [tokenInput, setTokenInput] = useState("");
  const [loginBusy, setLoginBusy] = useState(false);
  const [busyId, setBusyId] = useState<string | null>(null);

  const [search, setSearch] = useState("");
  const [stateFilter, setStateFilter] = useState("");
  const [opStatusFilter, setOpStatusFilter] = useState("");
  const [reasonFilter, setReasonFilter] = useState("");

  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<OpsCaseDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);

  const loadData = useCallback(
    async (
      preserveError = false,
      overrides?: {
        search?: string;
        state?: string;
        opStatus?: string;
        reason?: string;
      }
    ) => {
      setLoading(true);
      if (!preserveError) setError(null);
      try {
        const params = new URLSearchParams({ limit: "50" });
        const q = (overrides?.search ?? "").trim();
        const st = overrides?.state ?? "";
        const op = overrides?.opStatus ?? "";
        const rs = overrides?.reason ?? "";
        if (q) params.set("q", q);
        if (st) params.set("state", st);
        if (op) params.set("opStatus", op);
        if (rs) params.set("reason", rs);

        const [sumRes, qRes] = await Promise.all([
          fetch("/api/ops/summary"),
          fetch(`/api/ops/queue?${params.toString()}`),
        ]);
        if (sumRes.status === 401 || qRes.status === 401) {
          setUnauthenticated(true);
          setSummary(null);
          setItems([]);
          setSelectedId(null);
          setDetail(null);
          return;
        }
        setUnauthenticated(false);
        if (!sumRes.ok || !qRes.ok) {
          const sumErr = await sumRes.json().catch(() => ({}));
          setError(
            sumErr?.error ??
              "Operations service unavailable (database disconnected or misconfigured)."
          );
          setSummary(null);
          setItems([]);
          return;
        }
        const sumJson = await sumRes.json();
        const qJson = await qRes.json();
        setSummary(sumJson.summary);
        setItems(qJson.items ?? []);
      } catch {
        setError("Unable to reach operations API.");
        setSummary(null);
        setItems([]);
      } finally {
        setLoading(false);
        setAuthChecked(true);
      }
    },
    []
  );

  const loadCaseDetail = useCallback(async (conversationId: string) => {
    setSelectedId(conversationId);
    setDetailLoading(true);
    setDetailError(null);
    try {
      const res = await fetch(
        `/api/ops/cases/${encodeURIComponent(conversationId)}`
      );
      if (res.status === 401) {
        setUnauthenticated(true);
        return;
      }
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        setDetail(null);
        setDetailError(body?.error ?? "Unable to load case details.");
        return;
      }
      const json = (await res.json()) as OpsCaseDetail;
      setDetail(json);
    } catch {
      setDetail(null);
      setDetailError("Unable to reach case detail API.");
    } finally {
      setDetailLoading(false);
    }
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      void loadData();
    }, 0);
    return () => window.clearTimeout(timer);
  }, [loadData]);

  const handleLogin = async (e: FormEvent) => {
    e.preventDefault();
    setLoginBusy(true);
    setError(null);
    try {
      const res = await fetch("/api/ops/session", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ token: tokenInput }),
      });
      if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        setError(body?.error ?? "Sign in failed.");
        return;
      }
      setTokenInput("");
      setUnauthenticated(false);
      await loadData();
    } finally {
      setLoginBusy(false);
    }
  };

  const handleLogout = async () => {
    await fetch("/api/ops/session", { method: "DELETE" });
    setSummary(null);
    setItems([]);
    setSelectedId(null);
    setDetail(null);
    setUnauthenticated(true);
  };

  const handleTakeover = async (conversationId: string) => {
    setBusyId(conversationId);
    let hadError = false;
    try {
      const res = await fetch(
        `/api/ops/cases/${encodeURIComponent(conversationId)}/takeover`,
        { method: "POST" }
      );
      if (!res.ok) {
        hadError = true;
        const body = await res.json().catch(() => ({}));
        setError(body?.error ?? "Takeover failed.");
      }
      await loadData(hadError, {
        search,
        state: stateFilter,
        opStatus: opStatusFilter,
        reason: reasonFilter,
      });
      if (selectedId === conversationId) {
        await loadCaseDetail(conversationId);
      }
    } finally {
      setBusyId(null);
    }
  };

  const handleApplyFilters = (e: FormEvent) => {
    e.preventDefault();
    void loadData(false, {
      search,
      state: stateFilter,
      opStatus: opStatusFilter,
      reason: reasonFilter,
    });
  };

  const handleClearFilters = () => {
    setSearch("");
    setStateFilter("");
    setOpStatusFilter("");
    setReasonFilter("");
    void loadData(false, { search: "", state: "", opStatus: "", reason: "" });
  };

  if (!authChecked) {
    return (
      <main className="min-h-screen bg-slate-50 text-slate-900 flex items-center justify-center p-6">
        <div className="rounded-lg border border-slate-200 bg-white px-6 py-4 text-sm text-slate-600 shadow-sm">
          Checking session…
        </div>
      </main>
    );
  }

  if (unauthenticated) {
    return (
      <main className="min-h-screen bg-slate-50 text-slate-900 flex items-center justify-center p-6">
        <form
          onSubmit={handleLogin}
          className="w-full max-w-sm rounded-lg border border-slate-200 bg-white p-6 shadow-sm space-y-4"
        >
          <h1 className="text-lg font-bold">Operator Sign In</h1>
          <p className="text-xs text-slate-600">
            Enter your operator token to establish a signed HttpOnly session.
          </p>
          {error && (
            <div className="rounded border border-amber-300 bg-amber-50 p-2 text-xs text-amber-900">
              {error}
            </div>
          )}
          <input
            id="ops-token"
            name="token"
            type="password"
            autoComplete="current-password"
            value={tokenInput}
            onChange={(e) => setTokenInput(e.target.value)}
            placeholder="OPS_API_TOKEN"
            required
            className="w-full rounded border border-slate-300 px-3 py-2 text-sm"
          />
          <button
            type="submit"
            disabled={loginBusy}
            className="w-full rounded bg-slate-900 px-4 py-2 text-sm font-medium text-white hover:bg-slate-800 disabled:opacity-50"
          >
            {loginBusy ? "Signing in…" : "Sign In"}
          </button>
        </form>
      </main>
    );
  }

  return (
    <main className="min-h-screen bg-slate-50 text-slate-900 p-5 md:p-8">
      <div className="mx-auto max-w-[1400px] space-y-6">
        <header className="flex flex-col gap-2 md:flex-row md:items-center md:justify-between">
          <div>
            <h1 className="text-2xl font-bold tracking-tight">
              Dellivery NDR Rescue — Ops Console
            </h1>
            <p className="text-sm text-slate-600">
              Live PostgreSQL-backed NDR queue, verification statuses, masked transcripts, event timelines, and human takeover controls.
            </p>
          </div>
          <div className="flex gap-2">
            <button
              onClick={() =>
                void loadData(false, {
                  search,
                  state: stateFilter,
                  opStatus: opStatusFilter,
                  reason: reasonFilter,
                })
              }
              className="rounded-md border border-slate-300 bg-white px-4 py-2 text-sm font-medium hover:bg-slate-100"
            >
              Refresh
            </button>
            <button
              onClick={() => void handleLogout()}
              className="rounded-md border border-slate-300 bg-white px-4 py-2 text-sm font-medium hover:bg-slate-100"
            >
              Sign Out
            </button>
          </div>
        </header>

        {error && (
          <div
            role="alert"
            className="rounded-lg border border-amber-300 bg-amber-50 p-4 text-sm text-amber-900"
          >
            <strong>Service Notice:</strong> {error}
          </div>
        )}

        <section className="grid grid-cols-2 gap-4 md:grid-cols-4">
          <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
            <div className="text-xs font-medium uppercase tracking-wide text-slate-500">
              Contacted
            </div>
            <div className="mt-1 text-2xl font-semibold">
              {summary?.contactedCount ?? "—"}
            </div>
            <div className="mt-1 text-[11px] text-slate-500">
              Outreach sent or replied
            </div>
          </div>
          <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
            <div className="text-xs font-medium uppercase tracking-wide text-slate-500">
              Resolved (Verified)
            </div>
            <div className="mt-1 text-2xl font-semibold">
              {summary?.resolvedCount ?? "—"}
            </div>
            <div className="mt-1 text-[11px] text-slate-500">
              {summary?.submittedUnverifiedCount
                ? `${summary.submittedUnverifiedCount} submitted unattributed`
                : "Excludes unverified outcomes"}
            </div>
          </div>
          <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
            <div className="text-xs font-medium uppercase tracking-wide text-slate-500">
              Rescued % (Verified)
            </div>
            <div className="mt-1 text-2xl font-semibold">
              {summary?.rescuedRatePct !== null &&
              summary?.rescuedRatePct !== undefined
                ? `${summary.rescuedRatePct.toFixed(1)}%`
                : "—"}
            </div>
            <div className="mt-1 text-[11px] text-slate-500">
              {summary
                ? `${summary.verifiedRescuedCount ?? 0}/${summary.contactedCount ?? 0} verified`
                : "TMS-verified only"}
            </div>
          </div>
          <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
            <div className="text-xs font-medium uppercase tracking-wide text-slate-500">
              Avg Time to Resolve
            </div>
            <div className="mt-1 text-2xl font-semibold">
              {summary?.avgTimeToResolveMinutes !== null &&
              summary?.avgTimeToResolveMinutes !== undefined
                ? `${summary.avgTimeToResolveMinutes.toFixed(1)}m`
                : "—"}
            </div>
            <div className="mt-1 text-[11px] text-slate-500">
              {summary?.avgTimeToResolveMinutes !== null &&
              summary?.avgTimeToResolveMinutes !== undefined
                ? "Verified creation → TMS proof"
                : "Awaiting TMS correlation proof"}
            </div>
          </div>
        </section>

        <section className="grid grid-cols-2 gap-4 md:grid-cols-6">
          {[
            { label: "Total Cases", value: summary?.totalConversations ?? "—" },
            { label: "AI Paused", value: summary?.aiPausedCount ?? "—" },
            { label: "Pending Ops", value: summary?.pendingOperations ?? "—" },
            { label: "Unknown Ops", value: summary?.unknownOperations ?? "—" },
            { label: "Failed Ops", value: summary?.failedOperations ?? "—" },
            { label: "Conflicts", value: summary?.unresolvedConflicts ?? "—" },
          ].map((card) => (
            <div
              key={card.label}
              className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm"
            >
              <div className="text-xs font-medium uppercase tracking-wide text-slate-500">
                {card.label}
              </div>
              <div
                className={`mt-1 text-2xl font-semibold ${
                  card.label === "Failed Ops" && Number(card.value) > 0
                    ? "text-rose-700"
                    : card.label === "Unknown Ops" && Number(card.value) > 0
                      ? "text-amber-700"
                      : ""
                }`}
              >
                {card.value}
              </div>
            </div>
          ))}
        </section>

        <section className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
          <form
            onSubmit={handleApplyFilters}
            className="grid grid-cols-1 gap-3 md:grid-cols-5"
          >
            <input
              id="queue-search"
              name="q"
              type="search"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search AWB, NDR ID, or brand…"
              aria-label="Search queue"
              className="rounded border border-slate-300 px-3 py-2 text-sm"
            />
            <select
              id="queue-state"
              name="state"
              value={stateFilter}
              onChange={(e) => setStateFilter(e.target.value)}
              aria-label="Filter by state"
              className="rounded border border-slate-300 px-3 py-2 text-sm bg-white"
            >
              {STATE_OPTIONS.map((opt) => (
                <option key={opt || "all"} value={opt}>
                  {opt || "All States"}
                </option>
              ))}
            </select>
            <select
              id="queue-op-status"
              name="opStatus"
              value={opStatusFilter}
              onChange={(e) => setOpStatusFilter(e.target.value)}
              aria-label="Filter by operation status"
              className="rounded border border-slate-300 px-3 py-2 text-sm bg-white"
            >
              {OP_STATUS_OPTIONS.map((opt) => (
                <option key={opt || "all"} value={opt}>
                  {opt || "All Op Statuses"}
                </option>
              ))}
            </select>
            <select
              id="queue-reason"
              name="reason"
              value={reasonFilter}
              onChange={(e) => setReasonFilter(e.target.value)}
              aria-label="Filter by reason"
              className="rounded border border-slate-300 px-3 py-2 text-sm bg-white"
            >
              {REASON_OPTIONS.map((opt) => (
                <option key={opt || "all"} value={opt}>
                  {opt || "All Reasons"}
                </option>
              ))}
            </select>
            <div className="flex gap-2">
              <button
                type="submit"
                className="flex-1 rounded bg-slate-900 px-3 py-2 text-sm font-medium text-white hover:bg-slate-800"
              >
                Filter
              </button>
              <button
                type="button"
                onClick={handleClearFilters}
                className="rounded border border-slate-300 px-3 py-2 text-sm font-medium hover:bg-slate-100"
              >
                Clear
              </button>
            </div>
          </form>
        </section>

        <section className="grid grid-cols-1 gap-5 xl:grid-cols-[minmax(0,1fr)_390px]">
          <div className="rounded-lg border border-slate-200 bg-white shadow-sm overflow-x-auto">
            <div className="border-b border-slate-200 px-4 py-3 text-sm font-semibold">
              NDR Queue
            </div>
            {loading ? (
              <div className="p-6 text-sm text-slate-500">Loading queue…</div>
            ) : error && !summary ? (
              <div className="p-6 text-sm text-amber-800">
                Database disconnected or unavailable. No demo metrics are shown.
              </div>
            ) : items.length === 0 ? (
              <div className="p-6 text-sm text-slate-500">
                No NDR conversations match the current filters.
              </div>
            ) : (
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-50 text-[11px] uppercase text-slate-500">
                  <tr>
                    <th className="px-3 py-2 whitespace-nowrap">AWB</th>
                    <th className="px-3 py-2 whitespace-nowrap">NDR / Brand</th>
                    <th className="px-3 py-2">Reason</th>
                    <th className="px-3 py-2">State</th>
                    <th className="px-3 py-2">Latest Op</th>
                    <th className="px-3 py-2 whitespace-nowrap">Actions</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {items.map((item) => (
                    <tr
                      key={item.id}
                      className={`hover:bg-slate-50 ${
                        selectedId === item.id ? "bg-slate-50" : ""
                      }`}
                    >
                      <td className="px-3 py-2.5 font-mono whitespace-nowrap">{item.awb}</td>
                      <td className="px-3 py-2.5">
                        <div className="font-mono whitespace-nowrap">{item.ndrId}</div>
                        <div className="text-slate-500">{item.brandId}</div>
                      </td>
                      <td className="px-3 py-2.5 max-w-[170px] break-words">
                        {item.reasonCode.replaceAll("_", " ")}
                      </td>
                      <td className="px-3 py-2.5">
                        <div className="flex flex-wrap gap-1">
                          <span className="inline-flex rounded-full bg-slate-100 px-2 py-0.5 text-[11px] font-medium whitespace-nowrap">
                            {item.state}
                          </span>
                          {item.aiPaused && (
                            <span className="inline-flex rounded-full bg-amber-100 px-2 py-0.5 text-[11px] font-medium text-amber-800 whitespace-nowrap">
                              AI paused
                            </span>
                          )}
                        </div>
                      </td>
                      <td className="px-3 py-2.5">
                        {item.latestOperationAction &&
                        item.latestOperationStatus ? (
                          <span
                            className={`inline-flex rounded border px-2 py-0.5 text-[11px] font-medium whitespace-nowrap ${opBadgeClass(
                              item.latestOperationStatus,
                              item.latestOperationVerified
                            )}`}
                          >
                            {item.latestOperationAction}:{" "}
                            {opStatusLabel(
                              item.latestOperationStatus,
                              item.latestOperationVerified
                            )}
                          </span>
                        ) : (
                          "—"
                        )}
                      </td>
                      <td className="px-3 py-2.5 whitespace-nowrap">
                        <div className="flex gap-1.5">
                          <button
                            onClick={() => void loadCaseDetail(item.id)}
                            className="rounded border border-slate-300 px-2.5 py-1 text-xs font-medium hover:bg-slate-100"
                          >
                            Inspect
                          </button>
                          <button
                            disabled={
                              busyId === item.id ||
                              NON_TAKEOVER_STATES.has(item.state)
                            }
                            onClick={() => void handleTakeover(item.id)}
                            className="rounded border border-slate-300 px-2.5 py-1 text-xs font-medium hover:bg-slate-100 disabled:opacity-50"
                          >
                            {busyId === item.id ? "Pausing…" : "Take Over"}
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>

          <aside className="rounded-lg border border-slate-200 bg-white shadow-sm p-4 space-y-4">
            <div className="flex items-center justify-between border-b border-slate-200 pb-2">
              <h2 className="text-sm font-semibold">Case Conversation & Timeline</h2>
              {selectedId && (
                <button
                  onClick={() => {
                    setSelectedId(null);
                    setDetail(null);
                    setDetailError(null);
                  }}
                  className="text-xs text-slate-500 hover:text-slate-800"
                >
                  Close
                </button>
              )}
            </div>

            {!selectedId ? (
              <p className="text-xs text-slate-500">
                Select <strong>Inspect</strong> on any case to view masked messages, TMS operations, and event history.
              </p>
            ) : detailLoading ? (
              <p className="text-xs text-slate-500">Loading case details…</p>
            ) : detailError ? (
              <div className="rounded border border-amber-300 bg-amber-50 p-3 text-xs text-amber-900">
                {detailError}
              </div>
            ) : detail ? (
              <div className="space-y-4 text-xs">
                <div className="rounded bg-slate-50 p-3 space-y-1">
                  <div>
                    <span className="font-semibold">AWB:</span>{" "}
                    <span className="font-mono">{detail.conversation.awb}</span>
                  </div>
                  <div>
                    <span className="font-semibold">Brand:</span>{" "}
                    {detail.conversation.brandId} ·{" "}
                    <span className="font-semibold">State:</span>{" "}
                    {detail.conversation.state}
                  </div>
                  <div>
                    <span className="font-semibold">Reminders:</span>{" "}
                    {detail.conversation.reminderCount}/1 ({detail.conversation.reminderStatus})
                  </div>
                </div>

                <div>
                  <h3 className="font-semibold uppercase tracking-wide text-slate-500 mb-2">
                    Messages (PII Masked)
                  </h3>
                  {detail.messages.length === 0 ? (
                    <p className="text-slate-500">No messages persisted.</p>
                  ) : (
                    <ul className="space-y-2 max-h-56 overflow-y-auto pr-1">
                      {detail.messages.map((m) => (
                        <li
                          key={m.id}
                          className={`rounded border p-2 ${
                            m.direction === "inbound"
                              ? "border-slate-200 bg-white"
                              : "border-sky-200 bg-sky-50"
                          }`}
                        >
                          <div className="flex justify-between text-[10px] text-slate-500 mb-1">
                            <span className="uppercase font-medium">
                              {m.direction}
                              {m.language ? ` · ${m.language}` : ""}
                              {m.suppressedByControl ? " · suppressed" : ""}
                            </span>
                            <span>{m.deliveryStatus ?? ""}</span>
                          </div>
                          <p className="whitespace-pre-wrap break-words">{m.text}</p>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div>
                  <h3 className="font-semibold uppercase tracking-wide text-slate-500 mb-2">
                    Operations
                  </h3>
                  {detail.operations.length === 0 ? (
                    <p className="text-slate-500">No operations recorded.</p>
                  ) : (
                    <ul className="space-y-2">
                      {detail.operations.map((op) => (
                        <li key={op.id} className="rounded border border-slate-200 p-2 space-y-1.5">
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-medium">{op.action}</span>
                            <span
                              className={`rounded border px-1.5 py-0.5 text-[10px] font-medium ${opBadgeClass(
                                op.status,
                                op.tmsVerified
                              )}`}
                            >
                              {opStatusLabel(op.status, op.tmsVerified)}
                            </span>
                          </div>
                          <div className="text-[10px] text-slate-500 font-mono">
                            {op.id} · attempts={op.attempts}
                            {op.disposition && op.disposition !== "none"
                              ? ` · ${op.disposition}`
                              : ""}
                            {op.lastAttemptOutcome
                              ? ` · tms_attempt=${op.lastAttemptOutcome}${
                                  op.lastAttemptHttpStatus
                                    ? `(${op.lastAttemptHttpStatus})`
                                    : ""
                                }`
                              : ""}
                            {op.lastErrorCode ? ` · err=${op.lastErrorCode}` : ""}
                          </div>
                          {op.suppressedByWithdrawal && (
                            <div
                              className={`rounded border px-2 py-1 text-[10px] font-medium ${
                                op.firstDispatchIntentAt
                                  ? "border-amber-300 bg-amber-50 text-amber-900"
                                  : "border-slate-200 bg-slate-50 text-slate-700"
                              }`}
                            >
                              {op.firstDispatchIntentAt
                                ? "AI paused locally — NOT cancelled in TMS"
                                : "Paused locally before dispatch"}
                              {op.externalStateNote ? (
                                <p className="mt-0.5 font-normal text-[10px]">
                                  {op.externalStateNote}
                                </p>
                              ) : null}
                            </div>
                          )}
                          {!op.suppressedByWithdrawal && op.externalStateNote && (
                            <p className="text-[10px] text-slate-600">
                              {op.externalStateNote}
                            </p>
                          )}
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div>
                  <h3 className="font-semibold uppercase tracking-wide text-slate-500 mb-2">
                    Event Timeline
                  </h3>
                  {detail.timeline.length === 0 ? (
                    <p className="text-slate-500">No timeline events recorded.</p>
                  ) : (
                    <ol className="space-y-2 max-h-56 overflow-y-auto pr-1">
                      {detail.timeline.map((ev) => (
                        <li key={ev.id} className="rounded border border-slate-200 p-2">
                          <div className="flex justify-between text-[10px] text-slate-500">
                            <span className="font-semibold text-slate-700">
                              {ev.eventType}
                            </span>
                            <span>{new Date(ev.createdAt).toLocaleString()}</span>
                          </div>
                          <pre className="mt-1 text-[10px] text-slate-600 whitespace-pre-wrap break-all">
                            {JSON.stringify(ev.payload)}
                          </pre>
                        </li>
                      ))}
                    </ol>
                  )}
                </div>
              </div>
            ) : null}
          </aside>
        </section>
      </div>
    </main>
  );
}
