"use client";

import React, { useEffect, useState, useTransition } from "react";
import {
  autoReconnectChannel,
  getSyncStatus,
  reconnectChannelManual,
  retriggerAllSync,
} from "./actions";
import type { SystemStatusResponse } from "./slynSyncClient";

export interface SyncStatusBannerProps {
  initialStatus?: SystemStatusResponse | null;
  pollIntervalMs?: number;
}

export function SyncStatusBanner({
  initialStatus = null,
  pollIntervalMs = 30_000,
}: SyncStatusBannerProps) {
  const [status, setStatus] = useState<SystemStatusResponse | null>(initialStatus);
  const [isPending, startTransition] = useTransition();
  const [activeAction, setActiveAction] = useState<string | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [showManual, setShowManual] = useState(false);
  const [manualChannel, setManualChannel] = useState<"MEESHO" | "FLIPKART">("MEESHO");
  const [cookieHeader, setCookieHeader] = useState("");

  useEffect(() => {
    let mounted = true;
    const refresh = async () => {
      try {
        const next = await getSyncStatus();
        if (mounted) setStatus(next);
      } catch {
        // Keep last known status on transient poll failure
      }
    };
    if (!initialStatus) {
      void refresh();
    }
    if (pollIntervalMs > 0) {
      const id = setInterval(() => void refresh(), pollIntervalMs);
      return () => {
        mounted = false;
        clearInterval(id);
      };
    }
    return () => {
      mounted = false;
    };
  }, [initialStatus, pollIntervalMs]);

  if (!status) return null;

  const expiredChannels = Object.entries(status.channels ?? {})
    .filter(([, h]) => h.status === "SESSION_EXPIRED")
    .map(([ch]) => ch);

  const pendingCount = status.pending_retry_count ?? 0;

  // Stay hidden when all channels are ACTIVE and pending_retry_count == 0
  if (expiredChannels.length === 0 && pendingCount === 0) {
    return null;
  }

  const primaryExpired = (expiredChannels[0] as "MEESHO" | "FLIPKART" | undefined) ?? "MEESHO";

  const handleAutoReconnect = (channel: "MEESHO" | "FLIPKART") => {
    setErrorMsg(null);
    setActiveAction(`reconnect-${channel}`);
    startTransition(async () => {
      try {
        await autoReconnectChannel(channel);
        const refreshed = await getSyncStatus();
        setStatus(refreshed);
        setShowManual(false);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Auto-reconnect failed.";
        setErrorMsg(msg);
        setManualChannel(channel);
        setShowManual(true); // Auto-expand manual override on auto-reconnect failure
      } finally {
        setActiveAction(null);
      }
    });
  };

  const handleRetriggerAll = () => {
    setErrorMsg(null);
    setActiveAction("retrigger");
    startTransition(async () => {
      try {
        await retriggerAllSync();
        const refreshed = await getSyncStatus();
        setStatus(refreshed);
      } catch (err) {
        setErrorMsg(err instanceof Error ? err.message : "Retry failed.");
      } finally {
        setActiveAction(null);
      }
    });
  };

  const handleManualOverride = (e: React.FormEvent) => {
    e.preventDefault();
    if (!cookieHeader.trim()) return;
    setErrorMsg(null);
    setActiveAction("manual");
    startTransition(async () => {
      try {
        await reconnectChannelManual(manualChannel, cookieHeader.trim(), true);
        setCookieHeader("");
        setShowManual(false);
        const refreshed = await getSyncStatus();
        setStatus(refreshed);
      } catch (err) {
        setErrorMsg(err instanceof Error ? err.message : "Manual cookie override failed.");
      } finally {
        setActiveAction(null);
      }
    });
  };

  return (
    <div className="rounded-lg border border-amber-300 bg-amber-50 p-4 text-amber-950 shadow-sm">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="space-y-1">
          {expiredChannels.length > 0 ? (
            <>
              <p className="text-sm font-semibold">
                Marketplace session expired: {expiredChannels.join(", ")}
              </p>
              <p className="text-xs text-amber-800">
                Stock updates are safely queued in the outbox ({pendingCount} pending). Click below to reconnect and sync.
              </p>
            </>
          ) : (
            <>
              <p className="text-sm font-semibold">
                {pendingCount} queued inventory update{pendingCount === 1 ? "" : "s"} pending retry
              </p>
              <p className="text-xs text-amber-800">
                All marketplace sessions are active. You can retry queued updates immediately.
              </p>
            </>
          )}
        </div>

        <div className="flex items-center gap-2">
          {expiredChannels.length > 0 ? (
            <button
              type="button"
              disabled={isPending}
              onClick={() => handleAutoReconnect(primaryExpired)}
              className="inline-flex items-center gap-2 rounded-md bg-amber-900 px-3.5 py-2 text-xs font-medium text-white hover:bg-amber-800 disabled:opacity-60"
            >
              {isPending && activeAction?.startsWith("reconnect-") ? (
                <>
                  <span className="h-3.5 w-3.5 animate-spin rounded-full border-2 border-white border-t-transparent" />
                  Reconnecting &amp; syncing queued updates...
                </>
              ) : (
                "Reconnect & Retry All"
              )}
            </button>
          ) : (
            <button
              type="button"
              disabled={isPending}
              onClick={handleRetriggerAll}
              className="inline-flex items-center gap-2 rounded-md bg-amber-900 px-3.5 py-2 text-xs font-medium text-white hover:bg-amber-800 disabled:opacity-60"
            >
              {isPending && activeAction === "retrigger"
                ? "Retrying..."
                : `Retry Queued (${pendingCount})`}
            </button>
          )}
        </div>
      </div>

      {errorMsg && (
        <p className="mt-2 rounded bg-red-100 px-2.5 py-1.5 text-xs text-red-800">
          {errorMsg}
        </p>
      )}

      <div className="mt-3 border-t border-amber-200 pt-2">
        <button
          type="button"
          onClick={() => setShowManual((v) => !v)}
          className="text-xs font-medium text-amber-900 underline hover:text-amber-700"
        >
          {showManual ? "Hide Advanced: Manual Override" : "Advanced: Manual Override"}
        </button>

        {showManual && (
          <form onSubmit={handleManualOverride} className="mt-2 space-y-2">
            <div className="flex flex-wrap items-center gap-2">
              <select
                value={manualChannel}
                onChange={(e) => setManualChannel(e.target.value as "MEESHO" | "FLIPKART")}
                className="rounded border border-amber-300 bg-white px-2 py-1 text-xs"
              >
                <option value="MEESHO">MEESHO</option>
                <option value="FLIPKART">FLIPKART</option>
              </select>
              <input
                type="text"
                value={cookieHeader}
                onChange={(e) => setCookieHeader(e.target.value)}
                placeholder="Paste raw Cookie: header string..."
                className="flex-1 rounded border border-amber-300 bg-white px-2.5 py-1 text-xs"
              />
              <button
                type="submit"
                disabled={isPending || !cookieHeader.trim()}
                className="rounded bg-amber-700 px-3 py-1 text-xs font-medium text-white hover:bg-amber-600 disabled:opacity-50"
              >
                {isPending && activeAction === "manual" ? "Applying..." : "Apply & Retry"}
              </button>
            </div>
          </form>
        )}
      </div>
    </div>
  );
}
