"use client";

// Which kind of forge a host is, as the viewer said it — for a host whose name
// does not say (src/lib/forge.ts). A per-browser convenience, kept the way
// src/lib/shell-prefs.ts keeps the layout: one localStorage key, read through
// `useSyncExternalStore` so every link on the page and every other tab follow
// a choice at once, and kept in memory when storage refuses the write.

import { useCallback, useSyncExternalStore } from "react";
import { forgeKindOf, parseForgeKinds, type ForgeKind } from "@/lib/forge";

const KEY = "dagron.forgeKinds";
const CHANGE_EVT = "dagron:forge-kinds";

/// The last value written when the store refused it (private mode, quota).
let volatile: string | null = null;

function subscribe(cb: () => void): () => void {
  window.addEventListener("storage", cb);
  window.addEventListener(CHANGE_EVT, cb);
  return () => {
    window.removeEventListener("storage", cb);
    window.removeEventListener(CHANGE_EVT, cb);
  };
}

function snapshot(): string | null {
  if (volatile !== null) return volatile;
  try {
    return localStorage.getItem(KEY);
  } catch {
    return null;
  }
}

/// The kind to link `host` as — null when its name does not say and nobody
/// here has chosen yet — and a way to choose it.
export function useForgeKind(host: string | null): {
  kind: ForgeKind | null;
  choose: (kind: ForgeKind) => void;
} {
  // The raw string is the snapshot, not the parsed object: a snapshot must be
  // the same value between changes, or React renders forever.
  const raw = useSyncExternalStore(subscribe, snapshot, () => null);
  const chosen = parseForgeKinds(raw);
  const kind = host ? forgeKindOf(host, chosen) : null;

  const choose = useCallback(
    (k: ForgeKind) => {
      if (!host) return;
      const next = JSON.stringify({ ...parseForgeKinds(snapshot()), [host.toLowerCase()]: k });
      volatile = next;
      try {
        localStorage.setItem(KEY, next);
        volatile = null;
      } catch {
        // Kept in `volatile` for this tab until a write succeeds.
      }
      window.dispatchEvent(new Event(CHANGE_EVT));
    },
    [host],
  );

  return { kind, choose };
}
