"use client";

// A link out to the forge a run's record names, and the one question asked
// when a host's name does not say which kind of forge it is. The URLs
// themselves are built in src/lib/forge.ts, which is where their safety lives.

import type { CSSProperties, ReactNode } from "react";
import { FORGE_KINDS, type ForgeKind } from "@/lib/forge";

/// A link that opens on the forge, in a new tab. Without an `href` — a part
/// that did not pass its shape, a kind not yet known — it is the same text,
/// unlinked, so a row reads the same either way.
export function ForgeLink({
  href,
  children,
  title,
  style,
  className,
}: {
  href: string | null;
  children: ReactNode;
  title?: string;
  style?: CSSProperties;
  className?: string;
}) {
  if (!href) {
    return (
      <span className={className} style={style} title={title}>
        {children}
      </span>
    );
  }
  return (
    <a
      href={href}
      target="_blank"
      // No opener and no referrer: the forge learns nothing of this console's
      // URLs, and cannot reach back into the tab that opened it.
      rel="noopener noreferrer"
      className={["dy-forge-link", className].filter(Boolean).join(" ")}
      title={title ? `${title}\nOpen on ${new URL(href).host} ↗` : `Open on ${new URL(href).host} ↗`}
      style={{ color: "var(--blue)", ...style }}
    >
      {children}
    </a>
  );
}

/// For a host whose name does not say what it is (`git.acme.com`): which kind
/// of forge it is, chosen once and kept in this browser.
export function ForgeKindPicker({ host, onChoose }: { host: string; onChoose: (kind: ForgeKind) => void }) {
  return (
    <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", fontSize: 12.5, color: "var(--dim)" }}>
      <span>
        To link pull requests, branches and commits to <span className="mono">{host}</span>, say which forge it is:
      </span>
      <div className="dy-seg" role="group" aria-label={`The kind of forge at ${host}`}>
        {FORGE_KINDS.map(({ kind, label }) => (
          <button key={kind} type="button" aria-pressed={false} onClick={() => onChoose(kind)}>
            {label}
          </button>
        ))}
      </div>
    </div>
  );
}
