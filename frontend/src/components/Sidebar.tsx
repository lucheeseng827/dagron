"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState } from "react";
import { getHealth, getMe, listWorkflows, logout, type Me } from "@/lib/dagron-api";
import { AGENT_DOCK_ENABLED } from "@/lib/agent";
import { useAgentDock, useSidebarRail } from "@/lib/shell-prefs";
import type { HealthResponse } from "@/types/dagron";
// `@ee/cloud` is the hosted service's workspace switcher; the public build's stub
// renders nothing and reports "not hosted".
import { CloudWorkspaceSwitcher, useIsCloud } from "@ee/cloud";
// `@ee/edition` marks the brand with the edition a build was made from; the
// public build's stub marks nothing.
import { EditionMark, PRODUCT_NAME } from "@ee/edition";

type IconName =
  | "overview"
  | "workflows"
  | "runs"
  | "repos"
  | "submit"
  | "gitops"
  | "dead"
  | "metrics"
  | "approvals"
  | "actions"
  | "backfills"
  | "state"
  | "datasets"
  | "users"
  | "audit"
  | "bell"
  | "key"
  | "link"
  | "search"
  | "agent"
  | "envs";

interface NavItem {
  href: string;
  label: string;
  icon: IconName;
  /// Optional trailing badge: a numeric count or a status dot.
  badge?: "wfCount" | "deadCount" | "approvalCount" | "dot";
}

// Primary navigation, grouped like the design comp.
const MAIN: NavItem[] = [
  { href: "/overview", label: "Overview", icon: "overview" },
  { href: "/workflows", label: "Workflows", icon: "workflows", badge: "wfCount" },
  { href: "/runs", label: "Runs", icon: "runs" },
  { href: "/repos", label: "Repositories", icon: "repos" },
  { href: "/approvals", label: "Approvals", icon: "approvals", badge: "approvalCount" },
  { href: "/actions", label: "Actions", icon: "actions" },
  { href: "/submit", label: "Submit", icon: "submit" },
  { href: "/gitops", label: "GitOps", icon: "gitops", badge: "dot" },
];
const OPS: NavItem[] = [
  { href: "/datasets", label: "Datasets", icon: "datasets" },
  { href: "/environments", label: "Environments", icon: "envs" },
  { href: "/backfills", label: "Backfills", icon: "backfills" },
  { href: "/state", label: "State plans", icon: "state" },
  { href: "/dead-letters", label: "Dead letters", icon: "dead", badge: "deadCount" },
  { href: "/metrics", label: "Metrics", icon: "metrics" },
];
// Visible only to members of the `admin` group. Notification defaults live
// here because the stored webhook URLs are secrets and rerouting them affects
// every run (the API enforces the same admin gate).
const ADMIN: NavItem[] = [
  { href: "/actions/quarantine", label: "Quarantine", icon: "actions" },
  { href: "/settings/notifications", label: "Notifications", icon: "bell" },
  { href: "/settings/users", label: "Users", icon: "users" },
];
// Not admin-gated. A token is a credential for the signed-in user, and an
// operator wiring up CI needs one exactly as much as an admin does — putting it
// behind the admin gate would leave them back on storing a password.
const ACCOUNT: NavItem[] = [
  { href: "/settings/tokens", label: "API tokens", icon: "key" },
];
// Screens shown only when health.edition === "enterprise": the audit trail.
const ADMIN_EE: NavItem[] = [
  { href: "/settings/audit", label: "Audit log", icon: "audit" },
  { href: "/settings/link", label: "Fleet link", icon: "link" },
];

export default function Sidebar() {
  const pathname = usePathname();
  const [rail, setRail] = useSidebarRail();
  const [dock, setDock] = useAgentDock();
  const [me, setMe] = useState<Me | null>(null);
  const [wfCount, setWfCount] = useState<number | null>(null);
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [healthErr, setHealthErr] = useState(false);

  // Best-effort identity + badge counts; failures leave the chrome unadorned.
  useEffect(() => {
    let alive = true;
    getMe().then((m) => alive && setMe(m)).catch((e) => console.warn("Sidebar: getMe failed", e));
    listWorkflows()
      .then((w) => alive && setWfCount(w.length))
      .catch((e) => console.warn("Sidebar: listWorkflows failed", e));
    // Health drives the status widget + attention badges; refresh every 30s.
    const loadHealth = () =>
      getHealth()
        .then((h) => {
          if (!alive) return;
          setHealth(h);
          setHealthErr(false);
        })
        .catch(() => alive && setHealthErr(true));
    loadHealth();
    const t = setInterval(loadHealth, 30_000);
    return () => {
      alive = false;
      clearInterval(t);
    };
  }, [pathname]);

  // Ctrl/Cmd-B collapses the nav to a rail — the binding every editor with a
  // sidebar already uses, and the ⌘K palette is the only other global one.
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "b") {
        e.preventDefault();
        setRail(!rail);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [rail, setRail]);

  async function signOut() {
    await logout();
    window.location.assign("/");
  }

  const deadCount = health?.dead_letters ?? null;
  const approvalCount = health?.awaiting_approvals ?? null;

  function renderItem(n: NavItem) {
    const active = pathname === n.href || pathname.startsWith(`${n.href}/`);
    return (
      <Link
        key={n.href}
        href={n.href}
        className={`dy-navitem ${active ? "dy-navitem-active" : ""}`}
        // In rail mode the label is clipped away, so the only thing naming the
        // destination is the native tooltip — and the accessible name, which
        // the <span> still provides to a screen reader.
        title={rail ? n.label : undefined}
      >
        <NavIcon name={n.icon} />
        <span>{n.label}</span>
        {n.badge === "wfCount" && wfCount != null && <span className="dy-navcount">{wfCount}</span>}
        {n.badge === "deadCount" && deadCount != null && deadCount > 0 ? (
          <span className="dy-navcount dy-navcount-danger">{deadCount}</span>
        ) : null}
        {n.badge === "approvalCount" && approvalCount != null && approvalCount > 0 ? (
          <span className="dy-navcount" style={{ color: "#a371f7", fontWeight: 700 }}>
            {approvalCount}
          </span>
        ) : null}
        {n.badge === "dot" && <span className="dy-navdot" />}
      </Link>
    );
  }

  // Status widget: green = DB ok + a scheduler holds a fresh leadership lease;
  // amber = DB ok but no live scheduler (schedules will not fire); red = API/DB
  // unreachable. Driven by GET /api/health — not hardcoded.
  const isAdmin = me?.groups?.includes("admin") ?? false;
  // Hosted, people and tokens belong to the org and are managed there, not per
  // engine: the engine's own screens for them are hidden.
  const hosted = useIsCloud();
  const orgManaged = (n: NavItem) =>
    !(hosted && (n.href === "/settings/users" || n.href === "/settings/tokens"));
  const status = healthErr
    ? { color: "var(--red)", title: "API unreachable", sub: "health check failing" }
    : !health
      ? { color: "var(--dim)", title: "Checking…", sub: "contacting api" }
      : health.db !== "ok"
        ? { color: "var(--red)", title: "Database down", sub: "db unreachable" }
        : !health.scheduler_leader
          ? { color: "var(--amber)", title: "No scheduler", sub: "schedules won't fire" }
          : {
              color: "var(--green)",
              title: "Scheduler live",
              sub: `${health.active_runs} active run${health.active_runs === 1 ? "" : "s"}`,
            };

  const initial = (me?.name || me?.email || "?").trim().charAt(0).toUpperCase();

  return (
    <aside className="dy-side" data-rail={rail ? "on" : undefined}>
      {/* Brand and the rail toggle share a header row. The toggle used to hang
          off the sidebar's right edge, which looked right and was wrong: the
          sidebar sets `overflow-y: auto` for long nav, and an overflow
          container clips its own overhang — half the button disappeared under
          the content. In the flow it cannot be clipped, and in rail mode the
          row stacks so the toggle sits under the logo instead of on top of it. */}
      <div className="dy-side-head">
        <Link href="/overview" className="dy-brand-row" style={{ color: "var(--fg)" }} title={rail ? PRODUCT_NAME : undefined}>
        {/* Same mark as the favicon (app/icon.svg): orange gradient tile + the
            two-tone double-chevron, so the tab icon and the brand logo match. */}
        <div className="dy-logo">
          <svg
            viewBox="0 0 64 64"
            width="34"
            height="34"
            fill="none"
            stroke="#1a1207"
            strokeWidth="5.5"
            strokeLinecap="round"
            strokeLinejoin="round"
            aria-hidden="true"
          >
            <polyline points="20,21 31,32 20,43" />
            <polyline points="33,21 44,32 33,43" strokeOpacity="0.5" />
          </svg>
          {/* The rail hides the name, and the mark beside it; the tile is
              then the only place left to carry one. */}
          {rail && <EditionMark where="tile" />}
        </div>
        <div style={{ lineHeight: 1 }}>
          <div className="dy-brand-name" style={{ fontSize: 17 }}>
            dagron
            <EditionMark />
          </div>
          <div className="dy-brand-sub">
            WORKFLOWS
            {process.env.NEXT_PUBLIC_APP_VERSION ? (
              <span className="dy-brand-ver">
                {/* Prefix "v" only for a real version, so an unstamped local
                    build reads "dev" rather than "vdev". */}
                {/^\d/.test(process.env.NEXT_PUBLIC_APP_VERSION) ? "v" : ""}
                {process.env.NEXT_PUBLIC_APP_VERSION}
              </span>
            ) : null}
          </div>
        </div>
        </Link>

        <button
          type="button"
          className="dy-rail-toggle"
          onClick={() => setRail(!rail)}
          title={rail ? "Expand sidebar (Ctrl/⌘ B)" : "Collapse sidebar (Ctrl/⌘ B)"}
          aria-label={rail ? "Expand sidebar" : "Collapse sidebar"}
          aria-expanded={!rail}
        >
          <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            {rail ? <polyline points="9 18 15 12 9 6" /> : <polyline points="15 18 9 12 15 6" />}
          </svg>
        </button>
      </div>

      {/* Global search — opens the ⌘K palette (also bound to Ctrl/Cmd-K). */}
      <button
        type="button"
        className="dy-navitem dy-search-btn"
        onClick={() => window.dispatchEvent(new Event("dagron:open-search"))}
        title={rail ? "Search (⌘K)" : undefined}
      >
        <NavIcon name="search" />
        <span>Search</span>
        <kbd className="dy-kbd">⌘K</kbd>
      </button>

      {/* The agent dock lives on the far right, where a thin tab is easy to
          miss. It is a tool rather than a page, so it sits with Search — the
          other button in this nav that opens a surface instead of navigating.
          Hidden entirely while the dock is dormant: an entry point to a
          feature that is not finished is the thing AGENT_DOCK_ENABLED exists
          to avoid. */}
      {AGENT_DOCK_ENABLED && (
        <button
          type="button"
          className={`dy-navitem ${dock ? "dy-navitem-active" : ""}`}
          onClick={() => setDock(!dock)}
          title={rail ? "Agent dock" : undefined}
          aria-pressed={dock}
        >
          <NavIcon name="agent" />
          <span>Agent</span>
        </button>
      )}

      <CloudWorkspaceSwitcher rail={rail} />

      {MAIN.map(renderItem)}

      <div className="dy-navsection">OPERATIONS</div>
      {OPS.map(renderItem)}

      {ACCOUNT.filter(orgManaged).length > 0 && (
        <>
          <div className="dy-navsection">ACCOUNT</div>
          {ACCOUNT.filter(orgManaged).map(renderItem)}
        </>
      )}

      {isAdmin && (
        <>
          <div className="dy-navsection">ADMIN</div>
          {ADMIN.filter(orgManaged).map(renderItem)}
          {health?.edition === "enterprise" && ADMIN_EE.map(renderItem)}
        </>
      )}

      <div className="dy-side-foot">
        <div
          className="dy-status"
          title={
            rail
              ? `${status.title} — ${status.sub}`
              : health?.leader_holder
                ? `leader: ${health.leader_holder}`
                : "no leadership lease held"
          }
        >
          <span
            className="dy-status-dot"
            style={{ background: status.color, boxShadow: `0 0 8px ${status.color}` }}
          />
          <div style={{ lineHeight: 1.3 }}>
            <div style={{ fontSize: 12, fontWeight: 600 }}>{status.title}</div>
            <div className="mono" style={{ fontSize: 10, color: "var(--dim)" }}>
              {status.sub}
            </div>
          </div>
        </div>
        <button
          type="button"
          className="dy-user"
          onClick={() => void signOut()}
          title={rail ? `${me?.name || me?.email || "Account"} — sign out` : "Sign out"}
        >
          <div className="dy-avatar">{initial}</div>
          <div style={{ lineHeight: 1.25, minWidth: 0 }}>
            <div style={{ fontSize: 12, fontWeight: 600, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }}>
              {me?.name || me?.email || "Account"}
            </div>
            <div style={{ fontSize: 10, color: "var(--dim)" }}>Sign out</div>
          </div>
        </button>
      </div>
    </aside>
  );
}

/// Inline feather-style icons (stroke = currentColor so they inherit nav state).
function NavIcon({ name }: { name: IconName }) {
  const p = {
    className: "dy-icon",
    viewBox: "0 0 24 24",
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 1.8,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
  };
  switch (name) {
    case "link":
      return (
        <svg {...p}>
          <path d="M10 13a5 5 0 0 0 7.5.5l3-3a5 5 0 0 0-7-7l-1.7 1.7" />
          <path d="M14 11a5 5 0 0 0-7.5-.5l-3 3a5 5 0 0 0 7 7l1.7-1.7" />
        </svg>
      );
    case "overview":
      return (
        <svg {...p}>
          <rect x="3" y="3" width="7" height="7" rx="1" />
          <rect x="14" y="3" width="7" height="7" rx="1" />
          <rect x="3" y="14" width="7" height="7" rx="1" />
          <rect x="14" y="14" width="7" height="7" rx="1" />
        </svg>
      );
    case "workflows":
      return (
        <svg {...p}>
          <polygon points="12 2 2 7 12 12 22 7 12 2" />
          <polyline points="2 17 12 22 22 17" />
          <polyline points="2 12 12 17 22 12" />
        </svg>
      );
    case "runs":
      return (
        <svg {...p}>
          <circle cx="12" cy="12" r="9" />
          <polygon points="10 8 16 12 10 16 10 8" fill="currentColor" stroke="none" />
        </svg>
      );
    case "repos":
      return (
        <svg {...p}>
          <path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20" />
          <path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z" />
        </svg>
      );
    case "submit":
      return (
        <svg {...p}>
          <line x1="22" y1="2" x2="11" y2="13" />
          <polygon points="22 2 15 22 11 13 2 9 22 2" />
        </svg>
      );
    case "gitops":
      return (
        <svg {...p}>
          <circle cx="18" cy="6" r="3" />
          <circle cx="6" cy="18" r="3" />
          <path d="M18 9a9 9 0 0 1-9 9" />
        </svg>
      );
    case "dead":
      return (
        <svg {...p}>
          <path d="M22 12h-6l-2 3h-4l-2-3H2" />
          <path d="M5.45 5.11 2 12v6a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2v-6l-3.45-6.89A2 2 0 0 0 16.76 4H7.24a2 2 0 0 0-1.79 1.11z" />
        </svg>
      );
    case "metrics":
      return (
        <svg {...p}>
          <line x1="18" y1="20" x2="18" y2="10" />
          <line x1="12" y1="20" x2="12" y2="4" />
          <line x1="6" y1="20" x2="6" y2="14" />
        </svg>
      );
    case "actions":
      return (
        <svg {...p}>
          <polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2" />
        </svg>
      );
    case "approvals":
      return (
        <svg {...p}>
          <path d="M9 11l3 3L22 4" />
          <path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11" />
        </svg>
      );
    case "backfills":
      return (
        <svg {...p}>
          <polyline points="1 4 1 10 7 10" />
          <path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10" />
        </svg>
      );
    case "state":
      // A branch where only part of the tree is selected — the planner's whole
      // idea in one glyph, and deliberately unlike the backfills replay arrow.
      return (
        <svg {...p}>
          <circle cx="5" cy="6" r="2" />
          <circle cx="19" cy="6" r="2" />
          <circle cx="12" cy="18" r="2" />
          <path d="M5 8v3a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8" />
          <path d="M12 13v3" />
        </svg>
      );
    case "datasets":
      // Stacked cylinder — the datastore glyph, matching the outline set.
      return (
        <svg {...p}>
          <ellipse cx="12" cy="5" rx="9" ry="3" />
          <path d="M3 5v14c0 1.66 4.03 3 9 3s9-1.34 9-3V5" />
          <path d="M3 12c0 1.66 4.03 3 9 3s9-1.34 9-3" />
        </svg>
      );
    case "key":
      return (
        <svg className="dy-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8">
          <circle cx="8" cy="12" r="4" />
          <path d="M12 12h9M18 12v3M21 12v2" strokeLinecap="round" />
        </svg>
      );
    case "users":
      return (
        <svg {...p}>
          <path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2" />
          <circle cx="9" cy="7" r="4" />
          <path d="M23 21v-2a4 4 0 0 0-3-3.87" />
          <path d="M16 3.13a4 4 0 0 1 0 7.75" />
        </svg>
      );
    case "audit":
      return (
        <svg {...p}>
          <path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z" />
          <polyline points="14 2 14 8 20 8" />
          <line x1="16" y1="13" x2="8" y2="13" />
          <line x1="16" y1="17" x2="8" y2="17" />
        </svg>
      );
    case "bell":
      return (
        <svg {...p}>
          <path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9" />
          <path d="M13.73 21a2 2 0 0 1-3.46 0" />
        </svg>
      );
    case "search":
      return (
        <svg {...p}>
          <circle cx="11" cy="11" r="8" />
          <line x1="21" y1="21" x2="16.65" y2="16.65" />
        </svg>
      );
    case "agent":
      // Same glyph the dock's tab and header use, so the three surfaces that
      // open or are the dock read as one thing.
      return (
        <svg {...p}>
          <rect x="4" y="8" width="16" height="12" rx="3" />
          <path d="M12 8V4" />
          <circle cx="12" cy="3" r="1.2" />
          <circle cx="9.5" cy="14" r="1.1" fill="currentColor" stroke="none" />
          <circle cx="14.5" cy="14" r="1.1" fill="currentColor" stroke="none" />
        </svg>
      );
    case "envs":
      return (
        <svg {...p}>
          <ellipse cx="12" cy="5" rx="9" ry="3" />
          <path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3" />
          <path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" />
        </svg>
      );
  }
}
