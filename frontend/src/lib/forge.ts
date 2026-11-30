// Links from a run's record to the forge it names: the repository, a pull
// request, a branch or tag, a commit — on GitHub, GitLab, Gitea/Forgejo or
// Bitbucket Cloud.
//
// What a run's record names is the submitting service's word about another
// system, so a link is built only from parts that pass a strict shape, and
// only ever to `https://<the record's host>/<the record's repository>/…`, each
// segment percent-encoded. A recorded name can therefore make a link that is
// wrong, never one that leaves for a host the record does not name, nor a
// `javascript:` one.
//
// The record says the host, not the kind of forge at it, and the four do not
// share their paths (`/pull/7`, `/-/merge_requests/7`, `/pulls/7`,
// `/pull-requests/7`). The kind is read off the host's name where that says it,
// and otherwise chosen once per host by whoever is looking (src/lib/forge-prefs.ts).
//
// Logic only, no React: `npm run check:forge` holds it to its word.

export type ForgeKind = "github" | "gitlab" | "gitea" | "bitbucket";

export const FORGE_KINDS: { kind: ForgeKind; label: string }[] = [
  { kind: "github", label: "GitHub" },
  { kind: "gitlab", label: "GitLab" },
  { kind: "gitea", label: "Gitea / Forgejo" },
  { kind: "bitbucket", label: "Bitbucket Cloud" },
];

/// Hosts whose kind is known by name.
const KNOWN_HOSTS: Record<string, ForgeKind> = {
  "github.com": "github",
  "gitlab.com": "gitlab",
  "bitbucket.org": "bitbucket",
  "codeberg.org": "gitea",
  "gitea.com": "gitea",
};

/// The kind a host's name says it is, or null when it does not say. A
/// self-hosted forge usually names itself in a label of its host —
/// `github.acme.com`, `gitlab.internal`, `forgejo.lab.example` — and one that
/// does not (`git.acme.com`) is left to the viewer to say. Bitbucket Server is
/// not Bitbucket Cloud (its paths are `/projects/…/repos/…`), so only
/// bitbucket.org is taken for one.
export function inferForgeKind(host: string): ForgeKind | null {
  const h = host.toLowerCase().replace(/:\d+$/, "");
  if (KNOWN_HOSTS[h]) return KNOWN_HOSTS[h];
  const labels = h.split(".");
  if (labels.some((l) => l === "github" || l === "ghe")) return "github";
  if (labels.some((l) => l === "gitlab")) return "gitlab";
  if (labels.some((l) => l === "gitea" || l === "forgejo")) return "gitea";
  return null;
}

/// A host: DNS labels, optionally a port. No userinfo, no path, no scheme.
const HOST = /^(?=.{1,253}(:\d{1,5})?$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*(?::\d{1,5})?$/;
/// One segment of a repository's path: `owner`, `name`, a GitLab subgroup.
const SEGMENT = /^[A-Za-z0-9_.~-]{1,255}$/;
const SHA = /^[0-9a-fA-F]{7,64}$/;

/// A repository on a forge, from the parts a run's record gives: the host, and
/// the path on it (`owner/name`, or `group/sub/name` on GitLab). Null when
/// either part is not the shape it should be, and then nothing is linked.
export type ForgeRepo = { host: string; path: string[] };

export function forgeRepo(host: string | null | undefined, repo: string | null | undefined): ForgeRepo | null {
  if (!host || !repo || !HOST.test(host)) return null;
  // The shape above admits ports up to 99999; the URL parser takes 65535 at
  // most, and a link it refuses would throw where the page renders it.
  try {
    new URL(`https://${host}/`);
  } catch {
    return null;
  }
  const path = repo.split("/");
  if (path.length < 2 || path.some((s) => !SEGMENT.test(s) || s === "." || s === "..")) return null;
  return { host: host.toLowerCase(), path };
}

/// The same, from the `host/owner/name` a repository list gives.
export function forgeRepoOf(full: string | null | undefined): ForgeRepo | null {
  if (!full) return null;
  const at = full.indexOf("/");
  return at < 0 ? null : forgeRepo(full.slice(0, at), full.slice(at + 1));
}

function base(r: ForgeRepo): string {
  return `https://${r.host}/${r.path.map(encodeURIComponent).join("/")}`;
}

/// A ref's name as a path: each `/`-separated part encoded on its own, so
/// `feature/x` stays two segments (as every forge reads a branch) and nothing
/// in a part can add one.
function refPath(name: string): string | null {
  const parts = name.split("/");
  if (parts.some((p) => p === "" || p === "." || p === "..")) return null;
  return parts.map(encodeURIComponent).join("/");
}

/// The repository's own page. The same on every kind, so it is linked even
/// when the kind is not known.
export function repoUrl(r: ForgeRepo): string {
  return base(r);
}

export function pullUrl(r: ForgeRepo, kind: ForgeKind, pr: number): string | null {
  if (!Number.isSafeInteger(pr) || pr < 1) return null;
  const tail = { github: "pull", gitlab: "-/merge_requests", gitea: "pulls", bitbucket: "pull-requests" }[kind];
  return `${base(r)}/${tail}/${pr}`;
}

export function branchUrl(r: ForgeRepo, kind: ForgeKind, branch: string): string | null {
  const p = refPath(branch);
  if (!p) return null;
  const tail = { github: "tree", gitlab: "-/tree", gitea: "src/branch", bitbucket: "branch" }[kind];
  return `${base(r)}/${tail}/${p}`;
}

export function tagUrl(r: ForgeRepo, kind: ForgeKind, tag: string): string | null {
  const p = refPath(tag);
  if (!p) return null;
  const tail = { github: "tree", gitlab: "-/tags", gitea: "src/tag", bitbucket: "commits/tag" }[kind];
  return `${base(r)}/${tail}/${p}`;
}

export function commitUrl(r: ForgeRepo, kind: ForgeKind, sha: string): string | null {
  if (!SHA.test(sha)) return null;
  const tail = { github: "commit", gitlab: "-/commit", gitea: "commit", bitbucket: "commits" }[kind];
  return `${base(r)}/${tail}/${sha.toLowerCase()}`;
}

/// Where a run's ref is on the forge: its pull request when it has one, else
/// the branch or tag `refs/heads/…` / `refs/tags/…` names. Null for any other
/// ref (`refs/pull/7/head` without a number, a note, a merge group's).
export function refUrl(r: ForgeRepo, kind: ForgeKind, ref: string | null | undefined, pr: number | null | undefined): string | null {
  if (pr != null) return pullUrl(r, kind, pr);
  if (!ref) return null;
  if (ref.startsWith("refs/heads/")) return branchUrl(r, kind, ref.slice("refs/heads/".length));
  if (ref.startsWith("refs/tags/")) return tagUrl(r, kind, ref.slice("refs/tags/".length));
  return null;
}

/// The viewer's choices of kind, per host, as stored: a JSON object of
/// `host → kind`. Anything else in it is dropped, so a stored value cannot
/// choose a kind that does not exist.
export function parseForgeKinds(raw: string | null): Record<string, ForgeKind> {
  if (!raw) return {};
  try {
    const v: unknown = JSON.parse(raw);
    if (typeof v !== "object" || v === null || Array.isArray(v)) return {};
    const kinds = new Set<string>(FORGE_KINDS.map((k) => k.kind));
    return Object.fromEntries(
      Object.entries(v).filter((e): e is [string, ForgeKind] => HOST.test(e[0]) && typeof e[1] === "string" && kinds.has(e[1])),
    );
  } catch {
    return {};
  }
}

/// The kind to link a host as: the viewer's choice for it, else what its name
/// says, else null.
export function forgeKindOf(host: string, chosen: Record<string, ForgeKind>): ForgeKind | null {
  return chosen[host.toLowerCase()] ?? inferForgeKind(host);
}
