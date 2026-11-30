#!/usr/bin/env node
// Hold the links out to a forge to what they promise.
//
//     npm run check:forge
//
// The Repositories page and a run's header link a pull request, a branch, a
// tag and a commit to the forge the run's record names. That record is the
// submitting service's word, so the promise is about where a link can go:
// `https://`, the record's own host, under the record's own repository —
// whatever a recorded name holds. Then, that each kind of forge gets its own
// paths, and that the kind is read off the host or chosen for it.
//
// No test framework, matching the other check scripts.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const {
  branchUrl,
  commitUrl,
  forgeKindOf,
  forgeRepo,
  forgeRepoOf,
  inferForgeKind,
  parseForgeKinds,
  pullUrl,
  refUrl,
  repoUrl,
  tagUrl,
} = await import("@/lib/forge");

// ── Which kind a host is ─────────────────────────────────────────────────────

for (const [host, kind] of [
  ["github.com", "github"],
  ["GitHub.com", "github"],
  ["gitlab.com", "gitlab"],
  ["bitbucket.org", "bitbucket"],
  ["codeberg.org", "gitea"],
  ["gitea.com", "gitea"],
  ["github.acme.com", "github"],
  ["ghe.corp.example", "github"],
  ["gitlab.internal", "gitlab"],
  ["code.gitlab.acme.io", "gitlab"],
  ["forgejo.lab.example", "gitea"],
  ["github.acme.com:8443", "github"],
  ["git.acme.com", null],
  ["notgithub.com", null],
  ["bitbucket.acme.com", null], // Bitbucket Server's paths are not Cloud's
]) {
  assert.equal(inferForgeKind(host), kind, host);
}

// The viewer's choice wins over the name, per host, whatever its case.
assert.equal(forgeKindOf("git.acme.com", {}), null);
assert.equal(forgeKindOf("Git.Acme.com", { "git.acme.com": "gitea" }), "gitea");
assert.equal(forgeKindOf("github.acme.com", { "github.acme.com": "gitlab" }), "gitlab", "a choice is a choice");

// Stored choices: anything that is not a host → known kind is dropped.
assert.deepEqual(
  parseForgeKinds('{"git.acme.com":"gitea","x.example":"svn","evil/..":"github","a.b":5}'),
  { "git.acme.com": "gitea" },
  "an unknown kind, a key that is no host, and a value that is no string are each dropped",
);
assert.deepEqual(parseForgeKinds("not json"), {});
assert.deepEqual(parseForgeKinds("[1]"), {});
assert.deepEqual(parseForgeKinds(null), {});

// ── The repository ───────────────────────────────────────────────────────────

const repo = forgeRepoOf("github.com/lucheeseng827/dagron");
assert.deepEqual(repo, { host: "github.com", path: ["lucheeseng827", "dagron"] });
assert.equal(repoUrl(repo), "https://github.com/lucheeseng827/dagron");
assert.deepEqual(forgeRepo("gitlab.com", "group/sub/project").path, ["group", "sub", "project"], "a GitLab subgroup");
assert.equal(repoUrl(forgeRepo("git.acme.com:3000", "team/app")), "https://git.acme.com:3000/team/app");
assert.equal(repoUrl(forgeRepo("git.acme.com:65535", "team/app")), "https://git.acme.com:65535/team/app", "the highest port there is");

for (const [host, path] of [
  ["github.com", "onlyname"],
  ["github.com", "owner/../etc"],
  ["github.com", "owner/./name"],
  ["github.com", "owner//name"],
  ["github.com", "owner/na me"],
  ["github.com", "owner/name?x=1"],
  ["github.com", "owner/name#frag"],
  ["user@github.com", "owner/name"],
  ["github.com/evil", "owner/name"],
  ["javascript:alert(1)", "owner/name"],
  ["", "owner/name"],
  [null, "owner/name"],
  ["github.com", null],
  ["-bad.com", "o/n"],
  ["github.com:", "o/n"],
  ["git.acme.com:70000", "o/n"], // a port the URL parser refuses: the link would throw where it renders
]) {
  assert.equal(forgeRepo(host, path), null, `${host} ${path}`);
}
assert.equal(forgeRepoOf("nohost"), null);

// ── Each kind's paths ────────────────────────────────────────────────────────

const base = "https://github.com/lucheeseng827/dagron";
assert.equal(pullUrl(repo, "github", 1691), `${base}/pull/1691`);
assert.equal(pullUrl(repo, "gitlab", 1691), `${base}/-/merge_requests/1691`);
assert.equal(pullUrl(repo, "gitea", 1691), `${base}/pulls/1691`);
assert.equal(pullUrl(repo, "bitbucket", 1691), `${base}/pull-requests/1691`);
for (const bad of [0, -1, 1.5, Number.NaN, 2 ** 60]) assert.equal(pullUrl(repo, "github", bad), null, String(bad));

assert.equal(branchUrl(repo, "github", "main"), `${base}/tree/main`);
assert.equal(branchUrl(repo, "github", "local-ci/docker"), `${base}/tree/local-ci/docker`, "a slash stays a path separator");
assert.equal(branchUrl(repo, "gitlab", "local-ci/docker"), `${base}/-/tree/local-ci/docker`);
assert.equal(branchUrl(repo, "gitea", "local-ci/docker"), `${base}/src/branch/local-ci/docker`);
assert.equal(branchUrl(repo, "bitbucket", "local-ci/docker"), `${base}/branch/local-ci/docker`);
assert.equal(branchUrl(repo, "github", "feat/a b#c?d%"), `${base}/tree/feat/a%20b%23c%3Fd%25`, "each part encoded");
for (const bad of ["..", "a/../b", "a//b", "/a", "a/", ""]) assert.equal(branchUrl(repo, "github", bad), null, bad);

assert.equal(tagUrl(repo, "github", "v1.2.0"), `${base}/tree/v1.2.0`);
assert.equal(tagUrl(repo, "gitlab", "v1.2.0"), `${base}/-/tags/v1.2.0`);
assert.equal(tagUrl(repo, "gitea", "v1.2.0"), `${base}/src/tag/v1.2.0`);

const sha = "30b92cd61e4b4708e725f29891d22b4c96af9f0a";
assert.equal(commitUrl(repo, "github", sha), `${base}/commit/${sha}`);
assert.equal(commitUrl(repo, "gitlab", sha), `${base}/-/commit/${sha}`);
assert.equal(commitUrl(repo, "bitbucket", sha), `${base}/commits/${sha}`);
assert.equal(commitUrl(repo, "github", sha.toUpperCase()), `${base}/commit/${sha}`);
for (const bad of ["zzzzzzz", "abc", `${sha}/../x`, "30b92cd 61e"]) assert.equal(commitUrl(repo, "github", bad), null, bad);

// A run's ref: its pull request first, then a branch or a tag, else nothing.
assert.equal(refUrl(repo, "github", "refs/pull/1691/head", 1691), `${base}/pull/1691`);
assert.equal(refUrl(repo, "github", "refs/heads/main", null), `${base}/tree/main`);
assert.equal(refUrl(repo, "github", "refs/tags/v1", null), `${base}/tree/v1`);
assert.equal(refUrl(repo, "github", "refs/pull/7/merge", null), null, "a pull ref with no number is not guessed at");
assert.equal(refUrl(repo, "github", "refs/notes/x", null), null);
assert.equal(refUrl(repo, "github", null, null), null);

// ── Where a link can go, whatever is recorded ────────────────────────────────

// Hostile and odd names, through every builder and every kind: a link that is
// made is https, on the record's host, under the record's repository.
const names = [
  "main", "a/b/c", "javascript:alert(1)", "//evil.example/x", "@evil.example", "x?y#z", "%2e%2e/x",
  "‮gnp.exe", "日本/ブランチ", "a\\b", "..%2f..%2f", "https://evil.example", "a\nb", " ",
];
let made = 0;
for (const kind of ["github", "gitlab", "gitea", "bitbucket"]) {
  for (const name of names) {
    for (const url of [branchUrl(repo, kind, name), tagUrl(repo, kind, name), refUrl(repo, kind, `refs/heads/${name}`, null)]) {
      if (url === null) continue;
      made++;
      const u = new URL(url);
      assert.equal(u.protocol, "https:", url);
      assert.equal(u.host, "github.com", url);
      assert.ok(u.pathname.startsWith("/lucheeseng827/dagron/"), url);
      assert.ok(!u.search && !u.hash, `no query or fragment from a name: ${url}`);
    }
  }
}
assert.ok(made > 30, "the hostile names were linked, safely, not merely refused");

console.log("check:forge ok");
