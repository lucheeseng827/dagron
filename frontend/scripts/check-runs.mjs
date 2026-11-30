#!/usr/bin/env node
// Hold the Runs list's order and its time column to what the page promises.
//
//     npm run check:runs
//
// The list is paged, so its order is the API's (`GET /api/runs?order=`), not
// a sort of the rows on screen: the order must be what is sent, and what the
// URL keeps for a refresh or a link. The Started header says the order it is
// in (`aria-sort`, an arrow) and flips it. The time column is relative or
// absolute as the viewer chose, kept in this browser, with the other form in
// the tooltip either way.
//
// Its reads: a change of filter, order or page supersedes the read in flight
// and drops its answer, while live refreshes wait for it rather than race it,
// so a burst of events against a slow API still shows each answer.
//
// No test framework, matching the other check scripts.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { readRunOrder, withRunOrder, toggleRunOrder, startedHeader, DEFAULT_RUN_ORDER } = await import(
  "@/lib/run-order"
);
const { listRuns } = await import("@/lib/dagron-api");
const { clockTime, timeCell, absTime, timeAgo } = await import("@/lib/time");

// ── The order, as the URL keeps it ───────────────────────────────────────────

assert.equal(DEFAULT_RUN_ORDER, "started_desc");
assert.equal(readRunOrder(""), "started_desc", "no order: newest first");
assert.equal(readRunOrder("?order=started_asc&status=failed"), "started_asc");
assert.equal(readRunOrder(new URLSearchParams("order=started_desc")), "started_desc");
assert.equal(readRunOrder("?order=duration_desc"), "started_desc", "an order not known reads as the default");
assert.equal(readRunOrder("?order=started_asc;drop"), "started_desc");

// Written beside the filters, and left out for the default.
const asc = withRunOrder("http://127.0.0.1:8080/runs/?status=failed&name=etl", "started_asc");
assert.equal(asc, "http://127.0.0.1:8080/runs/?status=failed&name=etl&order=started_asc");
assert.equal(readRunOrder(new URL(asc).search), "started_asc", "a refresh reads back what was written");
assert.equal(withRunOrder(asc, "started_desc"), "http://127.0.0.1:8080/runs/?status=failed&name=etl");
assert.equal(withRunOrder("http://127.0.0.1:8080/runs/", "started_desc"), "http://127.0.0.1:8080/runs/");
assert.equal(
  withRunOrder("http://127.0.0.1:8080/runs/?order=started_asc#top", "started_asc"),
  "http://127.0.0.1:8080/runs/?order=started_asc#top",
  "written once, and the fragment kept",
);

// ── The Started header ───────────────────────────────────────────────────────

assert.equal(toggleRunOrder("started_desc"), "started_asc");
assert.equal(toggleRunOrder("started_asc"), "started_desc");
assert.equal(toggleRunOrder(toggleRunOrder("started_desc")), "started_desc", "two clicks: back where it was");
assert.deepEqual(startedHeader("started_desc"), {
  ariaSort: "descending",
  arrow: "↓",
  next: "Sort oldest first",
});
assert.deepEqual(startedHeader("started_asc"), {
  ariaSort: "ascending",
  arrow: "↑",
  next: "Sort newest first",
});

// ── The order, as sent ───────────────────────────────────────────────────────

const asked = [];
globalThis.fetch = async (url) => {
  asked.push(String(url));
  return new Response("[]", { status: 200, headers: { "content-type": "application/json" } });
};
await listRuns({ status: "failed", limit: 51, offset: 50, order: "started_asc" });
await listRuns({ limit: 51, offset: 0, order: "started_desc" });
await listRuns({ limit: 51, offset: 0 });
const sent = asked.map((u) => new URL(u, "http://x").searchParams);
assert.equal(sent[0].get("order"), "started_asc", asked[0]);
assert.equal(sent[0].get("offset"), "50", "oldest first pages by offset");
assert.equal(sent[0].get("status"), "failed", "with the filters");
assert.equal(sent[1].get("order"), "started_desc", asked[1]);
assert.equal(sent[2].has("order"), false, "none given: none sent, and the API's default holds");

// ── Reads: the newest question answered, a live burst never starved ──────────

const { makeLatestRead } = await import("@/lib/latest-read");
const tick = () => new Promise((r) => setTimeout(r, 0));

{
  // A slow API: each read lands only when the test says so.
  const reads = makeLatestRead();
  const pending = [];
  let open = 0;
  let most = 0;
  const shown = [];
  const ask = (key, label) =>
    reads.request({
      key,
      fetch: () => {
        open++;
        most = Math.max(most, open);
        return new Promise((resolve) => pending.push({ label, resolve }));
      },
      apply: (v) => shown.push(v),
      fail: (e) => assert.fail(String(e)),
    });
  // The one read in flight is always the last one started.
  const landLatest = async () => {
    open--;
    const p = pending[pending.length - 1];
    p.resolve(p.label);
    await tick();
  };

  // The first read, then a burst of live refreshes of the same list while it
  // is in flight: none starts beside it.
  ask("page1", "first");
  for (let i = 0; i < 10; i++) ask("page1", `live-${i}`);
  assert.equal(pending.length, 1, "a burst waits for the read in flight");
  await landLatest();
  assert.deepEqual(shown, ["first"], "the slow read's answer is shown, not dropped for a newer one");
  assert.equal(pending.length, 2, "and the burst is one follow-up read");
  assert.equal(pending[1].label, "live-9", "asked with the latest closure");
  // Events keep coming faster than the API answers, round after round:
  // every round shows an answer, and never two reads at once.
  for (let round = 0; round < 5; round++) {
    for (let i = 0; i < 3; i++) ask("page1", `r${round}-${i}`);
    await landLatest();
  }
  await landLatest(); // the last round's follow-up
  assert.equal(most, 1, "live refreshes never overlap");
  assert.deepEqual(shown, ["first", "live-9", "r0-2", "r1-2", "r2-2", "r3-2", "r4-2"]);
  assert.equal(pending.length, 7, "and nothing left queued");
}

{
  // A filter change mid-flight: the newer read starts at once, and the older
  // one's answer, landing after it, is dropped.
  const reads = makeLatestRead();
  const pending = [];
  const shown = [];
  const ask = (key) =>
    reads.request({
      key,
      fetch: () => new Promise((resolve) => pending.push({ key, resolve })),
      apply: (v) => shown.push(v),
      fail: () => {},
    });
  ask("status=all");
  ask("status=all"); // a live refresh: queued behind it
  ask("status=failed"); // the operator picks a filter
  assert.equal(pending.length, 2, "a change starts at once");
  pending[1].resolve("failed rows");
  await tick();
  pending[0].resolve("all rows");
  await tick();
  assert.deepEqual(shown, ["failed rows"], "the stale answer never lands over the newer one");
  assert.equal(pending.length, 2, "and the refresh queued for the old filter never runs");

  // A read that throws is a failed read, and does not hold the list.
  const failed = [];
  const r2 = makeLatestRead();
  r2.request({
    key: "k",
    fetch: () => {
      throw new Error("boom");
    },
    apply: () => {},
    fail: (e) => failed.push(e.message),
  });
  await tick();
  let ran = false;
  r2.request({ key: "k", fetch: async () => "ok", apply: () => (ran = true), fail: () => {} });
  await tick();
  assert.deepEqual(failed, ["boom"]);
  assert.ok(ran, "the next read still runs");
}

{
  // A read that never answers: at the deadline (short here, 30s on the page)
  // it is aborted and failed, and the refresh queued behind it runs.
  const { READ_DEADLINE_MS } = await import("@/lib/latest-read");
  assert.equal(READ_DEADLINE_MS, 30_000);
  const reads = makeLatestRead(20);
  const signals = [];
  const failed = [];
  const shown = [];
  reads.request({
    key: "k",
    fetch: (signal) => {
      signals.push(signal);
      return new Promise(() => {}); // never settles, and ignores its signal
    },
    apply: (v) => shown.push(v),
    fail: (e) => failed.push(e.message),
  });
  let started = 0;
  for (let i = 0; i < 3; i++)
    reads.request({
      key: "k",
      fetch: async () => {
        started++;
        return `refresh-${i}`;
      },
      apply: (v) => shown.push(v),
      fail: (e) => failed.push(e.message),
    });
  await tick();
  assert.equal(started, 0, "the refreshes wait for the hung read");
  await new Promise((r) => setTimeout(r, 60));
  assert.ok(signals[0].aborted, "the hung request is aborted, not left running");
  assert.equal(failed.length, 1);
  assert.match(failed[0], /^the list did not answer within/, "a timed-out read is a failed read");
  assert.equal(started, 1, "then the queued refresh runs, once");
  assert.deepEqual(shown, ["refresh-2"], "and the list shows its answer");
}

{
  // A change of key aborts the read it supersedes.
  const reads = makeLatestRead(10_000);
  const signals = [];
  const shown = [];
  let resolveB;
  reads.request({
    key: "status=all",
    fetch: (signal) => {
      signals.push(signal);
      return new Promise(() => {});
    },
    apply: (v) => shown.push(v),
    fail: () => {},
  });
  reads.request({
    key: "status=failed",
    fetch: (signal) => {
      signals.push(signal);
      return new Promise((r) => (resolveB = r));
    },
    apply: (v) => shown.push(v),
    fail: () => {},
  });
  assert.ok(signals[0].aborted, "the superseded request is aborted");
  assert.ok(!signals[1].aborted);
  resolveB("failed rows");
  await tick();
  assert.deepEqual(shown, ["failed rows"]);
}

// ── The time column ──────────────────────────────────────────────────────────

const now = new Date(2026, 9, 31, 12, 0, 0);
const at = new Date(2026, 9, 30, 23, 19, 54);
assert.equal(clockTime(at.toISOString(), now), "30 Oct 23:19:54", "this year's: no year");
assert.equal(clockTime(new Date(2025, 0, 2, 3, 4, 5).toISOString(), now), "2 Jan 2025 03:04:05", "another year's: its year");
assert.equal(clockTime("not a time", now), "not a time");

const iso = new Date(Date.now() - 2 * 3600 * 1000 - 60 * 1000).toISOString();
const rel = timeCell(iso, false);
assert.equal(rel.text, "2h ago");
assert.equal(rel.title, absTime(iso), "relative: the absolute time in the tooltip");
const abs = timeCell(iso, true);
assert.equal(abs.text, clockTime(iso));
assert.equal(abs.title, `${timeAgo(iso)} · ${absTime(iso)}`, "absolute: the relative time in the tooltip, then the full one");
assert.match(abs.title, /^2h ago · .+ \(local\) · .+Z UTC$/);

// ── The time format, kept per viewer ─────────────────────────────────────────

globalThis.window = new EventTarget();
let events = 0;
window.addEventListener("dagron:shell-prefs", () => events++);
const store = new Map();
let refuse = false;
globalThis.localStorage = {
  getItem: (k) => (store.has(k) ? store.get(k) : null),
  setItem: (k, v) => {
    if (refuse) throw new Error("QuotaExceededError");
    store.set(k, v);
  },
};
const { readAbsoluteTimes, writeAbsoluteTimes } = await import("@/lib/shell-prefs");
assert.equal(readAbsoluteTimes(), false, "relative by default");
writeAbsoluteTimes(true);
assert.equal(store.get("dagron.absoluteTimes"), "on");
assert.equal(readAbsoluteTimes(), true);
assert.equal(events, 1, "mounted lists hear the change");
writeAbsoluteTimes(false);
assert.equal(readAbsoluteTimes(), false);

// A store that refuses the write still leaves the choice in force for the tab.
refuse = true;
writeAbsoluteTimes(true);
assert.equal(readAbsoluteTimes(), true, "a refused write: the choice still reads");
refuse = false;

// A store that cannot be read at all: the default, not a throw.
globalThis.localStorage = {
  getItem: () => {
    throw new Error("SecurityError");
  },
  setItem: () => {
    throw new Error("SecurityError");
  },
};
writeAbsoluteTimes(false);
assert.equal(readAbsoluteTimes(), false);

console.log("check:runs ok");
