#!/usr/bin/env node
// Hold the live log follow (`src/lib/log-follow.ts`) to its one promise: the
// full log page shows the read text, then the stream's, with no seam.
//
//     npm run check:log-follow
//
// The read and the stream are the same writing of the same log, so the text
// shown must never shrink while the stream catches up, must be exactly the
// stream's once it has, and must start again from nothing when the stream
// says another attempt began or the log was written again.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { follow, shown, startFollow } = await import("@/lib/log-follow");
let checks = 0;

// 1. Catching up: the read text stays until the stream has passed it.
const log = "step 1\nstep 2\nstep 3\n";
let s = startFollow(log);
assert.equal(shown(s), log);
for (const piece of ["step 1\n", "step 2\n"]) {
  s = follow(s, { kind: "log", text: piece });
  assert.equal(shown(s), log, "the shown text never shrinks while the stream catches up");
  checks++;
}
s = follow(s, { kind: "log", text: "step 3\n" });
assert.equal(shown(s), log, "caught up: the same text");
s = follow(s, { kind: "log", text: "step 4\n" });
assert.equal(shown(s), log + "step 4\n", "then each new piece as it is written");
checks += 3;

// 2. The stream's opening `start` is of the writing the read was of.
s = follow(startFollow(log), { kind: "start", why: "open" });
assert.equal(shown(s), log);
checks++;

// 3. Another attempt, or the log written again, starts from nothing.
for (const why of ["attempt", "rewritten"]) {
  let t = follow(startFollow(log), { kind: "log", text: log });
  t = follow(t, { kind: "start", why });
  assert.equal(shown(t), "", `${why}: what was shown is of another writing`);
  t = follow(t, { kind: "log", text: "again\n" });
  assert.equal(shown(t), "again\n");
  checks += 2;
}

// 3b. A stream whose opening `start` names another attempt than the read's
// is of another writing, though it says `open`; the same attempt is not.
s = follow(startFollow(log, 1), { kind: "start", why: "open", attempt: 2 });
assert.equal(shown(s), "", "open on another attempt: the read is not of it");
s = follow(startFollow(log, 2), { kind: "start", why: "open", attempt: 2 });
assert.equal(shown(s), log, "open on the read's attempt: kept");
checks += 2;

// 4. A stream that parts from the read is shown at once, not held back
// until it is longer.
s = follow(startFollow("step 1\nstep 2\nstep 3\n"), { kind: "log", text: "step 1\nother\n" });
assert.equal(shown(s), "step 1\nother\n");
assert.equal(s.read, "", "the read is let go once the stream has parted from it");
checks += 2;

// 5. A task that had printed nothing when it was read.
s = follow(startFollow(""), { kind: "log", text: "first\n" });
assert.equal(shown(s), "first\n");
checks++;

console.log(`check:log-follow — ${checks} checks passed`);
