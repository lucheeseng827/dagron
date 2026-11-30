// One list's reads, so that the newest question is the one answered.
//
// A read is asked with a key: what it asks for (the filters, the order, the
// page). A read for a new key starts at once, the read it supersedes is
// aborted, and its answer, should one land anyway, is dropped, so an answer
// for older filters never covers a newer one's. A read for the key already in
// flight (a live refresh during a burst of events, a manual refresh) does not
// start a second read beside it: it waits, as at most one follow-up, until the
// read in flight has landed and been shown. So a list whose read takes longer
// than the events' cadence still shows each answer, rather than dropping every
// one for a newer read that is always already on its way.
//
// Each read has a deadline. A read that has not landed by then is aborted and
// counts as failed, so one request that never answers cannot hold every
// refresh after it.

export interface Read<T> {
  key: string;
  /// Given the signal that aborts it, at the deadline or when superseded.
  fetch: (signal: AbortSignal) => Promise<T>;
  apply: (value: T) => void;
  fail: (err: unknown) => void;
}

export interface LatestRead {
  request<T>(read: Read<T>): void;
}

/// How long a list read may take before it is given up on.
export const READ_DEADLINE_MS = 30_000;

export function makeLatestRead(deadlineMs: number = READ_DEADLINE_MS): LatestRead {
  let latest = 0; // the id of the newest read started
  let latestKey: string | null = null;
  let inFlight = false; // the newest read has not landed
  let abortLatest: (() => void) | null = null;
  let queued: (() => void) | null = null; // the one follow-up, started when the read in flight lands

  const start = <T>(read: Read<T>) => {
    abortLatest?.(); // the read superseded, if still going, is abandoned
    const id = ++latest;
    latestKey = read.key;
    inFlight = true;
    const ctrl = new AbortController();
    abortLatest = () => ctrl.abort();
    const timer = setTimeout(
      () => ctrl.abort(new Error(`the list did not answer within ${Math.round(deadlineMs / 1000)}s`)),
      deadlineMs,
    );
    // An abort, at the deadline or by a newer read, settles the read even where
    // a fetch does not heed its signal.
    const aborted = new Promise<never>((_, reject) =>
      ctrl.signal.addEventListener("abort", () => reject(ctrl.signal.reason), { once: true }),
    );
    const settle = () => {
      clearTimeout(timer);
      if (id !== latest) return; // superseded: a newer read owns the list
      inFlight = false;
      abortLatest = null;
      if (queued) {
        const next = queued;
        queued = null;
        next();
      }
    };
    // Started now, and a throw read as a failed read rather than one that
    // never lands (which would hold every refresh after it).
    Promise.race([new Promise<T>((resolve) => resolve(read.fetch(ctrl.signal))), aborted])
      .then(
        (v) => id === latest && read.apply(v),
        (e) => id === latest && read.fail(e),
      )
      .finally(settle);
  };

  return {
    request(read) {
      if (inFlight && read.key === latestKey) {
        queued = () => start(read); // the latest closure replaces an earlier one
        return;
      }
      queued = null;
      start(read);
    },
  };
}
