// A task's log followed live: the text the page shows, kept from two sources
// without a seam.
//
// The page reads the log whole first (`GET …/logs`), which also says the
// task's status and attempt. Then it opens the task's log stream from the
// start (`GET …/logs/stream?from=start`), which sends the same log again, a
// step at a time, and then each new piece as it is written. Until the stream
// has caught up with what was read, the page keeps showing what was read, so
// the text never shrinks back while the stream catches up; from then on it
// shows the stream's. Both are the same writing of the same log, so the
// stream's text is the read text and then more; where it is not (the two
// part ways), the stream's is shown at once, as the one that is current.
//
// A `start` event that says another attempt began, or that the log was
// written again from its start, ends what was shown: the new writing is read
// from nothing.

/// The two texts, and which the page shows.
export interface FollowState {
  /// What the whole read gave, until the stream has passed it.
  read: string;
  /// What the stream has sent of this writing.
  streamed: string;
  /// The attempt the read was of, where it said: a stream that starts on
  /// another one is not the read's writing, even as an `open`.
  attempt?: number;
}

/// One event of the task's log stream, as the page uses it.
export type FollowEvent =
  | { kind: "start"; why?: string; attempt?: number }
  | { kind: "log"; text: string };

/// Where a follow begins: the read text, and nothing streamed yet.
export function startFollow(read: string, attempt?: number): FollowState {
  return { read, streamed: "", attempt };
}

/// The state after one event.
export function follow(state: FollowState, ev: FollowEvent): FollowState {
  if (ev.kind === "start") {
    // `open` is the writing the read was of; another attempt, or the log
    // written again, is a writing the read was not of.
    const other =
      ev.why === "attempt" ||
      ev.why === "rewritten" ||
      (ev.attempt != null && state.attempt != null && ev.attempt !== state.attempt);
    return other ? { read: "", streamed: "", attempt: ev.attempt ?? state.attempt } : state;
  }
  const streamed = state.streamed + ev.text;
  // Caught up, or parted from the read: the read is not needed again. While
  // `read` is kept, the stream so far is a part of its start, so only the new
  // piece is compared: a whole log replayed costs its length once, not once
  // for each piece.
  const read =
    state.read && streamed.length < state.read.length && state.read.startsWith(ev.text, state.streamed.length)
      ? state.read
      : "";
  return { ...state, read, streamed };
}

/// The text to show: the read while the stream is still a part of its start,
/// the stream's from when it has caught up or parted from it.
export function shown(state: FollowState): string {
  // `follow` keeps `read` only while the stream is a part of its start.
  return state.read || state.streamed;
}
