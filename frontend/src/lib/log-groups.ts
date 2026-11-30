/// A GitHub workflow's `::group::` lines, read the one way for every view of
/// a log that folds them: a `::group::TITLE` line is the header of the lines
/// up to its `::endgroup::`, which fold under it, folded until opened, as
/// GitHub folds them.
///
/// Nothing here touches the DOM, so `npm run check:ci` holds it.

export const GROUP = "::group::";
export const ENDGROUP = "::endgroup::";

/// One line's place among the groups.
export interface GroupMark {
  /// Set on a group's header: its title, how many lines it holds, and where
  /// the title starts in the line's text (after any indent and the command).
  header?: { title: string; size: number; at: number };
  /// The index of the header of the group the line is in, where it is in one.
  within?: number;
  /// An `::endgroup::` line, which is not drawn.
  end?: boolean;
}

/// Each line's place among the groups of `texts`, a mark to a line. `owner`
/// says whose each line is, where the lines of several come in turn (a run's
/// tasks, merged): each one's groups are its own. A group ends at its
/// `::endgroup::`, or at its owner's next `::group::`: GitHub's do not nest.
export function groupMarks(texts: readonly string[], owner?: (i: number) => string): GroupMark[] {
  const marks: GroupMark[] = [];
  const open = new Map<string, number>();
  for (let i = 0; i < texts.length; i++) {
    const raw = texts[i];
    const text = raw.trimStart();
    const who = owner ? owner(i) : "";
    const header = open.get(who);
    if (text.startsWith(GROUP)) {
      const at = raw.length - text.length + GROUP.length;
      marks.push({ header: { title: raw.slice(at), size: 0, at } });
      open.set(who, i);
    } else if (text.startsWith(ENDGROUP)) {
      marks.push({ end: true });
      open.delete(who);
    } else if (header != null) {
      marks[header].header!.size += 1;
      marks.push({ within: header });
    } else {
      marks.push({});
    }
  }
  return marks;
}

/// Whether any line of `marks` is a group's header: whether there is
/// anything to fold.
export function hasGroups(marks: readonly GroupMark[]): boolean {
  return marks.some((m) => m.header != null);
}

/// The lines drawn, by index: every line but an `::endgroup::`, and but a
/// line of a group `isOpen` says is folded.
export function shownLines(marks: readonly GroupMark[], isOpen: (header: number) => boolean): number[] {
  const shown: number[] = [];
  for (let i = 0; i < marks.length; i++) {
    const m = marks[i];
    if (m.end || (m.within != null && !isOpen(m.within))) continue;
    shown.push(i);
  }
  return shown;
}

/// Where line `i` is drawn once the group it is in is open: itself, or for
/// an `::endgroup::`, which is not drawn, the line before it.
export function drawnAt(marks: readonly GroupMark[], i: number): number {
  let at = i;
  while (at > 0 && marks[at]?.end) at -= 1;
  return at;
}

/// The header of the group line `i` is drawn in, or -1: what to open for it
/// to be seen.
export function groupOf(marks: readonly GroupMark[], i: number): number {
  return marks[drawnAt(marks, i)]?.within ?? -1;
}
