"use client";

// Whether the example gallery opens by itself on a new workflow. A per-browser
// convenience, kept the way src/lib/forge-prefs.ts keeps its choice: one
// localStorage key, and in memory when storage refuses the write.
//
// Unset, the gallery opens by itself only while the workspace has no saved
// workflows: a first-time user meets the examples, a team that has built some
// gets the editor. Ticking or unticking "Show examples when I start a new
// workflow" in the gallery overrides that, either way, for this browser.

const KEY = "dagron.galleryAutoOpen";

/// The last value written when the store refused it (private mode, quota).
let volatile: "on" | "off" | null = null;

/// The choice made here, or null when none has been.
export function galleryAutoOpenChoice(): boolean | null {
  let v: string | null = volatile;
  if (v === null) {
    try {
      v = localStorage.getItem(KEY);
    } catch {
      v = null;
    }
  }
  return v === "on" ? true : v === "off" ? false : null;
}

export function setGalleryAutoOpen(on: boolean): void {
  const v = on ? "on" : "off";
  try {
    localStorage.setItem(KEY, v);
    volatile = null;
  } catch {
    volatile = v;
  }
}

/// Whether to open it by itself now: the choice made here, else whether the
/// workspace has no saved workflows yet.
export function shouldAutoOpenGallery(savedWorkflows: number): boolean {
  return galleryAutoOpenChoice() ?? savedWorkflows === 0;
}
