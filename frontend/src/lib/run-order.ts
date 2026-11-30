// The order the Runs list is read in, as `GET /api/runs?order=` names it.
//
// Sorted on the server, not in the page: the list is paged, so "oldest first"
// has to mean the oldest runs there are, not the oldest of the fifty on screen.
// The order is kept in the page's URL (`?order=`), beside the filters it seeds
// from, so a refresh or a pasted link opens the list the way it was read.

export const RUN_ORDERS = ["started_desc", "started_asc"] as const;
export type RunOrder = (typeof RUN_ORDERS)[number];
export const DEFAULT_RUN_ORDER: RunOrder = "started_desc";

/// The order a query string names, or the default for none or one not known.
export function readRunOrder(search: string | URLSearchParams): RunOrder {
  const qs = typeof search === "string" ? new URLSearchParams(search) : search;
  const o = qs.get("order");
  return o && (RUN_ORDERS as readonly string[]).includes(o) ? (o as RunOrder) : DEFAULT_RUN_ORDER;
}

/// `href` with `order` in its query: the default is left out, so the plain
/// `/runs` link stays the newest-first list it always was.
export function withRunOrder(href: string, order: RunOrder): string {
  const url = new URL(href);
  if (order === DEFAULT_RUN_ORDER) url.searchParams.delete("order");
  else url.searchParams.set("order", order);
  return url.toString();
}

/// What a click on the Started header turns the order into.
export function toggleRunOrder(order: RunOrder): RunOrder {
  return order === "started_desc" ? "started_asc" : "started_desc";
}

/// The Started header's `aria-sort`, arrow, and what a click on it will do.
export function startedHeader(order: RunOrder): {
  ariaSort: "descending" | "ascending";
  arrow: string;
  next: string;
} {
  return order === "started_desc"
    ? { ariaSort: "descending", arrow: "↓", next: "Sort oldest first" }
    : { ariaSort: "ascending", arrow: "↑", next: "Sort newest first" };
}
