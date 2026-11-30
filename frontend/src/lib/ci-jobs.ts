/// A run's tasks as jobs: each job a row, and a job that ran as several
/// instances (a matrix, a fan-out) a row of them.
///
/// The engine names an instance `<job>.<label>`: a matrix's row by its
/// values (`test.linux-18`), a fan-out's by its item or its index
/// (`shard.0`). Nothing else on a task says which job it is an instance of,
/// so the name is what is read. A name is taken for an instance where
/// another task shares what stands before its last `.`: one task alone with
/// a `.` in its name is a job of that name.

export interface JobTask {
  id: string;
  name: string;
  status: string;
}

export interface JobCell extends JobTask {
  /// What tells the instance from its job's others: its matrix row, its
  /// item, its index. Empty for a job that is one task.
  label: string;
  /// Where the label is an index, the values of the item it was made from
  /// (`withValues`), which say more.
  values?: string;
  /// That item, whole.
  item?: unknown;
}

export interface JobRow {
  /// The job's name: what stands before an instance's label.
  job: string;
  /// The task that bears the job's own name, where there is one beside its
  /// instances: the one that waits for them all.
  head: JobTask | null;
  cells: JobCell[];
}

function split(name: string): [string, string] | null {
  const at = name.lastIndexOf(".");
  return at <= 0 || at === name.length - 1 ? null : [name.slice(0, at), name.slice(at + 1)];
}

/// The jobs of `tasks`, in the order their first task is in.
export function jobRows(tasks: JobTask[]): JobRow[] {
  // How many tasks share each prefix: two or more are instances of it.
  const shared = new Map<string, number>();
  for (const task of tasks) {
    const parts = split(task.name);
    if (parts) shared.set(parts[0], (shared.get(parts[0]) ?? 0) + 1);
  }
  const instancesOf = (name: string): string | null => {
    const parts = split(name);
    return parts && (shared.get(parts[0]) ?? 0) >= 2 ? parts[0] : null;
  };
  const rows: JobRow[] = [];
  const byJob = new Map<string, JobRow>();
  const row = (job: string): JobRow => {
    let found = byJob.get(job);
    if (!found) {
      found = { job, head: null, cells: [] };
      byJob.set(job, found);
      rows.push(found);
    }
    return found;
  };
  for (const task of tasks) {
    const job = instancesOf(task.name);
    if (job != null) {
      row(job).cells.push({ ...task, label: task.name.slice(job.length + 1) });
    } else if ((shared.get(task.name) ?? 0) >= 2) {
      // The task that bears the name its instances share.
      row(task.name).head = task;
    } else {
      row(task.name).cells.push({ ...task, label: "" });
    }
  }
  // A fan-out's instances by their index, which is the order its items are
  // in, whatever order the tasks came in: `2` after `1`, and `10` after `9`.
  for (const r of rows) {
    if (r.cells.length > 1 && r.cells.every((c) => INDEX.test(c.label))) {
      r.cells.sort((a, b) => Number(a.label) - Number(b.label));
    }
  }
  return rows;
}

const INDEX = /^(0|[1-9][0-9]{0,8})$/;

/// The items each fanned-out task of a run's spec was made from, by the
/// task's name: its `with_items` list, where the spec writes it out. An
/// instance named by its index is the item at that index. A task with an
/// `instance_key` names its instances by their values already.
export function fanOutItems(spec: unknown): Map<string, unknown[]> {
  const items = new Map<string, unknown[]>();
  const tasks = spec != null && typeof spec === "object" ? (spec as Record<string, unknown>).tasks : null;
  if (!Array.isArray(tasks)) return items;
  for (const t of tasks) {
    if (t == null || typeof t !== "object") continue;
    const task = t as Record<string, unknown>;
    if (typeof task.name !== "string" || task.instance_key != null || !Array.isArray(task.with_items)) continue;
    items.set(task.name, task.with_items);
  }
  return items;
}

/// An item as a label: a value as it is, a map's values in its order, a
/// list's in its. Short, for a sidebar: the whole item is the title's.
export function itemLabel(item: unknown): string {
  const one = (v: unknown): string =>
    v == null ? "null" : typeof v === "object" ? JSON.stringify(v) : String(v);
  if (Array.isArray(item)) return item.map(one).join(", ");
  if (item != null && typeof item === "object") return Object.values(item).map(one).join(", ");
  return one(item);
}

/// `rows` with each instance named by its index given its item's values,
/// where `items` has them.
export function withValues(rows: JobRow[], items: Map<string, unknown[]>): JobRow[] {
  if (items.size === 0) return rows;
  return rows.map((r) => {
    const list = items.get(r.job);
    if (!list) return oneOf(r, items);
    return {
      ...r,
      cells: r.cells.map((c) =>
        INDEX.test(c.label) && Number(c.label) < list.length ? { ...c, values: itemLabel(list[Number(c.label)]), item: list[Number(c.label)] } : c,
      ),
    };
  });
}

/// A row that is one task named `<job>.<index>`, where the spec fans
/// `<job>` out over that many items: the one instance of a fan-out of one,
/// which `jobRows` cannot tell from a job of that name, since no other task
/// shares its `<job>`. Read by the spec, not by the name alone: a task the
/// spec declares by that whole name is no instance (`items` has it as a
/// fanned task only where it fans out itself).
function oneOf(r: JobRow, items: Map<string, unknown[]>): JobRow {
  if (r.head || r.cells.length !== 1 || r.cells[0].label !== "") return r;
  const at = r.job.lastIndexOf(".");
  if (at <= 0) return r;
  const job = r.job.slice(0, at);
  const label = r.job.slice(at + 1);
  const list = items.get(job);
  if (!list || !INDEX.test(label) || Number(label) >= list.length || items.has(r.job)) return r;
  const item = list[Number(label)];
  return { job, head: null, cells: [{ ...r.cells[0], label, values: itemLabel(item), item }] };
}

/// Whether any job of `rows` ran as more than one instance: whether a grid
/// says more than the graph does.
export function hasInstances(rows: JobRow[]): boolean {
  return rows.some((r) => r.cells.length > 1);
}

/// How a job reads as a whole, from its instances: what is worst of them.
export function jobStatus(row: JobRow): string {
  const order = ["failed", "cancelled", "running", "awaiting_approval", "ready", "pending", "skipped", "succeeded"];
  const statuses = row.cells.map((c) => c.status);
  if (row.head && statuses.length === 0) return row.head.status;
  for (const status of order) if (statuses.includes(status)) return status;
  return row.head?.status ?? statuses[0] ?? "pending";
}

/// The tasks of `rows` in the order a list of them reads: each job's own task
/// where it has one, then its instances. What "the next job" is.
export function jobOrder(rows: JobRow[]): string[] {
  return rows.flatMap((r) => [...(r.head ? [r.head.id] : []), ...r.cells.map((c) => c.id)]);
}

/// The job to open when none is asked for: the first that failed, else the
/// first still running, else the first. What a reader opening a run's logs
/// came for is the one that did not go right — and of a job with instances,
/// the instance that failed, not the task that waited for it.
export function firstJob(rows: JobRow[], statuses: Map<string, string>): string | null {
  const order = jobOrder(rows);
  const cells = rows.flatMap((r) => r.cells.map((c) => c.id));
  for (const want of ["failed", "running"]) {
    const hit = cells.find((id) => statuses.get(id) === want) ?? order.find((id) => statuses.get(id) === want);
    if (hit) return hit;
  }
  return order[0] ?? null;
}
