"""Compare dagron-step-tf's edges with OpenTofu's own dependency graph.

    python oracle.py graph.dot tfgraph.json

`tofu graph` draws every node: resources, variables, locals, outputs, module
expand/close nodes, providers. An edge "A" -> "B" means A depends on B. For each
resource the plan changes, the oracle walks its dependencies through everything
that is not a resource (and through resources the plan leaves alone, as the
graph contracts them), stops at providers, and records the changed resources it
reaches. That is the edge set dagron-step-tf should draw.
"""
import json
import re
import sys
from collections import defaultdict

NODE = re.compile(r'"\[root\] (.+?)"')
EDGE = re.compile(r'"\[root\] (.+?)" -> "\[root\] (.+?)"')
NOT_RESOURCE = ("var.", "local.", "output.", "provider", "module.", "root")


def resource_addr(node):
    """The node's resource address without `(expand)`, or None if it is no resource."""
    m = re.fullmatch(r"(.+?) \(expand\)", node)
    if not m:
        return None
    addr = m.group(1)
    # Strip the module path, then what is left must be type.name or data.type.name.
    tail = re.sub(r"^(module\.[^.]+\.)+", "", addr)
    if tail.startswith(NOT_RESOURCE) or "[" in tail:
        return None
    parts = tail.split(".")
    if len(parts) == 2 or (len(parts) == 3 and parts[0] == "data"):
        return addr
    return None


def load_dot(path):
    deps = defaultdict(set)
    for line in open(path, encoding="utf-8"):
        m = EDGE.search(line)
        if m:
            deps[m.group(1)].add(m.group(2))
    return deps


def oracle_edges(deps, changed):
    by_addr = {}
    for node in set(deps) | {d for ds in deps.values() for d in ds}:
        a = resource_addr(node)
        if a:
            by_addr[a] = node
    edges = set()
    for target in changed:
        start = by_addr.get(target)
        if start is None:
            continue  # an orphan (in state, not in config): no edges either way
        seen, stack = {start}, list(deps[start])
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            if n.startswith("provider"):
                continue
            a = resource_addr(n)
            if a is not None and a != target:
                if a in changed:
                    edges.add((a, target))
                    continue
            stack.extend(deps[n])
    return edges


def reduce(edges):
    """Drop an edge another path implies, as `terraform graph` draws."""
    succ = defaultdict(set)
    for a, b in edges:
        succ[a].add(b)
    def reach(a, b, skip):
        stack, seen = [n for n in succ[a] if (a, n) != skip], set()
        while stack:
            n = stack.pop()
            if n == b:
                return True
            if n not in seen:
                seen.add(n)
                stack.extend(succ[n])
        return False
    return {e for e in edges if not reach(e[0], e[1], e)}


def main():
    dot, graph = sys.argv[1], json.load(open(sys.argv[2], encoding="utf-8"))
    changed = {n["id"] for n in graph["nodes"]}
    ours = {(e["source"], e["target"]) for e in graph["edges"]}
    truth = reduce(oracle_edges(load_dot(dot), changed))
    hit = ours & truth
    precision = len(hit) / len(ours) if ours else 1.0
    recall = len(hit) / len(truth) if truth else 1.0
    print(f"nodes {len(changed)}  edges: ours {len(ours)}, tofu {len(truth)}, both {len(hit)}"
          f"  precision {precision:.0%}  recall {recall:.0%}")
    for e in sorted(truth - ours):
        print("  MISSING  ", e[0], "->", e[1])
    for e in sorted(ours - truth):
        print("  EXTRA    ", e[0], "->", e[1])
    return 0 if ours == truth else 1


if __name__ == "__main__":
    sys.exit(main())
