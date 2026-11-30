# dagron-step-tf — a Terraform/OpenTofu plan as a graph

A saved plan's `show -json` in, the graph of what it changes out. The console
draws that graph on the **Approvals** page, so whoever approves an apply sees
what will be created, changed, replaced, deleted and imported, and what waits
on what, before deciding. It is also drawn in run detail when you open the
task that wrote it.

```sh
terraform show -json tfplan | dagron-step-tf graph > tfgraph.json
# or: tofu show -json tfplan | dagron-step-tf graph > tfgraph.json
```

It runs nothing itself. Terraform or OpenTofu, the providers and the
credentials are your task's; this reads one JSON document and writes another.

Each resource also carries its change attribute by attribute, as `plan`
prints it (`~ engine = "postgres16" -> "postgres17"`), with what the plan marks
sensitive masked, and anything named like a secret masked as well; see
[Values, and what is masked](#values-and-what-is-masked). `--no-values` leaves
the values out.

## In a workflow

```yaml
  - name: plan
    command:
      - sh
      - -c
      - |
        exec 2>&1
        set -e
        A="$DAGRON_ARTIFACTS/plan"; mkdir -p "$A"
        # The saved plan holds every value in the clear: kept beside the stack, never under $A.
        # Absolute: `-chdir` makes tofu read a relative `-out` from inside infra/.
        P="$PWD/infra/.terraform/dagron-plans/$DAGRON_RUN_ID"; mkdir -p "$P"; chmod 700 "${P%/*}"
        tofu -chdir=infra plan -input=false -no-color -out="$P/tfplan" > /dev/null
        plan_json=$(tofu -chdir=infra show -json "$P/tfplan")
        printf '%s' "$plan_json" | dagron-step-tf graph > "$A/tfgraph.json"
        sha256sum "$P/tfplan" > "$A/tfplan.sha256"

  - name: review
    type: approval
    depends_on: [plan]
    approval_show: ["plan/tfgraph.json"]
    binds: ["plan/tfplan.sha256", "plan/tfgraph.json"]

  - name: apply
    depends_on: [review]
    command:
      - sh
      - -c
      - |
        exec 2>&1
        set -e
        P="$PWD/infra/.terraform/dagron-plans/$DAGRON_RUN_ID"
        (cd "$DAGRON_ARTIFACTS" && sha256sum -c review/approved.sha256)
        sha256sum -c "$DAGRON_ARTIFACTS/plan/tfplan.sha256"
        set +e
        { tofu -chdir=infra apply -input=false -no-color "$P/tfplan"; echo $? > "$P/rc"; } | awk '/^Outputs:/ { cut = 1 } !cut { print; fflush() }'
        set -e
        rc=$(cat "$P/rc"); rm -rf "$P"; exit "$rc"
```

The examples do this, with the reasons in comments; their README's
[What reaches a log or an artifact](../../examples/terraform/README.md#what-reaches-a-log-or-an-artifact)
says where each value-bearing thing goes.

- **The page finds the graph by its name.** An `approval_show` entry named
  `<dir>/tfgraph.json` is drawn on the Approvals page, beside the links.
  Run detail looks for `<task>/tfgraph.json` under the task you open, so name the
  directory after the task (`plan/` for a task named `plan`) to see it there too.
- **Bind it.** Listed in `binds` with the plan's digest, the graph is pinned
  with the plan: the approval is refused if either changed after the page
  showed it, and `apply` checks the plan against the digest the approval pinned.
- **Keep the saved plan, and the plan's text, out of `$DAGRON_ARTIFACTS` and the
  log.** Both hold every value in the clear. An artifact is read by anyone
  signed in, and a log by anyone who can see the run.
- **Never write the plan's JSON under `$DAGRON_ARTIFACTS`.** It carries
  sensitive values in the clear. Hold it in a variable, as above. Capture it
  first rather than piping `show` straight in: in `show | step`, a failed
  `show` hands the step nothing and only the step's status is seen.
- The counts go to stderr, which is the task's log:
  `0 to create, 2 to update, 1 to replace, 1 to delete; 3 resources, 2 edges`.

[`examples/terraform/plan_review_apply.yaml`](../../examples/terraform/plan_review_apply.yaml)
and the `tf_stage` template in
[`examples/iac/iac-library.yaml`](../../examples/iac/iac-library.yaml) do this.

## What the graph holds

`dagron.tfgraph.v1`:

```json
{
  "format": "dagron.tfgraph.v1",
  "terraform_version": "1.13.9",
  "summary": { "create": 7, "import": 1 },
  "nodes": [
    { "id": "terraform_data.public_subnet", "mode": "managed", "type": "terraform_data",
      "name": "public_subnet", "action": "create",
      "instances": [
        { "address": "terraform_data.public_subnet[\"az-a\"]", "key": "[\"az-a\"]", "action": "create" },
        { "address": "terraform_data.public_subnet[\"az-b\"]", "key": "[\"az-b\"]", "action": "create" } ] }
  ],
  "edges": [ { "source": "terraform_data.vpc", "target": "terraform_data.public_subnet" } ]
}
```

- **A node is a resource block.** Its `count`/`for_each` instances are inside
  it, as are those of every instance of the module it is in. `action` is the
  *changed* instances' action when they agree and `mixed` when they do not: a
  module scaled from 2 to 3 is a `create` of the third, its two unchanged
  instances kept as context (the console's badge reads `1 of 3`).
- **Actions:** `create`, `update`, `replace`, `delete`, `import`, `move` (a
  `moved` block, nothing else changing), `read` (a data
  source read at apply), `forget` (a `removed` block), and `unknown` for one this
  build does not know. An unknown action stays on the graph; it is never
  treated as unchanged. `reason` is Terraform's `action_reason` where it gives one
  (`replace_because_cannot_update`, `delete_because_each_key`, …). An instance
  that moved carries `moved_from`, whether it moved alone (`move`) or changed too.
- **`outputs`** names each root output the plan changes, and its action. Never
  its value.
- **Only what changes is a node.** `summary` still counts the unchanged
  (`no-op`). An edge through an unchanged resource is kept: if `a` changes, `b`
  does not, and `c` uses `b`, the graph has `a → c`.
- **Edges run from a dependency to what depends on it,** and an edge another
  path already implies is left out (`a → c` beside `a → b → c`), as `terraform
  graph` draws: on a module-heavy plan most edges are implied ones.
- **Where the edges come from.** Given `--dot` (the output of `terraform graph`
  or `tofu graph`, both read), from that: it resolves `locals`. Without it, from
  the plan's `configuration`: each resource's references and `depends_on`,
  followed into modules through their inputs (`var.*`) and back out through
  their outputs. `depends_on = [module.x]` waits on the module's exits (what
  nothing else in it depends on, and what its outputs read), as Terraform's own
  graph does, so it is one edge, not one per resource in the module. An empty
  `--dot` file (the graph command failed) falls back to the configuration.
- **Each instance carries its change**, attribute by attribute, as `plan`
  prints it (`diff`), and how many unchanged attributes it left out
  (`unchanged`). An import also carries the id it adopts by (`import_id`), and
  lists the adopted object's attributes. Click a node in the console, or pick
  it from the list under the graph, to read them.
- **List and set members are paired by value, not by index.** The plan writes
  a set as a JSON array in no promised order and carries no schema to tell it
  from a list, so `{A, B}` -> `{B, C}` reads `- A`, `+ C` and one unchanged,
  not two changes. An added member is numbered past the end of the old list
  (`+ ingress[2]…`) so it never pairs with a removed one.
- **A value not known until apply is one line** with the value it replaces
  (`~ output = {…} -> (known after apply)`), not that value's fields removed.

### Values, and what is masked

```json
"diff": [
  { "op": "~", "path": "input.engine", "before": "\"postgres16\"", "after": "\"postgres17\"" },
  { "op": "~", "path": "input.password", "before": "(sensitive value)", "after": "(sensitive value)" },
  { "op": "+", "path": "triggers_replace", "after": "\"v2\"", "forces": true },
  { "op": "-", "path": "output.password", "before": "(sensitive value: by name)" }
],
"unchanged": 1
```

- **What the plan marks sensitive is `(sensitive value)`**, and what is known
  only after apply `(known after apply)`, as `plan` prints them.
- **A plan does not mark everything it should.** `terraform_data`'s `output`
  loses its input's mark, so with OpenTofu 1.13.9 `tofu plan` prints a
  `sensitive` variable there in the clear. So anything *named* like a secret
  (`password`, `secret`, `token`, `private_key`, `credential`, `api_key`,
  `access_key`, `connection_string`, … in any segment of its path) is masked
  too, as `(sensitive value: by name)`. It masks generously (`token_ttl` is
  hidden) and it is a net, not a proof: a secret under an innocent name, or
  inside a longer string, is shown as `plan` shows it.
- **The plan's own text is not masked by name**: it is Terraform's, and holds
  whatever `plan` printed, the unmarked secret above included. That is why the
  examples write no `plan.txt` and send `plan`'s output to /dev/null: the graph
  is the review.
- **`dagron-step-tf graph --no-values`** writes the graph with no values at
  all: the actions and the edges only, and no import id.
- **A value sensitive on either side is masked on both**, as `plan` masks it,
  and a value marked as a whole is one masked line (`~ env = (sensitive
  value) -> (sensitive value)`): its fields, and a map's keys, are not
  listed. A list with any element marked is masked as a whole, since its
  elements are paired by value, not by index.
- Values longer than 300 characters are cut where shown (they are compared
  whole).

### What it does not see

- **Without `--dot`, a dependency only through a `local`.** The plan's JSON has
  no `locals`, so `subnet_ids = local.ids` where `local.ids` names a resource
  draws no edge. Pass the graph command's output and it does; the examples do.
  The graph holds addresses only, no values.
- **Resources the plan leaves alone.** They are not drawn. `tofu graph` /
  `terraform graph` draws the whole configuration.

## Bringing existing infrastructure under management

An `import` block (Terraform 1.5+, OpenTofu 1.6+) adopts something that exists
but no state holds. It goes through the same plan, review and apply, and the
graph shows it as an `import` node:

```hcl
import {
  to = aws_s3_bucket.logs
  id = "acme-logs-prod"
}
```

With no `resource` block for it yet, let the plan write one:

```sh
tofu plan -generate-config-out="$A/generated.tf" -out="$A/tfplan"
```

Show `generated.tf` to the approver too (`approval_show`). It is a draft:
read it, edit it, and commit it beside the `import` block.

**Commit `generated.tf` before the next plan.** Once the import is applied, the
resource is in state. A later plan whose configuration does not declare it
plans to **destroy** it: that is what an object in state with no configuration
means. The `tf_stage` template's destroy guard refuses such a plan unless
`allow_destroy` is `true`. `plan_review_apply` has no guard, and the graph
shows it as a `delete` node.

What this does not do is *find* what to import. Listing everything in an
account that no state holds depends on the provider and on every resource
type's ID format, and is not built.

## The image

`mancube/dagron-step-tf`: the binary on distroless/cc, nonroot. About 26 MB, of
which the binary is under 1 MB. It carries neither Terraform nor OpenTofu (the
OpenTofu 1.13 binary alone is 109 MiB), so copy it into the image that has yours:

```dockerfile
FROM your-task-image:1.2.3   # the one with terraform or tofu, and jq if you use iac-library
COPY --from=mancube/dagron-step-tf:0.12 \
     /usr/local/bin/dagron-step-tf /usr/local/bin/dagron-step-tf
```

## Building and testing

```sh
cargo test -p dagron-step-tf
podman build -t dagron-step-tf -f crates/dagron-step-tf/Dockerfile .
```

`tests/fixtures/` holds plans OpenTofu 1.13.9 and Terraform 1.17.2 wrote, with
the configuration that made them, among them a module-heavy stack
(`modules-stack/`: nested modules, `count` and `for_each` modules, `moved`,
`removed`, `replace_triggered_by`, a data source, a dependency through a
`local`). The edges asserted are the ones the tool's own graph draws:
`fixtures/oracle.py` computes them from `tofu graph` and compares, and the
fixtures' README says how. Measured there: with `--dot`, 100% precision and
recall on every plan; without it, 100% precision and the `local` edges
missing. A generated stack of 4,040 instances in 80 resources took
`dagron-step-tf` 0.07 s (the plan, 13.5 s).
