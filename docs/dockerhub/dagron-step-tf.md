# dagron Terraform/OpenTofu step (`mancube/dagron-step-tf`)

**A saved plan's `show -json` in, the graph of what it changes out — which dagron's console draws on the Approvals page, so whoever approves an apply sees what will be created, changed, replaced, deleted and imported, and what waits on what.**

- **Image:** `mancube/dagron-step-tf` — a Rust binary on **distroless/cc** (no shell, no package manager), runs as **nonroot** (uid 65532). About 26 MB; the binary is under 1 MB.
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** reads stdin, writes stdout · **no ports**, **no network**
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron (`crates/dagron-step-tf`) · Apache-2.0 · from 0.12.0

## Where it fits

This image is one of the steps inside a task: it turns a saved Terraform or OpenTofu plan into the graph an approver sees.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## This is a step, not a service

It carries neither Terraform nor OpenTofu: your task's image already has one, with its providers and credentials. Copy the binary in:

```dockerfile
FROM your-task-image:1.2.3
COPY --from=mancube/dagron-step-tf:0.13 \
     /usr/local/bin/dagron-step-tf /usr/local/bin/dagron-step-tf
```

## Use it

```yaml
  - name: plan
    command:
      - sh
      - -c
      - |
        exec 2>&1
        set -e
        A="$DAGRON_ARTIFACTS/plan"; mkdir -p "$A"
        tofu -chdir=infra plan -input=false -no-color -out="$A/tfplan"
        plan_json=$(tofu -chdir=infra show -json "$A/tfplan")
        printf '%s' "$plan_json" | dagron-step-tf graph > "$A/tfgraph.json"

  - name: review
    type: approval
    depends_on: [plan]
    approval_show: ["plan/tfgraph.json"]
    binds: ["plan/tfplan", "plan/tfgraph.json"]
```

Each resource carries its change attribute by attribute, as `plan` prints it. What the plan marks sensitive is masked, and so is anything *named* like a secret (`password`, `token`, `private_key`, …), since a plan does not mark everything it should (`terraform_data`'s `output` loses its input's mark). `graph --no-values` leaves values out altogether. The plan's own JSON holds sensitive values in the clear: keep it in a variable, as above, and never under `$DAGRON_ARTIFACTS`.

Edges come from the plan's configuration (references and `depends_on`, through module inputs and outputs). A dependency that only passes through a `local` is not drawn: the plan's JSON has no locals.

## Tags

| Tag | What |
|---|---|
| `latest` | newest release |
| `0.13` | floating minor — newest `0.13.x` |

Pin in production — pick the newest published tag rather than copying a version from this page, which ages.

> Tags exist from **0.12.0**.
