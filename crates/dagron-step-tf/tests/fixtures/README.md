# Real plans

Made with OpenTofu 1.13.9 (`tofu show -json <planfile>`). They need no cloud
account: only `terraform_data` and the `random` provider. The values in them
are random.

`main.tf`:

```hcl
terraform {
  required_providers {
    random = { source = "hashicorp/random" }
  }
}

resource "random_pet" "stack" {}

resource "terraform_data" "vpc" {
  input = random_pet.stack.id
}

locals {
  azs = toset(["az-a", "az-b"])
}

resource "terraform_data" "public_subnet" {
  for_each = local.azs
  input    = "${terraform_data.vpc.id}-${each.key}"
}

module "net" {
  source = "./net"
  vpc_id = terraform_data.vpc.id
}

resource "terraform_data" "lb" {
  input      = module.net.sg_id
  depends_on = [terraform_data.public_subnet]
}

import {
  to = random_id.legacy
  id = "p-9hUg"
}

resource "random_id" "legacy" {
  byte_length = 4
}
```

`net/main.tf`:

```hcl
variable "vpc_id" {}

resource "terraform_data" "sg" {
  input = var.vpc_id
}

resource "terraform_data" "unused" {}

output "sg_id" {
  value = terraform_data.sg.id
}
```

- `tofu-1.13-create.json`: the first plan, on empty state.
- `tofu-1.13-change.json`: after applying it, with `triggers_replace = "v2"`
  added to `terraform_data.vpc` and `azs` cut to `["az-a"]`.

## The module-heavy stack

`modules-stack/` is a platform shaped like real ones: a `network` module
(`for_each` over regions) nesting a `subnets` module (`count`), a `cluster`
module (`count`) reading the network's outputs, an `app` module that
`depends_on` the cluster and is fed through a `local`, `create_before_destroy`,
`replace_triggered_by`, a data source read at apply, and a sensitive variable
(`lab-secret-…`, fake) that `terraform_data`'s `output` carries unmarked.

- `tofu-1.13-modules.json` / `.dot`: OpenTofu 1.13.9's second plan of it and
  `tofu graph`, after: `module "app"` renamed `application` with a `moved`
  block, the cluster's `count` 2 → 3, a third region `ap`, the sensitive
  variable rotated, `terraform_data.dns`'s input changed (so `cert` is
  replaced by its trigger), and `terraform_data.audit` dropped with a `removed`
  block (`destroy = false`).
- `terraform-1.17-modules.json` / `.dot`: HashiCorp Terraform 1.17.2's first
  plan of it and its default `terraform graph` (resources only).

`oracle.py` checks a graph against the tool: for every changed resource it
walks `tofu graph`'s dependencies (through variables, locals, outputs, module
nodes and unchanged resources, stopping at providers), reduces the result as
`terraform graph` draws, and compares:

```sh
tofu graph > graph.dot
tofu show -json tfplan | dagron-step-tf graph --dot graph.dot > tfgraph.json
python3 oracle.py graph.dot tfgraph.json   # precision, recall, each disagreement
```
