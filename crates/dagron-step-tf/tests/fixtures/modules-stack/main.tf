terraform {
  required_providers {
    random = { source = "hashicorp/random" }
    local  = { source = "hashicorp/local" }
  }
}

variable "db_password" {
  type      = string
  sensitive = true
  default   = "lab-secret-0001"
}

variable "regions" {
  type    = set(string)
  default = ["us", "eu"]
}

resource "random_pet" "stack" {}

module "network" {
  source   = "./modules/network"
  for_each = var.regions
  region   = each.key
  stack    = random_pet.stack.id
}

module "cluster" {
  source  = "./modules/cluster"
  count   = 2
  vpc_id  = module.network["us"].vpc_id
  subnets = module.network["us"].subnet_ids
  index   = count.index
}

locals {
  # A dependency that passes only through a local: the plan JSON has no locals.
  endpoints = [for c in module.cluster : c.endpoint]
}

module "app" {
  source     = "./modules/app"
  endpoints  = local.endpoints
  password   = var.db_password
  depends_on = [module.cluster]
}

resource "terraform_data" "dns" {
  input = module.app.url
  lifecycle {
    create_before_destroy = true
  }
}

resource "terraform_data" "cert" {
  input = "cert-for-${terraform_data.dns.id}"
  lifecycle {
    replace_triggered_by = [terraform_data.dns]
  }
}

resource "local_file" "inventory" {
  filename = "${path.module}/inventory.txt"
  content  = join("\n", local.endpoints)
}

# Read during apply: its file is made by a resource in the same plan.
data "local_file" "inventory" {
  filename   = local_file.inventory.filename
  depends_on = [local_file.inventory]
}

resource "terraform_data" "audit" {
  input = data.local_file.inventory.content_sha256
}

output "app_url" {
  value = module.app.url
}

output "db_conn" {
  value     = module.app.conn
  sensitive = true
}
