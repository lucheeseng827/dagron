variable "vpc_id" {}
variable "subnets" {}
variable "index" {}

resource "random_id" "name" {
  byte_length = 3
}

resource "terraform_data" "control_plane" {
  input = { vpc = var.vpc_id, subnet = var.subnets[var.index], name = random_id.name.hex }
}

resource "terraform_data" "node_pool" {
  for_each = toset(["system", "workers"])
  input    = "${terraform_data.control_plane.id}-${each.key}"
}

output "endpoint" {
  value = "https://${terraform_data.control_plane.id}"
}
