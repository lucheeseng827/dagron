# A module both stacks' authors share: a change here plans every stack.
variable "vpc_id" {
  type = string
}

variable "zones" {
  type = set(string)
}

resource "terraform_data" "subnet" {
  for_each = var.zones
  input    = "${var.vpc_id}-${each.key}"
}

output "ids" {
  value = [for s in terraform_data.subnet : s.id]
}
