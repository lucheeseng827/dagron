variable "vpc_id" {}

resource "terraform_data" "subnet" {
  count = 3
  input = "${var.vpc_id}-${count.index}"
}

output "ids" {
  value = terraform_data.subnet[*].id
}
