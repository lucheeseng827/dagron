variable "region" {}
variable "stack" {}

resource "terraform_data" "vpc" {
  input = "${var.stack}-${var.region}"
}

module "subnets" {
  source = "./modules/subnets"
  vpc_id = terraform_data.vpc.id
}

resource "terraform_data" "nat" {
  input = module.subnets.ids[0]
}

output "vpc_id" {
  value = terraform_data.vpc.id
}

output "subnet_ids" {
  value = module.subnets.ids
}
