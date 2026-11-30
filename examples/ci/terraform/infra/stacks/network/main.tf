# The network stack. `terraform_data` stands in for a cloud's resources, so the
# example plans and applies anywhere; replace it with yours.
terraform {
  # CI jobs are containers that end: state never lives in the workspace.
  # Use your remote backend (s3, gcs, azurerm, http, …). The local one here
  # is pointed at a shared directory by infra/ci (TF_STATE_DIR) for the demo.
  backend "local" {}
}

variable "zones" {
  type    = set(string)
  default = ["a", "b"]
  # The app stack runs in the first subnet (subnet_ids[0]): with none, the
  # network plan would remove every subnet and the app's next plan would fail.
  validation {
    condition     = length(var.zones) > 0
    error_message = "zones needs at least one zone: the app stack runs in the first subnet."
  }
}

resource "terraform_data" "vpc" {
  input = "vpc-main"
}

module "subnets" {
  source = "../../modules/subnets"
  vpc_id = terraform_data.vpc.id
  zones  = var.zones
}

output "vpc_id" {
  value = terraform_data.vpc.id
}

output "subnet_ids" {
  value = module.subnets.ids
}
