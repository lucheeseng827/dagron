# The app stack. It reads the network stack's outputs, so the deploy applies
# network first (.dagron/ci/terraform-deploy.yaml).
terraform {
  backend "local" {}
}

variable "state_dir" {
  type        = string
  default     = ""
  description = "Where the demo's local states are (TF_STATE_DIR); a remote backend needs none of this."
}

variable "db_password" {
  type      = string
  sensitive = true
  default   = "demo-only-not-a-secret"
}

data "terraform_remote_state" "network" {
  backend = "local"
  config = {
    path = "${var.state_dir}/network.tfstate"
  }
}

resource "terraform_data" "db" {
  input = {
    subnet   = data.terraform_remote_state.network.outputs.subnet_ids[0]
    password = var.db_password
  }
}

resource "terraform_data" "service" {
  input = {
    vpc = data.terraform_remote_state.network.outputs.vpc_id
    db  = terraform_data.db.id
  }
}

output "service_id" {
  value = terraform_data.service.id
}
