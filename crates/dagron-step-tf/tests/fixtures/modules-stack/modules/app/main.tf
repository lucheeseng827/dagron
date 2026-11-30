variable "endpoints" {}
variable "password" {
  sensitive = true
}

resource "random_password" "api_token" {
  length = 24
}

resource "terraform_data" "service" {
  input = {
    endpoints = var.endpoints
    password  = var.password
    token     = random_password.api_token.result
  }
}

output "url" {
  value = "https://app/${terraform_data.service.id}"
}

output "conn" {
  value     = terraform_data.service.output
  sensitive = true
}
