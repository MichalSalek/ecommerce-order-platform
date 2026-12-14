output "kubeconfig" {
  description = "export KUBECONFIG=<this> to use kubectl against the cluster."
  value       = local.kubeconfig
}

output "gateway_url" {
  value = "http://localhost:${var.gateway_host_port}"
}
