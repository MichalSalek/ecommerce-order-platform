output "kubeconfig" {
  description = "export KUBECONFIG=<this> to use kubectl against the cluster."
  value       = local.kubeconfig
}

output "gateway_url" {
  value = "http://localhost:${var.gateway_host_port}"
}

output "observability_urls" {
  description = "Grafana, Jaeger and Prometheus on the gateway; *.localhost resolves to this machine."
  value = var.observability ? {
    grafana    = "http://grafana.localhost:${var.gateway_host_port}"
    jaeger     = "http://jaeger.localhost:${var.gateway_host_port}"
    prometheus = "http://prometheus.localhost:${var.gateway_host_port}"
  } : {}
}
