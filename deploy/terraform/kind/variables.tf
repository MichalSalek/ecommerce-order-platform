variable "cluster_name" {
  type    = string
  default = "order-platform"
}

variable "node_image" {
  type    = string
  default = "kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5"
}

variable "gateway_host_port" {
  description = "Port on the host where the HTTP gateway answers."
  type        = number
  default     = 8088
}

variable "images" {
  description = "Service images and the migrate image, built on the host and loaded into the kind nodes."
  type        = map(string)
  default = {
    orders    = "order-platform/orders:local"
    inventory = "order-platform/inventory:local"
    payments  = "order-platform/payments:local"
    migrate   = "order-platform/migrate:local"
  }
}

variable "kafka_replicas" {
  type    = number
  default = 1
}

variable "observability" {
  description = "Prometheus, Grafana, Jaeger and an OpenTelemetry collector next to the platform."
  type        = bool
  default     = true
}

variable "rollout" {
  description = "Any new value restarts the service pods with a rolling update."
  type        = string
  default     = "1"
}
