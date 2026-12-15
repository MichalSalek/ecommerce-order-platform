locals {
  kubeconfig    = abspath("${path.module}/kubeconfig")
  namespace     = "shop"
  node_port     = 30080
  otel_endpoint = var.observability ? "http://otel-collector.observability:4318" : ""
}

resource "kind_cluster" "this" {
  name            = var.cluster_name
  node_image      = var.node_image
  kubeconfig_path = local.kubeconfig
  wait_for_ready  = true

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"
      extra_port_mappings {
        container_port = local.node_port
        host_port      = var.gateway_host_port
        listen_address = "127.0.0.1"
      }
    }
    node {
      role = "worker"
    }
    node {
      role = "worker"
    }
  }
}

provider "helm" {
  kubernetes = {
    host                   = kind_cluster.this.endpoint
    client_certificate     = kind_cluster.this.client_certificate
    client_key             = kind_cluster.this.client_key
    cluster_ca_certificate = kind_cluster.this.cluster_ca_certificate
  }
}

# Operators and cluster add-ons.

resource "helm_release" "metrics_server" {
  name       = "metrics-server"
  namespace  = "kube-system"
  repository = "https://kubernetes-sigs.github.io/metrics-server/"
  chart      = "metrics-server"
  version    = "3.14.0"
  # kind's kubelets serve self-signed certificates.
  set = [{ name = "args[0]", value = "--kubelet-insecure-tls" }]
}

resource "helm_release" "strimzi" {
  name             = "strimzi"
  namespace        = "strimzi"
  create_namespace = true
  repository       = "oci://quay.io/strimzi-helm"
  chart            = "strimzi-kafka-operator"
  version          = "1.4.0"
  set              = [{ name = "watchAnyNamespace", value = "true" }]
}

resource "helm_release" "cnpg" {
  name             = "cnpg"
  namespace        = "cnpg-system"
  create_namespace = true
  repository       = "https://cloudnative-pg.github.io/charts"
  chart            = "cloudnative-pg"
  version          = "0.30.0"
}

resource "helm_release" "envoy_gateway" {
  name             = "envoy-gateway"
  namespace        = "envoy-gateway-system"
  create_namespace = true
  repository       = "oci://docker.io/envoyproxy"
  chart            = "gateway-helm"
  version          = "v1.10.1"
}

# Images are built by Docker on the host; kind nodes cannot see the host's image store.
resource "terraform_data" "images" {
  triggers_replace = { images = var.images, cluster = kind_cluster.this.id }

  provisioner "local-exec" {
    command = "kind load docker-image --name ${kind_cluster.this.name} ${join(" ", values(var.images))}"
  }
}

# Data: Kafka and the databases, owned by their operators.

resource "helm_release" "data" {
  name             = "data"
  namespace        = local.namespace
  create_namespace = true
  chart            = "${path.module}/../../helm/data"
  set = [
    { name = "kafka.replicas", value = tostring(var.kafka_replicas) },
    { name = "kafka.extraMetrics.enabled", value = tostring(var.observability) },
  ]
  depends_on = [helm_release.strimzi, helm_release.cnpg]
}

# Helm waits for Deployments and Jobs, not for custom resources, so the services would start
# before Kafka, the topics, the Kafka users' secrets and the databases exist.
resource "terraform_data" "data_ready" {
  triggers_replace = [helm_release.data.metadata.revision]

  provisioner "local-exec" {
    environment = { KUBECONFIG = local.kubeconfig }
    command     = <<-EOT
      set -e
      kubectl -n ${local.namespace} wait kafka --all --for=condition=Ready --timeout=15m
      kubectl -n ${local.namespace} wait kafkatopic --all --for=condition=Ready --timeout=5m
      kubectl -n ${local.namespace} wait kafkauser --all --for=condition=Ready --timeout=5m
      kubectl -n ${local.namespace} wait clusters.postgresql.cnpg.io --all --for=condition=Ready --timeout=10m
    EOT
  }
}

# Observability: Prometheus and Grafana from kube-prometheus-stack, then the platform's collector,
# Jaeger, scrape targets, alerts, dashboards and routes on the gateway (deploy/helm/observability).

resource "helm_release" "monitoring" {
  count            = var.observability ? 1 : 0
  name             = "monitoring"
  namespace        = "monitoring"
  create_namespace = true
  repository       = "oci://ghcr.io/prometheus-community/charts"
  chart            = "kube-prometheus-stack"
  version          = "96.2.2"
  timeout          = 600
  values           = [file("${path.module}/values/kube-prometheus-stack.yaml")]
}

resource "helm_release" "observability" {
  count            = var.observability ? 1 : 0
  name             = "observability"
  namespace        = "observability"
  create_namespace = true
  chart            = "${path.module}/../../helm/observability"
  set              = [{ name = "platformNamespace", value = local.namespace }]
  # The routes go into the platform's namespace, which the data release creates.
  depends_on = [helm_release.monitoring, helm_release.envoy_gateway, helm_release.data]
}

# Services, migrations and the gateway.

resource "helm_release" "platform" {
  name      = "platform"
  namespace = local.namespace
  chart     = "${path.module}/../../helm/order-platform"
  timeout   = 600
  set = concat(
    [for name, image in var.images : { name = "images.${name}", value = image }],
    [
      { name = "gateway.nodePort", value = tostring(local.node_port) },
      { name = "rollout", value = var.rollout, type = "string" },
      { name = "otel.endpoint", value = local.otel_endpoint, type = "string" },
      { name = "metricsNamespace", value = var.observability ? "monitoring" : "", type = "string" },
    ],
  )
  depends_on = [terraform_data.data_ready, terraform_data.images, helm_release.envoy_gateway, helm_release.metrics_server, helm_release.observability]
}
