#!/usr/bin/env bash
# Builds the service images and applies the kind stack (cluster, operators, data, services).
# Extra arguments go to terraform apply, e.g. -var rollout=2 to force a rolling update.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose build orders inventory payments

# Tag each image with a hash of its layers and config (command, env, user), so a changed image
# gets a new reference and rolls out while an unchanged rebuild does not (the image id changes on
# every build because of build metadata, the layers and config do not).
images="{"
for app in orders inventory payments; do
  hash=$(docker image inspect --format '{{json .RootFS.Layers}}{{json .Config}}' "order-platform/$app:local" | sha256sum | cut -c1-12)
  docker tag "order-platform/$app:local" "order-platform/$app:$hash"
  images+="\"$app\"=\"order-platform/$app:$hash\","
done
images="${images%,}}"

terraform -chdir=deploy/terraform/kind init -input=false >/dev/null
terraform -chdir=deploy/terraform/kind apply -input=false -auto-approve -var "images=$images" "$@"
