# Two images from one file:
#   docker build --target runtime --build-arg APP=orders .   one per service, no Prisma CLI
#   docker build --target migrate .                          Prisma CLI and every service's migrations
# Debian rather than Alpine: the Kafka client ships a prebuilt librdkafka for glibc.
FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8 AS base
# CI passes the day here, so this upgrade and every layer built on it are rebuilt at least once a
# day and Debian security fixes reach the images. A cache filter on this stage alone is not enough:
# it re-runs the upgrade, but later stages still take cached layers that carry the old system.
ARG SYSTEM_UPGRADE_DAY=unset
# Prisma picks its migration engine by the OpenSSL it finds at install time, so install and
# runtime stages must agree.
RUN echo "system upgrade of $SYSTEM_UPGRADE_DAY" && apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends openssl \
  && rm -rf /var/lib/apt/lists/*

FROM base AS deps
WORKDIR /repo
COPY package.json package-lock.json .npmrc ./
COPY packages/contracts/package.json packages/contracts/
COPY packages/telemetry/package.json packages/telemetry/
COPY packages/messaging/package.json packages/messaging/
COPY packages/outbox/package.json packages/outbox/
COPY apps/orders/package.json apps/orders/
COPY apps/inventory/package.json apps/inventory/
COPY apps/payments/package.json apps/payments/

FROM deps AS build
RUN npm ci
COPY tsconfig.base.json ./
COPY packages packages
COPY apps apps
ARG APP
RUN npm run build -w packages/contracts -w packages/telemetry -w packages/messaging -w packages/outbox -w apps/${APP}

FROM deps AS prod-deps
ARG APP
# The Prisma CLI and TypeScript are dev dependencies here and also optional peers of
# @prisma/client and @nestjs/swagger, so npm marks them devOptional and keeps them unless both
# kinds are omitted. The only other optional package is pg-cloudflare (Workers only).
RUN npm ci --omit=dev --omit=optional --workspace apps/${APP}
# Not needed at run time either: the Prisma client ships a query compiler for every database it
# supports and this image talks to PostgreSQL only; tar and node-pre-gyp only unpack the Kafka
# client's native build during npm ci.
RUN rm -rf node_modules/tar node_modules/@mapbox/node-pre-gyp \
  && find node_modules/@prisma/client/runtime -type f \
    \( -name '*.mysql.*' -o -name '*.sqlite.*' -o -name '*.sqlserver.*' -o -name '*.cockroachdb.*' \) -delete

FROM base AS migrate-deps
WORKDIR /repo
COPY .npmrc tools/migrate/package.json tools/migrate/package-lock.json ./
RUN npm ci --omit=dev

# Nothing is installed at run time: no package managers in the final images.
FROM base AS slim
RUN rm -rf /usr/local/lib/node_modules/npm /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack \
  /opt/yarn-* /usr/local/bin/yarn /usr/local/bin/yarnpkg

# The Helm hook Job and the Compose *-migrate services run `prisma migrate deploy` in
# /repo/apps/<service>, where that service's prisma.config.ts names its schema and migrations.
FROM slim AS migrate
ENV CHECKPOINT_DISABLE=1
WORKDIR /repo
COPY --from=migrate-deps /repo/node_modules node_modules
COPY apps/orders/prisma.config.ts apps/orders/
COPY apps/orders/prisma apps/orders/prisma
COPY apps/inventory/prisma.config.ts apps/inventory/
COPY apps/inventory/prisma apps/inventory/prisma
COPY apps/payments/prisma.config.ts apps/payments/
COPY apps/payments/prisma apps/payments/prisma
USER node
ENTRYPOINT ["/repo/node_modules/.bin/prisma"]
CMD ["migrate", "deploy"]

FROM slim AS runtime
ARG APP
ENV NODE_ENV=production
WORKDIR /repo
COPY --from=prod-deps /repo/node_modules node_modules
COPY --from=build /repo/packages packages
COPY --from=build /repo/apps/${APP}/package.json apps/${APP}/package.json
COPY --from=build /repo/apps/${APP}/dist apps/${APP}/dist
WORKDIR /repo/apps/${APP}
USER node
CMD ["node", "dist/main.js"]
