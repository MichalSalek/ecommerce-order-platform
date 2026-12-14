# One image definition for every service: docker build --build-arg APP=orders .
# Debian rather than Alpine: the Kafka client ships a prebuilt librdkafka for glibc.
FROM node:24-bookworm-slim AS base
# Prisma picks its migration engine by the OpenSSL it finds at install time, so install and
# runtime stages must agree.
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends openssl \
  && rm -rf /var/lib/apt/lists/*

FROM base AS deps
WORKDIR /repo
COPY package.json package-lock.json .npmrc ./
COPY packages/contracts/package.json packages/contracts/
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
RUN npm run build -w packages/contracts -w packages/messaging -w packages/outbox -w apps/${APP}

FROM deps AS prod-deps
RUN npm ci --omit=dev

FROM base
ARG APP
ENV NODE_ENV=production
# No update check against the Prisma servers at start-up.
ENV CHECKPOINT_DISABLE=1
WORKDIR /repo
COPY --from=prod-deps /repo/node_modules node_modules
COPY --from=build /repo/packages packages
COPY --from=build /repo/apps/${APP} apps/${APP}
# Nothing is installed at runtime: drop the package managers and the tools that only unpack the
# Kafka client's native build during npm ci. The Prisma CLI stays, the migration Job runs it.
RUN rm -rf /usr/local/lib/node_modules/npm /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack \
  /opt/yarn-* /usr/local/bin/yarn /usr/local/bin/yarnpkg node_modules/tar node_modules/@mapbox/node-pre-gyp
WORKDIR /repo/apps/${APP}
USER node
CMD ["node", "dist/main.js"]
