# One image definition for every service: docker build --build-arg APP=orders .
# Debian rather than Alpine: the Kafka client ships a prebuilt librdkafka for glibc.
FROM node:24-bookworm-slim AS base
# Prisma picks its migration engine by the OpenSSL it finds at install time, so install and
# runtime stages must agree.
RUN apt-get update && apt-get install -y --no-install-recommends openssl && rm -rf /var/lib/apt/lists/*

FROM base AS deps
WORKDIR /repo
COPY package.json package-lock.json ./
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
WORKDIR /repo
COPY --from=prod-deps /repo/node_modules node_modules
COPY --from=build /repo/packages packages
COPY --from=build /repo/apps/${APP} apps/${APP}
WORKDIR /repo/apps/${APP}
USER node
CMD ["node", "dist/main.js"]
