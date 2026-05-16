FROM node:20-alpine AS base
RUN corepack enable && corepack prepare pnpm@10.11.0 --activate
WORKDIR /app

FROM base AS deps
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .npmrc ./
COPY packages/core/package.json packages/core/
COPY packages/events/package.json packages/events/
COPY packages/runtime/package.json packages/runtime/
COPY packages/postgres/package.json packages/postgres/
COPY packages/worker/package.json packages/worker/
COPY packages/client/package.json packages/client/
COPY packages/testing/package.json packages/testing/
COPY packages/scheduler/package.json packages/scheduler/
COPY packages/projections/package.json packages/projections/
COPY packages/observability/package.json packages/observability/
COPY packages/react-devtools/package.json packages/react-devtools/
RUN pnpm install --frozen-lockfile

FROM deps AS build
COPY . .
RUN pnpm build

FROM base AS production
COPY --from=build /app /app
ENV NODE_ENV=production
