FROM node:26-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
COPY console/package.json console/
RUN npm ci --no-audit --no-fund
COPY tsconfig.json ./
COPY src src
COPY console console
RUN npm run build

# Prepares the development cluster of compose.yaml.
FROM build AS seed
COPY deploy/dev deploy/dev
USER node
CMD ["node", "deploy/dev/seed.ts"]

FROM node:26-alpine AS modules
WORKDIR /app
COPY package.json package-lock.json ./
COPY console/package.json console/
RUN npm ci --omit=dev --workspaces=false --no-audit --no-fund

FROM node:26-alpine AS gateway
LABEL org.opencontainers.image.title="kafka-mcp" \
  org.opencontainers.image.description="Permission-aware MCP gateway and admin console for Apache Kafka" \
  org.opencontainers.image.licenses="MIT"
ENV NODE_ENV=production DATA_DIR=/data KAFKA_MCP_CONFIG=/etc/kafka-mcp/kafka-mcp.yaml
WORKDIR /app
COPY --from=modules /app/node_modules node_modules
COPY --from=build /app/dist dist
COPY --from=build /app/console/dist console/dist
COPY package.json LICENSE ./
RUN mkdir /data && chown node:node /data
USER node
VOLUME /data
EXPOSE 8700
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --start-interval=1s \
  CMD ["node", "-e", "fetch(`http${process.env.TLS ? 's' : ''}://localhost:${process.env.PORT ?? 8700}/healthz`).then(r => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]
ENTRYPOINT ["node", "dist/main.js"]
CMD ["serve"]

# With the configuration of compose.yaml inside, because VM-based and remote Docker engines cannot
# mount a file of the checkout.
FROM gateway AS development
COPY deploy/dev/kafka-mcp.yaml /etc/kafka-mcp/

# The last stage is what "docker build ." makes: no configuration, mount your own.
FROM gateway
