FROM node:24-bookworm-slim AS build

WORKDIR /app

COPY package.json package-lock.json tsconfig.json ./
COPY vendor ./vendor
RUN npm ci

COPY src ./src
COPY test ./test
COPY web ./web
COPY vite.config.ts tsconfig.web.json ./
RUN npm test
RUN npm prune --omit=dev

FROM node:24-bookworm-slim AS runtime

WORKDIR /app
ENV SOLARIS_DATA_DIR=/data
ENV HOST=0.0.0.0
ENV PORT=3000
ENV SOLARIS_KNOWLEDGE_DIR=/knowledge
ENV SOLARIS_MCP_PORT=3001
EXPOSE 3000 3001

RUN mkdir -p /data /knowledge && chown node:node /data
COPY --from=build --chown=node:node /app/dist/src/macro ./dist/src/macro
COPY --from=build --chown=node:node /app/package.json /app/package-lock.json ./
COPY --from=build --chown=node:node /app/node_modules ./node_modules

COPY --chown=node:node third_party ./third_party

USER node
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s CMD node -e "fetch('http://127.0.0.1:3000/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
CMD ["node", "dist/src/macro/main.js"]
