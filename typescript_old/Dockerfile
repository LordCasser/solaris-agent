FROM node:24-bookworm-slim AS build

WORKDIR /app

COPY package.json package-lock.json tsconfig.json ./
RUN npm ci

COPY src ./src
COPY test ./test
COPY examples ./examples
RUN npm test
RUN npm prune --omit=dev
RUN node --input-type=module -e "import 'solaris-agent'"

FROM node:24-bookworm-slim AS runtime

WORKDIR /app
ENV SOLARIS_DATA_DIR=/data
EXPOSE 3000

RUN mkdir -p /data && chown node:node /data
COPY --from=build --chown=node:node /app/dist/src ./dist/src
COPY --from=build --chown=node:node /app/dist/examples ./dist/examples
COPY --from=build --chown=node:node /app/package.json /app/package-lock.json ./
COPY --from=build --chown=node:node /app/node_modules ./node_modules

USER node
CMD ["node", "dist/examples/main.js"]
