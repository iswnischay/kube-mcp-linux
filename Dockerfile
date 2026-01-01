FROM node:18-slim

# Install kubectl (client) so tools can run `kubectl ...`
RUN set -eux; \
  apt-get update; \
  apt-get install -y --no-install-recommends ca-certificates curl; \
  rm -rf /var/lib/apt/lists/*; \
  KUBECTL_VERSION="$(curl -fsSL https://dl.k8s.io/release/stable.txt)"; \
  curl -fsSL -o /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl"; \
  chmod +x /usr/local/bin/kubectl; \
  kubectl version --client=true

WORKDIR /app

# Install dependencies
COPY package.json package-lock.json ./
RUN npm ci --omit=dev

# Copy source
COPY server.js test-client.js README.md ./

ENV PORT=3000
EXPOSE 3000

# Run as the built-in non-root user
USER node

CMD ["node", "server.js"]
