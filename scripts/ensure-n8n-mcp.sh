#!/usr/bin/env bash
set -euo pipefail

# Ensures n8n + MCP server can talk via Docker DNS.
# Also connects MCP container to minikube network (when using minikube with docker driver).

NETWORK="${NETWORK:-n8n-mcp}"
N8N_NAME="${N8N_NAME:-n8n}"
N8N_IMAGE="${N8N_IMAGE:-docker.n8n.io/n8nio/n8n}"
N8N_PORT="${N8N_PORT:-5678}"
N8N_VOLUME="${N8N_VOLUME:-n8n_data}"

MCP_NAME="${MCP_NAME:-kube-mcp-linux}"
MCP_IMAGE="${MCP_IMAGE:-8sem/kube-mcp-linux:latest}"
MCP_PORT="${MCP_PORT:-3000}"

MINIKUBE_NETWORK="${MINIKUBE_NETWORK:-minikube}"

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "Missing required command: $1" >&2
    exit 1
  }
}

need docker

if ! docker info >/dev/null 2>&1; then
  echo "Docker does not seem to be running (docker info failed)." >&2
  exit 1
fi

ensure_network() {
  local net="$1"
  if ! docker network inspect "$net" >/dev/null 2>&1; then
    echo "Creating docker network: $net"
    docker network create "$net" >/dev/null
  fi
}

is_attached() {
  local container="$1" net="$2"
  docker inspect "$container" --format '{{json .NetworkSettings.Networks}}' 2>/dev/null | grep -q "\"$net\"" || return 1
}

ensure_attached() {
  local container="$1" net="$2"
  if ! is_attached "$container" "$net"; then
    echo "Attaching $container to network $net"
    docker network connect "$net" "$container" >/dev/null
  fi
}

ensure_network "$NETWORK"

if ! docker volume inspect "$N8N_VOLUME" >/dev/null 2>&1; then
  echo "Creating docker volume: $N8N_VOLUME"
  docker volume create "$N8N_VOLUME" >/dev/null
fi

# Start or ensure n8n is running
if ! docker inspect "$N8N_NAME" >/dev/null 2>&1; then
  echo "Starting n8n container: $N8N_NAME"
  docker run -d \
    --name "$N8N_NAME" \
    --restart unless-stopped \
    --network "$NETWORK" \
    -p "$N8N_PORT:5678" \
    -v "$N8N_VOLUME:/home/node/.n8n" \
    "$N8N_IMAGE" >/dev/null
else
  if [[ "$(docker inspect -f '{{.State.Running}}' "$N8N_NAME")" != "true" ]]; then
    echo "Starting existing n8n container: $N8N_NAME"
    docker start "$N8N_NAME" >/dev/null
  fi
  ensure_attached "$N8N_NAME" "$NETWORK"
fi

# Start or ensure MCP is running
if ! docker inspect "$MCP_NAME" >/dev/null 2>&1; then
  echo "Starting MCP container: $MCP_NAME"

  # Mount kubeconfig and minikube certs at the SAME absolute paths as on the host.
  # This matters because many kubeconfigs reference $HOME/.minikube paths.
  HOST_HOME="${HOME}"

  docker run -d \
    --name "$MCP_NAME" \
    --restart unless-stopped \
    --network "$NETWORK" \
    -p "$MCP_PORT:3000" \
    -e PORT=3000 \
    -e KUBECONFIG="$HOST_HOME/.kube/config" \
    -v "$HOST_HOME/.kube:$HOST_HOME/.kube:ro" \
    -v "$HOST_HOME/.minikube:$HOST_HOME/.minikube:ro" \
    --user 0 \
    "$MCP_IMAGE" >/dev/null
else
  if [[ "$(docker inspect -f '{{.State.Running}}' "$MCP_NAME")" != "true" ]]; then
    echo "Starting existing MCP container: $MCP_NAME"
    docker start "$MCP_NAME" >/dev/null
  fi
  ensure_attached "$MCP_NAME" "$NETWORK"
fi

# If minikube docker network exists, attach MCP to it so it can reach the API server.
if docker network inspect "$MINIKUBE_NETWORK" >/dev/null 2>&1; then
  ensure_attached "$MCP_NAME" "$MINIKUBE_NETWORK"
fi

echo
echo "OK. n8n + MCP are networked."
echo "- n8n URL:  http://localhost:${N8N_PORT}"
echo "- MCP URL (for n8n Streamable HTTP): http://${MCP_NAME}:3000/mcp"

echo
echo "Quick checks:"
echo "- Host health: curl -sS http://127.0.0.1:${MCP_PORT}/health"
echo "- From n8n:    docker exec ${N8N_NAME} sh -lc 'wget -qO- http://${MCP_NAME}:3000/health'"
