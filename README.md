# Kubernetes MCP Server (n8n + Docker + Streamable HTTP)

MCP (Model Context Protocol) server that exposes Kubernetes/DevOps tools via the official `@modelcontextprotocol/sdk`.

Primary use-case here: run **n8n** and this MCP server in Docker, and connect n8n to the MCP server using **HTTP Streamable**.

## Endpoints

- **GET `/health`**: health check
- **GET|POST|DELETE `/mcp`**: MCP **Streamable HTTP** endpoint (recommended for n8n)

Optional (for MCP Inspector / older clients):

- **GET `/sse`**: MCP SSE endpoint (server → client stream)
- **POST `/messages?sessionId=...`**: MCP message endpoint (client → server)

## New Linux system (recommended flow)

This is the “it just works” flow for a fresh Linux machine.

### Prerequisites

- Docker installed and running (`docker info` works)
- Minikube running (docker driver recommended)
- Host has Kubernetes credentials:
  - `~/.kube/config`
  - `~/.minikube/` (needed because many Minikube kubeconfigs reference certs here)

### Steps

1) Pull images

```bash
docker pull docker.n8n.io/n8nio/n8n
docker pull 8sem/kube-mcp-linux:latest
```

2) Run the setup script

```bash
chmod +x scripts/ensure-n8n-mcp.sh
./scripts/ensure-n8n-mcp.sh
```

What the script does:

- Creates a user-defined Docker network `n8n-mcp` (so container-name DNS works)
- Creates and uses a persistent Docker volume `n8n_data` for n8n
- Starts/attaches `n8n` and `kube-mcp-linux` containers to `n8n-mcp`
- If the Docker network `minikube` exists, it also attaches `kube-mcp-linux` to it (so `kubectl` can reach the Minikube API server)

3) Configure n8n MCP node

- Transport: **HTTP Streamable**
- URL:
  - `http://kube-mcp-linux:3000/mcp`

### Quick verification

```bash
curl -sS http://127.0.0.1:3000/health
docker exec n8n sh -lc 'wget -qO- http://kube-mcp-linux:3000/health'
```

## Tools exposed

- `basic_info` (namespace snapshot: pods/services/deployments/hpa)
- `check_namespace_health`
- `check_workload_stability`
- `restart_workload`
- `check_cpu_usage`
- `check_hpa_status`
- `enable_cpu_autoscaling`
- `delete_hpa`
- `pods`, `nodes`, `resources`, `services`, `deployments`, `events`, `logs`
- `heal_pod`, `service_url`, `hpa`, `enable_hpa`, `delete_hpa_by_name`

## Local development (no Docker)

```bash
npm install
PORT=3002 node server.js
```

Test via SSE:

```bash
MCP_URL=http://127.0.0.1:3002 node test-client.js
```

Test via Streamable HTTP:

```bash
node test-streamable-client.js http://127.0.0.1:3002/mcp
```

## Configuration

- `PORT`: server port (default `3000`)
- `KUBECONFIG`: kubeconfig path used by `kubectl`
- `KUBECTL_INSECURE_SKIP_TLS_VERIFY=true`: appends `--insecure-skip-tls-verify` to `kubectl` calls

