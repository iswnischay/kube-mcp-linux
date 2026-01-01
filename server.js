#!/usr/bin/env node

import { randomUUID } from 'node:crypto';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { SSEServerTransport } from '@modelcontextprotocol/sdk/server/sse.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
  isInitializeRequest,
} from '@modelcontextprotocol/sdk/types.js';
import express from 'express';
import { exec } from 'child_process';
import { promisify } from 'util';

const execAsync = promisify(exec);

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
  res.header('Access-Control-Allow-Headers', 'Content-Type, mcp-session-id');
  if (req.method === 'OPTIONS') {
    return res.sendStatus(200);
  }
  next();
});

app.get('/health', (req, res) => {
  res.json({ status: 'healthy', timestamp: new Date().toISOString() });
});

async function executeKubectl(command) {
  try {
    const insecureFlag =
      process.env.KUBECTL_INSECURE_SKIP_TLS_VERIFY === 'true' ? ' --insecure-skip-tls-verify' : '';
    const withFlag = command.trim().startsWith('kubectl ') ? command + insecureFlag : command;
    const { stdout, stderr } = await execAsync(withFlag, {
      env: process.env,
      maxBuffer: 10 * 1024 * 1024,
    });
    if (stderr && !stderr.includes('metric')) {
      console.error('kubectl stderr:', stderr);
    }
    return stdout.trim();
  } catch (error) {
    throw new Error(`kubectl failed: ${error.message}`);
  }
}

function parseKubectlTable(output) {
  const lines = String(output || '')
    .split('\n')
    .filter((l) => l.trim());
  if (lines.length < 2) return [];
  const headers = lines[0]
    .split(/\s{2,}/)
    .map((h) => h.trim().toLowerCase().replace(/[^a-z0-9]/g, '_'));
  return lines.slice(1).map((line) => {
    const values = line.split(/\s{2,}/).map((v) => v.trim());
    const obj = {};
    headers.forEach((h, i) => {
      if (values[i]) obj[h] = values[i];
    });
    return obj;
  });
}

function filterUnhealthyPods(pods) {
  return pods.filter(
    (p) => p.status !== 'Running' || p.ready?.includes('0/') || (p.restarts && Number.parseInt(p.restarts, 10) > 5)
  );
}

function normalizeName(name) {
  return String(name || '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '');
}

function isLikelyPodName(name) {
  const n = String(name || '');
  return /-[a-f0-9]{8,10}-[a-z0-9]{5}$/.test(n) || /-[a-z0-9]{5}$/.test(n);
}

function pickBestFuzzyMatch(searchTerm, candidates) {
  const search = normalizeName(searchTerm);
  if (!search || candidates.length === 0) return null;
  const scored = candidates
    .map((c) => {
      const n = normalizeName(c);
      let score = 0;
      if (n === search) score += 100;
      if (n.startsWith(search)) score += 50;
      if (n.includes(search)) score += 25;
      if (search.includes(n)) score += 10;
      score -= Math.abs(n.length - search.length) * 0.5;
      return { name: c, score };
    })
    .sort((a, b) => b.score - a.score);
  return scored[0]?.score > 0 ? scored[0].name : null;
}

function safeJsonParse(text) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function truncate(text, maxLen) {
  const s = String(text || '');
  if (s.length <= maxLen) return s;
  return s.slice(0, Math.max(0, maxLen - 1)) + '…';
}

function podReady(pod) {
  const conditions = pod?.status?.conditions || [];
  const readyCond = conditions.find((c) => c.type === 'Ready');
  if (readyCond) return readyCond.status === 'True';
  const cs = pod?.status?.containerStatuses || [];
  return cs.length > 0 && cs.every((c) => c.ready === true);
}

function podRestartCount(pod) {
  const cs = pod?.status?.containerStatuses || [];
  return cs.reduce((sum, c) => sum + (c.restartCount || 0), 0);
}

function podReason(pod) {
  const phase = pod?.status?.phase;
  if (phase && phase !== 'Running') return phase;
  const cs = pod?.status?.containerStatuses || [];
  for (const c of cs) {
    const waiting = c?.state?.waiting;
    if (waiting?.reason) return waiting.reason;
    const terminated = c?.state?.terminated;
    if (terminated?.reason) return terminated.reason;
  }
  return null;
}

function summarizePod(pod) {
  return {
    name: pod?.metadata?.name,
    phase: pod?.status?.phase,
    ready: podReady(pod),
    restarts: podRestartCount(pod),
    reason: podReason(pod),
  };
}

function labelSelectorFromObject(obj) {
  const labels = obj?.spec?.selector?.matchLabels || obj?.spec?.selector || null;
  if (!labels || typeof labels !== 'object') return null;
  const parts = Object.entries(labels)
    .filter(([k, v]) => k && v)
    .map(([k, v]) => `${k}=${v}`);
  return parts.length > 0 ? parts.join(',') : null;
}

async function resolveWorkloadTarget(target, ns = 'default') {
  const term = String(target || '').trim();
  if (!term) return { resolved: null, matches: [] };

  const wantPodFirst = isLikelyPodName(term);

  const deploymentsJson = await executeKubectl(`kubectl get deployments -n ${ns} -o json`)
    .then(safeJsonParse)
    .catch(() => ({ items: [] }));
  const servicesJson = await executeKubectl(`kubectl get svc -n ${ns} -o json`)
    .then(safeJsonParse)
    .catch(() => ({ items: [] }));
  const podsJson = await executeKubectl(`kubectl get pods -n ${ns} -o json`)
    .then(safeJsonParse)
    .catch(() => ({ items: [] }));

  const deploymentNames = (deploymentsJson.items || []).map((d) => d?.metadata?.name).filter(Boolean);
  const serviceNames = (servicesJson.items || []).map((s) => s?.metadata?.name).filter(Boolean);
  const podNames = (podsJson.items || []).map((p) => p?.metadata?.name).filter(Boolean);

  const bestDeployment = pickBestFuzzyMatch(term, deploymentNames);
  const bestService = pickBestFuzzyMatch(term, serviceNames);
  const bestPod = pickBestFuzzyMatch(term, podNames);

  const candidates = [
    bestDeployment ? { kind: 'deployment', name: bestDeployment } : null,
    bestService ? { kind: 'service', name: bestService } : null,
    bestPod ? { kind: 'pod', name: bestPod } : null,
  ].filter(Boolean);

  const order = wantPodFirst ? ['pod', 'deployment', 'service'] : ['deployment', 'service', 'pod'];
  const resolved = order.map((k) => candidates.find((c) => c.kind === k)).find(Boolean) || null;

  return {
    resolved,
    matches: candidates.map((c) => ({ kind: c.kind, name: c.name })),
  };
}

async function listPodsForResolvedTarget(resolved, ns) {
  if (!resolved) return [];
  if (resolved.kind === 'pod') {
    const pod = await executeKubectl(`kubectl get pod ${resolved.name} -n ${ns} -o json`).then(safeJsonParse);
    return pod ? [pod] : [];
  }
  if (resolved.kind === 'deployment') {
    const dep = await executeKubectl(`kubectl get deployment ${resolved.name} -n ${ns} -o json`).then(safeJsonParse);
    const selector = labelSelectorFromObject(dep);
    if (!selector) return [];
    const pods = await executeKubectl(`kubectl get pods -n ${ns} -l ${selector} -o json`).then(safeJsonParse);
    return pods?.items || [];
  }
  if (resolved.kind === 'service') {
    const svc = await executeKubectl(`kubectl get svc ${resolved.name} -n ${ns} -o json`).then(safeJsonParse);
    const selector = labelSelectorFromObject(svc);
    if (!selector) return [];
    const pods = await executeKubectl(`kubectl get pods -n ${ns} -l ${selector} -o json`).then(safeJsonParse);
    return pods?.items || [];
  }
  return [];
}

async function findOwningDeploymentNameForPod(podName, ns) {
  const pod = await executeKubectl(`kubectl get pod ${podName} -n ${ns} -o json`).then(safeJsonParse);
  if (!pod) return null;
  const owner = (pod?.metadata?.ownerReferences || []).find((o) => o?.controller);
  if (!owner) return null;
  if (owner.kind === 'Deployment') return owner.name;
  if (owner.kind !== 'ReplicaSet') return null;
  const rs = await executeKubectl(`kubectl get rs ${owner.name} -n ${ns} -o json`).then(safeJsonParse);
  const rsOwner = (rs?.metadata?.ownerReferences || []).find((o) => o?.controller);
  if (rsOwner?.kind === 'Deployment') return rsOwner.name;
  return null;
}

function createMcpServer() {
  const server = new Server(
    {
      name: 'kube-mcp-linux',
      version: '2.0.0',
    },
    {
      capabilities: {
        tools: {},
      },
    }
  );

  server.setRequestHandler(ListToolsRequestSchema, async () => {
    return {
      tools: [
        {
          name: 'check_namespace_health',
          description: 'Namespace health summary (pods + warning events)',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: default)' },
              limit: { type: 'number', description: 'Max failing pods/events returned (default: 10)' },
            },
          },
        },
        {
          name: 'restart_workload',
          description: 'Restart a pod/deployment/service (fuzzy target)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'Pod, deployment, or service name (fuzzy)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['target'],
          },
        },
        {
          name: 'check_workload_stability',
          description: 'Check readiness/restarts for a pod/deployment/service (fuzzy target)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'Pod, deployment, or service name (fuzzy)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
              limit: { type: 'number', description: 'Max pods returned (default: 10)' },
            },
            required: ['target'],
          },
        },
        {
          name: 'check_cpu_usage',
          description: 'CPU/mem usage for matching pods (requires metrics-server)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'Optional: pod/deploy/service to filter (fuzzy)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
              limit: { type: 'number', description: 'Max pods returned (default: 10)' },
            },
          },
        },
        {
          name: 'check_hpa_status',
          description: 'HPA status for a deployment (fuzzy target)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'Deployment/pod/service (fuzzy; resolves to deployment when possible)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['target'],
          },
        },
        {
          name: 'enable_cpu_autoscaling',
          description: 'Create an HPA for a deployment (fuzzy target)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'Deployment/pod/service (fuzzy; resolves to deployment when possible)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
              cpu: { type: 'number', description: 'Target CPU utilization percent (default: 80)' },
              min: { type: 'number', description: 'Min replicas (default: 1)' },
              max: { type: 'number', description: 'Max replicas (default: 10)' },
            },
            required: ['target'],
          },
        },
        {
          name: 'delete_hpa',
          description: 'Delete HPA for a deployment (fuzzy target)',
          inputSchema: {
            type: 'object',
            properties: {
              target: { type: 'string', description: 'HPA/deployment/pod/service (fuzzy; resolves to deployment when possible)' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['target'],
          },
        },
        {
          name: 'basic_info',
          description: 'Basic cluster info for a namespace (pods, services, deployments, hpa)',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: default)' },
              all_namespaces: { type: 'boolean', description: 'If true, query all namespaces (token heavy)' },
              limit: { type: 'number', description: 'Max items per section returned (default: 20)' },
            },
          },
        },
        {
          name: 'pods',
          description: 'List pods (token-optimized summary).',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
              all: { type: 'boolean', description: 'If true, include full pod list even for all-namespaces' },
            },
          },
        },
        {
          name: 'nodes',
          description: 'Node readiness/pressure summary (token-optimized).',
          inputSchema: { type: 'object', properties: {} },
        },
        {
          name: 'resources',
          description: 'Resource usage summary (kubectl top).',
          inputSchema: {
            type: 'object',
            properties: {
              type: { type: 'string', enum: ['nodes', 'pods'], description: 'nodes | pods' },
              ns: { type: 'string', description: 'Namespace for pods' },
            },
            required: ['type'],
          },
        },
        {
          name: 'services',
          description: 'Service summary.',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
            },
          },
        },
        {
          name: 'deployments',
          description: 'Deployment summary.',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
            },
          },
        },
        {
          name: 'logs',
          description: 'Last 20 log lines for a pod.',
          inputSchema: {
            type: 'object',
            properties: {
              pod: { type: 'string', description: 'Pod name' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['pod'],
          },
        },
        {
          name: 'events',
          description: 'Warning events (token-optimized).',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
            },
          },
        },
        {
          name: 'heal_pod',
          description: 'Diagnose a pod and apply safe self-heal actions (delete pod or rollout restart).',
          inputSchema: {
            type: 'object',
            properties: {
              pod: { type: 'string', description: 'Pod name' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['pod'],
          },
        },
        {
          name: 'service_url',
          description: 'Best-effort service URL helper (minikube-aware).',
          inputSchema: {
            type: 'object',
            properties: {
              name: { type: 'string', description: 'Service name (fuzzy)' },
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
            },
            required: ['name'],
          },
        },
        {
          name: 'hpa',
          description: 'List HPAs.',
          inputSchema: {
            type: 'object',
            properties: {
              ns: { type: 'string', description: 'Namespace (default: all namespaces)' },
            },
          },
        },
        {
          name: 'enable_hpa',
          description: 'Create an HPA for a deployment (explicit deployment name).',
          inputSchema: {
            type: 'object',
            properties: {
              deployment: { type: 'string', description: 'Deployment name' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
              cpu: { type: 'number', description: 'Target CPU utilization percent (default: 80)' },
              min: { type: 'number', description: 'Min replicas (default: 1)' },
              max: { type: 'number', description: 'Max replicas (default: 10)' },
            },
            required: ['deployment'],
          },
        },
        {
          name: 'delete_hpa_by_name',
          description: 'Delete an HPA by name (explicit).',
          inputSchema: {
            type: 'object',
            properties: {
              name: { type: 'string', description: 'HPA name' },
              ns: { type: 'string', description: 'Namespace (default: default)' },
            },
            required: ['name'],
          },
        },
      ],
    };
  });

  server.setRequestHandler(CallToolRequestSchema, async (request) => {
    const { name, arguments: args } = request.params;

    try {
      switch (name) {
        case 'check_namespace_health': {
          const ns = args?.ns || 'default';
          const limit = Number.isFinite(args?.limit) ? Math.max(1, Math.min(50, args.limit)) : 10;

          const pods = await executeKubectl(`kubectl get pods -n ${ns} -o json`).then(safeJsonParse);
          const items = pods?.items || [];
          const summarized = items.map(summarizePod);
          const failing = summarized.filter((p) => p.phase !== 'Running' || p.ready !== true);
          const readyCount = summarized.filter((p) => p.ready === true).length;

          const events = await executeKubectl(`kubectl get events -n ${ns} --field-selector type=Warning -o json`)
            .then(safeJsonParse)
            .catch(() => ({ items: [] }));
          const warningEvents = (events?.items || [])
            .slice(-limit)
            .map((e) => ({
              reason: e?.reason,
              object: e?.involvedObject?.name,
              kind: e?.involvedObject?.kind,
              message: truncate(e?.message, 140),
            }))
            .filter((e) => e.reason || e.object || e.message);

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  ns,
                  pods: {
                    total: summarized.length,
                    ready: readyCount,
                    failing: failing.length,
                    failing_pods: failing.slice(0, limit),
                  },
                  warning_events: warningEvents,
                }),
              },
            ],
          };
        }

        case 'restart_workload': {
          const ns = args?.ns || 'default';
          const target = args?.target;

          const { resolved, matches } = await resolveWorkloadTarget(target, ns);
          if (!resolved) {
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({ error: 'No matching pod/deployment/service found', ns, target, matches }),
                },
              ],
              isError: true,
            };
          }

          if (resolved.kind === 'deployment') {
            await executeKubectl(`kubectl rollout restart deployment/${resolved.name} -n ${ns}`);
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({ ns, target, resolved_to: resolved, action: 'rollout_restart_deployment' }),
                },
              ],
            };
          }

          if (resolved.kind === 'pod') {
            const owningDeployment = await findOwningDeploymentNameForPod(resolved.name, ns);
            if (owningDeployment) {
              await executeKubectl(`kubectl rollout restart deployment/${owningDeployment} -n ${ns}`);
              return {
                content: [
                  {
                    type: 'text',
                    text: JSON.stringify({
                      ns,
                      target,
                      resolved_to: resolved,
                      action: 'rollout_restart_deployment',
                      deployment: owningDeployment,
                    }),
                  },
                ],
              };
            }
            await executeKubectl(`kubectl delete pod ${resolved.name} -n ${ns}`);
            return {
              content: [
                { type: 'text', text: JSON.stringify({ ns, target, resolved_to: resolved, action: 'delete_pod' }) },
              ],
            };
          }

          const pods = await listPodsForResolvedTarget(resolved, ns);
          const podName = pods?.[0]?.metadata?.name;
          if (!podName) {
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    ns,
                    target,
                    resolved_to: resolved,
                    error: 'Service has no selector pods (or none found)',
                  }),
                },
              ],
              isError: true,
            };
          }
          const owningDeployment = await findOwningDeploymentNameForPod(podName, ns);
          if (owningDeployment) {
            await executeKubectl(`kubectl rollout restart deployment/${owningDeployment} -n ${ns}`);
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    ns,
                    target,
                    resolved_to: resolved,
                    action: 'rollout_restart_deployment',
                    deployment: owningDeployment,
                  }),
                },
              ],
            };
          }
          await executeKubectl(`kubectl delete pod ${podName} -n ${ns}`);
          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({ ns, target, resolved_to: resolved, action: 'delete_pod', pod: podName }),
              },
            ],
          };
        }

        case 'check_workload_stability': {
          const ns = args?.ns || 'default';
          const target = args?.target;
          const limit = Number.isFinite(args?.limit) ? Math.max(1, Math.min(50, args.limit)) : 10;

          const { resolved, matches } = await resolveWorkloadTarget(target, ns);
          if (!resolved) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ error: 'No matching pod/deployment/service found', ns, target, matches }) },
              ],
              isError: true,
            };
          }

          const pods = await listPodsForResolvedTarget(resolved, ns);
          const summarized = pods.map(summarizePod);
          const failing = summarized.filter((p) => p.phase !== 'Running' || p.ready !== true);
          const totalRestarts = summarized.reduce((sum, p) => sum + (p.restarts || 0), 0);
          const stable = failing.length === 0;

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  ns,
                  target,
                  resolved_to: resolved,
                  stable,
                  pods: {
                    total: summarized.length,
                    failing: failing.length,
                    total_restarts: totalRestarts,
                    sample: summarized.slice(0, limit),
                  },
                }),
              },
            ],
          };
        }

        case 'check_cpu_usage': {
          const ns = args?.ns || 'default';
          const target = args?.target;
          const limit = Number.isFinite(args?.limit) ? Math.max(1, Math.min(50, args.limit)) : 10;

          let allowedPods = null;
          let resolved = null;
          if (target) {
            const resolvedInfo = await resolveWorkloadTarget(target, ns);
            resolved = resolvedInfo.resolved;
            if (resolved) {
              const pods = await listPodsForResolvedTarget(resolved, ns);
              allowedPods = new Set((pods || []).map((p) => p?.metadata?.name).filter(Boolean));
            }
          }

          try {
            const out = await executeKubectl(`kubectl top pod -n ${ns} --no-headers`);
            const rows = out
              .split('\n')
              .map((l) => l.trim())
              .filter(Boolean)
              .map((line) => {
                const parts = line.split(/\s+/);
                return { name: parts[0], cpu: parts[1], memory: parts[2] };
              });

            const filtered = allowedPods ? rows.filter((r) => allowedPods.has(r.name)) : rows;

            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    ns,
                    target: target || undefined,
                    resolved_to: resolved || undefined,
                    count: filtered.length,
                    pods: filtered.slice(0, limit),
                  }),
                },
              ],
            };
          } catch (e) {
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    ns,
                    error: 'Metrics not available (metrics-server may be missing)',
                    detail: truncate(e.message, 200),
                  }),
                },
              ],
              isError: true,
            };
          }
        }

        case 'check_hpa_status': {
          const ns = args?.ns || 'default';
          const target = args?.target;

          const { resolved, matches } = await resolveWorkloadTarget(target, ns);
          if (!resolved) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ error: 'No matching pod/deployment/service found', ns, target, matches }) },
              ],
              isError: true,
            };
          }

          let deploymentName = null;
          if (resolved.kind === 'deployment') deploymentName = resolved.name;
          if (resolved.kind === 'pod') deploymentName = await findOwningDeploymentNameForPod(resolved.name, ns);
          if (resolved.kind === 'service') {
            const pods = await listPodsForResolvedTarget(resolved, ns);
            const podName = pods?.[0]?.metadata?.name;
            deploymentName = podName ? await findOwningDeploymentNameForPod(podName, ns) : null;
          }

          if (!deploymentName) {
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({ ns, target, resolved_to: resolved, error: 'Could not resolve target to a deployment for HPA' }),
                },
              ],
              isError: true,
            };
          }

          const hpas = await executeKubectl(`kubectl get hpa -n ${ns} -o json`).then(safeJsonParse).catch(() => ({ items: [] }));
          const items = hpas?.items || [];
          const matched = items.find((h) => h?.spec?.scaleTargetRef?.name === deploymentName);

          if (!matched) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ ns, target, deployment: deploymentName, hpa: { exists: false } }) },
              ],
            };
          }

          const status = matched?.status || {};
          const spec = matched?.spec || {};
          const cpuTargetV1 = spec?.targetCPUUtilizationPercentage;
          const cpuTargetV2 = (spec?.metrics || [])
            .find((m) => m?.type === 'Resource' && m?.resource?.name === 'cpu')
            ?.resource?.target?.averageUtilization;

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  ns,
                  target,
                  deployment: deploymentName,
                  hpa: {
                    exists: true,
                    name: matched?.metadata?.name,
                    min: spec?.minReplicas,
                    max: spec?.maxReplicas,
                    current_replicas: status?.currentReplicas,
                    desired_replicas: status?.desiredReplicas,
                    cpu_target: cpuTargetV1 ?? cpuTargetV2 ?? null,
                  },
                }),
              },
            ],
          };
        }

        case 'enable_cpu_autoscaling': {
          const ns = args?.ns || 'default';
          const target = args?.target;
          const cpu = Number.isFinite(args?.cpu) ? Math.max(1, Math.min(100, args.cpu)) : 80;
          const min = Number.isFinite(args?.min) ? Math.max(1, args.min) : 1;
          const max = Number.isFinite(args?.max) ? Math.max(min, args.max) : 10;

          const { resolved, matches } = await resolveWorkloadTarget(target, ns);
          if (!resolved) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ error: 'No matching pod/deployment/service found', ns, target, matches }) },
              ],
              isError: true,
            };
          }

          let deploymentName = null;
          if (resolved.kind === 'deployment') deploymentName = resolved.name;
          if (resolved.kind === 'pod') deploymentName = await findOwningDeploymentNameForPod(resolved.name, ns);
          if (resolved.kind === 'service') {
            const pods = await listPodsForResolvedTarget(resolved, ns);
            const podName = pods?.[0]?.metadata?.name;
            deploymentName = podName ? await findOwningDeploymentNameForPod(podName, ns) : null;
          }

          if (!deploymentName) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ ns, target, resolved_to: resolved, error: 'Could not resolve target to a deployment for HPA creation' }) },
              ],
              isError: true,
            };
          }

          const existing = await executeKubectl(`kubectl get hpa -n ${ns} -o json`).then(safeJsonParse).catch(() => ({ items: [] }));
          const existingMatch = (existing?.items || []).find((h) => h?.spec?.scaleTargetRef?.name === deploymentName);
          if (existingMatch) {
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    ns,
                    target,
                    deployment: deploymentName,
                    created: false,
                    reason: 'hpa_already_exists',
                    hpa: { name: existingMatch?.metadata?.name, min: existingMatch?.spec?.minReplicas, max: existingMatch?.spec?.maxReplicas },
                  }),
                },
              ],
            };
          }

          await executeKubectl(
            `kubectl autoscale deployment ${deploymentName} -n ${ns} --cpu-percent=${cpu} --min=${min} --max=${max}`
          );

          const hpas = await executeKubectl(`kubectl get hpa -n ${ns} -o json`).then(safeJsonParse).catch(() => ({ items: [] }));
          const created = (hpas?.items || []).find((h) => h?.spec?.scaleTargetRef?.name === deploymentName);

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  ns,
                  target,
                  deployment: deploymentName,
                  created: true,
                  hpa: created
                    ? { name: created?.metadata?.name, min, max, cpu_target: cpu }
                    : { name: deploymentName, min, max, cpu_target: cpu },
                }),
              },
            ],
          };
        }

        case 'delete_hpa': {
          const ns = args?.ns || 'default';
          const target = args?.target;

          const { resolved, matches } = await resolveWorkloadTarget(target, ns);
          const hpas = await executeKubectl(`kubectl get hpa -n ${ns} -o json`).then(safeJsonParse).catch(() => ({ items: [] }));
          const hpaItems = hpas?.items || [];
          const hpaNames = hpaItems.map((h) => h?.metadata?.name).filter(Boolean);
          const directHpaName = pickBestFuzzyMatch(target, hpaNames);

          let hpaNameToDelete = directHpaName;
          let deploymentName = null;

          if (!hpaNameToDelete) {
            if (!resolved) {
              return {
                content: [
                  { type: 'text', text: JSON.stringify({ error: 'No matching HPA/pod/deployment/service found', ns, target, matches }) },
                ],
                isError: true,
              };
            }

            if (resolved.kind === 'deployment') deploymentName = resolved.name;
            if (resolved.kind === 'pod') deploymentName = await findOwningDeploymentNameForPod(resolved.name, ns);
            if (resolved.kind === 'service') {
              const pods = await listPodsForResolvedTarget(resolved, ns);
              const podName = pods?.[0]?.metadata?.name;
              deploymentName = podName ? await findOwningDeploymentNameForPod(podName, ns) : null;
            }

            if (!deploymentName) {
              return {
                content: [
                  { type: 'text', text: JSON.stringify({ ns, target, resolved_to: resolved, error: 'Could not resolve target to a deployment for HPA deletion' }) },
                ],
                isError: true,
              };
            }

            const matched = hpaItems.find((h) => h?.spec?.scaleTargetRef?.name === deploymentName);
            hpaNameToDelete = matched?.metadata?.name || null;
          }

          if (!hpaNameToDelete) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ ns, target, deployment: deploymentName || undefined, deleted: false, reason: 'hpa_not_found' }) },
              ],
            };
          }

          try {
            await executeKubectl(`kubectl delete hpa ${hpaNameToDelete} -n ${ns}`);
          } catch (e) {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ ns, target, hpa: hpaNameToDelete, deleted: false, error: truncate(e.message, 220) }) },
              ],
              isError: true,
            };
          }

          return {
            content: [
              { type: 'text', text: JSON.stringify({ ns, target, resolved_to: resolved || undefined, deployment: deploymentName || undefined, deleted: true, hpa: hpaNameToDelete }) },
            ],
          };
        }

        case 'basic_info': {
          const allNamespaces = args?.all_namespaces === true;
          const ns = allNamespaces ? null : args?.ns || 'default';
          const limit = Number.isFinite(args?.limit) ? Math.max(1, Math.min(100, args.limit)) : 20;
          const nsFlag = allNamespaces ? '-A' : `-n ${ns}`;

          const podsJson = await executeKubectl(`kubectl get pods ${nsFlag} -o json`).then(safeJsonParse);
          const svcJson = await executeKubectl(`kubectl get svc ${nsFlag} -o json`).then(safeJsonParse);
          const depJson = await executeKubectl(`kubectl get deployments ${nsFlag} -o json`).then(safeJsonParse);
          const hpaJson = await executeKubectl(`kubectl get hpa ${nsFlag} -o json`).then(safeJsonParse);

          const pods = (podsJson?.items || []).map((p) => {
            const s = summarizePod(p);
            if (allNamespaces) s.ns = p?.metadata?.namespace;
            return s;
          });

          const services = (svcJson?.items || [])
            .map((s) => {
              const ports = (s?.spec?.ports || []).map((p) => ({
                port: p?.port,
                targetPort: p?.targetPort,
                protocol: p?.protocol,
                nodePort: p?.nodePort,
              }));
              const item = {
                name: s?.metadata?.name,
                type: s?.spec?.type,
                cluster_ip: s?.spec?.clusterIP,
                ports,
              };
              if (allNamespaces) item.ns = s?.metadata?.namespace;
              return item;
            })
            .filter((s) => s.name);

          const deployments = (depJson?.items || [])
            .map((d) => {
              const specReplicas = d?.spec?.replicas;
              const status = d?.status || {};
              const item = {
                name: d?.metadata?.name,
                replicas: specReplicas,
                ready: status?.readyReplicas || 0,
                available: status?.availableReplicas || 0,
                updated: status?.updatedReplicas || 0,
              };
              if (allNamespaces) item.ns = d?.metadata?.namespace;
              return item;
            })
            .filter((d) => d.name);

          const hpasOut = (hpaJson?.items || [])
            .map((h) => {
              const spec = h?.spec || {};
              const status = h?.status || {};
              const cpuTargetV1 = spec?.targetCPUUtilizationPercentage;
              const cpuTargetV2 = (spec?.metrics || [])
                .find((m) => m?.type === 'Resource' && m?.resource?.name === 'cpu')
                ?.resource?.target?.averageUtilization;
              const item = {
                name: h?.metadata?.name,
                target: spec?.scaleTargetRef?.name,
                min: spec?.minReplicas,
                max: spec?.maxReplicas,
                current: status?.currentReplicas,
                desired: status?.desiredReplicas,
                cpu_target: cpuTargetV1 ?? cpuTargetV2 ?? null,
              };
              if (allNamespaces) item.ns = h?.metadata?.namespace;
              return item;
            })
            .filter((h) => h.name);

          const failingPods = pods.filter((p) => p.phase !== 'Running' || p.ready !== true);

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  scope: allNamespaces ? 'all-namespaces' : ns,
                  pods: { total: pods.length, failing: failingPods.length, items: pods.slice(0, limit) },
                  services: { total: services.length, items: services.slice(0, limit) },
                  deployments: { total: deployments.length, items: deployments.slice(0, limit) },
                  hpa: { total: hpasOut.length, items: hpasOut.slice(0, limit) },
                }),
              },
            ],
          };
        }

        case 'pods': {
          const ns = args?.ns || '--all-namespaces';
          const showAll = ns !== '--all-namespaces' || args?.all === true;
          const cmd = ns === '--all-namespaces' ? 'kubectl get pods --all-namespaces' : `kubectl get pods -n ${ns}`;
          const output = await executeKubectl(cmd);
          const pods = parseKubectlTable(output);
          const unhealthy = filterUnhealthyPods(pods);
          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  total: pods.length,
                  running: pods.filter((p) => p.status === 'Running').length,
                  unhealthy: unhealthy.length > 0 ? unhealthy : null,
                  pods: showAll
                    ? pods.map((p) => ({ name: p.name, ns: p.namespace || ns, status: p.status, ready: p.ready }))
                    : undefined,
                }),
              },
            ],
          };
        }

        case 'nodes': {
          const output = await executeKubectl('kubectl get nodes -o json');
          const data = JSON.parse(output);
          const issues = data.items
            .filter((n) =>
              n.status.conditions.some(
                (c) => (c.type === 'Ready' && c.status !== 'True') || (c.type.includes('Pressure') && c.status === 'True')
              )
            )
            .map((n) => ({
              name: n.metadata.name,
              status: n.status.conditions.find((c) => c.type === 'Ready')?.status,
              issues: n.status.conditions
                .filter((c) => c.type.includes('Pressure') && c.status === 'True')
                .map((c) => c.type),
            }));

          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  total: data.items.length,
                  ready: data.items.filter((n) => n.status.conditions.find((c) => c.type === 'Ready')?.status === 'True').length,
                  issues: issues.length > 0 ? issues : null,
                }),
              },
            ],
          };
        }

        case 'resources': {
          const { type, ns } = args || {};
          let cmd;
          if (type === 'nodes') {
            cmd = 'kubectl top nodes';
          } else {
            cmd = ns ? `kubectl top pods -n ${ns}` : 'kubectl top pods --all-namespaces';
          }
          const output = await executeKubectl(cmd);
          const parsed = parseKubectlTable(output);
          return {
            content: [{ type: 'text', text: JSON.stringify({ type, items: parsed.slice(0, 10) }) }],
          };
        }

        case 'services': {
          const ns = args?.ns || '--all-namespaces';
          const cmd = ns === '--all-namespaces' ? 'kubectl get svc --all-namespaces' : `kubectl get svc -n ${ns}`;
          const output = await executeKubectl(cmd);
          const svcs = parseKubectlTable(output);
          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  count: svcs.length,
                  services: svcs.map((s) => ({ name: s.name, ns: s.namespace || ns, type: s.type, ip: s.cluster_ip })),
                }),
              },
            ],
          };
        }

        case 'deployments': {
          const ns = args?.ns || '--all-namespaces';
          const cmd = ns === '--all-namespaces' ? 'kubectl get deployments --all-namespaces' : `kubectl get deployments -n ${ns}`;
          const output = await executeKubectl(cmd);
          const deploys = parseKubectlTable(output);
          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  count: deploys.length,
                  deployments: deploys.map((d) => ({ name: d.name, ns: d.namespace || ns, ready: d.ready, available: d.available, age: d.age })),
                }),
              },
            ],
          };
        }

        case 'logs': {
          const { pod, ns = 'default' } = args || {};
          const cmd = `kubectl logs ${pod} -n ${ns} --tail=20`;
          const output = await executeKubectl(cmd);
          return {
            content: [{ type: 'text', text: JSON.stringify({ pod, ns, lines: output.split('\n').slice(-20) }) }],
          };
        }

        case 'events': {
          const ns = args?.ns || '--all-namespaces';
          const cmd =
            ns === '--all-namespaces'
              ? 'kubectl get events --all-namespaces --field-selector type=Warning'
              : `kubectl get events -n ${ns} --field-selector type=Warning`;
          const output = await executeKubectl(cmd);
          const events = parseKubectlTable(output).slice(0, 5);
          return {
            content: [
              {
                type: 'text',
                text: JSON.stringify({
                  warnings: events.map((e) => ({
                    ns: e.namespace || ns,
                    reason: e.reason,
                    object: e.object,
                    message: e.message?.substring(0, 80),
                  })),
                }),
              },
            ],
          };
        }

        case 'heal_pod': {
          const { pod, ns = 'default' } = args || {};
          const podJson = await executeKubectl(`kubectl get pod ${pod} -n ${ns} -o json`);
          const podData = JSON.parse(podJson);
          const status = podData.status?.phase;
          const containerStatuses = podData.status?.containerStatuses || [];

          let cause = 'unknown';
          if (
            status === 'CrashLoopBackOff' ||
            containerStatuses.some((c) => c.state?.waiting?.reason === 'CrashLoopBackOff')
          ) {
            cause = 'crash_loop';
          } else if (containerStatuses.some((c) => c.state?.waiting?.reason === 'ImagePullBackOff')) {
            cause = 'image_pull_fail';
          } else if (status === 'Pending') {
            cause = 'scheduling_issue';
          } else if (containerStatuses.some((c) => (c.restartCount || 0) > 5)) {
            cause = 'high_restarts';
          }

          let fixApplied = 'none';
          if (cause !== 'unknown' && cause !== 'image_pull_fail') {
            await executeKubectl(`kubectl delete pod ${pod} -n ${ns}`);
            fixApplied = 'pod_deleted';
            await new Promise((resolve) => setTimeout(resolve, 3000));
          }

          const labels = podData?.metadata?.labels && typeof podData.metadata.labels === 'object'
            ? Object.entries(podData.metadata.labels)
                .map(([k, v]) => `${k}=${v}`)
                .join(',')
            : '';
          const finalPodsCmd = labels
            ? `kubectl get pods -n ${ns} -l ${labels}`
            : `kubectl get pods -n ${ns}`;
          const finalPods = await executeKubectl(finalPodsCmd);
          const finalStatus = parseKubectlTable(finalPods)[0]?.status || 'unknown';

          return {
            content: [{ type: 'text', text: JSON.stringify({ pod, ns, cause, fix_applied: fixApplied, final_state: finalStatus }) }],
          };
        }

        case 'service_url': {
          const { name: svcName, ns } = args || {};
          const searchNs = ns || '--all-namespaces';
          const cmd = searchNs === '--all-namespaces' ? 'kubectl get svc --all-namespaces' : `kubectl get svc -n ${searchNs}`;
          const output = await executeKubectl(cmd);
          const svcs = parseKubectlTable(output);

          const matched = svcs.filter((s) => String(s.name || '').toLowerCase().includes(String(svcName || '').toLowerCase()));
          if (matched.length === 0) {
            return { content: [{ type: 'text', text: JSON.stringify({ error: `No service matching '${svcName}'` }) }], isError: true };
          }

          const results = await Promise.all(
            matched.map(async (svc) => {
              const svcNs = svc.namespace || ns || 'default';
              try {
                const urlOutput = await executeKubectl(`minikube service ${svc.name} -n ${svcNs} --url`);
                return { name: svc.name, ns: svcNs, type: svc.type, url: urlOutput.trim() };
              } catch (e) {
                const ports = String(svc.port_s_ || '')
                  .split(',')
                  .map((p) => p.split(':')[0])
                  .filter(Boolean);
                return {
                  name: svc.name,
                  ns: svcNs,
                  type: svc.type,
                  cluster_ip: svc.cluster_ip,
                  ports,
                  note: 'Use kubectl port-forward or minikube service command',
                };
              }
            })
          );

          return { content: [{ type: 'text', text: JSON.stringify({ matched: results.length, services: results }) }] };
        }

        case 'hpa': {
          const ns = args?.ns || '--all-namespaces';
          const cmd = ns === '--all-namespaces' ? 'kubectl get hpa --all-namespaces' : `kubectl get hpa -n ${ns}`;
          try {
            const output = await executeKubectl(cmd);
            const hpas = parseKubectlTable(output);
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    count: hpas.length,
                    hpas: hpas.map((h) => ({
                      name: h.name,
                      ns: h.namespace || ns,
                      reference: h.reference,
                      targets: h.targets,
                      minpods: h.minpods,
                      maxpods: h.maxpods,
                      replicas: h.replicas,
                    })),
                  }),
                },
              ],
            };
          } catch {
            return { content: [{ type: 'text', text: JSON.stringify({ count: 0, hpas: [] }) }] };
          }
        }

        case 'enable_hpa': {
          const { deployment, ns = 'default', cpu = 80, min = 1, max = 10 } = args || {};
          try {
            await executeKubectl(`kubectl get deployment ${deployment} -n ${ns}`);
          } catch {
            return {
              content: [
                { type: 'text', text: JSON.stringify({ error: `Deployment '${deployment}' not found in namespace '${ns}'`, hint: 'Check deployment name and namespace' }) },
              ],
              isError: true,
            };
          }
          const hpaCmd = `kubectl autoscale deployment ${deployment} -n ${ns} --cpu-percent=${cpu} --min=${min} --max=${max}`;
          try {
            await executeKubectl(hpaCmd);
            await new Promise((r) => setTimeout(r, 2000));
            const verify = await executeKubectl(`kubectl get hpa ${deployment} -n ${ns} -o json`);
            const hpaData = JSON.parse(verify);
            return {
              content: [
                {
                  type: 'text',
                  text: JSON.stringify({
                    success: true,
                    hpa: {
                      name: hpaData.metadata.name,
                      ns: hpaData.metadata.namespace,
                      target_cpu: cpu,
                      min_replicas: min,
                      max_replicas: max,
                      current_replicas: hpaData.status.currentReplicas || 0,
                    },
                  }),
                },
              ],
            };
          } catch (e) {
            if (String(e?.message || '').includes('already exists')) {
              return {
                content: [
                  { type: 'text', text: JSON.stringify({ error: 'HPA already exists for this deployment', hint: `Delete existing HPA first: kubectl delete hpa ${deployment} -n ${ns}` }) },
                ],
                isError: true,
              };
            }
            throw e;
          }
        }

        case 'delete_hpa_by_name': {
          const { name: hpaName, ns = 'default' } = args || {};
          try {
            await executeKubectl(`kubectl get hpa ${hpaName} -n ${ns}`);
            await executeKubectl(`kubectl delete hpa ${hpaName} -n ${ns}`);
            return {
              content: [{ type: 'text', text: JSON.stringify({ success: true, deleted: hpaName, ns, message: 'HPA deleted successfully' }) }],
            };
          } catch (e) {
            if (String(e?.message || '').includes('not found')) {
              return { content: [{ type: 'text', text: JSON.stringify({ error: `HPA '${hpaName}' not found in namespace '${ns}'` }) }], isError: true };
            }
            throw e;
          }
        }

        default:
          throw new Error(`Unknown tool: ${name}`);
      }
    } catch (error) {
      return {
        content: [{ type: 'text', text: JSON.stringify({ error: error.message }) }],
        isError: true,
      };
    }
  });

  return server;
}

// SSE transport (legacy / broad compatibility)
const sseSessions = new Map();

app.get('/sse', async (req, res) => {
  console.log('New SSE connection');
  res.setTimeout(0);

  const transport = new SSEServerTransport('/messages', res);
  const server = createMcpServer();

  const validationError = transport.validateRequestHeaders(req);
  if (validationError) {
    res.status(403).send(validationError);
    return;
  }

  sseSessions.set(transport.sessionId, transport);
  transport.onclose = () => {
    sseSessions.delete(transport.sessionId);
  };
  transport.onerror = (err) => {
    console.error(`SSE transport error (sessionId=${transport.sessionId}):`, err);
  };

  try {
    await server.connect(transport);
    console.log(`MCP server connected via SSE (sessionId=${transport.sessionId})`);
  } catch (error) {
    sseSessions.delete(transport.sessionId);
    console.error('Failed to establish MCP SSE connection:', error);
    if (!res.headersSent) {
      res.status(500).send('Failed to establish SSE connection');
    }
  }
});

app.post('/messages', async (req, res) => {
  const sessionIdRaw = req.query.sessionId;
  const sessionId = typeof sessionIdRaw === 'string' ? sessionIdRaw : undefined;
  if (!sessionId) {
    res.status(400).send('Missing sessionId');
    return;
  }

  const transport = sseSessions.get(sessionId);
  if (!transport) {
    res.status(404).send('Unknown sessionId');
    return;
  }

  try {
    await transport.handlePostMessage(req, res, req.body);
  } catch (error) {
    console.error('Error handling /messages POST:', error);
    if (!res.headersSent) {
      res.status(500).send('Failed to handle message');
    }
  }
});

// Streamable HTTP transport (newer MCP clients)
const httpTransports = new Map();

app.all('/mcp', async (req, res) => {
  try {
    const sessionIdHeader = req.headers['mcp-session-id'];
    const sessionId = typeof sessionIdHeader === 'string' ? sessionIdHeader : undefined;

    let transport;

    if (sessionId) {
      const existingTransport = httpTransports.get(sessionId);
      if (existingTransport instanceof StreamableHTTPServerTransport) {
        transport = existingTransport;
      } else if (existingTransport) {
        res.status(400).json({
          jsonrpc: '2.0',
          error: { code: -32000, message: 'Bad Request: Session exists but uses a different transport protocol' },
          id: null,
        });
        return;
      } else {
        res.status(404).json({
          jsonrpc: '2.0',
          error: { code: -32001, message: 'Not Found: Unknown session' },
          id: null,
        });
        return;
      }
    } else if (req.method === 'POST' && isInitializeRequest(req.body)) {
      transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: () => randomUUID(),
        onsessioninitialized: (newSessionId) => {
          httpTransports.set(newSessionId, transport);
        },
      });

      transport.onclose = () => {
        const sid = transport.sessionId;
        if (sid) httpTransports.delete(sid);
      };
      transport.onerror = (err) => {
        console.error(`Streamable HTTP transport error (sessionId=${transport.sessionId}):`, err);
      };

      const server = createMcpServer();
      await server.connect(transport);
    } else {
      res.status(400).json({
        jsonrpc: '2.0',
        error: { code: -32000, message: 'Bad Request: No valid session ID provided' },
        id: null,
      });
      return;
    }

    await transport.handleRequest(req, res, req.body);
  } catch (error) {
    console.error('Error handling /mcp request:', error);
    if (!res.headersSent) {
      res.status(500).json({
        jsonrpc: '2.0',
        error: { code: -32603, message: 'Internal server error' },
        id: null,
      });
    }
  }
});

const httpServer = app.listen(PORT, () => {
  console.log(`Kube MCP server running on port ${PORT}`);
  console.log(`SSE endpoint: http://localhost:${PORT}/sse`);
  console.log(`Streamable HTTP endpoint: http://localhost:${PORT}/mcp`);
  console.log(`Health check: http://localhost:${PORT}/health`);
});

async function shutdown(signal) {
  console.log(`\nReceived ${signal}; shutting down...`);

  const activeSse = Array.from(sseSessions.values());
  sseSessions.clear();
  const activeHttp = Array.from(httpTransports.values());
  httpTransports.clear();

  await Promise.all(
    [...activeSse, ...activeHttp].map(async (t) => {
      try {
        await t.close();
      } catch {
        // ignore
      }
    })
  );

  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 2000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

