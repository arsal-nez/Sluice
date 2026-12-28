# Deploying Sluice to Kubernetes (kind / minikube)

A single Helm chart (`sluice`) deploys the gateway edge plus bundled Kafka, Postgres
and Redis for a self-contained cluster demo. For production, set
`postgres.enabled=false` / `redis.enabled=false` / `kafka.enabled=false` and point the
env URLs at managed services.

## Prerequisites

- `kind` (or `minikube`), `kubectl`, `helm`

## Quick deploy on kind

```bash
kind create cluster --name sluice

# Option A: build locally and load into kind (no registry needed)
docker build -t sluice-gateway-core:dev services/gateway-core
kind load docker-image sluice-gateway-core:dev --name sluice

helm install sluice ./deploy/helm/sluice \
  --set image.repository=sluice-gateway-core \
  --set image.tag=dev \
  --set-string secrets.masterKey="$(openssl rand -base64 32)" \
  --set-string secrets.webexWebhookSecret="your-webhook-secret"

# Option B: use the image CI pushed to GHCR (public)
helm install sluice ./deploy/helm/sluice \
  --set-string secrets.masterKey="$(openssl rand -base64 32)" \
  --set-string secrets.webexWebhookSecret="your-webhook-secret"
```

## Verify

```bash
kubectl get pods -l app.kubernetes.io/instance=sluice -w
kubectl port-forward svc/sluice-gateway-core 8080:8080
curl http://localhost:8080/actuator/health
```

## Per-environment values

```bash
helm upgrade --install sluice ./deploy/helm/sluice -f values-staging.yaml
```

## Notes

- Storage uses `emptyDir` (ephemeral) for the demo. Swap for PVCs in production.
- The single-node Kafka is KRaft mode (no ZooKeeper), matching docker-compose.
- `secrets.masterKey` is **required** (base64 32 bytes) — the gateway refuses to start
  without it (tenant-secret encryption key).
