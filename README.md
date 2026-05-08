# My Reloader Controller

A minimalist, high-performance Kubernetes Controller built in Go that automatically triggers rolling updates for Deployments when their associated Secrets or ConfigMaps change.

## 🚀 Purpose

In standard Kubernetes, updating a Secret or ConfigMap does not automatically restart the Pods that consume them. This means applications often continue running with stale configuration. This Reloader solves that by monitoring resources and ensuring Pods are always in sync with their latest configuration.

## ✨ Key Features (v7.4)

- **SHA256 Content Hashing**: Uses cryptographic fingerprints to detect actual data changes, preventing unnecessary restarts on routine API syncs.
- **Dual-Path Monitoring**:
    - **Resource Watches**: Reacts instantly when a Secret/ConfigMap is updated.
    - **Deployment Watches**: Validates hashes upon controller startup or when new apps are deployed, solving race conditions during synchronization.
- **Deduplication via WorkQueue**: Uses a typed WorkQueue to batch multiple rapid changes into a single, clean rollout.
- **Complete Resource Support**: Monitors `env`, `envFrom`, and `Volumes` across both standard `Containers` and `InitContainers`.
- **Safety First**: Opt-in only via annotation (`reloader.heintze.se/auto: "true"`) to protect system-critical workloads.
- **Production Ready**:
    - Graceful Shutdown handling (`SIGTERM`/`SIGINT`).
    - Context timeouts for all API operations.
    - Support for both In-Cluster and Local (`kubeconfig`) authentication.
    - Structured Logging via `slog`.

## 🛠 Tech Stack

- **Language**: Go 1.26+
- **Libraries**: `k8s.io/client-go` (v0.36.0)
- **Architecture**: Shared Informers, WorkQueues, and Content-based Change Detection.

## 📋 Usage

### 1. Requirements
- A running Kubernetes cluster (Kind, Minikube, or Cloud).
- Go installed locally (for dev mode).

### 2. Prepare your Deployment
Add the reloader annotation to your Deployment manifest:

```yaml
metadata:
  name: my-app
  annotations:
    reloader.heintze.se/auto: "true"
```

### 3. Run the Controller
Local development mode:
```bash
# Standard logging
go run main.go

# Debug logging enabled
DEBUG=true go run main.go
```

## 🏗 Architecture Detail: The "Perfect" Sync

Unlike simpler controllers that only listen for `UPDATE` events, this reloader implements a two-way validation strategy:
1. It watches for changes in configuration resources.
2. It simultaneously validates the configuration of every incoming Deployment.

By comparing the SHA256 hash of the cluster's data with a specialized annotation on the Deployment (`reloader.heintze.se/Secret-<name>-hash`), it guarantees **Eventually Consistent** configuration state without the fragility of event-only systems.

---

*Ideal for multi-tenant architectures where configuration consistency across hundreds of deployments is critical.*