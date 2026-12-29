# Three independent voters

The [workload](takt.yaml) starts three Pods in parallel. Each Pod owns a ReadWriteOnce claim. Set a local SSD StorageClass with delayed binding and persistent node affinity on the claim template before creation, or confirm the default class provides those properties. Schedule on three distinct hosts. Size the volume for all local shards, retained logs, current snapshots and temporary rebuilds. The sample uses 16 data groups and one metadata group. For static HA choose one data group **before first boot**.

Build a Linux image whose entrypoint is the UI-enabled release `taktd` binary. Replace the example image with your immutable image reference. Use an approved init image providing sh and sed. The init container derives the one-based node ID from the StatefulSet hostname. Mount keys read-only. The process runs as UID 10001.

## Identities and reachability

Create Secrets in the deployment namespace from files provisioned by your PKI and secret manager. Use separate roots for peers and public clients. The mounted leaf certificates need client and server authentication usages. Include DNS SANs for `takt-0.takt-peer`, `takt-1.takt-peer`, `takt-2.takt-peer` and, on the public certificate, `takt-client`. The sample shares a certificate per trust domain across the set. For per-Pod identities use a certificate issuer or CSI driver that supplies the matching SAN to each Pod. Clients must resolve the advertised addresses in the same namespace. Substitute fully qualified names and matching SANs before boot for clients elsewhere.

```sh
kubectl create secret generic takt-public --from-file=tls.crt=public.crt --from-file=tls.key=public.key --from-file=ca.crt=public-ca.crt
kubectl create secret generic takt-peer --from-file=tls.crt=peer.crt --from-file=tls.key=peer.key --from-file=ca.crt=peer-ca.crt
kubectl create secret generic takt-access --from-file=control=control.secret --from-file=worker=worker.secret
kubectl apply -f deploy/kubernetes/takt.yaml
kubectl rollout status statefulset/takt
kubectl port-forward pod/takt-0 7234:7234
```

Use nonempty, distinct single-line secret files without trailing newlines. Restrict access to Secrets and Pod port-forward. The flag allowing HTTP bind is needed for kubelet probes. The HTTP listener is plaintext. Use only a protected tunnel or a trusted TLS gateway for operator access. Keep the admin Service private. Pin a browser to one replica for cursor navigation. Readiness measures local application and cluster membership. The headless Service publishes peer DNS before readiness so voters can form a quorum.

The ingress policy assumes an enforcing CNI. Label same-namespace client Pods `takt-client=true`. Prometheus Pods require `takt-scraper=true` and their namespace `takt-monitoring=true`. Restrict label and policy edits. Install [monitor.yaml](monitor.yaml) only with the ServiceMonitor CRD and match the Prometheus selector to that resource. Check the targets before enabling [alerts](../../observability/README.md).

## Operations

Update one voter at a time. The disruption budget requires two available Pods. Wait for all groups to catch up and for three healthy voters before the next restart. Keep the 60-second grace period for transfer, worker drain and stream shutdown. ConfigMap and credential updates need a rolling restart. A planned permanent removal uses the metadata leader's drain and membership commands. Scaling replicas alone cannot change membership. Keep claims tied to their original ordinal and cluster identity. Recover a lost local disk through explicit membership replacement from surviving voters. Never mount a peer's claim or bootstrap a second cluster on the same volumes.
