# deploy

| Path | What it is |
|---|---|
| `pgbouncer/userlist.txt` | the PgBouncer user list of the local compose stack (`make stack-up`) |
| `floci/init-floci.sh` | the buckets, topics and queues made in floci, an AWS emulator (`make floci-up`; dev only, never Proven) |

Not here yet, and why:

| Missing | Why |
|---|---|
| `helm/` (chart, values per environment) | namespace, ServiceAccount, pod label and probes wait on Platform's confirmation (LLD ID-37) and on a real cluster; tracker row A0.11 |
| `irsa/` (the service's IAM role policy) | the role and the buckets it names are Platform's (LLD OQ-2) |
| `grafana/` (the SLO board) and the alert rules | they need metrics from stages that are not built yet (tracker rows A5.9 and A8.4) |
| `model-gateway/`, `peers/` | these are R&G's. We reach the Gateway and the real peers through R&G's stack (`make rg-up`); a copy here would drift |
