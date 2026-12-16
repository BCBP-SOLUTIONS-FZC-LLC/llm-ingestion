# IAM's real services for the Ingestion Service (compose profile `iam`)

`make iam-up` starts IAM's real org-membership service and what it needs. The Ingestion Service calls its
route I-17 (`GET /api/v1/internal/tenants/{id}/plan-context`) before a tenant purge (LLD ID-38). Nothing
here is ours: no stand-in, no stub.

| service | image (pinned by digest in `docker-compose.yml`) | source commit |
|---|---|---|
| `iam-org-membership` (host port 28181, `ING_IAM_PORT`) | `ghcr.io/bcbp-solutions-fzc-llc/iam-org-membership:main` `sha256:762024ec...` | `d29eb10` (IAM PR #84) |
| `iam-catalog-admin` | `ghcr.io/bcbp-solutions-fzc-llc/iam-catalog-admin:main` `sha256:b78ede33...` | `6d8a202` |
| `iam-postgres` | `postgres:17` | |
| `iam-valkey` | `valkey/valkey:9.2-alpine` | |
| `iam-floci` | `floci/floci:2.1.0-compat` | |

- **Provenance.** The images, digests, settings and the files under `vendor/` are copied from
  `llm-retrieval-generation`'s `peers` profile (`deploy/peers/`), cut down to these two IAM services
  (`init/00-databases.sh` and `init/00-floci.sh` are subsets of R&G's). The `vendor/` files are byte for byte
  the same as R&G's, which took them from the pinned IAM commits. To move to a newer IAM, take R&G's new
  digests and files; do not edit `vendor/`.
- **Ports.** 28181 on the host, so it runs beside R&G's own peer on 18081. Everything else stays on the
  compose network.
- **GHCR.** The two IAM images are private and publish linux/amd64 only: `docker login ghcr.io` once with a
  token that can read packages. Docker Desktop on Apple Silicon runs them under emulation.
- **Use.** `make iam-up`, then `make test-peers` or `make test-ci`; `make iam-down` stops only these services;
  `make stack-down` stops the whole project.
