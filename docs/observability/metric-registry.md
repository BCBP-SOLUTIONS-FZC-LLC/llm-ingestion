# Metric registry of the Ingestion Service

Tier 3 only (see [README](README.md)). Names are shown without the prefix; the prefix is the emitting
process's identity (`llm_ingestion_` in the API, `llm_ingestion_workers_` in the workers process).
`domain`, `service` and `environment` are on every series and are not listed.

| Metric | Type | Labels | Meaning | Emitted by | Status |
|---|---|---|---|---|---|
| `quarantine_total` | counter | `reason`, `class` | Versions quarantined, counted after the transaction commits; a repeat of the same quarantine is not counted again. `reason` and `class` are the closed lists of LLD 22.2. | the engine (`quarantine_version`), in the workers process | emitted |
| `indexed_unnotified` | gauge | none | `indexed` versions whose `indexed_notified_at` is still null (LLD 15.2, alert AL-7). One writer: the sweep that finds them. | the sweep (not built) | planned |

## Planned metrics and the Tier 1 name they use

These are not declared here. When the stage that emits them is built, each uses the Tier 1 library
metric where the registry has one, and is declared in `src/ingestion/infrastructure/observability/metrics.py`
(and the table above) only where it is unique to ingestion.

| Planned (LLD 15.2) | Tier | Name |
|---|---|---|
| events consumed, by outcome | 1 | `platform_messages_received_total`, `platform_messages_processed_total`, `platform_messages_failed_total` (eventcommon) |
| events published | 1 | `platform_messages_published_total` (proposed in the registry; eventcommon) |
| dead letters, outbox age, queue message age | 1 | `platform_dlq_messages_total`, `platform_dlq_depth`, `platform_queue_depth` (eventcommon; some proposed) |
| dependency latency (key service, R&G, Qdrant, Gateway) | 1 | `platform_dependency_request_seconds` (proposed) |
| time to searchable, per stage, by `slo_class` | 3 | `stage_duration_seconds` (`stage`, `slo_class`) |
| parse failures, embed refusals, verify shortfalls, erase duration | 3 | one counter or histogram each, `reason`/`code` labels from LLD 15.3 |

## Alert to metric map (LLD 15.5)

Alert rules are not written (no cluster yet). When they are, each reads these.

| Alert | Reads |
|---|---|
| AL-3 flagged quarantine | `quarantine_total` by `class` |
| AL-5 dead letters | `platform_dlq_messages_total` / `platform_dlq_depth` |
| AL-7 visibility or role failing | `indexed_unnotified` |
| AL-10 queue or outbox too old | `platform_queue_depth`, the outbox series of eventcommon |
| AL-1, AL-2, AL-4, AL-6, AL-8, AL-9, AL-11 | stage and sweep metrics not yet built |

## Registry requests

None. No `platform_*` or `llm_*` name is proposed by this service. If a stage needs a Tier 2 `llm_*` name
shared with R&G or its workers, it is requested through the observability registry owners, not added here.
