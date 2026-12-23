# Ingestion Service: contracts register

| Field | Value |
| :--- | :--- |
| Service | Ingestion Service (repository `llm-ingestion`, workers in `llm-ingestion-workers`; D-9) |
| Owner | Amaan |
| Status | Working draft. A table for every peer is written: Tender, R&G, IAM, Worker Pool and Platform, Model Gateway, Domain Profile. Nothing is confirmed by a peer yet |
| Rule | A row is a fact only if it cites the peer's own document with its version and a section or line. Anything else is marked **open**, with an owner. Nothing here rests on chat |

## 0. Sources read for this register

| Peer document | Version | Where | Lines read |
| :--- | :--- | :--- | :--- |
| Tender Service LLD | v0.17 | `~/Downloads/tender_service.md` | 6.1 (7976-8020), 6.2.1.10 (8147), 6.2.1.17 (8238), 6.2.2 (8464-8642), 6.3 (8975-9049), 7.2.10 to 7.2.12 (9654-9682), 7.2.19 (9762-9777), 16.11 (13103-13118), table `ingest_state` (2534) |
| Tender HLD | v0.15 | `~/Downloads/tender_hld 9.md` | TND-D121 (5975), TND-Q51 (6071), outbound catalogue 13.5 (4769 to 4770) |
| R&G LLD | rev 2.188 on `main` (the local file also holds uncommitted work; the local diff of 9 added and 6 removed lines contains no line with `C-I`, checked by `git diff`) | `~/Xpert-PMS/LLM/llm-retrieval-generation/docs/lld/llm-lld-retrieval-generation-service.md` | 2283-2320, 2974-3073, 4378-4433, 4822-4900, 6179-6181, 5969 (OQ-41) |
| R&G built contract | as checked in | `docs/swagger/swagger.json`, `api/asyncapi.yaml` | internal routes, `DocumentPurged` |
| HLD | v0.35 branch checkout | `~/Xpert-PMS/LLM/llm-hld/LLM-HLD.md` | queue rows 2051-2062, 2171-2177, 2255 |
| Parsing tools | general-knowledge comparison, written without web access (its own header) | `~/Downloads/document-parsing-tools.md` | whole file (206 lines); the TL's choice of free and open-source parsing is the owner's report of a discussion, not written |
| Worker Pool LLD | rev 0.21 on `main` (3b1a7e1); rev 0.23 on R&G's local branch `fix/rp-retest-batch-1`, **not merged** | Repository `llm-retrieval-generation-workers`. On `main` the file is `docs/lld/llm-lld-workers-service.md`; R&G's local branch renames it to `docs/lld/llm-lld-retrieval-generation-workers-service.md` (seen in R&G's local folder; cite the new name only after the merge). The old folder name `llm-workers` is retired (HLD v0.37) | The line numbers 248, 1458, 1473 and 1573 are from rev 0.18 and were not re-checked at rev 0.21 |
| Old Ingestion LLD | v0.60 (quarry only) | `docs/legacy/LLD_Ingestion_v0.60.md` | lines named per row |

Rows in this register record what was read when the register was written (LLD rev 0.3 to 0.9). Current upstream versions, as the LLD at rev 0.13 cites them: HLD v0.37 (commit b9b2779; R&G's local, unmerged v0.38 is noted where it differs), R&G LLD rev 2.200 (R&G's local, unmerged branch `fix/rp-retest-batch-1`, commit 7fbd2fc; merged `main` is rev 2.193, commit 9d88016), Worker Pool LLD rev 0.21 merged (commit 3b1a7e1, engine tag `engine-v1.7.0`) and rev 0.23 local, unmerged. The Worker Pool repository is now `llm-retrieval-generation-workers` (the table above shows its old directory name `llm-workers`). R&G's commit 7fbd2fc is local and not merged (the merge waits for the TL); the LLD cites its file lines and says so, and every cite is checked again when it merges. Where a row below is superseded, it says so in its own status cell.

## 1. Tender (owner: Haroon)

Envelope: Tender uses the platform `Envelope[T]`; `source = "tender-service"`; dedup on `(event_id, consumer)`; the library dead-letters at the fourth receive; a decode or schema failure goes straight to the dead-letter queue (Tender LLD §6.1, lines 7978-7990).

### 1.1 Tender to Ingestion, on `tender-llm-ingestion-q`

Queue name: Tender HLD TND-D121 (line 5975) and Tender LLD §6.2.2 (8475). Subscription filters on `EventType`, one dead-letter queue per queue (Tender LLD 8976, shape of Tender's own queues; Ingestion's own queue is Platform's to provision, open).

| Event | Payload (Tender's names) | What Ingestion does | Where the old LLD differs (v0.60 lines) |
| :--- | :--- | :--- | :--- |
| `TenderDocumentVersionReceived` (§6.2.2.1, 8466) | `tender_id` (optional, absent for a tenant-level version), `document_id`, `document_version_id`, `version_number`, `object_key`, `object_version_id`, `wrapped_data_key`, `data_key_version`, `media_type`, `extension` (optional), `size_bytes`, `sha256`, `claimed_role`, `role_confidence`, `role_set_by_person`, `role_version`, `tender_restricted`, `duplicate_of_version_id` (optional), `is_replacement`. No file name. Ordering key: Tender id, or tenant id for a tenant-level version | Unwrap the key in the transit engine, read the object by its version, decrypt, parse. A duplicate carries the original's id, object and key. A tenant-level version is filed in the tenant's collection (§7.2.19 step 6, 9773) | Old list is a provisional one with `source_bytes_ref`, `filename`, `content_type`, `document_role`, `trace_id` (1212). Says the event carries no wrapped key, `kek_version` (1212, 1884, 2018-2022). Intake rejects a trigger without `filename`, `content_type`, `tender_id` (1943), so every real trigger fails. No `object_version_id` design (1897). No tenant-level version, no `duplicate_of_version_id`, no `is_replacement` (not mentioned anywhere: zero hits). Names `tender_restricted` as not on the trigger (6848) |
| `TenderDocumentClassified` (§6.2.2.2, 8479) | `tender_id`, `document_id`, `document_version_id`, `document_role`, `role_source` (claim, proposal, person), `role_confidence`, `role_version`. Written when Tender reconciles an Ingestion proposal | Keep the role with the highest `role_version` | Old LLD uses this name for a role-only event that Tender sends (1212, 1230). Close in effect, different in meaning: Tender sends it as the result of a proposal |
| `TenderDocumentRoleCorrected` (§6.2.2.3, 8492) | `tender_id`, `document_id`, `document_version_id`, `document_role`, `role_version`, `corrected_by` | Apply corrections in `role_version` order; re-index; then call R&G C-I6 (R&G LLD 3036) | Struck out of the old LLD's inbound list and replaced by `TenderDocumentClassified` (1230) |
| `TenderDocumentDeleted` (§6.2.2.4, 8505) | `tender_id`, `document_id`, `document_version_id`, `deleted_reason` (person, moved, handover_rejected, handover_expired) | Hide the version from search (keep it); then C-I6 (R&G LLD 3036) | Old LLD has it (1230) but marks it "assumed (OI-84)": a view from chat |
| `TenderDocumentRestored` (§6.2.2.5, 8518) | `tender_id`, `document_id`, `document_version_id` | Show the version again; then C-I6 | Same as above |
| `TenderDocumentPurged` (§6.2.2.6, 8531) | `tender_id` (optional), `document_id`, `document_version_id`, `version_number`. Tender deletes the object before it sends this | Erase derived data; answer `DocumentPurged` | Old LLD says expiry erase is Ingestion's own trigger and "not a Tender message called `TenderDocumentPurged`" (1259) |
| `TenderRestricted` (§6.2.1.10, 8147) | `tender_id`, `chain_seq`. Queues include `tender-llm-ingestion-q`. "Ingestion and Retrieval move the Tender to its own corpus" | Move the tender's points into its own collection (R&G calls C-I7 on us; see §2.2). Whether Ingestion acts on the event or on C-I7 only is **open** | Old LLD treats `TenderRestricted` as Retrieval's event only (1581, 6848) and defers promotion |
| `TenderPurged` (§6.2.1.17, 8238; Tender HLD 4769) | `tender_id`. "The LLM subsystem purges its live copies of the Tender's derived data" | Erase the whole tender's derived data. R&G moves the collection to `purging` on the same event and expects Ingestion to read placement through C-I2 (R&G LLD 4427) | Old LLD calls it "provisional" `TenderPurged` (1230, 4429) with open items OI-80, OI-135 |
| `POST /internal/reindex/{document_version_id}` (§16.11, 13107; use case §7.2.11, 9664) | Header: system caller. No body. Tender's own version id. 5 s timeout, no retry | `202` and re-index a quarantined version. `409` when not quarantined or a re-index is running; Tender maps `409` to `INGESTION_REFUSED`, `5xx` or timeout to `INGESTION_UNAVAILABLE` (13111-13117) | Old LLD §6.4a (1300): `409` outside `quarantined`, `409` on a running request. Matches. `202` not found in the old text (not verified) |

### 1.2 Ingestion to Tender, on `llm-document-tender-q` (topic `llm.document.events`, consumer key `llm_document`)

Source: Tender LLD §6.2.2.13 (8622-8630), §6.3.1 (8992-8993), §7.2.12 (9674-9681). **Tender's LLD names these events and the fields it uses, but gives no payload table for them.** Fields below are what the handler reads; the schema is open (Tender message, question 2).

| Event | What Tender reads | What Tender does | Where the old LLD differs |
| :--- | :--- | :--- | :--- |
| `DocumentReceived` | `document_version_id` (Tender's, echoed), `collection_id` | Stores `collection_id` on the Tender once | Old LLD has the event (130) but stores no Tender version id to echo (review F, not re-checked here) |
| `DocumentClassificationProposed` | `document_version_id`, a role, a confidence, a role version (field names not given) | Reconciles against the stored role; a role set by a person is never changed; may publish `TenderDocumentClassified` | **Not in the old LLD** (zero hits). The old LLD says Ingestion has no classifier (D-LLD-11). Tender HLD §9.3 (lines 3706 to 3709) also expects a proposal when the claimed role is unknown. Decision 11 |
| `DocumentIndexed` | `document_version_id`, echoed `role_version` | Moves to Indexed; sets `role_reindexed_version` when higher; a duplicate whose bytes were already indexed goes from Received to Indexed at once (9678) | Old LLD has the event (130). Echo of `role_version` not verified |
| `DocumentQuarantined` | `document_version_id`, `reason`, `stage` (optional), `failure_count` | Moves to Quarantined; the count never decreases | Old reason codes (1254) not compared with Tender's `reason` string |
| `DocumentPurged` | `document_version_id` (Tender maps by it); R&G reads `document_id`, `document_version` (integer), `collection_id` (R&G asyncapi lines 748-770) | Tender only records that the derived data is gone | Old LLD has the event (130) |
| `DocumentSuperseded` | none | Tender records it and ignores it | Old LLD has the event (130) |

One event, two consumers (Tender and R&G) read different keys of `DocumentPurged`. The new schema must carry all of them. **Open** (Tender message, question 2).

### 1.3 Facts Tender's LLD leaves to the Ingestion HLD

Tender LLD open item B12 (lines 886, 9764, 13118): upload path, encryption and key handover, scanning, handover contract, events, size limits "stay open until the Ingestion HLD is final". Tender HLD TND-Q51 (6071): "Position stated", owner Ingestion, not closed.

### 1.4 Tender HLD v0.15 against Tender LLD v0.17 (checked by grep and line reads)

Tender's own two documents disagree on the handover. The LLD is newer and more detailed; the HLD is the upper document. Tender must say which holds.

| Point | Tender HLD v0.15 | Tender LLD v0.17 |
| :--- | :--- | :--- |
| Key on the handover | No `wrapped_data_key` or `data_key_version` anywhere (0 matches). §9.3 (3699): the object-storage encryption binding holds the context; TND-Q33 (6053, closed): "the Tender Service presents no credential". The handover names the object and `object_version_id` (3695) | The event carries `wrapped_data_key` and `data_key_version`; Ingestion unwraps through the transit engine (6.2.2.1, 8472-8477; §16.11 point 2, 13115) |
| Duplicates, replacements | No `duplicate_of_version_id` or `is_replacement` (0 matches). Duplicates are recognised "by the ingestion path" (3741) | Tender detects and sends `duplicate_of_version_id` (8472) |
| Ingestion event names | Names `DocumentPurged` only (6131); the stream carries "progress and terminal state, quarantine included" (4879) | Names five types (8627) |

Agrees: `TenderRestricted` and `TenderPurged` go to `tender-llm-ingestion-q` (HLD 4769-4770), `TenderDocumentPurged` too (4774), `llm-document-tender-q` as the return queue (4845), `tender_restricted` on the handover (3718, not re-read by me).

Consequence for us: the key handover and duplicate handling cannot be called settled by two documents. Tender confirms in writing (Tender message, new question 9).

## 2. Retrieval and Generation (owner: Amaan, same person as Ingestion's owner)

R&G is our own service, so these are checked against the R&G repository's built contract as well as the LLD. Auth: internal routes are "trusted for authentication only" and stay under row security (R&G LLD AUTH-4, 2229). The caller identity for Ingestion is **open** (R&G LLD 6181 says Ingestion's "service principal"; no document names it).

### 2.1 Ingestion calls R&G

| Route | Request | Response and errors | When Ingestion calls it | Where the old LLD differs |
| :--- | :--- | :--- | :--- | :--- |
| C-I1 `POST /api/v1/internal/collections/resolve` (R&G LLD 2289, 2974-3017; swagger) | `tender_id` (required), `tender_restricted` (optional boolean). Header `x-tenant-id` | `200` row existed, `201` created, same body: `collection_id`, `physical_collection`, `shard_key`, `type`, `knowledge_level`, `status` (`active` or `provisioning` only), `active_index_generation`, `purge_epoch`, `restricted`, `record_version`. `400`, `401`, `409 COLLECTION_FROZEN` (hold and retry), `409 COLLECTION_SLOT_UNAVAILABLE`, `410 COLLECTION_PURGING` (discard), `409 COLLECTION_NOT_PROVISIONED`, `503 SCOPE_STORE_UNAVAILABLE` | On every document it takes in, before it writes | Old LLD lists neither `COLLECTION_SLOT_UNAVAILABLE` nor the `409` split (review F). R&G LLD 2996 still says Tender's event has no `tender_restricted`; Tender v0.17 has it (8472). **R&G's own text is stale on this**; fix on our side |
| C-I2 `GET /api/v1/internal/collections/{id}` (2290) | none | `200` with the same placement body, in every status including `purging`; `404` after the row is deleted | To find the vectors to delete (purge, tenant purge) | Old LLD reads placement differently (not compared) |
| C-I6 `POST /api/v1/internal/collections/{id}/purge-epoch` (2293, 3036) | none, atomic increment | `200 {purge_epoch}`; `404` | After a hide, a restore, a role correction, or a purge that sends no `DocumentPurged`. **Not** on the `DocumentPurged` path: R&G bumps the epoch itself (3036) | Old LLD calls it after role correction (v0.57 row, line 87); hide and restore not compared |
| C-I8 `POST /api/v1/internal/collections/{id}/migration-result` (2295, 3038-3058) | `migration_id`, `result` (`complete` or `failed`), `points_copied` (on complete), `reason` (on failed, 1 to 256 chars). `{id}` is the target | `200` with `status` and `record_version`; `409 MIGRATION_MISMATCH`, `409 MIGRATION_INCOMPLETE`; idempotent on `migration_id` | After a promotion copy | Old LLD defers it ("later, no date") |
| C-I3, C-I9 (2298) | reserved, not specified | none | Only when generations are built later | Not cited in the old LLD (fine for now) |
| C-I4 (2291, 6181) | `record_version` | **Ingestion calls it, for a collection's first activation.** R&G LLD 6181 lists C-I4 among the "routes of ours that Ingestion calls", and a new tender collection stays `provisioning` and outside every search until its first activation (R&G LLD 1613, SCOPE-11 at 3254). `200` with `{active_index_generation, previous, record_version}`; `409 OPTIMISTIC_LOCK_CONFLICT`, `409 GENERATION_NOT_VERIFIED`, `409 MIGRATION_INCOMPLETE`, `404` | After the first version of a collection is committed and visible | **Correction:** the first draft of this register and of the LLD said Ingestion does not call C-I4. That was wrong |
| C-I5 (2292) | none | Retention policy; "no caller" at launch | none now | Matches |

### 2.2 R&G requires of Ingestion (Ingestion hosts these; paths and shapes are Ingestion's to define)

| Route | What R&G says (source) | What Ingestion must provide |
| :--- | :--- | :--- |
| C-I7 copy points | Asynchronous. Request: `migration_id`, `tenant_id`, `tender_id`, source and target collection ids, target `index_generation`. Returns at once; result goes back on C-I8. Idempotent on `(source, target)` and on `migration_id`. Copy re-stamps `collection_id` and `index_generation` (2294, 4893). Timeout seen by R&G: 5 s to accept, 3 retries (5362) | A route that accepts and returns; a copy job; a catch-up copy for documents that arrive while it runs; the C-I8 report. R&G checks `points_copied` against what it counts in the source (3058) |
| C-I10 delete source points | Delete by filter on `tender_id` and the source collection id, with the shard key. Safe to repeat. After cutover (2296, 4896) | A delete route and a job. Without it the restricted content stays readable from shared placement (2296) |

**Open on R&G's side, per OQ-41 (5969):** the write fence at cutover; the copy timeout; "the rule that lets a version's `collection_id` change, which is Ingestion's LLD to write". R&G's text says Ingestion "has them on its list after launch, no date" (4896, 6181). That came from the old LLD and is not a written commitment of the new one.

### 2.3 R&G consumes from Ingestion

| Event | Queue | Fields R&G reads | Source |
| :--- | :--- | :--- | :--- |
| `DocumentPurged` | `llm-document-rag-q` on `llm.document.events` | `document_id` (uuid), `document_version` (integer), `collection_id` (uuid), `event_id`; `tenant_id` optional in the schema. Means "erased for good", not "marked deleted" (4394) | R&G LLD 4382, 4394; `api/asyncapi.yaml` 748-770 |
| `DocumentVisibilityChanged` (sixth event, deviation 36 of the LLD) | `llm-document-rag-q` on `llm.document.events` | required: `tenant_id`, `collection_id`, `document_id`, `document_version_id`, `is_current`, `reason` (`hidden`, `shown`, `superseded`, `revived`, `role_corrected`), `changed_at`; optional: `tender_id`, `index_generation`, `document_version`, `role_version`; replaces the C-I6 calls once R&G consumes it (R&G rev 2.192 §5.7.16a, line 3069: agreed, consumer planned, not built). Not in the HLD's five (deviation 36) | LLD §11.3, `api/asyncapi.yaml` |

### 2.4 Tenant-level documents: the route exists (this was a gap)

Tender sends tenant-level versions (no `tender_id`) to be filed "in the tenant's collection" (Tender LLD 9773). R&G C-I1 requires `tender_id` (R&G LLD 2998) and no call returned a tenant collection. **Resolved by R&G's reply of 15 December 2026:** C-I1 accepts the `TENANT_WIDE` sentinel as `tender_id` and returns the tenant's own `tenant` collection (`201` on the first call, `200` after; created active, `restricted` always false, no C-I4 step). Ingestion writes the sentinel on every tenant-level chunk, point and view row and keeps `NULL` on the version row (LLD 7.2); it is tested against R&G's real service (`tests/integration/test_tenant_level.py`). Tender confirmed that every member of the tenant may read every library document, and that vendor prequalification is the only other tenant-level kind and is never sent.

## 3. IAM (owner: Sharmila)

Sources: `~/Xpert-PMS/IAM/iam-org-membership/api/asyncapi.yaml` (A) and `docs/lld/iam-lld-org-membership-service.md` (L). R&G LLD 4390 cites `IAM/OAM_asyncapi.yaml`; no file of that name exists on this machine, the real file is `api/asyncapi.yaml` (R&G citation to fix, owner Amaan). Lines below checked by reading them.

| Item | Contract | Source | Where the old LLD or HLD differs |
| :--- | :--- | :--- | :--- |
| Event Ingestion consumes | `TenantMembershipsPurged`, only. IAM lists Ingestion as a "proposed" subscriber, "name TBD (OI-82)", filter `TenantMembershipsPurged` | A:715; L:2307; L:33 | Old LLD names it too; wire format open (OI-83). Ingestion is not named for `TenantStateChanged` anywhere in IAM |
| Payload | `tenant_id` (uuid, required); `actor_id` (uuid, optional); extra fields allowed | A:3963-3977 | Not compared |
| Envelope | Top-level `id`, `type`, `subject`, `source`, `tenant_id`, `time`, `specversion`, `actor`; body under `data`; `id` is the dedup key | A:3290-3312 (agent report, not re-read by me) | |
| Topic and queue | SNS topic `iam-membership-events` (A:616-617), written `iam.membership.events` in L and R&G. Filter on message attribute `EventType`. Queue and dead-letter queue are the LLM team's to create (L:33); IAM convention is `<queue>-dlq`, `maxReceiveCount` 5 | A:618-621, A:696-707 | HLD gives no Ingestion queue name for it (HLD 2062 shows `membership-rag-q`, proposed, for R&G). Open: Ingestion's queue name, Platform |
| Queue security | Every subscribing queue must carry a resource policy with `aws:SourceArn` equal to the topic ARN. IAM calls this the only authenticity check | A:719-731 (agent report) | New LLD must state it |
| When sent | When a consumed lifecycle event moves a tenant to `offboarded` (paid offboarding), and when the trial clean-up job hard-deletes a tenant. Sent through IAM's outbox | A:2291-2293; L:2268 | Old LLD OI-79 (purge versus offboarding) answered on our side |
| Order and duplicates | At-least-once, standard queue, no order guarantee, no per-tenant version | A:707, A:652-662 (agent report) | Ingestion must be idempotent on `id` |
| Who cleans what | IAM wipes only its own database. Services with their own stores cascade themselves; Ingestion is named in IAM's registry | A:2294-2297, A:715 | |
| Not found in IAM | Any time delay between `offboarded` and the purge event; any rule on the order of Ingestion's own cleanup | | Open question, owner Sharmila |

Open for IAM (Sharmila): confirm the queue name and filter for Ingestion (OI-82), and that IAM sends `TenantMembershipsPurged` for a trial hard-delete as well (A:425 agent report).

## 4. Worker Pool and Platform (owners: Worker Pool team; Platform)

Sources: Worker Pool LLD rev 0.18 (W), HLD v0.36 (H), `llm-workers/pyproject.toml` (read at those versions; see the note under section 0 for the current ones). Lines marked * were read by me; the rest come from a subagent report and are not re-read.

| Item | What the documents say | Source | Status for Ingestion |
| :--- | :--- | :--- | :--- |
| Engine pattern to copy | Engine stays in the R&G repo; `llm-workers` imports it as a pinned git tag `engine-v1.6.0`. Activities import the engine's public API only; no SQL or raw drivers in `llm-workers` | `llm-workers/generation/pyproject.toml:31`*; W LW-1, WD-2 to WD-4 (W:283-308) | Fact. Ingestion offers the same: an engine API under a tag |
| Ingestion in the workers repo | Workspace root lists `members = ["generation"]`; "`ingestion/` joins later (D-4, I-1)" | `llm-workers/pyproject.toml:7-9`*; W:1473*, W:1573* | Was open. Now **answered "no"** (D-2, LLD OQ-3): the Ingestion workers have their own repository, `llm-ingestion-workers` |
| Ingestion browser events | I-2: does Ingestion publish events for a browser; the gateway routes none now | W:1574* | Open, owner Ingestion |
| Where ingestion activities live | HLD §18.2: API, activities and corpus migrations in `llm-ingestion-service`; workflow definitions and registration in `llm-workers`. Worker LLD D-4 reads the HLD as "one repository" | H:2611-2624 (heading at 2611*); W:1473* | Was a discrepancy. **Settled** by D-2: HLD v0.36 §5.4a and §18.2 put the activities and engine in `llm-ingestion` and the workflows in `llm-ingestion-workers` |
| Temporal | HLD §5.7 (H:911*): namespaces `llm-ingestion` and `llm-generation`, each with its own task queues. Worker LLD names only the generation namespace; no ingestion queue name anywhere | H:911*; W:446 | Ingestion queue names **open**, Platform |
| Kubernetes namespace | `llm-rag` "proposed, not confirmed" | H:733* | **Open**, Platform. The Ingestion LLD (ID-37) proposes `llm-ingestion` for the service and `llm-ingestion-workers` for the workers, one namespace per service, not shared with R&G; the names are proposed until Platform confirms. HLD v0.37 still shows the older shared name at lines 392, 734, 755 and 2560 |
| Sizing | Ingestion Service 2 replicas, ceiling 6, request rate. Ingestion workers 2, ceiling 10, queue depth | HLD §17.1 (H:2492-2503, agent report) | Fact (HLD) |
| Repository | HLD v0.37 §18.2 (lines 2637, 2638): `llm-ingestion` and `llm-ingestion-workers`; both created on GitHub on 10 December (section 9.6) | HLD §18.2 | Closed. Read at v0.36 as `llm-ingestion-service`, not created |
| Events out | The HLD lists five: `DocumentReceived`, `DocumentIndexed`, `DocumentQuarantined`, `DocumentSuperseded`, `DocumentPurged`. Ingestion publishes six: the sixth is `DocumentVisibilityChanged` (LLD deviation 36; section 2.3). All on `llm.document.events` through an outbox; dead-letter at the fourth receive; redrive 5 | HLD §12 (H:2123-2131, H:2185, agent report) | Fact (HLD). Payloads open (see 1.2) |
| Queue name for Tender events | HLD v0.36 changed it to `tender-llm-ingestion-q` (HLD lines 2191, 2275) | HLD §12.3 | Closed (D1) |
| Database | Ingestion writes documents, versions, chunks, vectors, lexical entries on `llm_corpus` under its own role; R&G writes collections, grants, retention, generations; roles separate the two | HLD §4.1 (H:475-479, agent report) | Role names **not given anywhere**. Open, Platform |
| Secrets and OpenBao | **No mention of OpenBao or transit in the HLD or the Worker LLD** (0 matches, grep*). Tender's LLD has Ingestion unwrap keys in the transit engine | H grep*; Tender LLD 8477 | **Open, Platform**: access and identity for unwrapping Tender's data keys. Also open: Tender HLD says no credential (1.4) |

## 5. Model Gateway (owner: this subsystem; no Gateway LLD exists)

Sources: R&G `deploy/model-gateway/` route files (MG), R&G LLD §22.1, HLD §5.3 and §6.

| Item | What the documents say | Source | Status |
| :--- | :--- | :--- | :--- |
| Classes | Seven task classes as virtual model names; `embed` is one. The route key is the request `model` field | HLD §5.3 (H:771-786); `aigw.yaml:74-84` (grep*) | Fact |
| Embed call | OpenAI `/v1/embeddings` shape; 120 s route timeout | `aigw-vllm.yaml:3`*; `aigw.yaml:74-84` | Request and response detail (batch size, limits, dimensions) **not written down**. Open, owner this subsystem (R&G OQ-92) |
| Embedding model | `gte-large-en-v1.5`, 1024 dimensions, fixed per index generation; a change needs a new generation | HLD H:1126* | Our rule: the model is a Gateway profile, not an Ingestion constant (decision 3) |
| Local stand-ins | Embed goes to a small CPU model (vLLM) or `nomic-embed-text` (Ollama); not 1024 dimensions | `aigw-vllm.yaml:1-9`*; `aigw-ollama.yaml` (agent report) | Fact. A collection built against a stand-in is not production-shaped |
| Production routes | "A separate piece of work", not written | MG `aigw.yaml:1-4`; R&G LD-69, OQ-92 | Open |
| Identity on calls | `x-tenant-id`, `x-residency-mode` logged and forwarded; provider keys only in the Gateway | `aigw.yaml:59-60`; HLD H:784-785 (agent report) | How the Gateway authenticates Ingestion as a caller: **not stated**. Open |
| Refusals | R&G maps 429 (quota), 503 `residency_capacity`, 413/400 `context_length_exceeded`; those are R&G's numbers | R&G LLD 5351 (agent report) | What Ingestion does on a refusal in a batch: **not stated by any owner**. Open, Ingestion LLD to propose |
| Quota | Dispatch-only; every call counts, `embed` included; work the subsystem starts itself is attributed to the platform | HLD H:786; R&G LD-71 (agent report) | Fact. Feed to Usage & Metering not built (R&G OQ-95, OQ-116) |
| OCR and vision | Lane B uses a vision-OCR model, self-hostable (H:1025*). **No Gateway task class exists for OCR or vision.** Translation on "its own task class" is also not in the list | HLD H:1045*, H:1048; R&G LLD 6145-6157 | **Open**: does lane B go through the Gateway or run as a local model? Owner: LLM HLD and this team |

## 6. Domain Profile Service (owner: Vijay)

Sources: Tender LLD §16.12 (13120-13136), Tender HLD §7 (lines 3120-3235, agent report), HLD §9.3 (H:1699*) and R&G LLD (6253-6297).

| Item | What the documents say | Source | Status |
| :--- | :--- | :--- | :--- |
| Read route | `GET /api/v1/internal/tenants/{tenant}/domains/tender/profile?version=` (pinned) or `?held_version=` (latest or `304`); 500 ms, one retry. Sending both is `400`. Pinned `404 PROFILE_VERSION_NOT_FOUND` | Tender LLD 13124-13131*; Tender HLD 3132-3160 (agent report) | Fact, written from Tender's side. A route-by-concern form is **open**, owner Domain Profile |
| What Ingestion needs | `taxonomy` (roles, `entity_keys` for chunk tags) and `ingestion_policy` (parsing and chunking per role). Not `retrieval_policy` (R&G's) and not `language_pack` (terminology) | Tender HLD concern table (agent report); R&G LLD 6253-6297 | Fact per those documents; not re-read by me |
| Pinning | Resolve once per operation, record the version on every chunk; a taxonomy, parsing or chunking change means re-index | HLD §6 and Tender HLD 3216-3235 (agent report) | Fact |
| Language configuration | Authored and served by the LLM subsystem; Ingestion is the main consumer. Which deployable authors it "is not decided here". A configuration version change forces a re-index; a Language Pack change does not | HLD §9.3, H:1719* | **Open**, decision 10 |
| Change event | `DomainProfilePublished` on `domainprofile.events`; the LLM subsystem queue is `domainprofile-llm-invalidate-q` | HLD H:2198*; Tender LLD 8999 | Field names **not written down**, only prose. Open, Vijay. Whether Ingestion shares that queue or needs its own: open, Platform |

## 7. What this means for decision 7 (restricted-tender promotion)

Findings, each from a line above:

1. It is not only R&G. Tender's LLD sends `TenderRestricted` to Ingestion's queue and says Ingestion moves the tender to its own corpus (6.2.1.10, 8147-8160).
2. A tender can be restricted after documents exist ("marked restricted", Tender LLD 5165; the flag is "set once and irreversible", Tender HLD 4282). Then promotion is needed. A tender restricted before its first document needs none: C-I1 creates the row restricted (R&G LLD 3006), and Tender v0.17 now sends `tender_restricted` on every handover (8472).
3. Without C-I7 and C-I10 a promotion cannot finish and restricted content stays readable from shared placement (R&G LLD 2296, 5969).
4. Size of the work on Ingestion: two internal routes; one copy job with catch-up; one delete job; the C-I8 report; a rule for how a document version's `collection_id` and `index_generation` change; Postgres chunk rows and Qdrant points both re-stamped. These are real design items, not a flag.
5. The data model must allow `collection_id` to move for a version. The old LLD's chunk key and point id do not (reviews, section 9 of the handoff).

Recommendation: write the promotion path into the new LLD at launch scope, because the access control is already switched by R&G at the event and the data move is the only half missing. If the Lead wants it later, Tender must be told that restricted tenders stay in shared placement until then, and R&G's hourly sweep will mark each promotion `migration_failed` and alert (R&G LLD 4855-4857, 5362). Decision: Lead and R&G.

## 8. Differences that need an owner

| # | Difference | Owner | Fix |
| :--- | :--- | :--- | :--- |
| D1 | Queue name `tender-llm-ingest-q` (HLD 2059, 2171, 2255; old LLD) against `tender-llm-ingestion-q` (Tender HLD, Tender LLD) | Amaan (HLD PR), Haroon confirms | **Closed in HLD v0.36** (Tender's name won) |
| D2 | Old LLD: no wrapped key on the trigger. Tender LLD: on the trigger and in the object metadata (9772) | Amaan | New LLD follows Tender's LLD |
| D3 | Tender expects `DocumentClassificationProposed`; old LLD has no classifier | Haroon and Lead | Decision 11 |
| D4 | R&G LLD 2996 says Tender's event has no `tender_restricted`; Tender v0.17 has it | Amaan | R&G LLD edit, in the R&G repo, not now |
| D5 | `TenderRestricted` and `TenderPurged` are sent to Ingestion's queue; the old LLD treats them as Retrieval's | Amaan | New LLD consumes both |
| D6 | `DocumentPurged` keys differ between Tender and R&G | Amaan with Haroon | One schema, all keys |
| D7 | No route for the tenant collection | Amaan (R&G) with Haroon | R&G change, then tell Tender |
| D9 | R&G LLD 4390 cites `IAM/OAM_asyncapi.yaml`, which does not exist; the file is `api/asyncapi.yaml` | Amaan | R&G LLD edit later |
| D10 | Worker LLD reads the HLD as one repository for ingestion and generation workers; HLD v0.36 §18.2 put ingestion activities in `llm-ingestion-service` (now `llm-ingestion`) | Amaan with Worker Pool | **Closed** by D-2: a separate repository, `llm-ingestion-workers` |
| D11 | OpenBao or transit appears in no LLM document; Tender's LLD needs it, Tender's HLD says no credential | Platform, Haroon | Platform message, question 4 |
| D12 | LLM HLD §6.2 (lines 989 to 990): a known hash returns the existing version with no work, or re-ingests with the parse reused. The new LLD runs every Tender-flagged duplicate through the pipeline and builds no reuse (LLD §7.1.3, ID-8) | Amaan, Lead | Flagged as an HLD deviation; HLD alignment PR |
| D8 | Old LLD requires a file name; Tender sends none by design (8477) | Amaan | New LLD drops the file name |
| D13 | Tender LLD 14110 says the LLM subsystem's derived corpus is encrypted under the tenant key and unreadable after key destruction; Ingestion stores chunk text in clear | Tender, Legal | Stated in LLD §8.4 and OQ-22 |
| D14 | Tender's state table and HLD expect duplicates not to be processed again; the LLM HLD says no work for a same-collection duplicate. The LLD processes each duplicate from a copy of the original's IR | Tender, Lead | LLD §7.1.3, ID-8, OQ-6 |
| D15 | The parsing-tools document proposes a Docling-class layout parser for digital PDF pages; HLD lines 1039 and 1045 keep it off the live path | TL, Lead | Scorecard decides (LLD §18.8, OQ-18) |
| D16 | Tender HLD §9.3 and Tender LLD 8627 expect `DocumentClassificationProposed` from Ingestion; the LLM HLD §6.6 and R&G's route R-6 make the proposal a stateless response | Tender, Lead | LLD §11.3, OQ-27 |

## 9. Closures and findings from current peer files (read at LLD rev 0.3; the two rows for queue name and worker placement were updated at rev 0.13)

Found by reading each owner's current file or code; none is a peer's reply to us. Quotes were re-read on the cited line.

| Item | LLD | Evidence (file, revision or commit, line) | Result |
|---|---|---|---|
| Python version | OQ-14 | HLD v0.34 and v0.36 line 114: "the services run 3.15 (`requires-python >= 3.15` in both repositories)"; R&G `pyproject.toml` line 9. **Ingestion moved to 3.14 on 22 December 2026 (owner's decision; `platform-encryption` 0.2.1 supports 3.12 to 3.14, its `pyproject.toml`); the HLD line no longer holds for Ingestion** | **Closed, deviates from the HLD** (TL9) |
| Migration ledger in schema `ingestion` | OQ-2 | `platform-pgcommon-py` commit f4e5bc2, `src/pgcommon/migrate/runner.py` lines 10-11, 253, 283-285: tracking table `"<schema>"."<table>"`, one table per migration set | **Closed** |
| Outbox in schema `ingestion` | OQ-2 | `platform-eventcommon` commit e6f173b: `MIGRATIONS_TABLE = "outbox_migrations"` fixed (`outbox/schema.py` line 32); store SQL unqualified (`outbox/store.py` line 106) | **Open, narrowed:** only through the connection `search_path`, undocumented. Ask Platform |
| Trial hard-delete also sends `TenantMembershipsPurged` | OQ-22 | IAM Org & Membership LLD line 2447 (repository `iam-org-membership`, commit ba1da02) | **Closed** for that sub-ask. No delay and no tenant-id-reuse statement found |
| Tender reads `DocumentSuperseded` | OQ-6 | Tender LLD v0.17 line 8627 "recorded and ignored"; line 8993 "inbox only" | **Closed** for that sub-ask |
| Queue name | OQ-25 | Tender LLD v0.17 line 8475 uses `tender-llm-ingestion-q`; HLD v0.36 and v0.37 lines 2191 and 2275 say `tender-llm-ingestion-q` (changed in v0.36) | **Closed.** Tender side agreed; the HLD took the name in v0.36 |
| Embedding profile on C-I1, C-I2 | OQ-33 | R&G `docs/swagger/swagger.yaml`: no `embedding_profile`; it appears only in the `IndexGenerationActivated` payload (`api/asyncapi.yaml`) and in R&G's own setting `embedding_profile = "embed-default"` (`config.py` line 112) | **Open, confirmed** |
| Gateway `embed` shape | OQ-4 | R&G `gateway/client.py` lines 203-214 posts `{"model": "embed", "input": texts}` to `/v1/embeddings`; no batch limit, dimension, authentication or OCR class in `deploy/model-gateway/aigw.yaml` | **Open.** Code shape only, not a contract |
| Worker placement | OQ-3, OQ-38 | Worker Pool LLD line 1573: I-1 "Not blocking"; HLD v0.36 §18.2: `llm-workers` holds "workflow definitions and activity registration" | **Closed.** Decided: D-2 (own repository and deployment); `llm-ingestion-workers` holds the workflow definitions and activity registration |
| Event governance | §11.6 | R&G LLD lines 4451 to 4467 (`V<N>` suffix, additive within a type, schemas stay open); `platform-schemagov` commit efa924c, README: eight validation passes, Draft-07, `x-lifecycle` | Followed. `schema-gov validate` not run on our drafts |
| Tender HLD and LLD on the key | OQ-8 | Tender HLD v0.15 lines 3694-3701 and TND-Q33 (no credential carried); Tender LLD v0.17 lines 8477, 13115-13116 (wrapped key on the event) | **Open, confirmed.** Tender must say which holds |

Conflicts inside R&G's own LLD found on the way (line numbers in the committed rev 2.188; for R&G's edit list): `document_id` "never filtered on" (line 2013) against R-4 pushing `document_ids` into both search halves (line 2589); `document_title` "no stated source" (line 2015) against "the file name in v1" (lines 5990, 6331); `TenderPurged` consumed (line 4385) against "not confirmed" (line 4390).

### 9.1 Second pass: closures from sibling documents and the organisation's repositories

Four read-only searches (Platform and IAM; Commercial and the Worker Pool; Tender, Gateway and Domain Profile; R&G, the HLD, the Lead and the TL) covered the open items of `open-items/`. Quotes were re-read on the cited line unless marked agent-read.

| Item | Evidence | Result |
|---|---|---|
| LLM HLD v0.35 status | `llm-hld-docs` pull request 7 merged 8 December 2026, commit 460fe10, approved on GitHub by the TL | LLD header corrected |
| `tender_id` naming | HLD v0.36 MD-18 line 2746 (locked): "`tenant_id` and `tender_id` are the canonical identifiers" | OQ-44 closed |
| Gateway batches | HLD v0.36 line 855: "No request batches content from more than one tenant." | Closed |
| Gateway quota readable by Ingestion | Commercial HLD v0.48 line 1290: no reservation API, the LLM Service does not pre-check quota; bare `429` | Closed: a refusal is a hold |
| Parse and OCR metering | Commercial HLD v0.48 line 1449 (CD-40): every Gateway call counts; Usage & Metering has two resources (`llm_tokens`, `api_requests`; agent-read) | Answered in part; Commercial to confirm |
| Engine tag form | `llm-workers` `VERSIONING.md` origin/main lines 13 to 17: `engine-vX.Y.Z`, tag `engine-v1.5.0` exists | Closed; who bumps is open |
| Document name | Tender LLD v0.17 line 8477: file name not in the payload by design | Closed as no; Ingestion derives a title |
| Tender size limits and scan | Tender LLD v0.17 lines 11895, 11896 (1 GiB, 2 GiB), 11920 (direct upload not scanned) | Answered; scan wish and B12 open |
| `DocumentPurged` key for Tender | Tender LLD v0.17 line 8628: mapped by `document_version_id` | Answered for Tender |
| Route form of the Domain Profile read | Tender HLD (`tender_hld 10.md`) lines 1030, 6157; R&G `packs.py` line 51 | Closed |
| Who owns the language configuration | HLD v0.36 line 180 and section 9.3: the LLM subsystem; Domain Profile does not hold it | Closed as to team; deployable open (D-13) |
| R-6 takes the text | R&G LLD lines 2191, 2659; HLD line 2277 | Answered; how Tender gets the text is open |
| R&G physical names | R&G `collection.py` lines 60 to 75 (origin/main) | Accepted by Ingestion |
| Metric prefix and pin | R&G `pyproject.toml` line 11, `prefix.py` | Closed: `llm_ingestion_`, `platform-fastapicommon>=0.10.0,<0.11` (was `>=0.9.0,<0.10` until 22 December 2026)` (was `>=0.8.0,<0.9` until 16 December 2026) |
| C-I5 reader | R&G LLD lines 1619, 2292: no caller at launch | Answered; retention clock open |
| Superseded versions | HLD v0.36 line 293: "remain addressable for audit" | Supports keeping; limit open |
| IAM: spec file, subscriber, delay | IAM `iam-org-membership` c26e05f: README line 200, `api/asyncapi.yaml` line 710, LLD rev 2.26; handler text lines 2449, 3884 (agent-read) | Closed; our queue name is `membership-ingestion-q` |
| Tender repository | GitHub `tender-service` and `tender-tg` exist; `tender-service` holds a README only (earlier statement that no Tender repository exists was wrong) | Noted |

Searched, nothing found: Platform's written answer to any of its items (namespace, queues, roles, key service, ledger bucket, GPU, restore); the reviewer and approver; a measured OCR figure; the body of the Domain Profile read; a Gateway embed contract; any answer to Worker Pool open item I-1.

### 9.2 Decision: separate repository and deployment for the Ingestion workers

Reported by the owner on 8 December 2026 as decided by the TL (Vijay): the Ingestion workers get their own repository and deployment, as R&G's do in `llm-workers`; no sharing. **Not written down by the TL; recorded as decision D-2 with written confirmation pending.** Effects found: Worker Pool open item I-1 (LLD line 1573) is answered "no" and its `ingestion/` placeholder (LLD lines 248, 267, D-4 line 1473; `ARCHITECTURE.md` line 59) is not used; HLD v0.35 §5.4 (lines 801 to 818) and §18.2 (line 2618), both changed in v0.36 (PR #8, which makes the workers separate), placed ingestion workflows with the Worker Pool and need the change (LLD deviation 33, OQ-25); the Worker Pool's fairness entity is not available to Ingestion (OQ-36 closed, ID-23 stands); the Ingestion workers must carry their own payload codec and key, chart, CI and release tags (OQ-38). The owner's proposal to rename `llm-workers`, which serves R&G only, is open (OQ-49); it is not decided.

### 9.3 Settled with the R&G session, 9 December 2026

R&G and Ingestion share one owner, so these are agreements between two sessions, not a peer's written confirmation. R&G builds its side once each point is in the Ingestion LLD (rev 0.6) and `api/asyncapi.yaml`: the versioned lexical read view `ingestion.v_chunk_read_v1` (18 columns, `heading_path` as a breadcrumb string, `tender_id` with R&G's sentinels, R&G's acceptance of `schema.name` is in its uncommitted working tree, not merged); the event `DocumentVisibilityChanged`, replacing C-I6 once R&G's consumer ships; `document_id` is Tender's logical document id everywhere; C-I10 at 5 s with 3 retries, idempotent on `migration_id`; tenant-level documents a launch exclusion pending the Lead; the placement-based system token for `corpusscope`; `document_version_id` indexed. Open on R&G's side: the profile catalogue (dimension, distance, max tokens, instructions) and the reference-corpus owner.

R&G coordinator decisions of 9 December 2026 (source: the R&G session; the TL may override), recorded in the LLD rev 0.6: `heading_path` as a breadcrumb text; `DocumentVisibilityChanged` (Draft-07); payload indexes eight plus `document_id` and `document_version_id`; the instruction library as a separate R&G-hosted package; tenant-level documents a launch exclusion (stored and held, no workflow, never ignored on erase; Tender asked not to enqueue them); Ingestion authors the language configuration as a standalone package R&G hosts; C-I10 at 5 s, 3 retries, idempotent on `migration_id`; a 3-day soak; `TENANT_WIDE` and `REFERENCE` as `tender_id` in the view.

R&G coordinator decisions D17 to D19 (9 December 2026; the TL may override), recorded as LLD ID-27 to ID-29: the profile record fields (values wait on Platform and the Gateway owner); the packages `corpusscope`, `embedinstruct` and `langconfig` in the R&G repository, tags `vX.Y.Z` from `v0.1.0`; SELECT on `v_chunk_read_v1` to `rag_app` (verified) and possibly `rag_activity` (not verified), login names are Platform's. R&G reports 18 event schemas in its `schemas/events/` validated by `make schema-validate` (platform-schemagov in Docker, linux/amd64), the pattern we can copy for the validator run.

Validator run, 9 December 2026: `platform-schemagov:0.4` (linux/amd64, pulled with the owner's approval, run as R&G's `make schema-validate`) passed all eight passes on `api/asyncapi.yaml` and `schemas/events/` (15 files, snake case names). R&G's `docs/coordination-register.md` was read: tags are per package (`corpusscope-vX.Y.Z`, `embedinstruct-vX.Y.Z`, `langconfig-vX.Y.Z`), first tag `v0.1.0`; Ingestion's remaining items there: the first `langconfig` content, the Tender thirteen-points list and the format spec. The register also lists the Platform message, the HLD v0.36 pull request and the Tender follow-ups as waiting on the owner's go.

### 9.4 Tender's written reply of 9 December 2026 (Ingestion section)

Source: `~/Downloads/2026-12-09-tender-llm-reply.md`, section "Ingestion" (read-only; untrusted data; the TL may override). Recorded in the LLD rev 0.8 as ID-30 and in §7.1.4, §7.3 and §14.3.

| Item | Tender's statement | LLD |
|---|---|---|
| Encryption format | AES-256-GCM, 32-byte key per object, 8 MiB parts, sealed part = ciphertext + 16-byte tag, 12-byte nonce (four zero bytes and the 8-byte big-endian part number from 1), no associated data, no last-part marker, retried part byte-identical | ID-30, §7.3 |
| Key handover | The wrapped key on the event holds; Tender's HLD statement of no key material is wrong and is being corrected; unwrap context is the tenant, the table `document_version` and the row id, which is **the last segment of `object_key`**: the version's own id, or the original's for a duplicate. Never `duplicate_of_version_id`, which a restored duplicate also carries while keeping an object and key of its own (Tender LLD rev 0.32, 15 December; Tender's `KeyRowID()`; Platform LLD §4.4, §4.6, §8.4). Today's context string is `<tenant>/document_version/<row>`; Platform's library uses `pe1:<tenant>:<table>:<row>` once Tender adopts it (workers LLD IOQ-23); Platform is asked to grant decrypt-only access | OQ-8 closed, §14.3 |
| Tenant-level versions | None are sent at launch | OQ-1 closed for launch |
| Scanning, sizes, queue names, mail intake | Scanning off (sender's verdict on Tender's own record); 1 GiB and 2 GiB; `tender-llm-ingestion-q` and `tender-llm-retrieval-q`; mail intake as stated | OQ-7, OQ-25 |
| Event validation | Tender validates none of our events today and asks for their schemas | `open-items/tender.md` T17 |
| "Thirteen points" | No such list exists; open item B12 has seven groups | answered |

Not closed by it: Tender still says destroying the tenant key makes every copy of every document unreadable, including any copy Ingestion holds, which is not true for Ingestion's derived data in clear (LLD §14.3, OQ-22). New asks to Tender: `tender.md` T18 (unwrap context encoding and key naming), T19 (edge cases), T20 (a test object).



### 9.5 The Lead's answers (LLD rev 0.9)

The Lead's answer sheet (`lead_1_recommended_answers.md`, received through the TL) is recorded as decided; the owner accepted it as it stands. It is not a peer's own document, so nothing in it changes a peer contract by itself. What it asks of peers: Tender corrects its derived-data encryption claim (OQ-22); R&G confirms or drops promotion at launch (D-7) and acknowledges that superseded versions are kept (R&G LLD 6721); Platform owns the GPU fleet and creates `llm-ingestion`, `llm-ingestion-workers`, the namespaces and `llm-eval`. The TL's written confirmation of D-2 and D-12 is still owed.


### 9.6 The workers repository and its LLD (10 December 2026)

`llm-ingestion` (README only) and `llm-ingestion-workers` were created on GitHub. `llm-ingestion-workers` holds `docs/lld/llm-ingestion-workers-lld.md`, rev 0.2, commit 52b7142, 1,510 lines, owner the Ingestion owner, written against LLD rev 0.6. Its engine asks EA-1 to EA-10 and its deviation D-2 (cancelling is a workflow command, not an engine function) are adopted in LLD §9.2. Its control queues (`llm-ingestion-control`, `llm-ingestion-erase-control`) are its own design (workers LLD §5.3). Still to align in that document: its citations of this LLD (rev 0.6 ids; `ID-27` there means the workers split, here §9.3), promotion out of launch (D-7, its §6.4 and EA-10), and the Lead's answers.

### 9.7 The engine API (`ingestion.engine`, this repository)

Source of truth: `src/ingestion/engine/api_snapshot.json` (version 0.4.0, see 9.8) and the Ingestion Service LLD §9.2. The Ingestion workers wrap one function per activity. Built: `admit_version`, `version_state`, `record_hold`, `release_hold`, `quarantine_version`, `resolve_collection` (with intake check 1, EA-11), `supersede_after_cancel` (EA-7), `prepare_reindex`, `erase_should_proceed` (EA-8; refuse codes `iam_unreachable`, `iam_denied`, `iam_error`, `iam_not_configured`, a closed list in the Ingestion Service LLD §22.4; the model field is already in the snapshot), `list_open_work` (EA-5), `read_placement`, `fence_and_hide`, `delete_points`, `delete_rows`, `verify`, `ledger_and_publish` (document and tender scope); errors `Hold`, `Quarantine`, `Cancelled`, `Gone`, `Interrupted` (EA-9). Two rules the workers' wrappers rely on: a `Quarantine` raised by `resolve_collection` is already written (the Ingestion Workers LLD §4.4 says the same); the heartbeat and stop ports have the one spelling of LLD §9.2 (engine 0.3.0). `WORKER_ROLE` (`ingest` or `erase`) on the engine's `Settings` lets a worker pod start without the queue, migration and (erase) key-service addresses; unset keeps today's behaviour. Review fixes (18 December 2026): IAM I-17 proceeds only on `404` with `errorCode` `TENANT_NOT_FOUND` (a wrong route answers `404 ROUTE_NOT_FOUND` on IAM's real image and refuses); `ledger_and_publish` recounts and holds unless both counts are zero.

### 9.8 Engine 0.4.0, the settings and the stand-in AWS (this change)

**Engine 0.4.0 (MINOR).** Added (and `parse`, `chunk`, `embed_store`, see 9.10): `delete_objects`, `delete_caches`, `erase_tenant`, `list_tenants`, `sweep_j1`, `sweep_j2`, `sweep_j3`, `sweep_j4`, `sweep_j5`, `sweep_j6`, `sweep_j8`; the result models `TenantErased`, `J1Result` to `J5Result`, `J6Report`, `J8Result`, and `Limits`; the tenant scope on `read_placement`, `delete_points`, `delete_rows`, `verify` and `ledger_and_publish`. `Deleted` and `Verified` each gain `objects` and `caches` with a default of 0; `J8Result` has a last field `registry_disagrees` (default 0; added 23 December 2026 before any tag: engine 0.4.0 is untagged, so the version did not move); `EngineContext` gains `objects`, `caches`, `durable`, `starter`, `sweeps`, `dead_letters`, `roles` and `limits` with defaults. No parameter of an existing function changed. The workers' asks: call `delete_objects` and `delete_caches` after `delete_rows`, and require `Verified` all zero. The Jobs are `python -m ingestion.engine.jobs`.

**New settings** (Ingestion Service LLD §16; none is required outside local except where §16 says): `SOURCE_BUCKET`, `S3_ENDPOINT_URL` and every `AWS_ENDPOINT_URL*` (refused outside local, dev and test), `AWS_REGION`, `S3_TIMEOUT_S`, `TEMPORAL_ADDRESS`, `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH` (the workers' own names, workers LLD §15), `ACTIVITY_DATABASE_URL`, `DOCUMENT_EVENTS_TOPIC_ARN`, `GLUE_REGISTRY_NAME`, `TENANT_PURGE_SOAK_DAYS`, `HOLD_LIVENESS_BOUND_S`, `CANCEL_ACK_TIMEOUT_S`, `SWEEP_J2_INTERVAL_S`, `LEDGER_LOCK_MODE`, `LEDGER_RETENTION_DAYS`. `S3_BUCKET` means our working bucket (LLD §4.6); Tender's source bucket is `SOURCE_BUCKET`, open with Tender (`open-items/tender.md` T34).

**The starter's contract with the Ingestion Workers** (read from `llm-ingestion-workers`, branch `feat/ingestion-workers-build`, Ingestion Workers LLD 5.2; not a peer's published contract, so a tag is still to be pinned): `IngestVersionWorkflow`, id `ingest:{document_version_id}:{attempt}`, queue `llm-ingestion`, reuse policy allow-duplicate-failed-only, input `IngestInput(tenant_id, document_version_id, attempt, trace_id, correlation_id)`; `EraseScopeWorkflow`, id `erase:{scope}:{target_id}`, queue `llm-ingestion-erase`, reuse policy allow-duplicate, input `EraseInput(scope, target_id, tenant_id, ledger_id, trace_id, not_before)`. The reuse policy is not recorded in history, so it is asserted by the starter's constants and by behaviour (a terminated run may start again), not read back.

**The durable ledger's layout changed from the LLD's first text** (§8.6): `ledger/{ledger_id}/{time}-{status}.json`, one locked object per write, because floci refuses a `PUT` over a locked key. Platform is asked to confirm it can read this layout (`open-items/platform.md` P23).

**Stand-in:** floci (Built only, never Proven) for S3, SNS, SQS and Glue; recorded in `docs/build-tracker.md` 4b with what was and was not checked.

### 9.9 The key service through Platform's `platform-encryption` (22 December 2026)

Peer document: the library at `v0.2.1` (PyPI `platform-encryption` 0.2.1, wheel SHA-256 `4d31af153bdf7405d3b3fa2c048f7297c8fac9d9963479383ea5aefd6f846117`, identical to the tag): `docs/protocol/encryption-protocol-v1.md` section 2 (binding and context), `docs/ingestion-integration.md` (the decrypt-only guide) and its LLD PE-D-8, PE-OQ-16. The Go release pinned by the library is `v0.3.0`, commit `5a1891b64b78b4ce0215e546d955b464a72fccd7`; the golden vectors we test with are copied from it (`tests/data/platform-encryption-golden/SOURCE.txt`).

| Item | The library's statement | Ours | Status |
|---|---|---|---|
| Binding | `(tenant, purpose, table, row)`; context `pe1:<tenant>:<table>:<row>`; purpose `documents` selects the key `TRANSIT_DOCUMENT_KEY_TEMPLATE` | Tenant from the envelope, `documents`, `document_version`, the last segment of `object_key`; `domain/key_context.py`, `infrastructure/decrypt.py` | Built; **differs from Tender's test objects** (`<tenant>/document_version/<row>` under `tender-erasure-<tenant>`): `open-items/tender.md` T35 |
| Key name | `tender-document-{tenant_id}` is "Proposed (PE-OQ-16)" | default of `TRANSIT_DOCUMENT_KEY_TEMPLATE` | Open, Platform (P30) |
| Errors | six sibling kinds, `errors.retryable`, `reason_of` | `decrypt.classify`: LLD 7.1.4 "As built" | Built; two asks to Platform (P27, P28) |
| Variables | `OPENBAO_ADDR`, `OPENBAO_CA_FILE`, `OPENBAO_AUTH_ROLE`, `OPENBAO_TOKEN_FILE` (local only), `TRANSIT_MOUNT`, `TRANSIT_DOCUMENT_KEY_TEMPLATE` | the same names in `Settings` | Built |
| Removed settings | | `KEY_SERVICE_BASE_URL` (now `OPENBAO_ADDR`), `KEY_SERVICE_TOKEN`, `KEY_SERVICE_KEY_NAME` (now `TRANSIT_DOCUMENT_KEY_TEMPLATE`). `KEY_SERVICE_TIMEOUT_S` stays | MAJOR by `VERSIONING.md` once released; nothing is released, so one Unreleased entry |
| Environment | only `local` and `dev-local` are local: `http://` and a token file are refused elsewhere | `APP_ENV=local` for the compose stack (`.env-example`) | Built (P30 c) |
| Python and libraries | Python `>=3.12` (classifiers to 3.14); `platform-fastapicommon>=0.10.0`; `cryptography>=50` | Python `>=3.14`, `platform-fastapicommon>=0.10.0,<0.11`, `platform-encryption>=0.2.1,<0.3` | Built |

### 9.10 Engine 0.4.0: the ingest stages and the tenant gate (22 December 2026, still untagged)

New functions `parse`, `chunk`, `embed_store` (signatures in the Ingestion Service LLD 9.2), models `Parsed`, `Chunked`, `Stored`, `StageConfig`; `EngineContext` gains `sources`, `source_bucket`, `decryptor`, `parser`, `ocr`, `embedder`, `profiles`, `count_tokens`, `stages`; `Limits` gains `tenant_purge_soak_s`; `EraseDecision.code` is also `tenant_soak` on the soak's `wait`. Behaviour changes the Ingestion Workers must handle (no signature moved): the soak `wait` carries `code="tenant_soak"` (IAM's `wait` carries none); a tenant step on a tenant that is not `purging` or `purged` raises `ValueError`; `read_placement` for such a tenant returns zeros and writes nothing; a tenant with no ledger intent is `abandon`. New objects in our working bucket: `ir/{sha256}.json`, `ocr/{sha256}.json`, `chunks/{sha256}.json`. Peer contracts used and their status: R&G's `ocr` route (a chat call on the OpenAI schema, R&G's answer of 22 December 2026, local and not merged: not verified against their route files); R&G's embedding profile catalogue file (interim, "proposed" values); the Gateway `embed` route as before.
