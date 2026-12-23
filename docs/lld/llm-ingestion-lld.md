# Ingestion Service — Low-Level Design

## Tender Management SaaS Platform — LLM Subsystem

| Field | Value |
|---|---|
| Document type | Low-Level Design (LLD) |
| Service | `ingestion` (Ingestion Service), repository `llm-ingestion`, its workers in `llm-ingestion-workers` (Lead decision A2, D-9; HLD v0.37 §18.2 (lines 2637, 2638) now says `llm-ingestion` and `llm-ingestion-workers`; both repositories were created on GitHub on 10 December 2026; the code was written from 11 December 2026 on, see `docs/build-tracker.md`; OQ-2) |
| Revision | 0.13 (draft). This document replaces `legacy/LLD_Ingestion_v0.60.md`, which is a source of ideas only and never a source of truth. Review history is in the revision table (§26) |
| Base HLD | `LLM Service High-Level Design` v0.37 (document date 10 December 2026, commit b9b2779, repository names settled by the TL; it follows v0.36, PR #8, 9 December 2026, commit f431afa, which made the Ingestion workers a separate deployment; §5.1 Ingestion, §5.4a Ingestion Workers, §6 Ingestion pipeline, §9 Language, §12 Events, §18.2 Repositories). §5.1, §6, §9, §12 and §5.4a are unchanged from v0.35 and v0.36 (v0.35 was PR #7, 8 December, commit 460fe10; v0.37 changes only the repository names at lines 809, 2567, 2637, 2638, 2641, 2649) |
| Template reference | `llm-lld-retrieval-generation-service.md` rev 2.200 (structure, conventions, tooling) |
| Peer documents | Ingestion Workers LLD rev 0.5 (`llm-ingestion-workers` repository, `docs/lld/llm-ingestion-workers-lld.md`, in the working tree and not committed; rev 0.4 is `main`, commit 3b3daaf, written against this document at rev 0.12; rev 0.5 re-syncs it to this revision; same owner); Tender Service LLD v0.17 and Tender HLD (header v0.15, changelog 0.17, 2026-12-07); Retrieval & Generation LLD rev 2.200 (R&G's **local, unmerged** branch `fix/rp-retest-batch-1`, commit 7fbd2fc, read from R&G's local folder because the merge cannot happen yet; the merged `main` is rev 2.193, commit 9d88016; every R&G line cite in this document is a line of the rev 2.200 file); Worker Pool LLD rev 0.21 (`llm-retrieval-generation-workers` `origin/main`, commit 3b1a7e1); IAM `api/asyncapi.yaml` and the Org & Membership LLD; Model Gateway route files in the R&G repository |
| Line numbers | Every "LLD n" or "HLD line n" cites a line of the file named here. Tender: the two files in `~/Downloads` (`tender_service.md`, `tender_hld 10.md`; the Tender HLD cites were moved from `tender_hld 9.md`, one line later). R&G: the local, unmerged file rev 2.200, commit 7fbd2fc (cites were moved from rev 2.193, commit 9d88016, by a line-by-line diff, then audited by content; R&G section 5.7.16a is at lines 3074 to 3088 and the retention row is at 6269). **When R&G merges, these cites are checked again.** HLD: v0.37, `main`, commit b9b2779 (rev 0.35 cites were moved by content with a line-diff in rev 0.10: +1 up to line 818, +20 up to about 2547, +22 to +27 after. v0.36 to v0.37 moves no line before 2898; it rewrites lines 809, 2567, 2637, 2638, 2641 and 2649 in place, and these were re-read in rev 0.13). Worker Pool: `llm-retrieval-generation-workers` `origin/main`, LLD rev 0.21. The Ingestion Workers LLD: `llm-ingestion-workers` working tree, rev 0.5 (not committed; cites are by section); rev 0.4 is `main`, commit 3b3daaf. Citations were audited line by line against these files in rev 0.3: 100 of 102 Tender LLD, all 7 Tender HLD and all 6 Worker Pool cites held; the rest were corrected |
| Contracts | `docs/contracts-register.md` holds each contract with the peer's version and line. This document cites it as REG |
| Deployment stage | Code and tests exist for most stages (see `docs/build-tracker.md` for what is built and what is proven); nothing is deployed. Everything that needs Platform's S3, queue, topic or cluster ran only on a local emulator (floci), Built only, never Proven |
| Reviewer, Approver | Amaan, the Ingestion owner, named by the owner (decision D-0, §23); the author is also reviewer and approver, so the review is not independent |
| Status | **Draft.** Not reviewed, not signed. Every decision marked *proposed* waits for its approver. One item rests on a report of a conversation and is marked as an assumption with an owner: the free and open-source parsing decision (D-12, OQ-18, owner TL) |

> **Scope note.** This document refines HLD §5.1 into an implementable specification for one deployable. It does not restate the HLD. Where this document and a peer document disagree, the disagreement is written down in §19 and in REG §8 and is never resolved silently. The HLD stays authoritative until a flagged item is signed. A claim that cannot be traced to a peer's document, with its version and line, is an open question with an owner (§19).

---

## Table of Contents

1. [Document Overview](#1-document-overview)
2. [Service Responsibilities and Boundaries](#2-service-responsibilities-and-boundaries)
3. [Architecture and Module Layout](#3-architecture-and-module-layout)
4. [Data Model](#4-data-model)
5. [API Contract](#5-api-contract)
6. [Document State Machine](#6-document-state-machine)
7. [Pipeline Stages](#7-pipeline-stages)
8. [Deletion, Erasure and Purge](#8-deletion-erasure-and-purge)
9. [Workflows and the Ingestion Workers](#9-workflows-and-the-ingestion-workers)
10. [Re-index, Role Correction and Promotion](#10-re-index-role-correction-and-promotion)
11. [Event Architecture](#11-event-architecture)
12. [Key Flows](#12-key-flows)
13. [Concurrency, Consistency and Failure Handling](#13-concurrency-consistency-and-failure-handling)
14. [Security](#14-security)
15. [Observability](#15-observability)
16. [Configuration](#16-configuration)
17. [Deployment and Scaling](#17-deployment-and-scaling)
18. [Testing Strategy](#18-testing-strategy)
19. [Open Questions and Sign-off Register](#19-open-questions-and-sign-off-register)
20. [Data Lifecycle and Compliance](#20-data-lifecycle-and-compliance)
21. [Integration Details](#21-integration-details)
22. [Appendix — Error Taxonomy](#22-appendix--error-taxonomy)
23. [Appendix — Decision Register](#23-appendix--decision-register)
24. [Appendix — Invariant Index](#24-appendix--invariant-index)
25. [Appendix — Traceability Matrix](#25-appendix--traceability-matrix)
26. [Revision History](#26-revision-history)
27. [Appendix — Build Slices and Critical Path](#27-appendix--build-slices-and-critical-path)

---

## 1. Document Overview

This is the low-level design for the **Ingestion Service**. The HLD plans four deployables for the LLM subsystem (Ingestion, Retrieval & Generation, Worker Pool, Model Gateway). This document specifies the first. It is written from Ingestion's point of view: what it owns, what it needs from each peer, and what it gives them.

The Ingestion Service takes the documents the Tender Service hands over, reads them, cuts them into chunks, embeds the chunks through the Model Gateway, writes them to Postgres and Qdrant, and keeps the document's lifecycle. It is the **only writer** of documents, versions, chunks, vectors and lexical entries. Retrieval & Generation reads them and never writes them (HLD §4.1, §5.1).

### 1.1 Relationship to the HLD and the peers

| Peer | What Ingestion takes from it | What Ingestion gives it | Contract |
|---|---|---|---|
| Tender Service | Handover and lifecycle events on `tender-llm-ingestion-q`; the re-index call | Progress events on `llm-document-tender-q` | REG §1 |
| Retrieval & Generation | Collection placement (C-I1, C-I2); purge-epoch bump (C-I6); promotion result (C-I8) | Chunks and points it reads; `DocumentPurged`; the C-I7 and C-I10 routes it requires | REG §2 |
| Model Gateway | `embed` for vectors; OCR path (open) | Nothing | REG §5 |
| Domain Profile Service | Taxonomy and ingestion policy, by pinned version | Nothing | REG §6 |
| IAM | `TenantMembershipsPurged` | Nothing | REG §3 |
| Ingestion workers (own repository, D-2) | Runs the Ingestion workflows; the Worker Pool (`llm-retrieval-generation-workers`) serves R&G only | Our engine API, pinned by tag in our own workers repository | REG §4 |
| Platform | Namespace, queues, repository, key access, Temporal | Nothing | REG §4 |

HLD v0.37 §5.1 lists the Ingestion responsibilities. This document keeps them, with the deviations listed in §1.2.

### 1.2 What this document decides, and what it defers

**Decides.** The module layout; the data model and write authority; the document state machine; each pipeline stage's inputs, outputs and failures; the order of every write across Postgres and Qdrant; erasure for each trigger; the events Ingestion publishes and consumes; the API Ingestion hosts; security, observability, configuration and tests.

**Defers, with an owner.** Anything that rests on a peer's answer is in §19. The largest are: the key handover (Tender), the OCR path (Gateway owner), queue and namespace names (Platform), role proposals (Tender and the Lead), the tenant-level collection route (Retrieval & Generation), restricted-tender promotion at launch (Lead).

**Deviations from the HLD.** Each is a place where this document differs from HLD v0.37 §5.1 or §6, or from what a peer expects. Each is raised in §19 and goes into one HLD alignment PR (OQ-25). The table lists 36 rows; row 7 was closed in rev 0.3 and row 33 mostly in rev 0.10 (HLD v0.36; its leftovers are in the row), and row 30 in rev 0.13 (HLD v0.37), so 33 are open.

| # | The HLD or a peer says | This document | Section |
|---|---|---|---|
| 1 | Ingestion issues presigned upload URLs, and the upload flow runs through Envoy with a hash computed at completion (HLD §5.1, §11.1 lines 1877, 1883) | Tender owns upload and source storage (D-8); Ingestion has no upload route and no browser caller | §2.2 |
| 2 | A retention sweep applies each collection's policy (HLD §5.1) | Later, as the HLD itself says; Tender's purge event is the trigger now | §8.7 |
| 3 | Re-index campaigns build new generations and request cutover per collection (HLD line 744) | Later. Now: only the first activation by C-I4; no re-run of a live `indexed` version | §10.1 |
| 4 | The API writes `received`; every later transition is a workflow activity's (HLD line 740) | The intake consumer and the sweeps also write transitions | §6.3 ST-1 |
| 5 | A known hash in the same collection returns the existing version with no work; in another collection the parse is reused (HLD lines 1009 to 1010). Tender and Tender's HLD expect no re-processing (Tender LLD 924; Tender HLD 3742) | A duplicate copies the original's IR and writes its own chunks and its own answer | §7.1.3 |
| 6 | `DocumentReceived` means "version record created" (HLD line 2147) | Sent when the placement is stored, because Tender stores `collection_id` from it | §7.2, §11.3 |
| 7 | `DocumentIndexed` means "cutover complete, version searchable" (HLD line 2148) | **Closed in rev 0.3, no longer a deviation.** The state becomes `indexed` at the commit (S-04), but `DocumentIndexed` is sent only after the visibility step and, for a first version, after activation (§7.7 steps 9 to 11) | §7.7 |
| 8 | A role correction publishes a transient state and a terminal event (HLD line 1118); the classification capability returns a response | A terminal `DocumentIndexed` echo; the proposal capability is R&G's route R-6, not an Ingestion event | §10.2, §11.3 |
| 9 | Figures and drawings are cropped, stored and captioned (HLD line 1051) | Not built now | §7.3 |
| 10 | Language normalisation, script direction and a majority language are recorded (HLD lines 1059 to 1063) | Recorded; the normalisation configuration is open (D-13) | §7.4 |
| 11 | Ingestion deletes a superseded version's chunks once the successor commits (R&G LLD 6758, revision row 2.21) | Kept hidden until the version is purged, so a deleted successor can revert | §6.4 |
| 12 | The source object and parse intermediates are erased on a purge (HLD §11 deletion sequence, line 2039; §5.1 line 746 says "S3 objects" only for a tenant purge) | Tender deletes the source; Ingestion erases its intermediates | §8.7 |
| 13 | The derived corpus is encrypted under the tenant key and unreadable after the key is destroyed (Tender LLD 14110) | Stored in clear; erased by the purge workflows | §8.4 |
| 14 | Audit consumes every Ingestion event (HLD §12) | The Audit queue is open | §11.1 |
| 15 | A layout-model parser stays out of the live path (HLD lines 1039, 1045); the parsing-tools document proposes a layout-model parser for digital PDF pages | No layout parser on the live path until the scorecard decides. No paid or cloud parsing, even as a fallback (the document's hybrid design uses one) | §7.3 |
| 16 | No document reaches a dead-letter queue and stays outside the state machine (HLD line 743) | A handover with no `document_version_id` has nothing to attach a row to: it is dead-lettered with an alert and reported by J3 | §7.1.2 |
| 17 | Every pipeline box is its own activity (HLD line 983) | Embed and store are one activity, so vectors stay in memory (OQ-20); the other stages are separate | §9.1 |
| 18 | Chunks, vectors and lexical entries are immutable after write (HLD line 1823) | `is_current` and `document_role` are updated in place, as HLD §6.6 allows for a role correction ("a controlled metadata update", line 1116); nothing else changes | §4.4 TRG-5, §6.4, §10.2 |
| 19 | Cross-clause references are resolved by pattern and the resolved references go in the payload (HLD line 1100; the payload contract at HLD line 1132 names no resolved-references field) | Raw reference strings only now; resolution later; R&G's nineteen fields have no such field | §7.3 PC-6, OQ-15 |
| 20 | The HLD entity diagram has a `DOCUMENT_ENTITY` per version and a parent chunk entity (HLD line 1798) | `entity_types` per chunk, types only (R&G LLD 2030); chunks are flat (HLD MD-31) | §4.3.2, CH-1 |
| 21 | Code is laid out as `internal` and `core` ports and adapters (HLD line 2653) | `domain`, `application`, `infrastructure`, `presentation` as in R&G | §3.1 |
| 22 | HLD §12.3 lists one Tender event for Ingestion, "document ready for ingestion" (HLD line 2191) | Tender's LLD sends eight types to the queue (REG §1.1) | §11.4, OQ-25 |
| 23 | Egress is limited to RDS, S3, Valkey, Temporal, the Glue registry, SNS, SQS and inference endpoints (HLD line 2361) | Ingestion also reaches Qdrant, the key service, R&G and the Domain Profile Service | §14.4 SEC-13, OQ-25 |
| 24 | A published profile invalidates the cached profile (HLD line 1678, `DomainProfilePublished`) | Ingestion pins a profile version per operation and does not consume the event, so a republished profile never changes a running operation | §11.1 |
| 25 | Every accepted document reaches `indexed` or `quarantined`, with no third outcome (HLD lines 291, 1172) | One named hold, `409 COLLECTION_FROZEN`, is a recorded state with an alert and no end state until the cause clears (ST-2); `tenant_collection_unresolved` is no longer raised (§7.2) | §6.3, §13.4 |
| 26 | The handover carries a file name and content type (HLD line 999) | Tender sends no file name, by design (Tender LLD 8477); the content type is `media_type`. Nothing stores a name | §7.1.2 |
| 27 | The embed prefix carries a `section_path` breadcrumb (HLD line 1085) | Retired for R&G's name `heading_path` (R&G LLD 2016) | §4.3.2, CH-10 |
| 28 | A file failing the intake checks is rejected at intake and "never queued" (HLD line 1021) | The row and the workflow exist first, so a failure has a row to quarantine and Tender can be told; the file never reaches parse | §7.1 |
| 29 | A deleted version is recoverable until the retention period ends or erasure is asked, 7 years by default (HLD line 745) | Tender owns the clock: Ingestion keeps a deleted version until Tender purges it and runs no 7-year timer (ID-13) | §8.7 |
| 30 | ~~HLD §18.2 named the service repository `llm-ingestion-service` and marked the workers repository "proposed, not created" (HLD v0.36 lines 2637, 2638)~~ **Closed in v0.37:** HLD lines 2637 and 2638 now say `llm-ingestion` (name per the TL, 10 December 2026) and `llm-ingestion-workers` (created 10 December 2026, with its LLD) | The service repository is `llm-ingestion` and the workers repository is `llm-ingestion-workers` (Lead decision A2, D-2, D-9); both exist and the HLD agrees | §9.2 |
| 31 | Retrieval may run on a platform default profile, with a marker, when Tender is unavailable and the cache has expired (HLD MD-22, line 2776) | Ingestion never indexes on a default profile; it holds | §7.5 |
| 32 | The workload envelope: 500 documents a day, a burst of 200 in an hour, 10 concurrent workflows (HLD §3.4, lines 418, 425) | Not met for scanned documents on the one OCR figure on record (about 5.7 scans an hour); met for born-digital documents | §17.3, OQ-5 |
| 33 | ~~HLD §5.4 said the Worker Pool runs ingestion workflows in one namespace `llm-retrieval-generation-workers`~~ **Closed in the main:** HLD v0.36 (PR #8, approved and merged by the TL on 10 December 2026) makes the Ingestion workers a separate deployment in their own repository (§5.4a, §18.2); HLD v0.37 settles the repository names. **Still to correct in the merged HLD (OQ-25; R&G's local, unmerged v0.38 corrects lines 807, 814 and 931):** the §5.4 bullet that still says the pool orchestrates ingestion (line 814), the §5.7 sentence that keeps workers in the `llm-workers` namespace with a bare `llm-ingestion` Temporal namespace (line 931; v0.37 did not change it), the §5.4 Stores row that says the pool writes `llm_corpus` (line 807), (lines 2638 and 2649 were corrected in v0.37) | The decided names are here (ID-31): namespace `llm-ingestion-workers`, queues `llm-ingestion` and `llm-ingestion-erase` | §9, OQ-25, OQ-49 |
| 34 | HLD §5.4a and §17.1 show one Ingestion workers deployment and one scaling line | Two deployments, ingest and erase, with their own queues and pod counts (ID-31, WK-9) | §9.3, §17 |
| 35 | HLD §6.7 describes the point id without a generation | The point id formula includes the generation, so two generations of a collection can coexist (ID-6) | §4.5 |
| 36 | HLD §12 lists five document events | Ingestion publishes a sixth, `DocumentVisibilityChanged`, which replaces the C-I6 call once R&G consumes it (R&G coordinator decision; R&G LLD 5.7.16a row 2, line 3081: agreed; the consumer is built in R&G rev 2.199 on its local branch, not merged) | §11.3, §6.4 |

### 1.3 How a document moves

```mermaid
sequenceDiagram
    participant T as Tender Service
    participant I as Ingestion
    participant R as Retrieval & Generation
    participant G as Model Gateway
    T->>I: TenderDocumentVersionReceived (tender-llm-ingestion-q)
    I->>I: row first: version received, workflow started, message acknowledged
    I->>R: C-I1 resolve or create collection
    I->>I: intake checks, unwrap key, read object by version, decrypt in memory
    I->>I: parse, chunk, enrich
    I->>G: embed
    I->>I: write chunks hidden, upsert points hidden, verify, commit state, show, activate if first
    I-->>T: DocumentIndexed (llm-document-tender-q)
    Note over R: reads is_current points. Never writes
```

Every step has a failure class: **hold** (a dependency is busy, retry), **quarantine** (the file or a contract is bad, keep with a reason), or **dead-letter** (the message cannot be read). §13 states the rule once.

### 1.4 How to read this document

- *LLD decision* marks a choice this document makes that the HLD does not carry. *Proposed* means it waits for its approver in §23.
- **D-n** a scope decision and **ID-n** an Ingestion design decision (§23); **OQ-n** an open question (§19); **S-nn, P-1, E-1** state transitions (§6); **I-n** Ingestion's own routes (§5.2; not the Worker Pool's open items I-1 and I-2, which are always written "Worker Pool I-1"); **J-n** sweeps (§13.4); **AL-n** alerts (§15.5). **DEP, RLS, TRG, ST, CH, EM, WK, EVT, SEC, INT, CI, ISO, ADV** are rule families (§24.2). **C-In** are Retrieval & Generation's route numbers (R&G LLD §5.4). A name with an owner's prefix ("HLD D-32", "R&G OQ-62", "Worker Pool I-1") is that owner's.
- "Now" and "at launch" mean what is built to go live first. "Later" means after that. No other release labels are used.
- A number marked *to be measured* has no source yet. A value marked *design default* is a starting value and not a measurement.
- Line numbers cite the peer file named beside them. REG is `docs/contracts-register.md`. R&G is the R&G LLD.

### 1.5 Terms used throughout

| Term | Meaning |
|---|---|
| Document version | One uploaded version of one document. Identified by Tender's `document_version_id`, which Ingestion uses as its own id (ID-3) |
| Logical document | The document across its versions: `(tenant, tender or tenant-level, document_id)` |
| Handover | The `TenderDocumentVersionReceived` event and the object it names |
| Hold | Retry later; the version stays where it is; nothing is quarantined for a busy dependency |
| Quarantine | A version that failed and is kept, with a reason, until a person retries it, a successor replaces it, or it is purged |
| Hide, show | Flip `is_current` false or true on a version's rows and points. Done only by the visibility step (§6.4) |
| Visibility step | The one routine, under the document lock, that decides which version of a logical document is visible (§6.4) |
| Tenant registry | A table of tenant ids and their status, with no row security, that sweeps and consumers read (§4.3.3) |
| Collection | R&G's corpus boundary: one per tender, per tenant (tenant-wide), or the reference corpus. R&G owns the row; Ingestion holds the id |
| Index generation | A numbered build of a collection's vectors for one embedding profile. R&G owns its row. Generation 1 is created already verified |
| Embedding profile | The Gateway profile that names the embedding model and its dimension. Not a constant in Ingestion (ID-9) |
| IR | The intermediate representation: parsed pages, page-addressed, written once per version |
| Point | One Qdrant vector with its payload. One point per chunk |
| Placement | A collection's `physical_collection` name and `shard_key`, returned by R&G. Ingestion never computes them |
| Erasure ledger | A small table of ids and times that proves what was erased. It holds no content (ID-14) |

---

## 2. Service Responsibilities and Boundaries

### 2.1 In scope

| # | Responsibility | Section |
|---|---|---|
| R-1 | Consume Tender's handover and lifecycle events; validate; make one row per version first | §7.1, §11.4 |
| R-2 | Resolve the collection through R&G (C-I1), write to the placement it returns, and activate a new collection (C-I4) | §7.2, §7.7 |
| R-3 | Read the object by version, unwrap the data key through the transit engine, decrypt in memory | §7.3, §14 |
| R-4 | Parse (cascade), chunk, enrich with the pinned Domain Profile, embed through the Gateway | §7.3 to §7.6 |
| R-5 | Store in Postgres and Qdrant in a fixed order; verify; commit | §7.7 |
| R-6 | Quarantine with a reason; retry on request; reconcile dead letters | §7.8, §13 |
| R-7 | The document-version state machine; supersession on revision | §6 |
| R-8 | Hide and restore; role correction; re-index | §8.1, §10 |
| R-9 | Erasure: document purge, whole-tender purge, tenant purge | §8 |
| R-10 | Status API and the re-index route | §5 |
| R-11 | Events out through the outbox | §11 |
| R-12 | Promotion copy and source delete (C-I7, C-I10), the result report (C-I8) | §10.3 (*out of launch*, D-7) |
| R-13 | Tenant isolation at every store | §4.4, §14 |

### 2.2 Out of scope (owned elsewhere)

| Not here | Owner |
|---|---|
| Upload, archive expansion, source storage, virus scan on upload (Tender HLD §9, TND-D140), the file's encryption | Tender |
| Document role classification and the taxonomy | Tender and Domain Profile. Ingestion copies the role. The proposal capability is R&G's route R-6 (§11.3) |
| Collections, grants, retention policy, index-generation rows, the generation cutover | Retrieval & Generation |
| Retrieval, generation, verification | Retrieval & Generation |
| Model serving, routing, residency, quota | Model Gateway and Platform |
| Translation (English-only pipeline; ownership open, HLD D-32) | Open (OQ-31) |
| Legacy `.doc`, `.xls`, `.ppt`; semantic or near-duplicate matching; cross-tender parse reuse | Not built |
| Retention sweep by policy (C-I5) | Later, after launch (HLD §5.1; R&G LLD C-I5 row) |
| Paid parsing SDKs and cloud parsing services, even as a fallback | Not used (D-12, ID-22) |

### 2.3 Ownership splits that need stating

| Split | Rule | Source |
|---|---|---|
| Version state | Ingestion alone writes `document_version.state`. Tender acts only through events and the re-index route | HLD §5.1 |
| Collection rows | R&G alone writes them. Ingestion holds a plain `collection_id` with no foreign key and no grant on R&G's tables | R&G LLD §4.1 (LD-41) |
| Generation cutover | R&G performs the flip. Ingestion calls C-I4 once per collection, for its first activation (§7.7 step 10) | R&G LLD 2294, 6216 |
| Qdrant | Ingestion is the sole writer. R&G holds read only (DEP-5 in R&G) | R&G LLD 4920 |
| Document id in events | Tender's `document_id` and `document_version_id` are the identity. Ingestion invents no document id | ID-3 |
| Purge clock | Tender owns it. Ingestion erases when Tender sends the purge event | ID-13 |
| Language configuration | *Proposed:* Ingestion authors it, since it consumes most of it | D-13; HLD v0.36 §9.3 leaves it open |

### 2.4 Ownership boundary at a glance

| Concern | Tender | Ingestion | R&G | Gateway | Platform |
|---|---|---|---|---|---|
| Source file and its key | owns | reads | | | transit engine |
| Version state | reads (events) | **owns** | | | |
| Chunks, points, lexical | | **owns, writes** | reads | | Qdrant, Postgres |
| Collection row, generations | | holds id | **owns** | | |
| Embeddings | | calls | | **serves** | capacity |
| Erasure | sends purge events | **erases** | erases its own copies | | backups |

---

## 3. Architecture and Module Layout

### 3.1 Module boundaries

One deployable image with one process role: the HTTP, consumer and relay process (§17.2). The activities run in the Ingestion workers deployment, its own repository (§9, D-2). The code is layered as in the R&G service (`src/rag/` there, `src/ingestion/` here):

`domain` ← `application` ← `infrastructure` / `presentation`

| Layer | Holds | May import |
|---|---|---|
| `domain` | State machine, version and chunk types, point-id function, intake rules, quarantine registry | standard library and `ingestion.domain` only |
| `application` | Use cases, ports (interfaces for stores, Gateway, R&G, key service, events), stage logic | domain, application, and `fastapicommon.logging` |
| `infrastructure` | Postgres repositories, Qdrant adapter, S3 adapter, Gateway client, R&G client, key unwrapper, outbox and inbox, parsers | anything except `presentation` |
| `presentation` | FastAPI app, routes, error mapping, identity | all |
| `engine` | The versioned API the workers import (§9.2); no `temporalio` | application; `engine.bootstrap` is the composition root and also reaches infrastructure |

Business modules sit under `domain` and `application`:

| Module | Owns |
|---|---|
| `intake` | Handover validation, row-first write, logical-key checks, duplicate handling |
| `lifecycle` | State machine, compare-and-set transitions, the visibility step, hide and restore |
| `pipeline` | Parse, chunk, enrich, embed, store stages |
| `collections` | The client of R&G's C-I routes; placement handling |
| `erasure` | Purge workflows, the erasure ledger, tenant purge |
| `reindex` | Re-index requests, role correction, the manual retry route |
| `promotion` | C-I7 and C-I10 hosting, the copy job, the C-I8 report (*out of launch*, D-7) |
| `events` | Published and consumed event types, schemas |

`corpusscope` is **vendored** from the R&G repository (copied in), as R&G's LLD §3.1 states for Ingestion. Ingestion uses it to build Qdrant filters on every delete, scroll and count, so a mis-scoped delete cannot widen. Ingestion still reaches the collection *tables* through HTTP only. `corpusscope` sits outside the four layers and may import only the standard library, pydantic, `qdrant_client` and itself, as in R&G's architecture test.

### 3.2 Dependency rules (enforced in CI)

| # | Rule |
|---|---|
| DEP-1 | The Qdrant client is importable only from `ingestion.infrastructure.qdrant` and the vendored `corpusscope` |
| DEP-2 | HTTP clients are built only in `infrastructure` (Gateway, R&G, IAM, the readiness probes) through the platform client factory, **always with `forward_identity=False`** (`fastapicommon` 0.9): the caller names the tenant on each call (an event's envelope), and the 0.9 default drops an explicit `x-tenant-id` when no request context is bound (R&G's C-I1 answered `401` to every call until this was set: 89 integration tests). With it off, only `traceparent` and `x-request-id` leave. **One exception, the key service (OpenBao):** the key client is Platform's `platform-encryption` library, which owns its own `httpx` client and sends only the token, `Content-Type` and `Accept` (tested inside a request context: no identity or trace header leaves); the readiness probe of the key service is plain `httpx`, with `OPENBAO_CA_FILE` when set, because Platform's handoff of 15 December 2026 says "Don't use `create_platform_http_client`, because it forwards identity headers" |
| DEP-3 | `domain` imports the standard library and `ingestion.domain` only. `application` adds `fastapicommon.logging` |
| DEP-4 | **Every database connection, setting and operation goes through `pgcommon`** (the Technical Lead's rule of 16 December 2026): no `asyncpg`, `psycopg` or `sqlalchemy` import anywhere in `src/ingestion`, `infrastructure` included; the migration DSN comes from `pgcommon.migration_dsn_from_env_strict` (`MIGRATION_DATABASE_URL`); pools are a `pgcommon` `Config` and `Pool`, with the tuning (`PG_STATEMENT_TIMEOUT`, `PG_LOCK_TIMEOUT`, `PG_ACQUIRE_TIMEOUT`, `PG_SLOW_QUERY_THRESHOLD`, `PG_MAX_CONN_LIFETIME`) read by `pgcommon.config_from_env` as R&G's pools do (the DSN, pool name and size, PgBouncer mode and the tenant provider stay ours, from Settings; R&G reads its migration DSN from its own Settings, we read ours through `pgcommon.migration_dsn_from_env_strict`); `pgcommon`'s logs, spans and metrics go through `fastapicommon` (DEP-8). Error bodies only through `fastapicommon`. The AWS SDK (`boto3`, `aioboto3`) only in `infrastructure.storage`. No `qdrant_client` outside DEP-1 |
| DEP-9 | **Events, the outbox and the dedup of processed messages go through `eventcommon` only** (the Technical Lead's rule): publishing is `eventcommon.outbox`, consuming is `eventcommon` with each message run through `eventcommon.inbox.Store.process` (**built for the handlers, which take the `Once` port and are driven by the tests; the SQS consumer loop that builds `once` from a real envelope is not built, A1.1**), which claims the envelope id for the consumer and runs the work in one transaction that also binds the tenant through the pool. No SQL in `src/ingestion` names `processed_events`, `outbox_events` or `outbox_dead_letters`. The application layer sees only the `Once` port and never the envelope. The two login roles carry `search_path = ingestion` at **role level**, because `eventcommon`'s SQL is unqualified and `llm_corpus` also holds R&G's own outbox tables in `public` (checked locally; Platform provisions the roles, `docs/open-items/platform.md`) |
| DEP-10 | **`temporalio` is imported only by `ingestion.infrastructure.temporal`**, the workflow starter (and never by the engine, WD-4). The starter starts the Ingestion Workers' workflows **by name** (`IngestVersionWorkflow`, `EraseScopeWorkflow`) with input dataclasses that carry the workers' own field names, and imports none of their code (`llm_ingestion_workers` is refused by the same test). Names, ids, queues, reuse policies and input shapes were read from the workers repository, branch `feat/ingestion-workers-build` (`workflows/names.py`, `types.py`, `queues.py`; Ingestion Workers LLD 5.2) |
| DEP-11 | **No cipher code of ours** (the owner, 22 December 2026). Platform's `platform_encryption` does the key unwrap and the verifying decrypt and is imported by one module, `ingestion.infrastructure.decrypt`; no `cryptography`, `Crypto`, `Cryptodome` or `nacl` import anywhere in `src/ingestion`. Enforced by the architecture test |
| DEP-5 | No code touches R&G's tables. Enforced by the database role and by an import ban on their names |
| DEP-6 | `ingestion.engine` is imported by nothing in this service except its own bootstrap. The workers import it (WD-4 in the Worker Pool LLD: the engine has no `temporalio` dependency) |
| DEP-7 | No plaintext data key crosses a module boundary except inside the decrypt function (§14.3) |
| DEP-8 | **Logs, metrics and traces go through `fastapicommon` only** (`.logging`, `.metrics`, `.telemetry`; the Technical Lead's rule of 16 December 2026). No `logging`, `structlog`, `prometheus_client` or `opentelemetry` import and no `print` anywhere in `src/ingestion`. `pgcommon`'s own output is routed the same way: its `Config.logger` is a `StructlogLogger` over `fastapicommon.logging.get_logger`, its `Config.tracer` is `fastapicommon.telemetry.new_tracer`, and its `platform_db_*` metrics are registered at start-up with the service's identity, so one `/metrics` scrape carries both. The key-service call carries no trace headers by design (DEP-2). `eventcommon`'s `platform_events_*` metrics will be registered the same way when the relay and consumers are built |

DEP-1 to DEP-11 are checked by an AST-based architecture test modelled on `tests/architecture/test_dependency_rules.py` in the R&G repository (R&G repo, `allowed_layer_import`, lines 83 to 98).

### 3.3 Shared libraries

`fastapicommon` (middleware, error envelope, request context, logging), `pgcommon` (pools, the transaction-local tenant setting, migrations), `eventcommon` (envelope, outbox, inbox, relay), and, for the key service, `platform-encryption` (the key unwrap and the verifying decrypt of Tender's source objects; Platform's own library, 0.2.1, from public PyPI). Services use them and never re-implement them. R&G pins `platform-fastapicommon>=0.9.0,<0.10`, `pgcommon>=0.5.0,<0.6`, `eventcommon>=0.7.0,<0.8` (R&G `pyproject.toml` lines 11 to 13), and so did Ingestion from 16 December 2026 to 22 December 2026, when it moved `platform-fastapicommon` to `>=0.10.0,<0.11` (the library needs 0.10; 0.10.0 is an additive MINOR) and added `platform-encryption>=0.2.1,<0.3`. The 16 December pins were the latest on PyPI then (before that 0.8.0, 0.4.1 and 0.6.0). Ingestion pins the **latest** and relocks before every PR (working rule). The upgrade changed three things we depend on: the HTTP client factory drops an explicit identity header unless `forward_identity=False` (DEP-2), `py.typed` now ships (the mypy override is gone), and a second app in one process with a different metrics identity raises. `schemagov` validates event schemas in CI.

The HLD baseline is 3.12 or newer and says the services run 3.15 (HLD lines 115, 352); R&G requires 3.15. **Decided by the owner on 22 December 2026: Ingestion requires `>=3.14` and the image runs 3.14.11**, because Platform's `platform-encryption` library supports 3.12 to 3.14 and not 3.15 (its `pyproject.toml`, version 0.2.1). This reverses the earlier decision (OQ-14) that Ingestion shares R&G's 3.15 base image: the two services no longer share one, and the HLD line that says both require 3.15 is now untrue for Ingestion (HLD alignment, OQ-25, and `open-items/tl.md` TL9). HLD §18.2 says shared types ship from `llm-retrieval-generation` and are pinned by git tag (HLD lines 2643, 2649). Ingestion vendors `corpusscope` (R&G LLD §3.1) and imports no other R&G code; whether other shared types exist is open (OQ-3).

**PostgreSQL 19** (decision ID-25, *proposed*). The datastore is PostgreSQL 19, as in Tender's HLD (changelog 0.16, 2026-12-05: "The datastore is PostgreSQL 19", §3.3, `tender_hld 10.md` lines 600 and 6187), and R&G's local stack already runs `postgres:19-alpine` (`docker-compose.yml` line 16). `llm_corpus` is shared with R&G, so the two must run the same major version. Not verified: that RDS offers 19 for us, that `PgBouncer` and `pgcommon` support it, and that the partition and full-text features of §4.3.2 behave the same; the first integration run checks each. The HLD names no version.

### 3.4 Repository layout

```
llm-ingestion/
  src/ingestion/{domain,application,infrastructure,presentation,engine,corpusscope}
  src/langconfig/                                # vendored from R&G, with corpusscope (src/VENDORED.md)
  migrations/corpus/NNNN_name.{up,down}.sql      # schema `ingestion` of llm_corpus (§4.7); migrations/README.md
  api/asyncapi.yaml  docs/swagger/openapi.yaml   # kept by hand today, compared by tests (CI-4 would generate them)
  schemas/events/*.json                          # one JSON Schema per published or consumed type
  deploy/pgbouncer/  deploy/README.md            # the local stack; the chart, IRSA and Grafana wait on Platform
  tests/{unit,api,events,architecture,isolation,repository,integration,e2e,peers,realmodel,data}  tests/support_*.py   # R&G's folders (§3.4)
  scripts/  config/  docs/{lld,open-items,build-tracker.md,preflight.md,contracts-register.md}
  .github/{workflows,scripts}  .githooks/  .claude/{CLAUDE.md,...}
  Makefile  pyproject.toml  uv.lock  Dockerfile  docker-compose.yml  .env-example
  README.md  ARCHITECTURE.md  CONTRIBUTING.md  VERSIONING.md  CHANGELOG.md
```

`make ci` runs the gates that apply here: lock check, format, lint, type check, a row-security check that forbids a session-wide tenant setting, a route check and an error-contract check (the code, the OpenAPI and this document agree), the unit and architecture tests, and the build. R&G's migration guard, rules, DBML and swagger-drift checks have no counterpart here, and a vulnerability scan (`pip-audit`) and an OWASP scan run in the pipeline. The coverage gate is 95 percent over unit and integration together (`make cover-check`, on a machine with the real stack), and a floor over the unit tier alone on GitHub, which cannot run the integration tier.

Workflow definitions and registration live in a separate Ingestion workers repository (D-2; `llm-ingestion-workers`, created, D-9) and import `ingestion.engine` by a pinned tag. The TL decided this; the Worker Pool's open item I-1 is therefore answered "no" (OQ-3).

---

## 4. Data Model

### 4.1 Store topology and write authority

| Store | Ingestion | R&G | Others |
|---|---|---|---|
| Postgres `llm_corpus`, schema `ingestion` (§4.7): `document_version`, `chunk`, `reindex_request`, `quarantine`, `version_tombstone`, `pending_role`, `promotion_job`, `c_i6_intent`, `erasure_ledger`, `tenant_registry`, `processed_events`, outbox | **writes** (role `ing_app`) | reads `chunk` and `document_version` through a read role | |
| Postgres `llm_corpus`: `collections`, `index_generations`, `collection_grants`, `retention_policies`, `tenant_lifecycle` | **no grant**. Holds `collection_id` as a plain uuid | **writes** | |
| Qdrant (physical collections) | **sole writer**; creates and configures them to §4.5 | read only | |
| S3: parse intermediates and OCR cache under `ingestion/` | **writes, erases** | | |
| S3: erasure ledger objects (§8.6) | **writes** (append only) | | Platform provisions the locked bucket |
| S3: source object | **reads** by version | | Tender owns, encrypts, deletes |
| Valkey | keys under `{tenant_id}:` (§4.6) | own keys | |

The split is enforced by distinct database roles (HLD §4.1; R&G LLD 215, DEP-5). R&G names its roles `rag_app`, `rag_activity` and `rag_owner` (R&G LLD 306 to 308). This document uses `ing_owner` (owns tables, runs migrations, never logs in), `ing_app` (the API and consumers, no BYPASSRLS), `ing_activity` (the engine's activities in the worker pods; the HLD v0.37 has the worker pool write under activity-scoped database roles, HLD line 807 (R&G's local HLD v0.38 changes it to read only), as R&G does with `rag_activity`, R&G LLD 307) and a read grant on `chunk` and `document_version` to R&G's read role. Creation order of the grant (R&G's roles come from R&G's own first migration) and the names Platform will use are open (OQ-2). R&G's LLD says no role is BYPASSRLS (R&G LLD 348). Ingestion follows that: sweeps bind each tenant in turn, and the list of tenants is read from `tenant_registry`, which has no row security and holds ids only (ID-12).

### 4.2 Enumerated types

| Type | Values | Note |
|---|---|---|
| `version_state` | `received`, `parsing`, `indexed`, `quarantined`, `superseded`, `purged` | HLD §5.1. `purged` is terminal |
| `quarantine_reason` | `unsupported_format`, `size_exceeded`, `virus_scan_failure`, `out_of_taxonomy`, `empty_extraction`, `parse_timeout`, `embed_failure`, `store_failure`, `collection_contract_violation`, `collection_purging`, `input_contract_violation`, `limit_exceeded`, `stage_failure` | Closed registry in §22. An unknown triple is `stage_failure` with cause `unclassified` and an alert |
| `quarantine_class` | `document`, `contract`, `platform` | |
| `reindex_reason` | `manual_retry`, `role_corrected` | |
| `reindex_status` | `pending`, `running`, `done`, `failed` | |
| `erasure_status` | `intent`, `running`, `completed` | Working copy of the ledger (§8.6): `intent` when the erase starts, `completed` when it ends. Migration 0009 |
| `erasure_scope` | `document_version`, `tender`, `tenant` | |
| `tenant_status` | `active`, `purging`, `purged` | |
| `knowledge_level` | `TENDER`, `TENANT_WIDE`, `REFERENCE` | From R&G's C-I1 answer; never a constant (R&G LLD 2026) |
| `script_direction` | `ltr`, `rtl`, `mixed` | Recorded on the chunk (HLD line 1063) |

### 4.3 Tables

All tables live in schema `ingestion` of `llm_corpus`. Ids are UUIDv7 except where Tender supplies one. Every table has `tenant_id uuid NOT NULL` **except** `processed_events` and the outbox tables. Editable tables carry `created_at`, `updated_at`, `record_version`; append-only tables carry none.

#### 4.3.1 `document_version`

One row per version. The primary key is **Tender's `document_version_id`** (ID-3). Tender maps every event we send by it (Tender LLD 8628).

```sql
CREATE TABLE document_version (
  document_version_id   uuid PRIMARY KEY,          -- Tender's id, echoed on every event
  tenant_id             uuid NOT NULL,
  tender_id             uuid,                      -- NULL: tenant-level version (Tender LLD 8472)
  document_id           uuid NOT NULL,             -- Tender's logical document id
  version_number        integer NOT NULL,          -- Tender's ordinal; the integer DocumentPurged carries
  object_key            text,                      -- nulled at purge (§8.5)
  object_version_id     text NOT NULL,
  wrapped_data_key      text,                      -- wrapped, never the plain key; nulled at purge
  data_key_version      integer NOT NULL,
  media_type            text NOT NULL,
  extension             text,
  size_bytes            bigint NOT NULL,           -- Tender's plaintext size (Tender LLD 9601)
  sha256                text NOT NULL,             -- hash of the plaintext bytes (Tender LLD 9770)
  document_role         text,                      -- NULL only while received or quarantined for role_absent
  role_confidence       numeric NOT NULL,
  role_set_by_person    boolean NOT NULL,
  role_version          integer NOT NULL,
  tender_restricted     boolean NOT NULL,
  duplicate_of_version_id uuid,
  is_replacement        boolean NOT NULL,
  majority_language     text,                      -- document-level majority, BCP-47 (HLD line 1059)
  pages_needs_review    integer NOT NULL DEFAULT 0, -- pages the cascade could not read (PC-7)
  pages_parsed          integer,                   -- pages read, recorded for later metering (OQ-45); never a metric label
  ocr_pages             integer,                   -- pages that went through OCR (OQ-45)
  state                 version_state NOT NULL DEFAULT 'received',
  hold_reason           text,                      -- set while a recorded hold is open (§22.3)
  held_since            timestamptz,
  hold_seconds          integer NOT NULL DEFAULT 0, -- total time spent in closed holds; J1 subtracts it from the workflow bound (§13.4)
  admitted_at           timestamptz,               -- set by `admit_version` (EA-4); a `received` version with it set counts against its tenant's cap with the `parsing` ones, so two admissions cannot take the last slot (§17.3). Migration 0010
  indexed_notified_at   timestamptz,               -- set in the transaction that writes DocumentIndexed (§7.7 step 11); null while the version is indexed but not yet visible and active
  collection_id         uuid,                      -- set once; moved only by a promotion (§10.3)
  promoted_from_collection_id uuid,                -- kept after a promotion (§8.2, §10.3)
  physical_collection   text,
  shard_key             text,
  knowledge_level       knowledge_level,
  index_generation      integer,                   -- the collection's active_index_generation when written
  embedding_profile     text,
  domain_profile_version text,
  language_config_version text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  record_version integer NOT NULL DEFAULT 1,
  UNIQUE (tenant_id, document_version_id),
  CHECK ((collection_id IS NULL) = (knowledge_level IS NULL)),
  CHECK (state NOT IN ('parsing','indexed') OR collection_id IS NOT NULL),
  CHECK (document_role IS NOT NULL OR state IN ('received','quarantined','purged'))
);
CREATE UNIQUE INDEX uq_dv_logical ON document_version
  (tenant_id, COALESCE(tender_id, '00000000-0000-7000-8000-4c4c4d000001'::uuid), document_id, version_number)
  WHERE state NOT IN ('quarantined','purged');
```

Rules:

- The placement fields are written once by `UPDATE ... WHERE collection_id IS NULL`. The same values again are a no-op. Different values are a contract defect, **except** the move a promotion makes (§10.3). `resolve_collection` reads the row first and returns a stored placement without calling R&G, so a different answer meets a stored one only when two attempts race; that call then holds (`unclassified`, alert) and the retry returns the stored placement. It does not quarantine, because the first writer's placement is the one in force.
- The saved placement is what erasure uses if R&G later answers `404` for a collection (§8.3).
- `wrapped_data_key` is stored from the event (ID-4, *proposed*). The object's own metadata holds the same value (Tender LLD 9772); intake asserts the two are equal. A workflow never carries it.
- No file name, no `content_type`, no `source_bytes_ref`. Tender sends none (Tender LLD 8477).
- The `COALESCE` sentinel is R&G's `TENANT_WIDE` value so a tenant-level version has a unique logical key (R&G LLD 2040 to 2060).
- The logical-key index is partial so a conflicting arrival can be inserted and **immediately quarantined** (`input_contract_violation`, cause `version_key_conflict`) in the same transaction, and Tender hears about it (§7.1.3). A raw unique violation never reaches the consumer.
- `hold_reason` and `held_since` are what the liveness sweep and the status route read (§13.4).

#### 4.3.2 `chunk`

One row per chunk per generation per collection. It holds **every field the Qdrant payload carries**, so the payload can be rebuilt from it. **Vectors are not stored**, so a Qdrant rebuild means a re-embed through the Gateway (§17.8).

```sql
CREATE TABLE chunk (
  document_version_id uuid NOT NULL,
  chunk_ordinal       integer NOT NULL,
  index_generation    integer NOT NULL,
  collection_id       uuid NOT NULL,
  tenant_id           uuid NOT NULL,
  tender_id           uuid NOT NULL,               -- real id, or R&G's TENANT_WIDE (00000000-0000-7000-8000-4c4c4d000001) / REFERENCE (…000002), exactly as in `corpusscope/model.py` lines 16 to 18
  chunk_id            text GENERATED ALWAYS AS (document_version_id::text || ':' || chunk_ordinal::text) STORED,
  document_id         uuid NOT NULL,
  document_version    integer NOT NULL,            -- version_number
  knowledge_level     knowledge_level NOT NULL,
  language            text NOT NULL,               -- BCP-47; 'und' if unknown
  script_direction    script_direction NOT NULL,
  document_role       text NOT NULL CHECK (document_role <> ''),
  document_title      text NOT NULL CHECK (document_title <> ''),
  heading_path        text[] NOT NULL DEFAULT '{}',
  clause_ref          text,
  page_number         integer,
  bbox                jsonb,                       -- bounding box on the page (PC-3); not in the payload
  "references"        text[] NOT NULL DEFAULT '{}', -- raw cross-references (PC-6); not in the payload
  entity_types        text[] NOT NULL DEFAULT '{}',
  is_sub_span         boolean NOT NULL DEFAULT false,
  parent_chunk_id     text,
  lane                text NOT NULL,               -- parse lane (HLD line 1033)
  parser_id           text NOT NULL,
  parser_version      text NOT NULL,
  chunker_version     text NOT NULL,
  embedding_model_version text NOT NULL,
  profile_version     text NOT NULL,               -- Domain Profile version used (§7.5)
  profile_ingestion_version text NOT NULL,         -- its ingestion-time component (§7.5)
  language_config_version text NOT NULL,           -- language-configuration version in force (§7.5)
  text                text NOT NULL CHECK (text <> ''),
  tsv                 tsvector NOT NULL,           -- 'simple' configuration (see below)
  is_current          boolean NOT NULL DEFAULT false,
  created_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, document_version_id, chunk_ordinal, index_generation, collection_id),
  FOREIGN KEY (tenant_id, document_version_id)
    REFERENCES document_version (tenant_id, document_version_id)
) PARTITION BY HASH (tenant_id);
CREATE INDEX ix_chunk_scope ON chunk
  (tenant_id, tender_id, collection_id, index_generation, is_current);
CREATE INDEX ix_chunk_tsv ON chunk USING gin (tsv);
```

**Lexical read contract.** R&G's built lexical query reads this table read-only. It selects `tenant_id, tender_id, collection_id, index_generation, is_current, chunk_id, document_id, document_version, document_title, document_role, language, heading_path, clause_ref, parent_chunk_id, text, tsv`, with `tsv` a `tsvector` built with the **`simple`** configuration and queried with `websearch_to_tsquery('simple', ...)` (R&G repository, `src/rag/infrastructure/retrieval/lexical.py` lines 3 to 8, 27 and 58). R&G's LLD 2.190 stated no such contract (it said only that Ingestion owns the lexical index, R&G LLD 215); rev 2.192 section 5.7.16a (3068, 3070) now agrees a read view and the breadcrumb string, so this table's column names and the `simple` configuration are an **assumption of R&G's code** that Ingestion adopts now. A per-language configuration would make stemmed vectors that R&G's unstemmed query cannot match, so it waits for both sides to agree (OQ-11). The table name is a setting on R&G's side (`LEXICAL_TABLE`) and must point at `ingestion.chunk`. Without this, R&G falls back to dense-only search with a degradation marker (R&G LLD 5386, 2623).

**The versioned read view (agreed with R&G).** R&G reads only `ingestion.v_chunk_read_v1`, with SELECT granted to `rag_app` **and `rag_activity`** (**agreed with R&G**, R&G session answers RG-A5 to RG-A5.5: the workers' engine runs the retrieve step, lexical half included, inside the activity through the corpus login, a member of `rag_activity`; the API uses a member of `rag_app`; R&G sets `LEXICAL_CHUNKS_TABLE` to the view in both charts on its branches, not merged; the grant itself is **not verified**, and no real database has the `ingestion` schema yet: R&G's `migrations/corpus/0000_roles.up.sql` on `origin/main` grants `USAGE` on schema `public` only and default privileges inside `public`, so nothing yet lets `rag_app` reach schema `ingestion`; the grant of `USAGE` on schema `ingestion` and `SELECT` on the view is ours, in our migration, and the login names are Platform's, OQ-2, ID-29); R&G's identifier check accepting `schema.name` is **merged** (R&G `origin/main`, `lexical.py`: a table is `name` or `schema.name`). The view is `security_invoker`, so row security applies. Columns, 18: `tenant_id uuid`, `tender_id uuid` (the real id, or R&G's `TENANT_WIDE` or `REFERENCE` value exactly, because R&G joins on it), `collection_id uuid`, `index_generation integer`, `is_current boolean`, `chunk_id text`, `document_id uuid` (Tender's logical document id, the same value as in every payload and in `DocumentPurged`), `document_version integer`, `document_title text`, `document_role text`, `language text`, **`heading_path text`** (`array_to_string(heading_path, ' > ')`; the `chunk` table keeps the array), `clause_ref text`, `parent_chunk_id text`, `text text`, `tsv tsvector` (`simple`), `lexical_config text` (a constant `'simple'`), `language_config_version text`. A contract test runs in both repositories. **What the database enforces (verified on Postgres 19):** because the view is `security_invoker`, the reader needs privileges on the table beneath it, so migration `0003` grants `rag_app` and `rag_activity` `SELECT` on exactly these 17 columns of `chunk` (all of the view's columns except the two computed ones), and those roles can read them directly under row security; they cannot read `bbox`, `references`, any other column, or any other table, and cannot write. "R&G reads only the view" is therefore a contract held by both repositories' tests, not a database rule. A view owned by `ing_owner` without `security_invoker` would make it a database rule, but `security_invoker` was agreed with R&G, so that choice is theirs and is open (R&G open-items row RG-M1). RLS-7 still hides reference rows from a tenant-bound read, so a reference collection is dense-only until the reference corpus has an owner (OQ-15). See OQ-41.

Rules:

- The key includes `index_generation`, so two generations of one version coexist until cutover (R&G LLD IG-4). It also includes `collection_id`, so a promotion copy (§10.3) can insert the target's rows beside the source's. Every read and write of `chunk` filters on `collection_id` too.
- **The table is partitioned by hash of `tenant_id`**, so no lexical scan crosses a tenant before filtering (HLD lines 518, 1853); the primary key leads with `tenant_id` because a partition key must be in it. The number of partitions is *to be measured* (`chunk.partitions`). Qdrant is partitioned by the shard key (R&G LLD 2038).
- `is_current` is written **false** and is true only after the commit and the visibility step (§6.4). The lexical index is `chunk.tsv` itself, with the same flag as the point (R&G LLD 2036: a one-sided flag is worse than none).
- `heading_path` and `clause_ref` are R&G's names (R&G LLD 2016). The old `section_path` and `clause_number` are retired.
- `document_title`: R&G confirmed it as the document's **file name** at rev 2.22, with Tender to send the name later (R&G LLD 6368, 6758; but 2015 says the title source is proposed, not agreed). Tender sends no name (Tender LLD 8477). Until Tender adds `document_name` to the handover (Tender question), Ingestion derives the title from the first heading, else the text of `document_id`, and never a file name it does not hold (OQ-11).
- `parent_chunk_id` and `is_sub_span` are present, false and null until sub-spans exist (OQ-12).
- The text is stored twice (row and Qdrant payload) and `tsv` holds lexemes. All three are content and are erased together (§8.5).

#### 4.3.3 Other tables

| Table | Columns that matter | Rules |
|---|---|---|
| `tenant_registry` | `tenant_id` primary key, `status` (`active`, `purging`, `purged`), `changed_at` | **No row security; ids only.** Written at the first S-01 of a tenant. Read by every consumer in the transaction that writes S-01, so a late event never recreates a purged tenant. Sweeps list tenants from it. A tenant `purged` stays in it (ID-19) |
| `reindex_request` | `request_id`, `document_version_id`, `reason`, `role_version`, `status`, `requested_by`, `completed_at`, editable columns | One `pending` or `running` row per version (partial unique index). `role_version` required when reason is `role_corrected` |
| `pending_role` | `document_version_id`, `document_role`, `role_version`, `tenant_id` | A role event that arrives before its version or while the version is `parsing`; upsert keeps the highest `role_version`. Applied when the row can take it (§10.2) |
| `quarantine` | `quarantine_id`, `document_version_id`, `reason`, `class`, `stage_failed`, `cause`, `details jsonb`, `created_at` | Append-only. One row per quarantine. `failure_count` is **computed** (rows for the version), never stored; Tender reads it and it never decreases (Tender LLD 9679). `details` holds identifiers and codes, never content |
| `version_tombstone` | `document_version_id`, `tenant_id`, `status` (`deleted`, `restored`, `purged`), `event_time`, `event_id` | Written first when a delete, restore or purge arrives, even before the version exists. A `purged` row accepts no other status, and a later delete or restore is a **no-op** in the handler, not a raised error. `purged` rows are kept for a bounded time (OQ-13) |
| `promotion_job` | `migration_id` primary key, `tenant_id`, `tender_id`, `source_collection_id`, `target_collection_id`, `target_index_generation`, `status`, `points_reported`, `workflow_id`, editable columns | Partial unique index on `(source_collection_id, target_collection_id)` while open. States §10.3. Erasure reads it to find the target collection (§8.3) |
| `c_i6_intent` | `intent_id`, `collection_id`, `tenant_id`, `reason`, `created_at`, `done_at` | Written in the transaction of a hide, restore or role change; a sweep and the workflow retry C-I6 until R&G acknowledges (§6.5). Not content |
| `erasure_ledger` | `ledger_id`, `scope`, `target_id`, `collection_ids uuid[]`, `placement jsonb`, `status`, `started_at`, `completed_at`, `counts jsonb` | Working copy of the durable ledger in S3 (§8.6). Unique on `(scope, target_id)` so a retry updates instead of repeating. Ids, counts and times only (ID-14) |
| `processed_events` | `(event_id, consumer)` primary key, `processed_at` | Written in the same transaction as the effect. For an erase event the effect is "start the erase workflow with a fixed id" (§8.2). Pruned after 8 days (Tender LLD 8629 uses the same figure) |
| outbox tables | library-owned (`eventcommon`); `tenant_id` is text | No row security; only the relay reads them (R&G LLD RLS-1, OBX-4). Own schema and ledger name, not R&G's (§4.7) |

### 4.4 Row-Level Security, triggers, immutability

Every tenant table carries this policy, identical in shape to R&G's (R&G LLD 1769 to 1781; `migrations/corpus/0002_corpus_tables.up.sql` line 199):

```sql
ALTER TABLE <t> ENABLE ROW LEVEL SECURITY;
ALTER TABLE <t> FORCE ROW LEVEL SECURITY;
REVOKE ALL ON <t> FROM PUBLIC;
CREATE POLICY tenant_isolation ON <t>
  USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
```

| # | Rule |
|---|---|
| RLS-1 | The tenant setting `app.tenant_id` is bound **inside each transaction** with `set_config(..., true)` by `pgcommon`, so it clears at commit or rollback. It is never session-wide. `make rls-check` forbids a non-local `SET`. **Every statement runs inside an explicit transaction**, so a pooled connection never carries a setting between callers |
| RLS-2 | `NULLIF(..., '')` stops an empty setting from raising a cast error. A missing setting returns zero rows (fail closed) |
| RLS-3 | The pool runs behind PgBouncer in transaction mode. Start-up asserts `PG_BOUNCER_MODE` is exactly `true`, and runs a **probe**: set a tenant in one transaction and read the setting in the next on the same pool; the service refuses to start if it is still set (R&G `config.py` line 409 asserts the flag only) |
| RLS-4 | Outbox tables, `processed_events`, `tenant_registry` and the migration ledger are exempt and stay exempt (R&G LLD RLS-1 for the first three) |
| RLS-5 | The tenant in a path or body is never the authority. It comes from the request context or the event envelope |
| RLS-6 | Child tables use composite foreign keys `(tenant_id, id)`, so a row cannot point at another tenant's parent |
| RLS-7 | The reference corpus is **out of scope for Ingestion now**. R&G's read policy admits the `PLATFORM` sentinel on its own tables (R&G LLD 1795); the uniform policy here does not, so reference rows in `chunk` would be invisible to a tenant-bound read. Who loads the reference corpus is R&G's open item (R&G LLD COL-5, D-8) (OQ-15) |
| RLS-8 | **A partition is reachable by name, and a new table inherits default privileges.** A query through `chunk` applies only the parent's policy and needs no privilege on a partition; a query that names a partition applies the partition's own. So no runtime role (`ing_app`, `ing_activity`, `rag_app`, `rag_activity`) holds any privilege on a `chunk` partition, and each partition forces row security with the same policy (migration 0012). The default privileges of `ing_owner` no longer grant `ing_app` anything on a new table or sequence, so a narrower `GRANT` is the whole grant. Migration 0013 named the three grants that still held only through the default (`document_version` and `chunk` SELECT for `ing_app`, and took `ing_app`'s access to the read view away). `tests/isolation` asserts the exact privileges of both runtime roles on every relation of the schema, and the catalogue probe (`python -m ingestion.infrastructure.rls_check`, run by `tests/isolation`) checks that each partition forces row security with the uniform policy and that no runtime role can reach it. `make rls-check` is only a grep for a session-wide tenant setting and needs no database |
| TRG-1 | `set_updated_at()` and `record_version` triggers on editable tables, skipped when nothing changed |
| TRG-2 | A state change is a compare-and-set `UPDATE ... SET state = :to WHERE document_version_id = :id AND state = :from` |
| TRG-3 | A trigger refuses any move out of `purged`, and any move out of `superseded` except to `purged` and, under the document lock, to `indexed` (S-09) |
| TRG-4 | `version_tombstone` accepts no change from `purged` |
| TRG-5 | `chunk` is immutable after write except `is_current` and `document_role`: a trigger refuses an update of any other column (HLD line 1823; deviation 18) |

**The document lock.** Every flip of `is_current`, every state move of a version of one logical document, and every purge takes `pg_advisory_xact_lock` on a hash of `(tenant, tender or sentinel, document_id)` inside an explicit transaction (§6.4). It is a transaction lock, never a session lock, which is unsafe under PgBouncer.

### 4.5 Qdrant contract

The contract is R&G's (R&G LLD §4.10, lines 2010 to 2077) and R&G's built code. This section states what Ingestion writes.

**Point id.** `point_id = uuid5(NS_CHUNK, "{document_version_id}:{chunk_ordinal}/{index_generation}")`. `NS_CHUNK` is a constant in the code and never comes from configuration. R&G states constraints and no formula: the id must be recomputable, derive only from the tenant's own versions, and carry the shard key on every delete (R&G LLD 6109). This formula meets them (ID-6). The collection is not in the formula, so a promotion copy of the source's active generation keeps each id in the target collection when the generations are equal, which is the usual case (§10.3). UUIDs are written as lowercase strings (R&G LLD 2060). R&G's dense path falls back to the point id for `chunk_id` (R&G repository `qdrant.py` line 68), so the two must never disagree.

**Payload: twenty fields.** Ten are filtered and nine of those carry an index now (`chunk_id` is not indexed yet). Ten are carried and read back. R&G's list has nineteen of them; `document_version_id` is the twentieth, added by agreement with R&G.

| Field | Type | Group | Source |
|---|---|---|---|
| `tenant_id`, `tender_id`, `collection_id`, `index_generation` | uuid, uuid, uuid, int | filtered, indexed (the mandatory compound filter) | version row and C-I1 answer |
| `is_current` | bool | filtered, indexed | false when written; true after the visibility step |
| `document_role` | keyword | filtered, indexed | version row; non-empty, `unknown` allowed |
| `language` | **text**, word tokenizer, lowercase | filtered, indexed | BCP-47; `und` matches no language filter. R&G filters with `MatchText` on the primary subtag, so a keyword index would not serve it (R&G repository `src/rag/corpusscope/filters.py` lines 84 to 102) |
| `entity_types` | keyword[] | filtered, indexed | types only, never values; `[]` if none |
| `chunk_id` | string | filtered, **not indexed yet** (sub-span resolution only) | `{document_version_id}:{chunk_ordinal}` |
| `knowledge_level` | keyword | carried | C-I1 answer |
| `document_id` | uuid | carried by R&G's text, **but R&G's built search filters on it** with `MatchAny` (`filters.py` lines 104 to 108), so Ingestion **indexes it** as a keyword | Tender's `document_id` |
| `document_version_id` | uuid | filtered, indexed | hide, show, count and delete by version (agreed with R&G, shared package) |
| `document_version` | integer | carried | `version_number`; the integer `DocumentPurged` carries |
| `heading_path` | string | carried | a breadcrumb string such as "3 > 3.4 Access": `array_to_string(heading_path, ' > ')` of the chunk table's array. R&G stores and returns a string; an array would fail when R&G records a retrieval set |
| `clause_ref`, `document_title`, `page_number`, `text` | | carried | chunker (§7.4) |
| `is_sub_span`, `parent_chunk_id` | bool, string | carried | false and null now |

R&G lists the filtered fields (R&G LLD 2014: eight carry an index); the list here is the eight indexed fields above plus `document_id` and `document_version_id`, and both additions are already accepted by R&G (R&G LLD 2016, 3083, row 4 of 5.7.16a). Extra fields are tolerated for a uuid R&G does not read (R&G LLD 2026). Ingestion adds `document_version_id`, `script_direction`, `lane`, `parser_id`, `parser_version`, `chunker_version`, `embedding_model_version`, `profile_version`, `profile_ingestion_version` and `language_config_version`; R&G's schema sets no `additionalProperties: false`, and R&G is asked to confirm it ignores them (OQ-15).

**Collection creation and generation.** The physical collection and the shard key come from C-I1. Ingestion creates the physical collection **if missing** with every indexed field above, a vector size equal to the generation's embedding-profile dimension, and the shard key on every upsert and delete. Distance and HNSW settings are Ingestion's choice (*design default:* cosine, M 16, ef_construct 100, on-disk payload). Custom sharding is assumed and to be confirmed against the deployed Qdrant (R&G LLD 2038). Points are written at the collection's **`active_index_generation`** from the C-I1 answer, re-read at store time (§7.7).

**The filter is universal.** Every search, delete, scroll and count carries `tenant_id`, `tender_id`, `collection_id` and `index_generation`, built only by the vendored `corpusscope`, which builds filters from a `ScopeToken` for one collection at one generation and refuses anything else (R&G repository `filters.py` lines 43 to 59, 144 to 155). So Ingestion never uses a tender-wide or tenant-wide filter: an erase loops **per collection and per generation** (§8.3, §8.4), building one token per collection from the placement C-I2 returns and refreshing it, because a token expires. **C-I2's body carries no token, and no R&G document says it does** (R&G `src/rag/presentation/api/internal/corpus.py` lines 65 to 72 and `src/rag/presentation/api/corpus_schemas.py` lines 39 to 53; R&G LLD line 2290 says placement and generation metadata; R&G's own token is built inside R&G and never returned, R&G LLD 141, 1496, 4655, `src/rag/corpusscope/token.py`). Our earlier reading that C-I2 returns tokens was wrong. We read `physical_collection`, `shard_key`, `active_index_generation` and `purge_epoch` from C-I2 and build our own filter with the vendored `corpusscope`; the token binds the purge epoch (R&G reply), so a stale epoch means a stale token; `corpusscope` has no tag yet (R&G `VERSIONING.md` line 182, OQ-40); not verified end to end. Three sentinels fill the fields of non-tender collections (R&G LLD 2040 to 2060): `TENANT_WIDE` `00000000-0000-7000-8000-4c4c4d000001`, `REFERENCE` `...4c4c4d000002`, `PLATFORM` `...4c4c4d000003`, fixed lowercase literals. Ingestion never writes into a reference collection.

**Embedding profile and dimension.** R&G keeps `embedding_profile` on `index_generations` (R&G LLD 1587 (profile on the generation row), 3073 (dimension in the profile record)) and from rev 2.198 (R&G's local branch, not merged) C-I1 and C-I2 return `embedding_profile` and `embedding_dimension` of the active generation, both null while no generation is active (R&G LLD 2982 to 2999, 3085); the model choice and the Qdrant layout for a changed dimension are open in R&G (its OQ-128). Ingestion reads them from C-I2 (OQ-15, OQ-33). **Interface requirement:** R&G embeds its queries from its own setting (`src/rag/infrastructure/config.py` line 116, default `en-nomic-embed-text@1`). Ingestion's profile and R&G's query profile must name the same model or search is meaningless (OQ-4).

### 4.6 Object storage and cache

```
s3://{bucket}/{tenant_id}/ingestion/{document_version_id}/ir/…       parse intermediate (IR), written once, `ir/{sha256}.json` (content-addressed)
s3://{bucket}/{tenant_id}/ingestion/{document_version_id}/ocr/{key}  per-page OCR cache; key = sha256 of the document hash, page, model version, dpi, max pixels and prompt id
s3://{bucket}/{tenant_id}/ingestion/{document_version_id}/chunks/…   chunk set between chunk, enrich and embed_store, `chunks/{sha256}.json` (built in engine 0.4.0, OQ-20)
s3://{ledger-bucket}/ledger/{ledger_id}/{time}-{status}.json          erasure ledger (§8.6), object lock, one object per write
```

The source object is Tender's (`object_key`, `object_version_id`) and is read by version only, from `SOURCE_BUCKET` (the handover names no bucket; unset means `S3_BUCKET`; Tender and Platform are asked for the real name, `docs/open-items/tender.md` T34). `S3_BUCKET` is **our own** working bucket, the one this section's `{bucket}` is: the intermediates live there and the erase deletes them (§8.2); the engine's `delete_objects` takes no bucket and is bound to it, so Tender's source object is never deleted here. IAM policy conditions restrict every role to its tenant prefix; the encryption context carries `tenant_id` (R&G LLD §4.10, S3 key layout). Bucket versioning is on, so an erase lists every object version and delete marker (§8.5). **Parse intermediates expire after 180 days** (HLD line 1842), by an S3 lifecycle rule; a retry or re-index that finds the IR gone **re-parses from the source object** (§7.3). Valkey keys are `{tenant_id}:{cache}:{discriminator}` without exception; the only caches are the parse-lane flags and the Domain Profile by pinned version. The cache is never the authority. Caches expire by **TTL only**; nothing invalidates an entry for correctness (HLD line 1849).

### 4.7 Migrations

Ingestion's tables and its outbox live in their **own schema `ingestion`** of `llm_corpus`, with their own migration ledger table and their own outbox tables, so they never share R&G's `pgcommon_migrations` ledger (R&G is at `0009` there, R&G `migrations/README.md`) or its `outbox_events` (R&G `migrations/corpus/0003_corpus_events_sweeps.up.sql` line 24). Files are `migrations/corpus/NNNN_name.{up,down}.sql`, numbered per ledger without gaps, run by `pgcommon.migrate.Runner` as a pre-deploy Job and never on boot; the DDL role connects directly, not through PgBouncer. **Verified locally** (Postgres 19 holding R&G's migrations): with `search_path=ingestion` in the migration DSN, `Runner` keeps its ledger in `ingestion.pgcommon_migrations`, and `eventcommon`'s `apply_schema` creates `outbox_events`, `outbox_dead_letters`, the inbox table `processed_events` and their ledgers in `ingestion`, leaving R&G's `public` tables and its ledger (at `0009`) untouched. The library's tables are owned by the migration role, so `ing_app` and `ing_activity` get explicit grants on them (migration `0005`). The schema outlives the down of `0000`, because the library tables live in it. **Migrations are backward-compatible only; a destructive change takes the two-release pattern** (expand in one release, contract in a later one), and a change that alters chunk semantics is a new index generation and not a migration (HLD line 2688). Whether `pgcommon` and `eventcommon` can scope the ledger and the outbox to a schema is **not verified** (OQ-2). If they cannot, the alternative is a separate database, which R&G's topology (R&G LLD 281) does not provide today. **Runtime logins resolve the library tables through a role setting:** `ALTER ROLE ing_app_login SET search_path = ingestion` (and for `ing_activity_login`), because `eventcommon` writes `outbox_events` by its fixed, unqualified name. (A startup option as the alternative was not tested through PgBouncer here; the role setting was, so it is the one used.) Without it the outbox write lands in R&G's `public` table and is refused (found by the store test). This is a new ask of Platform (the same role setting in staging and production, OQ-2); `scripts/init-db.sql` does it for dev.

### 4.8 Capacity and growth

No row counts, chunk volumes or Qdrant sizes have been measured; they are *to be measured* at the first integration run. The old LLD's capacity figures came from one synthetic test and are not carried. Sizing rules: a chunk is capped by the embedding profile (512 tokens assumed, §7.4); one point per chunk per generation; two generations coexist during a re-index; a superseded version **keeps its chunks** (§6.4), so a revised document costs its versions' sum until it is purged. Postgres holds the text twice (row and payload).

---

## 5. API Contract

### 5.1 Conventions

- Internal routes only. Ingestion has no public route and no browser caller. Authentication is mesh mTLS plus the `x-tenant-id` header, as for R&G's internal routes (R&G LLD 2156, AUTH-4). Which caller identity each route accepts is open (OQ-16, Platform).
- Tender's route keeps Tender's exact path (Tender LLD 13107): `POST /internal/reindex/{document_version_id}`. Routes Ingestion adds sit under `/api/v1/internal/` as R&G's do (ID-16).
- Errors are RFC 9457 problems through `fastapicommon`, with an upper-snake `errorCode` (§22).
- Every route declares its own authentication dependency; a CI check asserts it (R&G LLD API-11).
- The OpenAPI file is generated from the app and checked in (`docs/swagger/`). It is never hand-edited once code exists, and `make swag-check` fails on drift. Until code exists the first OpenAPI and AsyncAPI files are drafted from §5 and §11 and replaced by generated files at the first build; the drift check applies from then (definition of done, item 1).
- Row security applies to every route. An unknown id is `404` for both absent and not this tenant's.

### 5.2 Endpoint catalogue

| # | Method and path | Caller | Purpose |
|---|---|---|---|
| I-1 | `POST /internal/reindex/{document_version_id}` | Tender | Retry a quarantined version. `202` on accept |
| I-2 | `GET /api/v1/internal/documents/{document_version_id}` | Tender, R&G | One version's status |
| I-3 | `GET /api/v1/internal/documents?state=&updated_after=&cursor=&limit=` | Tender | Versions by state, for Tender's recovery after a restore: "read the state of every version in Received or Classified from the LLM subsystem" (Tender LLD 14179; its open item B11 is the read of runs, not this read) |
| I-4 | `GET /api/v1/internal/collections/{collection_id}/status` | Tender, R&G | Counts of versions by state for one collection |
| I-5 | `GET /api/v1/internal/quarantine?collection_id=&cursor=&limit=` | Tender | Quarantined versions with reasons, newest first |
| I-6 | `POST /api/v1/internal/promotions` | R&G | **C-I7.** Accept a promotion copy (*out of launch*, D-7, §10.3) |
| I-7 | `POST /api/v1/internal/promotions/{migration_id}/source-delete` | R&G | **C-I10.** Delete the source tender's points after cutover (*out of launch*, D-7) |
| I-8 | `GET /api/v1/internal/promotions/{migration_id}` | R&G, operator | Promotion job state (*out of launch*, D-7) |
| I-9 | `GET /health`, `GET /live`, `GET /ready` (and `GET /metrics`) | platform | Health, liveness, readiness. The platform library serves these names (`fastapicommon`, as R&G's service does), not `/healthz` and `/readyz`, so the route names follow the library. `/ready` probes the database (a write transaction), Qdrant and the key service when their addresses are set, and the queue once a queue client exists (not built) |

I-2 to I-5 are Ingestion's own routes. R&G's LLD lists no status call from Ingestion (R&G LLD 5740, 6216); Tender's recovery read is the one named need (Tender LLD 14179). Their callers are confirmed with the two teams (OQ-16).

### 5.3 Key endpoint specifications

**I-1 re-index (Tender LLD §16.11, §7.2.11).** No body. Valid only for `state = quarantined`. Inserts a `reindex_request(reason = manual_retry, status = pending)`; the move to `parsing` (S-06) is the reindex worker's `prepare_reindex`, as the S-06 row says, and the route does not make it. `202` is Tender's stated response (Tender LLD 13107); the body is empty (OQ-6). Answers: `409 VERSION_NOT_QUARANTINED`, `409 REINDEX_IN_PROGRESS` while a request is `pending` or `running`, `409 DOCUMENT_DELETED` for a deleted or purged version. **Tender maps only `202`, `409` and `5xx`** (Tender LLD 13109 to 13112); `404`, `400` and `401` have no Tender mapping, and on a Tender takeover any `409` is read as success (Tender LLD 11237), so `DOCUMENT_DELETED` would read as success. Both are put to Tender (OQ-6). The route never re-parses a live `indexed` version (§10.1).

**I-2 status.**

```jsonc
{ "document_version_id": "…", "state": "parsing", "hold_reason": null, "held_since": null,
  "failure_count": 0, "last_quarantine": { "reason": null, "stage": null, "cause": null },
  "collection_id": "…", "index_generation": 1, "role_version": 3, "is_current": false,
  "pages_needs_review": 0 }
```

`stage` is not returned: the stage lives in workflow state and an HTTP route does not query the workflow engine.

**I-3 list by state.** Query: `state` (one or more of the six), `updated_after` (timestamp), `cursor` (opaque), `limit` (default 100, maximum 500). Ordered by `(updated_at, document_version_id)` ascending, so a recovery can resume. Response: `{ "items": [ {I-2 body} ], "next_cursor": "…" | null }`. The tenant is the request's.

**I-4 collection status.** `{ "collection_id": "…", "counts": { "received": n, "parsing": n, "indexed": n, "quarantined": n, "superseded": n } }`. `404` when the collection has no version of this tenant's.

**I-5 quarantine list.** Same paging as I-3. Each item: version id, `reason`, `class`, `stage_failed`, `cause`, `failure_count`, `created_at`. No `details`.

**I-6 promotion copy (C-I7; *out of launch*, D-7).** The request is R&G's (R&G LLD 2297, 4924); the path is ours:

```jsonc
POST /api/v1/internal/promotions
{ "migration_id": "9a10...", "tenant_id": "…", "tender_id": "…",
  "source_collection_id": "…", "target_collection_id": "…", "target_index_generation": 1 }
// 202 Accepted  { "migration_id": "9a10...", "status": "accepted" }
// 200 OK        a repeat of an accepted migration_id: same body, no new copy
// 409 MIGRATION_CONFLICT   the same (source, target) is open under another migration_id
```

Idempotent on `(source, target)` and on `migration_id`. R&G waits 5 s to accept and retries 3 times (R&G LLD 5393). A new `migration_id` for the same pair after a `failed` job starts a new job; a running job refuses it with the `409`.

**I-7 source delete (C-I10; *out of launch*, D-7).** `202` for a known `migration_id` and `404` for an unknown one (§5.1); safe to repeat (R&G LLD 2299). The delete is a job: it refuses nothing at the route. The job runs the late catch-up, compares per-version counts, deletes, verifies zero and then reports its state on I-8. R&G documents no retry or timeout for C-I10 in its LLD (line 5377 lists only C-I7); in the R&G session of 9 December R&G proposed 5 s to accept, 3 retries with backoff, idempotent on `migration_id`, and Ingestion confirmed (OQ-15).

### 5.4 Input validation and authorization

| Route | Validation | Authorization |
|---|---|---|
| I-1 | `document_version_id` a uuid | Caller identity per OQ-16; the version must belong to `x-tenant-id` |
| I-2 to I-5 | uuids and enums as above; `limit` between 1 and 500; `updated_after` an ISO timestamp; unknown `state` is `400 VALIDATION_FAILED` | Same |
| I-6 | all ids uuids; `target_index_generation` an integer from 1 to 2147483647; source and target differ and belong to the tenant's tender | R&G's service identity only |
| I-7, I-8 | `migration_id` a uuid known to the tenant | R&G's service identity (I-8 also an operator role). Nobody calls I-6 to I-8 today: R&G confirms its service does not, and C-I7 is not built (R&G OQ-41); promotion is out of launch (D-7). The base URL is sent with Platform's chart |

Authorization trusts the mesh for *who is calling* and never for *which tenant*: row security and `x-tenant-id` decide that (R&G LLD AUTH-4).

### 5.5 Status codes

| Code | Use |
|---|---|
| `200` | Read; an idempotent repeat of an accepted promotion |
| `202` | Accepted for asynchronous work (I-1, I-6, I-7) |
| `400 VALIDATION_FAILED` | Path, query or body malformed |
| `401 UNAUTHORIZED` | `x-tenant-id` absent, repeated or not a uuid |
| `404 NOT_FOUND` | Absent or not this tenant's |
| `409` | State refuses the call (§22) |
| `503 DEPENDENCY_UNAVAILABLE` | Database, Qdrant or key service unreachable; never a default |

---

## 6. Document State Machine

### 6.1 States

| State | Meaning | Searchable | Exits |
|---|---|---|---|
| `received` | Row saved. Collection resolve and intake checks pending or held | no | S-02, S-03, S-07, S-08 |
| `parsing` | Parse, chunk, enrich, embed, store in progress. The stage lives in workflow state, not in the row | no | S-04, S-05, S-07, S-08 |
| `indexed` | All chunks and points committed | yes, if it wins the visibility rule (§6.4) | S-07, S-08 |
| `quarantined` | Failed. Kept with a reason. Waits for retry | no | S-06, S-07, S-08 |
| `superseded` | A higher version of the same logical document is the live one. **Chunks and points are kept, hidden** | no | S-08, and S-09 under the document lock |
| `purged` | All derived data erased. Terminal | no | none |

```mermaid
stateDiagram-v2
    [*] --> received: S-01
    received --> parsing: S-02
    received --> quarantined: S-03
    parsing --> indexed: S-04
    parsing --> quarantined: S-05
    quarantined --> parsing: S-06
    received --> superseded: S-07
    parsing --> superseded: S-07
    indexed --> superseded: S-07
    quarantined --> superseded: S-07
    superseded --> indexed: S-09
    received --> purged: S-08
    parsing --> purged: S-08
    indexed --> purged: S-08
    quarantined --> purged: S-08
    superseded --> purged: S-08
    purged --> [*]
```

### 6.2 Transitions

Every transition is a compare-and-set. A transition that emits an event writes its outbox row in the same transaction (INT-1).

| ID | From | To | Trigger | Writer | Event emitted |
|---|---|---|---|---|---|
| S-01 | none | `received` | `TenderDocumentVersionReceived`; `tenant_registry` is `active`; tombstone not `purged`; not a redelivery | intake consumer | none |
| P-1 | `received` | unchanged | Placement stored once after C-I1 answered (§7.2). Not a state change | intake activity | `DocumentReceived` (carries `collection_id`; Tender stores it from this event) |
| S-02 | `received` | `parsing` | Placement stored and all intake checks passed | intake activity | none |
| S-03 | `received` | `quarantined` | An intake check failed; the liveness sweep at the hold bound; a non-retryable resolve or read defect; the `410` stop (§7.2) | intake activity, sweep | `DocumentQuarantined` (reason, stage, failure count) |
| S-04 | `parsing` | `indexed` | Store commits at least one chunk in Postgres and Qdrant, under the document lock (§7.7 step 8) | store activity | none here: `DocumentIndexed` follows the visibility step and any first activation (§7.7 step 11). Also S-07 for every lower `indexed` version, in the same transaction |
| S-05 | `parsing` | `quarantined` | Retries exhausted, stage timeout, defect, or the sweep. Partial data is removed first | stage handler, sweep | `DocumentQuarantined` |
| S-06 | `quarantined` | `parsing` | `POST /internal/reindex/{id}` **only**; tombstone not `deleted` or `purged`; no higher non-purged version is `indexed` | reindex worker | none |
| S-07 | `indexed`; and `received`, `parsing`, `quarantined` after their workflow is cancelled and acknowledged | `superseded` | A higher version of the same logical document is `indexed` and wins (§6.4); or one is already `indexed` when this version arrives or finishes | store activity, intake, visibility step | `DocumentSuperseded` (per version) |
| S-08 | any non-`purged` | `purged` | `TenderDocumentPurged` | erase workflow | `DocumentPurged` for each collection the version was in (§11.3); none if it never had one |
| S-09 | `superseded` | `indexed` | The visibility rule (§6.4) makes this version the winner because the version above it was deleted or purged, and its chunks still exist | visibility step | none |
| E-1 | any | none (rows deleted) | `TenderPurged` or `TenantMembershipsPurged` | erase workflow | none (§8.3, §8.4) |

**No state change:** `TenderDocumentDeleted` and `TenderDocumentRestored` (they move visibility, §6.5), a role correction on an `indexed` version, a redelivery.

### 6.3 Rules

| # | Rule |
|---|---|
| ST-1 | Only Ingestion writes `state`. Tender acts only through events and I-1. (HLD §5.1 says the API writes `received` and activities write the rest; here the intake consumer and sweeps also write, which is a deviation, §1.2.) |
| ST-2 | A live ingest ends only as `indexed` or `quarantined`, or stays in a **recorded hold** (`hold_reason`, `held_since`, §13.4). A sweep quarantines a held version past the liveness bound, except holds on `409 COLLECTION_FROZEN`, which is exempt by name and alerts instead (a row held earlier on `tenant_collection_unresolved` is exempt too; the reason is no longer raised). A hold with `hold_reason = admission` (§17.3) is not a dependency hold: it does not count against the liveness bound and is subtracted from the workflow bound |
| ST-3 | Refused by TRG-3 and compare-and-set: any move out of `purged`; out of `superseded` except S-08 and S-09; `indexed` to `parsing` or `quarantined` (a failed re-run never demotes a searchable version, so Tender does not receive a quarantine event for a version it shows as Indexed, which Tender's state table would allow, Tender LLD 927, 931); `received` straight to `indexed` |
| ST-4 | One workflow per version. The workflow id is `ingest:{document_version_id}:{attempt}` with the attempt number from the `reindex_request` count; the id of an erase is `erase:{scope}:{target_id}`; of a promotion `promotion:{migration_id}`. Start is idempotent and "already started" is success. **Id reuse policy per workflow (ID-34, decided by the owner, 10 December 2026):** a first ingest is attempt 0 (`ingest:{dvid}:0`) and a re-index is attempt n ≥ 1; both use *allow duplicate failed only*, so J2 can restart a terminated or failed run under the same id while a completed or running one is never restarted; an erase uses *allow duplicate*, so a ledger replay after a restore (J8) can run again, and a redelivery while one runs is a no-op; a promotion uses *reject duplicate* (a new attempt is a new `migration_id`). Purge and supersede cancel the workflow first and wait for its acknowledgement; if the acknowledgement times out the state write does not happen and the caller retries |
| ST-5 | A repeat of a transition is a no-op. An event is written only when the compare-and-set changed a row |
| ST-6 | Quarantine is left only by I-1 (S-06), by a supersession (S-07), or by a purge (S-08). There is no automatic retry loop. Each failed retry appends a `quarantine` row. A role correction never retries a quarantined version |
| ST-7 | At `indexed` both stores hold the version's data. At `quarantined` both hold none; cleanup runs before the state write. During `parsing` they may differ; search trusts only `is_current` |
| ST-8 | A role correction is not a state. It is applied under the per-version rules of §10.2 |
| ST-9 | Every flip of `is_current` and every move between `indexed`, `superseded` and `purged` of one logical document runs under the document lock (§4.4) in the visibility step of §6.4 |

### 6.4 The visibility rule and supersession (INT-4)

**Exactly one version of a logical document is visible: the highest `version_number` among the versions that have data (`indexed`, or `superseded` with chunks kept), are not deleted and are not purged.** Ingestion computes it in one place, the *visibility step*, and nothing else flips `is_current`.

The visibility step runs inside one explicit transaction that holds the document lock (`pg_advisory_xact_lock` on `(tenant, tender or sentinel, document_id)`). It re-reads every version of the logical document and its tombstones, then:

1. Computes the winner W.
2. **Hides** every other version that is visible: `is_current = false` in Qdrant by filter on `document_version_id`, `collection_id`, the shard key, then on the `chunk` rows. R&G prefers hide-before-show because both versions current gives duplicate evidence that conflicts with itself (R&G LLD 2022).
3. **Shows** W, only if its tombstone is not `deleted`: Qdrant first, then rows. The order is the same for hide and show, one order everywhere (Qdrant, then Postgres), so a crash leaves a flag set on the point and not on the row, which the same step repairs.
4. Fixes states: a visible-eligible `superseded` W moves to `indexed` (S-09); every lower `indexed` version moves to `superseded` (S-07, event).
5. Writes, in the same transaction, one `DocumentVisibilityChanged` outbox row per version whose visibility changed and, until Ingestion switches from C-I6 (after R&G's consumer is merged and run with us), a `c_i6_intent` per collection touched (§6.5); then commits.

The lock is held across the Qdrant calls, which are bounded by their timeouts (§13.3). It is per logical document, so contention is rare. **Pool protection:** the visibility step runs on its own small connection pool, with `lock_timeout` 5 s, `statement_timeout` 60 s and `idle_in_transaction_session_timeout` 120 s (*design defaults*), so a slow Qdrant cannot exhaust the pool that serves intake and R&G reads. A lock wait over 2 s is a metric (`visibility_lock_wait_seconds`) and part of AL-7.

The visibility step is called by the store (§7.7 step 9), by hide and restore, by erase (after the fence, before the deletes, §8.2 step 3), by sweep J5 and by S-09. A successor is therefore written **hidden**, committed `indexed` under the lock, and made visible by the step, which hides its predecessor first and keeps the predecessor's data. A crash anywhere leaves the old version live or the new one live, never neither for longer than the sweep interval, and never both.

**The gap.** Between the hide and the show the document matches no search; R&G reports it as a gap and the evidence tier falls, which R&G accepted as the safer order (R&G LLD 2022, 6273). R&G's OQ-65 is resolved: R&G requires no bound at launch (R&G LLD 6273). Ingestion keeps `show.window_bound_s` as its own target, *to be measured* (OQ-17).

**Why the predecessor's data is kept.** A person can delete the wrong replacement: version 2 supersedes version 1, then Tender deletes version 2. Tender shows version 1 as live and `Indexed` (Tender LLD 9598, 9600). If version 1's chunks were gone the document would vanish from search. So a superseded version keeps its rows and points, hidden, until it is purged, and a deleted or purged successor revives it (S-09). R&G agreed an earlier text in which Ingestion deletes superseded chunks once the successor commits (R&G LLD 6758, rev 2.21) and requires nothing of that step (R&G LLD 2034); keeping them is Ingestion's choice and costs the sum of a document's versions in storage (§4.8). The Lead decided to keep them until purge, with no time limit at launch (OQ-30, ID-10).

**Arrival and retry.** A lower `version_number` that arrives or finishes while a non-purged higher version is `indexed` is recorded and ended at once as `superseded` (S-07) with its data hidden, or none if it never stored. S-06 refuses a retry for a version below a higher `indexed` one. The store's commit (step 8) re-checks this under the lock.

**A predecessor that never reached `indexed`** is cancelled (ST-4), its partial data removed, and marked `superseded` without chunks; it can never be revived.

### 6.5 Hide and restore

`TenderDocumentDeleted` writes the tombstone first, then runs the visibility step: the version stops being a winner, so it is hidden and the next version (if any) revives. `TenderDocumentRestored` writes the tombstone and runs the step: a restored winner returns and its lower neighbour is hidden again. No state changes except S-07 and S-09. Nothing is cancelled. A version that reaches `indexed` while its tombstone says `deleted` commits and stays hidden; the row is created for it at S-01 (§7.1.3), so a delete that arrives before the handover does not lose the document.

After any visibility change, the same transaction writes an outbox row `DocumentVisibilityChanged` for each version whose visibility changed (§11.3; agreed with R&G, whose consumer is built on its local branch, rev 2.199, epoch bump only, not merged) and, until Ingestion switches from C-I6 (after R&G's consumer is merged and run with us), a `c_i6_intent` row for each distinct collection touched. When the switch is made the event replaces C-I6 and the `c_i6_intent` table, its calls and its retry sweep are removed (OQ-43). The workflow and a sweep call R&G **C-I6** until it answers `200` or `404`; the call is never inline and a failure never undoes the flip (R&G LLD 3048). Until R&G acknowledges, R&G's cached retrieval sets may still cite a hidden version for their lifetime of up to 15 minutes (R&G LLD 6555, LD-38), so "absent from search at once" holds for Ingestion's stores and for R&G's cache once the call lands. The platform gives no order, so events apply by `(event_time, event_id)` and a restore older than a delete is dropped.

---

## 7. Pipeline Stages

Eight stages carry a version from the handover to a searchable chunk: Intake, Collection resolution, Parse, Chunk, Enrich, Embed, Store, and Quarantine (the exit). Parse to Store run as activities in one workflow per version (§9). Each stage states its input, output, failure classes and idempotency. **Every number marked *to be measured* has no source yet.**

The failure class rule is stated once (INT-9): a dependency that is down or busy is a **hold** (retry, recorded in `hold_reason`, never quarantined before the liveness bound); a bad file or a broken contract is a **quarantine**; a message that cannot be read is **dead-lettered**.

### 7.1 Intake

#### 7.1.1 The consumer

For each message on `tender-llm-ingestion-q` the consumer, in one transaction: validates the envelope and payload against the consumed schema; binds the tenant from the envelope; claims `(event_id, consumer)` in `processed_events`; reads `tenant_registry` (inserting `active` on a tenant's first event); applies the checks of §7.1.3; writes S-01 (the row, with the collection still empty). After the commit it starts the workflow and **then** acknowledges. The row comes first, so no S3, key service or R&G call happens before a row exists, and every later failure has a row to attach a quarantine to. A crash between the commit and the workflow start is repaired by sweep J2 (§13.4). **As built (A1.1, on floci, Built only):** `infrastructure/consumers.py` (`TenderQueueHandler` for `tender-llm-ingestion-q`, `IamPurgeHandler` for the purge queue) and `infrastructure/runtime.py`, run as tasks of the API process's lifespan. `SQSConsumer` parses and routes; `inbox.Store.process` claims and commits; then the handler starts the workflow through the starter (`infrastructure/temporal.py`) and only then does the consumer acknowledge. Temporal unreachable raises, so the message stays. A redelivery whose claim is already committed answers `duplicate_event` and **repeats the idempotent start** (an ingest only while the row is `received`; an erase while its ledger row is not `completed`), so "do not acknowledge" repairs the start: without it nothing but J2 (ingest only) would, and nothing at all would restart a purge. A schema violation, an unknown type and a tenant that is not a canonical uuid are forwarded to the queue's dead-letter queue with `schema_violation` or `unknown_event_type`; a body that is not an envelope is the library's (`decode_error`, `invalid_envelope`). A tenant purge whose payload tenant is not its envelope's is dead-lettered and acted on never. The queues are probed in `/ready` (`eventcommon`'s `QueueInspector`), as is Temporal. The service role cannot update `chunk`, so the visibility step after a delete or restore and the in-place role change run on the worker role's pool (`ACTIVITY_DATABASE_URL`, required to start a consumer). The `TenantID` message-attribute check is not enabled: whether Tender's producer sets the attribute is not verified. A payload that fails the schema, or whose envelope `tenant_id` is not a uuid, goes to the dead-letter queue at once with a reason (`decode_error`, `invalid_envelope`, `schema_violation`), as the platform library does (Tender LLD 9008 to 9010). Tender's `future_time_clamp` reason (an envelope time more than 300 s ahead, Tender LLD 9010) is not adopted.

#### 7.1.2 Handover fields (Tender LLD §6.2.2.1, line 8472)

| Tender field | Column | Note |
|---|---|---|
| `tender_id` (optional) | `tender_id` | Absent means a tenant-level version. **Valid**, not malformed |
| `document_id` | `document_id` | Tender's logical document id |
| `document_version_id` | `document_version_id` | Our primary key. Echoed on every event |
| `version_number` | `version_number` | |
| `object_key`, `object_version_id` | same | Read by version |
| `wrapped_data_key`, `data_key_version` | same | Wrapped only (§14.3) |
| `media_type`, `extension` (optional) | same | Route by sniffed content; a mismatch is a warning |
| `size_bytes`, `sha256` | same | Both describe the **plaintext** (Tender LLD 9601, 9770); checked after decrypt (§7.3) |
| `claimed_role`, `role_confidence`, `role_set_by_person`, `role_version` | `document_role`, ... | `claimed_role` is never absent; `unknown` at zero confidence when none resolved (Tender HLD lines 3707 to 3710). An absent one is a contract violation (§7.1.3) |
| `tender_restricted` | `tender_restricted` | A boolean that Tender's event carries (Tender LLD v0.17 §6.2.2.1). Optional on C-I1: sent when Tender gives it, left out when Tender has none, never a guess (R&G LLD 3003). Sent when a tender exists (§7.2) |
| `duplicate_of_version_id` (optional), `is_replacement` | same | §7.1.3 |

There is **no file name** and none is stored (Tender LLD 8477). Required fields absent (other than `claimed_role`) leave no row to quarantine, so the message dead-letters with an alert. This is deviation 16: a message with no `document_version_id` cannot have a row, so J3 reports it and an operator corrects it (§13.4). `trace_id` and `correlation_id` ride the envelope (Tender LLD 7985), not the payload, and are propagated (§11.2).

#### 7.1.3 Logical key, duplicates, replacements

Checks run in this order; the first match decides.

| # | Check | Result |
|---|---|---|
| 1 | `tenant_registry` is `purging` or `purged` | Acknowledge and log. No row. A tenant being erased accepts nothing, and a late redelivery never recreates it (§8.4). The burst of `TenderPurged` Tender sends for each tender of a departing tenant also lands here as already done (Tender LLD 8242) |
| 2 | The tombstone of this `document_version_id` says `purged` | Acknowledge and log. No row. A tombstone `deleted` does **not** stop the handover: the row is created and the visibility step keeps it hidden (§6.5), because Tender sends the handover once and `TenderDocumentRestored` carries no object or key fields |
| 3 | The same `document_version_id` already exists | A redelivery. If `sha256` or `object_version_id` differ from the stored row: contract violation, alert, no change. Otherwise by state: `received` start the workflow again; any other state do nothing. A redelivery is not a retry |
| 4 | `claimed_role` is absent | Insert the row (role null) already `quarantined` with `input_contract_violation` / `role_absent`, and send `DocumentQuarantined`. HLD §6.6 says absence is a handover contract violation to quarantine and flag (line 1114) |
| 5 | The same logical key (`tenant`, `tender` or none, `document_id`, `version_number`) belongs to another live row | Insert the new row already `quarantined` with `input_contract_violation` / `version_key_conflict`, and send `DocumentQuarantined`. The partial unique index (§4.3.1) never raises to the consumer |
| 6 | A higher `version_number` of the same logical document is `indexed` | Insert, end at once as `superseded` (S-07) with no data, send `DocumentSuperseded`. Tender ignores that event and keeps the version in Received (Tender LLD 8627); Tender is asked whether to read it (OQ-6) |
| 7 | Otherwise | S-01 |

**Duplicates.** Tender detects a duplicate and sends `duplicate_of_version_id` with the same stored object and data key. A duplicate arises when identical bytes arrive again **in the same tender**, or in the same tenant for tenant-level versions (Tender LLD 2450, 2553), and the stored object is deleted only after the last row sharing it is purged (Tender LLD 2450). Tender's state table and Tender's HLD both expect that ingestion does not process it again (Tender LLD 924; Tender HLD lines 3742 to 3744), and this subsystem's HLD says a known hash in the same collection returns the existing version with no work (HLD line 1009). **Ingestion deviates, on three grounds.** First, each version must be answered by its own id (`DocumentIndexed` per `document_version_id`, Tender LLD 9678). Second, shared chunks need reference counting: Tender may purge the original while the duplicate lives on, and a purge must never empty a live version; with each version owning its chunks, erasure and the visibility rule (§6.4) stay independent per version. Third, R&G's fusion drops repeat copies of identical chunk text across one search (R&G LLD 2022), so a second set of points does not duplicate evidence in results. **The cost is limited to the cheap stages.** A duplicate **copies the original's IR** inside the tenant (a server-side object copy) when it exists, so parse and OCR are not repeated; chunk, enrich, embed and store run for the duplicate's own id. If the IR has expired or is absent, the duplicate parses (§7.3). Reuse beyond duplicates stays off (ID-8). The three grounds and the cost are put to Tender and the Lead (OQ-6, OQ-25).

**Replacements.** `is_replacement` is carried and recorded. Its meaning is not stated beyond the payload row (Tender LLD 8472, one hit; a replacement is a new `version_number` of the same `document_id`, Tender LLD 9573). Supersession uses the logical key and `version_number`, never the flag alone (OQ-6).

#### 7.1.4 Intake checks (in the workflow, after the row exists)

Cheapest first, first failure wins, one quarantine row. Class **reject** quarantines at once with its reason; **hold** retries and keeps the version `received` with `hold_reason` set.

| # | Check | Failure class | Reason |
|---|---|---|---|
| 1 | `object_key` is exactly `tenants/{tenant_id}/…` after canonicalisation: no `..`, no encoded dots or slashes, no empty segment, and the prefix ends at the slash (`tenantA/` is not `tenantAB/`). Ingestion's storage role is authorised across tenant contexts, so its isolation at the storage layer is this key (Tender HLD lines 3703 to 3706; Tender LLD 2519). **Runs before any S3 or R&G call** | quarantine | `input_contract_violation` (`tenant_mismatch`) |
| 2 | Collection resolve (§7.2); on success P-1 | hold or quarantine per §7.2 | `collection_contract_violation`, `collection_purging` |
| 3 | `size_bytes` against the size limit | reject | `size_exceeded` |
| 4 | Format allowlist on sniffed `media_type` | reject | `unsupported_format` (`legacy_format`, `no_lane`) |
| 5 | Role in the taxonomy (`unknown` accepted) | reject for out-of-taxonomy; hold if the profile service is down | `out_of_taxonomy` |
| 6 | Unwrap the key through the transit engine (the context is Tender's: the **envelope's tenant**, the table `document_version` and the key row id, which is the **last segment of `object_key`** (Tender's reply of 15 December 2026, B1: it equals `document_version_id` for most versions, a duplicate shares its original's object and so its id, and a restored duplicate with an object of its own has its own id); never a payload field; a last segment that is not a canonical UUID is `input_contract_violation` (`key_row_id_invalid`)), use the event's wrapped key and never the object's storage metadata copy of it (Platform's rule R4: the metadata copy exists only for recovery and an attacker with write access to storage could swap it), open the first sealed part (§7.3) and check magic bytes | reject unknown signature or empty; hold on key service or S3 outage; quarantine on a refused unwrap, key gone, a part that fails its tag, S3 `403` or `404` | `unsupported_format`; `stage_failure` (`source_decrypt_failed`, `source_unavailable`); `input_contract_violation` |
| 7 | At the end of the decrypt stream in Parse: the decrypted byte count equals `size_bytes`, and the SHA-256 of the decrypted bytes equals `sha256` | quarantine | `input_contract_violation` (`size_mismatch`, `plaintext_hash_mismatch`) |
| 8 | Virus scan, **if enabled** | reject if infected (security alert); hold if the scanner is down; quarantine if inconclusive | `virus_scan_failure` |

The object's `HEAD` length **is** checked against the format Tender specified (§7.3): it must equal `size_bytes + 16 × max(1, ceil(size_bytes ÷ 8,388,608))`, because every sealed part is 16 bytes longer than its plaintext; a different length is `input_contract_violation` (`size_mismatch`) before any decrypt. A `size_bytes` of zero is **not** refused: Tender records and announces empty files (an empty entry of an expanded archive), sealed as one 16-byte part (Tender's reply of 15 December 2026, B2); only a negative size is a contract violation, and an empty file ends as an empty extraction. The size limit is Tender's default, 1 GiB a document and 2 GiB an archive, which Tender agreed; whether Ingestion scans is the Lead's and Legal's choice, and Tender records the sender's verdict (`clean` or `not_scanned`) on its own record, not on the event.

Transient reads (S3 5xx, throttle, timeout, Domain Profile outage, key service outage) are holds and never quarantine a document before the liveness bound.

**As built (A2.3, on floci and the dev OpenBao, Built only).** `application/source.py::read_source` runs, in this order: the `object_key` prefix check (no storage call yet), a negative `size_bytes` as `size_mismatch`, the `HEAD` length against `size_bytes + 16 × max(1, ceil(size_bytes ÷ 8,388,608))` (`size_mismatch`, before any read), and the read of the one object version by `VersionId` (`infrastructure/storage/s3.py`, `aioboto3`, streamed in 1 MiB chunks), handed to the `SourceDecryptor` port. S3 `404`, `403` and a missing bucket are `stage_failure` / `source_unavailable` (a quarantine); a throttle, a `5xx`, a timeout or no connection is the hold `source_throttled`; any other refusal is the hold `unclassified` (it alerts). No SDK text, key or version id reaches a log or an exception. **The key unwrap and the verifying decrypt (checks 6 and 7) are Platform's `platform-encryption` 0.2.1, adopted on 22 December 2026 (owner's decision; Python 3.14, `platform-fastapicommon` 0.10):** `infrastructure/decrypt.py::PlatformDecryptor` builds the binding `(envelope tenant, documents, document_version, key row id)` from the event, unwraps the **event's** wrapped key (`envelope.aunwrap`, never object metadata) and streams the sealed object through `envelope.AsyncReader` with the trusted `size_bytes` and `sha256`; it holds one sealed and one plaintext part (8 MiB each) at a time and yields 1 MiB pieces, and the data key is erased on every path (success, failure, a caller that stops, a cancelled task). **The plaintext is usable only when iteration ends without an exception:** the reader authenticates every part, but the whole-object size and SHA-256 are known only after the last, which is withheld until they match; a consumer discards what it received on any exception (SEC-18). One `key_unwrap` audit line per key service call (§14.3). **Mapping of the library's errors** (`decrypt.classify`): `engine_unavailable`, `timeout` are the hold `key_service_unavailable`; `access_denied` is the hold `key_access_denied`; `protocol_error`, `key_misconfigured`, `canceled` are the hold `unclassified` (alerts at once; the list has no better entry, asked in `open-items/platform.md` P28); a key that is gone, a wrapped key or a part that fails its tag, and a wrong binding (OpenBao answers "message authentication failed" for any wrong context, which the library calls `tampered`; it keeps `context_mismatch` for a missing context) are `stage_failure` / `source_decrypt_failed`; a stream of the wrong length is `input_contract_violation` / `size_mismatch`; a final size or SHA-256 that differs is `plaintext_hash_mismatch`; a last segment of `object_key` that is not a canonical UUID, or an event whose size or digest cannot be one, is `key_row_id_invalid`, `size_mismatch` or `plaintext_hash_mismatch`. The library has one `tampered` kind for the length, tag and digest failures, so the length and digest cases are told apart by the reader's five fixed messages, a dependency on text asked of Platform to replace with a field (P27). **Not built:** no engine function reads a source stream (§9.2 gives `parse` an IR reference and `intake_checks` a flag, no bytes), so nothing composes `PlatformDecryptor` in a running process yet: `open_decryptor(Settings)` builds it (and runs the library's `init_metrics()` after `fastapicommon`'s metrics start), and `engine.bootstrap` does not build the "key unwrapper" of §9.2 until `parse` and `intake_checks` need it, because that moves `EngineContext`. The DecryptOnly readiness probe of the library needs Platform's probe tenant and fixtures (P29): `/ready` keeps `GET sys/health`. **Not proven:** Tender's own objects cannot be opened, because their binding is not the library's (`open-items/tender.md` T35); Platform's real identity, role and key name are open (P5, P30). Proven only on the dev OpenBao (a derived `aes256-gcm96` key per tenant, named `tender-document-<tenant>`), floci, objects written by the library's own writer and its golden vectors (`tests/integration/test_decrypt.py`).

### 7.2 Collection resolution

Inside the workflow, after intake check 1 (§7.1.4, a pure string test that runs before any R&G call, ID-40) and before the other intake checks, the workflow calls R&G **C-I1** with `tender_id` and, when Tender gives one, `tender_restricted` from the version (R&G LLD 3003, optional). It writes the answer's `collection_id`, `physical_collection`, `shard_key`, `knowledge_level` and `active_index_generation` to the version row once (§4.3.1) and writes `DocumentReceived` in that transaction (P-1). It writes only to the `physical_collection` and `shard_key` returned, at the `active_index_generation` returned, and it resolves again at store time (§7.7). It keeps no copy of `record_version` beyond one call: C-I4 round-trips it, so it is read fresh just before C-I4 (§7.7 step 10).

| C-I1 answer | Class | What Ingestion does |
|---|---|---|
| `200` row existed, `201` created (same body) | success | Store the placement once. Status is only `active` or `provisioning`; any other value is a defect of R&G |
| `409 COLLECTION_FROZEN` | hold | Retry with capped backoff. Exempt from the liveness bound; alert after a long hold |
| `410 COLLECTION_PURGING` | stop | Quarantine at once with `collection_purging` (class `platform`), no retry. The purge events remove the version. Tender receives a `DocumentQuarantined` for a tender that is being purged, which is harmless |
| `409 COLLECTION_SLOT_UNAVAILABLE` | quarantine | A retry never works until an operator acts. `collection_contract_violation` (`collection_slot_unavailable`) with an alert |
| `409 COLLECTION_NOT_PROVISIONED` | quarantine | A reference collection was named; an upload never creates one. `collection_contract_violation` |
| `503 SCOPE_STORE_UNAVAILABLE` | hold (`scope_store_unavailable`) | Systemic; alert after the bound |
| `503`, `500`, any other `5xx`, timeout, no answer, `429` | hold (`rg_unavailable`) | Systemic; alert after the bound |
| `400`, `401`, any other `4xx`, unknown status, unknown `409` code | quarantine | `collection_contract_violation` with an alert. The error code is read from the problem body `errorCode` field, upper snake only |

**Tenant-level versions** (no `tender_id`) go to the tenant's own collection. R&G's C-I1 accepts the `TENANT_WIDE` sentinel (`00000000-0000-7000-8000-4c4c4d000001`) as `tender_id`: it resolves or creates the tenant collection, answering `201` the first time and `200` after, type `tenant`, status **active** with generation 1 active (there is no C-I4 step), `restricted` always false; a body with no `tender_id` stays `400` (R&G's reply of 15 December 2026, their LLD 5.7.16; checked by us against a running R&G). Tender's reply of 15 December says release phase 2 announces a library item's versions with `TenderDocumentVersionReceived` and no `tender_id` (Tender LLD 0.31 §7.2.19 step 6; a vendor's prequalification documents are tenant-level too and are never announced). **The rule:** the sentinel goes to R&G, Qdrant and the chunk rows only. The version row keeps a NULL `tender_id` (the logical key already uses `COALESCE` with the sentinel), and so do the document lock, the sibling reads and every event payload: no event carries the sentinel as a tender id. `resolve_collection` asks C-I1 with the sentinel; the store stage writes the sentinel as `tender_id` on every chunk row, Qdrant point and `v_chunk_read_v1` row and refuses a chunk set whose `tender_id` is not its collection's (R&G D6: a row with another one is never found by lexical search); the Qdrant token of a tenant collection is of type `tenant`. Hide, restore, supersede and erase work as for a tender's document, keyed by `collection_id` and `document_id`. The hold `tenant_collection_unresolved` is **no longer raised**; it stays in the registry (§22.3) for rows already held. **Open, not ours:** Tender must say whether it sends `TenderDocumentPurged` for a library item, and that every member then sees every library document in every search is Tender's to confirm (R&G's resolver gives a tenant collection the caller's role level, with no department test; OQ-1).

**Promotion in flight.** C-I1 returns the active source row until cutover and the target after it (R&G LLD 3019). A document written during the copy goes to the source and is picked up by the catch-up copy (§10.3). At cutover a version's `collection_id` changes; the store's commit re-checks it (§7.7).

C-I1 is called with the tenant's `x-tenant-id`; the platform and reference sentinels are refused `401` (our own rule, which R&G's code now matches: `corpus.py` lines 36 to 47 refuse a reserved tenant id on C-I1 with `401`, while C-I2, C-I4, C-I5, C-I6 and C-I8 accept the PLATFORM sentinel for reference-corpus work; R&G LLD 2999 gives `401` for an `x-tenant-id` that is absent, repeated or not a uuid). Ingestion obeys the `409` and `410` and keeps no copy of R&G's tenant-status mapping (R&G LD-45).

### 7.3 Parse

**Input.** References only: tenant context, `document_version_id`, `tender_id` or none, `object_key`, `object_version_id`, `data_key_version`, `media_type`, `size_bytes`, `sha256`. The wrapped key is read from the row, never carried in workflow input (§14.3).

**Output.** One IR object, page-addressed, with the tier and parser version per page, written atomically (all or nothing) to `ingestion/{document_version_id}/ir/`. Page numbers are 1 to P and contiguous for paginated sources, null for DOCX, XLSX, CSV and text; a page number of 0 is a parse defect. Figures and drawings are **not** cropped or captioned now (HLD line 1051 asks for it): that is a deviation (§1.2, OQ-18).

**Routing signals** (HLD line 1033). A page is routed by its extractable-text ratio, the media type, the detected language and script direction, and the Domain Profile's document-type routing rules (`ingestion_policy` can set a lane preference for a role). Right-to-left script goes to lane B where lane A misorders it (HLD line 1030). The shape of the routing rules is the profile's and is open (OQ-19); until it exists the signals are the text ratio, media type, language and direction. Lane B rasterises at a **fixed resolution set against a dedicated test**, not asserted here (HLD line 1037): `parse.ocr_dpi` is that number and the OCR test of the scorecard sets it (§18.8).

**Decrypt, as Tender specifies it (ID-30; Tender's written reply, `~/Downloads/2026-12-09-tender-llm-reply.md`, section Ingestion (9 December 2026; the TL may override)).** The source object is AES-256-GCM with a 32-byte data key, one key per object. The plaintext is cut into parts of 8,388,608 bytes; each part is sealed on its own as ciphertext plus a 16-byte tag, so a sealed part is 8,388,624 bytes and the last is shorter; the object is the sealed parts in order, each sealed part being one part of Tender's multipart upload. The nonce is 12 bytes: four zero bytes then the part number as a big-endian unsigned 64-bit integer, from 1. There is no associated data and no last-part marker. A retried part is sealed again with the same key and part number, so it is byte-identical. **Reading:** the object is an ordinary object read by `object_key` and `object_version_id` (a multipart upload yields one object, so no S3 part number is needed). Ingestion reads sealed parts of 8,388,624 bytes by ranged `GET` or a stream, opens part *n* with nonce *n*, and joins the plaintexts; a part that fails its tag is a tampered object and is quarantined. A dropped last part, a truncation at a part boundary and a reordering are **not** caught by the tags alone: the whole-plaintext byte count and SHA-256 of the event are checked at the end of the stream (§7.1.4 check 7), and nothing derived from the bytes is committed before that check passes (SEC-18). The wrapped key goes to the key service to unwrap with Tender's context (§7.1.4 check 6). Decrypted bytes live only in memory, in a bounded memory-backed buffer under the sandbox caps of SEC-18, and never touch a persistent disk; the plain data key is never logged, never stored, zeroed after use, never passed to a child process. A 1 GiB document means up to 1 GiB of plaintext in memory plus parser overhead, which is a pod-sizing and admission matter, *to be measured* (WK-5, OQ-7). Child parsers have no network and no credentials and are killed on timeout. The platform facts this relies on (nodes without swap, an anonymous memory file) are not verified (OQ-9). **Tests:** Tender's test object as a known-answer vector; every byte flipped; a part dropped, swapped and repeated; sizes of 1 byte, exactly 8 MiB, 8 MiB plus 1 byte and many parts; a retried part is byte-identical; a duplicate unwraps with the original's row id.

**Integrity gate.** The plaintext SHA-256 and byte count are checked at the end of the decrypt stream (§7.1.4). **Nothing derived from the bytes is written until that check passes:** parsing may start on the stream, but the IR object is committed to S3 only after the check, and a mismatch discards the IR and quarantines `source_decrypt_failed` or `corrupt_file` as §7.1.4 says.

**Parser sandbox (SEC-18).** Each document is parsed in a child process that runs with: no network namespace; no credentials and none of the pod's environment; a read-only root filesystem and a private tmpfs of bounded size as the only writable path; a non-root user with all capabilities dropped and `no_new_privs`; a default-deny seccomp profile that allows only the calls the parsers need; and `rlimit` caps on address space, CPU time, open files and output size. Hard caps, all *design defaults* set in §16: `parse.max_pages`, `parse.max_decompressed_bytes`, `parse.max_expansion_ratio` (for zip-based formats), `parse.max_child_seconds`, and the child's memory. A file over a cap quarantines `corrupt_file` with cause `limit_exceeded` and is never retried. **Time budget (ID-39).** All attempts of `parse` share one `schedule_to_close` budget (`parse.schedule_to_close_s`, §16) that must be below `workflow.bound_s`; three attempts of 7,200 s would total 21,600 s against a bound of 14,400 s. Whether a stronger boundary (a user-space kernel or a micro-VM) is needed is decided by the threat review of the chosen parsers (OQ-34); the process-level controls above are the floor. The virus scan stays a decision (OQ-7); until it is on, the controls above and Tender's own scan evidence are all there is, and the LLD does not claim more.

**Stack decision: free and open source, self-hosted (ID-22, D-12).** The parse stack uses free, open-source tools that run inside our network. No paid parsing SDK and no cloud parsing service is used, as a default or as a fallback. Tenders are confidential and a cloud service sends them to a third party (`document-parsing-tools.md` §5, §6), and every model call goes through the Gateway (HLD MD-06). The owner reports this follows a discussion with the TL (Vijay) that is **not written down**; the TL confirms it in writing (OQ-18). The tools named below are the candidate set of `~/Downloads/document-parsing-tools.md`, a general-knowledge comparison that says it was written without web access and that tool names, licences and benchmarks must be verified (its header). **The roles are fixed now. No tool is chosen until the scorecard of §18.8 has run on real documents.** Thresholds and figures that came from the old LLD's evidence documents (a bake-off of OCR models, a chunking study) are second-hand: those documents are not on this machine (OQ-18).

**Cascade, per page** (HLD §6.3, lines 1025 to 1049; the document's §3).

| Step | Role | Free and open-source candidates (document §1) | Rule | Backing |
|---|---|---|---|---|
| 1 | Detect the real file type | Content-based file-type detectors (candidates in the parsing-tools document §1) | By content, never by extension; a mismatch is a warning | Document §3 step 1 |
| 2 | Word, Excel and email read natively | Native Word, Excel and email readers (candidates in the parsing-tools document §1); a layout parser is a Word alternative | Never converted to PDF: that loses heading styles, numbering and exact cell values. One sheet is one section | Document §3 step 2. The HLD does not say this: it lists DOCX under lane A (HLD line 1029) |
| 3 | Digital PDF text (T1) | Native PDF text extractors (candidates in the parsing-tools document §1) | First. Empty on a scanned page | HLD "native extractor first" (line 1035); the library is the scorecard's |
| 4 | Second reader and tables (T2) | A table extractor; a layout parser | **Conflict.** The document proposes a layout-model parser for digital PDF pages (§3 step 3). The HLD keeps a layout-model parser out of the live per-page path as too slow and offline only (HLD lines 1039, 1045). Until the scorecard decides, no layout parser is on the live path | OQ-18 |
| 5 | Route check | | A page with text characters at or above a threshold and a control-character share below a ratio is usable. A blank page (no text, no raster, no vector) gets no OCR | Thresholds are *design defaults* |
| 6 | Scanned pages (T3) | Free printed-text OCR engines for printed scans; a self-hostable vision-OCR model for table structure and right-to-left pages (HLD line 1045 names a candidate class) | A plain OCR engine with no table-structure output is not acceptable at any tier (HLD line 1045: table structure must survive); the classic engine without table structure is excluded for that reason (HLD line 1045). A model-based engine is reached through the Gateway, which is the sole path to inference (HLD MD-06); the route does not exist yet (OQ-4) | HLD lines 1030, 1045 |
| 7 | Hard pages (T4), **deferred at launch (Lead, L12)** | Self-hosted vision models (candidates in the parsing-tools document §1) | On invalid output or a per-page error only, never on a timeout under load | Document §1, §3 step 5. Not in the HLD (OQ-18) |
| 8 | Honest failure | | A page that still fails is marked `needs_review` and counted. It is never dropped silently and never invented | Document §3 step 5, §4; HLD line 1047 |

**Licences (document §6, unverified).** Some PDF libraries (and the reader built on one of them, which was the old cascade's second reader), a layout-model parser and an object-detection toolkit are AGPL (the document §6 names them): used in a networked commercial service they can require releasing source or buying a licence. Some OCR and layout model weights restrict commercial use, and one BIM library is LGPL (the document §6 names them). **None of the AGPL tools or restricted weights is used until Legal clears it**; the candidates above avoid them. LLM and VLM parsers can hallucinate or silently drop text, so a verifiable text layer or an OCR cross-check is kept for clause-level citation (document §6).

**What "free" costs (document §9.5).** Licences cost nothing; the cost is CPU servers, GPUs for the self-hosted vision models (the document gives roughly $0.50 to $4 an hour for cloud GPUs) and engineering time for setup, tuning, monitoring and upgrades. Who owns the GPU fleet and its sizing is decision D-3 (Lead, Platform).

**Formats.** Lane A: PDF with a text layer, DOCX, **HTML** (HLD line 1029), TXT, MD. Lane B: JPG, PNG, TIFF, and PDF pages that fail the text test, including right-to-left script where lane A misorders (HLD line 1030). Lane C: XLSX (one table per sheet, `sheet_name` kept), CSV. `.doc`, `.xls`, `.ppt` are rejected as `unsupported_format` (`legacy_format`) with a message asking for a modern format or PDF (HLD line 1043). Routing is by sniffed content; an extension mismatch is a warning. The lane, parser id and parser version are recorded on every chunk (§4.3.2).

Email files (`.eml`, `.msg`) are in the document's list of what is ingested (§2) but not in the HLD's lanes. Tender's mail intake extracts and scans attachments before handover (Tender HLD lines 3570 to 3572), so email files are `no_lane` until Tender says it hands emails over (OQ-18). **Drawings:** PDF drawings go through the lanes above (text layer, title block, OCR). CAD (DWG, DXF), BIM (IFC, Revit) and reading symbols or quantities from the image are separate work (document §7, which names the free options), so they are `no_lane` now, as are PSD, audio, video, unknown formats and PPTX. Schedules (XER, MPP) are structured data and not documents.

**Construction checks (document §4).** Each is tested by the scorecard (§18.8) and by unit tests:

| # | Check |
|---|---|
| PC-1 | Clause hierarchy is preserved: "14.2(b)" stays a child of 14.2, in `heading_path` and `clause_ref`, because retrieval and citations depend on it |
| PC-2 | Exact numbers in tables. A schedule or bill of quantities table gets an arithmetic check (quantity times rate equals amount, totals add up). A mismatch marks the table's page `needs_review` |
| PC-3 | Every chunk carries its page number and a bounding box, so an answer can cite a location. The box lives in the IR and in `chunk.bbox`; it is not in R&G's nineteen fields, which wait for R&G's source-span decision (HLD D-33) |
| PC-4 | Repeating headers and footers are removed without losing real content; merged cells are handled |
| PC-5 | Large files (500 pages and more) are processed page by page and are resumable: the IR is written atomically and OCR pages are cached (§7.3 idempotency) |
| PC-6 | Cross-references ("see 14.2(b)", appendix references) are kept as raw strings in `chunk.references` so they can be resolved later; they are not in the payload. Resolution by pattern against the parsed clause numbering is later (HLD line 1100; the payload contract at HLD line 1132 names no resolved-references field; deviation 19) |
| PC-7 | An unreadable page is flagged `needs_review`, never dropped. A version whose `needs_review` pages exceed `parse.max_unreadable_page_ratio` is quarantined (`empty_extraction`); below it the version is indexed, the count is kept in `document_version.pages_needs_review` and I-2 returns it. Tender gets no separate event for it (OQ-6) |

**Failure classes.**

| Class | Cases |
|---|---|
| Hold (retry) | Source store 5xx or throttling; key service unavailable; Gateway OCR unavailable, over quota or circuit open (never page-failed, never escalated to T4) |
| Quarantine | No lane; password-protected; corrupt file; near-empty yield or too many unreadable pages (the silent-empty guard, HLD line 1047); parse budget exhausted; key unwrap refused, missing or tag invalid; source 403 or 404; size or hash mismatch; every reader failed on a page; a child killed at its memory limit |
| Not a failure | Cancel: stop at the next heartbeat |

**Idempotency.** Lanes A and C are deterministic. OCR pages are cached by `sha256(document sha256, page number, model version, dpi, max pixels, prompt id)` (the prompt id is an addition of 22 December 2026: another instruction is another answer) and written before the next page, so a retry repeats no finished page. The IR key is content-addressed. The IR expires after 180 days (§4.6); a retry or re-index that finds it gone parses again from the source object.

**Time, stated honestly.** Parse time has two parts: everything except OCR (read, decrypt, T1, T2, rasterise, build the IR) and OCR wait. The only recorded figures are one Colab T4 run (about 63 s a page, about 105 minutes for 100 scanned pages) and about 0.2 s a page for T1; both are old-LLD second-hand. The HLD target is under 12 minutes for a scanned document (HLD line 442). **This document does not claim the target.** OCR cost is *to be measured* on the target GPU. The two outcomes are to measure and meet it, or to re-baseline it with the Lead (OQ-5). The scanned time is a reported number first, not an alert threshold, until measured.

**Heartbeat.** The activity heartbeats from a side thread during a model call, or its heartbeat timeout is set above one call's timeout, so a healthy page is never rescheduled (the old design's 60 s heartbeat was shorter than one OCR call).

**Parse reuse.** Not built beyond the duplicate copy of §7.1.3. The HLD rule that chunks are never shared between tenders (HLD lines 1013 to 1015, MD-32) is kept. `parse.ir_reuse.enabled` defaults to false; measure the hit rate before building (ID-8).

**Language.** Parse sets the language per page; `und` under 20 characters (*design default*). Chunk copies it per section and records a document majority on the version. Translation is not here (HLD D-32 open).

**As built (engine 0.4.0, 22 December 2026; Built only, nothing here is Proven).** `parse` reads the verified source (`read_source`, then the whole stream drained into memory: the integrity gate), runs the sandboxed child, and writes the IR once. The tools are **provisional** and licences were read from their files (tracker 4b): PDF text, tables and boxes `pdfplumber` (MIT) on `pdfminer.six`; Word by a standard-library reader (python-docx needs `lxml`, whose wheels bundle an LGPL library, and cannot give Word's computed clause numbers); sheets `openpyxl` (MIT); HTML, text, Markdown and CSV the standard library; page render `pypdfium2` and `Pillow`. A PDF page with fewer than `parse.near_empty_chars` letters, a control-character share at or above `parse.control_char_ratio` (0.05) or a word-like share under 0.6 is lane B (a noisy machine text layer is not trusted); a page with no text, image or vector is blank and not OCR'd. Language is read from the script only (Latin `en`, Arabic `ar`, Hebrew `he`, under 20 letters `und`): not a language detector, none is chosen. The OCR call is R&G's answer of 22 December 2026 (a chat call on the OpenAI schema, model `ocr`, one text part and one `image_url` part with a JPEG `data:` URL, flattened onto white); `parse.ocr_dpi` (150) and `parse.ocr_max_pixels` (2,500,000) are provisional and unmeasured; `parse.ocr_model_version` has no default. A cap or a refusal quarantines (`password_protected`, `corrupt_file`, `page_cap`, ..., `near_empty_yield` for PC-7); OCR down, over quota or not configured is `Hold(ocr_unavailable)`, `gateway_quota` or `residency_capacity`.

### 7.4 Chunk

**Input.** The IR reference and the version row. **Output.** An ordered chunk set, each with `text`, `page_number`, `heading_path`, `clause_ref`, `language`, `script_direction`, `bbox`, `references`, `entity_types` (empty until Enrich), the composed embed prefix, and its id.

**Normalise.** Before cutting, text for the lexical index is normalised by the **language configuration** (for example Arabic letter folding, HLD line 1061), and the script direction of each chunk is recorded (HLD line 1063). Who authors that configuration is open (D-13, OQ-19). R&G normalises the query side with the same configuration (HLD line 1724), so index and query must read one version: the version in force is recorded on every chunk (`language_config_version`). Until the configuration exists, the step is the identity and `script_direction` comes from the parser. The `text` stored on the chunk keeps the original ordering for display; only `tsv` is built from the normalised text (HLD line 1063). The language configuration also names the preferred embedding profile (HLD line 1064); Ingestion takes the profile from the collection's generation (§4.5), so a configuration that names another profile is a conflict reported to R&G and the Lead (OQ-19).

Rules (HLD §6.5, lines 1072 to 1092; the numbers are *design defaults* the HLD gives no figure for):

| # | Rule |
|---|---|
| CH-1 | Flat and structure-aware: one unit is embedded, read and cited. No parent and child chunks |
| CH-2 | A chunk never spans two headings. A heading and its prose stay together across a page break |
| CH-3 | A numbered clause is one unit. A table is its own chunk or chunks, never merged with prose; the header row repeats on each row piece |
| CH-4 | Token cap: **the embedding profile's cap, 512 assumed**, counted on the composed prefix plus text by the embedding model's own tokenizer, special tokens included. 512 was the limit of an earlier model and is not measured for the profile in use (OQ-18) |
| CH-5 | **80-character coalesce floor.** A short chunk merges into a neighbour with the same `heading_path` and `clause_ref`. It is never dropped (HLD line 1090: dropping short list items lost 65 percent of them) |
| CH-6 | Overlap: one sentence, only on a forced cut inside one paragraph, never past the cap |
| CH-7 | Exact duplicate chunks inside a version are removed (hash of text, heading path, clause ref). Near-duplicates are kept |
| CH-8 | Deterministic: the same IR, title, level, configuration, tokenizer and code give the same bytes |
| CH-9 | `chunk_id = {document_version_id}:{chunk_ordinal}`; the point id is §4.5 |
| CH-10 | **The composed prefix** is the document title, the heading path, the clause reference and the collection identifier, in that order (HLD line 1085). It is built for embedding and never stored |

The block shape the rules read (`heading`, `paragraph`, `clause`, `table` with its header row) is defined by `domain/chunker.py`; the IR's own schema is the parser's and is not fixed here. The token counter is passed in, so the rules are proven against the real tokenizer only when the profile's tokenizer is chosen (OQ-18). `document_title` is derived (§4.3.2). `knowledge_level` comes from C-I1. Sub-spans are not produced (OQ-12). Failure: bad IR or ids, a broken invariant or no usable text is a quarantine; a missing tokenizer is a hold. Idempotency: a pure function of its inputs.

### 7.5 Enrich

Enrich runs no model. It reads the chunks, the version row and the **pinned Domain Profile** rules and writes the enriched chunks.

- **Profile pin.** Intake resolves the profile once per operation at an exact version, immutable and cached. The version is recorded **on every chunk** (`profile_version`). So is the **language-configuration version** in force (`language_config_version`): HLD §5.1 requires the Domain Profile and Language Pack versions on every chunk (line 740), and a language-configuration change forces a re-index while a Language Pack change does not (HLD line 1734). The profile version is **compound**: separate components for ingestion-time and query-time elements, computed by the Domain Profile Service (HLD line 1767; Tender HLD A50). Ingestion records the whole version and its **ingestion-time component** (`profile_ingestion_version`), and decides that a profile change needs a re-index **only from that component**, never from its own reading of what a profile element does (HLD line 1771). A taxonomy, parsing or chunking change is an ingestion-time change (Tender HLD §7.4, lines 3216 to 3235). The shape of the compound version is the Domain Profile's and is not yet written (OQ-19).
- **Entity tags.** `entity_types` lists every type the chunk contains, in profile order, no duplicates, `[]` if none, each an entity key of the profile's taxonomy (R&G LLD 2030). Types only, never values.
- **Role.** Copied as read from the version row, never classified here. The role used is remembered for the commit check (§7.7 step 8). `unknown` is accepted.
- **No domain words in code.** Vocabulary comes only from the profile.
- **Failure.** An empty or broken chunk stream is a quarantine. The Domain Profile down, a version not retrievable, or a bad pattern is a **hold** with an alert, never a quarantine of a document. Idempotency: pure; the key includes the input hash, profile version, role, role version and code version. HLD MD-22 lets retrieval run on the platform default profile, with a marker, when Tender is unavailable and the cache has expired, and never on an unknown configuration (HLD line 2776). Ingestion **never indexes on a default profile**: the entity types and role checks it writes into every chunk would be wrong and would persist. It uses the cached profile by version while that is valid and holds when it is not.

The profile's entity-rule and reference-format shapes are **assumed** by the old design and are not a Domain Profile fact (OQ-19). Source authority ordering is not applied now (HLD line 1098).

### 7.6 Embed

**Input.** The enriched chunks and the generation's embedding profile. **Output.** One vector per chunk.

| # | Rule |
|---|---|
| EM-1 | Call the Gateway `embed` class through an embeddings-style route (shape per the route files, `aigw.yaml` lines 74 to 84; the route's 120 s timeout). The model is a Gateway **profile**, never a constant. The dimension comes from the generation's profile (§4.5), never a literal. R&G's query side must use the **same** profile (§4.5, OQ-4) |
| EM-2 | Input is the composed prefix plus text. The prefix is never stored. Nothing is truncated |
| EM-3 | Single-tenant batches only. The batch size is configuration, *to be measured* |
| EM-4 | Validate each response: count equals the request, order kept, the model version present and identical across all batches of one version, each vector finite, not all zero, of the profile's dimension. A bad vector is isolated by sending singles; a wrong model version quarantines `embed_failure`. The model version is recorded on every chunk |
| EM-5 | Send `x-tenant-id`, `x-payer`, `x-residency-mode`, a correlation id. `x-payer` has no default: the caller decides |
| EM-6 | Refusals: `429` quota and `503 residency_capacity` are a **hold** (retry later, alert after a long hold); `413` and `400 context_length_exceeded` are not retryable and quarantine `embed_failure` (`token_limit_exceeded`); `5xx` and timeouts retry with backoff, then hold. R&G treats the same codes as answers from a healthy Gateway (R&G LLD 5382). HLD §5.4 makes quota and residency denials **non-retryable** for an activity (HLD line 820) and §4.1 says a request over quota or outside the tenant's residency fails (HLD line 506). A `Hold` meets both: the activity ends with a non-retryable error, nothing is served over quota or from another region, and the **workflow** (not the activity retry policy) waits on a timer and starts a fresh attempt. The wait is bounded by the hold rules of ST-2. No owner states what Ingestion does on a refusal beyond this proposal (OQ-4) |
| EM-7 | **Document embeds are exact.** Never send or rely on truncation (`truncate_prompt_tokens` or any field the Gateway passes through to the model): an input over the model limit is a `400` and a defect, not something to cut. Never rely on `input_type`: R&G's live test found the Gateway accepts it and leaves the vector unchanged. Any instruction text goes through one pinned shared library that prepends the profile's document instruction and sends only the fields the profile allows; the context prefix of CH-10 is our own enrichment and stays. **Seen on a real model (R&G's Gateway at commit 05e884e, Ollama `nomic-embed-text`): an input far over the limit is accepted and cut without a refusal**, so the `400` this rule expects does not come; the embed stage checks each input's token count (CH-4, from the chunker) against the profile's `max_input_tokens` before any call and quarantines `token_limit_exceeded`. The check is only as good as the counter passed in, and the profile's tokenizer is not chosen (OQ-18): an under-count lets an input through and it is cut. Record the model name the Gateway returns on the generation. A name is not a version: a fixed-text fingerprint is embedded at activation, stored, and re-checked on a schedule to catch a same-name change (OQ-39) |

Quota is dispatch-only; every call counts including `embed`; **who pays (Commercial CD-40, approved by Product 28 October 2026; Commercial HLD v0.48 line 1449, Usage & Metering LLD `payer`):** every Gateway call made on a tenant's behalf counts against the tenant, `embed` included, so an ingest a tenant's upload starts (and a person's manual retry through I-1) sends `x-payer: tenant`; work on platform reference collections and platform-started re-index campaigns (a re-embed after a Qdrant loss, a model-change campaign) sends `x-payer: platform`. Our earlier sentence "work this subsystem starts itself is attributed to the platform (HLD §5.3 per REG)" is read as those two cases only. Commercial treats a missing payer as `tenant` (UM LLD §7.3.1), which is why not sending it was right for uploads and wrong for campaigns. **Not covered by CD-40:** the `ocr` task class (it postdates Commercial's HLD v0.48); by the same rule an upload's OCR is the tenant's. The Gateway's own authentication of Ingestion, the exact embed request and response, and production routes are not written down (OQ-4). A local model can have another dimension, so a collection built on one is not production-shaped.

*Staging.* Embedding and store run in one activity with vectors in memory per batch (OQ-20).

### 7.7 Store

The order of every write is fixed and stated once (INT-3). A crash at any step leaves rows, points or both; a retry repeats the whole step and is safe.

| # | Step |
|---|---|
| 1 | Bind the tenant. Re-read the version. State must be `parsing`; if already `indexed`, jump to step 9 |
| 2 | Validate the chunk set: at least one chunk; ordinals 0 to N-1; every vector of the generation's dimension; one model version |
| 3 | Resolve the placement again (§7.2). The collection id must equal the stored one, else hold and restart from resolve (a promotion cut over meanwhile). Note `active_index_generation` and `status` |
| 4 | One Postgres transaction. **Fence:** `SELECT ... FOR SHARE` the version row and abort unless `state = 'parsing'` and `collection_id` is the resolved one. Write all chunk rows with `is_current = false`, in batches. A retry can carry a different chunk set (a quarantined version re-run after a parser fix) and TRG-5 forbids changing content, so the hidden rows with ordinals below N are deleted and written again in the same transaction; a visible row is never deleted, and the insert then fails on the primary key, loudly. Qdrant points are overwritten by id in step 5, so rows and points carry the same text after any retry. A purge sets `purged` under `FOR UPDATE`, so a late store transaction finds a changed state and aborts |
| 5 | Qdrant batched upsert with `wait = true`, the shard key on every request, payload `is_current = false`. Heartbeat after each batch |
| 6 | Tail trim: if ordinals at or above N exist from an earlier run, delete those points first (by point id, inside this version, WK-10), then the rows |
| 7 | Verify: retrieve all N point ids; the count by filter on `(document_version_id, index_generation, collection_id)` equals N; N rows carry `tsv`. A shortfall repeats steps 4 and 5. The count by filter is the minimum, because ids alone do not prove payload |
| 8 | Commit, **under the document lock**: compare-and-set `parsing` to `indexed` with `collection_id` unchanged; assert the version's `role_version` equals the one used at Enrich, else apply the newer role to rows and points first and echo the version written; stamp generation, profile and versions; S-07 for every lower `indexed` version (or S-07 for this one if a higher is `indexed` and not `deleted` or `purged`, §6.4, so a new lower version beside a deleted higher one commits once as `indexed`); no event is written here |
| 9 | The visibility step (§6.4): hide the others, show this version. A first version simply shows. A version that cannot be visible (a higher version is `indexed`, or its tombstone is `deleted`) has nothing to show. It sends **no** `DocumentIndexed`: it is not searchable, and `DocumentSuperseded` or Tender's own delete tells Tender what happened. Step 11 is skipped and `indexed_notified_at` stays null; J5 and AL-7 ignore a version that is not a visible-eligible winner |
| 10 | **First activation.** If the C-I1 answer said `provisioning`, call R&G **C-I4** for the generation written, with the `record_version` read just before (R&G LLD 3028 to 3044). `200` is done, and a repeat for an already-active generation is also `200`. `409 OPTIMISTIC_LOCK_CONFLICT`: re-read through C-I2 and retry. `409 GENERATION_NOT_VERIFIED`: a defect, hold and alert. `409 EMBEDDING_PROFILE_MISMATCH` (R&G rev 2.198, local): the profile, model or dimension differs from R&G's catalogue; hold and alert; the body may carry `observed_embedding_model`. `409 MIGRATION_INCOMPLETE`: the collection is a promotion target, activated by C-I8 and not by this call; ignore. `404`, `503`, timeout: retry (a lock wait is 5 s at R&G). Until C-I4 lands the collection stays `provisioning` and no search reaches it (R&G LLD 1613, SCOPE-11). Skipped when the collection is already `active` |
| 11 | **Notify.** One transaction under the document lock: compare-and-set `indexed_notified_at` from null to now, and write `DocumentIndexed` through the outbox in the same transaction. Only the transaction that changed the row writes the event, so a repeat writes none. Runs only for a version that is visible-eligible (step 9). If a later visibility step makes a version visible that was never notified (a successor deleted, S-09), J5 writes the event then |

Cleanup runs in reverse: points first (ids recomputed from the rows), then rows, because the rows are what name the points. A late attempt that survives a purge can still reach Qdrant or S3 after the fence; the erase workflow runs its delete and verify again after the version workflow is closed, and sweep J6 lists orphan points and orphan `ingestion/` objects (§13.4).

| Crash point | Result | Recovery |
|---|---|---|
| after 4 | rows hidden, no points | retry repeats 4 and 5 |
| during 5 | some points hidden | retry overwrites by id |
| after 7, before 8 | all data hidden, state `parsing` | retry verifies, commits |
| after 8, before 9 | `indexed` and hidden, no event | J5 runs the visibility step, then 10 and 11 |
| after 9, before 10 | visible in Ingestion's stores, collection `provisioning`, no event | the retry of step 10; J5 also checks it |
| after 10, before 11 | visible and active, no event | the retry of step 11; J5 finds `indexed` with `indexed_notified_at` null and writes it |

`DocumentIndexed` is written at step 11, after the visibility step and, for a first version, after activation, so it means what the HLD says: cutover complete, version searchable (HLD line 2148). The state is `indexed` from step 8, and the status route (I-2) shows it, but Tender hears nothing until the version can be found. Tender acts on the event by asking for an extraction (Tender LLD 9678), which now finds the data. A version held at step 9 or 10 by a Qdrant or R&G outage keeps its state and sends no event; alert AL-7 fires on `indexed` with `indexed_notified_at` null past a bound.

Failure classes: Postgres or Qdrant timeouts, `5xx`, `429` and a verify shortfall retry. A missing collection, an authentication failure or a dimension mismatch is a **hold with an alert** (systemic). `N = 0`, a wrong dimension, a model mismatch or a row-security rejection quarantines `store_failure`. Idempotency: the primary key and the point id make a retry in one generation overwrite; another generation is a different point.

### 7.8 Quarantine

A version leaves the pipeline as `quarantined` only through S-03 or S-05, by compare-and-set, in one transaction with its `quarantine` row and `DocumentQuarantined`. Partial chunk rows and points are removed first, so a quarantined version holds none. Points are deleted **by point id, inside the version being written**, never by filter. The IR and the OCR page cache in S3 are **not** deleted here: the ingest worker has no S3 delete right (WK-10, ID-32). They stay for a re-index (`prepare_reindex` keeps the IR) and are removed with the version at erase. The row carries ids and codes, never content (INT-8).

The reason registry is closed (§22). Each row is `(reason, stage, cause)` with a class (document, contract, platform) and a remediation (`replace_source`, `supply_role`, `retry_later`, `contact_support`). An unknown triple becomes `stage_failure` / `unclassified` with an alert. `DocumentQuarantined` carries `reason`, `stage` and `failure_count`, which Tender reads (Tender LLD 8628).

**Hold versus quarantine.** A signal that a dependency is busy is not a signal that the document is bad. `429`, a full queue and `5xx` from a dependency are holds. The liveness bound is the only limit on a hold; the sweep quarantines a held version at the bound with `hold_timeout`, except the two named holds of ST-2.

**Leaving quarantine.** Only by I-1 (S-06), by a supersession (S-07), or by a purge (S-08). A second quarantine of a version Tender already shows as Quarantined is a move Tender's table refuses and drops (Tender LLD 9679, 9681), so a re-run that fails again may leave Tender's reason and count stale; this is why the re-run comes only from Tender's own I-1 (OQ-6). A version quarantined with `staging_hash_mismatch` is Tender's own state and never reaches Ingestion (Tender LLD 9667).

---

## 8. Deletion, Erasure and Purge

Three things are different and are never mixed: **hide** (a version leaves search and stays recoverable), **erase** (derived data is destroyed and `DocumentPurged` is sent), and **tender or tenant erase** (a whole tender's or tenant's corpus is destroyed). Tender owns the clock for the first two (ID-13): Ingestion erases when Tender sends the purge event and runs no timer of its own.

### 8.1 Hide and restore

`TenderDocumentDeleted` hides; `TenderDocumentRestored` shows, both through the visibility step (§6.5). A deleted version is kept until Tender purges it. No `DocumentPurged` goes out for a hide.

### 8.2 Erase one document version (`TenderDocumentPurged`)

Tender deletes the stored object **before** it sends the event (Tender LLD 8536), except that a duplicate shares its original's object and the object is deleted only after the last row sharing it is purged (Tender LLD 2450). So the source is never Ingestion's to delete, and no test or alert may assume the object is absent after the event.

The consumer, in one transaction: claims the event; writes the tombstone `purged`; writes the ledger intent (§8.6); and starts the erase workflow `erase:document_version:{document_version_id}`, whose fixed id makes a redelivery while it runs a no-op; after it closes, a redelivery re-runs the idempotent erase, which finds nothing, verifies zero and writes no second `DocumentPurged` (one outbox key per collection, INT-7) (ST-4, ID-34). It then acknowledges: the **workflow**, not the acknowledgement, carries the work, and retries live in the workflow (INT-13). A purge for a version never received writes the tombstone, completes the ledger and sends **no** `DocumentPurged` (the version has no collection, and R&G's schema requires one, R&G `api/asyncapi.yaml` lines 748 to 770); Tender's own event is already the record.

The workflow:

1. Cancel the version's ingest workflow and wait for its acknowledgement. If it does not acknowledge, the step retries; nothing is erased first.
2. Set `state = 'purged'` under `FOR UPDATE` on the row. This is the **fence**: a late store transaction (§7.7 step 4) finds the state changed and aborts. The tombstone already stops new triggers.
3. Run the visibility step (§6.4): the version is no longer a candidate, so a lower version may revive (S-09).
4. Delete Qdrant points, **per collection and per generation**, for every collection the version was in (`collection_id` and `promoted_from_collection_id`), building one filter per collection from the placement C-I2 returns (§4.5); then the chunk rows; then the S3 `ingestion/{id}/` objects with every object version and delete marker; then caches. Each step is idempotent. Null `object_key` and `wrapped_data_key` on the retained version row (§8.5).
5. Verify: counts by filter are zero in Qdrant and Postgres; a version listing under the prefix is empty. Then **close any workflow still open for the version and verify again**, because Temporal runs activities at least once and a late attempt can write after a first verify.
6. In one transaction: complete the ledger row (and the S3 object, §8.6), and write one `DocumentPurged` outbox row for each collection the version was in. R&G's match is `(tenant, collection, document, version)` against sets recorded before a promotion carry the source collection (R&G LLD 4427), so the version's `promoted_from_collection_id` gets its own event.

**As built (A6.2, on floci and the stack's Valkey):** engine 0.4.0 adds `delete_objects` (every object version and delete marker under `{tenant}/ingestion/{version}/` in `S3_BUCKET`) and `delete_caches` (the scope's keys `{tenant}:{cache}:{discriminator}` whose discriminator starts with the version id; no cache is written by anything yet, so that shape is the convention and is not checked against a writer), and `verify` counts both next to Qdrant and Postgres; a storage or cache failure is a `Hold`, never a quarantine (INT-9). R&G bumps the purge epoch itself on `DocumentPurged`, commits it first and alone, and acknowledges after both of its writes (R&G LLD 3048, 4427). Ingestion makes **no** C-I6 call on this path. A failed verify keeps the workflow retrying and alerts; it never completes the erase. `DocumentPurged` is sent only after the erase is verified, because R&G reads it as "erased for good" (R&G LLD 4423).

### 8.3 Erase a whole tender (`TenderPurged`)

Payload: `tender_id` (Tender LLD 8244). R&G moves the collection to `purging` on the same event and keeps the row, so Ingestion can still read placement through **C-I2**, which answers in every status (R&G LLD 4458, COL-13). Neither cleanup waits for the other. A tender erase leaves **no version row**, so it is not S-08 and sends no event (E-1).

The consumer, in one transaction: claims the event; writes the ledger intent with every collection id Ingestion knows for the tender; starts `erase:tender:{tender_id}`; acknowledges. The workflow:

1. Cancel every ingest, re-index and **promotion** workflow of the tender and wait for acknowledgement (ST-4). A promotion's copy can otherwise recreate points after the erase.
2. Collect the collection ids from the version rows (`collection_id`, `promoted_from_collection_id`) **and** from `promotion_job` rows (source and target), because during a promotion the target holds copied points while no version row names it (R&G LLD 3097, COL-9). Save them in the ledger.
3. For each collection: read C-I2 (never C-I1, which answers `410`); if C-I2 answers `404`, use the saved placement. Build one filter per collection from the placement, refresh the placement when its purge epoch changes, and delete **per generation** (every generation in the collection and any hidden build), then verify zero. The generations come from the chunk rows of the tender and the active generation C-I2 returns. A build that no row names cannot exist yet (campaigns are later, §10.1); when they do, the list of builds must come from R&G (C-I9 is reserved) or from our own build record, which is open (RG-M2 in `docs/open-items/rg.md`). The erase worker's role needs `DELETE` on `document_version` and `version_tombstone` (migration 0007); the service role never deletes them.
4. Delete the tender's rows (children first), tombstones and requests. The ledger row stays and doubles as the **marker** that refuses later triggers for the tender (§7.1.3 check 1).
5. Call C-I6 once through an intent row if C-I2 still answers; a `404` is fine (OQ-21).
6. Complete the ledger. No per-version `DocumentPurged` is sent: R&G deletes its own sets from the collection state (R&G LLD 6143), and whether Tender or R&G wants a summary event is open (OQ-21). Tender's HLD expects a `DocumentPurged` acknowledgement for each purge (Tender HLD line 3693); the difference is recorded (§1.2).

A `TenderPurged` that arrives after the tender was erased, or after its tenant was, finds the marker and is a no-op. **As built:** `read_placement` saves the tender's version ids in the ledger row (the S3 prefixes need them after `delete_rows` has removed the rows), `delete_objects` deletes each version's prefix, and `delete_caches` its keys.

### 8.4 Tenant purge (`TenantMembershipsPurged`)

IAM sends it when a tenant is offboarded or a trial is hard-deleted, once per tenant, at least once (REG §3). Payload: `tenant_id`, optional `actor_id`. The queue must carry an `aws:SourceArn` policy for the topic (IAM `asyncapi.yaml` lines 712 to 722). Tender then sends `TenderPurged` for every tender of the departing tenant (Tender LLD 8242, 14103); those find the tenant already purging and are acknowledged as done.

The consumer, in one transaction: claims the event; sets `tenant_registry` to `purging` (so every consumer refuses the tenant from now on, in the transaction that writes S-01, §7.1.3); writes the ledger intent; starts `erase:tenant:{tenant_id}`; acknowledges. The workflow starts with `read_placement` (C-I2), saves every collection id and its placement in the ledger, then waits a **soak** (`tenant.purge_soak_days`, 3 by default, shorter than R&G's 7; ID-26, *proposed*). The consumer computes the end of the soak and passes it in the workflow's input, so the workflow waits until a fixed time and stays deterministic (workers LLD, `not_before`). Saving first means the delete does not depend on R&G's collection rows after R&G's own soak, and the system token of OQ-40 is built from the saved placement. The registry refuses new work at once, nothing is deleted yet, and the delete begins only after the wait, so a forged or replayed `TenantMembershipsPurged` does not destroy a corpus irreversibly. **After the soak, `erase_should_proceed` also asks IAM (ID-38):** route I-17, `404` proceeds, `200` waits out IAM's 600 s cache and asks again, and anything else never purges and alerts. The steps:

1. Cancel every open ingest, re-index and promotion workflow of the tenant and wait; **wait, without cancelling, for any open document or tender erase of the tenant to finish** (an erase is cancelled only by an operator, ID-33). New work is already refused by the registry; a message that passed the registry before it flipped is caught here by repeating the cancel and delete until nothing is left (a **quiescence loop**: erase, list open workflows and rows, repeat until two passes find none).
2. Collect collection ids as in §8.3 and save them in the ledger.
3. Per collection and generation, delete Qdrant points with filters built from the placement C-I2 returns and verify zero. **Reference collections are excluded**: any tenant reads them, and a tenant purge never touches them (R&G LLD SCOPE-9).
4. Delete the tenant's Postgres rows (children first), the S3 prefix with every version and marker, caches and tombstones. `tenant_registry` and the ledger stay.
5. Verify zero in each store. Set `tenant_registry` to `purged` and complete the ledger.
6. The deadline is R&G's soak: R&G deletes its collection rows after `TENANT_PURGE_SOAK_DAYS` (7 by default) counted from its own `changed_at`, after which C-I2 answers `404` (R&G LLD 5069 to 5075). Alert at day 5 if unverified (*design default*). A tenant `purged` is never ingested again. Whether a tenant id can be reactivated is not stated by IAM (OQ-22).

**As built (A6.4, on floci; the soak is the consumer's `not_before` and the wait is the workflow's):** the consumer flips the registry and writes the intent at once (the tenant is refused from that commit), then starts `erase:tenant:{id}` with `not_before` = the ledger row's `started_at` plus `TENANT_PURGE_SOAK_DAYS` (a fixed time from the row, so a redelivery never moves it). `erase_should_proceed` for a tenant answers `abandon` while `DR_MODE` is on, and as §9.2 otherwise. The engine's `erase_tenant(ctx, tenant_id, *, close_work, not_before, ...)` is steps 1 to 5 in order for a caller with no Temporal: `wait` until `not_before`, the gate (a forged, early or replayed event ends here with nothing deleted), then the quiescence loop (list the tenant's open work; `close_work` cancels ingest workflows and waits for open document and tender erases, never cancelling them; points per collection, generation and tender, rows, objects `{tenant}/`, keys; a count of all four) until two passes find nothing, and last the completed S3 entry and `tenant_registry` `purged` in one transaction (the function `ingestion.mark_tenant_purged`, migration 0014: the worker role has no `UPDATE` on the registry and the function moves only `purging` to `purged` for the tenant bound in the transaction). The placement is asked of R&G once (`read_placement`, before the soak); a pass asks again only when the rows name a collection or generation the saved placement lacks. **Soak and gate (22 December 2026):** the engine counts the soak, from the ledger row's `started_at`; a caller's `not_before` is only a second lower bound. `read_placement` and every tenant delete step refuse a tenant the registry does not say is being purged. Reference collections are excluded by construction: only the tenant's own rows name collections, and every filter carries the tenant. A promotion running at the purge is out of launch (D-7) and untested.

Tender's departure plan says the LLM subsystem's derived corpus "is encrypted under the same tenant key and is unreadable" once the key is destroyed (Tender LLD 14110). **Ingestion stores chunk text, vectors and lexemes in clear and does not meet that statement**; its erase follows `TenantMembershipsPurged`. Either Ingestion encrypts stored content under the tenant's key (a real cost, not designed here) or Tender's sentence and its HLD's backup claim (Tender HLD §11.6) are corrected. This is put to Tender and Legal (OQ-22). **Decided (owner, 15 December 2026, Platform's PE-OQ-10 option (a)):** Ingestion stays decrypt-only, its derived corpus is erased by deletion and not by destroying a key, and the Tender sentence is the one to change.

IAM states no delay between the `offboarded` status and this event and no order for Ingestion's cleanup (REG §3, OQ-22).

### 8.5 Erasure matrix

| Store | What is erased | When | How verified | Evidence kept |
|---|---|---|---|---|
| Qdrant points (live) | all points of the version, or per collection and generation for a tender or tenant | with the trigger above | count by filter is 0 on the shard | ledger row: ids, counts before and after, time |
| Qdrant segments | a delete is logical until the optimizer compacts; "count is zero" does not prove physical removal | Qdrant's optimizer after the delete; a compaction trigger is the Platform's | not verified by count | ledger notes the delete time |
| Postgres `chunk` (text, `tsv`) | same scope | same | count is 0 under that tenant's setting | same row |
| Postgres bloat | dead tuples, TOAST and the GIN pending list keep old text until vacuum; flips of `is_current` rewrite rows with their text | a vacuum after a tender or tenant erase | not verified by count | ledger |
| Postgres WAL, replicas, backups | not reached by a live delete (§8.6) | roll off by age | replay the ledger after a restore | ledger |
| `document_version` of a purged version | row kept as a shell; **`object_key` and `wrapped_data_key` are nulled**, so no key material outlives the erase | at S-08 | row check | ledger |
| `quarantine`, `reindex_request`, `pending_role`, `c_i6_intent` | kept on a document purge; deleted for a tender or tenant erase | | count by scope is 0 | ledger |
| `version_tombstone` | `purged` kept for a bounded time; removed on tender or tenant erase | | count is 0 | ledger. **Gap:** the table has no `tender_id`, so a tombstone for a version that never arrived is not reached by a tender erase (found by the erase test); closed when the tombstone handler is built |
| Outbox payloads, `quarantine.details` | hold ids and codes only (INT-8); not content; kept | | | |
| S3 intermediates (IR, OCR cache), all object versions and delete markers | all keys under the scope's prefix | with the purge | version listing under the prefix is empty | ledger: key count before and after |
| S3 access logs, CloudTrail data events | hold object keys, which contain ids and never content | per Platform's log retention (open) | | |
| Caches | the scope's keys | with the purge | key scan is 0 for the prefix | ledger |
| SQS messages, dead-letter queue | trigger messages carry `object_key`, the wrapped key and ids; a redrive after a purge is refused by the tombstone, registry or ledger marker (§7.1.3) | by queue retention | | |
| Temporal history and search attributes | open workflows cancelled; history holds ids only (INT-8); closed history ages out by namespace retention (value open) | at purge start | describe shows closed | ledger: workflow ids |
| Gateway and OCR provider logs | embed inputs and page images are content; the Gateway keeps none by design (HLD §5.3); not verified | | | open (OQ-4) |
| Tender's source object | **not ours**; Tender deletes it, after the last sharing row (Tender LLD 2450) | by Tender | not verified by Ingestion | none |
| Translated IR and chunks | none exist now (English-only pipeline). When translation exists the translated copy and the original-language IR are both in the cascade (HLD lines 1066, 1763) | | | OQ-31 |
| R&G's own copies | R&G erases its excerpts and sets on the same events | by R&G | R&G | R&G |

The erase workflow's order is: cancel and wait, fence and hide (document scope only; a tender or tenant erase runs no fence, ID-33), delete Qdrant then Postgres then S3 then caches, verify, close workflows and verify again, ledger, event.

### 8.6 Backups and the durable erasure ledger

A live delete does not reach backups, replicas or retained object versions (HLD line 2495, "not reached by a live delete"); crypto-erase is only a direction (HLD D-28). The honest position: backups roll off by age (30-day snapshots, 35-day point-in-time, HLD line 2478), and after **any** restore the erasures made since the restore point are replayed before the service takes traffic.

A ledger that lives only in the restored database would be lost with the interval it must cover. **As built (A6.6, floci):** the intent is `PUT` to S3 inside the consumer's transaction before it commits (a failed `PUT` rolls the row back and the message is retried); the ledger id is `uuid5(scope, target)`, so a redelivery writes the same key; the placement is written when it is saved and the completion when the erase closes. **One object per write** (`ledger/{ledger_id}/{time}-{status}.json`, locked), not one key written twice as this section first said: floci refuses a `PUT` over a key whose current version is locked (`AccessDenied`, found by test), real S3 does not and that is not verified here, and an immutable log works either way. Sweep J8 reads the newest object of each entry from S3 and, in restore mode, runs the scope's deletes from the entry's own placement. **An entry with no placement** (the intent the consumer wrote, replayed before `read_placement` saved one) is not replayed from an empty placement: the erase stopped before `read_placement`, so no delete step had run and the rows a restore brings back still name the collections; the replay calls `read_placement` (rows, then R&G's C-I2 for each, saved in the ledger row and written to S3), a Hold of R&G reaches the caller, a non-empty placement already saved is kept, and a completed entry's S3 object is written again so the newest object stays `completed`. **A tenant entry is valid** when its target is its own tenant and its object sits under `ledger_id('tenant', target)`; the S3 bucket's write access (the service role only, Object Lock) is what makes it a record of an authorised purge. If the registry is not `purging` or `purged`, J8 counts it in `registry_disagrees`, reports data a completed entry finds, and writes and erases nothing; restoring the registry in restore mode needs a writer the worker role lacks (`docs/open-items/ingestion-build.md` B14). So the ledger is **written to S3 first**: one JSON object per erase, `ledger/{ledger_id}.json`, in a bucket with Object Lock (compliance mode) that Platform provisions in a separate account or region (OQ-23), written when the erase starts (intent) and again when it completes. The Postgres `erasure_ledger` table is a working copy. The replay reads the **S3 ledger prefix**, never the database: for every entry it re-runs the scope's delete and verify, resuming incomplete ones; it lists tenants from the entries, not from the database. Tender's own recovery re-sends purges after its restore point (Tender LLD 14179: "Purges after T run again, and a repeated `TenderDocumentPurged` is harmless to ingestion"), which covers a Tender restore; the ledger covers an Ingestion restore. A restore drill runs the replay and checks the stores (ADV-5).

The ledger holds ids, counts, times and a placement; it holds no content. For a very small tenant the ids can still identify a data subject; the ledger's retention and legal basis are the Lead's and Legal's call (OQ-24). R&G disables its destructive jobs in restore skew with `DR_MODE` (R&G LLD §21.2); what Ingestion does in that mode is open (OQ-23).

### 8.7 Expiry

Document expiry is Tender's: its purge job deletes the object and sends `TenderDocumentPurged` (Tender LLD 8535 to 8536), which is §8.2. Nothing is new in Ingestion. A collection-level retention sweep by policy (C-I5, `retain_days`, `legal_hold`) has no caller at launch (R&G LLD 2295). If the Lead wants Ingestion to act on it later it runs §8.2 per version after reading `legal_hold`. There is no legal hold at launch. Two clocks for one date is avoided: the event is the only date (OQ-24). R&G's text assumes Ingestion holds the 7-year clock (R&G LLD 6269); that row needs updating (OQ-15).

HLD v0.37 §11 (deletion sequence, line 2039) still shows Ingestion deleting "source object and parse IR". Tender deletes the source, so the HLD diagram needs one change (OQ-25).

---

## 9. Workflows and the Ingestion Workers

### 9.1 The execution model

One Temporal workflow runs one document version (id `ingest:{document_version_id}:{attempt}`, ST-4). It is a thin sequence of activities; all logic lives in the engine (§9.2). Erasure runs as its own workflow per scope; re-index and promotion copy run as workflows too (§10).

| Workflow | Activities, in order |
|---|---|
| `ingest_version` | `resolve_collection`, `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store` (steps 1 to 11 of §7.7; step 11 is the `DocumentIndexed` write) |
| `erase_scope` | for a tenant: `read_placement` (saved in the ledger, §8.4), the soak, `erase_should_proceed`; then `list_open_work`, the cancel command and the workers' own `await_closed` (workers LLD D-2: cancelling needs Temporal, so it is not an engine function), `fence_and_hide` (document scope only: a tender or tenant erase writes no state change, E-1, ID-33), `delete_points`, `delete_rows`, `delete_objects`, `delete_caches`, `verify`, `ledger_and_publish` |
| `reindex_version` | `prepare_reindex`, then the `ingest_version` tail from `parse` |
| `promotion_copy` | `copy_pass`, `catch_up_pass`, `report_result`, `source_delete` (*out of launch*, D-7) |

Temporal namespace: the HLD names `llm-ingestion` (HLD §5.7, line 931, text CHANGED v0.32), and adds that the cluster serves one namespace per domain and one per deployment environment, with the exact pattern the operator's to set (Worker Pool LLD WE-1, WE-2). The form is `llm-ingestion-<env>` (D-9, ID-31); Platform confirms the exact string (OQ-2). **Task queues (Lead's answers L1 and A2, ID-31):** `llm-ingestion` for ingest, re-index and promotion, and `llm-ingestion-erase` for erasure, in the Worker Pool's `llm-<kind>` form, each with a control queue (`llm-ingestion-control`, `llm-ingestion-erase-control`; workers LLD §5.3). HLD v0.37 §5.4a (lines 829, 836) leaves the queue names and the namespace open, so they go into the HLD alignment PR (OQ-25); R&G's local, unmerged HLD v0.38 line 829 proposes the Kubernetes namespace `llm-ingestion-workers`. The old `ingestion-parse` queue is dropped. The HLD gives enterprise-tier tenants and tenants with strict regulatory requirements **dedicated task queues** (HLD line 524; HLD v0.37 §5.4a (line 836) says one ingestion queue plus dedicated queues for enterprise-tier and strict-regulation tenants, names open), and requires `tenant_id` as a mandatory workflow input, set from the verified envelope (HLD line 524). Ingestion's workflows carry `tenant_id` as an input. The tier split of queues is the Worker Pool's and Platform's to provision; the queue is a parameter of the engine's wrappers, so the engine needs no change (OQ-2).

Ingestion has no edge to the Workflow Engine: the HLD says the Workflow Engine "appears in no LLM dependency, queue, topic, or API call" (HLD line 2288, v0.27), and Ingestion uses its Temporal cluster as infrastructure only. Workflow rules (the Worker Pool's own, WD-1 to WD-4 in its LLD, lines 281 to 284): workflows import the standard library, `temporalio` and plain types only; activities import the engine's public API only; no SQL, `asyncpg`, `boto3` or `qdrant_client` in the workers repository; the engine has no `temporalio` dependency. Workflows carry ids and small results only, never content, keys, tokens or vectors (INT-8). A workflow id is reused by the policy of ST-4 (ID-34).

### 9.2 The engine API

`ingestion.engine` is the one module the workers import. It is plain async Python with **no `temporalio` import**: The Ingestion workers repository wraps each engine function as a thin activity, the pattern `llm-retrieval-generation-workers` uses for R&G's engine (Worker Pool LLD WD-2, WD-4). It is **versioned**: `ENGINE_API_VERSION` (semantic), its shape recorded in a checked-in snapshot, and a contract test that fails if the shape moves without a version change, as R&G does (R&G `src/rag/engine/__init__.py` line 80, `tests/unit/test_engine_contract.py`). Distribution is a git tag pinned by the Ingestion workers repository. The form follows what R&G does: annotated `engine-vX.Y.Z` tags (`llm-retrieval-generation-workers` `VERSIONING.md` lines 13 to 17, origin/main), and the Worker Pool pins R&G's engine by one today (OQ-3).

| Surface | What it offers |
|---|---|
| Engine functions | One typed function per activity in §9.1, taking and returning small models of ids and codes |
| Bootstrap | `ingestion.engine.bootstrap` is the composition root: it builds pools, clients and the key unwrapper from configuration. It is the one place `engine` may import `infrastructure` (§3.1) |
| Models | Input and output models for every activity; five error classes, `Hold`, `Quarantine`, `Cancelled`, `Gone` and `Interrupted` (retryable), that the workflow maps to retry policy, and for `erase_should_proceed` the outcomes `proceed`, `abandon`, `wait` and `refuse(code)`, which are results and not errors |

**Engine functions, one row per activity of §9.1, plus the control-queue functions (`admit_version`, `version_state`, `record_hold`, `release_hold`, `quarantine_version`, `supersede_after_cancel`, `promotion_state`, `prepare_reindex`, `erase_should_proceed`, `list_open_work`).** This table is the contract between this repository and the Ingestion workers repository (D-2): the engine functions, their models and their error rules are the same either way; one owner writes both sides. Every input is **ids and references only** (tenant context, `document_version_id` and the ids named below), never document text, a key or a file name; every output is a small model of ids, counts and codes. Timeouts and retry values are the design defaults of §13.3 and §16, none measured. **Error rule for every row:** `Hold` (a dependency is down or busy; non-retryable inside Temporal, the workflow waits and starts a fresh attempt, WK-2), `Quarantine` (the document or the contract is bad; with the reason of §22.2), `Cancelled` (a purge or supersede asked it to stop; not a failure), `Gone` (the version, tender or tenant is purged, superseded or under erase; the workflow ends quietly, EA-6) and `Interrupted` (a stop was asked at a page or batch boundary; retryable). `erase_should_proceed` answers `refuse(code)` as a normal result. A transient error inside one call retries per §13.3 before it becomes a `Hold`.

| Activity (workflow) | Input | Output | Timeout (start to close) | Heartbeat | Hold when | Quarantine when |
|---|---|---|---|---|---|---|
| `resolve_collection` (ingest) | version id | placement: collection id, physical collection, generation, shard key, and whether this call stored it (R&G's status is not kept on the row; the store step reads it with C-I2). A repeat returns the stored placement and makes no call and no second `DocumentReceived` | 5 s per R&G call, 3 retries | none | R&G `409 FROZEN`, `5xx`, timeout (a tenant-level version is not held: R&G answers with the tenant's own collection, §7.2) | unknown R&G code or `4xx` (`collection_contract_violation`); `410` (`collection_purging`); and, before any R&G call, intake check 1 (`input_contract_violation`, ID-40; **built in engine 0.3.0**, EA-11). A `Quarantine` is raised **after** its quarantine (S-03, the row and the event) is written, so a later `quarantine_version` for it is a no-op |
| `intake_checks` (ingest) | version id | check result and the plaintext hash verified flag; no bytes | key service 5 s, S3 30 s per part, 3 retries | per S3 part | key service or S3 down, throttled | the checks of §7.1.4 (`input_contract_violation`, `size_exceeded`, `unsupported_format`, `virus_scan_failure`, `out_of_taxonomy`) |
| `parse` (ingest) | version id, object version id | reference to the IR object in S3; page counts; `pages_needs_review` | `parse.timeout_s`, `parse.ocr_timeout_s` *to be measured* | side thread, every `parse.heartbeat_timeout_s` | OCR route busy or unavailable; Gateway quota | `empty_extraction`, `stage_failure` (`corrupt_file`, `password_protected`), `parse_timeout`, `limit_exceeded` |
| `chunk` (ingest) | version id, IR reference | chunk set reference (rows staged in memory or S3, not content in the payload); chunk count | CPU bound, *to be measured* | per section | none | `empty_extraction` (`zero_chunks`) |
| `enrich` (ingest) | version id, chunk set reference, pinned profile version | enriched chunk set reference | Domain Profile 500 ms, one retry | none | Domain Profile unavailable | none |
| `embed_store` (ingest) | version id, chunk set reference, generation | store result: chunk count, point count, `indexed_notified` flag (steps 1 to 11 of §7.7) | embed 120 s per call; Qdrant 30 s, 3 retries | after each batch | Gateway quota, residency refusal, `5xx`; Qdrant down; R&G `409` on C-I4; verify shortfall | `N = 0`, wrong dimension, model mismatch, row-security rejection (`store_failure`, `embed_failure`) |
| `prepare_reindex` (reindex; **built in engine 0.3.0**) | version id, request id | S-06 (`quarantined` to `parsing`) and the request set `running`; `ReindexPlan(keep_ir, attempt, moved)`: `keep_ir` is always true (an ingest pod cannot delete S3, WK-10; `parse` parses again when the IR is gone, §7.3) and `attempt` is the version's request count (ST-4). `Gone` (request marked `failed`) when the version is not `quarantined`, its tombstone is `deleted`, or a higher non-purged version is `indexed`; a repeat is a no-op | DB bound | none | database down | `VERSION_NOT_QUARANTINED` is a route error, not an activity error |
| `admit_version` (ingest, control queue; **EA-4**) | version id | `admitted`, or `wait(seconds)` with `hold_reason = admission` recorded (ID-23) | DB bound | none | none (the wait is the answer) | none |
| `version_state` (ingest, erase; control; **EA-3**) | version id | state, tombstone status, `hold_reason`, `role_version`, whether `collection_id` is set | DB bound | none | database down | none |
| `record_hold`, `release_hold` (control; **EA-2**) | version id, reason | sets `hold_reason` and `held_since` if unset; or clears them and adds the interval to `hold_seconds` | DB bound | none | database down | none |
| `quarantine_version` (control; **EA-1**) | version id, reason, cause, stage | partial data removed, then S-03 or S-05, the `quarantine` row and `DocumentQuarantined` in one transaction; idempotent for the same attempt | DB and Qdrant bounds | none | database down | none |
| `supersede_after_cancel` (control; **EA-7**; **built in engine 0.3.0**: `(ctx, tenant_id, version_id, trace_id="")`) | version id | partial data of a lower version removed **by point id, recomputed from its chunk rows** (WK-10); S-07 and `DocumentSuperseded` written in one transaction. `Superseded(points_removed, rows_removed, already)`. A repeat is a no-op; `Hold` when no higher version is `indexed`; `Gone` for an `indexed` version (the visibility step moves it) | DB and Qdrant bounds | none | database down | none |
| `erase_should_proceed` (erase, control; **EA-8**; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id)` returns `EraseDecision(decision, seconds, code)`; a document or tender erase always proceeds; the IAM address is `IAM_BASE_URL`, built by `bootstrap`; no address means `refuse(iam_not_configured)`; IAM is asked up to 3 times on silence or `5xx` only; the `refuse` codes are `iam_unreachable`, `iam_denied` (401, 403), `iam_error`, `iam_not_configured`) | scope, target id | `proceed`, or `abandon` if `tenant_registry` no longer says `purging` after the soak (ID-26); for a tenant, also IAM I-17: `404` with `errorCode` `TENANT_NOT_FOUND` proceeds (a bare `404`, such as IAM's `ROUTE_NOT_FOUND` for a wrong route, is reported by the client as `502` and refuses), `200` is answered `wait` (the workflow sleeps 600 s and asks once more; a second `200` refuses), other answers never proceed (ID-38) | DB bound; IAM call 5 s, 3 retries | none | database down. IAM unreachable, refusing or not configured is `refuse(code)`, a result, not a `Hold` | none |
| `list_open_work` (erase, control; **EA-5**; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id)` returns `OpenWork(cancel_ids, wait_ids)`; the attempt in `ingest:{id}:{attempt}` is the version's count of `manual_retry` requests, because a role correction runs no workflow (§10.2); promotion ids are not listed, promotion is out of launch) | scope, target id | `cancel_ids`: the workflow ids `ingest:{document_version_id}:{attempt}` and `promotion:{migration_id}` of every non-terminal version and promotion in the scope; for a tenant also `wait_ids`: the open `erase:document_version:*` and `erase:tender:*` ids of the tenant, which are waited for and never cancelled (ID-33) | DB bound | none | database down | none |
| `promotion_state` (promotion, control; **EA-10**; *out of launch*, D-7) | migration id | the `promotion_job` status and whether I-7 (C-I10) has asked for the source delete | DB bound | none | database down | none |
| `read_placement` (erase; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id)` returns `PlacementRead(collections, generations, from_saved)`; scope `document_version` or `tender`; the placement is saved in the ledger row, see below) | scope | collection ids, shard keys, generations (the placement of C-I2; the engine builds scope tokens from it with `corpusscope`, §4.5) | 5 s, 3 retries | none | R&G down | none |
| `fence_and_hide` (erase, **document scope only**; **built in engine 0.3.0**: `(ctx, tenant_id, version_id, trace_id="")` returns `Fenced(found, already)`) | scope | versions set to `purged`; points hidden | DB and Qdrant bounds | per batch | Qdrant or database down | none |
| `delete_points` (erase; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id, *, heartbeat, stop)` returns `Deleted(points, chunk_rows, versions, tombstones)`; reads the saved placement) | scope (the placement is read from the ledger row, ID-41) | points deleted per collection and generation | 30 s per call, 3 retries | per batch | Qdrant down | none |
| `delete_rows` (erase; **built in engine 0.3.0**: same signature and result as `delete_points`) | scope | rows deleted | DB bound | per batch | database down | none |
| `delete_objects` (erase; **built in engine 0.4.0**: `(ctx, tenant_id, scope, target_id, *, heartbeat, stop)` returns `Deleted(objects=n)`) | scope | objects deleted, including versions and delete markers | 30 s per call | per prefix | S3 down (`source_throttled`; any other refusal `unclassified`) | none |
| `delete_caches` (erase; **built in engine 0.4.0**: `(ctx, tenant_id, scope, target_id)` returns `Deleted(caches=n)`) | scope | cache keys deleted | short | none | Valkey down (`dependency_paused`) | none |
| `verify` (erase; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id)` returns `Verified(points, rows)`) | scope | counts that must be zero, per store | bounds as above | per store | any store down | none; a non-zero count is a retry, not a quarantine |
| `ledger_and_publish` (erase; **built in engine 0.3.0**: `(ctx, tenant_id, scope, target_id, verified, trace_id="")` returns `Published(closed, events)`; it counts again and holds unless the argument and the fresh count are both zero) | scope, verified counts | ledger entry id; `DocumentPurged` events written | S3 write 30 s, DB | none | S3 or database down | none |
| `copy_pass`, `catch_up_pass` (promotion, *out of launch*, D-7) | migration id | counts copied, counts compared | *to be measured* | per batch | R&G or Qdrant down | none |
| `report_result` (promotion) | migration id | C-I8 answer | 5 s, 3 on `503` | none | R&G `503` | none; `409 MIGRATION_MISMATCH`, `404`, `400` end the job as failed |
| `source_delete` (promotion) | migration id | source points deleted and verified | 30 s per call | per batch | Qdrant down | none |

**Adopted from the workers LLD rev 0.4 (§4.7, asks EA-1 to EA-10); rev 0.5 adds EA-11 (`resolve_collection` runs intake check 1 first, ID-40).** The engine also gains: a typed `Gone` outcome from any function when the version, tender or tenant is purged, superseded or under erase (**EA-6**; the workflow ends quietly, with a metric and no page); `embed_store` returns `cancel_ids`, the lower versions to cancel before `supersede_after_cancel` (**EA-7**); and every long function takes a `heartbeat(counts)` callback and a `stop` token, so `parse` stops at a page boundary with a retryable `Interrupted` and `embed_store` and the erase deletes stop per batch, with no Temporal import in the engine (**EA-9**). The functions marked *control* run on a separate control queue so a state write never waits behind a parse. Cancelling is a workflow command plus the workers' `await_closed`, not an engine function; this replaces `cancel_workflows` of rev 0.8 and earlier.

**Engine 0.3.0 (EA-9).** The heartbeat and stop ports are spelled once, in the signature of each long function, as keyword-only `heartbeat: Callable[[Mapping[str, int]], None] | None = None` (counts only) and `stop: Callable[[], bool] | None = None`. A function that sees `stop()` true at a page or batch boundary raises `Interrupted` (a fifth error class: retryable, the next attempt resumes). `Interrupted` is raised today by `delete_points` and `delete_rows` (the erase deletes); `parse` raises it too (built, engine 0.4.0); `embed_store` raises `Cancelled`. `EngineContext` gains, appended with a default of None, `queries`, `iam`, `chunks`, `intents` and `tender_erase`; `bootstrap.build` sets them all. No existing signature changed: the 0.2.0 functions are not long (workers LLD IWB-8), so this is a MINOR bump.

**Engine 0.3.0, the erase steps** (`(ctx, tenant_id, scope, target_id, ...)`, scope `document_version` or `tender`; a `tenant` scope raises `ValueError`, the tenant erase is not built). `read_placement` collects the scope's collections, asks C-I2 for each and **saves the placement in the ledger row** (`placement` JSON: collection id, physical collection, shard key, generations; a collection R&G answers `404` for keeps its saved placement; R&G down or nothing saved is `Hold(rg_unavailable)`). The later steps read the saved placement from the ledger and build their own filter from it, so no list of ids enters the workflow's history (workers LLD §5.7); ID-41 is amended to say so (18 December 2026). `purge_epoch` is not read: our C-I2 client does not carry it (not verified). `fence_and_hide(ctx, tenant_id, version_id)` is document scope only: it nulls `object_key` and `wrapped_data_key` and sets `purged` in one transaction (a purged row accepts no change, so the keys go first), hides the version's points and rows at every generation its rows name, and runs the visibility step. `delete_points`, `delete_rows` take keyword-only `heartbeat` and `stop` (EA-9) and raise `Interrupted` when `stop()` is true before a generation or the delete; `delete_points` deletes a version by version filter and a tender per collection generation. `verify` returns `Verified(points, rows)`; `ledger_and_publish(..., verified)` refuses (`Hold`) unless both are zero, closes the ledger row once and writes one `DocumentPurged` per collection in the same transaction (none for a tender erase or a version never received). **Engine 0.4.0 (MINOR: new functions and models, no existing parameter changed; 30 functions).** `delete_objects`, `delete_caches`, the tenant scope on `read_placement`, `delete_points`, `delete_rows`, `verify` and `ledger_and_publish`, `erase_tenant` (§8.4), `list_tenants`, the sweeps `sweep_j1`, `sweep_j2`, `sweep_j3`, `sweep_j4`, `sweep_j5`, `sweep_j6`, `sweep_j8` (§13.4) with their result models, and `Limits`. `Deleted` gains `objects` and `caches` and `Verified` gains `objects` and `caches`, both defaulting to 0 (equal to the old values when S3 and Valkey are not in play). `EngineContext` gains, appended with defaults, `objects`, `caches`, `durable`, `starter`, `sweeps`, `dead_letters`, `roles` and `limits`; `bootstrap.build` sets each when its address is set (`S3_BUCKET`, `VALKEY_URL`, `LEDGER_BUCKET`, `TEMPORAL_ADDRESS` (loaded lazily: the engine itself imports no `temporalio`), `TENDER_QUEUE_URL`). The Jobs are `python -m ingestion.engine.jobs j1|j2|j3|j4|j5|j6|j8|j8-replay`. The ledger and publish step writes the completed S3 entry before it closes the row. What the workers need: `delete_objects(ctx, tenant_id, scope, target_id, *, heartbeat, stop) -> Deleted` and `delete_caches(ctx, tenant_id, scope, target_id) -> Deleted` after `delete_rows`; scope `tenant` on the steps that took `document_version` and `tender`; `Verified(points, rows, objects, caches)` must be all zero.

**Engine 0.4.0, the ingest stages and the tenant gate (22 December 2026, still untagged).** `parse(ctx, tenant_id, version_id, *, heartbeat, stop, trace_id) -> Parsed(ir_key, pages, pages_needs_review, ocr_pages, ocr_calls, cache_hits)`; `chunk(ctx, tenant_id, version_id, ir_key, *, heartbeat, stop, trace_id) -> Chunked(chunk_set_key, chunks)`; `embed_store(ctx, tenant_id, version_id, chunk_set_key, *, heartbeat, stop, trace_id) -> Stored(chunks, committed, indexed_notified, cancel_ids)`. A quarantine is written and then raised, as in `resolve_collection`. `parse` raises `Interrupted` on `stop` (also during a model call); `embed_store` raises `Cancelled` after a batch. `chunk` holds (`profile_unavailable`) without the profile or the token counter; the counter in use is an over-counting stand-in (tracker 4b). `embed_store` refuses (`ValueError`) a chunk set with no `profile` block: `enrich` is not built (it needs the Domain Profile Service), so **the hand-off from `chunk` to `embed_store` is not end to end**. `intake_checks` is not built either. The erase gate: `erase_should_proceed` for a tenant counts the soak itself (ledger `started_at` plus `Limits.tenant_purge_soak_s`) and answers `wait` with `code="tenant_soak"`; a tenant with no ledger intent is `abandon`; `read_placement` for a tenant that is not `purging` returns `PlacementRead(0, 0, 0)` and writes nothing; the tenant scope of the delete steps and of `ledger_and_publish` raises `ValueError` unless the registry says `purging` or `purged`.

An erase activity never quarantines: erasure must finish (INT-9, §8.2). An error class that is not in this table is a defect and ends the activity as `Hold` with an alert. Each function has an input model and an output model that are part of the engine snapshot; changing either moves `ENGINE_API_VERSION`.

A breaking change moves `ENGINE_API_VERSION` and needs a matching bump in the Ingestion workers repository, which has the same owner.

### 9.3 What this service expects of its workers deployment

| # | Expectation |
|---|---|
| WK-1 | Activities run the engine and nothing else for this deployment. There is **no activity process in the Ingestion image**; the image has one process role (§17.2) |
| WK-2 | Activity timeouts and retry policy are set per activity from §16. A `Hold` ends the activity as a non-retryable error and the workflow waits and starts a fresh attempt with capped backoff (EM-6); a `Quarantine` is not retried; `Cancelled` is not a failure |
| WK-3 | Heartbeats come from a side thread during any call longer than the heartbeat timeout (§7.3) |
| WK-4 | Cancellation reaches the activity at the next heartbeat; an activity aborts uploads and leaves no half-written IR |
| WK-5 | One pod runs one parse at a time (a document in memory plus child processes); the memory figure is *to be measured* |
| WK-6 | Scale on task-queue depth, 2 to 10 pods (HLD §17.1) |
| WK-7 | **Placement.** The Ingestion workers live in their own repository and deployment, as R&G's do in `llm-retrieval-generation-workers` (D-2: decided by the TL (Vijay) and written in HLD v0.36, PR #8). They do not share `llm-retrieval-generation-workers`; the Worker Pool's open item I-1 is answered "no" and its `ingestion/` placeholder is not used. The patterns of the Worker Pool (WD-1 to WD-4, WV-1 to WV-3, the payload codec of its ADR-0002) are reused by copy and by agreement, not by sharing code. We own the image, chart, CI, release tags and the codec key (OQ-38) |
| WK-8 | **Workflow versioning.** The Worker Pool's workflow-versioning rules (Worker Pool LLD WV-1 to WV-3) are copied for `ingest_version`, `erase_scope`, `reindex_version` and `promotion_copy`: a change to command order uses a patch marker; a build that changes a workflow runs the **replay suite** (recorded histories of each workflow, including a held version and an erase in progress) before release (CI-8); rollback is to revert the build and let open workflows resume on the older code; a held or erase workflow may live for days, so a deploy never assumes the open set is empty. An engine API change that moves signatures follows the engine's semver (§9.2) |
| WK-9 | **Erasure never waits for parsing.** The workers repository has two deployments from one image, one chart and one engine tag: `llm-ingestion-workers-ingest` on queue `llm-ingestion` (2 to 10 pods, one parse per pod, WK-5, WK-6) and `llm-ingestion-workers-erase` on queue `llm-ingestion-erase` (1 to 2 pods, *design default*). No ingest, re-index or promotion activity is registered on the erase queues and no erase activity on the ingest queues (workers LLD IWQ-2). A parse can run about 105 minutes for 100 pages (§7.3); an erase behind it would miss the erasure bound (AL-8) |
| WK-10 | **Delete rights (ID-32, decided by the owner, 10 December 2026; the TL may override).** The ingest worker has **no S3 delete** (no `DeleteObject`, `DeleteObjectVersion`) and writes nothing to the ledger. It may delete **Qdrant points only by explicit point id, inside a version that has not completed its store**, for three flows: (1) store step 6, the tail trim on a retry (§7.7); (2) `quarantine_version`, the partial points of the quarantined version (§7.8); (3) `supersede_after_cancel`, the partial points of a lower version whose workflow was cancelled (§6.4). Its Postgres rights cover chunk rows of its own versions for the same flows. The erase worker keeps every other delete: Qdrant deletes by filter and scope token, S3 object and version deletes, caches (§8). A test (workers LLD LI-7) asserts the ingest role is refused S3 deletes and that no ingest-flow code path calls a filter delete. **Not verified:** whether the Qdrant deployment can enforce "by id only" per credential; until Platform confirms, the rule is held by the engine's functions and an architecture test |

Ingestion browser events (Worker Pool LLD I-2, line 1573): none are published now (ID-17).

---

## 10. Re-index, Role Correction and Promotion

### 10.1 Re-index

*Now:* a **quarantined** version is re-run on I-1. A live `indexed` version is **not** re-run: a re-run writes the same generation and the commit would first hide the live rows, mix old and new chunking on a failure and leave the version looking `indexed`. A parser or chunker fix therefore applies to new and quarantined versions until campaigns exist. *Later:* campaigns by document, collection or tenant that build a **new index generation**, verify it and report it through R&G's reserved C-I3 and C-I9, then request activation through C-I4. Their shapes are not specified by R&G (R&G LLD 2301) and are specified when campaigns are scheduled. The chunk's recorded lane, parser, chunker and embedding-model versions (§4.3.2) are what a campaign selects by. Until then Ingestion calls C-I4 only for a collection's **first** activation (§7.7 step 10) and never calls C-I3 or C-I9 (D-6). A new generation is verified against a golden set per configured language; where none exists for a language, cutover needs a recorded human approval on the generation and does not pass silently (HLD line 1164).

### 10.2 Role correction

`TenderDocumentRoleCorrected` and `TenderDocumentClassified` carry a `role_version`, monotonic per version (Tender LLD 8490, 8503; HLD line 1118). A lower or equal number is ignored. Each event is applied under the version's own lock with a compare-and-set on `role_version`, so two events from separate consumers cannot leave rows at one number and points at another. An event for a version that has no row yet, or that is `parsing`, is kept in `pending_role` (highest number wins) and applied when the row can take it.

| State | Effect |
|---|---|
| `indexed` | Update `document_role` on the chunk rows and points in place, with no re-embed, then record a `c_i6_intent`. On completion write **`DocumentIndexed` again with the new `role_version`**, which is what Tender waits for: Tender keeps `role_reindex_pending` true until a `DocumentIndexed` echoes the new number (Tender LLD 9659, 9678; HLD §6.6 "a terminal event on completion"). Tender's move table has no Indexed-to-Indexed row, so Tender may drop the echo (Tender LLD 9681); Tender is asked to allow a no-state-change echo that raises `role_reindexed_version`, or to accept a new event type (OQ-6). If the update cannot be applied, the `reindex_request` is marked `failed` and the alert fires, so a correction never fails silently (HLD line 1120) |
| `received`, `parsing` | Stored in `pending_role`. The store applies the stored role after steps 9 to 11 (the J5 pass reaches it too): `DocumentIndexed` first carries the `role_version` used at Enrich, then the role is applied in place and the echo carries the newer number. Two events, not one |
| `quarantined` | Stored; applied at the next explicit retry. A role correction never retries a quarantined version (ST-6) |
| `superseded`, `purged` | Stored and ignored. A superseded version that revives takes the stored role |

A role a person set is never overridden by a later content proposal or by a re-parse (HLD line 1118). A role change can change which parsing policy applies (Tender HLD §9.2, line 3593); an in-place update keeps the chunks cut under the old role's policy. This is a deliberate departure from "re-indexes" (Tender LLD 8503), taken because a re-chunk of a live version is not available (§10.1). A profile whose parsing policy depends on role and changes cut points on correction makes the correction wait for the next campaign (OQ-19).

### 10.3 Promotion to a restricted corpus (*out of launch*, decision D-7; kept as the later design)

**Out of launch (Lead's answer L7, decision D-7), unless R&G confirms in writing that C-I7, C-I8 and C-I10 are needed at launch.** Until then a tender restricted after documents exist stays in shared placement, where R&G's authorization switch still applies, and Ingestion builds none of I-6 to I-8, `promotion_copy` or the `c_i7`/`c_i10` handlers. The design below is kept so it can be built later.

Tender restricts a tender after documents may exist (Tender LLD 5165; the flag is set once and never cleared, Tender HLD 1007). R&G switches authorization at the `TenderRestricted` event and inserts a target collection row (R&G LLD 3097), then calls **C-I7** on Ingestion. A tender restricted before its first document needs no promotion: C-I1 creates the row restricted (R&G LLD 3013).

```mermaid
sequenceDiagram
    participant RG as R&G
    participant IS as Ingestion
    participant Q as Qdrant
    RG->>IS: C-I7 copy (migration_id, source, target, target generation)
    IS-->>RG: 202 accepted
    loop copy pass
        IS->>Q: scroll source points (tenant, tender, source, shard, active generation)
        IS->>Q: upsert into the target physical collection with the target shard
    end
    IS->>IS: catch-up passes for versions committed or changed meanwhile
    IS->>RG: C-I8 result complete (migration_id, points_copied)
    RG-->>IS: 200 status active (cutover done) or 409
    RG->>IS: C-I10 delete source points
    IS->>Q: delete per generation, verify count zero
```

`promotion_job` states: `accepted`, `copying`, `catching_up`, `reported`, `cutover`, `source_deleting`, `source_deleted`, `failed`, `abandoned`.

1. **Accept.** I-6 writes the job row and returns `202`. It is idempotent on `migration_id` and on `(source, target)`.
2. **Copy pass.** Scroll the source's points of the tender at the collection's **active generation only** (a retired generation could otherwise map to the same target id and overwrite the active one) with their vectors; write each to the target physical collection with the target shard key, `collection_id` and `index_generation`; no re-embed. Insert the matching chunk rows for the target. Idempotent by point id; a row or point already present is skipped.
3. **Catch-up passes.** Until cutover C-I1 returns the source, so versions committed during the copy land there. Repeat the copy for any version whose source and target counts differ. The pass also **re-syncs `is_current` and role** from the source to the target for versions already copied, so a hide, restore, role change or supersession made on the source after the copy is not lost; a purge cancels the job (§8.3).
4. **Report.** C-I8, path `POST /api/v1/internal/collections/{target}/migration-result`, body `{ "migration_id": "…", "result": "complete", "points_copied": n }` or `{ "migration_id": "…", "result": "failed", "reason": "…" }` (reason 1 to 256 characters) (R&G swagger `MigrationResultRequest`; R&G LLD 3053). Answers: `200` with `status: active` means **R&G cut over inside the call**, and this is the signal that follows; `200` with `status: migration_failed` records a failed report. `409 MIGRATION_INCOMPLETE`: run another catch-up and report again. `409 MIGRATION_MISMATCH`: the `migration_id` is not the attempt R&G recorded, for example after an operator retry; abandon the job (a retry cannot help). `404`, `400`: a defect; mark the job `failed` and alert. `503`, timeout: retry.
5. **Cutover signal.** On `200 active` the job moves every version's `collection_id` to the target and keeps the old one in `promoted_from_collection_id`, in one transaction. This is the only legal change of `collection_id` (§4.3.1). A store that resolved the source before cutover fails its commit (§7.7 step 8 asserts `collection_id`) and restarts from resolve; it is not quarantined.
6. **Source delete (C-I10).** I-7 always accepts. The job runs a late catch-up, then **compares per-version row counts and point counts between source and target** for every non-purged version; a version partly copied does not pass. Only when every version matches does it delete the source tender's points per generation by filter with the shard key, verify zero, and then delete the source chunk rows. A job that cannot pass the comparison stays `catching_up` and alerts; it never deletes a source that holds data the target lacks. This closes the write fence R&G leaves open (R&G LLD 6828): a point written between R&G's count and cutover is copied before the source is deleted. R&G documents no retry or timeout for C-I10 (its timeout table has no C-I10 row: R&G LLD 5393 shows only C-I7); the job retries itself.
7. **Timeouts.** R&G times out the accept at 5 s with 3 retries and no breaker; a copy Ingestion never accepts leaves the target `provisioning` and the tender serving from the source (R&G LLD 5393). R&G also sets `PROMOTION_TIMEOUT_SECONDS` to 86,400 by default, configurable (R&G LLD 5712): a copy that has not reported after a day is marked `migration_failed`. Ingestion's own deadline, `promotion.report_deadline_s`, is set below it (*design default* 64,800; the copy speed is *to be measured*); I-6 passes the deadline to the workflow as an input (workers LLD, `deadline`).
8. **New attempt.** After `failed` or `abandoned`, R&G mints a new `migration_id`; I-6 starts a new job for the same pair. A job still open refuses it with `409 MIGRATION_CONFLICT`.

R&G's own register records the write fence, the copy timeout and the `collection_id` rule as open in Ingestion's design, and says its OQ-41 reopens if promotion moves to launch (R&G LLD 6003, 6828); D-7 is that move, so R&G reviews its text and its stalled-promotion sweep with this section (OQ-15). If the Lead places promotion after launch, restricted tenders stay in shared placement until then and Tender must be told (REG §7).

---

## 11. Event Architecture

### 11.1 Topology and naming

Producers write through the transactional outbox; a relay publishes to SNS. Queue names follow `<topic>-<consumer>-q` with a dead-letter queue `<queue>-dlq` (HLD line 374; HLD §12.4 for the dead-letter rule). Event names are PascalCase. A **topic** has a dotted logical name in the HLD (`iam.membership.events`) and a hyphenated AWS name in IAM's file (`iam-membership-events`, IAM `api/asyncapi.yaml` line 612); this document uses the dotted form for logical names.

| Direction | Queue or topic | Source or consumers | Name status |
|---|---|---|---|
| In | `tender-llm-ingestion-q` on topic `tender.events` | Tender | Tender HLD TND-D121 and Tender LLD line 8475. The LLM HLD changed to `tender-llm-ingestion-q` in v0.36 (lines 2191, 2275): **done** (D1 in REG §8) |
| In | Ingestion's tenant-purge queue on `iam.membership.events` | IAM | **Open.** The HLD says "name not chosen"; IAM's registry says "name TBD (OI-82)". IAM's own convention would give `membership-ingestion-q`. Platform provisions (OQ-2) |
| Out | topic `llm.document.events` | `llm-document-tender-q` (Tender, consumer key `llm_document`) and `llm-document-rag-q` (R&G); the HLD also lists Audit as a consumer of every Ingestion event, with the Audit queue "branch unmerged" (HLD §12) | Named by the consumers' own documents (Tender LLD 8626; R&G LLD 4411). The Audit queue is open (OQ-2). R&G's subscription filter on `llm-document-rag-q` is **not verified**: R&G's source, chart and `asyncapi.yaml` hold none; **agreed with R&G:** `EventType` in `DocumentPurged` and `DocumentVisibilityChanged`; R&G's consumer ignores any other type without dead-lettering (`consumers.py` lines 123 to 130); its handlers for both are built (rev 2.199, local branch, not merged); R&G adds the filter to `asyncapi.yaml` and its chart notes when it merges; Platform provisions it, not done |

Ingestion consumes nothing else. It does not consume `DomainProfilePublished`: it pins a profile version per operation (§7.5), so a republished profile never changes a running operation, and a profile-driven re-index is a later campaign (§10.1).

The SNS subscription filter of each queue is on the `EventType` attribute and lists exactly the types the queue handles (Tender LLD 9002, same pattern). A queue that accepts a type it never reads dead-letters it, so every type below is consumed.

### 11.2 The envelope

Events use the platform `Envelope[T]` from `eventcommon`.

| Field | Wire key | Set by | Value here |
|---|---|---|---|
| Event id | `id` | `eventcommon` | UUID v7; the idempotency key for every consumer |
| Type | `type` | publisher | PascalCase, exactly as in §11.3 |
| Source | `source` | publisher | `llm-ingestion` (OQ-50) |
| Subject | `subject` | publisher | `document_version_id` |
| Time | `time` | `eventcommon` | publish time |
| Tenant | `tenant_id` | publisher | from the row, never from a payload |
| Trace, correlation | `trace_id`, `correlation_id` | request context | propagated from the consumed event |
| Schema version | `specversion` (`1`), `dataschema` | `eventcommon` | the registry schema-version id rides `dataschema` |
| Ordering key | outbox ordering key | publisher | `document_version_id`, so one version's events publish in order (OQ-26) |
| Actor | `actor` | publisher | the system actor `llm-ingestion` (OQ-50); payloads carry ids, never names or emails |

Payloads are JSON and framed with the Glue schema-registry header by an encoder (the `Codec` protocol of `eventcommon`) that this repository supplies, as the shared library leaves the encoder to each service (HLD D-37, line 2815; Tender LLD 7999 to 8003 expects the decode codec). One registry per topic (`llm-document-events`) and one schema per type, named as the wire `type`. An event never carries document text, a file name, a key or a vector (INT-8). **As built (A1.8):** `eventcommon` ships the framing (`GlueCodec`, `new_glue_codec`: `[0x03][0x00][16-byte schema version][JSON]`) and the registry lookup is this repository's (`infrastructure/storage/glue.py`, `glue:GetSchemaByDefinition`); with `GLUE_REGISTRY_NAME` set, the relay fails at start-up naming a published type that is not registered or not `AVAILABLE`, and without it publishes plain JSON. Schemas are registered by the platform pipeline, never here. Checked on floci, which emulates the Glue registry calls (create and look up by definition): that proves the call shape and the framing, not that AWS Glue answers the same.

### 11.3 Published events

All are written by the outbox in the transaction of the state change (INT-1), except two. `DocumentPurged` (S-08): the state flips first as the fence and the event is written in the ledger-completion transaction (§8.2). `DocumentIndexed`: it is written in its own transaction at step 11 of the store (§7.7), after the state change. The **payload fields below are proposed**: Tender's LLD names these events and the fields it reads but gives no payload table (REG §1.2), and R&G's contract gives only `DocumentPurged`. They become fact when Tender and R&G confirm (OQ-26).

| Event | Payload | When | Read by |
|---|---|---|---|
| `DocumentReceived` | `tenant_id`, `tender_id?`, `document_id`, `document_version_id`, `version_number`, `collection_id` | P-1: the transaction that stores the placement once, after C-I1 answered (§7.2). A tenant-level version is stored with the tenant collection's placement like any other and sends `DocumentReceived` then (§7.2). The HLD says "version record created" (HLD line 2147); this is later, because Tender stores `collection_id` from it (§1.2) | Tender: stores `collection_id` on the tender once (Tender LLD 9677) |
| `DocumentIndexed` | `tenant_id`, `tender_id?`, `document_id`, `document_version_id`, `collection_id`, `role_version`, `chunk_count` | step 11 of the store (§7.7), once per version id including a duplicate, after S-04; **again** after an in-place role correction, with the new `role_version` (§10.2) | Tender: moves to Indexed, echoes `role_version` (Tender LLD 9678) |
| `DocumentQuarantined` | `tenant_id`, `tender_id?`, `document_id`, `document_version_id`, `reason`, `stage?`, `failure_count` | S-03, S-05 | Tender: stores reason, stage and count; the count never decreases (Tender LLD 9679) |
| `DocumentSuperseded` | `tenant_id`, `tender_id?`, `document_id`, `document_version_id`, `successor_version_id` | S-07, per version, in the transaction that moves it | Tender records and ignores it (Tender LLD 8993) |
| `DocumentVisibilityChanged` | `tenant_id`, `tender_id?`, `collection_id`, `index_generation?`, `document_id`, `document_version_id`, `document_version?`, `is_current`, `reason` (`hidden`, `shown`, `superseded`, `revived`, `role_corrected`), `role_version?`, `changed_at` | the visibility step's commit (§6.4), one per version whose visibility changed (a supersession emits two), and after an in-place role correction; at least once and unordered, so a consumer's epoch bump is idempotent per envelope id | R&G: bumps its own purge epoch, replacing the C-I6 call once its consumer ships (OQ-43); `llm-document-rag-q` filter lists it |
| `DocumentPurged` | `tenant_id`, `tender_id?`, `document_id`, `document_version` (integer), `collection_id`, `document_version_id` | S-08, after the erase is verified; **one per collection the version was in** (§8.2); **none for a version that never had a collection** | R&G reads `document_id`, `document_version`, `collection_id` (R&G `api/asyncapi.yaml` lines 760 to 785; R&G LLD 4423). Tender maps by `document_version_id` and records it |

`DocumentPurged` carries **every** key set, because two consumers read different keys (REG D6). R&G's text says it also reads `event_id` for deduplication (R&G LLD 4423) but its built schema has no such payload field, so the deduplication key is the **envelope `id`**, and no `event_id` is put in the payload (OQ-26). Which id `document_id` means to R&G is open with Tender: this document uses Tender's `document_id` (OQ-26). A purge event for a version that never got a collection cannot be sent on the shared topic: R&G's schema requires `collection_id` and a schema violation dead-letters straight to the queue. Tender's own purge event is already its record.

`DocumentClassificationProposed` is **not published**. The HLD describes a classification capability that is a response and not an event: "given a parsed document, propose a role from the content, with a confidence, against the Domain Profile's taxonomy ... returned as a response and stored nowhere" (HLD §6.6, line 1102). R&G builds it as its route R-6, `POST /api/v1/classification/propose`, which is stateless and writes and publishes nothing (R&G LLD 2245, 3585 to 3591, MD-21). Tender's LLD instead lists `DocumentClassificationProposed` among the events it consumes from Ingestion (Tender LLD 8627), and Tender's HLD says that where the claim is unknown Ingestion "parses on the format and returns a proposal for the owner to reconcile" (Tender HLD lines 3707 to 3710). So Tender's event expectation matches neither this subsystem's HLD nor R&G's route. The capability exists on R&G's side; Tender either calls R-6 or drops the event from its list (OQ-27, decision D-11).

### 11.4 Consumed events

All Tender events arrive on `tender-llm-ingestion-q`. Each is deduplicated on `(event_id, consumer)` in the transaction of its effect (for an erase, the effect is starting the erase workflow, §8.2), and a message that can never succeed is logged with ids and acknowledged.

| Type | Fields read | Effect |
|---|---|---|
| `TenderDocumentVersionReceived` | §7.1.2 | S-01, start the workflow (§7.1) |
| `TenderDocumentClassified` | `document_version_id`, `document_role`, `role_version`, `role_source` | Apply by `role_version` (§10.2) |
| `TenderDocumentRoleCorrected` | `document_version_id`, `document_role`, `role_version` | Same |
| `TenderDocumentDeleted` | `document_version_id`, `deleted_reason` | Tombstone, visibility step (§6.5) |
| `TenderDocumentRestored` | `document_version_id` | Tombstone, visibility step |
| `TenderDocumentPurged` | `document_version_id`, `document_id`, `version_number`, `tender_id?` | Erase one version (§8.2) |
| `TenderRestricted` | `tender_id`, `chain_seq` | Recorded and acknowledged. R&G consumes the same event, switches authorization and drives the copy by calling C-I7 (R&G LLD 3097), so Ingestion acts on the call and not on the event, to keep one writer of placement. Tender's text says "Ingestion and Retrieval move the Tender to its own corpus" (Tender LLD 8158); confirm this reading (OQ-28) |
| `TenderPurged` | `tender_id` | Erase the whole tender (§8.3) |
| `TenantMembershipsPurged` | `tenant_id`, `actor_id?` | Tenant purge (§8.4) |

A delete, restore, purge or role event that arrives before its version is written to `version_tombstone` or `pending_role` first (§4.3.3).

### 11.5 Delivery, ordering, idempotency

- At-least-once delivery, no order, duplicates possible. Consumers are idempotent on `event_id` (HLD §12.4). The dedup is `eventcommon.inbox.Store.process` (DEP-9): the claim, the work and the commit are one transaction, so a crash between them leaves no claim and the redelivery runs the work. A duplicate is counted in `platform_duplicate_messages_total`, which records nothing until `eventcommon`'s metrics are initialised with the consumer loop (A1.1, not built).
- A message dead-letters when its fourth receive begins; the queue's redrive count of five is the backstop; a decode error or schema violation goes straight to the dead-letter queue with a `DLQReason`. A dead-lettered message is not recorded in `processed_events`, so a redrive after a repair is handled once (Tender LLD 9043 to 9045, same rule). Because the row is written first, a redelivery is safe, so the receive count of the intake queue is sized from an outage budget (how long Postgres or Temporal may be down before messages dead-letter; OQ-2) and not from Tender's figure; an infrastructure dead-letter is never a reason to change a version (§13.4 J3). `processed_events` rows are kept 8 days (Tender LLD 8629, same figure); how long a dead-letter queue holds a message is **open**, because SQS counts it from the original enqueue time, so the redrive window is shorter than a fresh message's (OQ-2). Position taken: the dead-letter queues of the erase and purge subscriptions are set to the platform maximum retention, and AL-5 pages at half of it, so a purge message cannot expire unseen.
- Acknowledge only after the workflow start (or the tombstone write) commits.
- **The relay (A1.8, floci):** `eventcommon.outbox.Runner` over the SNS publisher, behind `ValidatingPublisher`, which validates every payload against `schemas/events/<type>.json` before it publishes; an invalid one is never sent (the outbox counts the attempts and dead-letters it into `outbox_dead_letters`). `outbox_events` is `eventcommon`'s table and has no row security (it holds ids and codes only), so one relay reads across tenants on the service role's pool; this is not a cross-tenant read of tenant data. The image carries `schemas/`.
- The platform gives no order: events for one version are applied by `(event_time, event_id)` and the state table refuses an illegal move (ST-3).
- Visibility timeout exceeds the longest handler path (a handler writes and starts a workflow). The product of receives and (visibility plus handler time) must exceed the longest outage the service has to ride out; the figure is *to be measured* and stated with the HLD's numbers when the queue is provisioned (OQ-2).
- **Erase events are never drained automatically by J3** and page at once when dead-lettered (§13.4).

### 11.6 Schema governance

Ingestion follows R&G's event governance (R&G LLD 4482 to 4498, verified in the file). R&G itself departs from `EVENT_SCHEMA_GOVERNANCE.md` on the type-name form (PascalCase with a `V<N>` suffix, R&G LLD 4492, 4498), and Ingestion takes R&G's form. **`api/asyncapi.yaml` is the source of truth**; the JSON Schema in `schemas/events/` is derived from it and is never hand-authored. Both are checked in with the change that first publishes the type; the first drafts (marked draft v0, accepted by no peer) are `api/asyncapi.yaml` and `schemas/events/` in this repository; the draft script writes the schema files from the AsyncAPI components, so the AsyncAPI stays the source, and the HTTP draft is `docs/swagger/openapi.yaml`. Every payload schema declares `additionalProperties: true` (`schemagov` rejects `false`), so a consumer ignores fields it does not know. The registry mode is `BACKWARD`. An additive, backward-compatible change stays within its type. A breaking change mints a new type with a `V<N>` suffix (for example `DocumentIndexedV2`); the old type is marked deprecated with a retirement date and both publish until it retires. A new type needs a subscription-filter change on every consuming queue, so the change is announced to Tender and R&G first. `schemagov` (`platform-schemagov`, read at commit efa924c) runs eight passes in CI: structure, JSON Schema Draft-07, enum drift, lifecycle, open schema, consumer strictness (Go sources only, so not applicable here), coverage and AsyncAPI structure. What that asks of us: the schema files are Draft-07; every message in `components.messages` carries `x-lifecycle.status`; every message has a matching schema file named in snake case after the message (`document_indexed.json`; the consumed Tender and IAM messages included, as our reading of them). R&G's pattern is followed: the schema files are generated from our own contract source and `schema-gov validate` checks them; `schema-gov extract` is not used, because its source forces `additionalProperties: false`, which the open-schema pass forbids. A breaking change is shipped as a new message with `deprecated-by` and `retire-after`, as in schemagov's own guide. **Validated:** the image `ghcr.io/bcbp-solutions-fzc-llc/platform-schemagov:0.4` (linux/amd64, run as R&G's `make schema-validate` does) passed all eight passes on `api/asyncapi.yaml` and the 15 files of `schemas/events/`; Pass 3 (enum drift) skipped for want of a base spec. The first run failed Pass 7 because the file names were Pascal case; they were renamed. Peers have not read the files. Consumed payloads are validated against the consumed schemas embedded in the service.

### 11.7 Invariants

| # | Invariant |
|---|---|
| EVT-1 | A state change and the outbox row of the event it emits are written in one transaction. No event without its state change, and no emitting transition without its event. S-08 is the stated exception (§8.2), and `DocumentIndexed` is written in its own transaction at step 11 (§7.7, INT-1) |
| EVT-2 | An event is written only when the compare-and-set changed a row |
| EVT-3 | Every consumed event is deduplicated on `(event_id, consumer)` in the transaction of its effect |
| EVT-4 | Every event Ingestion sends to Tender echoes Tender's `document_version_id` |
| EVT-5 | `DocumentPurged` is sent only after the erase is verified twice (INT-7), carries every key set, and is sent once per collection the version was in |
| EVT-6 | No event carries content, a file name, a key or a vector |
| EVT-7 | A message that can never succeed is logged with ids and acknowledged; one that cannot be read is dead-lettered; an erase event is never silently drained |

---

## 12. Key Flows

### 12.1 Handover to searchable

See §1.3 for the sequence and §7.7 for the write order. A first version shows after commit and activates its collection (§7.7 step 10). A revision follows §6.4.

### 12.2 Quarantine and retry

```mermaid
sequenceDiagram
    participant W as Workflow
    participant DB as Postgres
    participant T as Tender
    W->>DB: partial data removed, then CAS parsing to quarantined + quarantine row + outbox
    DB-->>T: DocumentQuarantined (reason, stage, failure_count)
    T->>W: POST /internal/reindex/{id} (a person asked)
    W->>DB: CAS quarantined to parsing, reindex_request pending
    W->>W: ingest_version tail from parse
```

### 12.3 Document purge propagation

```mermaid
sequenceDiagram
    participant T as Tender
    participant I as Ingestion
    participant R as R&G
    T->>T: delete source object (after the last sharing row)
    T->>I: TenderDocumentPurged
    I->>I: tombstone, ledger intent in S3, start erase workflow, acknowledge
    I->>I: cancel, fence, hide, erase points, rows, objects, verify twice
    I->>R: DocumentPurged per collection (llm-document-rag-q)
    R->>R: bump purge epoch, mark affected sets
    I->>T: DocumentPurged (llm-document-tender-q)
```

### 12.4 Restricted-tender promotion

See §10.3. R&G owns the order of authorization and placement; Ingestion owns the copy and the source delete.

### 12.5 Tenant purge

```mermaid
sequenceDiagram
    participant IAM
    participant I as Ingestion
    participant R as R&G
    IAM->>I: TenantMembershipsPurged
    I->>I: registry purging, ledger intent in S3, wait the soak (3 days) and the IAM check (§8.4), cancel workflows and wait for open erases
    I->>I: erase points per collection and generation, rows, objects; quiescence loop; verify
    IAM->>R: same event (its own queue)
    R->>R: collections to purging, rows deleted after the soak
    Note over I,R: C-I2 answers until the soak ends; then 404, so placement is in the ledger
```

---

## 13. Concurrency, Consistency and Failure Handling

### 13.1 Concurrency control

State changes are compare-and-set on `state` (TRG-2); a zero-row result re-reads, and if the version is already at the target the call succeeds as a no-op. Editable tables carry `record_version` and a trigger. Two locks serialise the rest:

| Lock | Scope | Covers |
|---|---|---|
| Document lock | `pg_advisory_xact_lock` on `(tenant, tender or sentinel, document_id)` | the visibility step, S-04 commit, S-07, S-09, supersession, purge of a version (§6.4) |
| Version row | `SELECT ... FOR UPDATE` or `FOR SHARE` on `document_version` | the fence of §7.7 step 4 and §8.2 step 2; role events (§10.2) |

Advisory locks are **transaction** locks inside explicit transactions, never session locks, which PgBouncer in transaction mode would release or reuse unpredictably (RLS-1). The one workflow per version (ST-4) serialises a version's own stages. Sweeps skip a version whose workflow is running, and detect a hung workflow by the workflow bound (§13.4), not by absence.

### 13.2 Idempotency

| Operation | Key | Repeat does |
|---|---|---|
| Consume an event | `(event_id, consumer)` in `processed_events` | Nothing; acknowledge |
| S-01 | `document_version_id` | Redelivery rules (§7.1.3) |
| Start a workflow | workflow id | "Already started" is success |
| Chunk upsert | primary key, `ON CONFLICT` | Overwrites the same row |
| Point upsert | deterministic point id | Overwrites the same point |
| Commit `parsing` to `indexed` | `WHERE state = 'parsing'` | Changes nothing, emits nothing |
| Visibility step | recompute from the tombstones and states | Reaches the same result |
| Erase | each step deletes by id or filter | Deleting nothing is success; verify decides |
| C-I4 | repeat for an already-active generation | `200`, no change |
| C-I6 | atomic increment | Harmless extra bump; the intent row is marked done |
| C-I7 accept | `migration_id` and `(source, target)` | Same body, no second copy |
| C-I10 | filter on tender and source collection | Deletes what remains |

### 13.3 Timeouts, retries, breakers

Every outbound call has a timeout and a stated retry. The values are *design defaults* set in §16; none is measured. **No per-call circuit breaker.** A failure that is a hold is controlled by four things: (1) **full jitter** on every backoff, so held workflows do not retry together after a recovery; (2) a **dependency pause**: when one dependency (Qdrant, Gateway, key service, R&G) fails across several workflows, a shared flag in Valkey tells new attempts to wait rather than call, and one probe call per interval clears it; (3) a **global hold budget** per dependency (`hold.dependency_budget`, *to be measured*) that caps how many workflows may be in a hold at once on it before new work waits at intake; (4) the per-tenant budget and the liveness bound. **Activity retry policy** (WK-2) for every work activity: at most 3 attempts inside the activity with exponential backoff and jitter from 1 s to 30 s; the hold timer, not the activity, covers longer outages. An activity that returns `Hold` is non-retryable inside Temporal.

| Call | Timeout | Retry | On failure |
|---|---|---|---|
| R&G C-I1, C-I2 | 5 s | 3, exponential backoff | `409 FROZEN` and `5xx`: hold. See §7.2 |
| Control-queue state writes (`admit_version`, `version_state`, `record_hold`, `release_hold`, `quarantine_version`, `supersede_after_cancel`, `erase_should_proceed`, `list_open_work`; ID-35, decided by the owner, 10 December 2026) | 30 s (300 s for `quarantine_version` and `supersede_after_cancel`) | 5, 1 s doubling, cap 10 s, full jitter | A hold after the attempts. A state write must survive a short database blip; work activities keep 3 attempts and a 30 s cap |
| R&G C-I4 | 10 s (R&G's lock wait is 5 s, R&G LLD 3044) | 3; on `409 OPTIMISTIC_LOCK_CONFLICT` re-read C-I2 | Retry until `200`; alert after the bound |
| R&G C-I6 | 5 s | until acknowledged, through `c_i6_intent` | A failure never undoes a flip; alert after the bound |
| R&G C-I8 | 5 s | 3 on `503`; classified per §10.3 | Not retried on `409 MIGRATION_MISMATCH`, `404`, `400` |
| Gateway `embed` | the route's 120 s | per EM-6 | Hold or quarantine per EM-6 |
| Gateway OCR | per call, *to be measured* | per §7.3 | Hold; never escalate on a timeout under load |
| Key service (unwrap) | 5 s | 3 | Hold |
| S3 read or write | 30 s per part | 3 | Hold on `5xx` or throttle; quarantine on `403` or `404` |
| Qdrant upsert, delete, count | 30 s | 3 | Hold with alert |
| Domain Profile read | 500 ms, one retry (Tender's figure for the same route, Tender LLD 13124) | one | Hold |

### 13.4 Reconciliation and sweeps

Sweeps are scheduled Jobs with `concurrencyPolicy: Forbid`, bounded batches, each statement in an explicit transaction. A sweep changes state **only** through the same compare-and-set as the pipeline and never starts a retry. Tenants are listed from `tenant_registry` (§4.3.3) and each is handled under that tenant's setting (RLS-1); no role bypasses row security (ID-12).

| Sweep | What it does |
|---|---|
| J1 stuck versions (**built, engine 0.4.0**; cancel through the starter, then `quarantine_version`: `parse_timeout` / `workflow_timeout` past the bound, `hold_timeout` past the liveness bound, exempt holds counted as alerts) | Quarantines a `received` or `parsing` version past the **workflow bound** (`workflow.bound_s`), after cancel and acknowledgement, with partial data removed first. **The two bounds do not overlap:** `workflow.bound_s` counts active time only, that is time since receipt minus time spent in a recorded hold or an admission wait (`held_since` to release, summed in `hold_seconds`); a dependency hold has its own limit. Reads `hold_reason`: a hold past `hold.liveness_bound_s` is quarantined `hold_timeout`, except holds on `409 COLLECTION_FROZEN` (and on `tenant_collection_unresolved`, no longer raised), which alert instead (ST-2). Detects a workflow that is running but hung by the workflow bound |
| J2 orphaned start (**built**; `received` versions older than `SWEEP_J2_INTERVAL_S`, the attempt from the request count) | Starts the workflow for a `received` version that has none, within `sweep.j2.interval_s` of the consumer's commit |
| J3 dead-letter drain (**built**; the six cases below, tested on floci's real redrive) | Works **by event type**. **A dead-letter never changes the state of a version whose row exists.** A handover reaches the dead-letter queue either because of an infrastructure failure (the receive count ran out while Postgres or Temporal was down; the message has no `DLQReason`) or because it is a poison message (decode error, schema violation, intake contract violation; it carries a `DLQReason`). For an infrastructure dead-letter the row was written first (§7.1.1), so the drain redrives the message and, for a `received` row with no workflow, leaves the start to J2; it quarantines nothing. For a poison message with a `received` row and no open workflow, it quarantines `dlq_drained`; for a poison message with no row there is nothing to quarantine, so it alerts and stays for the runbook. A `parsing` version, or any version with an open workflow, is never touched by a dead-letter. A role, delete or restore event for an `indexed` version is redriven to the source queue or alerted; the state is not touched, since ST-3 refuses the move. An **erase event** (document, tender or tenant purge) is never drained: it pages at once and an operator redrives it after the cause is fixed. An unroutable message stays; a runbook redrives it after an outage or retires it by hand with a log entry. The age alert has a documented default. A message is deleted only after its transaction commits |
| J4 request hygiene (**built, reindex half**; the bound is `workflow.bound_s`, the same figure the workers use for a run) | **Half kept at launch (decided, owner and R&G coordinator, 10 December):** closes `reindex_request` rows stuck `running` past a bound, because the workers rely on it (workers LLD §6.2, §8.4). **The `promotion_job` half waits with promotion (D-7).** |
| J5 visibility, activation, intents (**built except the intent retry**: it finishes the visibility step, a C-I4 activation and the `DocumentIndexed` write through `StoreStage.resume`; **retrying `c_i6_intent` rows is not built**: there is no C-I6 client, R&G's consumer replaces it, OQ-43) | Finishes the visibility step for an `indexed`, hidden, non-deleted winner; writes `DocumentIndexed` for an `indexed` version whose `indexed_notified_at` is null once the step and any activation are done; retries C-I4 for a collection still `provisioning` with a visible version; retries every open `c_i6_intent` |
| J6 store reconcile (**built, report only**; Qdrant is read between two reads of the rows; reports orphan and missing points, empty `tsv`, content of a purged or quarantined version, orphan object prefixes) | **Report-only at launch (Lead, L12; AL-9 depends on it).** Reads Qdrant first, rows second, skips non-terminal versions. Reports an orphan point, a missing point, a row without `tsv`, content for a terminal version, and **orphan objects under `ingestion/`** with no live version. It repairs only by §7.7's cleanup order |
| J7 tombstone expiry | **Deferred at launch (Lead, L12).** Removes `purged` tombstones past their bounded time (never one covered by a tender or tenant ledger marker) |
| J8 ledger replay check (**built, engine 0.4.0**: normally it reads the S3 entries, re-verifies the completed ones and takes up the incomplete ones through the starter so the gate runs; `j8-replay` after a restore runs the deletes from the entry's placement (rebuilt with `read_placement` when the entry has none), rebuilds the database row, leaves a tenant erase to the gate and sends no second `DocumentPurged`; a valid tenant entry the registry disagrees with is counted in `registry_disagrees` and left alone) | **Kept at launch (Lead, L12): it stops a restore bringing erased data back.** After a restore, replays the S3 ledger (§8.6); otherwise samples completed entries and re-verifies zero |

**Pending, found 16 December 2026 (not designed or built):** nothing calls `eventcommon.inbox.Store.prune(retention)`, so `processed_events` grows without bound. Its retention must be at least the queue's message retention and any outbox replay window (the library's own rule), so the number waits for the queue (OQ-2). It belongs with the consumer loop (A1.1).

### 13.5 Failure scenarios

| Scenario | Behaviour |
|---|---|
| Tender sends a trigger for a tenant that is suspended | C-I1 answers `409 FROZEN`; hold, no quarantine, retry on backoff |
| R&G is unreachable | Hold; alert after the bound; the version stays `received` |
| Gateway refuses on quota or residency | Hold (EM-6); alert after a long hold |
| Gateway returns a wrong model version | Quarantine `embed_failure` (`model_version_mismatch`) |
| Qdrant down during store | Hold with alert; the retry overwrites by id |
| Postgres down | The consumer does not acknowledge; the message returns after its visibility timeout |
| Key service down | Hold; never quarantine for an outage |
| Temporal is unavailable | Consumers cannot start workflows: the message is not acknowledged and returns after its visibility timeout, so no handover is lost; J2 starts workflows for `received` versions when Temporal returns. Ingestion and re-index halt and retrieval continues (HLD lines 403, 715). AL-10 shows the queue ageing |
| Valkey is unavailable | Caches are bypassed; correctness never depends on them (HLD line 718) |
| A purge arrives while the workflow runs | Cancel, wait for acknowledgement, fence, erase (§8.2) |
| A late store attempt after a purge | The fence aborts its transaction; a stray point or object is removed by the second verify and J6 |
| A delete arrives before the handover | Tombstone first; the handover still creates the row, hidden (§7.1.3) |
| The successor of a document is deleted | The visibility step revives the predecessor (S-09) |
| An older version is retried after a newer one is `indexed` | S-06 refuses; the commit re-checks under the lock and ends it `superseded` |
| Restore from a backup | Replay the S3 ledger before taking traffic (§8.6) |
| A version's `collection_id` changes at cutover | The store's commit fails and restarts from resolve; nothing is quarantined |
| A purge arrives during a promotion | The promotion workflow is cancelled first; source and target are both erased (§8.3) |
| A frozen tenant has many queued versions | Each backs off with a capped interval; `hold.tenant_retry_budget` bounds simultaneous retries per tenant; the liveness bound does not apply (ST-2) |

### 13.6 Consistency guarantees

| Statement | Guarantee |
|---|---|
| A version is searchable | Only when `is_current` is true on its rows and points, which only the visibility step sets, after the commit; and for a first version only once R&G has activated the collection |
| After an erase workflow completes | No point, chunk row or S3 object remains for the scope; `DocumentPurged` was sent after two verifies. The retained `document_version` shell, tombstone, ledger, outbox and quarantine rows hold ids only |
| After a hide | The version is absent from Ingestion's stores at once and from R&G's cached sets once C-I6 lands (§6.5) |
| Between a revision's two flips | A document may match no search for a bounded window, and R&G reports the gap (§6.4) |
| Qdrant versus Postgres | Postgres `chunk` holds every payload field, so the payload is rebuilt from it; the **vectors** are rebuilt by a re-embed through the Gateway, which costs quota and needs the generation's model version pinned (§17.8) |

---

## 14. Security

### 14.1 Tenant isolation

| Layer | Control |
|---|---|
| Postgres | Row-Level Security on every tenant table with a transaction-local `app.tenant_id` (§4.4); composite foreign keys |
| Qdrant | The compound filter `(tenant_id, tender_id, collection_id, index_generation)` on every search, delete, scroll and count, built only by `corpusscope`; the shard key on every upsert and delete. This is application discipline: Qdrant enforces none of it |
| S3 | Tenant prefix; IAM conditions restrict every role to its prefix; the encryption context carries `tenant_id`. Ingestion's storage role is authorised across tenant contexts, so intake checks that each `object_key` carries the envelope's tenant (§7.1.4 check 1) |
| Valkey | `{tenant_id}:` prefix on every key |
| Events | `tenant_id` from the row, never from a payload |

A tenant in a path or body is never the authority (RLS-5). A missing setting returns zero rows. Start-up asserts the pool mode (RLS-3) and refuses to start if a pool's role is wrong.

### 14.2 The injection boundary

**No prompt is built here, but model-read text is untrusted.** Ingestion sends document text to parsers, to the embedding model and to OCR. None follows instructions in the text. OCR and vision output is text an attacker can choose, and it is indexed and later reaches R&G's generation as evidence. R&G treats retrieved chunks as untrusted (R&G LLD 15.2), which is the defence in depth. Here: text produced by an OCR or vision model is **marked** in the IR (`tier`, per page) and carried to the chunk's `parser_id`; it is cross-checked against the text layer where one exists; and an output that is empty, repeats one token, or is far longer than the page area allows counts as an unreadable page (PC-7). The untrusted input is the **file**: virus scan (if enabled), size limit, parser limits, child processes without network or credentials. If a classifier or any model step that reads document text is added (decision D-11), a boundary must be written before it ships.

### 14.3 Key handling

Tender sends a wrapped data key and its key version on the event (Tender LLD 8472). Every call that reaches the key service leaves one structured audit line `key_unwrap` through `fastapicommon.logging` (tenant, document version, key row id, outcome with its status or cause, correlation id; never the key, the wrapped key or the token); its retention is Platform's log retention. Ingestion asks the key service to unwrap it through the transit engine, by Platform's `platform-encryption` library (22 December 2026), with the library's binding: the key of the `documents` purpose (`TRANSIT_DOCUMENT_KEY_TEMPLATE`, proposed `tender-document-{tenant_id}`, not confirmed) and the context `pe1:<tenant>:document_version:<row>`, where the tenant is the envelope's and the row is the key row id, the last segment of `object_key` (Tender's reply of 15 December 2026, B1), which is `document_version_id` for most versions and the original's id for a duplicate, because a duplicate carries its original's object and wrapped key; never a payload field. It decrypts in memory and discards the plain key (the library's `DataKey`, erased on every path); it is never stored, logged, labelled, traced, put in an exception, a heartbeat or a Temporal payload, and never passed to a child process (DEP-7). The wrapped key is stored in `document_version` (§4.3.1); it is not secret on its own. A rotated key keeps its old versions, and each wrapped key records the version that wrapped it. Destroying a tenant's key stops Ingestion reading the source objects, as Tender intends. Derived data (chunk text, vectors, lexemes, IR, images, OCR cache) is plaintext at application level and is **not** shredded by destroying Tender's key, so Tender's sentence "every copy of every document unreadable at once, including any copy Ingestion holds" is still not true for it; erasure is Ingestion's purge job (§8, OQ-22).

Tender confirms the wrapped key on the event holds and that its HLD statement of no key material is wrong and is being corrected (OQ-8 closed). Tender asks Platform to grant Ingestion's workload **decrypt-only** access to the tenants' document keys. Open: the identity and policy by which Ingestion calls the transit engine, and for which tenants (OQ-9, Platform: no LLM document describes it, and OpenBao was found only as KV with Kubernetes auth); the exact encoding of the unwrap context, the transit key name and the meaning of `data_key_version` (`open-items/tender.md` T18). **Tender's test objects of 15 December 2026 use another binding** (`<tenant>/document_version/<row>` under `tender-erasure-<tenant>`) that the library cannot open and has no option for: whether Tender's real objects use the library's is `open-items/tender.md` T35. The audit line carries tenant, document version and key row ids on purpose (Platform's PE-OQ-11 and PE-OQ-19 require them; ids are allowed in logs, SEC-1).

### 14.4 Other controls

| # | Control |
|---|---|
| SEC-1 | No content in logs, traces, events, workflow histories or metric labels. Content means text, chunks, titles, file names, keys, the trigger payload and raw error text. Identifiers are allowed in logs and never in metric labels |
| SEC-2 | Every route declares its own authentication dependency; a CI check asserts it. Internal routes are trusted for authentication only and stay under row security (R&G LLD AUTH-4) |
| SEC-3 | Each subscribing queue carries an `aws:SourceArn` policy for the topic; id dedup does not stop a forged message (IAM `asyncapi.yaml` lines 712 to 722) |
| SEC-4 | Residency: strict tenants never leave the region for inference; this is enforced at the Gateway. Ingestion forwards `x-tenant-id` and `x-residency-mode`. A capacity refusal is a hold, not a quarantine |
| SEC-5 | Caller identity for R&G's internal routes and for ours is open (OQ-16). R&G says Ingestion's "service principal" (R&G LLD 2301); no document names it |
| SEC-6 | Sweeps bind each tenant in turn and list tenants from `tenant_registry`; no BYPASSRLS role (ID-12) |
| SEC-7 | One audit record per erasure ledger entry and per quarantine, ids only. The Audit Log queue is not verified (OQ-2) |
| SEC-8 | Qdrant credentials are scoped to Ingestion's physical collections; scope and database role names are not written anywhere (OQ-2) |
| SEC-9 | Backups inherit row security on restore (HLD line 2356); the restore drill asserts it |
| SEC-10 | Ingestion's storage role reads across tenants, so no S3 call is made before the key-prefix check of §7.1.4 check 1; the unwrap context is the envelope tenant; the wrapped key is the event's, never the object's metadata copy (Platform's rule R4) |
| SEC-11 | Transport: TLS to every managed service (the database, S3, Valkey, Qdrant, the queues); mTLS between mesh pods (HLD line 2353). At rest: KMS encryption on RDS, S3 and snapshots, with `tenant_id` in the S3 encryption context (HLD line 2352) |
| SEC-12 | Ingress: Ingestion accepts traffic only from Envoy (HLD line 2361); the callers behind it are Tender's and R&G's internal callers. A Helm `NetworkPolicy` enforces it |
| SEC-13 | Egress is limited to: the `llm_corpus` database, S3, Valkey, the Temporal frontend, the Glue schema registry, SNS and SQS, the Model Gateway, **Qdrant, the key service, R&G's internal routes and the Domain Profile Service**. The HLD list (HLD line 2361) names the first six groups and not the last four (deviation 23) |
| SEC-14 | **No credential appears in an image, an environment variable, a log or a repository** (HLD line 2346). The database, Qdrant, queue and S3 credentials come from the secret manager at start or from workload identity. The `*_URL` settings of §16 are addresses and secret references and never carry a password |
| SEC-15 | Internal routes arrive with `x-tenant-id`, `x-user-id`, `x-tenant-roles`, `x-departments`, `x-plan` and `x-feature-flags`, trusted on mTLS grounds (HLD line 2256). Ingestion reads `x-tenant-id` only, derives no identity from a body, and ignores the others |
| SEC-16 | No tenant content is used to train, fine-tune or evaluate any model outside that tenant's boundary (HLD lines 331, 2357). Ingestion sends content only to the Gateway's embed and OCR routes; whether a provider logs it is open (OQ-4); evaluation sets are synthetic or consented (OQ-32) |
| SEC-17 | Ingestion has no operator read role and no administrative route. A cross-tenant operator read or a tenant export uses Platform's audited `admin_readonly` path, which emits `cross_tenant_access` and pages on-call when no ticket is attached (HLD lines 532, 2365). Every erase and every quarantine writes an audit record (SEC-7). Audit of administrative changes to Ingestion's own configuration is the deployment pipeline's (OQ-32) |
| SEC-18 | Every parse runs in the sandbox of §7.3 (no network, no credentials, read-only root, dropped privileges, seccomp, `rlimit`, hard caps). Nothing derived from decrypted bytes is committed before the integrity check passes |

---

## 15. Observability

### 15.1 Service-level indicators

| SLI | Definition | Target | Note |
|---|---|---|---|
| 1a born-digital time | share of born-digital versions of 100 pages or fewer indexed within 240 s of receipt | p95 under 4 min | The sizes that count are open |
| 1b scanned time | the same for scanned versions within 720 s | HLD target under 12 min (HLD line 442) | **Reported only.** Not reachable on the one figure on record (§7.3); not an alert until the target is measured or reset (OQ-5) |
| 2 availability | share of received versions that reach `indexed` or a clean `quarantined` without a hold past its bound | 99.5 percent monthly | The old LLD named three candidate definitions; this is the one chosen (*proposed*) |
| 3 stuck | versions finished late or still open beyond twice their SLO, over versions received | under 0.1 percent | |

Targets are HLD lines 440 to 450. SLI 3 is redefined here for versions; the HLD's is the Worker Pool's (*proposed*). **Every SLO is not yet validated:** each carries a validated or not-yet-validated flag in the runbook, which flips only against a measured baseline (HLD line 454). The 20-minute receipt-to-recommendation SLO (HLD line 443) spans Tender, Ingestion and R&G and is not Ingestion's alone; Ingestion's share is SLI 1.

### 15.2 Metrics

The metrics, each tied to an SLI or an alert (this revision adds `visibility_lock_wait_seconds`, the queue-wait histogram for §17.3, and `indexed_unnotified`, a gauge of `indexed` versions with `indexed_notified_at` null), named by the platform standard (`fastapicommon.metrics`; counters end `_total`, gauges do not). Groups: versions by transition, stage duration, stage outcome, hold count and age, quarantine by reason, embed requests and refusals by code, Qdrant batch duration, verify shortfalls, events published and consumed, dead letters, outbox age, queue message age, erase duration and verify failures, ledger age, sweep last-run time. The full list is generated from the code and checked in (`docs/observability/`). No registry of over a hundred names is kept.

**Tiers (the Enterprise Platform Observability Standard, applied 17 December 2026).** Tier 1, `platform_*`: this service registers none itself. HTTP, gRPC, build and database series come from `fastapicommon` and `pgcommon`; messages received, processed, failed, published and duplicated, the outbox and dead letters come from `eventcommon` when the consumer loop and the relay are built (A1.1, A1.8), so the two names first drafted here, `events_consumed_total` and `events_published_total`, are removed: they mean the same in every domain (rule 7), and nothing had emitted them. Tier 2, `llm_*`: none; the registry has no `llm_*` entry and nothing here is shared with another LLM service under one meaning, so no request is made. Tier 3, `<domain>_<service>_<metric>`: only what is unique to ingestion (`quarantine_total`, `indexed_unnotified` and the stage, parse, embed, verify and erase metrics when their stages exist). The Tier 3 prefix is the emitting process's identity: `llm_ingestion_` in the API, `llm_ingestion_workers_` in the workers process that embeds the engine, because `fastapicommon` refuses a name outside the active identity's prefix. A collector is registered only in the process that emits it. The central labels `domain`, `service` and `environment` are injected by `fastapicommon`, never by this code. The classification, the alert-to-metric map and the CI evidence are in `docs/observability/`; dashboards, alert rules, recording rules, SLO files and HPA references do not exist yet and are not created empty (the cluster is Platform's, A8). R&G's metrics are `llm_retrieval_generation_<metric>`. `fastapicommon` accepts the domain label `llm` from release 0.6.0 (its CHANGELOG), and its current line is 0.9.x, so Ingestion pins `>=0.9.0,<0.10`; without a valid domain `create_platform_app` raises at start-up (R&G's report, not tested here).

### 15.3 Label rules

- **No tenant id, tender id, document id or version id in any metric label.** Per-tenant questions are answered from Temporal visibility or logs.
- Labels come only from small closed lists: `reason`, `stage`, `class`, `slo_class`, `store`, `event_type`, `code`, `hold_reason` (§22.3), **`lane`** and **`media_type`** (the supported types only), because the HLD wants stage duration by lane and parse failure rate by lane and media type (HLD line 2381).
- Content is never a label. File format and size band are not labels beyond what an SLI needs.
- A shared-state gauge has one writer (the sweep, one pod at a time) and an alert if it stops.
- The prohibited labels of the platform registry (`tenant_id`, `user_id`, `email`, `request_id`, `event_id`, `session_id` and equivalents) are refused by `fastapicommon` at registration, and `tests/architecture/test_metrics_standard.py` forbids them in the declared list too. The linter `fastapicommon-metricslint check` and `check --strict` run over a real scrape of the API and of the engine in CI (`make metrics-lint`).

### 15.4 Tracing

Spans use OpenTelemetry with W3C Trace Context across the API, the workflow, the activity and the Gateway, and the services expose a scrape endpoint for Prometheus and Grafana (HLD lines 2403, 2405). The trace id and correlation id propagate from the consumed event through the workflow to every outbound call and to the events sent. A span holds ids and codes, never content. Usage attribution headers on Gateway calls are an assumption of the old design and are open (OQ-4). Logs are structured JSON carrying `trace_id`, `tenant_id`, `user_id` where one exists, `request_id` and `document_version_id` (HLD line 2407); content is never logged.

**Gap (found 16 December 2026, `fastapicommon` 0.9 with `forward_identity=False`):** an outbound call carries `traceparent` and, inside a request, `x-request-id`; the library sends `x-correlation-id` only together with identity, so no client of ours forwards it today. An explicit `x-correlation-id` header on a call survives (tested), so each client can take the envelope's correlation id per call, as it already takes `x-tenant-id`. Not built; the consumer loop (A1.1) is where it belongs.

### 15.5 Alerting

Eleven alerts. Severity and bounds are set at deployment from measurement; none of the old numbers has a source.

| # | Alert | Fires when |
|---|---|---|
| AL-1 | Version stuck | a version is not final after twice its SLO (needs the single-writer gauge) |
| AL-2 | Hold too long | a dependency hold is open past its bound, or a quota or residency refusal is seen (the HLD's residency-denial alert, HLD line 2455; the response to a refusal is open, OQ-4) |
| AL-3 | Flagged quarantine | any quarantine of class `contract`, or `unclassified`, or `collection_slot_unavailable` |
| AL-4 | Infected file | any `virus_scan_failure` with cause `infected` (security) |
| AL-5 | Dead letters | a dead letter exists (low); the oldest is past the age limit (high) |
| AL-6 | Cancel not acknowledged | a cancel before purge, supersede or quarantine gets no acknowledgement in time |
| AL-7 | Visibility or role failing | a visibility step fails over a window; a version is `indexed` with `indexed_notified_at` null past its bound; C-I6 or C-I4 is outstanding past its bound; a role correction fails to apply |
| AL-8 | Erasure unfinished | a document purge older than its bound; a tenant purge past day 5 of 7; a purged tombstone with a live version |
| AL-9 | Stores disagree | reconciliation finds an orphan or missing point or row |
| AL-10 | Queue or outbox too old | the oldest consumer message, or the oldest unsent outbox row, is past its bound (this is also the scale watch) |
| AL-11 | Row-security rejection | any `WITH CHECK` failure, or a query that would return a row outside the bound tenant, which must be impossible; SEV-1 and pages (HLD line 2452). A cross-tenant **Qdrant point** returned under another tenant cannot be seen by Ingestion's own metrics: ISO-9 is its guard, and a runtime detector belongs on R&G's read path |

**Alert defaults** (*design defaults*; each set from measurement at the first integration run, CFG-1). Page means a person is woken; Ticket means next working day. The runbook names are deliverables listed in §15.6.

| # | Window or threshold | Severity | First action | Runbook |
|---|---|---|---|---|
| AL-1 | not final after 2 × the stage SLO | Ticket; Page if more than 10 versions | read `hold_reason` and the stage; open the workflow | RB-1 held-version triage |
| AL-2 | a hold open past 50 % of `hold.liveness_bound_s`; any refusal | Ticket | find the dependency from `hold_reason`; check its health | RB-1 |
| AL-3 | any flagged quarantine | Ticket; Page for `contract` repeated 5 times in 10 min | read the quarantine row; contact the peer owner | RB-2 quarantine triage |
| AL-4 | any infected file | Page (security) | isolate the object; tell Tender and security | RB-2 |
| AL-5 | any dead letter; oldest past 1 h (`dlq.age_alert_s`) | Ticket; Page when an erase event, or past 50 % of queue retention | classify the `DLQReason`; redrive after the cause is fixed | RB-3 dead-letter redrive |
| AL-6 | no cancel acknowledgement in 10 min | Page (the engine's metric is emitted at the first 60 s timeout; the page needs the cumulative wait to pass 10 minutes, ID-35) | read the workflow; heartbeat state | RB-4 stuck cancel |
| AL-7 | visibility step failing 3 times in 10 min; `indexed` with `indexed_notified_at` null past 10 min; C-I4 or C-I6 outstanding past 15 min | Page for the first two | run the visibility step by hand through J5; check Qdrant and R&G | RB-5 visibility and activation |
| AL-8 | a document purge older than 24 h (`erase.document_bound_s`); a tenant purge past day 5 of 7 | Page past day 5; Ticket otherwise | open the erase workflow and the ledger | RB-6 erase redrive |
| AL-9 | any orphan or missing point or row | Ticket; Page if more than 100 | run the repair order of §7.7 | RB-7 store reconcile |
| AL-10 | oldest message or outbox row past 5 min | Ticket; Page past 30 min | check consumers and the relay | RB-3 |
| AL-11 | any | Page, SEV-1 | stop writes for the tenant; escalate to security | RB-8 isolation breach |

### 15.6 Runbooks and operator tooling

Deliverables before launch, written with the first integration run: RB-1 held-version triage, RB-2 quarantine triage and bulk retry by reason, RB-3 dead-letter redrive (and retire by hand with a log entry), RB-4 stuck cancel, RB-5 visibility and activation by hand, RB-6 erase redrive and ledger check, RB-7 store reconcile, RB-8 isolation breach, RB-9 restore and replay (§17.8). Each runbook names who is on call. The on-call owner and rota are open (OQ-32). **Operator surface:** there is no administrative route in the service (SEC-17). The runbooks use the sweeps (run on demand), Temporal's tooling and Platform's audited read path. A **bulk retry by reason** is the one operator action that needs a route; it is proposed as a Tender-facing I-1 variant that takes a list of version ids, with the same checks (OQ-35).

---

## 16. Configuration

Settings are read once at start by `pydantic-settings`. The table names each setting by its key; the environment variable is the key in upper snake case (`hold.liveness_bound_s` is `HOLD_LIVENESS_BOUND_S`). A value with no source is marked *to be measured*; a *design default* is a starting value and not a measurement. **CFG-1: no threshold in this table is a promise; each is set at the first integration run.**

| Key | Default | Notes |
|---|---|---|
| `TENDER_QUEUE_URL` | none | `tender-llm-ingestion-q` (§11.1) |
| `IAM_PURGE_QUEUE_URL` | none | name open (OQ-2) |
| `RG_BASE_URL`, `GATEWAY_BASE_URL`, `DOMAIN_PROFILE_BASE_URL` | none | internal URLs |
| `QDRANT_URL`, `S3_BUCKET`, `LEDGER_BUCKET`, `VALKEY_URL`, `DATABASE_URL`, `MIGRATION_DATABASE_URL` | none | addresses and secret references, never secrets (SEC-14); the migration URL is direct, not PgBouncer; the ledger bucket is Object Lock (§8.6) |
| `LEXICAL_TABLE` (R&G's setting) | `ingestion.chunk` | R&G must point at it (§4.3.2, OQ-15) |
| `PG_BOUNCER_MODE` | `true` | start-up asserts exactly `true` and runs the probe (RLS-3) |
| `TEMPORAL_NAMESPACE` | **required, no default** outside local, dev and test; form `llm-ingestion-<env>` (our proposal; HLD §5.7 names `llm-ingestion`) | HLD §5.7; Worker Pool LLD (its namespace setting is required too); OQ-2 |
| `TEMPORAL_TASK_QUEUE_INGEST`, `TEMPORAL_TASK_QUEUE_ERASE` | `llm-ingestion`, `llm-ingestion-erase`; each has a control queue named `<queue>-control` | ID-31; workers LLD §5.3. The starters in this service use them; the engine's `task_queue_for` function is to be in the engine snapshot (it is **not** in engine 0.2.0, which has six functions) |
| `ENGINE_API_VERSION` | set in code; 0.4.0, 30 functions (§9.2) | §9.2 |
| `SOURCE_BUCKET` | none; unset means `S3_BUCKET` | Tender's bucket for `object_key` (the handover names none). Not required outside local: the workers need none |
| `S3_ENDPOINT_URL`, `AWS_REGION` | none | An S3 emulator's address, **refused unless `APP_ENV` is local, dev or test**; so is every `AWS_ENDPOINT_URL*` variable the SDK reads by itself (the check reads the environment). Credentials are the SDK's default chain, never a setting (SEC-14) |
| `OPENBAO_ADDR` | none; **required outside local** (not by an `erase` worker) | The key service (OpenBao's transit engine). `https://` outside `APP_ENV=local`: the library refuses `http://`. `/ready` probes `GET /v1/sys/health` when set. The library's own variable name; it replaces `KEY_SERVICE_BASE_URL` (22 December 2026) |
| `OPENBAO_CA_FILE`, `OPENBAO_AUTH_ROLE` | none | The CA that signed OpenBao's certificate, and the Kubernetes auth role (a fresh service-account token per login). Optional in `Settings`; the library requires both outside local and refuses to build the client without them. The role and the CA are Platform's to name (`open-items/platform.md` P30) |
| `OPENBAO_TOKEN_FILE` | none | A file holding an OpenBao token: **local only**; the library refuses it unless `APP_ENV=local` (`dev` is not local to it). `make openbao-dev-token` writes a decrypt-only token for the compose stack. Replaces `KEY_SERVICE_TOKEN`, which is gone |
| `TRANSIT_MOUNT`, `TRANSIT_DOCUMENT_KEY_TEMPLATE` | `transit`; `tender-document-{tenant_id}` | The mount and the key template of the `documents` purpose, the library's variable names. The template is Platform's proposal and **not confirmed** (PE-OQ-16); it replaces `KEY_SERVICE_KEY_NAME` (default `tender-erasure-{tenant_id}`), which is gone. The `records` purpose is never configured: Ingestion cannot reach an erasure key |
| `KEY_SERVICE_TIMEOUT_S` | 5 | `key.timeout_s`: one attempt of one call. The library retries a network error, a timeout, a `5xx` and a `429` `call.retries` times (3, a constant in `infrastructure/decrypt.py`) |
| `S3_TIMEOUT_S` | 30 | `s3.part_timeout_s` |
| `TEMPORAL_ADDRESS`, `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH` | none | The starter's cluster frontend and mTLS pair (the workers' own names, workers LLD §15). Not required to build the engine; required to run a consumer or a sweep that starts a workflow |
| `ACTIVITY_DATABASE_URL` | none | The worker role's DSN behind PgBouncer; required to run the queue consumers (§7.1.1) |
| `DOCUMENT_EVENTS_TOPIC_ARN`, `GLUE_REGISTRY_NAME` | none | The relay's topic (no topic, no relay) and the Glue registry (none: plain JSON), §11.2 |
| `TENANT_PURGE_SOAK_DAYS` | 3 | `tenant.purge_soak_days` (§8.4) |
| `HOLD_LIVENESS_BOUND_S`, `CANCEL_ACK_TIMEOUT_S`, `SWEEP_J2_INTERVAL_S` | 86,400; 60; 60 | `hold.liveness_bound_s`, `cancel.ack_timeout_s`, `sweep.j2.interval_s` |
| `LEDGER_LOCK_MODE`, `LEDGER_RETENTION_DAYS` | `COMPLIANCE`, 365 | The Object Lock of each ledger object (Platform's PE-OQ-18 answer); `GOVERNANCE` only for a bucket provisioned that way |
| `WORKER_ROLE` | optional, `ingest` or `erase`, the same variable the Ingestion Workers' own settings read. Unset is the API process, which needs every address of `REQUIRED_OUTSIDE_LOCAL`. Set, outside local, dev and test, the pod is not asked for `TENDER_QUEUE_URL`, `IAM_PURGE_QUEUE_URL` or `MIGRATION_DATABASE_URL` (a worker reads no queue and runs no migration), and an `erase` pod is not asked for `OPENBAO_ADDR` (it may not hold one, Ingestion Workers LLD IWS-12); every other required address stays required for both roles, so a missing one still stops the start. Any other value is refused. Decided 18 December 2026 (the owner took the recommendation) | §9.2 `bootstrap`; Ingestion Workers LLD IWS-12 |
| `IAM_BASE_URL` | optional; the erase worker's setting for IAM's I-17. `bootstrap.build` builds the client from it (5 s timeout); unset, a tenant erase answers `refuse(iam_not_configured)` | ID-38; §9.2 `erase_should_proceed` |
| `rg.timeout_s` | 5 (*design default*) | C-I1, C-I2, C-I6, C-I8 |
| `rg.c_i4.timeout_s` | 10 (*design default*) | R&G's lock wait is 5 s (R&G LLD 3044) |
| `call.retries` | 3 (*design default*) | R&G, key service, S3, Qdrant |
| `key.timeout_s` | 5 (*design default*) | unwrap; `KEY_SERVICE_TIMEOUT_S` |
| `s3.part_timeout_s`, `qdrant.timeout_s` | 30 (*design default*) | |
| `profile.timeout_ms` | 500 | Tender's figure for the same route (Tender LLD 13124) |
| `intake.max_file_mb` | *to be measured* | limit value open (OQ-7) |
| `intake.virus_scan.enabled` | false | the Lead's choice (OQ-7) |
| `parse.timeout_s`, `parse.page_timeout_s`, `parse.ocr_page_timeout_s`, `parse.ocr_timeout_s` | *to be measured* | derived from the OCR measurement |
| `parse.heartbeat_timeout_s` | above one call's timeout | §7.3 |
| `parse.ocr_density_threshold`, `parse.control_char_ratio`, `parse.near_empty_chars`, `parse.max_unreadable_page_ratio` | *design default* | starting values |
| `parse.ocr_dpi`, `parse.ocr_max_pixels` | *to be measured*; **provisional settings `PARSE_OCR_DPI` 150 and `PARSE_OCR_MAX_PIXELS` 2,500,000, measured on nothing** | the old LLD left them as placeholders; `PARSE_OCR_MODEL_VERSION` (no default) is part of the cache key; `OCR_PATH` `/v1/chat/completions`, `OCR_TIMEOUT_S` 310 (R&G's route times out at 300 s), `OCR_ATTEMPTS` 3, `PARSE_OCR_HEARTBEAT_S` 10 |
| `parse.ocr_cache_ttl_days` | 7 (*design default*) | |
| `parse.intermediate_ttl_days` | 180 | HLD line 1842; an S3 lifecycle rule (§4.6) |
| `parse.ir_reuse.enabled` | false | beyond the duplicate copy of §7.1.3 |
| `parse.und_min_chars` | 20 (*design default*) | below this a page's language is `und` |
| `parse.workers`, `parse.child_rss_mb` | *to be measured* | pod size |
| `chunk.max_tokens` | from the embedding profile; 512 assumed | CH-4. Setting `CHUNK_MAX_TOKENS` (unset: the profile's `max_input_tokens`, less the room of its document instruction). `EMBEDDING_PROFILES_FILE`: R&G's own interim catalogue file, read once at start |
| `chunk.min_chars` | 80 | CH-5 |
| `chunk.overlap_sentences` | 1 | CH-6 |
| `chunk.partitions` | *to be measured* | hash partitions of `chunk` by tenant (§4.3.2) |
| `embed.batch_size`, `store.batch_size` | *to be measured* | EM-3, §7.7 |
| `workflow.bound_s` | 14,400 (*design default*) | the bound J1 applies to a `received` or `parsing` version; a large scan may need more |
| `parse.schedule_to_close_s` | **9,000 as a design default, decided by the owner on 17 December 2026** (workers LLD LI-16; the OCR benchmark, OQ-5, replaces it); **`Settings` still defaults to unset: not yet set in code**; must be below `workflow.bound_s` | one budget for every attempt of `parse` (ID-39). The service refuses to start if it is set at or above the bound (`Settings`); unset means no budget yet. `parse.start_to_close_s` 7,200 and `parse.attempts` 3 are the workers LLD's figures, which total 21,600 s |
| `hold.liveness_bound_s` | 86,400 (*design default*) | the limit on a hold (ST-2) |
| `hold.backoff_cap_s` | 3,600 (*design default*) | |
| `hold.tenant_retry_budget` | 50 (*design default*) | simultaneous retries per tenant |
| `tenant.purge_soak_days` | 3 (*design default*) | wait before a tenant purge deletes; inside R&G's soak (§8.4, ID-26) |
| `hold.dependency_budget` | *to be measured* | holds allowed at once on one dependency before new work waits at intake (§13.3) |
| `hold.dependency_probe_s` | 30 (*design default*) | interval of the single probe call while a dependency pause is on (§13.3) |
| `activity.max_attempts`, `activity.backoff_min_s`, `activity.backoff_max_s` | 3, 1, 30 (*design defaults*) | activity retry policy with full jitter (§13.3) |
| `parse.max_pages`, `parse.max_decompressed_bytes`, `parse.max_expansion_ratio`, `parse.max_child_seconds`, `parse.child_memory_bytes` | *to be measured*; **provisional settings `PARSE_MAX_PAGES` 2,000, `PARSE_MAX_DECOMPRESSED_BYTES` 1 GiB, `PARSE_MAX_EXPANSION_RATIO` 100, `PARSE_MAX_CHILD_SECONDS` 3,600, `PARSE_CHILD_MEMORY_BYTES` 4 GiB, `PARSE_MAX_OUTPUT_BYTES` 256 MiB, measured on nothing** | hard caps of the parser sandbox (§7.3, SEC-18, OQ-7) |
| `admit.tenant_parsing_max` | 3 (*design default*) | concurrent `parsing` versions per tenant (§17.3) |
| `admit.tenant_scan_pages_max` | *to be measured* | queued scanned pages per tenant (§17.3) |
| `db.visibility.lock_timeout_s`, `db.visibility.statement_timeout_s`, `db.visibility.idle_in_tx_timeout_s` | 5, 60, 120 (*design defaults*) | timeouts of the visibility step's own pool (§6.4) |
| `cancel.ack_timeout_s` | 60 (*design default*) | ST-4, AL-6 |
| `show.window_bound_s` | *to be measured* | §6.4, OQ-17 |
| `supersede.keep_days` | unset: kept until purge; set six months after launch from measured growth (OQ-30) | OQ-30 |
| `purged_tombstone.keep_days` | *to be set* | OQ-13 |
| `erase.document_bound_s` | 86,400 (*design default*) | AL-8 |
| `erase.tenant_alert_days` | 5 | of R&G's 7-day soak (§8.4) |
| `dlq.age_alert_s` | 3,600 (*design default*) | AL-5 |
| `sweep.j1.interval_s`, `sweep.j3.interval_s` | 300 (*design default*) | §13.4 |
| `sweep.j2.interval_s`, `sweep.j5.interval_s` | 60 (*design default*) | §13.4 |
| `sweep.j6.interval_s`, `sweep.j7.interval_s` | 3,600; 86,400 (*design default*) | §13.4 |
| `promotion.report_deadline_s` | 64,800 (*design default*) | below R&G's 86,400 (R&G LLD 5712); *out of launch*, D-7 |
| `promotion.copy_timeout_s` | *to be measured* | OQ-15; *out of launch*, D-7 |
| `shutdown.grace_s` | *to be measured* | §17.3 |

---

## 17. Deployment and Scaling

### 17.1 Start-up

The process refuses to start if a required setting is missing, if `PG_BOUNCER_MODE` is not `true`, if the tenant-setting probe fails (RLS-3), if a pool's role is wrong, or if the Qdrant client is not built through the adapter. Migrations run as a pre-deploy Job and never on boot. Readiness checks the database, Qdrant, the queue and the key service. A dependency that cannot answer is a specific `503`, never a default. **As built (the API process, `presentation/serve.py`):** a probe runs for every dependency whose address is set, and outside a local environment every required address must be set or start-up refuses, so a missing address never skips a probe. **Queues and Temporal:** a queue whose URL is set is consumed by tasks of this process and probed in `/ready` (`eventcommon`'s `QueueInspector`), as is the Temporal frontend; the process refuses to start a consumer without `TEMPORAL_ADDRESS`, `ACTIVITY_DATABASE_URL` and `QDRANT_URL`. The platform library's `503` body is `{"status":"not_ready"}` and does not name the dependency; the log line `not_ready` does. The consumers and the outbox relay of §17.2 are tasks of the API process's lifespan (`infrastructure/runtime.py`, `relay.py`), built and tested on floci, which stands in for Platform's queue and topic (Built only).

### 17.2 Process roles and pools

One image, one process role: HTTP routes, SQS consumers and the outbox relay. The activities run in the Ingestion workers deployment (§9, WK-1), which has its own image, chart, ServiceAccount and CI (OQ-38). Pools are built only through `pgcommon` with the request tenant provider; the outbox relay and the sweeps use pools that bind a tenant per transaction. The relay is an in-process loop that publishes the outbox to SNS (as R&G's does). PgBouncer fronts every connection and pools are sized per component against its replica ceiling, the workers to activity concurrency (HLD line 2542); the sizes are *to be measured*.

**Kubernetes identities (ID-37; proposed until Platform confirms).** Admission by peers is by ServiceAccount **and** pod label, never by namespace alone. The pod label is `app.kubernetes.io/name`, equal to the deployment name (a proposal: neither the service nor the workers chart exists yet).

| Deployment | Namespace | ServiceAccount and pod label | Istio principal |
|---|---|---|---|
| Service (API, consumers, outbox relay) | `llm-ingestion` | `llm-ingestion` | `cluster.local/ns/llm-ingestion/sa/llm-ingestion` |
| Ingest workers | `llm-ingestion-workers` | `llm-ingestion-workers-ingest` | `cluster.local/ns/llm-ingestion-workers/sa/llm-ingestion-workers-ingest` |
| Erase workers | `llm-ingestion-workers` | `llm-ingestion-workers-erase` | `cluster.local/ns/llm-ingestion-workers/sa/llm-ingestion-workers-erase` |

R&G is `llm-retrieval-generation` (service) and `llm-retrieval-generation-workers` (workers), by the same rule. At launch the workers make every call to R&G: the ingest workers call C-I1, C-I2 (the store step's status read, §7.7) and C-I4 (C-I8 later), the erase workers call C-I2 and C-I6. Which pod sends a C-I6 on a hide, a restore or a role change, and its retries, is not yet verified (§6.5, §9). IAM I-17 is called by the erase workers only (ID-38). Nobody calls I-6 to I-8 today (§5.2). Each deployment has its own IRSA role (workers LLD LI-7); the service's role names `llm-ingestion` / `llm-ingestion`. Platform provisions all of it (OQ-2).

### 17.3 Scaling

| Component | Start | Ceiling | Signal | Source |
|---|---|---|---|---|
| Ingestion Service (API and consumers) | 2 replicas | 6 | request rate | HLD §17.1 |
| Ingestion workers, ingest deployment (`llm-ingestion-workers-ingest`) | 2 | 10 | task-queue depth | HLD §17.1 (one line there), WK-9 |
| Ingestion workers, erase deployment (`llm-ingestion-workers-erase`) | 1 | 2 | task-queue depth, *design default* | WK-9 (deviation 34) |

One added signal is proposed and is Platform's to confirm: the age of the oldest message in each consumer queue, because a backlog does not raise the request rate (OQ-2). On scale-down a worker stops polling at termination; light work finishes inside the grace period; a long parse ends at a page boundary with a retryable error and resumes from the OCR cache. The grace period is open.

**Workload envelope (HLD §3.4) against this design.**

| Dimension | HLD | This design |
|---|---|---|
| Documents ingested | 500 a day, bursting to 200 in one hour (HLD line 418) | Born-digital: the native reader is about 0.2 s a page (an old figure), so a burst is a queue-depth matter. Scanned: see below |
| Concurrent ingestion workflows | 10 (HLD line 425) | Worker ceiling of 10 pods (HLD §17.1), one parse per pod (WK-5) |
| Indexed chunks | A single-digit-millions ceiling (HLD line 417); at the end of year one 180,000 versions and 20 million chunks and vectors, plus a retired generation during a migration window (HLD §17.2, lines 2530 to 2533) | The `chunk` table is hash-partitioned by tenant (§4.3.2); sizes are *to be measured* |

**Admission control and fairness (decided, ID-23).** Without a per-tenant cap, one tenant's bulk upload could hold all ten workers for hours. Intake therefore applies, per tenant: a limit on concurrent `parsing` versions (`admit.tenant_parsing_max`, *design default* 3 of the 10) and a limit on queued scanned pages (`admit.tenant_scan_pages_max`). A version over the limit is accepted (row written, so the handover is acknowledged) and waits in `received` with `hold_reason = admission`, started in arrival order within its tenant. **The round-robin across tenants is deferred (21 December 2026, the owner took the recommendation).** The per-tenant cap already bounds one tenant to 3 of the 10 workers, so a burst cannot hold them all. The rule exists as pure code (`domain/admission.pick`) and is not called: calling it needs a shared slot limit, which is not a setting today, and a read across tenants under row-level security, which no code path has. Revisit when a measured burst shows tenants waiting behind one another. This reuses the Worker Pool's fairness idea (Worker Pool LLD 1040 to 1064); it is an Ingestion mechanism, the first step of the workflow (`admit_version`; OQ-36 closed). A queue-wait SLI (time in `received` before `parsing`, by lane) is added next to SLI 1b, and an admission hold is not counted against `hold.liveness_bound_s`.

**Arithmetic on the one OCR figure on record.** Ten concurrent workflows, each a 100-page scan at 105 minutes, finish about 5.7 such scans an hour (10 × 60 ÷ 105). A burst of 200 scanned documents in an hour is therefore **not met** on that figure, and neither is the 12-minute target (§7.3). The figure comes from one weak GPU (OQ-5); it is stated and not hidden.

**Data sizing.** `llm_corpus` is sized for the vector working set to stay resident in memory during a re-index, since a campaign doubles the live vectors until cutover. Read replicas serve retrieval and the primary absorbs Ingestion's writes (HLD line 2538). R&G reads `chunk` through a read role and by default from a replica by design, but today every read goes to the primary (R&G LLD 282, 2003 to 2005); Ingestion writes only to the primary, so a version shown a moment ago can reach the replica a moment later (replica lag *to be measured*).

**The largest capacity risk is stated, not hidden:** a 100-page scan takes about 105 minutes on the one figure on record, against a 12-minute target (§7.3). The capacity figures of the old LLD (27 chunks a second, 63 s a page) come from single tests and are not carried.

### 17.4 Data residency

Region `ap-south-1` (HLD line 393). Inference residency is enforced at the Gateway (SEC-4).

### 17.5 Repository and pipeline

| Stage | Trigger | Gates |
|---|---|---|
| CI | every pull request | `make ci` (§3.4), the isolation tests (§18.5) and the evaluation gate (§18.9) |
| Contract | every change to a route or event | OpenAPI and AsyncAPI regenerated and diffed; `schemagov` check |
| Dev | merge to main | migrate Job, smoke test, real-peer tests where the peer exists |
| Staging | an `rc-*` tag | the same, plus the scrubbed-data soak and the nightly evaluation, which are Platform's (§18.9) |
| Production | a `v*` tag, manual approval | canary at 10 percent with automatic abort (§18.9); the sign-off register (§19) |

### 17.6 Environments

| Environment | Shape |
|---|---|
| Local | Docker compose: Postgres 19, PgBouncer, Valkey, Qdrant, the real peers R&G's stack holds (IAM, Commercial, stream gateway). Owner rule (no fakes): no stand-in of ours; Tender, Domain Profile and the Gateway are run as real services, or through a stub their own team supplies, recorded in `docs/build-tracker.md` §4b; S3, queue, topic and key service wait for Platform unless the owner allows an emulator (`floci`, R&G's AWS emulator; not decided) |
| CI | testcontainers: Postgres, Qdrant, Valkey, S3 as the previous row states |
| Dev, Staging, Production | Helm chart; one Deployment per process role; Jobs for sweeps and migration |

### 17.7 Scheduled work

CronJobs run the sweeps of §13.4 with `concurrencyPolicy: Forbid` and a transaction advisory lock, so two pods never overlap.

### 17.8 Disaster recovery

| Store | Owner | RPO | RTO | Recovery |
|---|---|---|---|---|
| Postgres `llm_corpus` | Platform | Multi-AZ (HLD line 460); continuous backups, 35-day window (HLD line 2478) | 15 min, a target (HLD line 460) | Point-in-time restore, then replay the erasure ledger (§8.6) |
| Qdrant and `tsv` (the derived index) | Ingestion, Platform | rebuildable from S3 and the document record (HLD line 462) | 4 h, a target (HLD line 462) | Payload from `chunk` rows; **vectors by re-embedding through the Gateway**, which consumes quota and needs the generation's model version pinned (EM-4 records it). R&G's own figure for a rebuild is 4 h (R&G LLD 5839) and is not Ingestion's commitment (OQ-23) |
| Stateless services and workers | Platform | n/a | 5 min, a target (HLD line 464) | Restart; unacknowledged messages are redelivered and workflows resume |
| S3 intermediates | Platform | versioning on | n/a | Re-derivable from the source object by re-parse |

After a restore the S3 ledger is replayed first (§8.6); skew between Postgres and Qdrant is repaired by J6.

**Restore mode (`DR_MODE`, decided, ID-24; modelled on R&G's `DR_MODE`, R&G LLD 18.9).** A restored database can be older than Qdrant and Temporal. Sweeps J1, J2, J3 and J6 and every erase start are destructive or duplicating under that skew, so while `DR_MODE` is on they are disabled; only the ledger replay (J8) runs (a tenant entry the restored registry no longer calls `purging` is counted and reported, not erased and not repaired: B14). **The outbox relay also publishes nothing while it is on** (owner's decision of 15 December 2026, the same rule as R&G's relay; **enforced as built**: with `DR_MODE` on, no relay starts and no SNS client is opened, so the rows wait; tested). Consumers stay idempotent on `(event_id, consumer)` either way, because a restored outbox can re-send events already published. **As built:** the consumers keep running under `DR_MODE`: a purge event still writes its tombstone and ledger intent (and the S3 intent) and only the erase start waits; handovers, role events, deletes and restores go on and an ingest workflow is started as usual; whether an operator pauses the consumers during a restore is asked in `docs/open-items/rg.md` R11 and not built. J1, J2, J3 and J6 raise `DrModeOn`, the tenant erase answers `abandon`, and J8 (`j8-replay`) runs. **Shared restore order (owner's decision, 16 December 2026; word for word from R&G's LLD rev 2.205, PR #47 head `f511393`, not merged yet):** (1) `DR_MODE` on in both services; (2) restore the database and Qdrant; (3) Ingestion restores, replays its ledger and runs its checks; (4) R&G's post-restore consistency job; (5) the consumers resume, Ingestion's first and R&G's after; (6) clear `DR_MODE`. Neither consistency job is finished: R&G's `restore_check` is read-only and partly built (it exits 2 while its purge-epoch check is unbuilt), and Ingestion's is not built, so clearing `DR_MODE` is a manual operator step for now. The operator turns it on before traffic returns. A **post-restore consistency job** then runs, in this order: replay the ledger; compare versions in `received` or `parsing` with open workflows (a row with no workflow gets one through J2's rule; a workflow with no row is cancelled); list Qdrant points against rows (J6 report only); and only when it reports clean, `DR_MODE` is turned off (RB-9).

**Temporal loss.** If the Temporal namespace is lost or restored to an earlier point, no state is lost, because state lives in Postgres: a version in `received` or `parsing` without a workflow is started again from its row (J2 rule, ids deterministic); an erase workflow is started again by the ledger entry that says it was in progress (§8.6); a held version restarts its hold from `held_since`. History and search attributes are rebuilt by the new workflows. Open question: Temporal's own backup and retention values are Platform's (OQ-2).

**Qdrant loss.** The honest cost is a full re-embed of every live chunk through the Gateway. At the HLD ceiling of 20 million chunks, a 4-hour rebuild needs on the order of 1,400 embeddings a second (arithmetic, not measured), which the Gateway and its quota do not promise. Until a measured plan exists the RTO of 4 hours is the HLD's target and **not Ingestion's commitment**. Two ways to make it real are open (OQ-37): Qdrant snapshots to S3 on a schedule, or vectors kept per version in S3. Rebuild order when it happens: tenants by an operator-set priority, current versions first.

**Single-AZ failure.** The HLD requires surviving a single-AZ failure with an RTO under one hour (HLD line 325). Ingestion pods are spread across zones with a topology spread constraint and a pod disruption budget in the Helm chart (R&G's chart carries a `pdb` template); `llm_corpus` is Multi-AZ (HLD line 933); Qdrant's zone layout is Platform's (OQ-23). The RTO is a target, *to be measured* by a zone-failure drill.

---

## 18. Testing Strategy

Tests exist for what exists. Nothing here is written, run or passing: no code has been built. The old LLD's 279 specified tests are not carried.

### 18.1 Unit

State machine and transitions (every row of §6.2 and every refused move), intake rules, point-id function, chunk rules, payload construction against §4.5, quarantine registry, erasure ordering. Pure functions have property tests where an invariant is stated (CH-8 determinism, point-id stability).

### 18.2 Integration (testcontainers: Postgres 19, Qdrant, Valkey)

Store order and the crash table of §7.7 as **fault-injection tests** (each row is a test); the visibility step of §6.4 including revival and concurrent versions; the fence of §7.7 step 4 against a purge; row security with the real policy; the migration runner; the outbox in the same transaction as a state change; reconciliation sweeps.

### 18.3 Platform-contract checks in CI

| # | Check | Why |
|---|---|---|
| CI-1 | Layer and dependency rules (DEP-1 to DEP-7) by AST | The architecture holds |
| CI-2 | No non-local `SET app.tenant_id` anywhere | A session-wide setting leaks tenants |
| CI-3 | Every route declares authentication | An anonymous route is a hole |
| CI-4 | OpenAPI, AsyncAPI and JSON Schemas regenerate with no diff | Contract files are generated, never edited |
| CI-5 | `ENGINE_API_VERSION` moves when the engine shape moves | Workers pin the engine |
| CI-6 | No content, id or tenant in a metric label | SEC-1 |
| CI-7 | Every event type published is in the AsyncAPI and the schema directory | Schema governance |
| CI-8 | The replay suite for every workflow: recorded histories replay without a non-determinism error | WK-8 |
| CI-9 | A licence check on the lockfile: no AGPL or restricted-weight parse dependency without a written Legal clearance | D-12, ID-22 (Lead, L17) |

### 18.4 Contract

Peer contracts are tested against the peer's own file: the Tender handover against payloads built from Tender LLD §6.2.2.1; R&G's C-I routes against R&G's checked-in OpenAPI (`docs/swagger/swagger.json`); `DocumentPurged` against R&G's `api/asyncapi.yaml`. R&G has real-peer tests in its own repository (the count of passing tests is not verified here), and Ingestion's tests can run against the R&G service in that stack. Tender and Domain Profile have no container; their contracts are tested by fixtures until they do (OQ-29).

### 18.5 Isolation (merge-blocking)

| # | Case |
|---|---|
| ISO-1 | Tenant A's setting returns none of tenant B's version, chunk, quarantine or request rows; a child row cannot reference another tenant's version |
| ISO-2 | A missing setting returns zero rows |
| ISO-3 | A write under tenant A with tenant B's `tenant_id` is refused by `WITH CHECK` |
| ISO-4 | `corpusscope` builds no delete, scroll or count filter without all four fields and the shard key, and builds none tender-wide or tenant-wide; an erase loops per collection and generation |
| ISO-5 | A tenant purge touches no reference collection point |
| ISO-6 | A purge of tender X deletes nothing of tender Y |
| ISO-7 | Two concurrent versions of one logical document leave exactly one visible version, on both stores |
| ISO-8 | An `object_key` of `tenantA/` is refused for tenant `tenantAB`, as are keys with `..`, encoded dots and empty segments, before any S3 call |
| ISO-9 | **A live test against a real Qdrant with two tenants:** a query under tenant A's filter returns zero points of tenant B, and a delete under A's token removes none of B's. HLD §4.2 makes this, together with ISO-1, a merge gate for every store (HLD line 534) |

### 18.6 Adversarial

| # | Case |
|---|---|
| ADV-1 | A trigger with a wrong `sha256`, a wrong `size_bytes`, a missing field, an absent role, an unknown media type, a decompression bomb, a password-protected file |
| ADV-2 | A forged queue message without the topic's `SourceArn` policy |
| ADV-3 | A replayed and an out-of-order event for one version, including a delete before the handover and a restore after it |
| ADV-4 | A purge racing a running ingest of the same version: a late store attempt after the erase aborts at the fence, and a stray point is removed by the second verify |
| ADV-5 | A restore after a purge: the replay of the **S3 ledger** erases again, with the database's ledger table empty |
| ADV-6 | A plaintext data key in any log, span, exception, heartbeat or workflow history (a scan of captured output) |
| ADV-7 | A hide racing a show, and a delete racing a restore: `is_current` ends equal on rows and points, and a deleted document is never visible |
| ADV-8 | A tender purge and a tenant purge with late events: a handover after the purge, the burst of `TenderPurged` after `TenantMembershipsPurged`, and a promotion running when the purge arrives |
| ADV-9 | Temporal unavailable for ten minutes, then Postgres unavailable for ten minutes, while handovers arrive: every message ends with a row and a started workflow, none is quarantined, and J2 starts the ones left without a workflow |

### 18.7 End to end

A document from the handover to `DocumentIndexed` and back to a purge, against the real Gateway, or a stub its own team supplies and records (owner rule, §17.6); and the same against R&G's real-peer stack where it applies. A real-document fixture set (OQ-29, Amaan) is needed for parse and chunk; no real documents are on this machine.

### 18.8 Parse scorecard (an evaluation gate, not a CI test)

Before any parse tool is chosen or its version changed, each shortlisted tool runs on the same 30 to 50 real documents of the kinds in `document-parsing-tools.md` §2 and is scored (document §8):

| Check | How to test |
|---|---|
| Clause structure correct | Spot-check 10 clause trees by eye (PC-1) |
| Table accuracy | Compare 10 bill-of-quantities tables cell by cell against the source |
| Arithmetic check passes | quantity times rate equals amount; totals add up (PC-2) |
| Scan quality | OCR error rate on 10 scanned pages |
| Missing or invented text | Word-count comparison and a diff against a known-good page (PC-7) |
| Merged cells and multi-page tables | Inspect 5 complex tables (PC-4) |
| Speed | Pages per minute, with OCR measured on the target GPU (§7.3, OQ-5) |
| Cost | GPU time per page (document §9.5) |
| Licence | Commercial use confirmed by Legal (document §6) |

A free tool that fails a check is tried against a self-hosted vision fallback; a paid or cloud service is not an option (ID-22). The result and the chosen tools are recorded in this document and in the decision register. The real documents are not on this machine (OQ-29).

### 18.9 Release gates and pipeline (HLD §15.3, §18.4)

The HLD makes evaluation a release gate and not a report (MD-13, HLD lines 2411, 2767) and sets the pipeline (HLD lines 2676 to 2680). This is Ingestion's part.

| Stage | The HLD requires | Ingestion's gate |
|---|---|---|
| Pull request | Lint, types, unit and integration tests on ephemeral Postgres, Qdrant, Valkey and S3 as §17.6 states; tenant-isolation tests across both stores; `schemagov`; container build and vulnerability scan (HLD line 2676) | `make ci` (§3.4) with ISO-1 to ISO-9 and CI-1 to CI-9. S3 for tests is Platform's, or `floci` only if the owner allows it (R&G's compose file uses it; owner rule: no fakes). A vulnerability scan is added to the pipeline (R&G's Makefile runs `pip-audit`) |
| Evaluation gate | Fixed fixtures; fail the pull request on regression beyond a threshold (HLD line 2677) | Parse and chunk fixtures (the scorecard's documents) with checks PC-1 to PC-7 and chunk determinism; thresholds *to be set* from the first scorecard. Retrieval metrics per language and per leg (HLD line 2419) are R&G's harness run on Ingestion's output |
| Staging | `rc-*` tag; production-mirrored data with tenant content scrubbed; 24-hour soak; full nightly evaluation (HLD line 2679) | The same. The scrubbing and the soak are Platform's |
| Production | `v*` tag; manual approval; canary at 10 percent with automatic abort on latency, error rate or groundedness (HLD line 2680) | The same canary. For Ingestion the abort signals are queue age, quarantine rate and error rate; groundedness is R&G's |
| Profile, pack, embedding or generation change | Passes the §15.3 gates; a rolled-back Model Profile leaves the index untouched (HLD lines 2430, 2684) | A new embedding profile is a new index generation, so the later campaigns carry the gate; an in-place profile switch is refused |

Evaluation gates must exist before the first profile or pack is promoted (HLD line 2743). The harness lives in `llm-eval`, which does not exist yet (HLD line 2645); golden sets and thresholds are the Domain Profile's, per language (HLD line 2430). All of this is open (OQ-32).

### 18.10 Tests by slice, and the fixture set

Which tests must pass before each slice of §27 is called done. No count is promised: nothing is written, and a number here would be a guess.

| Slice | Tests that gate it |
|---|---|
| 0 | CI-1 to CI-7 and CI-9 skeletons (CI-8, the replay suite, needs histories and comes with slice 8); ISO-1 to ISO-3; the start-up pool-mode refusal |
| 1 | ADV-2 (the intake edge; it needs Platform's real queue and its `SourceArn` policy, SEC-3, so it runs when that queue exists, and no stand-in queue is used); ADV-3; ADV-1 (the contract-violation cases); intake idempotency (§13.2); the state machine's allowed and refused transitions (ST-1 to ST-9) |
| 2 | ADV-6; ISO-8; the integrity gate (SEC-18: nothing committed before the hash check); key unwrap through the port against the real key service, or a stub from Tender recorded in the tracker's register |
| 3 | PC-1, PC-2, PC-4 and CH-1 to CH-10 on the fixture set; determinism (the same input gives the same chunk ids); the sandbox limits (decompression bomb, page cap, kill on timeout) |
| 4 | A fault-injection test per crash row of §7.7; ISO-4, ISO-7, ISO-9 live against Qdrant; EM-1 to EM-7 including a wrong-dimension and a refused embed; `DocumentIndexed` sent only after the visibility step |
| 5 | ADV-7; ADV-9; supersession, revival and role-correction scenarios; admission fairness (one tenant's burst does not starve another); the visibility event written in the step's transaction; restore mode; alert rules by `promtool` |
| 6 | ADV-4, ADV-5, ADV-8; ISO-5, ISO-6; the erase matrix check (§8.5); ledger replay |
| 7 | The OCR scorecard (§18.8) and a measured pages-per-hour figure; scanned fixtures |
| 8 | Reconciliation (J6) reports; the replay suite (CI-8); no promotion rehearsal (promotion is out of launch, D-7) |

**Fixture set.** A committed set of ten documents by slice 3, chosen to cover: a born-digital PDF with tables, a bill of quantities in Excel, a Word specification, a scanned PDF, a bilingual or right-to-left page, a password-protected file, a corrupt file, a near-empty scan, a duplicate of another fixture, and a second version of one fixture. The source is real tender material from the peers or the TL (OQ-29); until it arrives, slice 3 waits and the parse scorecard is not run. Fixtures hold no customer data that must stay private: any real document is checked with its owner before it is committed.

---

## 19. Open Questions and Sign-off Register

Each row has a position taken here, an owner and a status. **No open question blocks the build of a part that does not depend on it**; those that do are marked *blocks*. The 139 open items of the old LLD are not carried: this register is the only list (scope page §2). Two items rest on a report of a conversation, not a document, and are marked as assumptions with an owner: the free and open-source parsing decision (D-12, OQ-18, owner TL). Owners are teams; the person named in the sign-off register below is the one who answers for the team.

| # | Item | Position taken here | Owner | Status |
|---|---|---|---|---|
| **OQ-1** | **Tenant-level documents have no route.** C-I1 requires `tender_id` (R&G LLD 3005) and no route returns a tenant collection | **Reopened (Tender's reply, 15 December 2026):** Tender now sends tenant-level versions (release phase 2; Tender's documents of 15 December still say "in review", but it is merged: `tender-service` PR #3, commit `11da86e4d`, 15 December 2026 13:31 UTC, read from GitHub), so its 9 December "none at launch" no longer holds. The hold of §7.2 stays. Tender proposes the end state: index each into the tenant's tenant-wide collection, delete, restore and purge as for any version, never restricted, `DocumentIndexed` and `DocumentQuarantined` as usual, no retry at launch. **Ingestion agrees in principle (owner, 15 December); it is built only when R&G offers a tenant-collection route.** R&G is asked for that route and its date (not yet given) | R&G, Tender, Lead | Built; open for Tender and the owner. **R&G's reply of 15 December 2026 (their LLD rev 2.204, uncommitted; code at merged `main` 812b91c):** there is no new route to plan. `POST /api/v1/internal/collections/resolve` with `tender_id` = the `TENANT_WIDE` sentinel resolves or creates the tenant collection: `201` first, `200` after, type `tenant`, status **active**, generation 1 active (no C-I4 step), `restricted` always false; a body without `tender_id` stays `400`. **Verified by us** against R&G running from our checkout (`7fbd2fc`, same code): `201` then `200` with exactly those fields, and `400` without `tender_id`. R&G's search needs nothing named for the tenant-wide scope; tenant membership brings it in. R&G requires `tender_id` = the sentinel on every tenant chunk, Qdrant point and `v_chunk_read_v1` row, never null; `knowledge_level` is not read by any search. **Built on our side (15 December 2026):** `resolve_collection` sends the sentinel, the store stage and the erase accept a version with no `tender_id`, and the hold is gone; tested on real Postgres, Qdrant and R&G (`tests/integration/test_tenant_level.py`), not through R&G's search route. Open for Tender: whether `TenderDocumentPurged` is sent for a library item, and that every member then sees every library document (R&G's resolver gives a tenant row the caller's role level, no department test). Open for the owner: R&G's blend weights in code (0.90, 0.80) differ from HLD 7.3 (0.85, 0.70) |
| **OQ-2** | **Platform provisioning.** Repositories `llm-ingestion` and `llm-ingestion-workers`; Kubernetes namespaces `llm-ingestion` (service) and `llm-ingestion-workers` (workers) (ID-37; the service was `llm-rag` shared with R&G before rev 0.13) and the environment form of the Temporal namespace; queues `tender-llm-ingestion-q`, the IAM tenant-purge queue, the Audit queue, and their dead-letter retention; Temporal task-queue names; database role names and the creation order of the read grant to R&G's roles; whether `eventcommon` can scope the outbox to a schema (§4.7). **Half answered from code:** the `pgcommon` migration ledger can sit in schema `ingestion` (the tracking table is `"<schema>"."<table>"`, `x-migrations-table`; `platform-pgcommon-py` `runner.py` lines 10-11, 253, 283-285, commit f4e5bc2); `eventcommon` has no schema option (`MIGRATIONS_TABLE = "outbox_migrations"` is fixed, and the store SQL is unqualified, `INSERT INTO outbox_events`, `outbox/store.py` line 106, commit e6f173b), so the outbox can sit in our schema only through the connection's `search_path`, which no document describes; Qdrant credential scope; the locked S3 ledger bucket (§8.6); the oldest-message-age scale signal; log retention; dedicated task queues for enterprise-tier and strict tenants (HLD line 524; HLD v0.37 §5.4a (line 836) says one ingestion queue plus dedicated queues for enterprise-tier and strict-regulation tenants, names open) | One message to Platform (contracts-questions-draft). Names in this document are placeholders until answered **Conventions found:** queues follow `<topic-short>-<consumer>-q` with a `-dlq` and `maxReceiveCount` 5 (IAM `api/asyncapi.yaml`); IAM confirmed Ingestion as a subscriber to `TenantMembershipsPurged` and the name is ours to choose (`membership-ingestion-q`); Platform's own namespace document was not found; IAM's pull request 31 is said to list `llm`, not `llm-rag` (not verified). ServiceAccounts and pod labels are proposals in §17.2. | Platform | Open, *blocks* deployment only **Also (found while building):** the runtime logins `ing_app_login` and `ing_activity_login` need `ALTER ROLE ... SET search_path = ingestion` (§4.7); the service role has no write on `chunk` and the worker role has `DELETE` on `document_version` and `version_tombstone` for the erase (migrations 0003, 0007); the service role writes `version_tombstone` (the consumers write it first) and the worker role only reads it (migration 0006); the worker role reads `tenant_registry` (the engine's `Gone` outcome and `erase_should_proceed`, migration 0011). |
| **OQ-3** | **Where the Ingestion workers live, and the engine tag form.** | **Decided by the TL and written down:** a separate repository and deployment, like R&G's, not `llm-retrieval-generation-workers` (D-2). The TL approved and merged HLD v0.36 (PR #8, 10 December 2026), which says so in §5.4a and §18.2, and created `llm-ingestion-workers` and `llm-ingestion` on GitHub the same day. Worker Pool I-1 is answered "no" (Worker Pool LLD rev 0.23 lines 248, 1457 (line 1457 still says not yet written down; HLD v0.36 now does)). Tag form answered: `engine-vX.Y.Z` annotated tags, `engine-v1.7.0` is the latest tag in R&G's repository (`llm-retrieval-generation-workers` `VERSIONING.md` lines 13 to 17 give the form); our engine tags follow it and we bump them ourselves | TL, Ingestion | Closed |
| **OQ-4** | **Gateway contract.** No OCR or vision task class exists. The `embed` request and response (batch limit, response fields, dimension, model version) are not written down. How the Gateway authenticates Ingestion, usage headers, behaviour on a refusal, and whether the Gateway or OCR provider keeps request logs are unstated. HLD MD-06 makes the Gateway the sole path to inference, so a model-based OCR engine (including a free self-hosted one) is a Gateway route. R&G embeds its queries from its own profile setting, which must equal Ingestion's | Embed per EM-1 to EM-7; OCR assumed to be a Gateway route and flagged | Gateway owner (this subsystem) | Open, *blocks* the OCR lane |
| **OQ-5** | **Scanned-document time.** The HLD target is under 12 minutes (line 442); the one figure on record gives about 105 minutes for 100 pages, and ten concurrent workflows then finish about 5.7 such scans an hour, so the HLD's burst of 200 scanned documents an hour is not met either (§17.3) | Report the number; make no promise; measure on the target GPU, then meet it or re-baseline (§7.3) | Lead, Platform **Lead's answer:** SLI 1b is reported only, not an alert, until the benchmark. Decide after the benchmark and before slice 7 closes: either size the fleet so a scan of 100 pages or fewer meets 12 minutes, or re-baseline the HLD to a per-page target with a stated page band. Born-digital keeps 4 minutes. The Ingestion owner runs a one-week OCR spike on real scans; Platform gives one target GPU node; the output is pages a minute per tier (T3, T4), GPU cost a page and memory a pod | Rule decided; measurement open |
| **OQ-6** | **Handover and event semantics with Tender.** What `is_replacement` means; whether the re-index `202` has a body; Tender maps only `202`, `409` and `5xx` of I-1 and reads any `409` as success on takeover; Tender's move table has no Indexed-to-Indexed row, so a role-correction echo may be dropped; a version superseded on arrival stays Received in Tender; whether Tender reads `DocumentSuperseded` (**answered:** "`DocumentSuperseded` is recorded and ignored", Tender LLD v0.17 line 8627, and the queue table lists it "inbox only", line 8993); the stale failure count when a re-run fails again; the document name the handover lacks (R&G wants it as the title); the duplicate deviation of §7.1.3 | Positions are in §7.1.3, §7.8, §10.2 and §5.3 **Document name, answered as no:** Tender's handover omits the file name by design ("Audit Log keeps the payload for three years and a purge clears the name", Tender LLD v0.17 line 8477), so Ingestion derives a title from the first heading (its decision). **Answered (Tender's written reply, 9 December 2026):** `is_replacement` is true when the version is not the document's first; Tender treats our events as possibly repeated and applies each once; Tender validates none of our six events today and asks for their schemas. | Tender | Open |
| **OQ-7** | **Intake limits.** The largest file; whether Ingestion scans (Tender's direct upload is not scanned, TND-D140) | Scanner off; `size_bytes` and `sha256` are the plaintext's (Tender LLD 9601, 9770); the cipher framing is for the first-segment check only; limit *to be set* **Size, answered:** Tender's defaults are 1 GiB a document and 2 GiB an archive (Tender LLD v0.17 lines 11895, 11896); Tender still lists limits and scanning as open item B12, and a direct upload is not scanned (line 11920). **Tender's own statement (build-status document, Claude Doc `QbaDtAyVoKkbSqKtecq7nT`, rev 206, as of 7 December 2026, Ingestion subsection; not in Tender LLD v0.17 or the HLD):** Tender writes each 8 MiB part with AES-256-GCM and its part number in the nonce, and asks Ingestion to confirm the format; thirteen ingestion points wait for the Ingestion design (open item B12). Ingestion does not confirm it until Tender writes the full spec: cipher and part size, nonce layout, tag position and length, associated data, last-part marking, handling of a retried part. Encryption stays blocked until it arrives. **Format specified by Tender in writing (9 December 2026, ID-30, §7.3):** the cipher framing, the part size, the nonce, no associated data and no last-part marker; the plaintext hash domain is the whole object; size limits 1 GiB and 2 GiB, mail intake and queue names agreed; scanning off, Tender records the sender's verdict on its own record. Still open: the 1 GiB memory sizing, and the scanner choice (Lead, Legal). Not in Tender's reply: exact unwrap-context encoding, edge cases (T18, T19). | Tender, Lead **Lead's answer:** 1 GiB a document, matching Tender, plus the parser sandbox caps; scanner off at launch; Security signs off on the sandbox (SEC-18) and the scanner is revisited if Security requires it | Decided; Security sign-off open |
| **OQ-8** | **Tender HLD against LLD on the key.** | **Closed by Tender's written reply:** the wrapped data key on `TenderDocumentVersionReceived` holds as Tender's LLD states; Tender's HLD statement that no key material is carried is wrong and is being corrected; the wrapped key is not a credential, it is useless without decrypt permission on the tenant's key in the transit engine | Tender | Closed |
| **OQ-9** | **Key service access.** No LLM document mentions the transit engine or its access. Which identity and policy let Ingestion unwrap Tender's keys for which tenants; nodes without swap and an anonymous memory file (§7.3) | Written as the design; unverified | Platform | Open, *blocks* the parse stage |
| **OQ-10** | **No BYPASSRLS.** R&G says no role is BYPASSRLS (R&G LLD 348); the old design wanted a cross-tenant pool | Sweeps bind each tenant in turn, listing tenants from `tenant_registry` (ID-12) | Platform | Proposed |
| **OQ-11** | **Lexical configuration and the title.** R&G's code queries `simple`; a per-language configuration would not match; `document_title` was confirmed by R&G as the file name, which Tender does not send | `simple` now; title derived from the first heading (§4.3.2) | R&G, Tender | Open |
| **OQ-12** | **Sub-spans.** HLD line 1088 wants sub-span vectors for capped chunks; the old LLD built none | Fields present and false; no point-id scheme invented | R&G, Lead **Lead's answer:** Deferred. Fields stay false and null; Ingestion and R&G revisit once the token cap is measured for the production embedding profile (slice 4) | Deferred (decided) |
| **OQ-13** | **Purged tombstone keep time** | `purged_tombstone.keep_days` *to be set* | Ingestion | Open |
| **OQ-14** | **Python version.** HLD says 3.12 or newer; R&G requires 3.15 | **Closed.** The HLD now states the services run 3.15 inside the 3.12 baseline: "the services run 3.15 (`requires-python >= 3.15` in both repositories)" (HLD v0.34 and v0.37 line 115, marked for TL sign-off); R&G's `pyproject.toml` line 9 says `requires-python = ">=3.15"`. Ingestion used 3.15 with R&G's base image and pins explicit ranges for shared libraries. **Changed on 22 December 2026 (owner): Ingestion requires `>=3.14` and runs 3.14.11**, because `platform-encryption` 0.2.1 supports 3.12 to 3.14 only; it no longer shares R&G's base image, and the HLD sentence is untrue for Ingestion (TL9) | Ingestion | Closed |
| **OQ-15** | **R&G changes Ingestion needs.** (`embedding_profile` is split out as OQ-33); confirm R&G ignores the extra payload fields; the payload index list (R&G LLD 2014 lists nine fields and says eight carry an index; chunk_id is the one without) and `document_id` as indexed; the lexical table contract and `LEXICAL_TABLE` (§4.3.2); a timeout and retry row for C-I10, which R&G's dependency table lacks (it has C-I7 only, R&G LLD 5393); the stale `tender_restricted` text (R&G LLD 3003), the IAM file name (stale `IAM/OAM_asyncapi.yaml` at R&G LLD 4482) and the Ingestion retention clock (R&G LLD 6269); the reference-corpus loader (R&G COL-5, D-8); R&G derives physical names and shard keys (`t_{hex}`, `tender_{hex}`) (its code comment says Ingestion confirmed the spelling on 9 December 2026; "Ingestion's to confirm" remains only for the `reference` seed, `0005_reference_seed.up.sql` line 9), and HLD §6.7 still lists `bcbp_*` names; a resolved-references payload field (the payload contract, HLD line 1132, has none; deviation 19) | All are edits in the R&G repository, raised by Ingestion **Physical names, accepted by Ingestion:** R&G's code spells them (ordinary `t_{hex}` with shard `tender_{hex}`; restricted `t_{tenant}__tender__{tender}`; tenant `t_{hex}` with `tenant_{hex}`; reference `reference`; `collection.py` lines 60 to 75, origin/main), with the comment "Ingestion's to confirm": confirmed here. | R&G | Open |
| **OQ-16** | **Caller identity** for routes in both directions (three conventions exist: `llm-system` in the Worker Pool, `iam-system` in Tender, mesh plus `x-tenant-id` here and in R&G), and who calls I-2 to I-5 (Tender names only the recovery read, Tender LLD 14179) | Mesh mTLS plus `x-tenant-id` | Platform, Tender, R&G | Open |
| **OQ-17** | **Show-window bound.** R&G closed its own item and requires no bound at launch (R&G LLD 6273) | `show.window_bound_s` *to be measured*; J5 finishes the visibility step | Ingestion | Open |
| **OQ-18** | **Parsing stack (D-12).** The owner reports the TL (Vijay) chose free and open-source parsing; that is not written down. The tools in §7.3 are the candidates of `document-parsing-tools.md`, a general-knowledge comparison to be verified; the choice waits for the scorecard (§18.8). The document's proposal of a layout-model parser conflicts with HLD lines 1039 and 1045. AGPL tools and restricted weights (named in the document §6) need Legal. T4 has no HLD backing. Email files, CAD, BIM and figure crops (HLD line 1051) are not built. The 512 cap is not measured for the profile in use. The evidence documents behind every parse and chunk figure are not on this machine | Roles fixed, tools open; the paid and cloud options are excluded; the stack is confirmed in writing | TL (Vijay), Lead, Legal **Lead's answer:** Decided as written in sheet L14 to L17: free, open-source, self-hosted, no paid SDK or cloud parsing even as a fallback; AGPL and restricted-weight tools (named in the document §6 weights) not used until Legal clears them; tools chosen by the scorecard (§18.8); test a layout-model parser as the offline re-index parser and a T2 candidate, native readers first on the live path; email, CAD, BIM and figure crops not now (all `no_lane`); CI adds a licence check on the lockfile (CI-9) | Decided; the owner reports the TL signed the sheet; scorecard open |
| **OQ-19** | **Domain Profile and language configuration contracts.** The shape of entity rules, reference formats and the authority order is assumed by the old design; the route-by-concern form and the change-event fields are unwritten; the source and version of the language configuration is open (D-13); whether a role-dependent parsing policy needs a re-chunk on correction; the compound profile version and its ingestion-time component (HLD line 1767) | Enrich reads `taxonomy` and `ingestion_policy` by pinned version (§7.5) | Domain Profile, Lead **Lead's answer:** The Domain Profile Service computes the ingestion-time component of the profile version, and only that component can call for a re-index; the Lead decides when a campaign runs; until campaigns exist a profile change applies to new and quarantined versions only; the Domain Profile owner writes the body of the profile read before slice 3 | Decided; profile body open |
| **OQ-20** | **Embed staging, and where the chunk set lives between activities.** Vectors in memory per batch, or staged in S3 | Vectors in memory (§7.6). **Direction taken by the owner, 18 December 2026 (the recommendation):** the chunk set that `chunk`, `enrich` and `embed_store` hand on lives in S3 under `{tenant_id}/ingestion/{document_version_id}/chunks/` (§4.6), a reference in the activity result and no content in Temporal history. **Built in engine 0.4.0 (22 December 2026; `chunk` writes `chunks/{sha256}.json`, `embed_store` reads it; floci only, enrich not built);** the sizes of the first measured run are still open; the erasure matrix (§8.5) already lists every key under the scope's prefix | Ingestion | Built locally, not proven |
| **OQ-21** | **Purge details.** Whether anyone wants a summary event for a tender purge (Tender HLD line 3693 expects an acknowledgement per purge); whether C-I6 is needed after a tender purge | As in §8.2 and §8.3 | Tender, R&G | Open |
| **OQ-22** | **IAM and Tender on tenant erase.** No stated delay between `offboarded` and `TenantMembershipsPurged`; no order for Ingestion's cleanup; whether a tenant id can return; whether the event is also sent for a trial hard-delete (**answered:** yes, a second path, the `trial-cleanup` job, once per hard-deleted `trial_expired` tenant, IAM Org & Membership LLD line 2447, repository `iam-org-membership` commit ba1da02); **Tender's departure plan assumes the derived corpus is encrypted under the tenant key and unreadable (Tender LLD 14110), which Ingestion does not meet** | Handled as in §8.4; the encryption gap is stated **Answered:** a trial hard-delete also sends the event (IAM LLD line 2447); IAM emits from the handler that consumes `TenantOffboarded` so adds no delay (IAM LLD line 2447 at ba1da02, 2454 at 52516af); an offboarded tenant "must onboard as a new tenant" on the paid path (IAM LLD line 597, PAID-1). Trial-path id reuse is not stated. | IAM, Tender, Legal **Lead's answer:** No per-tenant encryption of derived stores at launch. Tender's claim (Tender LLD 14110, Tender HLD §11.6) is to be corrected. Derived data is erased by the purge workflows and verified twice; backups and replicas roll off within 35 days; Legal approves the customer wording; crypto-erase of derived data is revisited with HLD D-28 **Platform's PE-OQ-10 (handoff of 15 December 2026), owner's decision: option (a), which the Lead's answer above already is.** Ingestion keeps decrypt-only access and does not crypto-shred its derived corpus; erasure is deletion by the purge workflows, verified twice, with the ledger replayed after a restore; backups and replicas roll off within the HLD's 30 and 35 days, and bounding them to that is Platform's. Not asked: Legal (the wording of the customer promise). Open: the Tender HLD and LLD sentences stay to be corrected by Tender | Decided (option (a)); Tender correction and Legal wording open |
| **OQ-23** | **Residual copies.** Whether S3 cross-region replication covers Ingestion's prefixes; snapshot life; Qdrant compaction; what Ingestion does in R&G's `DR_MODE`; the locked ledger bucket | Ledger replay from S3 after a restore (§8.6) | Platform | Open |
| **OQ-24** | **Expiry, legal hold, ledger retention.** There is no legal hold at launch; the event's expiry is the only date; the ledger's retention and legal basis | Tender's `TenderDocumentPurged` is the trigger (ID-13); the ledger is kept | Lead, Legal **Lead's answer:** Approve document, tender and tenant erase at launch with the ledger in locked S3, in governance mode until Legal sets retention and legal basis, then compliance mode (irreversible); the Lead names the Legal reviewer | Decided; Legal reviewer open |
| **OQ-25** | **HLD changes this document needs.** The HLD v0.36 already took the queue names `tender-llm-ingestion-q` and `tender-llm-retrieval-q` (lines 2191, 2275) and the workers split (§5.4a, §18.2); what is left: "the source object" in the §5.1 erasure text; the duplicate rule in §6.2; upload in §5.1 (D-8); the Ingestion workers' task queues and Temporal namespace (§5.4a leaves them open; local HLD v0.38 line 829 proposes the Kubernetes namespace); and the other open deviations of §1.2 | One HLD alignment PR at sign-off. The change list is §1.2 itself: each open row's right-hand column is the text the HLD should carry, and its last column is the section that explains it. Peers' own corrections (Tender, R&G) are in the register §8 and §9 | Ingestion | Open |
| **OQ-26** | **Event payloads.** Tender gives no payload table for Ingestion's events (REG §1.2); which id R&G means by `document_id`; the ordering key; the dedup key is the envelope `id` | Payloads proposed in §11.3; `document_id` is Tender's; ordering key `document_version_id` **Settled with R&G:** `document_id` is Tender's logical document id in every payload and in `DocumentPurged`; the integer `document_version` is Tender's `version_number`. | Tender, R&G | Open |
| **OQ-27** | **Role proposals.** Nobody supplies the parsed text to R&G's route R-6 (Tender has no parser; R&G cannot read the text). Tender's LLD expects `DocumentClassificationProposed` from Ingestion (line 8627); this subsystem's HLD and R&G's route R-6 make the proposal a stateless response | Not published; Tender calls R-6 or drops the event (§11.3) R&G's route R-6 takes caller-supplied text of up to 1 MB and the HLD says Tender is its caller (R&G LLD lines 2194, 2662; HLD line 2277), so the text is the caller's to supply; how Tender, which has no parser, gets it is open. | Tender, Lead **Lead's answer:** Ingestion publishes no proposal event; Tender removes `DocumentClassificationProposed` from its consumed list (Tender LLD 8627); at launch roles come from Tender's claim or a person; how Tender gets text for R-6 is a later item for Tender and the Lead | Decided |
| **OQ-28** | **`TenderRestricted` reading.** Tender says Ingestion moves the tender to its own corpus; R&G drives the copy by C-I7 | Ingestion records and acknowledges the event and acts on C-I7 (§11.4) | Tender | Open |
| **OQ-29** | **Test material.** No Tender or Domain Profile container exists; **no real documents are on this machine**, and the scorecard needs 30 to 50 (document §8) | Fixtures from the peers' own documents; a real-document set is requested from Tender and the TL | Ingestion, Tender, TL **Lead's answer:** The TL and Tender supply 30 to 50 documents; Amaan curates the scorecard set and the ten-document fixture set (§18.10); customer-confidential documents stay in a private access-controlled bucket, never in the repository; each owner approves use; synthetic fixtures stand in until then | Decided; documents awaited |
| **OQ-30** | **Superseded data kept until purge.** A deleted successor revives its predecessor only if the predecessor's chunks exist (§6.4); keeping them costs the sum of a document's versions in storage. R&G agreed an earlier text in which Ingestion deletes them (R&G LLD 6758, revision row 2.21) | Keep until purge; `supersede.keep_days` can set an expiry if the Lead prefers cost to revert The HLD says superseded versions "remain addressable for audit" (HLD v0.37 line 293), which supports keeping them; no time limit is set there. | Lead **Lead's answer:** Keep until purge at launch, no time limit yet (S-09 revival needs the data; a limit would need an undesigned re-ingest path); a storage metric for superseded chunks is added; `supersede.keep_days` is set six months after launch from measured growth; R&G is told we deviate from R&G LLD 6758 | Decided |
| **OQ-31** | **Translation (HLD MD-28, D-32, D-33, R-22).** The pipeline is English-only here. There is no translated IR, no chunk marker for translated content and no span alignment. When translation arrives: the original-language IR is kept beside the translated one as the evidence of record (HLD line 1066); translated chunks are marked on the chunk and the original passage is surfaced (R-22); both copies are in the erasure cascade (HLD line 1763); span alignment waits for D-33 | Out of scope now; the position is written so nothing built now blocks it | Lead, Tender **Lead's answer:** Out of scope for launch; when translation arrives the original-language IR is kept as the evidence of record and both copies are in the erasure cascade | Decided |
| **OQ-32** | **Evaluation, release gates and operations.** `llm-eval` does not exist; there are no golden sets or thresholds; the evaluation gate (MD-13), the staging soak, the nightly evaluation and the canary (HLD lines 2676 to 2680) are Platform's pipeline; on-call ownership for ingestion failures is unassigned (HLD D-25, line 2834); audit of administrative configuration changes; evaluation sets must be synthetic or consented (HLD line 331) | Ingestion's part is §18.9 | Platform, Lead, TL **Lead's answer:** The Ingestion team is on call for ingestion pages, including erase failures (AL-6, AL-8), from slice 5; the Lead names the rota; golden sets per language are owned by the Domain Profile owner; Platform creates `llm-eval`; until then the evaluation gate is the parse and chunk fixture checks (PC-1 to PC-7, chunk determinism) | Decided; rota and `llm-eval` open |
| **OQ-33** | **Embedding profile (split from OQ-15).** C-I1 and C-I2 did not return `embedding_profile` or the vector dimension; they do from R&G rev 2.198 (local, not merged). Without it Ingestion cannot create a collection with the right vector size, and nothing enforces that R&G's query profile equals Ingestion's; a mismatch gives plausible but meaningless search with no error | Interim: the profile and dimension come from Ingestion's configuration and are stamped on the generation; R&G is asked to return `embedding_profile` in C-I1 and C-I2, to refuse to query a generation whose profile differs from its own, and a known-answer probe runs after the first store of a generation **R&G session:** R&G sets the profile on generation 1 at creation (interim: its configured profile id; no catalogue exists yet) and returns it on C-I1 and C-I2; dimension, distance, max tokens, instructions and instruction mode come with the catalogue, which the owner, the Lead and the Gateway owner still decide. C-I4 accepting our observed model name and fingerprint: agreed in principle. Not yet in R&G's LLD or code. **R&G's second reply (local branch `fix/rp-retest-batch-1`, commit 7fbd2fc, not merged, not run with us):** C-I1 and C-I2 return `embedding_profile` and `embedding_dimension`, C-I4 takes an optional `observed_embedding_model`, a mismatch gives `409 EMBEDDING_PROFILE_MISMATCH`; the profile `en-nomic-embed-text@1` is proposed; the model choice and the Qdrant layout for a changed dimension are open in R&G (OQ-128). **Earlier (code at 9d88016):** `PlacementResponse` has no `embedding_profile`; the column exists and is `NOT NULL` (`migrations/corpus/0002_corpus_tables.up.sql` line 60) and generation 1 carries a **placeholder** (`index_generation.py` line 15); the real values wait on Platform. | R&G | Agreed in the R&G session; not built |
| **OQ-34** | **Parser sandbox strength.** The process-level controls in §7.3 are the floor; whether the chosen parsers need a user-space kernel or a micro-VM, and whether Platform's nodes allow it, is not known | Decided by a threat review of the parsers chosen by the scorecard; fuzz tests in CI | Ingestion, Platform | Open |
| **OQ-35** | **Bulk retry route.** Runbooks need a bulk retry by reason; I-1 is per document and Tender-only | A list variant of I-1 with the same checks; Tender is asked to allow it | Ingestion, Tender | Open |
| **OQ-36** | **Fairness mechanism.** The Worker Pool's tenant-slot entity serves its own queues; with a separate workers repository (D-2) it is not available to us | Ingestion's own admission check at intake (ID-23) | Ingestion | Closed |
| **OQ-37** | **Qdrant rebuild plan.** Snapshots to S3, or vectors kept per version, or an honest restatement of the 4-hour RTO with a Gateway quota for a bulk re-embed | Open; costs differ by an order of magnitude | Ingestion, Platform, Gateway owner | Open |
| **OQ-38** | **Own deployment and CI/CD for the Ingestion workers** (D-2). We now own what `llm-retrieval-generation-workers` provides for R&G: a Dockerfile with the parse stack, CI jobs and a release tag, a Helm chart with its own secret, ServiceAccount and `ing_activity` role, key-service access only for these pods, recorded replay histories, and the Temporal payload codec and its key (the Worker Pool's ADR-0002 is a security control we must provide ourselves). Our repositories do not exist yet (OQ-2) | Copy the Worker Pool's workflows, chart and CI as the pattern. Our migrations run as a pre-deploy job from `llm-ingestion`, expand then contract. Slice 2 builds the skeleton | Ingestion, Platform | Open |
| **OQ-39** | **Embedding rules and drift** (R&G review notes). R&G's live test of the Gateway embeddings route: the response `model` is the upstream name with no revision or hash; unknown request fields pass through (`truncate_prompt_tokens` cut a prompt from 21 tokens to 3); `input_type` returns 200 and leaves the vector unchanged; input over the limit returns `400`. R&G creates generation 1 with profile `unspecified` and embeds queries from the setting `embed-default` (R&G code, checked) | EM-7 now states the document rules. Proposed: run a fixed-text fingerprint at activation and on a schedule; the catalogue owner pins the model revision; one shared instruction library for both sides. The production model and its limit are undecided **R&G session:** the instruction library is a separate package hosted by R&G; R&G builds the model-name version check with C-I4. **R&G session:** the library is the package `embedinstruct`, hosted in the R&G repository (ID-28); profile fields in ID-27. | Ingestion, R&G, Gateway owner | Open |
| **OQ-40** | **Shared `corpusscope`.** R&G's LLD copies it into three deployables, the Worker Pool pins the whole R&G wheel by tag, and §4.5 plans a vendored copy. R&G's `delete_filter` takes only `document_id` and would delete live sibling versions; `document_version_id` is not an indexed payload field; `ScopeToken.create` is public | Do not fork. Needed from one pinned package: delete, scroll and count filters by `document_version_id`, set-payload for `is_current` by version, `document_version_id` indexed. Until decided, this list is Ingestion's ask **R&G session:** R&G's proposal (`docs/proposal-corpusscope-package.md`) includes our additions: scoped delete (document, tender, tenant), delete by point ids, collection-wide scroll by generation, vector scroll and upsert, and a placement-based system token (option (a): Ingestion has placement from C-I2 and no principal; the token is marked as a system token and refused by every read filter). **R&G session:** the package `corpusscope` is hosted in the R&G repository, tags `corpusscope-vX.Y.Z` from `v0.1.0` (ID-28). | R&G, Worker Pool, Ingestion | Agreed in the R&G session; R&G extracts |
| **OQ-41** | **Versioned read view for the lexical leg.** | **Agreed with R&G:** `ingestion.v_chunk_read_v1`, 18 columns (§4.3.2), `heading_path` as a breadcrumb string, `tender_id` using R&G's sentinels exactly; R&G's acceptance of `schema.name` is merged on its `origin/main` | Ingestion, R&G | Agreed; grant and role names open (OQ-2) |
| **OQ-42** | **One normaliser and the lexical configuration.** We fold Arabic letters when we build the `tsvector`; R&G's `normalise_query` is casefold and whitespace only, so an Arabic query misses folded text. `simple` is a constant on both sides | Stamp the lexical configuration name and the language-configuration version on the chunk or generation; one shared normaliser driven by that version, in the same pinned library. R&G recommends the language configuration as a standalone versioned artefact; the Lead decides its owner (D-13) The HLD (v0.35, merged, TL-approved) says the LLM subsystem owns, authors and serves the language configuration and that the Domain Profile Service neither holds nor proxies it (HLD line 180, §9.3); which LLM deployable authors it is D-13. **R&G session:** the shared normaliser is the package `langconfig` in the R&G repository; Ingestion authors its first English and Arabic content (ID-28); D-13 stays open for the Lead. | Ingestion, R&G, Lead | Open |
| **OQ-43** | **Visibility-changed event.** Hide, restore and role correction publish nothing, so R&G's cache was invalidated only by our C-I6 call; supersession invalidated nothing (R&G LD-38) | **Agreed with R&G:** `DocumentVisibilityChanged` (§11.3) replaces C-I6 once R&G's consumer (built on its local branch, rev 2.199) is merged and run with us; R&G adds it to the `llm-document-rag-q` filter. C-I6 and `c_i6_intent` stay until then | R&G, Ingestion | Agreed; consumer built on R&G's local branch (rev 2.199), not merged |
| **OQ-44** | **`tender_id` and domain-agnostic naming.** HLD §1 says no table, enum, event or schema name may carry vertical vocabulary; MD-18 makes `tender_id` canonical. This document has about 250 lines naming tenders, `tender_id NOT NULL` on `chunk`, a `TENDER` knowledge level, and, per R&G's notes, 9 of 14 event schemas carrying it (not counted here). The Qdrant payload key is shared with R&G, so a rename is simultaneous | Keep `tender_id` for now; decide before the schema is written **Closed:** HLD MD-18, locked, says "`tenant_id` and `tender_id` are the canonical identifiers" (HLD v0.37 line 2772, v0.38 line 2774); the name stays. | Lead | Closed |
| **OQ-45** | **Commercial.** Ingestion has no direct Commercial call. It touches Commercial through Gateway quota (derived from Entitlements), through dedicated queues for enterprise and strict tenants (HLD line 524; R&G's API service reads the Entitlements `dedicated_workflow_queue` grant; the Worker Pool and the Ingestion workers read no Entitlements, and our own starter picks the queue (workers LLD IWQ-1, IWQ-6)), and through the usage feed R&G has not built (R&G OQ-95, OQ-116). Whether parse and OCR are metered per tenant is unstated | None. Fairness (ID-23) treats every tenant alike until the tier is known **Answered in part:** Commercial's HLD v0.48 meters Gateway calls only (`llm_tokens`, `api_requests`; line 1449, CD-40), says the Gateway exposes no reservation API and the LLM Service does not pre-check quota (line 1290), so a quota refusal is a hold; Ingestion is not on the Entitlements read list (Entitlements README line 532). | Lead, Commercial **Lead's answer:** Parse and OCR are not metered at launch; pages parsed and OCR pages are recorded per version on the row, never as a metric label, so they can be metered later without a migration | Decided |
| **OQ-46** | **Shared Domain Profile client.** R&G has a pack client with a Valkey cache (3,600 s) invalidated by `DomainProfilePublished`; we plan our own, pin by version, and do not consume the event. The version is one string in R&G and a compound plus `profile_ingestion_version` here | One shared pack library, one keyspace; align the version shape | Domain Profile, R&G, Ingestion | Open |
| **OQ-47** | **Retention clock and C-I5.** R&G keeps `retention_policies` and C-I5 with no caller, and its LLD says Ingestion holds the 7-year clock; ours says Tender's event is the only date | Tender's event is the one clock; C-I5 gets a named reader or is removed (Ingestion's proposal; R&G LLD 6269 says "not yet agreed") R&G's code and LLD say C-I5 has no caller at launch (R&G LLD lines 1622, 2295), which answers the reader question; the clock is still open (R&G LLD 6269). | R&G, Tender | Open |
| **OQ-48** | **Restore order across Ingestion and R&G.** Both plan a `DR_MODE`; `llm_corpus` is shared, and no document gives the order of a joint restore. **R&G's reply:** `DR_MODE` (`config.py` line 87) stops four destructive sweeps and the tenant purge only; R&G's consumers, relays, routes and readiness keep running during a restore unless an operator stops them. **Agreed with R&G (reply):** while `DR_MODE` is on, R&G's consumers do not poll until our ledger replay ends and the flag is cleared; a message not received waits in the queue and does not count toward the dead-letter limit; **built on R&G's local branch** (rev 2.196, not merged, not run with us). Open: R&G's outbox relays during a restore | One order, written once: Ingestion's ledger replay, then the consistency checks of both, then both flags off | Ingestion, R&G, Platform | Open |
| **OQ-49** | **Repository names.** The Worker Pool repository `llm-workers` serves R&G only. | **Done (TL, per the R&G and Worker Pool coordinator):** GitHub renamed it `llm-retrieval-generation-workers` (the old URL redirects); the Worker Pool handoff R-1 to R-9 is accepted: repository, package `llm_retrieval_generation_workers`, image, chart, Kubernetes namespace, metric prefix `llm_retrieval_generation_workers_` and database login change; the Temporal namespace `llm-generation-<env>`, the queue names and the `generation/` directory do not (R-9). HLD v0.37 (commit b9b2779, merged) names the repositories: lines 809, 2641 and 2649 say `llm-retrieval-generation-workers`; the namespace is proposed and Platform confirms (line 809). The Worker Pool's rename pull requests (rename #10, re-pin #9) are merged (Worker Pool LLD rev 0.21, commit 3b1a7e1). Our own cites use the new name from rev 0.11. Some Worker Pool documents still say the decision is "not yet written down" (their owner) | TL, Worker Pool owner | Decided; written in HLD v0.37 |
| **OQ-50** | **Envelope `source` and `actor` value.** §11.2 writes `llm-ingestion-service`, which is no longer a repository name (D-9, HLD v0.37). HLD v0.37 line 2639 says R&G's repository name is the envelope `source` of the events R&G publishes (R&G's constant is `llm-retrieval-generation`, `contracts.py` line 40); no document states the rule for Ingestion. R&G's source reads no `source` value on events it consumes (searched at 9d88016; not re-run at 7fbd2fc); Tender's consumers were **not** checked | **Decided by the owner:** `llm-ingestion`, the repository name, the same rule as R&G's; §11.2 and `api/asyncapi.yaml` line 145 are changed; no event is published yet | Ingestion owner; Tender (consumer) to confirm it reads no `source`; TL | Decided; Tender has not yet confirmed it reads no `source` |
| **OQ-51** | **Observability deliverables that cannot be built yet (the Enterprise Platform Observability Standard, 17 December 2026).** The standard asks for dashboards, alert rules, recording rules, SLO definitions, HPA metric references, runbooks and a metrics inventory. The inventory (`make metrics-inventory`), the metric registry and the CI linter are done (`docs/observability/`, `make metrics-lint`). The rest are not: there is no cluster, no Helm chart (A0.11) and no Prometheus to load rules into, so a rule file could not be tested and an empty one would be a placeholder. | **Position:** write each when the thing it needs exists, using the names in `docs/observability/metric-registry.md` and the alert-to-metric map there: alert rules for AL-1 to AL-11 and the SLO files with the chart (A0.11, A5.9); the HPA reference with the KEDA scaler (workers LLD IOQ-9); runbooks RB-1 to RB-8 after the alerts and the sweeps (A8.4); a scrape from a real pod proves A0.10. Registry requests: none (no `platform_*` or `llm_*` name is proposed here). | Platform (cluster, chart, Prometheus); Ingestion (rules, runbooks) | Open. *Blocks* A0.11, A5.9, A8.4 and the pod-scrape proof of A0.10; blocks no build slice. |
| **OQ-52** | **Metrics that wait on stages or libraries not built.** Messages received, processed, failed, published and duplicated, the outbox and dead letters are Tier 1 (`platform_*`), owned by `eventcommon`; several are still `proposed` in the registry. The consumer loop (A1.1) and the relay (A1.8) that would emit them are not built. The Tier 3 stage, parse, embed, verify, erase and visibility-lock metrics of §15.2 are declared only when their stage exists, and `indexed_unnotified` waits for its sweep. `platform-fastapicommon` 0.10 is additive and the key library needs it: the pin moved to `>=0.10.0,<0.11` on 22 December 2026. | **Position:** emit the Tier 1 names through `eventcommon` when A1.1 and A1.8 are built, and add each Tier 3 metric with its stage, in `infrastructure/observability/metrics.py` and the registry document together (the architecture test fails if they differ). Widen the pin with the key-client slice (A2.2), not before. | Ingestion; Platform (ratifies the proposed `platform_*` names) | Open. Blocks no slice; the alerts that read them wait with OQ-51. |
| **OQ-53** | **`read_placement` for a collection R&G has already dropped, with no placement saved.** R&G answers `404` and nothing is saved, so the step raises `Hold(rg_unavailable)` on every retry and the erase never finishes (a stuck erase: the day-5 alert of AL-8 is the only signal). Found by the security review of engine 0.3.0 | **Not changed.** The engine cannot tell "R&G dropped the row" from "the physical collection is gone": a dropped R&G row does not by itself prove the Qdrant collection holds no points, and without a placement no filter can be built. Proposed fix, for R&G and the owner to confirm: R&G states what a dropped collection leaves in Qdrant; if its `physical_collection` is always deleted with the row, `read_placement` may record an empty placement for that id and `verify` counts it as zero. Until then the hold stands and the runbook names it | R&G, Ingestion | Open |
| **OQ-54** | **The erase steps do not check that no ingest workflow is still open.** `list_open_work` only lists; `fence_and_hide`, `delete_points` and `delete_rows` do not refuse while a `received` or `parsing` version of the scope exists. The order "cancel, then wait for every id to close" is the Ingestion Workers' (Ingestion Workers LLD §6.3, IWE-3); the engine trusts it. Found by the security review of engine 0.3.0 | **Not changed.** Proposed fix: `delete_rows` and `ledger_and_publish` run the same `open_ingest` query as `list_open_work` (`engine_repo.py`) and raise `Hold` when it is not empty, as defence in depth; and the contract says the cancel-then-wait order is the caller's. A design change to the erase steps' result, so it waits for the owner | Ingestion | Open |
| **OQ-55** | **`ledger_and_publish` refuses with the hold `unclassified`.** An erase whose recount is not zero holds with `unclassified` (`erase.py`; `supersede_after_cancel` does the same). Found by the security review (low) | **Checked, no change:** `unclassified` is on the closed list of §22.3 and alerts at once, which is wanted for a recount that disagrees with a workflow that has already verified. A dedicated code such as `erase_incomplete` would add a hold reason the owner closes by decision (ID-36); not added | Ingestion | Open (the owner may close it) |

### Sign-off register

| Role | Name | Reads | Decision | Date |
|---|---|---|---|---|
| Owner | Amaan | end to end | Submitted | not yet |
| Reviewer | Amaan (Ingestion owner), D-0 | end to end; findings closed | | |
| Approver | Amaan (Ingestion owner), D-0 | decision pack of the open choices | | |
| Peer: Tender | Haroon | §7.1, §10.2, §11, §21.1 | | |
| Peer: R&G | R&G owner | §4.5, §5, §6.4, §10.3, §21.2 | | |
| Peer: IAM | Sharmila | §8.4, §21.5 | | |
| Peer: Gateway | Gateway owner | §7.6, §21.3 | | |
| Peer: Domain Profile | Vijay | §7.5, §21.4 | | |
| TL: parsing stack | Vijay | §7.3, §18.8, §21.7 | | |
| Peer: Worker Pool | to be named | §9 | | |
| Peer: Platform | to be named | §4.7, §8.6, §14, §16, §17 | | |

---

## 20. Data Lifecycle and Compliance

### 20.1 What Ingestion holds

| Data | Store | Contains customer content | Retention | Erased by |
|---|---|---|---|---|
| Version metadata | `document_version` | no content; ids, hashes, role; key material nulled at purge | shell kept after a document purge; deleted with the tender or tenant | §8.2 to §8.4 |
| Chunks (text, lexemes) | `chunk`, Qdrant payload | **yes**: document text | until the version's purge (superseded versions too) | §8.2 to §8.4 |
| Vectors | Qdrant | derived from content | same | same |
| Parse intermediates and OCR cache | S3 | **yes** | 180 days (IR), 7 days (OCR cache), or until purge | same |
| Quarantine rows, events, logs | Postgres, queue | no content (INT-8) | with the version | with the version |
| Erasure ledger | Postgres, locked S3 | no content; ids, counts, times | kept (it is the evidence) | not erased (OQ-24) |

### 20.2 Retention and erasure

The HLD's default retention is 7 years (HLD §5.1). A deleted version is hidden at once and kept until Tender purges it; only then are the chunks, vectors, lexical entries, caches and derived summaries erased and `DocumentPurged` sent. Tender owns the clock (ID-13). Tenant erasure follows IAM's offboarding event (§8.4). Backups, replicas and retained object versions are not reached by a live delete; the position and its limit are stated in §8.6.

### 20.3 Scheduled work

Sweeps of §13.4 only. The collection retention sweep (C-I5) has no caller at launch.

---

## 21. Integration Details

Each table repeats only what Ingestion depends on; the full contract, with the peer's version and line, is in `docs/contracts-register.md` (REG).

### 21.1 Tender

In: eight event types on `tender-llm-ingestion-q` and `POST /internal/reindex/{document_version_id}` (5 s, no retry; Tender maps `409` and `5xx`), Tender LLD v0.17 §6.2.2, §16.11, REG §1.1. Out: six event types on `llm.document.events` to `llm-document-tender-q`, Tender LLD §6.2.2.13, REG §1.2. Read: Tender's recovery read of versions by state, I-3, Tender LLD 14179. Differences that wait for Tender: key handover (OQ-8), duplicates, `DocumentClassificationProposed`, payload schemas, the role-correction echo, derived-corpus encryption, and Tender HLD's per-purge acknowledgement (REG §1.3, §1.4).

### 21.2 Retrieval and Generation

Ingestion calls C-I1 resolve or create (R&G LLD 2292, 2977), C-I2 read placement (2293), C-I4 first activation (2294, 3028, 6216), C-I6 purge epoch after a hide, restore or role correction through `c_i6_intent` (2296, 3048) and C-I8 promotion result (2298, 3050). R&G calls C-I7 and C-I10, hosted here as I-6 and I-7 (2297, 2299). C-I3 and C-I9 are not used now and C-I5 has no caller (2301, 2295). R-6 `POST /api/v1/classification/propose` is R&G's, not Ingestion's (2245). `DocumentPurged` goes to R&G on `llm-document-rag-q`, once per collection (4411; REG §2.3). R&G reads `ingestion.chunk` for the lexical leg, with the `simple` configuration of §4.3.2 (R&G repository `lexical.py` lines 3 to 8). R&G's built contract (`docs/swagger/swagger.json`, `api/asyncapi.yaml`) was read for the shapes (REG §2).

### 21.3 Model Gateway

`embed` class through the Gateway, an embeddings-style route (`aigw.yaml` lines 74 to 84), 120 s route timeout; the model is a profile and must equal R&G's query profile; quota is dispatch-only and every call counts, including `embed`; work this subsystem starts itself is attributed to the platform; `x-tenant-id` and `x-residency-mode` are forwarded. OCR has no class (OQ-4). Source: HLD §5.3 and the route files in the R&G repository (REG §5). Embedding runs on the Gateway's batch node group, which is spot-capable and scales to zero (HLD lines 1124, 2546); its capacity belongs to Platform (D-3).

### 21.4 Domain Profile Service

`GET /api/v1/internal/tenants/{tenant}/domains/tender/profile?version=` returns the whole pinned profile; `?held_version=` returns the latest or `304`; 500 ms, one retry; a pinned `404 PROFILE_VERSION_NOT_FOUND` is a hold in Ingestion's use. The route, the query forms and the 500 ms figure are Tender's (Tender LLD 13124 to 13131; REG §6). That Ingestion reads `taxonomy` and `ingestion_policy` and records the version on every chunk is this document's reading of the profile's purpose, not a statement in Tender's text; the body shape is not written by its owner (OQ-19).

### 21.5 IAM

`TenantMembershipsPurged` only, on `iam.membership.events` (SNS topic `iam-membership-events`), subscription filter on `EventType`, queue policy with `aws:SourceArn` (IAM `api/asyncapi.yaml` lines 616 to 621, 715, 712 to 722, 2275 (message), 710 (Ingestion queue); head 52516af; REG §3).

### 21.6 Worker Pool and Platform

| Item | Contract | Source |
|---|---|---|
| Engine | Imported by pinned tag; no SQL or `temporalio` in the engine | Worker Pool LLD WD-1 to WD-4 (lines 281 to 284) |
| Placement | Separate repository and deployment for the Ingestion workers (D-2); Worker Pool I-1 answered "no" | TL decision, reported; Worker Pool LLD D-4 line 1472, I-1 line 1523 |
| Browser events | I-2: none published | Worker Pool LLD I-2, line 1573 |
| Namespace | `llm-ingestion`, environment form open | HLD §5.7; Worker Pool LLD WE-1, WE-2 |
| Sizing | Service 2 to 6 on request rate; ingest workers 2 to 10 on queue depth, erase workers 1 to 2 (WK-9) | HLD §17.1, WK-9 |
| Repository | `llm-ingestion` (service, engine, migrations; decision A2); created on GitHub on 10 December 2026 with no code; `llm-ingestion-workers` holds the workers LLD | HLD v0.37 §18.2 says `llm-ingestion` (agrees) |

### 21.7 Parsing tools

Source: `~/Downloads/document-parsing-tools.md` (free column of its §1), a general-knowledge comparison written without web access; every name, licence and benchmark is to be verified (D-12, ID-22).

| Layer | Free and open-source candidates | Note |
|---|---|---|
| File-type detection | Content-based file-type detectors | |
| Word | Native Word readers; a layout parser | |
| Excel (bills of quantities) | Native Excel readers | A reader of the legacy `.xls` format is not used: HLD line 1043 rejects it |
| Email | Native email readers | email files are `no_lane` now (§7.3) |
| Digital PDF text | Native PDF text extractors | |
| PDF layout and tables | Layout-model parsers (one is AGPL) | HLD keeps a layout parser off the live path |
| Scanned pages | Free OCR engines | The classic engine without table structure is excluded by HLD line 1045 |
| Hard pages | Self-hosted vision models | |
| Drawings: PDF text and title block | A PDF text extractor, an OCR engine (one common PDF library is AGPL) | |
| Drawings: CAD, BIM, symbols | CAD and BIM readers (one LGPL), an object-detection toolkit (AGPL), a vision model | not built now |

---

## 22. Appendix — Error Taxonomy

Errors are RFC 9457 problems through `fastapicommon`, with an upper-snake `errorCode`.

### 22.1 HTTP codes

| HTTP | Code | Description | Returned by |
|---|---|---|---|
| 400 | `VALIDATION_FAILED` | Path, query or body malformed | all routes |
| 401 | `UNAUTHORIZED` | `x-tenant-id` absent, repeated or not a uuid | all routes |
| 404 | `NOT_FOUND` | Absent or not this tenant's | I-1 to I-5, I-7, I-8 |
| 409 | `VERSION_NOT_QUARANTINED` | Re-index of a version that is not quarantined | I-1 |
| 409 | `REINDEX_IN_PROGRESS` | A request is `pending` or `running` | I-1 |
| 409 | `DOCUMENT_DELETED` | Retry or re-index of a deleted or purged version | I-1 |
| 409 | `MIGRATION_CONFLICT` | Another migration is open for the same source and target | I-6 |
| 503 | `DEPENDENCY_UNAVAILABLE` | Database, Qdrant or key service unreachable | all routes |

### 22.2 Quarantine reasons

One row per `(reason, stage, cause)`; class in brackets: D document, C contract, P platform. Remediation: `replace_source`, `supply_role`, `retry_later`, `contact_support`.

| Reason | Stage | Causes | Class | Remediation |
|---|---|---|---|---|
| `unsupported_format` | intake, parse | `legacy_format`, `no_lane` | D | replace_source |
| `size_exceeded` | intake | `over_limit` | D | replace_source |
| `virus_scan_failure` | intake | `infected` (alerts), `scan_inconclusive` | D | replace_source, contact_support |
| `out_of_taxonomy` | intake | role not in the taxonomy | D | supply_role |
| `empty_extraction` | parse, chunk | `near_empty_yield`, `zero_chunks` | D | replace_source |
| `parse_timeout` | parse | `stage_timeout`, `workflow_timeout` | P | retry_later |
| `embed_failure` | embed | `retry_exhausted`, `model_version_mismatch`, `invalid_vector`, `token_limit_exceeded`, `gateway_contract_violation` | P, C | retry_later, contact_support |
| `store_failure` | store | `retry_exhausted`, `db_rejection`, `verify_shortfall` | P | retry_later |
| `collection_contract_violation` | intake, store | `unknown_409_code`, `http_4xx`, `unknown_status`, `collection_slot_unavailable`, `collection_not_provisioned`, `malformed_placement`, `unexpected_status` (a `200` or `201` whose status is not `active` or `provisioning`) | C | contact_support |
| `collection_purging` | intake | R&G answered `410`: the tender or tenant is being purged | P | none (the purge removes it) |
| `input_contract_violation` | intake, parse | `role_absent`, `version_key_conflict`, `tenant_mismatch`, `size_mismatch`, `plaintext_hash_mismatch`, `key_row_id_invalid` | C | contact_support |
| `limit_exceeded` | parse | `page_cap`, `decompressed_bytes`, `expansion_ratio`, `child_time`, `child_memory` (SEC-18) | D | replace_source |
| `stage_failure` | any | `stage_timeout` (a timeout of a stage other than parse, after its attempts), `corrupt_file`, `password_protected`, `source_unavailable`, `source_decrypt_failed`, `hold_timeout`, `dlq_drained`, `unclassified` | D, P | per cause |

`role_missing` and a stored `retry_count` are dropped: an absent role is `input_contract_violation` / `role_absent`; the count is computed. `staging_hash_mismatch` is Tender's own reason and never reaches Ingestion.


### 22.3 Hold reasons (closed list)

*Decided by the owner, 10 December 2026 (ID-36).* `hold_reason` is stored on the row, returned by I-2 and used as a metric label, so the list is closed. A code not in it is a defect: it ends as `unclassified` and alerts. Exempt means the hold is not counted against the liveness bound (ST-2).

| Hold reason | Exempt from the liveness bound | Typical stage |
|---|---|---|
| `collection_frozen` | yes | `resolve_collection` |
| `tenant_collection_unresolved` | yes | no longer raised: kept for rows already held (§7.2) |
| `admission` | yes (ID-23) | before the first stage |
| `rg_unavailable`, `scope_store_unavailable` | no | `resolve_collection`, `embed_store` |
| `key_service_unavailable` | no | `intake_checks`, `parse` |
| `key_access_denied` | yes | `intake_checks`, `parse`: the key service refused the credential (a kill-switch, a policy edit, an expired entitlement); the document waits, alerts at once and is never quarantined as `hold_timeout`. Decided 17 December 2026 (workers LLD IOQ-16); **mapped and tested** (`infrastructure/decrypt.py`: a real `403` of the dev OpenBao for a token whose policy lacks the key), not yet raised by a running process |
| `source_throttled` | no | `intake_checks`, `parse` (S3 throttled or briefly down; not the quarantine cause `source_unavailable`) |
| `ocr_unavailable`, `gateway_quota`, `residency_capacity` | no | `parse`, `embed_store` |
| `profile_unavailable` | no | `intake_checks`, `enrich` |
| `qdrant_unavailable`, `database_unavailable` | no | `embed_store` |
| `dependency_paused` | no | any |
| `retries_exhausted`, `unclassified` | no | any (`unclassified` alerts at once) |

### 22.4 Refusal codes of `erase_should_proceed` (closed list)

*Decided by the owner, 18 December 2026 (the recommendation of the Ingestion Workers LLD hand-over).* `EraseDecision.code` is set only when `decision` is `refuse`. A refusal is a result and not a hold (§9.2): the workflow ends `refused`, deletes nothing and alerts, and the tenant stays refused by the registry (ID-38). The codes are not hold reasons and are not stored; they are not metric labels either, so this list is closed by the engine and not by §22.3. Built in engine 0.3.0 (`src/ingestion/engine/erase.py`, `iam_decision`); the model field `code: str | None` is already in `engine/api_snapshot.json`, so naming the codes here moves no version.

| Code | When | IAM answer |
|---|---|---|
| `iam_unreachable` | The last of up to 3 tries got no HTTP answer at all (silence and `5xx` are retried; any other answer is not) | none (timeout or refused connection) |
| `iam_denied` | IAM refused the engine's identity | `401`, `403` |
| `iam_error` | Any other answer that is not `200` and not `404` with `errorCode` `TENANT_NOT_FOUND`: a bare `404` (the client reports it as `502`), `5xx` after the retries, `400` and the rest | everything else |
| `iam_not_configured` | `IAM_BASE_URL` is not set on this process, so the gate cannot ask | not asked |

`200` (IAM still knows the tenant) is `wait`, not a refusal: the workflow sleeps 600 s and asks once more; a second `200` ends `refused` (ID-38).

---

## 23. Appendix — Decision Register

Every decision has a source and an approver. *Proposed* means the approver has not decided. Nothing in this register is signed.

### 23.1 Scope decisions (scope page §5)

| # | Decision | Position here | Source | Approver | Status |
|---|---|---|---|---|---|
| D-0 | Reviewer and approver of this LLD | Amaan, the Ingestion owner, is reviewer and approver (replaces the proposal of the Lead as approver and a peer reviewer from Worker Pool or R&G). The author is also reviewer and approver, so the review is not independent | Named by the owner | Amaan | Decided by the owner |
| D-1 | Rewrite instead of repair | Rewrite (this document) | Scope page §2 | Lead | Proposed |
| D-2 | Who owns the Ingestion workflows | Activities' engine here; workflow definitions and thin wrappers in a **separate Ingestion workers repository and deployment** (`llm-ingestion-workers`, created, HLD v0.37 line 2638), pinned to our engine tag; not shared with `llm-retrieval-generation-workers`, which serves R&G only | decided by the TL (Vijay); HLD v0.36 §5.4a and §18.2 (PR #8, merged by the TL); Worker Pool LLD D-4, I-1 (rev 0.23 local, 0.21 merged; both still call the TL decision unwritten) | TL (Vijay), Lead | Decided by the TL; written in HLD v0.36 (PR #8) |
| D-3 | Who owns embedding serving and capacity | Ingestion is a client of the Gateway `embed` class; **Platform owns the GPU fleet, its capacity and its cost.** Ingestion owns the benchmark (OQ-5) and sends Platform a sizing request built from the measured numbers; no fleet is sized before the benchmark | HLD §5.3, §6.7 | Lead, Platform | Decided (Lead's answer sheet, rev 0.9) |
| D-4 | Tender's handover contract | Adopt Tender LLD §6.2.2 and §16.11 | Tender LLD v0.17 | Tender, in writing | Proposed |
| D-5 | Erasure at launch | Document, tender and tenant erase at launch; expiry is Tender's event | HLD §5.1; Tender LLD 8531 | Lead, Legal | Decided (Lead's answer sheet, rev 0.9) |
| D-6 | Index generations | C-I4 for first activation only; never C-I3 or C-I9; campaigns later | R&G LLD 1613, 6216 | Lead, R&G | Decided (Lead's answer sheet, rev 0.9) |
| D-7 | Restricted-tender promotion (C-I7, C-I8, C-I10) | **Out of launch, unless R&G confirms in writing that C-I7, C-I8 and C-I10 are needed at launch.** A tender restricted before its first document is served by C-I1. A tender restricted after documents exist stays in shared placement, where R&G's authorization switch still applies. Tender is told in writing (REG §7). **R&G's position goes to the TL: access control does not need promotion at launch, physical isolation does; not agreed until he signs**. §10.3 is kept as the later design | Tender LLD 8158; R&G LLD 2297 to 2299 | Lead, R&G | Decided (Lead's answer sheet, rev 0.9) (changed from the earlier position) |
| D-8 | Upload | Tender owns it; amend HLD §5.1 | Tender LLD §7.2.19 | Lead, Tender | Decided (Lead's answer sheet, rev 0.9) |
| D-9 | Repository and namespace | Repositories `llm-ingestion` (the service) and `llm-ingestion-workers` (the workers); Kubernetes namespaces `llm-ingestion` (service) and `llm-ingestion-workers` (workers), **one namespace per service, not shared with R&G** (ID-37); Temporal namespace `llm-ingestion-<env>`; event `source` is `llm-ingestion` (OQ-50); Platform provisions all (OQ-2). The word `llm-ingestion` is also our repository and a task queue: write "Kubernetes namespace" whenever the namespace is meant | HLD §5.1, §18.2 (HLD v0.37 lines 392, 734, 755 say shared `llm-rag`; R&G's local, unmerged HLD v0.38 fixes them with four proposed namespaces, lines 392, 734, 755, 809, 829; queue names are still open, line 836) | Platform, Lead | Decided (Lead's answer sheet, rev 0.9); namespace split agreed with R&G (ID-37), names proposed until Platform confirms |
| D-11 | Role proposals | Not published; the capability is R&G's route R-6; Tender calls it or drops the event | HLD §6.6; R&G LLD 3585; Tender HLD 3707 | Tender, Lead | Decided (Lead's answer sheet, rev 0.9) |
| D-12 | Parsing stack | Free and open source, self-hosted; no paid or cloud parsing, even as a fallback; tools chosen by the scorecard | `document-parsing-tools.md` §3, §5, §6, §8; the owner's report of a TL discussion (not written) | TL (Vijay), Lead | Decided (Lead's sheet L14); the owner reports the TL signed the Lead's sheet, the signature is reported, not seen (the signed copy is not in this repository) |
| D-13 | Language configuration | Ingestion authors it (normalisation, analyzers) as a standalone versioned package that R&G hosts and both sides import (R&G coordinator decision, the TL may override) | HLD v0.36 §9.3; R&G review notes | Lead | Decided (Lead's answer sheet, rev 0.9) |

### 23.2 Design decisions

| # | Decision | Reason and source | Approver | Status |
|---|---|---|---|---|
| ID-1 | Layers `domain` ← `application` ← `infrastructure` / `presentation`, shared libraries only, an AST architecture test | R&G pattern (R&G repository `tests/architecture`); HLD §5.1 | Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-2 | The engine here has no `temporalio`; the Ingestion workers repository wraps it | Worker Pool LLD WD-1 to WD-4 as the pattern; D-2 | TL (Vijay), Lead | Decided with D-2; written in HLD v0.36 |
| ID-3 | The primary key of `document_version` is Tender's `document_version_id` | Tender maps every event by it (Tender LLD 8628) | Tender | Proposed |
| ID-4 | The wrapped data key is stored from the event and unwrapped on use; the stored copy is nulled at purge | Tender LLD 8472, 9772 | Tender, Platform | Proposed |
| ID-5 | ~~A tenant-level version is held, not dropped, until R&G offers a route~~ **Superseded by §7.2:** R&G's C-I1 accepts the `TENANT_WIDE` sentinel (R&G's reply of 15 December 2026), so a tenant-level version is indexed into the tenant collection and is not held | R&G LLD 3005; Tender LLD 9773 | R&G | Superseded |
| ID-6 | One point-id formula with the generation in it | R&G LLD IG-4 (1613, generations do not overwrite each other), 6089 | R&G | Proposed |
| ID-7 | The role is copied, never classified here | HLD §6.6 line 1102; R&G LLD 3585 | Tender, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-8 | Parse reuse is off; a Tender-flagged duplicate copies the original's IR and writes its own chunks. **Deviates from HLD §6.2 lines 1009 to 1010, Tender LLD 924 and Tender HLD 3742** | Independent erasure and revival per version; R&G fusion collapses identical chunks (R&G LLD 2022); Tender LLD 9678 | Lead, Tender | Decided (Lead's answer sheet, rev 0.9) |
| ID-9 | The embedding model is a Gateway profile; the dimension comes from the generation | HLD §6.7 line 1126; R&G LLD 1587 (profile on the generation row), 3073 (dimension in the profile record) | Lead, Gateway owner | Decided (Lead's answer sheet, rev 0.9) |
| ID-10 | One visibility rule under a per-document lock; a superseded version keeps its data until purged and can revive — **Lead: keep until purge, no time limit at launch**; a storage metric for superseded chunks is added and `supersede.keep_days` is set six months after launch from measured growth; R&G is told we deviate from R&G LLD 6758 | R&G LLD 2022 (hide before show); R&G LLD 2034 and 6758, revision row 2.21 (R&G expects Ingestion to delete a superseded version's chunks and requires nothing of that step; we deviate, deviation 11); Tender LLD 9598, 9600: latest live version listed; searchable only when Indexed | Lead, R&G | Decided (Lead's answer sheet, rev 0.9) |
| ID-11 | A busy or down dependency is a hold; a bad file or contract is a quarantine | HLD §6.9; Tender LLD 9679 | Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-12 | No BYPASSRLS role; sweeps bind each tenant in turn and list tenants from `tenant_registry` | R&G LLD 348 | Platform | Proposed |
| ID-13 | Tender owns the purge clock; Ingestion erases on its event | Tender LLD 8531, 8536 | Tender, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-14 | A durable erasure ledger in locked S3, replayed after any restore | Tender LLD 14179; HLD line 2495 states only that backups are not reached (the ledger is this design) | Platform, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-15 | `DocumentPurged` carries every key set and is sent once per collection; none without one | R&G LLD 4423; Tender LLD 8628; R&G `api/asyncapi.yaml` 748 | Tender, R&G | Proposed |
| ID-16 | Tender's route keeps Tender's path; Ingestion's own routes use `/api/v1/internal/` | Tender LLD 13107; R&G convention | R&G | Proposed |
| ID-17 | No browser events from Ingestion | Worker Pool LLD I-2 | Worker Pool | Proposed |
| ID-18 | Ingestion acts on C-I7, not on `TenderRestricted` | One writer of placement (R&G LLD COL-3, line 1495) | R&G, Tender | Proposed |
| ID-19 | A `purged` tenant stays in `tenant_registry` and is never ingested again | A late event must not recreate a tenant (§8.4) | IAM, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-20 | Ingestion calls C-I4 for a collection's first activation only | R&G LLD 1613, 3093, 6216 | R&G | Proposed |
| ID-22 | The parse stack is free and open source and self-hosted; roles are fixed and tools are chosen by a scorecard on real documents; AGPL tools wait for Legal | `document-parsing-tools.md` §3, §6, §8; HLD MD-06 | TL (Vijay), Lead, Legal | Decided (Lead's answer sheet, rev 0.9) |
| ID-23 | Admission control at intake: a per-tenant limit on concurrent parsing and queued scanned pages; round-robin across tenants (deferred, §17.3); an admission hold is not a liveness hold | Enterprise review (SRE, Security, Architecture); Worker Pool LLD 1040 to 1064 for the idea | Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-24 | Restore mode: while on, sweeps J1, J2, J3, J6 and erase starts are off and only the ledger replay runs; a post-restore consistency job turns it off; the outbox relay publishes nothing while it is on (owner, 15 December 2026; not built); the shared restore order is in §17.8 (owner, 16 December 2026) | Enterprise review (SRE); R&G LLD 18.9 | Platform, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-25 | The datastore is PostgreSQL 19, the same major version as Tender's HLD and R&G's local stack; Ingestion and R&G share `llm_corpus`, so they move together — **Conditional on a slice-0 check that RDS, PgBouncer and `pgcommon` support it; if a check fails, use the version R&G runs.** Parse and OCR are not metered at launch (OQ-45) | `tender_hld 10.md` lines 600, 6187; R&G `docker-compose.yml` line 16 | Platform, Lead | Decided (Lead's answer sheet, rev 0.9) |
| ID-26 | Tenant purge soaks before it deletes: the registry refuses new work at once, the erase workflow waits `tenant.purge_soak_days` (3 by default, inside R&G's 7 so C-I2 still resolves) and then deletes. A forged or replayed `TenantMembershipsPurged` must not destroy a corpus irreversibly; R&G already soaks (EVT-15) | IAM's read route I-17 (`plan-context`) verifies a tenant before a delete (ID-38; IAM admits Ingestion), but it answers `404` for an offboarded tenant (soft-deleted, `FindByID` filters `deleted_at IS NULL`; cached up to 600 s), so "404 means gone" or a new read that sees offboarded tenants is needed (`open-items/iam.md` I4; IAM origin/main c26e05f); R&G review notes 8 December 2026; R&G LLD EVT-15 (4520) and line 5074 | Lead, Legal | Decided (Lead's answer sheet, rev 0.9) |
| ID-27 | The embedding profile record carries: profile id and version, expected upstream model name, dimension, distance metric, normalisation flag, maximum input tokens, truncation policy ("none"), document instruction text and instruction mode (`prepend` or native). R&G sets the profile on generation 1 at creation and returns it on C-I1 and C-I2. The values wait on Platform and the Gateway owner | R&G session, decision D17 of the R&G coordinator (the TL may override) | R&G, Lead, Gateway owner | Agreed in the R&G session |
| ID-28 | Three shared packages are hosted in the R&G repository, tagged `corpusscope-vX.Y.Z`, `embedinstruct-vX.Y.Z` and `langconfig-vX.Y.Z`, the first tag `v0.1.0` of each: `corpusscope` (filters, writer, token, payload constants), `embedinstruct` (the embedding instruction library) and `langconfig` (normalisation and analyzers, authored by Ingestion, first English and Arabic content in Ingestion's build). Order (R&G `docs/coordination-register.md` D18, read): the R&G pull request merges and `engine-v1.7.0` is tagged; the interim profile on C-I1 and C-I2; `corpusscope-v0.1.0`, tagged before any engine tag that depends on it; `embedinstruct`; `langconfig`, whose first English and Arabic content Ingestion produces; the visibility consumer in R&G. **`corpusscope`, checked 16 December 2026:** the tag `corpusscope-v0.1.0` exists on origin (annotated, at `c0ca3be`), and our vendored copy equals it apart from import lines (compared file by file). The tagged package installs standalone from git over ssh and imports, with `qdrant-client>=1.9` as ours, but it ships no `py.typed` (switching would lose mypy coverage of every `corpusscope` call) and CI would need git access to R&G's private repository. We keep the vendored copy until R&G ships `py.typed`. **Owner's decision, 15 December 2026 (the TL not consulted): `embedinstruct` stays and becomes real.** R&G moves `EmbeddingProfile` and its catalogue file into it (standard library only) and tags it; R&G imports it from there; Ingestion pins the tagged package instead of parsing a fixture copy of R&G's catalogue (`tests/data/rg-embedding-profiles-c0ca3be.json` today, taken from merged `c0ca3be`, which also carries `model_digest` and `tokenizer`, now read by `parse_profile`). The package is built in R&G's PR #47 (`f511393`, not merged, no tag yet), so nothing is pinned until the owner merges and tags, so index and query use one source of the instruction prefixes. R&G's C-I1 and C-I2 return only the profile id and dimension, so the instructions, expected model and tokenizer can come only from the catalogue | R&G session, decision D18 of the R&G coordinator (the TL may override) | R&G, Lead | Agreed in the R&G session |
| ID-29 | Ingestion owns `ingestion.v_chunk_read_v1` and grants SELECT on it to R&G's `rag_app` **and `rag_activity`** (agreed with R&G, RG-A5.1: the workers' engine retrieves inside the activity as a member of `rag_activity`; R&G sets `LEXICAL_CHUNKS_TABLE` to the view in both charts, its code default stays `document_chunks` for local use; the grant is not verified: R&G's roles migration grants only on schema `public`, so our migration also grants `USAGE` on schema `ingestion`); login names and the creation order are Platform's (OQ-2) | R&G session, decision D19 of the R&G coordinator (the TL may override) | Platform, R&G | Agreed in the R&G session |
| ID-30 | Source objects are read exactly as Tender specifies (AES-256-GCM, 8 MiB parts, sealed part = ciphertext + 16-byte tag, 12-byte nonce of four zero bytes and the big-endian part number from 1, no associated data, no last-part marker), the data key is unwrapped through the transit engine with Tender's context, the `HEAD` length is checked against the format, and the whole-plaintext byte count and SHA-256 are checked before anything is committed | Tender's written reply, `~/Downloads/2026-12-09-tender-llm-reply.md`, section Ingestion (9 December 2026; the TL may override) | Tender, Platform | Agreed by Tender in writing; Platform's grant pending |
| ID-31 | Two Ingestion worker deployments in the `llm-ingestion-workers` repository: `llm-ingestion-workers-ingest` on task queue `llm-ingestion` (ingest, re-index, promotion) and `llm-ingestion-workers-erase` on `llm-ingestion-erase` (erasure only), each queue with a control queue; Kubernetes namespace `llm-ingestion-workers`; Temporal namespace `llm-ingestion-<env>` (the Lead's sheet calls this decision ID-27; here ID-27 is the embedding profile record) | Erasure must not wait behind a long parse (WK-5, WK-9, AL-8); Ingestion workers LLD LI-2, IWQ-2 and its §5.3 | TL, Lead, Platform | Decided (Lead's answer sheet L1, A2) |
| ID-32 | Ingest pods have no S3 delete; they delete Qdrant points only by point id inside a version that has not completed its store (store step 6 tail trim, `quarantine_version`, `supersede_after_cancel`); the erase worker keeps all other deletes (WK-10) | R&G coordinator decision, the TL may override; least privilege (workers LLD LI-7) | TL, Platform | Decided by the owner |
| ID-33 | A tender or tenant erase runs no fence (E-1); `fence_and_hide` is document scope only. A tenant erase cancels ingest, re-index and promotion workflows and waits for open document and tender erases without cancelling them | §8.2 to §8.4 | Lead | Decided by the owner |
| ID-34 | Workflow id reuse per workflow: ingest and re-index *allow duplicate failed only*, erase *allow duplicate*, promotion *reject duplicate*; the first ingest is attempt 0 | ST-4; J2, J8 | Lead | Decided by the owner |
| ID-35 | Control-queue state writes retry 5 times (1 s doubling, cap 10 s, full jitter); work activities retry 3 times; AL-6 pages when the cumulative wait for a cancel acknowledgement passes 10 minutes | Workers LLD §5.6, §8.5 | Lead | Decided by the owner |
| ID-36 | The closed list of hold reasons (§22.3); the hold `source_throttled` is distinct from the quarantine cause `source_unavailable`. **Amended 17 December 2026:** `key_access_denied` is added (exempt from the liveness bound), 17 codes; decided with the workers LLD's IOQ-16, **not built** (code, the I-2 enum and the contract files change when the stage that maps `access_denied` is built) | §22.2, §22.3; workers LLD §8.2 | Lead | Decided by the owner |
| ID-37 | **One Kubernetes namespace per service.** Ingestion service `llm-ingestion`, Ingestion workers `llm-ingestion-workers`; R&G service `llm-retrieval-generation`, R&G workers `llm-retrieval-generation-workers`. Admission by ServiceAccount **and** pod label, never by namespace alone. Ingestion is the only corpus writer and R&G only reads it, so each service keeps its own secrets, access rules, quotas and network rules | R&G session reply (R&G owner confirmed, names proposed until Platform confirms); HLD v0.37 lines 392, 734, 755 say shared `llm-rag`; R&G's local, unmerged HLD v0.38 lists the same four names | Platform, R&G | Agreed with R&G; names proposed |
| ID-38 | **Tenant purge checks IAM before it deletes.** After the soak, the erase workflow calls IAM I-17 (`plan-context`) with `x-user-id: ingestion-system`, `x-tenant-roles: ingestion-system` and the path tenant as `x-tenant-id` (IAM's identity bridge answers `401` without it, checked on IAM's real image, which never purges). `404` means gone (offboarded, hard-deleted or never existed): proceed. `200` of any status: wait for the 600 s cache to expire, call again, `404` proceeds. Still `200`, or a timeout, `5xx`, `401` or `403`: **never purge**, alert, keep the tenant refused (*design default*, **confirmed by the owner on 17 December 2026**: a timeout or `5xx` refuses and alerts, with no retry; a redelivered purge event or an operator starts the erase again). The caller is the erase worker (`llm-ingestion-workers` / `llm-ingestion-workers-erase`), not the service | IAM reply (IAM's PR #84, **merged 11 December 2026, commit `d29eb10`**; IAM's `values.yaml` has the caller disabled by default, names the erase workers, namespace `llm-ingestion-workers`, ServiceAccount and pod label `llm-ingestion-workers-erase`, as proposals until Platform confirms): option (a) chosen, Ingestion admitted on I-17 read-only; her first rule admitted namespace and ServiceAccount `llm-ingestion`; **corrected in her head `52516af` to `llm-ingestion-workers` / `llm-ingestion-workers-erase`** (pod label and principal match §17.2); she confirmed the `x-tenant-id` rule and that `404 TENANT_NOT_FOUND` is produced only for a gone tenant, and will not change it without a versioned change and notice; PR #84 was merged on 11 December 2026 (`d29eb10`; checked with `gh` on 16 December); IAM's `404` body code is `TENANT_NOT_FOUND` (checked in her branch: the domain code `tenant_not_found` is upper-cased on the wire, `middleware.go` line 542, head 9d76b36). We purge only on `404` **with that code**, never on a bare `404`. We send `x-tenant-id` equal to the tenant in the path (IAM requires a valid uuid there and, in strict mode, rejects a mismatch); the check is read-only and carries no other header | IAM, Platform | Agreed with IAM; PR #84 was merged on 11 December 2026 (`d29eb10`) |
| ID-39 | **Parse time budget.** The parse activity gets one Temporal `schedule_to_close_timeout`, a fixed value below `workflow.bound_s`, that covers all its attempts together; J1 stays the backstop. Reason: the workers LLD sets `PARSE_START_TO_CLOSE_SECONDS` at 7,200 s with 3 attempts, which is 21,600 s against a bound of 14,400 s (workers LLD §5.6 and §15, rev 0.4 lines 505 and 1139; this LLD §16). A cap that fires is a `stage_timeout` of parse, which maps to `parse_timeout` (§22). Two cautions: `schedule_to_close` also counts time a task waits in the queue, while `workflow.bound_s` counts active time only (§13.4); and Temporal's documentation (docs.temporal.io, "Detecting Activity failures") says `schedule_to_close` covers all attempts from the first scheduling, applies `start_to_close` to each attempt only, and stops further attempts when it fires; that queue wait counts is inferred from that page, not stated in it, and the page does not say which timeout type the workflow sees. The value is interim until measured (OQ-5, OQ-29). The workers LLD must change when the workers repository is picked up (its IOQ-11; rule done in rev 0.5: IWA-10 gives `parse` one `schedule_to_close`; the number, 9,000 s, is proposed and still open) | The arithmetic above; §13.4; §22 | Owner; TL for the OCR figure | **Decided by the owner** |
| ID-40 | **Key-prefix check first.** `object_key` check 1 (§7.1.4) is a pure string test and runs first inside the workflow, before the first call to R&G: a key outside the tenant's area is refused before any side effect in R&G's store, because C-I1 creates a collection row on a first call (R&G `corpus.py` lines 57 to 61). This also removes a contradiction: §7.1.4 already said check 1 runs before any R&G call, while §7.2 said resolution came before the other checks | §7.1.4; R&G code at 9d88016 | Owner | **Decided by the owner** |
| ID-41 | **Scope across activity boundaries.** The placement (`collection_id`, `physical_collection`, `shard_key`, generation, `purge_epoch`) crosses activity boundaries, never a token, and each activity builds its own filter. **Amended 18 December 2026 (the owner took the recommendation):** in the erase workflow `read_placement` keeps the placement in the ledger row and the later steps read it from there, so the workflow passes no placement and no list of ids enters its history (Ingestion Workers LLD §5.7); an ingest activity still receives the placement from `resolve_collection` through its own step input. R&G's `corpusscope` builds filters only from a `ScopeToken` (`filters.py`), and `ScopeToken.create` and `ScopedCollection` are public (`token.py` lines 26 and 111), so the filter is built locally from the placement; the epoch is bound in the token, and anything passed between activities is stored in Temporal history. Not run by us | R&G reply; R&G `token.py`, `filters.py` at 9d88016; §4.5 | Owner | **Decided by the owner** |
| ID-42 | **Order of the engine asks EA-1, EA-2, EA-9.** EA-1 (`quarantine_version`) and EA-2 (`record_hold`, `release_hold`) land in slice 2 with the engine API, because the first workflow through parse needs both. The `heartbeat` and `stop` arguments of EA-9 are in every long function's signature from slice 2 (adding them later changes `ENGINE_API_VERSION`), are used by `parse` in slice 3 and `embed_store` in slice 4, by the erase deletes in slice 6, and by the OCR page cadence in slice 7. Slice 2 also names the workers repository, which is parked, so slice 2 cannot close until it is picked up | §27.1 slice content; §9.2 | Owner | **Decided by the owner** |
| ID-43 | **Promotion source delete.** Deferred with promotion (D-7); no decision now. Note for later: ID-32 gives delete rights to the erase deployment only, so a filter delete of source points cannot run on an ingest pod | ID-32; §9.2 | Owner, TL | **Deferred with D-7** |
| ID-21 | Own schema, ledger and outbox in `llm_corpus` | R&G migrations README (one ledger per database) | Platform | Proposed |

---

## 24. Appendix — Invariant Index

### 24.1 Cross-cutting invariants

| # | Invariant |
|---|---|
| INT-1 | A state change and the outbox row of the event it emits are written in one transaction. Two stated exceptions: S-08 (§8.2), and `DocumentIndexed`, whose outbox row is written with `indexed_notified_at` in step 11, a later transaction than S-04 (§7.7) |
| INT-2 | Every state change is a compare-and-set; a repeat changes nothing and emits nothing |
| INT-3 | Store order: fence, Postgres rows hidden, Qdrant points hidden, verify, commit under the lock, visibility step, first activation (§7.7) |
| INT-4 | Exactly one version of a logical document is visible, chosen by the visibility step under the document lock (§6.4) |
| INT-5 | The tenant setting is transaction-local and never session-wide; every statement runs in an explicit transaction |
| INT-6 | Postgres only through `pgcommon`, events only through `eventcommon`, problems and logging only through `fastapicommon`; no re-implemented platform library |
| INT-7 | `DocumentPurged` is sent only after the erase is verified twice |
| INT-8 | No content, key, file name or vector in a log, event, label, span, workflow payload or quarantine row |
| INT-9 | A busy or down dependency is a hold; a bad file or contract is a quarantine; an unreadable message is dead-lettered |
| INT-10 | A version that C-I1 refuses with `410` is quarantined `collection_purging` and removed by the purge events; it is never retried |
| INT-11 | `is_current` is written false and is true only after the commit and the visibility step; both stores carry the same flag |
| INT-12 | Every Qdrant filter, search or delete carries the four-field compound filter and the shard key, built per collection and generation |
| INT-13 | An erase starts in a consumer transaction that writes the tombstone or marker and the ledger intent and starts a workflow with a fixed id; retries live in the workflow |
| INT-14 | No key material outlives an erase: `object_key` and `wrapped_data_key` are nulled |

### 24.2 Families

| Family | Range | Concern |
|---|---|---|
| INT | INT-1 to INT-14 | Cross-cutting (above) |
| DEP | DEP-1 to DEP-7 | Dependency rules (§3.2) |
| RLS, TRG | RLS-1 to RLS-7, TRG-1 to TRG-5 | Row security and triggers (§4.4) |
| ST | ST-1 to ST-9 | State machine (§6.3) |
| CH, EM, PC | CH-1 to CH-10, EM-1 to EM-7, PC-1 to PC-7 | Chunk, embed and parse checks (§7.4, §7.6, §7.3) |
| WK | WK-1 to WK-10 | Worker Pool expectations (§9.3) |
| EVT | EVT-1 to EVT-7 | Events (§11.7) |
| SEC | SEC-1 to SEC-18 | Security (§14.4) |
| AL | AL-1 to AL-11 | Alerts (§15.5) |
| J | J1 to J8 | Sweeps (§13.4) |
| S, P, E | S-01 to S-09, P-1, E-1 | State transitions (§6.2) |
| I | I-1 to I-9 | Ingestion routes (§5.2); not the Worker Pool's I-1 or I-2 |
| D, ID, OQ | D-0 to D-13, ID-1 to ID-43, OQ-1 to OQ-55 | Scope decisions, design decisions, open questions. "D-n" in HLD text (D-10, D-28, D-30, D-32) is the HLD's own; this document's language-configuration decision is D-13 because the HLD's D-10 is activity granularity |
| CI, ISO, ADV | CI-1 to CI-9, ISO-1 to ISO-9, ADV-1 to ADV-9 | Tests (§18) |

---

## 25. Appendix — Traceability Matrix

Each requirement maps to a section and to a test. A requirement with no test is not allowed to remain at sign-off. R-ids are the responsibilities of §2.1. The statement-by-statement trace from the HLD (566 statements, each with a disposition) was built and double-checked in rev 0.2 and removed from this folder at the owner's request in rev 0.3; this matrix traces the responsibilities.

| R-id | Requirement | Source | Section | Test |
|---|---|---|---|---|
| R-1 | Consume Tender's handover on `tender-llm-ingestion-q`; row first, workflow, acknowledge | Tender LLD §6.2.2.1; HLD §5.1 | §7.1, §11.4 | Contract test from §6.2.2.1; ADV-1; integration: crash between row and acknowledge |
| R-1 (cont.) | Logical key, duplicate and replacement handling; answer per version id | Tender LLD 9678, 2450; HLD §6.2 | §7.1.3 | Unit: the seven checks |
| R-2 | Resolve the collection through C-I1; write to its placement; activate a new collection | R&G LLD §5.7.16, 1613 | §7.2, §7.7 step 10 | Contract test against R&G's OpenAPI; integration: first activation |
| R-3 | Read by version, unwrap, decrypt in memory; tenant key prefix first | Tender LLD 8477; Tender HLD 3703 to 3705 | §7.1.4, §7.3, §14.3 | ADV-6; ISO-8 |
| R-4 | Parse cascade on free and open-source tools; construction checks; chunk rules; enrich with a pinned profile; embed through the Gateway | HLD §6.3 to §6.7; `document-parsing-tools.md` §3, §4 | §7.3 to §7.6 | Unit: PC-1 to PC-7, CH-1 to CH-10, EM-4; the scorecard (§18.8); the real Gateway or a stub its own team supplies (§17.6) |
| R-5 | Write Postgres and Qdrant in a fixed order, fenced and verified | R&G LLD §4.10 | §7.7, §4.5 | Fault-injection: crash table; payload contract test |
| R-6 | Quarantine with a reason; retry on request; reconcile dead letters | HLD §5.1, §6.9 | §7.8, §13.4 J3 | Unit; I-1 route test; J3 by event type |
| R-7 | Version state machine; one visible version; supersession without loss | HLD §5.1; R&G LLD 2022; Tender LLD 9600 | §6 | Unit: every transition and refused move; integration: INT-4, revival, concurrent versions (ISO-7) |
| R-8 | Hide, restore, role correction, C-I6 | R&G LLD 3048; Tender LLD 8492 | §6.5, §10.2 | Integration; unit: order by `role_version`; ADV-7 |
| R-9 | Erase one document, one tender, one tenant; durable ledger; replay after restore | HLD §5.1; Tender LLD 8531, 8238; IAM A:2275 | §8 | ISO-5, ISO-6, ADV-4, ADV-5, ADV-8 |
| R-10 | Status API and re-index route | Tender LLD §16.11, 14179 | §5 | Route tests; Tender mapping test |
| R-11 | Events through the outbox with schemas | HLD §12.4 | §11 | CI-4, CI-7; contract test against R&G's AsyncAPI |
| R-12 | Promotion copy, source delete, result report | R&G LLD 2297 to 2299 | §10.3 | Integration; fence and partial-copy test |
| R-13 | Tenant isolation at every store; no content or id in logs and labels | HLD §4.1 | §4.4, §14 | ISO-1 to ISO-4; CI-6; ADV-6 |
| R-7, R-11 | Versioned engine API for the workers | HLD §18.2 | §9.2 | CI-5 |
| R-1 to R-13 | Four service-level indicators and eleven alerts | Scope page §3 | §15 | Rules tests (`promtool`, as R&G's Makefile) |

---

## 26. Revision History

| Rev | Date | Change |
|---|---|---|
| 0.1 | 2026-12-07 | First draft of the rewrite. Replaces `legacy/LLD_Ingestion_v0.60.md`, which is a source of ideas only. Laid out like the Retrieval & Generation LLD |
| 0.2 | 2026-12-07 | **Revised after a document-against-document review by five reviewers** (Tender, R&G, HLD with Worker Pool and IAM, internal consistency, design). Ingestion now calls C-I4 for a collection's first activation. One visibility rule under a per-document lock replaces the supersession steps; a superseded version keeps its data and can revive. Erase handlers fenced, with a durable ledger in locked S3 and a tenant registry. Intake: tenant key prefix first, plaintext size and hash, delete-before-receive and role-absent handled. Duplicates reuse the original's IR (a stated deviation). Lexical read contract, `language` index type and `document_id` index follow R&G's built code. Promotion: C-I8 and C-I10 handling, per-version fence. Own schema, ledger and outbox in `llm_corpus`. No activity process in this image. Deviations from the HLD listed in §1.2. Decision register has approvers. Parse stack set to free and open source (D-12, ID-22) after the owner's discussion with the TL, with the construction checks and the scorecard of `document-parsing-tools.md`. Open questions 32. The statement-by-statement trace from the HLD was built in this revision and later removed from the folder at the owner's request. No code exists. Nothing is signed |
| 0.3 | 2026-12-07 | **Revised after an enterprise-readiness review** (six reviewers, one lens each; the review file was removed from this folder at the owner's request). `DocumentIndexed` now follows the visibility step and first activation (§7.7 step 11; deviation 7 closed). A dead-letter never changes a version whose row exists (J3). The workflow and hold bounds no longer overlap (J1). Added: retry jitter, a dependency pause and a global hold budget (§13.3); a parser sandbox (§7.3, SEC-18); lock and pool timeouts (§6.4); alert defaults and runbook list (§15.5, §15.6); admission control (§17.3, ID-23); restore mode, Temporal loss and a Qdrant rebuild statement (§17.8, ID-24); workflow versioning and a replay suite (WK-8, CI-8); event governance aligned with R&G (§11.6); OQ-15 split into OQ-33 to OQ-37; the build slices (§27). Not changed: promotion, S-09 retention, derived-data encryption and the scanned-capacity target, which wait for the Lead (§27.3) |
| 0.4 | 2026-12-08 | **R&G's review notes folded in** (`from-rg-review-notes-for-ingestion.md`, facts re-checked in R&G code): EM-7 (document embeds are exact), OQ-39 to OQ-48 (embedding drift, shared `corpusscope`, a versioned lexical read view, one normaliser, a visibility-changed event, `tender_id` naming, Commercial, shared Domain Profile client, retention clock, joint restore order), ID-26 (tenant purge soaks before it deletes), our language-configuration decision renamed D-13 because the HLD's D-10 is activity granularity, metric names `llm_ingestion_*`. The engine API table is in §9.2. PostgreSQL 19 (ID-25). Tender HLD cites moved to `tender_hld 10.md` |
| 0.5 | 2026-12-08 | **Separate repository and deployment for the Ingestion workers** (D-2, ID-2, OQ-3, WK-7, §9, §21.6): the TL decided it, as reported by the owner and not yet written down, so `llm-workers` stays R&G's only. OQ-36 closed (our own admission check). OQ-38 reframed to what we now own, including the Temporal payload codec. New deviation 33 (HLD §5.4 and §18.2), OQ-49 (repository names, including the owner's proposal to rename `llm-workers`). Slice plan and critical path updated |
| 0.6 | 2026-12-09 | **Settled with the R&G session:** the versioned lexical read view `ingestion.v_chunk_read_v1` (18 columns; `heading_path` as a breadcrumb string in the view and the Qdrant payload, the array stays in `chunk`; `tender_id` uses R&G's `TENANT_WIDE` and `REFERENCE` values exactly), the event `DocumentVisibilityChanged` (§11.3, replacing C-I6 once R&G's consumer ships; OQ-43), `document_id` is Tender's everywhere, C-I10 at 5 s with 3 retries, tenant-level documents a launch exclusion pending the Lead, `document_version_id` indexed, the placement-based system token, placement saved before the tenant-purge soak. Not built on R&G's side yet |
| 0.7 | 2026-12-09 | Tenant-level documents: stored and held with no workflow, never ignored on erase, one aggregated alert, Tender asked not to enqueue them (§7.2, OQ-1). D-13 reworded (standalone package R&G hosts). ID-27 (profile record fields), ID-28 (three packages `corpusscope`, `embedinstruct`, `langconfig` in the R&G repository), ID-29 (read grant on the view). Decisions from the R&G coordinator; the TL may override |
| 0.8 | 2026-12-09 | **Tender's written reply of 9 December recorded** (`~/Downloads/2026-12-09-tender-llm-reply.md`, section Ingestion; the TL may override): the source-object format (AES-256-GCM, 8 MiB parts, 16-byte tag, nonce of four zero bytes and the big-endian part number, no associated data, no last-part marker) is adopted as ID-30 and written into §7.3, with an exact `HEAD` length check (§7.1.4) and Tender's unwrap context (§14.3); OQ-8 closed (the wrapped key holds, Tender's HLD is wrong and is being corrected); OQ-1 closed for launch (no tenant-level versions); OQ-6, OQ-7 and OQ-25 answered. Tender's "destroying the key makes every copy unreadable" still does not hold for derived data (§14.3, OQ-22). Tender has no "thirteen points" list: B12 has seven groups |
| 0.9 | 2026-12-10 | **The Lead's answers recorded as decided** (sheet `lead_1_recommended_answers.md`, received through the TL; the owner accepted it as it stands). Changed positions: promotion is out of launch (D-7); superseded versions are kept until purge with no limit yet (OQ-30); sweeps J4 and J7 and the T4 tier are deferred while J6 (report-only) and J8 stay (L12); repositories are `llm-ingestion` and `llm-ingestion-workers` (D-9); no per-tenant encryption of derived stores, so Tender's claim is to be corrected (OQ-22); `pages_parsed` and `ocr_pages` added for later metering. The engine API now includes the workers LLD's asks EA-1 to EA-10 (§9.2): `llm-ingestion` and `llm-ingestion-workers` were created on GitHub on 10 December 2026, and the workers LLD (rev 0.2, written against rev 0.6) was read and its engine asks adopted. Still owed in writing: the TL on D-2 and D-12; the sheet's `ID-27` means the workers split, which is §9.3 here (our ID-27 is the embedding profile record) |
| 0.10 | 2026-12-10 | **Re-based on HLD v0.36 and R&G LLD rev 2.190.** HLD v0.36 (PR #8, approved and merged by the TL) makes the Ingestion workers a separate deployment: deviation 33 is closed, deviation 30 narrows to the service repository's name, and the TL's decision is now written (D-2, OQ-3 closed). All HLD line cites were moved by a line-diff of v0.35 to v0.36 and all R&G cites above line 5568 by content; eight changed HLD lines were re-read. The Ingestion Workers LLD rev 0.2 was read and its engine asks adopted (§9.2). The TL's instruction to rename `llm-workers` is recorded in OQ-49. The two worker deployments and their queues are restored as WK-9 and ID-31 (rev 0.8 had lost them; the Lead's sheet and the workers LLD cite them as "ID-27"). The TL's written confirmation of D-12 (free parsing) is still owed |
| 0.11 | 2026-12-10 | **R&G and Worker Pool coordinator round.** Decided and accepted by the owner: `DocumentVisibilityChanged` replaces the C-I6 calls, `heading_path` is a breadcrumb, the three packages (R&G LLD rev 2.192 §5.7.16a, line 3062, merged with R&G PR #43 as rev 2.191, origin/main bf3b8dc), the queue names and PostgreSQL 19; the `reindex_request` half of J4 runs at launch. The `rag_app` grant on the read view is "agreed, not verified" (R&G's roles migration grants only on schema `public`; our migration grants `USAGE` on schema `ingestion` and `SELECT` on the view); R&G's `schema.name` check is merged; the queue-name HLD change is done (v0.36); `llm-workers` is cited as `llm-retrieval-generation-workers` (OQ-49, rename done on GitHub); the `reindex_request` half of J4 runs at launch; promotion stays out of launch and R&G's different position is with the TL (D-7). HLD v0.37, workers #9 and #10 are not merged (not verified here); R&G LLD rev 2.192 is merged (row 6907). Platform is deferred (Amaan) |
| 0.12 | 2026-12-10 | **Owner decisions from the R&G and Worker Pool coordinator's list.** Ingest pods have no S3 delete and delete Qdrant points only by point id inside the version being written (ID-32, WK-10: store step 6, `quarantine_version`, `supersede_after_cancel`); S3 intermediates stay until re-index or erase (§7.8). Erase: no fence for tender and tenant scope, a tenant erase waits for open erases instead of cancelling them (ID-33); workflow-id reuse per workflow (ID-34); control-queue retries and the AL-6 rule (ID-35); the closed hold list and the `limit_exceeded` and `stage_timeout` triples (ID-36, §22). The codec key owner waits with Platform. The finding that R&G deletes superseded chunks stands: R&G LLD 2.190 line 2031 says "Ingestion deletes the chunk rows and points once the successor commits, and this service requires nothing of that step", and its revision row 2.21 (line 6721 in 2.190, line 6736 in 2.191) says the same; the Lead sheet's cite "6718" is a stale line number |
| 0.13 | 2026-12-10 | **Re-based after the merge of this document (PR #1) on HLD v0.37 (b9b2779), R&G LLD rev 2.192 (bf3b8dc) and Worker Pool LLD rev 0.21 (3b1a7e1), after six read-only audits (cites by content, internal consistency, open items, three-document sync).** HLD v0.37 moves no line before 2898; seven HLD cites that were wrong since v0.36 are corrected; deviation 30 is closed (the HLD now says `llm-ingestion` and `llm-ingestion-workers`). R&G rev 2.192 inserts §5.7.16a at lines 3062 to 3076, so every R&G cite at or above 3061 is 15 higher; the cites were re-checked by content and about 55 edited; wrong or unsupported cites were corrected (the BYPASSRLS line is 348, the `document_title` source is not agreed at 2015, the C-I10 timeout row does not exist, R&G's 401 rule covers only `x-tenant-id`). Four internal contradictions are fixed (the `limit_exceeded` enum value, the §6.4 transaction rule, admission control built or not built, one workers deployment in the scaling table). Not changed: the decisions the audits list for the owner and the other teams. **Later in rev 0.13 (owner decisions, after IAM's and R&G's replies):** one Kubernetes namespace per service (ID-37, agreed with R&G, names proposed); the tenant-purge check on IAM I-17 (ID-38, §8.4, EA-8; IAM chose option (a)); the Lead's answers recorded as signed by the TL on the owner's word (D-12); no caller of I-6 to I-8 today. **Also:** the view grant to `rag_app` and `rag_activity` agreed with R&G (ID-29); R&G re-based to rev 2.193; **Then:** the owner is named reviewer and approver (D-0; the author is also reviewer and approver); parsing, OCR and file-type tables name roles only, no product names (the owner's rule; the candidate names stay in `document-parsing-tools.md`); Temporal's documentation checked for ID-39; ID-10 and ID-25 approver cells tidied; ID-39 to ID-42 decided by the owner, ID-43 deferred with D-7, OQ-50 decided (envelope `source` is `llm-ingestion`); R&G's second reply recorded (embedding profile shape, `langconfig`, `DocumentVisibilityChanged` consumer and restore pause exist on R&G's local branch, commit 7fbd2fc, **not merged**: this header stays on 9d88016); the C-I2 scope-token misreading corrected; the owner's no-fakes rule applied to §17.6, §18.7, §18.10 and slices 1 and 4; small fixes from the internal audit (engine version cite, C-I10 timeout wording, reasons against causes in §9.2, EVT-1 and EVT-5, ID-24 decided, Temporal namespace form, `DocumentVisibilityChanged` in slice 5, promotion markers on I-6 to I-8 and the `promotion.*` keys, WK rows in order). **Back-edits of 16 December 2026, after the workers LLD was re-synced to this revision (workers rev 0.5):** the `resolve_collection` hold cell no longer lists a tenant-level version and names intake check 1 (ID-40, not yet in engine 0.2.0); `task_queue_for` is marked not yet in the engine snapshot; the ingest workers' R&G calls include C-I2 (§17.2); ID-38 records PR #84 as merged; ID-39 and the peer-document row point to workers LLD rev 0.5, and cites to its lines are by section; EA-11 is noted at §9.2 |

Revision numbering follows the R&G LLD's scheme; the scope page's "1.0-draft" is replaced by it at the owner's choice.

---

---

## 27. Appendix — Build Slices and Critical Path

Estimates are not given: no person has estimated this work, and a number written here would be a guess. The order is derived from the dependencies in this document. Each slice ends with something a reviewer can run.

### 27.1 Slices

| Slice | Content | Gating open questions | Demonstrable at the end |
|---|---|---|---|
| 0 Skeleton and isolation | Repository, `make ci` gates, the architecture test, pools and the row-security probe, migrations for `document_version`, `chunk`, `tenant_registry`, `processed_events` and the outbox, health routes | OQ-2 | CI green; ISO-1 to ISO-3 merge-blocking; the service refuses to start on a bad pool mode |
| 1 Intake and state machine | The handover consumer, fed by a message built from Tender's own payload table (§7.1); the logical-key checks; tombstones; S-01, S-03; `DocumentQuarantined`; the status route | D-4, OQ-6 | A fixture message gives a row, a status read and, for a bad contract, a quarantine event; ADV-3 passes |
| 2 Collection, key, decrypt, workers | C-I1 client against R&G's stack; key unwrap behind a port; object read by version; intake checks; the engine API and the Ingestion workers repository with its thin activities; `ingest_version` through parse | OQ-9 | A real version reaches `parsing` with the hash verified in memory and no key in any log (ADV-6, ISO-8) |
| 3 Born-digital parse, chunk, enrich | Lanes A and C, the IR in S3, the sandbox, chunk rules CH-1 to CH-10, the Domain Profile pin; a ten-document fixture set; the scorecard run | OQ-11, OQ-18, OQ-19, OQ-29, OQ-34 | Deterministic chunk sets from fixtures; PC-1, PC-2, PC-4 green; the scorecard recorded |
| 4 Embed, store, first searchable document | Gateway `embed` client; store steps 1 to 11; fence; verify; visibility for a first version; C-I4; `DocumentIndexed`; a fault test per crash row; ISO-4, ISO-7, ISO-9 live | OQ-4, OQ-33 | A fixture document is searchable through R&G's real dense and lexical routes; the two-tenant test blocks merge |
| 5 Lifecycle | Supersession and revival, hide and restore, role correction, I-1 re-index, hold and quarantine, sweeps J1, J2, J3, J5, the `DocumentVisibilityChanged` outbox row with the C-I6 intents, admission control, the four SLIs and the eleven alerts, restore mode | OQ-17 | Revision, wrong-delete revival and role-correction scenarios pass (ADV-7, ADV-9); a stuck-version alert fires in staging |
| 6 Erasure | Tombstone-first consumers; document, tender and tenant purge; the S3 ledger; `DocumentPurged` per collection; the matrix checks | OQ-21, OQ-22, OQ-24 | A purge end to end with two verifies and the ledger; ADV-4, ADV-5, ADV-8, ISO-5, ISO-6 green |
| 7 Scanned lane and capacity | Lane B (OCR), page cache, heartbeats, a measured pages-per-hour figure, the HLD envelope restated from data | OQ-4, OQ-5, OQ-18 | A measured OCR figure and a statement of the burst the service meets |
| 8 Hardening | Sweeps J4 (`reindex_request` half), J6 (report-only) and J8; the replay suite; the canary and release gates. **Deferred (Lead, L12, D-7):** J7, the T4 vision tier, promotion, and the `promotion_job` half of J4 (the `reindex_request` half runs) (I-6 to I-8, `promotion_copy`) | OQ-28, OQ-32 | Reconciliation reports clean |

### 27.2 Critical path of answers from outside the team

| Answer | Blocks | Owner |
|---|---|---|
| Key handover and key-service access (OQ-8, OQ-9) | Slice 2 in a real environment | Tender, Platform |
| Names, queues, namespace, database roles (OQ-2) | Slice 0 | Platform |
| Gateway `embed` contract (OQ-4) | Slice 4 | Gateway owner |
| `embedding_profile` from R&G (OQ-33) | Slice 4 against a real R&G | R&G |
| Real documents (OQ-29) and an OCR benchmark (OQ-5) | Slices 3 and 7 | TL, Ingestion |
| The Ingestion workers repository, with CI, chart and ServiceAccount (OQ-3, OQ-38, OQ-49) | Slice 2 | Platform (create), Ingestion |

### 27.3 Decisions that need a human

Decided by the Lead's answer sheet (rev 0.9): D-3, D-5, D-6, D-7 (out of launch), D-8, D-9, D-11, D-13 and the design decisions of §23 marked Decided (the others are Proposed). Still needing a human: the signed copy of the sheet for the register (the owner reports the TL signed it); the Legal reviewer for the ledger (OQ-24) and the derived-data wording (OQ-22); the on-call rota (OQ-32); the Ingestion engineer who owns `langconfig` (D-13).
