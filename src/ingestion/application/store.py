"""The store stage, LLD 7.7 steps 1 to 9. Steps 10 (C-I4) and 11 (``DocumentIndexed``) are separate.

The order of every write is fixed (INT-3): Postgres rows hidden, Qdrant points hidden, verify,
commit ``indexed`` under the document lock, then the visibility step. A crash at any step leaves
rows, points or both; a retry repeats the whole step and is safe.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from uuid import UUID

from ingestion.application import visibility
from ingestion.application.activation import Activation, ActivationResult, activate_first
from ingestion.application.notify import notify_indexed
from ingestion.application.ports import (
    Chunks,
    CollectionResolver,
    EventOutbox,
    Intents,
    Roles,
    Tx,
    TxRunner,
    VectorIndex,
    Versions,
)
from ingestion.application.role_events import apply_role
from ingestion.domain.chunks import Chunk, point_id
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef, Placed, PlacementFound
from ingestion.domain.lifecycle import State
from ingestion.domain.versions import VersionRow
from langconfig import LangConfigError, normalise, primary_subtag

QDRANT_BATCH = 200  # points per call; *to be measured* (LLD 16 store.batch_size)
VERIFY_ATTEMPTS = 3


class StoreError(Exception):
    """Base of the ways the store stage ends without ``indexed``."""


class NotParsing(StoreError):
    """The version is not ``parsing``: a late attempt after a purge, quarantine or supersession."""


class InvalidChunkSet(StoreError):
    """No chunk, a gap in the ordinals, a vector of the wrong size or mixed model versions.

    The caller quarantines ``store_failure`` (LLD 7.7 failure classes).
    """


class PlacementMoved(StoreError):
    """C-I1 now names another collection or generation: hold and restart from resolve (step 3)."""


class ResolveFailed(StoreError):
    """C-I1 did not place the version; the outcome says hold or quarantine (LLD 7.2)."""

    def __init__(self, outcome: object) -> None:
        """Carry the classified outcome."""
        super().__init__(str(outcome))
        self.outcome = outcome


class VerifyShortfall(StoreError):
    """After every attempt a point or a row was still missing (quarantine ``store_failure``)."""


class RoleVersionChanged(StoreError):
    """The version's role changed since Enrich: apply the newer role first (LLD 7.7 step 8)."""


@dataclass(frozen=True)
class StoreResult:
    """The outcome: whether this run committed ``indexed`` and what the visibility step did."""

    committed: bool
    visibility: visibility.VisibilityResult
    ref: CollectionRef
    activation: ActivationResult | None = None  # step 10; None when not needed or not reached
    notified: bool = False  # step 11: this run wrote DocumentIndexed


def validate(chunks: Sequence[Chunk], dimension: int) -> None:
    """Step 2: at least one chunk, ordinals 0 to N-1, every vector the right size, one model."""
    if not chunks:
        raise InvalidChunkSet("no chunk")
    if sorted(c.chunk_ordinal for c in chunks) != list(range(len(chunks))):
        raise InvalidChunkSet("ordinals are not 0 to N-1")
    if any(len(c.vector) != dimension for c in chunks):
        raise InvalidChunkSet(f"a vector is not of dimension {dimension}")
    for lang, ver in {(c.language, c.language_config_version) for c in chunks}:
        try:
            normalise("", primary_subtag(lang), ver)
        except LangConfigError as exc:
            raise InvalidChunkSet(f"language {lang!r} version {ver!r}: {exc}") from exc
    if len({c.embedding_model_version for c in chunks}) != 1:
        raise InvalidChunkSet("more than one embedding model version")
    if len({(c.document_version_id, c.index_generation, c.collection_id) for c in chunks}) != 1:
        raise InvalidChunkSet("chunks of more than one version, generation or collection")


class StoreStage:
    """Writes one version's chunks to Postgres and Qdrant and makes it visible."""

    def __init__(
        self,
        runner: TxRunner,
        versions: Versions,
        chunks: Chunks,
        index: VectorIndex,
        resolver: CollectionResolver,
        outbox: EventOutbox,
        intents: Intents,
        roles: Roles | None = None,
    ) -> None:
        """Wire the ports; nothing here knows a database or a client."""
        self._runner, self._v, self._c = runner, versions, chunks
        self._index, self._resolver, self._outbox = index, resolver, outbox
        self._intents = intents
        self._roles = roles

    async def run(
        self,
        tenant_id: UUID,
        document_version_id: UUID,
        chunks: Sequence[Chunk],
        *,
        dimension: int,
        role_version: int,
        embedding_profile: str | None = None,
        heartbeat: Callable[[], None] | None = None,
    ) -> StoreResult:
        """Steps 1 to 9. Raises a ``StoreError`` subclass when the version cannot be indexed."""
        row = await self._runner.run(tenant_id, lambda tx: self._v.get(tx, document_version_id))
        if row is None:
            raise NotParsing("no version row visible to this tenant")
        if row.state is State.INDEXED:  # step 1: already indexed, jump to step 9
            found = await self._resolver.placement(tenant_id, row.ref().collection_id)
            status = found.placement.status if isinstance(found, PlacementFound) else None
            return await self._finish(row, False, status)
        if row.state is not State.PARSING:
            raise NotParsing(f"state is {row.state.value}")
        validate(chunks, dimension)
        outcome = await self._resolver.resolve(tenant_id, row.tender_id or TENANT_WIDE_ID)
        if not isinstance(outcome, Placed):
            raise ResolveFailed(outcome)
        p = outcome.placement
        generation = chunks[0].index_generation
        if (
            p.collection_id != row.collection_id
            or p.collection_id != chunks[0].collection_id
            or p.active_index_generation != generation
        ):
            raise PlacementMoved(
                f"collection {p.collection_id} generation {p.active_index_generation}"
            )
        ref = CollectionRef(
            tenant_id,
            row.tender_id or TENANT_WIDE_ID,
            p.collection_id,
            p.physical_collection,
            p.shard_key,
            generation,
        )
        if any(c.tender_id != ref.tender_id for c in chunks):
            # R&G's lexical search joins on the collection row's tender_id: a chunk with another
            # one is never found (R&G D6). A tenant collection's chunks carry the sentinel.
            raise InvalidChunkSet("a chunk's tender_id is not its collection's")
        await self._index.ensure_collection(ref.physical_collection, ref.shard_key, dimension)
        for _ in range(VERIFY_ATTEMPTS):  # a shortfall repeats steps 4 and 5
            await self._write(tenant_id, document_version_id, ref, chunks, heartbeat)
            await self._trim_tail(tenant_id, document_version_id, ref, len(chunks))
            if await self._verified(tenant_id, document_version_id, ref, chunks):
                break
        else:
            raise VerifyShortfall(f"still short after {VERIFY_ATTEMPTS} attempts")
        committed = await self._commit(
            tenant_id, row.document_id, document_version_id, ref, role_version, embedding_profile,
            chunks[0].language_config_version,
        )  # fmt: skip
        current = await self._runner.run(tenant_id, lambda tx: self._v.get(tx, document_version_id))
        assert current is not None
        return await self._finish(current, committed, p.status)

    async def resume(self, tenant_id: UUID, document_version_id: UUID) -> StoreResult | None:
        """Steps 9 to 11 for an `indexed` version (sweep J5, LLD 13.4): show, activate, notify.

        Returns None when the version is gone or not `indexed`. Safe to repeat: each step is a
        compare-and-set or a no-op when done.
        """
        row = await self._runner.run(tenant_id, lambda tx: self._v.get(tx, document_version_id))
        if row is None or row.state is not State.INDEXED:
            return None
        found = await self._resolver.placement(tenant_id, row.ref().collection_id)
        status = found.placement.status if isinstance(found, PlacementFound) else None
        return await self._finish(row, False, status)

    async def _finish(
        self, row: VersionRow, committed: bool, collection_status: str | None
    ) -> StoreResult:
        """Steps 9 to 11: show, activate a provisioning collection, notify once."""
        shown = await self._visibility(row)
        ref = row.ref()
        activation = None
        if collection_status == "provisioning":  # step 10: only the first activation (D-6)
            activation = await activate_first(
                self._resolver, row.tenant_id, ref.collection_id, ref.index_generation
            )
        active = collection_status == "active" or (
            activation is not None and activation.outcome is Activation.DONE
        )
        notified = await notify_indexed(
            self._runner, self._v, self._c, self._outbox, row.tenant_id, row.document_version_id,
            collection_active=active,
        )  # fmt: skip
        if self._roles is not None:  # a role kept while the version was parsing (LLD 10.2)
            await apply_role(
                self._runner, self._roles, self._v, self._c, self._index, self._outbox,
                self._intents, row.tenant_id, row.document_version_id,
            )  # fmt: skip
        return StoreResult(committed, shown, ref, activation, notified)

    async def _visibility(self, row: VersionRow) -> visibility.VisibilityResult:
        return await visibility.run(
            self._runner,
            self._v,
            self._c,
            self._index,
            row.tenant_id,
            row.tender_id,
            row.document_id,
            outbox=self._outbox,
            intents=self._intents,
        )

    async def _write(
        self,
        tenant_id: UUID,
        version: UUID,
        ref: CollectionRef,
        chunks: Sequence[Chunk],
        heartbeat: Callable[[], None] | None,
    ) -> None:
        """Steps 4 and 5: the fence and the hidden rows in one transaction, then the points.

        A retry may carry a different chunk set than the attempt before it, so the rows are
        replaced and the points overwritten by id; rows and points then agree on content.
        """

        async def rows(tx: Tx) -> None:
            fenced = await self._v.get(tx, version, lock="FOR SHARE")
            if (
                fenced is None
                or fenced.state is not State.PARSING
                or (fenced.collection_id != ref.collection_id)
            ):
                raise NotParsing("fenced: the version is no longer parsing in this collection")
            await self._c.replace_hidden(tx, chunks)

        await self._runner.run(tenant_id, rows)
        for i in range(0, len(chunks), QDRANT_BATCH):
            await self._index.upsert(
                ref.physical_collection,
                ref.shard_key,
                chunks[i : i + QDRANT_BATCH],
                is_current=False,
            )
            if heartbeat is not None:
                heartbeat()

    async def _trim_tail(self, tenant_id: UUID, version: UUID, ref: CollectionRef, n: int) -> None:
        """Step 6: points of ordinals at or above N from an earlier run first, then the rows."""

        async def work(tx: Tx) -> None:
            tail = await self._c.ordinals_from(
                tx, version, ref.index_generation, ref.collection_id, n
            )
            if tail:
                ids = [point_id(version, o, ref.index_generation) for o in tail]
                await self._index.delete_ids(ref, ids)
                await self._c.delete_ordinals_from(
                    tx, version, ref.index_generation, ref.collection_id, n
                )

        await self._runner.run(tenant_id, work)

    async def _verified(
        self, tenant_id: UUID, version: UUID, ref: CollectionRef, chunks: Sequence[Chunk]
    ) -> bool:
        """Step 7: every id retrievable, the filter count equals N, N rows carry ``tsv``."""
        ids = [c.point_id for c in chunks]
        present = await self._index.retrieve_ids(ref, ids)
        counted = await self._index.count_version(ref, version)
        rows = await self._runner.run(
            tenant_id,
            lambda tx: self._c.count_rows(tx, version, ref.index_generation, ref.collection_id),
        )
        return present == set(ids) and counted == len(chunks) and rows == len(chunks)

    async def _commit(
        self,
        tenant_id: UUID,
        document_id: UUID,
        version: UUID,
        ref: CollectionRef,
        role_version: int,
        embedding_profile: str | None,
        language_config_version: str | None,
    ) -> bool:
        """Step 8, under the document lock: ``parsing`` to ``indexed`` (or ``superseded``)."""

        async def work(tx: Tx) -> bool:
            await self._v.lock_document(tx, tenant_id, ref.document_tender_id, document_id)
            row = await self._v.get(tx, version, lock="FOR UPDATE")
            if (
                row is None
                or row.state is not State.PARSING
                or row.collection_id != ref.collection_id
            ):
                raise NotParsing("not parsing at commit")
            if row.role_version != role_version:
                raise RoleVersionChanged(f"{role_version} -> {row.role_version}")
            await self._v.stamp(
                tx,
                version,
                index_generation=ref.index_generation,
                embedding_profile=embedding_profile,
                language_config_version=language_config_version,
            )
            higher_indexed = any(
                s.state is State.INDEXED
                and s.tombstone not in ("deleted", "purged")
                and s.version_number > row.version_number
                for s in await self._v.siblings(tx, ref.document_tender_id, document_id)
            )
            target = State.SUPERSEDED if higher_indexed else State.INDEXED  # S-07 or S-04
            return await self._v.move(tx, version, State.PARSING, target)

        return await self._runner.run(tenant_id, work)
