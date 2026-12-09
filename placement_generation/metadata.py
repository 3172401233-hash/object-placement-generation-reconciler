"""Authoritative metadata store with generation fencing and memory budget."""

from __future__ import annotations

from typing import Dict, Optional

from .errors import FenceViolation, MetadataBudgetExceeded, MetadataCASConflict
from .models import AuthorityRecord, PlacementGeneration, ResourceLimits


class MetadataStore:
    """In-memory metadata authority used by the deterministic simulator.

    The store has one monotonically increasing metadata epoch.  Publishing a new
    placement generation advances the epoch and therefore fences every task
    carrying an older ``fence_epoch``.  Per-object authority records use a
    revision CAS so reconciler retries cannot overwrite a newer commitment.
    """

    def __init__(self, limits: Optional[ResourceLimits] = None):
        self.limits = limits or ResourceLimits()
        self.epoch = 0
        self.current_generation_id: Optional[str] = None
        self.generation_epochs: Dict[str, int] = {}
        self.generation_bytes: Dict[str, int] = {}
        self.authority: Dict[str, AuthorityRecord] = {}
        self.generation_objects: Dict[str, PlacementGeneration] = {}
        self.memory_used_bytes = 0
        self.memory_peak_bytes = 0

    def _reserve(self, byte_count: int) -> None:
        if byte_count < 0:
            raise ValueError("metadata byte count must be non-negative")
        if self.memory_used_bytes + byte_count > self.limits.metadata_memory_bytes:
            raise MetadataBudgetExceeded(
                self.memory_used_bytes,
                byte_count,
                self.limits.metadata_memory_bytes,
            )
        self.memory_used_bytes += byte_count
        self.memory_peak_bytes = max(self.memory_peak_bytes, self.memory_used_bytes)

    def reserve_additional_bytes(self, byte_count: int) -> None:
        """Account metadata added after a generation snapshot was published."""
        self._reserve(byte_count)

    def _release(self, byte_count: int) -> None:
        self.memory_used_bytes = max(0, self.memory_used_bytes - byte_count)

    def publish_generation(self, generation: PlacementGeneration, tick: int) -> int:
        """Publish a generation atomically and return its new fence epoch."""
        if generation.generation_id in self.generation_epochs:
            raise ValueError("generation %s is already published" % generation.generation_id)

        # Account the new snapshot before flipping the pointer so a budget
        # failure cannot leave a partially published generation.
        self._reserve(generation.metadata_bytes())
        self.epoch += 1
        generation.fence_epoch = self.epoch
        generation.published = True
        generation.published_tick = tick
        generation.current = True

        previous_id = self.current_generation_id
        if previous_id is not None and previous_id in self.generation_epochs:
            previous = self.generation_objects.get(previous_id)
            # Keep the old generation's fence tombstone, but compact its full
            # placement index out of the counted metadata working set.
            old_bytes = self.generation_bytes.get(previous_id, 0)
            if old_bytes:
                self._release(old_bytes)
                self.generation_bytes[previous_id] = 0
            if previous is not None:
                previous.current = False

        self.current_generation_id = generation.generation_id
        self.generation_epochs[generation.generation_id] = self.epoch
        self.generation_bytes[generation.generation_id] = generation.metadata_bytes()
        self.generation_objects[generation.generation_id] = generation
        return self.epoch

    def bind_generation_registry(self, generations: Dict[str, PlacementGeneration]) -> None:
        """Bind an external generation registry for reference compatibility."""
        self._generations_by_id = generations
        self.generation_objects.update(generations)

    def check_fence(self, generation_id: str, fence_epoch: int) -> int:
        """Validate a commit token against the current metadata epoch."""
        current_epoch = self.epoch
        known_epoch = self.generation_epochs.get(generation_id)
        if known_epoch is None:
            raise FenceViolation(
                "unknown placement generation",
                generation_id=generation_id,
                fence_epoch=fence_epoch,
                current_epoch=current_epoch,
            )
        if generation_id != self.current_generation_id or fence_epoch < current_epoch:
            raise FenceViolation(
                "stale placement generation cannot commit after newer metadata publication",
                generation_id=generation_id,
                fence_epoch=fence_epoch,
                current_epoch=current_epoch,
            )
        if fence_epoch != current_epoch:
            raise FenceViolation(
                "fence epoch does not match current metadata epoch",
                generation_id=generation_id,
                fence_epoch=fence_epoch,
                current_epoch=current_epoch,
            )
        return current_epoch

    def put_authority(self, record: AuthorityRecord, expected_revision: Optional[int] = None) -> AuthorityRecord:
        existing = self.authority.get(record.uid)
        if existing is not None:
            if expected_revision is not None and existing.revision != expected_revision:
                raise MetadataCASConflict(
                    "authority revision mismatch for %s: expected %d, found %d"
                    % (record.uid, expected_revision, existing.revision)
                )
            if record.revision <= existing.revision:
                raise MetadataCASConflict(
                    "authority revision must increase for %s: %d <= %d"
                    % (record.uid, record.revision, existing.revision)
                )
            self._release(existing.metadata_bytes)
        else:
            if expected_revision is not None and expected_revision != 0:
                raise MetadataCASConflict(
                    "new authority %s expected revision 0, got %d" % (record.uid, expected_revision)
                )

        self._reserve(record.metadata_bytes)
        self.authority[record.uid] = record
        self.memory_peak_bytes = max(self.memory_peak_bytes, self.memory_used_bytes)
        return record

    def get_authority(self, uid: str) -> Optional[AuthorityRecord]:
        return self.authority.get(uid)

    def compact_old_generations(self, keep_generation_id: Optional[str] = None) -> int:
        """Release full index bytes for non-current generations.

        Fence epochs are retained forever in the simulator; production systems
        would retain a durable fence/lease tombstone rather than the full plan.
        """
        keep = keep_generation_id or self.current_generation_id
        released = 0
        for generation_id, byte_count in list(self.generation_bytes.items()):
            if generation_id == keep or byte_count == 0:
                continue
            self._release(byte_count)
            released += byte_count
            self.generation_bytes[generation_id] = 0
        return released

    def memory_usage(self) -> Dict[str, int]:
        return {
            "used_bytes": self.memory_used_bytes,
            "peak_bytes": self.memory_peak_bytes,
            "limit_bytes": self.limits.metadata_memory_bytes,
            "epoch": self.epoch,
        }
