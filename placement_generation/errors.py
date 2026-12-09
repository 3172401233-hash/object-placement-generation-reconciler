"""Typed errors for the placement-generation reconciler."""

from typing import Optional


class PlacementGenerationError(Exception):
    """Base class for all reconciler failures."""


class FenceViolation(PlacementGenerationError):
    """A stale generation or lease epoch tried to mutate authoritative state."""

    def __init__(
        self,
        reason: str,
        generation_id: Optional[str] = None,
        fence_epoch: Optional[int] = None,
        current_epoch: Optional[int] = None,
    ):
        self.reason = reason
        self.generation_id = generation_id
        self.fence_epoch = fence_epoch
        self.current_epoch = current_epoch
        details = [reason]
        if generation_id is not None:
            details.append("generation=%s" % generation_id)
        if fence_epoch is not None:
            details.append("fence_epoch=%s" % fence_epoch)
        if current_epoch is not None:
            details.append("current_epoch=%s" % current_epoch)
        super().__init__("; ".join(details))


class RedundancyViolation(PlacementGenerationError):
    """An operation would reduce required failure-domain redundancy."""


class InfeasiblePlacement(PlacementGenerationError):
    """No legal placement satisfies topology, capacity and redundancy rules."""


class MetadataBudgetExceeded(PlacementGenerationError):
    """The fixed metadata-memory budget would be exceeded."""

    def __init__(self, used_bytes: int, requested_bytes: int, limit_bytes: int):
        self.used_bytes = used_bytes
        self.requested_bytes = requested_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            "metadata memory budget exceeded: used=%d requested=%d limit=%d"
            % (used_bytes, requested_bytes, limit_bytes)
        )


class MaintenanceWindowExceeded(PlacementGenerationError):
    """The repair could not reach a safe terminal state before the deadline."""


class MetadataCASConflict(PlacementGenerationError):
    """An authority record was updated with a stale revision."""
