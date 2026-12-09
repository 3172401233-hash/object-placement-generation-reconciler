"""Failure-domain-aware placement and redundancy checks."""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .errors import InfeasiblePlacement, RedundancyViolation
from .models import Node, ReplicaCopy, ResourceLimits


def domain_of(node: Node, level: str) -> str:
    return node.failure_domain(level)


def distinct_domains(nodes: Sequence[Node], level: str) -> List[str]:
    seen = []
    for node in nodes:
        domain = domain_of(node, level)
        if domain not in seen:
            seen.append(domain)
    return seen


def validate_target_set(
    nodes_by_id: Dict[str, Node],
    target_node_ids: Sequence[str],
    limits: ResourceLimits,
    size_bytes: int = 0,
    check_capacity: bool = False,
) -> None:
    """Validate count, uniqueness, failure-domain spread and capacity."""
    if len(target_node_ids) < limits.replica_factor:
        raise InfeasiblePlacement(
            "placement has %d replicas but factor is %d"
            % (len(target_node_ids), limits.replica_factor)
        )
    if len(set(target_node_ids)) != len(target_node_ids):
        raise InfeasiblePlacement("placement contains duplicate nodes: %r" % list(target_node_ids))

    nodes: List[Node] = []
    for node_id in target_node_ids:
        node = nodes_by_id.get(node_id)
        if node is None:
            raise InfeasiblePlacement("target node %s does not exist" % node_id)
        if not node.available:
            raise InfeasiblePlacement("target node %s is not online" % node_id)
        nodes.append(node)

    domains = distinct_domains(nodes, limits.failure_domain_level)
    if len(domains) < limits.min_failure_domains:
        raise InfeasiblePlacement(
            "placement uses %d %s failure domains (%s), required %d"
            % (len(domains), limits.failure_domain_level, ",".join(domains), limits.min_failure_domains)
        )

    if check_capacity and size_bytes:
        for node in nodes:
            if node.used_bytes + size_bytes > node.capacity_bytes * limits.capacity_watermark:
                raise InfeasiblePlacement(
                    "node %s would exceed capacity watermark %.2f"
                    % (node.node_id, limits.capacity_watermark)
                )


def select_placement(
    nodes: Iterable[Node],
    size_bytes: int,
    limits: ResourceLimits,
    preferred_node_ids: Optional[Sequence[str]] = None,
) -> List[str]:
    """Select a spread placement, preferring already-used healthy locations.

    The selector fills one node per failure domain first and then uses the
    least-utilized eligible nodes.  It never places two replicas in the same
    configured failure domain.
    """
    all_nodes = list(nodes)
    nodes_by_id = {node.node_id: node for node in all_nodes}
    chosen: List[str] = []
    chosen_domains = set()

    preferred = list(preferred_node_ids or [])
    for node_id in preferred:
        node = nodes_by_id.get(node_id)
        if node is None or not node.available:
            continue
        domain = domain_of(node, limits.failure_domain_level)
        if domain in chosen_domains:
            continue
        if node.used_bytes + size_bytes > node.capacity_bytes * limits.capacity_watermark:
            continue
        chosen.append(node.node_id)
        chosen_domains.add(domain)
        if len(chosen) >= limits.replica_factor:
            return chosen

    candidates = [
        node
        for node in all_nodes
        if node.available
        and domain_of(node, limits.failure_domain_level) not in chosen_domains
        and node.used_bytes + size_bytes <= node.capacity_bytes * limits.capacity_watermark
    ]
    candidates.sort(key=lambda node: (node.utilization_ratio(), node.node_id))

    for node in candidates:
        domain = domain_of(node, limits.failure_domain_level)
        if domain in chosen_domains:
            continue
        chosen.append(node.node_id)
        chosen_domains.add(domain)
        if len(chosen) >= limits.replica_factor:
            break

    if len(chosen) < limits.replica_factor or len(chosen_domains) < limits.min_failure_domains:
        raise InfeasiblePlacement(
            "no legal placement for %d bytes: selected %d nodes in %d domains"
            % (size_bytes, len(chosen), len(chosen_domains))
        )
    return chosen


def redundancy_state(
    copies: Sequence[ReplicaCopy],
    nodes_by_id: Dict[str, Node],
    limits: ResourceLimits,
    digest: Optional[str] = None,
) -> Tuple[int, int, List[str]]:
    """Return (durable replica count, available domain count, domain ids)."""
    durable = [copy for copy in copies if copy.durable]
    if digest is not None:
        durable = [copy for copy in durable if copy.digest == digest]
    available_copies = []
    for copy in durable:
        node = nodes_by_id.get(copy.node_id)
        if node is not None and node.available:
            available_copies.append(copy)
    domains = distinct_domains(
        [nodes_by_id[copy.node_id] for copy in available_copies],
        limits.failure_domain_level,
    )
    return len(available_copies), len(domains), domains


def ensure_redundancy_floor(
    copies: Sequence[ReplicaCopy],
    nodes_by_id: Dict[str, Node],
    limits: ResourceLimits,
    digest: Optional[str] = None,
    context: str = "object",
) -> None:
    replica_count, domain_count, domains = redundancy_state(copies, nodes_by_id, limits, digest)
    if replica_count < limits.replica_factor or domain_count < limits.min_failure_domains:
        raise RedundancyViolation(
            "%s has %d durable replicas in %d %s domains (%s); required %d/%d"
            % (
                context,
                replica_count,
                domain_count,
                limits.failure_domain_level,
                ",".join(domains),
                limits.replica_factor,
                limits.min_failure_domains,
            )
        )


def deletion_is_safe(
    copy_to_delete: ReplicaCopy,
    all_copies: Sequence[ReplicaCopy],
    nodes_by_id: Dict[str, Node],
    limits: ResourceLimits,
    digest: str,
) -> Tuple[bool, str]:
    """Check the add-before-delete redundancy gate for one old copy."""
    remaining = [copy for copy in all_copies if copy.copy_id != copy_to_delete.copy_id]
    replica_count, domain_count, domains = redundancy_state(remaining, nodes_by_id, limits, digest)
    if replica_count < limits.replica_factor:
        return False, "deletion would leave %d durable replicas (< %d)" % (
            replica_count,
            limits.replica_factor,
        )
    if domain_count < limits.min_failure_domains:
        return False, "deletion would leave %d failure domains (%s < %d)" % (
            domain_count,
            ",".join(domains),
            limits.min_failure_domains,
        )
    return True, "redundancy floor preserved"
