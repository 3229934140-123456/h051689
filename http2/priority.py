from typing import Dict, List, Optional, Set
from dataclasses import dataclass, field


@dataclass
class PriorityNode:
    stream_id: int
    weight: int = 16
    parent_id: int = 0
    exclusive: bool = False
    children: Set[int] = field(default_factory=set)

    @property
    def normalized_weight(self) -> float:
        return self.weight / 256.0


class PriorityTree:
    def __init__(self):
        self._nodes: Dict[int, PriorityNode] = {}
        self._root_id = 0
        self._root = PriorityNode(stream_id=0, weight=16)
        self._nodes[0] = self._root

    def add_stream(self, stream_id: int, dependency: int = 0, weight: int = 16, exclusive: bool = False):
        if stream_id in self._nodes:
            self._reprioritize(stream_id, dependency, weight, exclusive)
        else:
            node = PriorityNode(
                stream_id=stream_id,
                weight=weight,
                parent_id=dependency,
                exclusive=exclusive,
            )
            self._nodes[stream_id] = node

            if exclusive:
                self._make_exclusive(stream_id, dependency)
            else:
                self._add_child(dependency, stream_id)

    def _add_child(self, parent_id: int, child_id: int):
        if parent_id in self._nodes:
            self._nodes[parent_id].children.add(child_id)
            self._nodes[child_id].parent_id = parent_id

    def _remove_child(self, parent_id: int, child_id: int):
        if parent_id in self._nodes:
            self._nodes[parent_id].children.discard(child_id)

    def _make_exclusive(self, stream_id: int, dependency_id: int):
        dep_node = self._nodes.get(dependency_id)
        if dep_node is None:
            self._add_child(self._root_id, stream_id)
            return

        children = set(dep_node.children)
        dep_node.children.clear()
        self._add_child(dependency_id, stream_id)

        stream_node = self._nodes[stream_id]
        for child_id in children:
            stream_node.children.add(child_id)
            self._nodes[child_id].parent_id = stream_id

    def _reparent(self, stream_id: int, new_parent_id: int, exclusive: bool = False):
        node = self._nodes[stream_id]
        old_parent_id = node.parent_id

        if old_parent_id == new_parent_id and not exclusive:
            return

        self._remove_child(old_parent_id, stream_id)

        if exclusive:
            self._make_exclusive(stream_id, new_parent_id)
        else:
            self._add_child(new_parent_id, stream_id)

    def _reprioritize(self, stream_id: int, dependency: int, weight: int, exclusive: bool):
        node = self._nodes[stream_id]
        node.weight = weight
        node.exclusive = exclusive

        if node.parent_id != dependency or exclusive:
            self._reparent(stream_id, dependency, exclusive)

    def remove_stream(self, stream_id: int):
        if stream_id not in self._nodes or stream_id == self._root_id:
            return

        node = self._nodes[stream_id]
        parent_id = node.parent_id
        children = node.children

        self._remove_child(parent_id, stream_id)

        for child_id in children:
            self._add_child(parent_id, child_id)

        del self._nodes[stream_id]

    def get_parent(self, stream_id: int) -> Optional[int]:
        node = self._nodes.get(stream_id)
        if node is None or stream_id == self._root_id:
            return None
        return node.parent_id

    def get_children(self, stream_id: int) -> Set[int]:
        node = self._nodes.get(stream_id)
        if node is None:
            return set()
        return set(node.children)

    def get_weight(self, stream_id: int) -> int:
        node = self._nodes.get(stream_id)
        if node is None:
            return 16
        return node.weight

    def compute_send_order(self, active_streams: List[int]) -> List[int]:
        if not active_streams:
            return []

        allocations: Dict[int, float] = {}
        self._allocate_resources(self._root_id, 1.0, set(active_streams), allocations)

        sorted_streams = sorted(active_streams, key=lambda s: allocations.get(s, 0), reverse=True)
        return sorted_streams

    def _allocate_resources(self, node_id: int, resource: float, active_streams: Set[int], allocations: Dict[int, float]):
        node = self._nodes.get(node_id)
        if node is None:
            return

        children = [c for c in node.children if c in self._nodes]
        if not children:
            return

        total_weight = sum(self._nodes[c].weight for c in children)
        if total_weight == 0:
            return

        for child_id in children:
            child = self._nodes[child_id]
            child_share = resource * (child.weight / total_weight)

            if child_id in active_streams:
                allocations[child_id] = child_share + allocations.get(child_id, 0)

            self._allocate_resources(child_id, child_share, active_streams, allocations)

    def get_node(self, stream_id: int) -> Optional[PriorityNode]:
        return self._nodes.get(stream_id)

    def all_streams(self) -> List[int]:
        return [s for s in self._nodes.keys() if s != self._root_id]

    def __contains__(self, stream_id: int) -> bool:
        return stream_id in self._nodes
