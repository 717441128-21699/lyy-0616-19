import hashlib
import bisect
from typing import List, Dict, Optional, Tuple
from config import VIRTUAL_NODES


class HashRing:
    def __init__(self, virtual_nodes: int = VIRTUAL_NODES):
        self.virtual_nodes = virtual_nodes
        self._ring: List[int] = []
        self._nodes: Dict[int, str] = {}
        self._node_vnodes: Dict[str, List[int]] = {}
    
    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)
    
    def _get_vnode_key(self, node_id: str, vnode_index: int) -> str:
        return f'{node_id}#vn#{vnode_index}'
    
    def add_node(self, node_id: str) -> List[Tuple[int, int]]:
        if node_id in self._node_vnodes:
            return []
        
        vnode_hashes = []
        affected_ranges = []
        ring_size = len(self._ring)
        
        for i in range(self.virtual_nodes):
            vnode_key = self._get_vnode_key(node_id, i)
            h = self._hash(vnode_key)
            
            if h in self._nodes:
                continue
            
            vnode_hashes.append(h)
            self._nodes[h] = node_id
            
            if ring_size > 0:
                idx = bisect.bisect_left(self._ring, h)
                if idx < ring_size:
                    successor_hash = self._ring[idx]
                else:
                    successor_hash = self._ring[0]
                
                prev_idx = idx - 1 if idx > 0 else ring_size - 1
                predecessor_hash = self._ring[prev_idx]
                
                if idx == 0:
                    affected_ranges.append((self._ring[-1] + 1, (1 << 128) - 1))
                    affected_ranges.append((0, h))
                else:
                    affected_ranges.append((predecessor_hash + 1, h))
        
        for h in vnode_hashes:
            bisect.insort(self._ring, h)
        
        self._node_vnodes[node_id] = vnode_hashes
        return self._merge_ranges(affected_ranges)
    
    def remove_node(self, node_id: str) -> List[Tuple[int, int]]:
        if node_id not in self._node_vnodes:
            return []
        
        vnode_hashes = self._node_vnodes[node_id]
        affected_ranges = []
        
        for h in vnode_hashes:
            if h not in self._nodes:
                continue
            
            idx = bisect.bisect_left(self._ring, h)
            ring_size = len(self._ring)
            
            prev_idx = idx - 1 if idx > 0 else ring_size - 1
            predecessor_hash = self._ring[prev_idx]
            
            next_idx = (idx + 1) % ring_size
            successor_hash = self._ring[next_idx]
            
            if idx == ring_size - 1:
                affected_ranges.append((predecessor_hash + 1, (1 << 128) - 1))
                affected_ranges.append((0, h))
            else:
                affected_ranges.append((predecessor_hash + 1, h))
            
            del self._nodes[h]
            self._ring.pop(idx)
        
        del self._node_vnodes[node_id]
        return self._merge_ranges(affected_ranges)
    
    def get_node(self, key: str) -> Optional[str]:
        if not self._ring:
            return None
        
        h = self._hash(key)
        idx = bisect.bisect_left(self._ring, h)
        
        if idx >= len(self._ring):
            idx = 0
        
        return self._nodes.get(self._ring[idx])
    
    def get_nodes_for_range(self, start: int, end: int) -> List[str]:
        if not self._ring:
            return []
        
        nodes = set()
        
        if start <= end:
            for h in self._ring:
                if start <= h <= end:
                    nodes.add(self._nodes[h])
        else:
            for h in self._ring:
                if h >= start or h <= end:
                    nodes.add(self._nodes[h])
        
        return list(nodes)
    
    def get_predecessor(self, node_id: str) -> Optional[str]:
        if node_id not in self._node_vnodes:
            return None
        
        vnode_hashes = self._node_vnodes[node_id]
        if not vnode_hashes:
            return None
        
        min_vnode = min(vnode_hashes)
        idx = bisect.bisect_left(self._ring, min_vnode)
        
        if idx == 0:
            pred_idx = len(self._ring) - 1
        else:
            pred_idx = idx - 1
        
        return self._nodes.get(self._ring[pred_idx])
    
    def get_successor(self, node_id: str) -> Optional[str]:
        if node_id not in self._node_vnodes:
            return None
        
        vnode_hashes = self._node_vnodes[node_id]
        if not vnode_hashes:
            return None
        
        max_vnode = max(vnode_hashes)
        idx = bisect.bisect_left(self._ring, max_vnode)
        
        if idx == len(self._ring) - 1:
            succ_idx = 0
        else:
            succ_idx = idx + 1
        
        return self._nodes.get(self._ring[succ_idx])
    
    def get_nodes(self) -> List[str]:
        return list(self._node_vnodes.keys())
    
    def get_key_range_for_node(self, node_id: str) -> List[Tuple[int, int]]:
        if node_id not in self._node_vnodes:
            return []
        
        vnode_hashes = sorted(self._node_vnodes[node_id])
        if not vnode_hashes:
            return []
        
        ranges = []
        ring_size = len(self._ring)
        
        for vh in vnode_hashes:
            idx = bisect.bisect_left(self._ring, vh)
            prev_idx = idx - 1 if idx > 0 else ring_size - 1
            predecessor_hash = self._ring[prev_idx]
            
            if prev_idx == ring_size - 1 and idx == 0:
                ranges.append((predecessor_hash + 1, (1 << 128) - 1))
                ranges.append((0, vh))
            else:
                ranges.append((predecessor_hash + 1, vh))
        
        return self._merge_ranges(ranges)
    
    def is_key_in_range(self, key: str, ranges: List[Tuple[int, int]]) -> bool:
        h = self._hash(key)
        for start, end in ranges:
            if start <= end:
                if start <= h <= end:
                    return True
            else:
                if h >= start or h <= end:
                    return True
        return False
    
    def get_load_distribution(self, sample_keys: List[str]) -> Dict[str, int]:
        distribution = {node: 0 for node in self._node_vnodes.keys()}
        
        for key in sample_keys:
            node = self.get_node(key)
            if node:
                distribution[node] = distribution.get(node, 0) + 1
        
        return distribution
    
    def calculate_balance_score(self, sample_size: int = 10000) -> float:
        import random
        import string
        
        sample_keys = [''.join(random.choices(string.ascii_letters + string.digits, k=20)) 
                      for _ in range(sample_size)]
        
        distribution = self.get_load_distribution(sample_keys)
        if not distribution:
            return 0.0
        
        counts = list(distribution.values())
        ideal = sample_size / len(counts) if counts else 0
        
        if ideal == 0:
            return 0.0
        
        variance = sum((c - ideal) ** 2 for c in counts) / len(counts)
        std_dev = variance ** 0.5
        balance_ratio = 1.0 - (std_dev / ideal)
        
        return max(0.0, min(1.0, balance_ratio))
    
    @staticmethod
    def _merge_ranges(ranges: List[Tuple[int, int]]) -> List[Tuple[int, int]]:
        if not ranges:
            return []
        
        sorted_ranges = sorted(ranges, key=lambda x: x[0])
        merged = [sorted_ranges[0]]
        
        for current_start, current_end in sorted_ranges[1:]:
            last_start, last_end = merged[-1]
            
            if current_start <= last_end + 1:
                new_end = max(last_end, current_end)
                merged[-1] = (last_start, new_end)
            else:
                merged.append((current_start, current_end))
        
        return merged
    
    def __len__(self) -> int:
        return len(self._node_vnodes)
    
    def __contains__(self, node_id: str) -> bool:
        return node_id in self._node_vnodes
    
    def __str__(self) -> str:
        return f'HashRing(nodes={len(self._node_vnodes)}, vnodes={len(self._ring)}, virtual_nodes_per_node={self.virtual_nodes})'
    
    def __repr__(self) -> str:
        return self.__str__()
