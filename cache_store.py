import time
import threading
from typing import Dict, Optional, List, Tuple, Iterator
from dataclasses import dataclass, field

from config import DEFAULT_CACHE_TTL
from hash_ring import HashRing


@dataclass
class CacheEntry:
    key: str
    value: str
    created_at: float = field(default_factory=time.time)
    expires_at: float = 0
    version: int = 1
    
    def is_expired(self) -> bool:
        if self.expires_at == 0:
            return False
        return time.time() > self.expires_at
    
    def ttl_remaining(self) -> float:
        if self.expires_at == 0:
            return -1
        return max(0, self.expires_at - time.time())
    
    def to_dict(self) -> dict:
        return {
            'key': self.key,
            'value': self.value,
            'created_at': self.created_at,
            'expires_at': self.expires_at,
            'version': self.version
        }
    
    @classmethod
    def from_dict(cls, data: dict) -> 'CacheEntry':
        return cls(
            key=data['key'],
            value=data['value'],
            created_at=data.get('created_at', time.time()),
            expires_at=data.get('expires_at', 0),
            version=data.get('version', 1)
        )


class CacheStore:
    def __init__(self):
        self._data: Dict[str, CacheEntry] = {}
        self._lock = threading.RLock()
    
    def set(self, key: str, value: str, ttl: int = DEFAULT_CACHE_TTL) -> bool:
        with self._lock:
            expires_at = time.time() + ttl if ttl > 0 else 0
            existing = self._data.get(key)
            version = existing.version + 1 if existing else 1
            
            self._data[key] = CacheEntry(
                key=key,
                value=value,
                expires_at=expires_at,
                version=version
            )
            return True
    
    def get(self, key: str) -> Optional[str]:
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            
            if entry.is_expired():
                del self._data[key]
                return None
            
            return entry.value
    
    def get_entry(self, key: str) -> Optional[CacheEntry]:
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            
            if entry.is_expired():
                del self._data[key]
                return None
            
            return entry
    
    def delete(self, key: str) -> bool:
        with self._lock:
            if key in self._data:
                del self._data[key]
                return True
            return False
    
    def exists(self, key: str) -> bool:
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return False
            if entry.is_expired():
                del self._data[key]
                return False
            return True
    
    def get_all_entries(self) -> Dict[str, CacheEntry]:
        with self._lock:
            self._cleanup_expired()
            return dict(self._data)
    
    def get_keys_in_range(self, ranges: List[Tuple[int, int]], hash_ring: HashRing) -> Dict[str, CacheEntry]:
        result = {}
        with self._lock:
            self._cleanup_expired()
            for key, entry in self._data.items():
                if hash_ring.is_key_in_range(key, ranges):
                    result[key] = entry
        return result
    
    def batch_set(self, entries: List[CacheEntry]) -> int:
        count = 0
        with self._lock:
            for entry in entries:
                existing = self._data.get(entry.key)
                if existing:
                    if entry.version >= existing.version:
                        self._data[entry.key] = entry
                        count += 1
                else:
                    self._data[entry.key] = entry
                    count += 1
        return count
    
    def batch_delete(self, keys: List[str]) -> int:
        count = 0
        with self._lock:
            for key in keys:
                if key in self._data:
                    del self._data[key]
                    count += 1
        return count
    
    def cleanup_expired(self) -> int:
        with self._lock:
            return self._cleanup_expired()
    
    def _cleanup_expired(self) -> int:
        expired_keys = [
            key for key, entry in self._data.items()
            if entry.is_expired()
        ]
        for key in expired_keys:
            del self._data[key]
        return len(expired_keys)
    
    def size(self) -> int:
        with self._lock:
            self._cleanup_expired()
            return len(self._data)
    
    def keys(self) -> List[str]:
        with self._lock:
            self._cleanup_expired()
            return list(self._data.keys())
    
    def values(self) -> List[str]:
        with self._lock:
            self._cleanup_expired()
            return [entry.value for entry in self._data.values()]
    
    def items(self) -> List[Tuple[str, str]]:
        with self._lock:
            self._cleanup_expired()
            return [(k, v.value) for k, v in self._data.items()]
    
    def clear(self) -> None:
        with self._lock:
            self._data.clear()
    
    def iterate_entries(self) -> Iterator[Tuple[str, CacheEntry]]:
        with self._lock:
            self._cleanup_expired()
            for key, entry in self._data.items():
                yield key, entry
    
    def __contains__(self, key: str) -> bool:
        return self.exists(key)
    
    def __len__(self) -> int:
        return self.size()
    
    def __getitem__(self, key: str) -> Optional[str]:
        return self.get(key)
    
    def __setitem__(self, key: str, value: str):
        self.set(key, value)
    
    def __delitem__(self, key: str):
        self.delete(key)
    
    def __iter__(self) -> Iterator[str]:
        return iter(self.keys())
