import asyncio
import time
import uuid
from typing import Dict, List, Optional, Tuple, Set, Callable
from dataclasses import dataclass, field
from enum import Enum

from hash_ring import HashRing
from cache_store import CacheStore, CacheEntry
from protocol import MessageType, Protocol, NodeStatus
from config import (
    MIGRATION_CHUNK_SIZE,
    MIGRATION_IN_FLIGHT_TIMEOUT
)


class MigrationState(Enum):
    IDLE = 'idle'
    PREPARING = 'preparing'
    TRANSFERRING = 'transferring'
    COMMITTING = 'committing'
    COMPLETED = 'completed'
    ABORTED = 'aborted'


@dataclass
class MigrationTask:
    migration_id: str
    source_node_id: str
    target_node_id: str
    key_ranges: List[Tuple[int, int]]
    state: MigrationState = MigrationState.IDLE
    keys_transferred: int = 0
    keys_total: int = 0
    started_at: float = 0
    completed_at: float = 0
    error: Optional[str] = None


@dataclass
class InFlightMigration:
    migration_id: str
    source_node_id: str
    target_node_id: str
    key_ranges: List[Tuple[int, int]]
    keys: Set[str] = field(default_factory=set)
    started_at: float = field(default_factory=time.time)


class MigrationManager:
    def __init__(
        self,
        local_node_id: str,
        hash_ring: HashRing,
        cache_store: CacheStore,
        send_tcp: Callable[[str, int, MessageType, dict], Optional[dict]],
        on_migration_complete: Optional[Callable[[str], None]] = None
    ):
        self.local_node_id = local_node_id
        self._hash_ring = hash_ring
        self._cache_store = cache_store
        self._send_tcp = send_tcp
        self._on_migration_complete = on_migration_complete
        
        self._outgoing_migrations: Dict[str, MigrationTask] = {}
        self._incoming_migrations: Dict[str, MigrationTask] = {}
        self._in_flight: Dict[str, InFlightMigration] = {}
        
        self._migration_tasks: List[asyncio.Task] = []
        self._lock = asyncio.Lock()
    
    async def handle_local_node_leaving(self, remaining_members: Dict[str, dict]) -> List[MigrationTask]:
        print(f'[Migration] Local node {self.local_node_id} leaving, pushing data to successors')
        
        async with self._lock:
            my_ranges = self._hash_ring.get_key_range_for_node(self.local_node_id)
            
            if not my_ranges:
                print(f'[Migration] No key ranges owned by local node')
                return []
            
            temp_ring = HashRing(virtual_nodes=self._hash_ring.virtual_nodes)
            for member_id in remaining_members:
                if member_id != self.local_node_id:
                    temp_ring.add_node(member_id)
            
            tasks = []
            
            for member_id, member_info in remaining_members.items():
                if member_id == self.local_node_id:
                    continue
                
                successor_ranges = temp_ring.get_key_range_for_node(member_id)
                
                ranges_to_transfer = []
                for my_range in my_ranges:
                    for succ_range in successor_ranges:
                        overlap = self._single_range_overlap(my_range, succ_range)
                        if overlap:
                            ranges_to_transfer.append(overlap)
                
                if ranges_to_transfer:
                    keys_to_transfer = self._cache_store.get_keys_in_range(
                        ranges_to_transfer,
                        self._hash_ring
                    )
                    
                    if keys_to_transfer:
                        task = await self._start_outgoing_migration(
                            source_node_id=self.local_node_id,
                            target_node_id=member_id,
                            target_host=member_info['host'],
                            target_tcp_port=member_info['tcp_port'],
                            key_ranges=ranges_to_transfer,
                            keys=list(keys_to_transfer.keys())
                        )
                        tasks.append(task)
            
            return tasks
    
    async def wait_for_all_migrations(self, timeout: float = 60.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_done = True
            async with self._lock:
                for task in list(self._outgoing_migrations.values()):
                    if task.state.value not in ('completed', 'aborted'):
                        all_done = False
                        break
                if all_done:
                    for task in list(self._incoming_migrations.values()):
                        if task.state.value not in ('completed', 'aborted'):
                            all_done = False
                            break
            
            if all_done:
                return True
            
            await asyncio.sleep(0.5)
        
        return False
    
    async def handle_node_joined(self, new_node_id: str, all_members: Dict[str, dict]) -> List[MigrationTask]:
        print(f'[Migration] Node {new_node_id} joined, preparing data migration')
        
        async with self._lock:
            affected_ranges = self._hash_ring.add_node(new_node_id)
            
            if not affected_ranges:
                print(f'[Migration] No key ranges affected by node {new_node_id}')
                return []
            
            my_old_ranges = self._hash_ring.get_key_range_for_node(self.local_node_id)
            
            tasks = []
            
            for member_id, member_info in all_members.items():
                if member_id == self.local_node_id:
                    continue
                
                if member_id != new_node_id:
                    continue
                
                my_keys_for_new_node = self._cache_store.get_keys_in_range(
                    affected_ranges, 
                    self._hash_ring
                )
                
                if my_keys_for_new_node:
                    task = await self._start_outgoing_migration(
                        source_node_id=self.local_node_id,
                        target_node_id=new_node_id,
                        target_host=member_info['host'],
                        target_tcp_port=member_info['tcp_port'],
                        key_ranges=affected_ranges,
                        keys=list(my_keys_for_new_node.keys())
                    )
                    tasks.append(task)
            
            return tasks
    
    async def handle_node_left(self, left_node_id: str, remaining_members: Dict[str, dict]) -> List[MigrationTask]:
        print(f'[Migration] Node {left_node_id} left, redistributing its keys')
        
        async with self._lock:
            affected_ranges = self._hash_ring.remove_node(left_node_id)
            
            if not affected_ranges:
                return []
            
            my_new_ranges = self._hash_ring.get_key_range_for_node(self.local_node_id)
            
            tasks = []
            
            for member_id, member_info in remaining_members.items():
                if member_id == self.local_node_id:
                    continue
                
                if member_id == left_node_id:
                    continue
                
                for my_range in my_new_ranges:
                    overlap = self._range_overlap(my_range, affected_ranges)
                    if overlap:
                        task = await self._request_incoming_migration(
                            source_node_id=member_id,
                            source_host=member_info['host'],
                            source_tcp_port=member_info['tcp_port'],
                            key_ranges=overlap
                        )
                        if task:
                            tasks.append(task)
            
            return tasks
    
    async def _start_outgoing_migration(
        self,
        source_node_id: str,
        target_node_id: str,
        target_host: str,
        target_tcp_port: int,
        key_ranges: List[Tuple[int, int]],
        keys: List[str]
    ) -> MigrationTask:
        migration_id = str(uuid.uuid4())
        
        task = MigrationTask(
            migration_id=migration_id,
            source_node_id=source_node_id,
            target_node_id=target_node_id,
            key_ranges=key_ranges,
            state=MigrationState.PREPARING,
            keys_total=len(keys),
            started_at=time.time()
        )
        
        self._outgoing_migrations[migration_id] = task
        
        in_flight = InFlightMigration(
            migration_id=migration_id,
            source_node_id=source_node_id,
            target_node_id=target_node_id,
            key_ranges=key_ranges,
            keys=set(keys)
        )
        self._in_flight[migration_id] = in_flight
        
        migration_task = asyncio.create_task(
            self._execute_outgoing_migration(
                migration_id,
                target_host,
                target_tcp_port,
                keys
            )
        )
        self._migration_tasks.append(migration_task)
        
        return task
    
    async def _execute_outgoing_migration(
        self,
        migration_id: str,
        target_host: str,
        target_tcp_port: int,
        keys: List[str]
    ):
        task = self._outgoing_migrations.get(migration_id)
        if not task:
            return
        
        try:
            prepare_payload = {
                'migration_id': migration_id,
                'source_node_id': task.source_node_id,
                'target_node_id': task.target_node_id,
                'key_ranges': task.key_ranges,
                'keys_total': len(keys)
            }
            
            response = await asyncio.to_thread(
                self._send_tcp,
                target_host,
                target_tcp_port,
                MessageType.MIGRATION_PREPARE,
                prepare_payload
            )
            
            if not response or not response.get('success'):
                raise Exception('Migration prepare failed')
            
            task.state = MigrationState.TRANSFERRING
            
            entries_to_transfer = []
            for key in keys:
                entry = self._cache_store.get_entry(key)
                if entry:
                    entries_to_transfer.append(entry.to_dict())
                
                if len(entries_to_transfer) >= MIGRATION_CHUNK_SIZE:
                    await self._send_migration_chunk(
                        migration_id,
                        target_host,
                        target_tcp_port,
                        entries_to_transfer
                    )
                    task.keys_transferred += len(entries_to_transfer)
                    entries_to_transfer = []
            
            if entries_to_transfer:
                await self._send_migration_chunk(
                    migration_id,
                    target_host,
                    target_tcp_port,
                    entries_to_transfer
                )
                task.keys_transferred += len(entries_to_transfer)
            
            task.state = MigrationState.COMMITTING
            
            commit_payload = {
                'migration_id': migration_id
            }
            
            response = await asyncio.to_thread(
                self._send_tcp,
                target_host,
                target_tcp_port,
                MessageType.MIGRATION_COMMIT,
                commit_payload
            )
            
            if not response or not response.get('success'):
                raise Exception('Migration commit failed')
            
            migrated_keys = set(keys)
            self._cache_store.batch_delete(list(migrated_keys))
            
            task.state = MigrationState.COMPLETED
            task.completed_at = time.time()
            
            if migration_id in self._in_flight:
                del self._in_flight[migration_id]
            
            if self._on_migration_complete:
                self._on_migration_complete(task.target_node_id)
            
            print(f'[Migration] Outgoing migration {migration_id} completed: '
                  f'{task.keys_transferred}/{task.keys_total} keys transferred')
            
        except Exception as e:
            task.state = MigrationState.ABORTED
            task.error = str(e)
            
            if migration_id in self._in_flight:
                del self._in_flight[migration_id]
            
            abort_payload = {'migration_id': migration_id}
            try:
                await asyncio.to_thread(
                    self._send_tcp,
                    target_host,
                    target_tcp_port,
                    MessageType.MIGRATION_ABORT,
                    abort_payload
                )
            except:
                pass
            
            print(f'[Migration] Outgoing migration {migration_id} aborted: {e}')
    
    async def _send_migration_chunk(
        self,
        migration_id: str,
        target_host: str,
        target_tcp_port: int,
        entries: List[dict]
    ):
        data_payload = {
            'migration_id': migration_id,
            'entries': entries
        }
        
        response = await asyncio.to_thread(
            self._send_tcp,
            target_host,
            target_tcp_port,
            MessageType.MIGRATION_DATA,
            data_payload
        )
        
        if not response or not response.get('success'):
            raise Exception('Migration data transfer failed')
    
    async def _request_incoming_migration(
        self,
        source_node_id: str,
        source_host: str,
        source_tcp_port: int,
        key_ranges: List[Tuple[int, int]]
    ) -> Optional[MigrationTask]:
        migration_id = str(uuid.uuid4())
        
        task = MigrationTask(
            migration_id=migration_id,
            source_node_id=source_node_id,
            target_node_id=self.local_node_id,
            key_ranges=key_ranges,
            state=MigrationState.PREPARING,
            started_at=time.time()
        )
        
        self._incoming_migrations[migration_id] = task
        
        request_payload = {
            'migration_id': migration_id,
            'source_node_id': source_node_id,
            'target_node_id': self.local_node_id,
            'key_ranges': key_ranges
        }
        
        try:
            response = await asyncio.to_thread(
                self._send_tcp,
                source_host,
                source_tcp_port,
                MessageType.MIGRATION_PREPARE,
                request_payload
            )
            
            if not response or not response.get('success'):
                del self._incoming_migrations[migration_id]
                return None
            
            task.keys_total = response.get('keys_total', 0)
            return task
            
        except Exception as e:
            task.state = MigrationState.ABORTED
            task.error = str(e)
            return None
    
    async def handle_prepare_migration(self, payload: dict) -> dict:
        migration_id = payload.get('migration_id')
        source_node_id = payload.get('source_node_id')
        target_node_id = payload.get('target_node_id')
        key_ranges = payload.get('key_ranges', [])
        keys_total = payload.get('keys_total', 0)
        
        if target_node_id == self.local_node_id:
            task = MigrationTask(
                migration_id=migration_id,
                source_node_id=source_node_id,
                target_node_id=target_node_id,
                key_ranges=key_ranges,
                state=MigrationState.TRANSFERRING,
                keys_total=keys_total,
                started_at=time.time()
            )
            self._incoming_migrations[migration_id] = task
            
            in_flight = InFlightMigration(
                migration_id=migration_id,
                source_node_id=source_node_id,
                target_node_id=target_node_id,
                key_ranges=key_ranges
            )
            self._in_flight[migration_id] = in_flight
            
            return {'success': True, 'migration_id': migration_id}
        
        elif source_node_id == self.local_node_id:
            keys_in_range = self._cache_store.get_keys_in_range(
                key_ranges,
                self._hash_ring
            )
            
            task = MigrationTask(
                migration_id=migration_id,
                source_node_id=source_node_id,
                target_node_id=target_node_id,
                key_ranges=key_ranges,
                state=MigrationState.PREPARING,
                keys_total=len(keys_in_range),
                started_at=time.time()
            )
            self._outgoing_migrations[migration_id] = task
            
            in_flight = InFlightMigration(
                migration_id=migration_id,
                source_node_id=source_node_id,
                target_node_id=target_node_id,
                key_ranges=key_ranges,
                keys=set(keys_in_range.keys())
            )
            self._in_flight[migration_id] = in_flight
            
            return {'success': True, 'migration_id': migration_id, 'keys_total': len(keys_in_range)}
        
        return {'success': False, 'error': 'Not involved in this migration'}
    
    async def handle_migration_data(self, payload: dict) -> dict:
        migration_id = payload.get('migration_id')
        entries_data = payload.get('entries', [])
        
        task = self._incoming_migrations.get(migration_id)
        if not task:
            return {'success': False, 'error': 'Unknown migration'}
        
        try:
            entries = [CacheEntry.from_dict(e) for e in entries_data]
            count = self._cache_store.batch_set(entries)
            
            task.keys_transferred += count
            
            if migration_id in self._in_flight:
                self._in_flight[migration_id].keys.update(e.key for e in entries)
            
            return {'success': True, 'count': count}
        except Exception as e:
            return {'success': False, 'error': str(e)}
    
    async def handle_commit_migration(self, payload: dict) -> dict:
        migration_id = payload.get('migration_id')
        
        task = self._incoming_migrations.get(migration_id)
        if not task:
            return {'success': False, 'error': 'Unknown migration'}
        
        task.state = MigrationState.COMPLETED
        task.completed_at = time.time()
        
        if migration_id in self._in_flight:
            del self._in_flight[migration_id]
        
        if self._on_migration_complete:
            self._on_migration_complete(task.target_node_id)
        
        print(f'[Migration] Incoming migration {migration_id} completed: '
              f'{task.keys_transferred}/{task.keys_total} keys received')
        
        return {'success': True}
    
    async def handle_abort_migration(self, payload: dict) -> dict:
        migration_id = payload.get('migration_id')
        
        for task_dict in [self._incoming_migrations, self._outgoing_migrations]:
            task = task_dict.get(migration_id)
            if task:
                task.state = MigrationState.ABORTED
                task.error = 'Aborted by peer'
                break
        
        if migration_id in self._in_flight:
            del self._in_flight[migration_id]
        
        return {'success': True}
    
    def is_key_in_migration(self, key: str) -> Tuple[bool, Optional[str], Optional[str]]:
        for in_flight in self._in_flight.values():
            if self._hash_ring.is_key_in_range(key, in_flight.key_ranges):
                if in_flight.source_node_id == self.local_node_id:
                    return True, 'source', in_flight.migration_id
                elif in_flight.target_node_id == self.local_node_id:
                    return True, 'target', in_flight.migration_id
        
        return False, None, None
    
    def route_during_migration(self, key: str) -> Optional[str]:
        is_migrating, role, migration_id = self.is_key_in_migration(key)
        
        if not is_migrating:
            return None
        
        in_flight = self._in_flight.get(migration_id)
        if not in_flight:
            return None
        
        if role == 'source':
            entry = self._cache_store.get_entry(key)
            if entry and entry.key in in_flight.keys:
                return in_flight.target_node_id
        
        elif role == 'target':
            if key in in_flight.keys:
                return self.local_node_id
            else:
                return in_flight.source_node_id
        
        return None
    
    def get_migration_status(self, migration_id: str) -> Optional[MigrationTask]:
        task = self._outgoing_migrations.get(migration_id)
        if task:
            return task
        return self._incoming_migrations.get(migration_id)
    
    def get_all_migrations(self) -> Dict[str, MigrationTask]:
        result = {}
        result.update(self._outgoing_migrations)
        result.update(self._incoming_migrations)
        return result
    
    def cleanup_completed_migrations(self, max_age: float = 300.0):
        now = time.time()
        for task_dict in [self._outgoing_migrations, self._incoming_migrations]:
            to_delete = [
                mid for mid, task in task_dict.items()
                if task.state in {MigrationState.COMPLETED, MigrationState.ABORTED}
                and now - task.completed_at > max_age
            ]
            for mid in to_delete:
                del task_dict[mid]
    
    @staticmethod
    def _range_overlap(
        range1: Tuple[int, int],
        ranges: List[Tuple[int, int]]
    ) -> List[Tuple[int, int]]:
        overlaps = []
        for r2 in ranges:
            overlap = MigrationManager._single_range_overlap(range1, r2)
            if overlap:
                overlaps.append(overlap)
        return overlaps
    
    @staticmethod
    def _single_range_overlap(
        r1: Tuple[int, int],
        r2: Tuple[int, int]
    ) -> Optional[Tuple[int, int]]:
        s1, e1 = r1
        s2, e2 = r2
        
        if s1 <= e1 and s2 <= e2:
            start = max(s1, s2)
            end = min(e1, e2)
            if start <= end:
                return (start, end)
        else:
            if s1 > e1 and s2 <= e2:
                overlap1 = MigrationManager._single_range_overlap((s1, (1 << 128) - 1), r2)
                overlap2 = MigrationManager._single_range_overlap((0, e1), r2)
                if overlap1:
                    return overlap1
                if overlap2:
                    return overlap2
            elif s1 <= e1 and s2 > e2:
                overlap1 = MigrationManager._single_range_overlap(r1, (s2, (1 << 128) - 1))
                overlap2 = MigrationManager._single_range_overlap(r1, (0, e2))
                if overlap1:
                    return overlap1
                if overlap2:
                    return overlap2
        
        return None
    
    async def stop(self):
        for task in self._migration_tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._migration_tasks.clear()
