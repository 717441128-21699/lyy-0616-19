import asyncio
import time
import random
import uuid
from typing import Dict, List, Optional, Set, Callable, Tuple
from dataclasses import dataclass, field

from protocol import NodeStatus, MessageType, Protocol
from config import (
    GOSSIP_INTERVAL,
    GOSSIP_FANOUT,
    GOSSIP_SUSPICION_TIMEOUT,
    GOSSIP_CLEANUP_TIMEOUT
)


@dataclass
class MemberInfo:
    node_id: str
    host: str
    tcp_port: int
    udp_port: int
    status: NodeStatus = NodeStatus.ALIVE
    incarnation: int = 0
    last_update: float = field(default_factory=time.time)
    metadata: Dict = field(default_factory=dict)
    
    def to_dict(self) -> dict:
        return {
            'node_id': self.node_id,
            'host': self.host,
            'tcp_port': self.tcp_port,
            'udp_port': self.udp_port,
            'status': self.status.value,
            'incarnation': self.incarnation,
            'last_update': self.last_update,
            'metadata': self.metadata
        }
    
    @classmethod
    def from_dict(cls, data: dict) -> 'MemberInfo':
        return cls(
            node_id=data['node_id'],
            host=data['host'],
            tcp_port=data['tcp_port'],
            udp_port=data['udp_port'],
            status=NodeStatus(data['status']),
            incarnation=data.get('incarnation', 0),
            last_update=data.get('last_update', time.time()),
            metadata=data.get('metadata', {})
        )
    
    def should_update(self, other: 'MemberInfo') -> bool:
        if other.incarnation > self.incarnation:
            return True
        if other.incarnation == self.incarnation:
            if other.status.value == NodeStatus.LEFT.value:
                return True
            if other.status.value == NodeStatus.SUSPECT.value and self.status.value == NodeStatus.ALIVE.value:
                return True
        return False


class GossipProtocol:
    def __init__(
        self,
        local_node_id: str,
        local_host: str,
        local_tcp_port: int,
        local_udp_port: int,
        send_udp: Callable[[str, int, bytes], None],
        on_membership_change: Optional[Callable[[str, NodeStatus, NodeStatus], None]] = None
    ):
        self.local_node_id = local_node_id
        self.local_host = local_host
        self.local_tcp_port = local_tcp_port
        self.local_udp_port = local_udp_port
        self._send_udp = send_udp
        self._on_membership_change = on_membership_change
        
        self._members: Dict[str, MemberInfo] = {}
        self._message_ids: Set[str] = set()
        self._message_id_window: List[Tuple[str, float]] = []
        
        self._gossip_task: Optional[asyncio.Task] = None
        self._cleanup_task: Optional[asyncio.Task] = None
        self._running = False
        
        self._lock = asyncio.Lock()
        
        self._add_local_member()
    
    def _add_local_member(self):
        local_member = MemberInfo(
            node_id=self.local_node_id,
            host=self.local_host,
            tcp_port=self.local_tcp_port,
            udp_port=self.local_udp_port,
            status=NodeStatus.ALIVE,
            incarnation=1
        )
        self._members[self.local_node_id] = local_member
    
    async def start(self):
        self._running = True
        self._gossip_task = asyncio.create_task(self._gossip_loop())
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
    
    async def stop(self):
        self._running = False
        
        if self._gossip_task:
            self._gossip_task.cancel()
            try:
                await self._gossip_task
            except asyncio.CancelledError:
                pass
        
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass
    
    async def join_cluster(self, seed_host: str, seed_udp_port: int):
        join_msg = {
            'message_id': self._generate_message_id(),
            'sender': self.local_node_id,
            'member': self._members[self.local_node_id].to_dict(),
            'timestamp': time.time()
        }
        
        data = Protocol.encode(MessageType.CLUSTER_JOIN, join_msg)
        self._send_udp(seed_host, seed_udp_port, data)
    
    async def leave_cluster(self):
        async with self._lock:
            local_member = self._members[self.local_node_id]
            local_member.status = NodeStatus.LEFT
            local_member.incarnation += 1
            local_member.last_update = time.time()
        
        await self._gossip_membership([self.local_node_id])
        await asyncio.sleep(GOSSIP_INTERVAL * 2)
    
    async def handle_message(self, msg_type: MessageType, payload: dict, source_host: str, source_port: int):
        if msg_type == MessageType.GOSSIP_SYNC:
            await self._handle_gossip_sync(payload, source_host, source_port)
        elif msg_type == MessageType.GOSSIP_ACK:
            await self._handle_gossip_ack(payload)
        elif msg_type == MessageType.GOSSIP_UPDATE:
            await self._handle_gossip_update(payload)
        elif msg_type == MessageType.CLUSTER_JOIN:
            await self._handle_cluster_join(payload, source_host, source_port)
        elif msg_type == MessageType.CLUSTER_LEAVE:
            await self._handle_cluster_leave(payload)
        elif msg_type == MessageType.PROBE:
            await self._handle_probe(payload, source_host, source_port)
        elif msg_type == MessageType.PROBE_ACK:
            await self._handle_probe_ack(payload)
    
    async def _gossip_loop(self):
        while self._running:
            try:
                await self._gossip_round()
                await asyncio.sleep(GOSSIP_INTERVAL)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f'[Gossip] Error in gossip loop: {e}')
                await asyncio.sleep(GOSSIP_INTERVAL)
    
    async def _gossip_round(self):
        async with self._lock:
            local_member = self._members.get(self.local_node_id)
            if local_member:
                local_member.last_update = time.time()
        
        targets = self._select_gossip_targets()
        if not targets:
            return
        
        members_to_gossip = self._select_members_to_gossip()
        
        for target_node_id in targets:
            member = self._members.get(target_node_id)
            if not member:
                continue
            
            gossip_msg = {
                'message_id': self._generate_message_id(),
                'sender': self.local_node_id,
                'members': [self._members[n].to_dict() for n in members_to_gossip],
                'digest': self._generate_digest(),
                'timestamp': time.time()
            }
            
            data = Protocol.encode(MessageType.GOSSIP_SYNC, gossip_msg)
            self._send_udp(member.host, member.udp_port, data)
    
    def _select_gossip_targets(self) -> List[str]:
        other_nodes = [
            node_id for node_id in self._members.keys()
            if node_id != self.local_node_id 
            and self._members[node_id].status in {NodeStatus.ALIVE, NodeStatus.SUSPECT}
        ]
        
        if len(other_nodes) <= GOSSIP_FANOUT:
            return other_nodes
        
        return random.sample(other_nodes, GOSSIP_FANOUT)
    
    def _select_members_to_gossip(self) -> List[str]:
        all_members = list(self._members.keys())
        if len(all_members) <= GOSSIP_FANOUT * 2:
            return all_members
        
        return random.sample(all_members, min(len(all_members), GOSSIP_FANOUT * 2))
    
    def _generate_digest(self) -> List[dict]:
        return [
            {
                'node_id': m.node_id,
                'incarnation': m.incarnation,
                'status': m.status.value
            }
            for m in self._members.values()
        ]
    
    async def _handle_gossip_sync(self, payload: dict, source_host: str, source_port: int):
        message_id = payload.get('message_id')
        if not message_id or self._is_duplicate(message_id):
            return
        
        sender = payload.get('sender')
        remote_digest = payload.get('digest', [])
        remote_members = payload.get('members', [])
        
        async with self._lock:
            sender_member = self._members.get(sender)
            if sender_member and sender_member.status != NodeStatus.LEFT:
                sender_member.last_update = time.time()
                if sender_member.status == NodeStatus.SUSPECT:
                    sender_member.status = NodeStatus.ALIVE
                    sender_member.incarnation += 1
                    
                    if self._on_membership_change:
                        self._on_membership_change(sender, NodeStatus.SUSPECT, NodeStatus.ALIVE)
        
        updates_needed = []
        remote_needs = []
        
        async with self._lock:
            for remote_member_data in remote_members:
                try:
                    remote_member = MemberInfo.from_dict(remote_member_data)
                    await self._update_member(remote_member)
                except Exception as e:
                    print(f'[Gossip] Error updating member: {e}')
            
            for remote_d in remote_digest:
                local = self._members.get(remote_d['node_id'])
                if not local:
                    remote_needs.append(remote_d['node_id'])
                elif local.incarnation > remote_d['incarnation']:
                    updates_needed.append(remote_d['node_id'])
            
            for local_id, local_member in self._members.items():
                found = False
                for remote_d in remote_digest:
                    if remote_d['node_id'] == local_id:
                        found = True
                        if remote_d['incarnation'] > local_member.incarnation:
                            remote_needs.append(local_id)
                        break
                if not found:
                    updates_needed.append(local_id)
        
        ack_msg = {
            'message_id': self._generate_message_id(),
            'sender': self.local_node_id,
            'updates': [self._members[n].to_dict() for n in updates_needed if n in self._members],
            'requested': remote_needs,
            'timestamp': time.time()
        }
        
        data = Protocol.encode(MessageType.GOSSIP_ACK, ack_msg)
        self._send_udp(source_host, source_port, data)
    
    async def _handle_gossip_ack(self, payload: dict):
        message_id = payload.get('message_id')
        if not message_id or self._is_duplicate(message_id):
            return
        
        sender = payload.get('sender')
        updates = payload.get('updates', [])
        requested = payload.get('requested', [])
        
        async with self._lock:
            sender_member = self._members.get(sender)
            if sender_member and sender_member.status != NodeStatus.LEFT:
                sender_member.last_update = time.time()
                if sender_member.status == NodeStatus.SUSPECT:
                    sender_member.status = NodeStatus.ALIVE
                    sender_member.incarnation += 1
                    
                    if self._on_membership_change:
                        self._on_membership_change(sender, NodeStatus.SUSPECT, NodeStatus.ALIVE)
        
        async with self._lock:
            for member_data in updates:
                try:
                    member = MemberInfo.from_dict(member_data)
                    await self._update_member(member)
                except Exception as e:
                    print(f'[Gossip] Error applying update: {e}')
        
        if requested:
            update_msg = {
                'message_id': self._generate_message_id(),
                'sender': self.local_node_id,
                'updates': [self._members[n].to_dict() for n in requested if n in self._members],
                'timestamp': time.time()
            }
            
            for target in self._select_gossip_targets():
                member = self._members.get(target)
                if member:
                    data = Protocol.encode(MessageType.GOSSIP_UPDATE, update_msg)
                    self._send_udp(member.host, member.udp_port, data)
    
    async def _handle_gossip_update(self, payload: dict):
        message_id = payload.get('message_id')
        if not message_id or self._is_duplicate(message_id):
            return
        
        sender = payload.get('sender')
        updates = payload.get('updates', [])
        
        async with self._lock:
            sender_member = self._members.get(sender)
            if sender_member and sender_member.status != NodeStatus.LEFT:
                sender_member.last_update = time.time()
                if sender_member.status == NodeStatus.SUSPECT:
                    sender_member.status = NodeStatus.ALIVE
                    sender_member.incarnation += 1
                    
                    if self._on_membership_change:
                        self._on_membership_change(sender, NodeStatus.SUSPECT, NodeStatus.ALIVE)
        
        async with self._lock:
            for member_data in updates:
                try:
                    member = MemberInfo.from_dict(member_data)
                    await self._update_member(member)
                except Exception as e:
                    print(f'[Gossip] Error applying update: {e}')
    
    async def _handle_cluster_join(self, payload: dict, source_host: str, source_port: int):
        member_data = payload.get('member')
        if not member_data:
            return
        
        try:
            new_member = MemberInfo.from_dict(member_data)
            new_member.status = NodeStatus.JOINING
            
            async with self._lock:
                await self._update_member(new_member)
            
            welcome_msg = {
                'message_id': self._generate_message_id(),
                'sender': self.local_node_id,
                'updates': [m.to_dict() for m in self._members.values()],
                'timestamp': time.time()
            }
            
            data = Protocol.encode(MessageType.GOSSIP_UPDATE, welcome_msg)
            self._send_udp(source_host, source_port, data)
            
            await self._gossip_membership([new_member.node_id])
            
        except Exception as e:
            print(f'[Gossip] Error handling cluster join: {e}')
    
    async def _handle_cluster_leave(self, payload: dict):
        member_data = payload.get('member')
        if not member_data:
            return
        
        try:
            member = MemberInfo.from_dict(member_data)
            async with self._lock:
                await self._update_member(member)
        except Exception as e:
            print(f'[Gossip] Error handling cluster leave: {e}')
    
    async def _handle_probe(self, payload: dict, source_host: str, source_port: int):
        sender = payload.get('sender')
        probe_id = payload.get('probe_id')
        
        ack_msg = {
            'probe_id': probe_id,
            'responder': self.local_node_id,
            'timestamp': time.time()
        }
        
        data = Protocol.encode(MessageType.PROBE_ACK, ack_msg)
        self._send_udp(source_host, source_port, data)
    
    async def _handle_probe_ack(self, payload: dict):
        probe_id = payload.get('probe_id')
        responder = payload.get('responder')
        
        if responder in self._members:
            async with self._lock:
                member = self._members[responder]
                if member.status == NodeStatus.SUSPECT:
                    member.status = NodeStatus.ALIVE
                    member.incarnation += 1
                    member.last_update = time.time()
                    
                    if self._on_membership_change:
                        self._on_membership_change(responder, NodeStatus.SUSPECT, NodeStatus.ALIVE)
    
    async def _update_member(self, new_member: MemberInfo):
        node_id = new_member.node_id
        old_member = self._members.get(node_id)
        
        if node_id == self.local_node_id and old_member:
            if new_member.status == NodeStatus.LEFT and old_member.status != NodeStatus.LEFT:
                self._members[node_id] = new_member
                if self._on_membership_change:
                    self._on_membership_change(node_id, old_member.status, new_member.status)
            return
        
        if not old_member:
            if new_member.status == NodeStatus.JOINING:
                new_member.status = NodeStatus.ALIVE
                new_member.incarnation += 1
                new_member.last_update = time.time()
            self._members[node_id] = new_member
            if self._on_membership_change:
                self._on_membership_change(node_id, None, new_member.status)
            return
        
        if new_member.status == NodeStatus.JOINING and old_member.status != NodeStatus.JOINING:
            new_member.status = NodeStatus.ALIVE
            new_member.incarnation = max(new_member.incarnation, old_member.incarnation) + 1
            new_member.last_update = time.time()
        
        if old_member.should_update(new_member):
            old_status = old_member.status
            self._members[node_id] = new_member
            
            if self._on_membership_change and old_status != new_member.status:
                self._on_membership_change(node_id, old_status, new_member.status)
    
    async def _gossip_membership(self, node_ids: List[str]):
        update_msg = {
            'message_id': self._generate_message_id(),
            'sender': self.local_node_id,
            'updates': [self._members[n].to_dict() for n in node_ids if n in self._members],
            'timestamp': time.time()
        }
        
        data = Protocol.encode(MessageType.GOSSIP_UPDATE, update_msg)
        
        for target in self._select_gossip_targets():
            member = self._members.get(target)
            if member:
                self._send_udp(member.host, member.udp_port, data)
    
    async def _cleanup_loop(self):
        while self._running:
            try:
                await self._cleanup_members()
                await asyncio.sleep(GOSSIP_INTERVAL)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f'[Gossip] Error in cleanup loop: {e}')
                await asyncio.sleep(GOSSIP_INTERVAL)
    
    async def _cleanup_members(self):
        now = time.time()
        to_remove = []
        to_suspect = []
        
        async with self._lock:
            for node_id, member in self._members.items():
                if node_id == self.local_node_id:
                    continue
                
                if member.status == NodeStatus.LEFT:
                    if now - member.last_update > GOSSIP_CLEANUP_TIMEOUT:
                        to_remove.append(node_id)
                elif member.status == NodeStatus.SUSPECT:
                    if now - member.last_update > GOSSIP_CLEANUP_TIMEOUT:
                        to_remove.append(node_id)
                elif member.status == NodeStatus.ALIVE:
                    if now - member.last_update > GOSSIP_SUSPICION_TIMEOUT:
                        to_suspect.append(node_id)
            
            for node_id in to_suspect:
                member = self._members[node_id]
                old_status = member.status
                member.status = NodeStatus.SUSPECT
                member.incarnation += 1
                member.last_update = now
                
                if self._on_membership_change:
                    self._on_membership_change(node_id, old_status, NodeStatus.SUSPECT)
            
            for node_id in to_remove:
                member = self._members[node_id]
                old_status = member.status
                del self._members[node_id]
                
                if self._on_membership_change:
                    self._on_membership_change(node_id, old_status, None)
        
        if to_suspect:
            await self._gossip_membership(to_suspect)
    
    def get_members(self) -> Dict[str, MemberInfo]:
        return dict(self._members)
    
    def get_alive_members(self) -> Dict[str, MemberInfo]:
        return {
            node_id: member 
            for node_id, member in self._members.items()
            if member.status == NodeStatus.ALIVE
        }
    
    def get_member(self, node_id: str) -> Optional[MemberInfo]:
        return self._members.get(node_id)
    
    def _generate_message_id(self) -> str:
        msg_id = str(uuid.uuid4())
        self._message_ids.add(msg_id)
        self._message_id_window.append((msg_id, time.time()))
        
        cutoff = time.time() - 60
        while self._message_id_window and self._message_id_window[0][1] < cutoff:
            old_id, _ = self._message_id_window.pop(0)
            self._message_ids.discard(old_id)
        
        return msg_id
    
    def _is_duplicate(self, message_id: str) -> bool:
        if message_id in self._message_ids:
            return True
        return False
    
    def __len__(self) -> int:
        return len(self._members)
