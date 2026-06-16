import asyncio
import socket
import time
import uuid
from typing import Dict, Optional, Callable
from dataclasses import dataclass

from config import (
    TCP_BUFFER_SIZE,
    UDP_BUFFER_SIZE,
    VIRTUAL_NODES,
    DEFAULT_CACHE_TTL
)
from protocol import MessageType, Protocol, NodeStatus
from hash_ring import HashRing
from gossip import GossipProtocol, MemberInfo
from cache_store import CacheStore
from migration import MigrationManager


@dataclass
class CacheNodeConfig:
    node_id: str
    host: str
    tcp_port: int
    udp_port: int
    virtual_nodes: int = VIRTUAL_NODES


class CacheNode:
    def __init__(self, config: CacheNodeConfig):
        self.config = config
        self.node_id = config.node_id
        self.host = config.host
        self.tcp_port = config.tcp_port
        self.udp_port = config.udp_port
        
        self._hash_ring = HashRing(virtual_nodes=config.virtual_nodes)
        self._cache_store = CacheStore()
        self._migration_manager = MigrationManager(
            local_node_id=self.node_id,
            hash_ring=self._hash_ring,
            cache_store=self._cache_store,
            send_tcp=self._send_tcp,
            on_migration_complete=self._on_migration_complete
        )
        self._gossip = GossipProtocol(
            local_node_id=self.node_id,
            local_host=self.host,
            local_tcp_port=self.tcp_port,
            local_udp_port=self.udp_port,
            send_udp=self._send_udp,
            on_membership_change=self._on_membership_change
        )
        
        self._tcp_server: Optional[asyncio.Server] = None
        self._udp_transport: Optional[asyncio.DatagramTransport] = None
        self._udp_protocol: Optional[asyncio.DatagramProtocol] = None
        
        self._running = False
        self._lock = asyncio.Lock()
    
    async def start(self, seed_host: Optional[str] = None, seed_udp_port: Optional[int] = None):
        print(f'[Node {self.node_id}] Starting cache node on {self.host}:{self.tcp_port} (TCP), {self.host}:{self.udp_port} (UDP)')
        
        self._running = True
        
        await self._start_tcp_server()
        await self._start_udp_server()
        
        await self._gossip.start()
        
        self._hash_ring.add_node(self.node_id)
        
        if seed_host and seed_udp_port:
            print(f'[Node {self.node_id}] Joining cluster via {seed_host}:{seed_udp_port}')
            await self._gossip.join_cluster(seed_host, seed_udp_port)
        
        print(f'[Node {self.node_id}] Started successfully')
    
    async def stop(self):
        print(f'[Node {self.node_id}] Gracefully stopping cache node')
        
        if not self._running:
            print(f'[Node {self.node_id}] Already stopped')
            return
        
        alive_members = self._gossip.get_alive_members()
        if len(alive_members) > 1:
            print(f'[Node {self.node_id}] Preparing data migration before leaving...')
            
            remaining_members = {
                nid: {
                    'host': m.host,
                    'tcp_port': m.tcp_port,
                    'udp_port': m.udp_port
                }
                for nid, m in alive_members.items()
                if nid != self.node_id
            }
            
            migration_tasks = await self._migration_manager.handle_local_node_leaving(
                remaining_members
            )
            
            if migration_tasks:
                print(f'[Node {self.node_id}] Started {len(migration_tasks)} migration tasks, waiting...')
                migration_done = await self._migration_manager.wait_for_all_migrations(timeout=60.0)
                if migration_done:
                    print(f'[Node {self.node_id}] All migrations completed successfully')
                else:
                    print(f'[Node {self.node_id}] Warning: Some migrations timed out')
        
        self._running = False
        
        print(f'[Node {self.node_id}] Announcing departure to cluster...')
        await self._gossip.leave_cluster()
        
        await self._migration_manager.stop()
        await self._gossip.stop()
        
        if self._tcp_server:
            self._tcp_server.close()
            await self._tcp_server.wait_closed()
        
        if self._udp_transport:
            self._udp_transport.close()
        
        print(f'[Node {self.node_id}] Stopped')
    
    async def _start_tcp_server(self):
        self._tcp_server = await asyncio.start_server(
            self._handle_tcp_connection,
            host=self.host,
            port=self.tcp_port
        )
        print(f'[Node {self.node_id}] TCP server listening on {self.host}:{self.tcp_port}')
    
    async def _start_udp_server(self):
        loop = asyncio.get_running_loop()
        
        class UDPProtocol(asyncio.DatagramProtocol):
            def __init__(self, node: 'CacheNode'):
                self.node = node
            
            def datagram_received(self, data, addr):
                asyncio.create_task(self.node._handle_udp_message(data, addr[0], addr[1]))
        
        self._udp_transport, self._udp_protocol = await loop.create_datagram_endpoint(
            lambda: UDPProtocol(self),
            local_addr=(self.host, self.udp_port)
        )
        print(f'[Node {self.node_id}] UDP server listening on {self.host}:{self.udp_port}')
    
    def _send_udp(self, host: str, port: int, data: bytes):
        if self._udp_transport and self._running:
            try:
                self._udp_transport.sendto(data, (host, port))
            except Exception as e:
                print(f'[Node {self.node_id}] Error sending UDP: {e}')
    
    async def _send_tcp(self, host: str, port: int, msg_type: MessageType, payload: dict) -> Optional[dict]:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=3.0
            )
            
            request = Protocol.encode(msg_type, payload)
            writer.write(request)
            await asyncio.wait_for(writer.drain(), timeout=2.0)
            
            response = b''
            while True:
                try:
                    chunk = await asyncio.wait_for(reader.read(TCP_BUFFER_SIZE), timeout=2.0)
                    if not chunk:
                        break
                    response += chunk
                except asyncio.TimeoutError:
                    break
            
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            
            if response:
                resp_type, resp_payload, _ = Protocol.decode(response)
                return resp_payload
            
            return None
        except Exception as e:
            return None
    
    def _send_tcp_sync(self, host: str, port: int, msg_type: MessageType, payload: dict) -> Optional[dict]:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                future = asyncio.run_coroutine_threadsafe(
                    self._send_tcp(host, port, msg_type, payload),
                    loop
                )
                try:
                    return future.result(timeout=5.0)
                except Exception:
                    return None
            else:
                return asyncio.run(self._send_tcp(host, port, msg_type, payload))
        except Exception as e:
            return None
    
    async def _handle_tcp_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            data = await reader.read(TCP_BUFFER_SIZE * 10)
            
            if not data:
                writer.close()
                await writer.wait_closed()
                return
            
            msg_type, payload, _ = Protocol.decode(data)
            
            response = await self._handle_tcp_message(msg_type, payload, writer)
            
            if response is not None:
                response_data = Protocol.encode(MessageType.CACHE_RESPONSE, response)
                writer.write(response_data)
                await writer.drain()
            
            writer.close()
            await writer.wait_closed()
            
        except Exception as e:
            print(f'[Node {self.node_id}] TCP handler error: {e}')
            try:
                writer.close()
                await writer.wait_closed()
            except:
                pass
    
    async def _handle_tcp_message(self, msg_type: MessageType, payload: dict, writer) -> Optional[dict]:
        if msg_type == MessageType.CACHE_GET:
            return await self._handle_cache_get(payload)
        elif msg_type == MessageType.CACHE_SET:
            return await self._handle_cache_set(payload)
        elif msg_type == MessageType.CACHE_DELETE:
            return await self._handle_cache_delete(payload)
        elif msg_type == MessageType.MIGRATION_PREPARE:
            return await self._migration_manager.handle_prepare_migration(payload)
        elif msg_type == MessageType.MIGRATION_DATA:
            return await self._migration_manager.handle_migration_data(payload)
        elif msg_type == MessageType.MIGRATION_COMMIT:
            return await self._migration_manager.handle_commit_migration(payload)
        elif msg_type == MessageType.MIGRATION_ABORT:
            return await self._migration_manager.handle_abort_migration(payload)
        elif msg_type == MessageType.CLUSTER_MEMBERS:
            return self._handle_cluster_members()
        
        return {'success': False, 'error': f'Unknown message type: {msg_type}'}
    
    async def _handle_udp_message(self, data: bytes, source_host: str, source_port: int):
        try:
            msg_type, payload, _ = Protocol.decode(data)
            await self._gossip.handle_message(msg_type, payload, source_host, source_port)
        except Exception as e:
            print(f'[Node {self.node_id}] UDP handler error: {e}')
    
    def _get_correct_node_for_key(self, key: str) -> Optional[MemberInfo]:
        node_id = self._hash_ring.get_node(key)
        if not node_id:
            return None
        return self._gossip.get_member(node_id)
    
    def _should_forward(self, key: str) -> Optional[MemberInfo]:
        is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
        
        if is_migrating:
            route_to = self._migration_manager.route_during_migration(key)
            if route_to and route_to != self.node_id:
                return self._gossip.get_member(route_to)
            return None
        
        correct_node = self._get_correct_node_for_key(key)
        if correct_node and correct_node.node_id != self.node_id:
            if correct_node.status == NodeStatus.ALIVE:
                return correct_node
        
        return None
    
    async def _handle_cache_get(self, payload: dict) -> dict:
        key = payload.get('key')
        if not key:
            return {'success': False, 'error': 'Missing key'}
        
        forward_to = self._should_forward(key)
        if forward_to:
            response = await self._send_tcp(
                forward_to.host,
                forward_to.tcp_port,
                MessageType.CACHE_GET,
                {'key': key}
            )
            if response:
                response['forwarded'] = True
                response['forwarded_from'] = self.node_id
                return response
        
        is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
        
        if is_migrating:
            route_to = self._migration_manager.route_during_migration(key)
            if route_to and route_to != self.node_id:
                member = self._gossip.get_member(route_to)
                if member and member.status == NodeStatus.ALIVE:
                    return {
                        'success': True,
                        'value': None,
                        'redirect': True,
                        'redirect_node': route_to,
                        'redirect_host': member.host,
                        'redirect_port': member.tcp_port,
                        'in_migration': True
                    }
        
        value = self._cache_store.get(key)
        
        if value is None and is_migrating and role == 'target':
            in_flight = self._migration_manager._in_flight.get(migration_id)
            if in_flight:
                source_member = self._gossip.get_member(in_flight.source_node_id)
                if source_member and source_member.status == NodeStatus.ALIVE:
                    return {
                        'success': True,
                        'value': None,
                        'redirect': True,
                        'redirect_node': in_flight.source_node_id,
                        'redirect_host': source_member.host,
                        'redirect_port': source_member.tcp_port,
                        'in_migration': True
                    }
        
        return {
            'success': True,
            'value': value,
            'found': value is not None,
            'key': key,
            'node_id': self.node_id
        }
    
    async def _handle_cache_set(self, payload: dict) -> dict:
        key = payload.get('key')
        value = payload.get('value')
        ttl = payload.get('ttl', DEFAULT_CACHE_TTL)
        
        if not key or value is None:
            return {'success': False, 'error': 'Missing key or value'}
        
        forward_success = False
        
        forward_to = self._should_forward(key)
        if forward_to:
            response = await self._send_tcp(
                forward_to.host,
                forward_to.tcp_port,
                MessageType.CACHE_SET,
                {'key': key, 'value': value, 'ttl': ttl}
            )
            if response and response.get('success'):
                forward_success = True
        
        is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
        
        if is_migrating and role == 'source':
            route_to = self._migration_manager.route_during_migration(key)
            if route_to and route_to != self.node_id:
                member = self._gossip.get_member(route_to)
                if member and member.status == NodeStatus.ALIVE:
                    response = await self._send_tcp(
                        member.host,
                        member.tcp_port,
                        MessageType.CACHE_SET,
                        {'key': key, 'value': value, 'ttl': ttl}
                    )
                    if response and response.get('success'):
                        forward_success = True
        
        correct_node = self._get_correct_node_for_key(key)
        if correct_node and correct_node.node_id != self.node_id and correct_node.status == NodeStatus.ALIVE:
            if not is_migrating:
                response = await self._send_tcp(
                    correct_node.host,
                    correct_node.tcp_port,
                    MessageType.CACHE_SET,
                    {'key': key, 'value': value, 'ttl': ttl}
                )
                if response and response.get('success'):
                    forward_success = True
        
        self._cache_store.set(key, value, ttl)
        
        return {
            'success': True,
            'key': key,
            'node_id': self.node_id,
            'in_migration': is_migrating,
            'forwarded': forward_to is not None or forward_success
        }
    
    async def _handle_cache_delete(self, payload: dict) -> dict:
        key = payload.get('key')
        if not key:
            return {'success': False, 'error': 'Missing key'}
        
        final_deleted = False
        
        forward_to = self._should_forward(key)
        if forward_to:
            response = await self._send_tcp(
                forward_to.host,
                forward_to.tcp_port,
                MessageType.CACHE_DELETE,
                {'key': key}
            )
            if response and response.get('success'):
                final_deleted = final_deleted or response.get('deleted', False)
        
        is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
        
        if is_migrating:
            route_to = self._migration_manager.route_during_migration(key)
            if route_to and route_to != self.node_id:
                member = self._gossip.get_member(route_to)
                if member and member.status == NodeStatus.ALIVE:
                    response = await self._send_tcp(
                        member.host,
                        member.tcp_port,
                        MessageType.CACHE_DELETE,
                        {'key': key}
                    )
                    if response and response.get('success'):
                        final_deleted = final_deleted or response.get('deleted', False)
        
        correct_node = self._get_correct_node_for_key(key)
        if correct_node and correct_node.node_id != self.node_id and correct_node.status == NodeStatus.ALIVE:
            if not is_migrating:
                response = await self._send_tcp(
                    correct_node.host,
                    correct_node.tcp_port,
                    MessageType.CACHE_DELETE,
                    {'key': key}
                )
                if response and response.get('success'):
                    final_deleted = final_deleted or response.get('deleted', False)
        
        local_deleted = self._cache_store.delete(key)
        final_deleted = final_deleted or local_deleted
        
        return {
            'success': True,
            'deleted': final_deleted,
            'key': key,
            'node_id': self.node_id,
            'in_migration': is_migrating,
            'forwarded': forward_to is not None
        }
    
    def _handle_cluster_members(self) -> dict:
        members = self._gossip.get_members()
        return {
            'success': True,
            'members': {
                node_id: member.to_dict()
                for node_id, member in members.items()
            },
            'local_node_id': self.node_id
        }
    
    def _on_membership_change(self, node_id: str, old_status: Optional[NodeStatus], new_status: Optional[NodeStatus]):
        print(f'[Node {self.node_id}] Membership change: {node_id} {old_status} -> {new_status}')
        
        if new_status == NodeStatus.ALIVE and old_status is None:
            members = self._gossip.get_alive_members()
            members_dict = {
                mid: {
                    'host': m.host,
                    'tcp_port': m.tcp_port,
                    'udp_port': m.udp_port
                }
                for mid, m in members.items()
            }
            asyncio.create_task(self._migration_manager.handle_node_joined(node_id, members_dict))
        
        elif new_status in {NodeStatus.LEFT, None} and old_status in {NodeStatus.ALIVE, NodeStatus.SUSPECT}:
            members = self._gossip.get_alive_members()
            members_dict = {
                mid: {
                    'host': m.host,
                    'tcp_port': m.tcp_port,
                    'udp_port': m.udp_port
                }
                for mid, m in members.items()
            }
            asyncio.create_task(self._migration_manager.handle_node_left(node_id, members_dict))
        
        elif new_status == NodeStatus.ALIVE and old_status == NodeStatus.JOINING:
            pass
    
    def _on_migration_complete(self, target_node_id: str):
        print(f'[Node {self.node_id}] Migration to {target_node_id} completed')
    
    def get_node_for_key(self, key: str) -> Optional[MemberInfo]:
        node_id = self._hash_ring.get_node(key)
        if not node_id:
            return None
        return self._gossip.get_member(node_id)
    
    def get_cluster_members(self) -> Dict[str, MemberInfo]:
        return self._gossip.get_members()
    
    def get_alive_members(self) -> Dict[str, MemberInfo]:
        return self._gossip.get_alive_members()
    
    def get_hash_ring(self) -> HashRing:
        return self._hash_ring
    
    def get_cache_store(self) -> CacheStore:
        return self._cache_store
    
    def get_local_keys_count(self) -> int:
        return self._cache_store.size()
