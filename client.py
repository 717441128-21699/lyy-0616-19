import socket
import time
import threading
from typing import Dict, Optional, List, Tuple
from dataclasses import dataclass

from config import (
    TCP_BUFFER_SIZE,
    VIRTUAL_NODES,
    DEFAULT_CACHE_TTL,
    MAX_RETRY_ATTEMPTS,
    RETRY_DELAY
)
from protocol import MessageType, Protocol, NodeStatus
from hash_ring import HashRing


@dataclass
class NodeInfo:
    node_id: str
    host: str
    tcp_port: int
    udp_port: int
    status: str


class CacheClient:
    def __init__(
        self,
        seed_host: str,
        seed_port: int,
        virtual_nodes: int = VIRTUAL_NODES,
        auto_refresh: bool = True,
        refresh_interval: float = 5.0
    ):
        self._seed_host = seed_host
        self._seed_port = seed_port
        self._virtual_nodes = virtual_nodes
        self._auto_refresh = auto_refresh
        self._refresh_interval = refresh_interval
        
        self._hash_ring = HashRing(virtual_nodes=virtual_nodes)
        self._nodes: Dict[str, NodeInfo] = {}
        
        self._lock = threading.RLock()
        self._refresh_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        
        self._last_refresh = 0.0
        self._connect_timeout = 2.0
        self._request_timeout = 5.0
    
    def connect(self):
        self._refresh_members()
        
        if self._auto_refresh:
            self._refresh_thread = threading.Thread(
                target=self._refresh_loop,
                daemon=True
            )
            self._refresh_thread.start()
    
    def close(self):
        self._stop_event.set()
        if self._refresh_thread:
            self._refresh_thread.join(timeout=2.0)
    
    def _refresh_loop(self):
        while not self._stop_event.is_set():
            try:
                time.sleep(self._refresh_interval)
                if not self._stop_event.is_set():
                    self._refresh_members()
            except Exception as e:
                print(f'[Client] Refresh error: {e}')
    
    def _refresh_members(self):
        try:
            response = self._send_request(
                self._seed_host,
                self._seed_port,
                MessageType.CLUSTER_MEMBERS,
                {}
            )
            
            if response and response.get('success'):
                members_data = response.get('members', {})
                
                with self._lock:
                    new_nodes = {}
                    for node_id, member_data in members_data.items():
                        node = NodeInfo(
                            node_id=node_id,
                            host=member_data['host'],
                            tcp_port=member_data['tcp_port'],
                            udp_port=member_data['udp_port'],
                            status=member_data['status']
                        )
                        new_nodes[node_id] = node
                    
                    self._nodes = new_nodes
                    
                    self._hash_ring = HashRing(virtual_nodes=self._virtual_nodes)
                    for node_id, node in new_nodes.items():
                        if node.status == NodeStatus.ALIVE.value:
                            self._hash_ring.add_node(node_id)
                    
                    self._last_refresh = time.time()
                
                print(f'[Client] Refreshed members: {len(self._nodes)} nodes, '
                      f'{len(self._hash_ring)} in ring')
                
        except Exception as e:
            print(f'[Client] Failed to refresh members: {e}')
    
    def get(self, key: str) -> Optional[str]:
        for attempt in range(MAX_RETRY_ATTEMPTS):
            try:
                node = self._get_node_for_key(key)
                if not node:
                    raise Exception('No available nodes')
                
                response = self._send_request(
                    node.host,
                    node.tcp_port,
                    MessageType.CACHE_GET,
                    {'key': key}
                )
                
                if not response:
                    raise Exception('Empty response')
                
                if response.get('redirect'):
                    redirect_host = response.get('redirect_host')
                    redirect_port = response.get('redirect_port')
                    if redirect_host and redirect_port:
                        response = self._send_request(
                            redirect_host,
                            redirect_port,
                            MessageType.CACHE_GET,
                            {'key': key}
                        )
                
                if response.get('success'):
                    return response.get('value')
                
                raise Exception(response.get('error', 'Unknown error'))
                
            except Exception as e:
                if attempt < MAX_RETRY_ATTEMPTS - 1:
                    self._refresh_members()
                    time.sleep(RETRY_DELAY)
                else:
                    raise e
        
        return None
    
    def set(self, key: str, value: str, ttl: int = DEFAULT_CACHE_TTL) -> bool:
        for attempt in range(MAX_RETRY_ATTEMPTS):
            try:
                node = self._get_node_for_key(key)
                if not node:
                    raise Exception('No available nodes')
                
                response = self._send_request(
                    node.host,
                    node.tcp_port,
                    MessageType.CACHE_SET,
                    {'key': key, 'value': value, 'ttl': ttl}
                )
                
                if not response:
                    raise Exception('Empty response')
                
                if response.get('success'):
                    return True
                
                raise Exception(response.get('error', 'Unknown error'))
                
            except Exception as e:
                if attempt < MAX_RETRY_ATTEMPTS - 1:
                    self._refresh_members()
                    time.sleep(RETRY_DELAY)
                else:
                    raise e
        
        return False
    
    def delete(self, key: str) -> bool:
        for attempt in range(MAX_RETRY_ATTEMPTS):
            try:
                node = self._get_node_for_key(key)
                if not node:
                    raise Exception('No available nodes')
                
                response = self._send_request(
                    node.host,
                    node.tcp_port,
                    MessageType.CACHE_DELETE,
                    {'key': key}
                )
                
                if not response:
                    raise Exception('Empty response')
                
                if response.get('success'):
                    return response.get('deleted', False)
                
                raise Exception(response.get('error', 'Unknown error'))
                
            except Exception as e:
                if attempt < MAX_RETRY_ATTEMPTS - 1:
                    self._refresh_members()
                    time.sleep(RETRY_DELAY)
                else:
                    raise e
        
        return False
    
    def batch_get(self, keys: List[str]) -> Dict[str, Optional[str]]:
        result = {}
        for key in keys:
            try:
                result[key] = self.get(key)
            except Exception:
                result[key] = None
        return result
    
    def batch_set(self, items: Dict[str, str], ttl: int = DEFAULT_CACHE_TTL) -> Dict[str, bool]:
        result = {}
        for key, value in items.items():
            try:
                result[key] = self.set(key, value, ttl)
            except Exception:
                result[key] = False
        return result
    
    def locate_key(self, key: str) -> Optional[NodeInfo]:
        with self._lock:
            node_id = self._hash_ring.get_node(key)
            if not node_id:
                return None
            return self._nodes.get(node_id)
    
    def get_cluster_members(self) -> Dict[str, NodeInfo]:
        with self._lock:
            return dict(self._nodes)
    
    def get_alive_members(self) -> Dict[str, NodeInfo]:
        with self._lock:
            return {
                node_id: node
                for node_id, node in self._nodes.items()
                if node.status == NodeStatus.ALIVE.value
            }
    
    def get_load_distribution(self, sample_size: int = 1000) -> Dict[str, float]:
        import random
        import string
        
        sample_keys = [''.join(random.choices(string.ascii_letters + string.digits, k=20))
                      for _ in range(sample_size)]
        
        counts = {node_id: 0 for node_id in self.get_alive_members().keys()}
        
        for key in sample_keys:
            node_id = self._hash_ring.get_node(key)
            if node_id:
                counts[node_id] = counts.get(node_id, 0) + 1
        
        return {
            node_id: count / sample_size
            for node_id, count in counts.items()
        }
    
    def _get_node_for_key(self, key: str) -> Optional[NodeInfo]:
        with self._lock:
            if time.time() - self._last_refresh > self._refresh_interval * 2:
                self._refresh_members()
            
            node_id = self._hash_ring.get_node(key)
            if not node_id:
                return None
            
            node = self._nodes.get(node_id)
            if node and node.status == NodeStatus.ALIVE.value:
                return node
            
            for node_id, node in self._nodes.items():
                if node.status == NodeStatus.ALIVE.value:
                    return node
            
            return None
    
    def _send_request(
        self,
        host: str,
        port: int,
        msg_type: MessageType,
        payload: dict
    ) -> Optional[dict]:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(self._request_timeout)
                s.connect((host, port))
                
                request = Protocol.encode(msg_type, payload)
                s.sendall(request)
                
                response = b''
                while True:
                    chunk = s.recv(TCP_BUFFER_SIZE)
                    if not chunk:
                        break
                    response += chunk
                
                if response:
                    resp_type, resp_payload, _ = Protocol.decode(response)
                    return resp_payload
                
                return None
                
        except Exception as e:
            print(f'[Client] Request error to {host}:{port}: {e}')
            return None
    
    def __enter__(self):
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
