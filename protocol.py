import json
import struct
from enum import Enum


class MessageType(Enum):
    GOSSIP_SYNC = 1
    GOSSIP_ACK = 2
    GOSSIP_UPDATE = 3
    
    CACHE_GET = 10
    CACHE_SET = 11
    CACHE_DELETE = 12
    CACHE_RESPONSE = 13
    
    MIGRATION_PREPARE = 20
    MIGRATION_DATA = 21
    MIGRATION_COMMIT = 22
    MIGRATION_ABORT = 23
    MIGRATION_ACK = 24
    
    CLUSTER_JOIN = 30
    CLUSTER_LEAVE = 31
    CLUSTER_MEMBERS = 32
    
    PROBE = 40
    PROBE_ACK = 41


class Protocol:
    MAGIC = b'DCCH'
    VERSION = 1
    
    @staticmethod
    def encode(msg_type: MessageType, payload: dict) -> bytes:
        payload_bytes = json.dumps(payload).encode('utf-8')
        header = Protocol.MAGIC + struct.pack('!BBH', Protocol.VERSION, msg_type.value, len(payload_bytes))
        return header + payload_bytes
    
    @staticmethod
    def decode(data: bytes) -> tuple:
        if len(data) < 8:
            raise ValueError('Data too short')
        
        magic = data[:4]
        if magic != Protocol.MAGIC:
            raise ValueError('Invalid magic number')
        
        version, msg_type_byte, payload_len = struct.unpack('!BBH', data[4:8])
        if version != Protocol.VERSION:
            raise ValueError(f'Unsupported version: {version}')
        
        payload_bytes = data[8:8 + payload_len]
        payload = json.loads(payload_bytes.decode('utf-8'))
        
        msg_type_map = {v.value: v for v in MessageType}
        msg_type = msg_type_map.get(msg_type_byte)
        
        if msg_type is None:
            raise ValueError(f'Unknown message type: {msg_type_byte}')
        
        return msg_type, payload, data[8 + payload_len:]


class NodeStatus(Enum):
    ALIVE = 'alive'
    SUSPECT = 'suspect'
    LEFT = 'left'
    JOINING = 'joining'
