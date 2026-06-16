import unittest
import asyncio
import time
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from hash_ring import HashRing
from cache_store import CacheStore, CacheEntry
from gossip import GossipProtocol, MemberInfo, NodeStatus
from migration import MigrationManager, MigrationState
from protocol import MessageType, Protocol


class TestHashRing(unittest.TestCase):
    def test_add_node(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        self.assertIn('node-1', ring)
        self.assertEqual(len(ring), 1)
    
    def test_remove_node(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        ring.add_node('node-2')
        ring.remove_node('node-1')
        self.assertNotIn('node-1', ring)
        self.assertIn('node-2', ring)
    
    def test_get_node(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        ring.add_node('node-2')
        
        for i in range(100):
            key = f'key-{i}'
            node = ring.get_node(key)
            self.assertIn(node, ['node-1', 'node-2'])
    
    def test_affected_ranges_on_add(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        affected = ring.add_node('node-2')
        self.assertIsInstance(affected, list)
        self.assertGreater(len(affected), 0)
    
    def test_get_key_range_for_node(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        ranges = ring.get_key_range_for_node('node-1')
        self.assertIsInstance(ranges, list)
        self.assertGreater(len(ranges), 0)
    
    def test_is_key_in_range(self):
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        ranges = ring.get_key_range_for_node('node-1')
        
        for i in range(100):
            key = f'key-{i}'
            node = ring.get_node(key)
            if node == 'node-1':
                self.assertTrue(ring.is_key_in_range(key, ranges))
    
    def test_balance_score(self):
        ring = HashRing(virtual_nodes=100)
        for i in range(5):
            ring.add_node(f'node-{i}')
        
        score = ring.calculate_balance_score(sample_size=1000)
        self.assertGreaterEqual(score, 0.0)
        self.assertLessEqual(score, 1.0)
    
    def test_virtual_nodes_count(self):
        ring = HashRing(virtual_nodes=50)
        ring.add_node('node-1')
        ring.add_node('node-2')
        
        self.assertEqual(len(ring._ring), 100)


class TestCacheStore(unittest.TestCase):
    def test_set_and_get(self):
        store = CacheStore()
        store.set('key1', 'value1')
        self.assertEqual(store.get('key1'), 'value1')
    
    def test_get_nonexistent(self):
        store = CacheStore()
        self.assertIsNone(store.get('nonexistent'))
    
    def test_delete(self):
        store = CacheStore()
        store.set('key1', 'value1')
        self.assertTrue(store.delete('key1'))
        self.assertIsNone(store.get('key1'))
    
    def test_ttl_expiration(self):
        store = CacheStore()
        store.set('key1', 'value1', ttl=1)
        self.assertEqual(store.get('key1'), 'value1')
        time.sleep(1.1)
        self.assertIsNone(store.get('key1'))
    
    def test_exists(self):
        store = CacheStore()
        store.set('key1', 'value1')
        self.assertTrue(store.exists('key1'))
        self.assertFalse(store.exists('nonexistent'))
    
    def test_size(self):
        store = CacheStore()
        for i in range(100):
            store.set(f'key-{i}', f'value-{i}')
        self.assertEqual(store.size(), 100)
    
    def test_batch_set(self):
        store = CacheStore()
        entries = [CacheEntry(key=f'key-{i}', value=f'value-{i}') for i in range(50)]
        count = store.batch_set(entries)
        self.assertEqual(count, 50)
        self.assertEqual(store.size(), 50)
    
    def test_batch_delete(self):
        store = CacheStore()
        for i in range(50):
            store.set(f'key-{i}', f'value-{i}')
        
        deleted = store.batch_delete([f'key-{i}' for i in range(25)])
        self.assertEqual(deleted, 25)
        self.assertEqual(store.size(), 25)
    
    def test_get_keys_in_range(self):
        store = CacheStore()
        ring = HashRing(virtual_nodes=10)
        ring.add_node('node-1')
        ring.add_node('node-2')
        
        for i in range(100):
            store.set(f'key-{i}', f'value-{i}')
        
        ranges = ring.get_key_range_for_node('node-1')
        keys_in_range = store.get_keys_in_range(ranges, ring)
        
        for key in keys_in_range:
            self.assertEqual(ring.get_node(key), 'node-1')


class TestProtocol(unittest.TestCase):
    def test_encode_decode(self):
        payload = {'key': 'test_key', 'value': 'test_value', 'ttl': 3600}
        data = Protocol.encode(MessageType.CACHE_SET, payload)
        
        msg_type, decoded, remaining = Protocol.decode(data)
        self.assertEqual(msg_type, MessageType.CACHE_SET)
        self.assertEqual(decoded['key'], 'test_key')
        self.assertEqual(decoded['value'], 'test_value')
        self.assertEqual(decoded['ttl'], 3600)
        self.assertEqual(len(remaining), 0)
    
    def test_multiple_messages(self):
        payload1 = {'key': 'key1'}
        payload2 = {'key': 'key2', 'value': 'value2'}
        
        data1 = Protocol.encode(MessageType.CACHE_GET, payload1)
        data2 = Protocol.encode(MessageType.CACHE_SET, payload2)
        
        combined = data1 + data2
        
        msg_type1, decoded1, remaining = Protocol.decode(combined)
        self.assertEqual(msg_type1, MessageType.CACHE_GET)
        self.assertEqual(decoded1['key'], 'key1')
        
        msg_type2, decoded2, remaining = Protocol.decode(remaining)
        self.assertEqual(msg_type2, MessageType.CACHE_SET)
        self.assertEqual(decoded2['key'], 'key2')
        self.assertEqual(decoded2['value'], 'value2')
        self.assertEqual(len(remaining), 0)
    
    def test_invalid_magic(self):
        bad_data = b'BADM' + b'\x00' * 10
        with self.assertRaises(ValueError):
            Protocol.decode(bad_data)
    
    def test_short_data(self):
        with self.assertRaises(ValueError):
            Protocol.decode(b'short')


class TestMemberInfo(unittest.TestCase):
    def test_to_dict_from_dict(self):
        member = MemberInfo(
            node_id='node-1',
            host='127.0.0.1',
            tcp_port=9000,
            udp_port=9001,
            status=NodeStatus.ALIVE,
            incarnation=5
        )
        
        d = member.to_dict()
        restored = MemberInfo.from_dict(d)
        
        self.assertEqual(restored.node_id, 'node-1')
        self.assertEqual(restored.host, '127.0.0.1')
        self.assertEqual(restored.tcp_port, 9000)
        self.assertEqual(restored.udp_port, 9001)
        self.assertEqual(restored.status, NodeStatus.ALIVE)
        self.assertEqual(restored.incarnation, 5)
    
    def test_should_update(self):
        old = MemberInfo(
            node_id='node-1',
            host='127.0.0.1',
            tcp_port=9000,
            udp_port=9001,
            status=NodeStatus.ALIVE,
            incarnation=1
        )
        
        newer = MemberInfo(
            node_id='node-1',
            host='127.0.0.1',
            tcp_port=9000,
            udp_port=9001,
            status=NodeStatus.ALIVE,
            incarnation=2
        )
        
        self.assertTrue(old.should_update(newer))
        self.assertFalse(newer.should_update(old))
        
        suspect = MemberInfo(
            node_id='node-1',
            host='127.0.0.1',
            tcp_port=9000,
            udp_port=9001,
            status=NodeStatus.SUSPECT,
            incarnation=1
        )
        
        self.assertTrue(old.should_update(suspect))


class TestMigrationManager(unittest.TestCase):
    def setUp(self):
        self.ring = HashRing(virtual_nodes=10)
        self.store = CacheStore()
        self.migration = MigrationManager(
            local_node_id='node-1',
            hash_ring=self.ring,
            cache_store=self.store,
            send_tcp=lambda h, p, t, pl: None
        )
    
    def test_range_overlap(self):
        r1 = (100, 200)
        r2 = (150, 250)
        
        overlap = MigrationManager._single_range_overlap(r1, r2)
        self.assertEqual(overlap, (150, 200))
    
    def test_no_overlap(self):
        r1 = (100, 200)
        r2 = (300, 400)
        
        overlap = MigrationManager._single_range_overlap(r1, r2)
        self.assertIsNone(overlap)
    
    def test_wrap_around_overlap(self):
        max_val = (1 << 128) - 1
        r1 = (max_val - 50, 50)
        r2 = (max_val - 100, max_val)
        
        overlap = MigrationManager._single_range_overlap(r1, r2)
        self.assertEqual(overlap[0], max_val - 50)


class TestIntegration(unittest.IsolatedAsyncioTestCase):
    async def test_consistent_hashing_routing(self):
        ring = HashRing(virtual_nodes=100)
        for i in range(5):
            ring.add_node(f'node-{i}')
        
        results = {}
        for i in range(1000):
            key = f'key-{i}'
            node = ring.get_node(key)
            results[key] = node
        
        for i in range(1000):
            key = f'key-{i}'
            self.assertEqual(ring.get_node(key), results[key])
    
    def test_gossip_deduplication(self):
        def send_udp(host, port, data):
            pass
        
        gossip = GossipProtocol(
            local_node_id='node-1',
            local_host='127.0.0.1',
            local_tcp_port=9000,
            local_udp_port=9001,
            send_udp=send_udp
        )
        
        msg_id = gossip._generate_message_id()
        self.assertTrue(gossip._is_duplicate(msg_id))
        
        msg_id2 = gossip._generate_message_id()
        self.assertTrue(gossip._is_duplicate(msg_id))
        self.assertTrue(gossip._is_duplicate(msg_id2))
        
        msg_id3 = 'some-random-id-not-generated'
        self.assertFalse(gossip._is_duplicate(msg_id3))
    
    async def test_cache_ttl(self):
        store = CacheStore()
        store.set('test_key', 'test_value', ttl=1)
        
        entry = store.get_entry('test_key')
        self.assertIsNotNone(entry)
        self.assertGreater(entry.ttl_remaining(), 0)
        
        await asyncio.sleep(1.1)
        
        entry = store.get_entry('test_key')
        self.assertIsNone(entry)


def run_tests():
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromModule(sys.modules[__name__])
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_tests()
    sys.exit(0 if success else 1)
