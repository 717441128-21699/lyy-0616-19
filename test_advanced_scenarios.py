import asyncio
import time
import sys
import os
import unittest
import uuid
import socket
import concurrent.futures
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from node import CacheNode, CacheNodeConfig
from client import CacheClient
from hash_ring import HashRing
from protocol import NodeStatus


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class ClusterTestBase(unittest.IsolatedAsyncioTestCase):
    BASE_PORT = 12000
    
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._executor = concurrent.futures.ThreadPoolExecutor(max_workers=4)
    
    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        cls._executor.shutdown(wait=True)
    
    def setUp(self):
        self.nodes: Dict[str, CacheNode] = {}
        self._next_port = 12000 + hash(self.__class__.__name__) % 5000
    
    async def asyncSetUp(self):
        self.nodes: Dict[str, CacheNode] = {}
        self._next_port = 12000 + hash(self.__class__.__name__) % 5000
    
    async def run_in_thread(self, func, *args, **kwargs):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor,
            lambda: func(*args, **kwargs)
        )
    
    def _get_next_ports(self) -> Tuple[int, int]:
        while True:
            tcp_port = self._next_port
            udp_port = self._next_port + 1
            self._next_port += 2
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.bind(('127.0.0.1', tcp_port))
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    s.bind(('127.0.0.1', udp_port))
                return tcp_port, udp_port
            except OSError:
                continue
    
    async def create_node(self, node_id: str, seed_udp_port: Optional[int] = None) -> CacheNode:
        tcp_port, udp_port = self._get_next_ports()
        config = CacheNodeConfig(
            node_id=node_id,
            host='127.0.0.1',
            tcp_port=tcp_port,
            udp_port=udp_port,
            virtual_nodes=100
        )
        node = CacheNode(config)
        
        if seed_udp_port:
            await node.start(seed_host='127.0.0.1', seed_udp_port=seed_udp_port)
        else:
            await node.start()
        
        self.nodes[node_id] = node
        await asyncio.sleep(0.3)
        return node
    
    async def wait_for_convergence(self, timeout: float = 20.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            running_nodes = [n for n in self.nodes.values() if n._running]
            if not running_nodes:
                return True
            
            all_members = []
            for node in running_nodes:
                members = node.get_alive_members()
                all_members.append(set(members.keys()))
            
            if all_members and len(all_members) > 0 and all(m == all_members[0] for m in all_members):
                return True
            
            await asyncio.sleep(0.3)
        
        return False
    
    async def wait_for_migrations(self, timeout: float = 90.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_done = True
            for node in self.nodes.values():
                if not node._running:
                    continue
                migrations = node._migration_manager.get_all_migrations()
                for task in migrations.values():
                    if task.state.value not in ('completed', 'aborted'):
                        all_done = False
                        break
                if not all_done:
                    break
            
            if all_done:
                return True
            
            await asyncio.sleep(0.3)
        
        return False
    
    async def asyncTearDown(self):
        for node in list(self.nodes.values()):
            try:
                await node.stop()
            except Exception:
                pass
        self.nodes.clear()
        await asyncio.sleep(1.0)


class TestScenario1GracefulLeave(ClusterTestBase):
    """
    场景1: 节点正常退出时,原来归它负责的缓存先迁到接管节点再下线
    """
    
    async def test_data_survives_node_graceful_shutdown(self):
        print('\n=== 场景1: 节点优雅退出 - 数据迁移后再下线 ===')
        
        seed_node = await self.create_node('s1-node-0')
        seed_udp_port = seed_node.config.udp_port
        seed_tcp_port = seed_node.config.tcp_port
        
        node1 = await self.create_node('s1-node-1', seed_udp_port)
        node2 = await self.create_node('s1-node-2', seed_udp_port)
        
        converged = await self.wait_for_convergence(timeout=10)
        self.assertTrue(converged, '集群未能收敛')
        
        def _client_work():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                test_data = {}
                for i in range(100):
                    key = f's1-k-{i:03d}'
                    value = f's1-v-{i}-original'
                    test_data[key] = value
                    client.set(key, value, ttl=3600)
                
                time.sleep(1)
                
                for key, expected in test_data.items():
                    actual = client.get(key)
                    if actual != expected:
                        return ('initial_fail', test_data, key, expected, actual)
                
                return ('ok', test_data, None, None, None)
            finally:
                client.close()
        
        result = await self.run_in_thread(_client_work)
        self.assertEqual(result[0], 'ok', f'初始数据写入或读取失败: {result}')
        test_data = result[1]
        
        node_to_stop = 's1-node-1'
        print(f'  优雅停止节点: {node_to_stop}')
        
        stop_task = asyncio.create_task(self.nodes[node_to_stop].stop())
        await asyncio.sleep(2)
        await stop_task
        del self.nodes[node_to_stop]
        
        await self.wait_for_convergence(timeout=15)
        await self.wait_for_migrations(timeout=60)
        
        def _client_verify():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                client._refresh_members()
                time.sleep(2)
                
                missing = []
                wrong = []
                for key, expected in test_data.items():
                    actual = client.get(key)
                    if actual is None:
                        missing.append(key)
                    elif actual != expected:
                        wrong.append((key, expected, actual))
                return (missing, wrong)
            finally:
                client.close()
        
        missing, wrong = await self.run_in_thread(_client_verify)
        
        self.assertEqual(len(missing), 0, f'丢失 {len(missing)} 个key: {missing[:10]}')
        self.assertEqual(len(wrong), 0, f'值错误 {len(wrong)} 个key: {wrong[:5]}')
        print('  ✅ 场景1通过: 所有100个key在节点退出后仍可访问')


class TestScenario2MigrationWriteSameKey(ClusterTestBase):
    """
    场景2: 迁移期间同一个key被反复set,旧数据包晚到不能盖掉新写入的值
    """
    
    async def test_concurrent_writes_during_migration_preserve_latest_value(self):
        print('\n=== 场景2: 迁移期间反复写同一个key - 保留最后写入值 ===')
        
        seed_node = await self.create_node('s2-node-0')
        seed_udp_port = seed_node.config.udp_port
        seed_tcp_port = seed_node.config.tcp_port
        
        node1 = await self.create_node('s2-node-1', seed_udp_port)
        node2 = await self.create_node('s2-node-2', seed_udp_port)
        
        await self.wait_for_convergence(timeout=10)
        
        ring_old = HashRing(virtual_nodes=100)
        for nid in ['s2-node-0', 's2-node-1', 's2-node-2']:
            ring_old.add_node(nid)
        
        ring_new = HashRing(virtual_nodes=100)
        for nid in ['s2-node-0', 's2-node-1', 's2-node-2', 's2-node-3']:
            ring_new.add_node(nid)
        
        migration_key = None
        for i in range(500):
            key = f's2-hotkey-{i:03d}'
            old_owner = ring_old.get_node(key)
            new_owner = ring_new.get_node(key)
            if old_owner != new_owner:
                migration_key = key
                old_owner_node = old_owner
                new_owner_node = new_owner
                break
        
        self.assertIsNotNone(migration_key, '未找到会被迁移的key')
        print(f'  测试key: {migration_key}')
        print(f'  旧归属: {old_owner_node}, 新归属: {new_owner_node}')
        
        initial_value = 's2-initial-value-v0'
        
        def _client_initial():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                client.set(migration_key, initial_value, ttl=3600)
                actual = client.get(migration_key)
                return actual == initial_value
            finally:
                client.close()
        
        ok = await self.run_in_thread(_client_initial)
        self.assertTrue(ok, '初始写入或读取失败')
        
        print('  加入新节点触发迁移,同时持续写入该key...')
        
        new_node = await self.create_node('s2-node-3', seed_udp_port)
        
        def _client_concurrent_writes():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                final_written = initial_value
                for i in range(80):
                    final_written = f's2-updated-value-v{i+1:03d}'
                    client.set(migration_key, final_written, ttl=3600)
                    time.sleep(0.05)
                return final_written
            finally:
                client.close()
        
        final_written_value = await self.run_in_thread(_client_concurrent_writes)
        print(f'  最终写入值: {final_written_value}')
        
        await self.wait_for_convergence(timeout=15)
        await self.wait_for_migrations(timeout=60)
        
        def _client_verify():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                client._refresh_members()
                time.sleep(2)
                return client.get(migration_key)
            finally:
                client.close()
        
        actual = await self.run_in_thread(_client_verify)
        print(f'  迁移后读取值: {actual}')
        
        self.assertIsNotNone(actual, 'key在迁移后不存在')
        self.assertEqual(actual, final_written_value, 
            f'值被旧数据覆盖! 期望={final_written_value}, 实际={actual}')
        self.assertNotEqual(actual, initial_value,
            f'值是初始值, 写入都没生效!')
        print('  ✅ 场景2通过: 迁移期间写入的新值未被旧值覆盖')


class TestScenario3MigrationNewKeys(ClusterTestBase):
    """
    场景3: 迁移未结束时,往按新拓扑属于新节点的全新key写数据,
    客户端刷新成员视图后还能从新路由读到
    """
    
    async def test_new_keys_during_migration_accessible_after(self):
        print('\n=== 场景3: 迁移期间写入新拓扑全新key - 刷新后可访问 ===')
        
        seed_node = await self.create_node('s3-node-0')
        seed_udp_port = seed_node.config.udp_port
        seed_tcp_port = seed_node.config.tcp_port
        
        node1 = await self.create_node('s3-node-1', seed_udp_port)
        node2 = await self.create_node('s3-node-2', seed_udp_port)
        
        await self.wait_for_convergence(timeout=10)
        
        new_node_id = 's3-node-3'
        ring_with_new = HashRing(virtual_nodes=100)
        for nid in ['s3-node-0', 's3-node-1', 's3-node-2', new_node_id]:
            ring_with_new.add_node(nid)
        
        new_keys_owned_by_new_node = []
        for i in range(2000):
            key = f's3-new-{i:04d}-{uuid.uuid4().hex[:6]}'
            if ring_with_new.get_node(key) == new_node_id:
                new_keys_owned_by_new_node.append(key)
                if len(new_keys_owned_by_new_node) >= 30:
                    break
        
        self.assertGreaterEqual(len(new_keys_owned_by_new_node), 10,
            f'仅找到 {len(new_keys_owned_by_new_node)} 个归属于新节点的key')
        print(f'  找到 {len(new_keys_owned_by_new_node)} 个按新拓扑归属于新节点的全新key')
        
        new_node = await self.create_node(new_node_id, seed_udp_port)
        await asyncio.sleep(0.5)
        
        def _client_write_keys():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                written = {}
                for i, key in enumerate(new_keys_owned_by_new_node):
                    value = f's3-new-val-{i:04d}'
                    success = client.set(key, value, ttl=3600)
                    if success:
                        written[key] = value
                return written
            finally:
                client.close()
        
        print('  迁移进行中,用旧视图写入这些全新key...')
        written = await self.run_in_thread(_client_write_keys)
        
        self.assertGreater(len(written), 5, f'仅成功写入 {len(written)} 个key')
        print(f'  成功写入 {len(written)} 个全新key')
        
        await self.wait_for_convergence(timeout=15)
        await self.wait_for_migrations(timeout=60)
        
        def _client_verify():
            client = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client.connect()
            try:
                client._refresh_members()
                time.sleep(2)
                missing = []
                wrong = []
                for key, expected in written.items():
                    actual = client.get(key)
                    if actual is None:
                        missing.append(key)
                    elif actual != expected:
                        wrong.append((key, expected, actual))
                return missing, wrong
            finally:
                client.close()
        
        print('  刷新客户端成员视图,按新路由读取...')
        missing, wrong = await self.run_in_thread(_client_verify)
        
        self.assertEqual(len(missing), 0, 
            f'迁移后丢失 {len(missing)} 个全新key: {missing[:10]}')
        self.assertEqual(len(wrong), 0,
            f'值错误 {len(wrong)} 个: {wrong[:5]}')
        print(f'  ✅ 场景3通过: 所有 {len(written)} 个迁移期间写入的全新key都可访问')


class TestScenario4StaleClientForwarding(ClusterTestBase):
    """
    场景4: 客户端持旧成员视图时的GET/SET/DELETE转发
    三类操作路由结果与真正负责节点一致
    """
    
    async def test_stale_view_get_set_delete_forwarding(self):
        print('\n=== 场景4: 客户端旧视图 - GET/SET/DELETE转发一致性 ===')
        
        seed_node = await self.create_node('s4-node-0')
        seed_udp_port = seed_node.config.udp_port
        seed_tcp_port = seed_node.config.tcp_port
        
        node1 = await self.create_node('s4-node-1', seed_udp_port)
        node2 = await self.create_node('s4-node-2', seed_udp_port)
        
        await self.wait_for_convergence(timeout=10)
        
        new_node_id = 's4-node-3'
        new_node = await self.create_node(new_node_id, seed_udp_port)
        
        await self.wait_for_convergence(timeout=15)
        await self.wait_for_migrations(timeout=60)
        await asyncio.sleep(1)
        
        ring = HashRing(virtual_nodes=100)
        for nid in ['s4-node-0', 's4-node-1', 's4-node-2', new_node_id]:
            ring.add_node(nid)
        
        keys_on_new_node = []
        for i in range(200):
            key = f's4-{i:03d}-{uuid.uuid4().hex[:4]}'
            if ring.get_node(key) == new_node_id:
                keys_on_new_node.append(key)
                if len(keys_on_new_node) >= 30:
                    break
        
        self.assertGreaterEqual(len(keys_on_new_node), 10,
            f'仅找到 {len(keys_on_new_node)} 个归属于新节点的key')
        print(f'  归属于新节点的key数: {len(keys_on_new_node)}')
        
        def _client_test_get():
            client_stale = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_stale.connect()
            client_fresh = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_fresh.connect()
            try:
                client_fresh._refresh_members()
                time.sleep(1)
                
                get_keys = keys_on_new_node[0:10]
                get_data = {}
                for i, key in enumerate(get_keys):
                    value = f's4-get-val-{i}'
                    client_fresh.set(key, value, ttl=3600)
                    get_data[key] = value
                
                get_ok = 0
                for key, expected in get_data.items():
                    actual = client_stale.get(key)
                    if actual == expected:
                        get_ok += 1
                return get_ok, len(get_data)
            finally:
                client_stale.close()
                client_fresh.close()
        
        print('  测试 GET 转发...')
        get_ok, get_total = await self.run_in_thread(_client_test_get)
        self.assertEqual(get_ok, get_total, 
            f'GET转发失败: {get_ok}/{get_total}')
        print(f'    GET转发: {get_ok}/{get_total} ✅')
        
        def _client_test_set():
            client_stale = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_stale.connect()
            client_fresh = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_fresh.connect()
            try:
                client_fresh._refresh_members()
                time.sleep(1)
                
                set_keys = keys_on_new_node[10:20]
                set_data = {}
                for i, key in enumerate(set_keys):
                    value = f's4-set-val-{i}'
                    ok = client_stale.set(key, value, ttl=3600)
                    if ok:
                        set_data[key] = value
                
                set_verify_ok = 0
                for key, expected in set_data.items():
                    actual = client_fresh.get(key)
                    if actual == expected:
                        set_verify_ok += 1
                return set_verify_ok, len(set_data)
            finally:
                client_stale.close()
                client_fresh.close()
        
        print('  测试 SET 转发...')
        set_ok, set_total = await self.run_in_thread(_client_test_set)
        self.assertEqual(set_ok, set_total,
            f'SET转发+验证失败: {set_ok}/{set_total}')
        print(f'    SET转发+验证: {set_ok}/{set_total} ✅')
        
        def _client_test_delete():
            client_stale = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_stale.connect()
            client_fresh = CacheClient('127.0.0.1', seed_tcp_port, auto_refresh=False)
            client_fresh.connect()
            try:
                client_fresh._refresh_members()
                time.sleep(1)
                
                del_keys = keys_on_new_node[20:30]
                del_data = {}
                for i, key in enumerate(del_keys):
                    value = f's4-del-val-{i}'
                    client_fresh.set(key, value, ttl=3600)
                    del_data[key] = value
                
                del_ok = 0
                for key in del_data:
                    result = client_stale.delete(key)
                    if result:
                        del_ok += 1
                
                del_verify_ok = 0
                for key in del_data:
                    actual = client_fresh.get(key)
                    if actual is None:
                        del_verify_ok += 1
                return del_ok, len(del_data), del_verify_ok, len(del_data)
            finally:
                client_stale.close()
                client_fresh.close()
        
        print('  测试 DELETE 转发...')
        del_ok, del_total, del_verify_ok, del_verify_total = await self.run_in_thread(_client_test_delete)
        self.assertEqual(del_ok, del_total,
            f'DELETE转发失败: {del_ok}/{del_total}')
        print(f'    DELETE转发: {del_ok}/{del_total}')
        
        self.assertEqual(del_verify_ok, del_verify_total,
            f'DELETE验证失败(新视图仍可读): {del_verify_ok}/{del_verify_total}')
        print(f'    DELETE验证(新视图读不到): {del_verify_ok}/{del_verify_total} ✅')
        
        print('  ✅ 场景4通过: GET/SET/DELETE三类操作转发全部正确')


def run_tests():
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    suite.addTests(loader.loadTestsFromTestCase(TestScenario1GracefulLeave))
    suite.addTests(loader.loadTestsFromTestCase(TestScenario2MigrationWriteSameKey))
    suite.addTests(loader.loadTestsFromTestCase(TestScenario3MigrationNewKeys))
    suite.addTests(loader.loadTestsFromTestCase(TestScenario4StaleClientForwarding))
    
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    print('\n' + '=' * 80)
    print('高级场景自动化测试结果汇总')
    print('=' * 80)
    print(f'  运行测试数: {result.testsRun}')
    print(f'  失败: {len(result.failures)}')
    print(f'  错误: {len(result.errors)}')
    
    if result.failures:
        print('\n  失败的测试:')
        for test, tb in result.failures:
            print(f'    ❌ {test}')
    
    if result.errors:
        print('\n  异常的测试:')
        for test, tb in result.errors:
            print(f'    ❌ {test}')
    
    if result.wasSuccessful():
        print('\n  ✅ 全部场景通过!')
    else:
        print('\n  ❌ 有场景未通过!')
    
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_tests()
    sys.exit(0 if success else 1)
