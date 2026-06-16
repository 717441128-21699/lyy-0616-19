import asyncio
import time
import sys
import uuid
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, '.')

from node import CacheNode, CacheNodeConfig
from client import CacheClient
from hash_ring import HashRing
from protocol import NodeStatus


class AdvancedScenarioTester:
    def __init__(self):
        self.nodes: Dict[str, CacheNode] = {}
        self.base_port = 10000
    
    async def setup_cluster(self, num_nodes: int) -> List[str]:
        node_ids = []
        for i in range(num_nodes):
            node_id = f'adv-node-{i}'
            config = CacheNodeConfig(
                node_id=node_id,
                host='127.0.0.1',
                tcp_port=self.base_port + i * 2,
                udp_port=self.base_port + i * 2 + 1,
                virtual_nodes=100
            )
            node = CacheNode(config)
            
            if i == 0:
                await node.start()
            else:
                await node.start(
                    seed_host='127.0.0.1',
                    seed_udp_port=self.base_port + 1
                )
            
            self.nodes[node_id] = node
            node_ids.append(node_id)
            await asyncio.sleep(0.5)
        
        await self.wait_for_convergence(timeout=10)
        return node_ids
    
    async def wait_for_convergence(self, timeout: int = 10) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_members = []
            for node in self.nodes.values():
                if node._running:
                    members = node.get_alive_members()
                    all_members.append(set(members.keys()))
            
            if all_members and all(m == all_members[0] for m in all_members):
                return True
            
            await asyncio.sleep(0.5)
        
        return False
    
    async def wait_for_migrations(self, timeout: int = 30) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_done = True
            for node in self.nodes.values():
                if node._running:
                    migrations = node._migration_manager.get_all_migrations()
                    for task in migrations.values():
                        if task.state.value not in ('completed', 'aborted'):
                            all_done = False
                            break
                if not all_done:
                    break
            
            if all_done:
                return True
            
            await asyncio.sleep(0.5)
        
        return False
    
    async def stop_node_gracefully(self, node_id: str) -> bool:
        if node_id not in self.nodes:
            return False
        
        node = self.nodes[node_id]
        print(f'[Scenario] Gracefully stopping {node_id}...')
        
        remaining_nodes = {
            nid: {
                'host': n.host,
                'tcp_port': n.tcp_port,
                'udp_port': n.udp_port
            }
            for nid, n in self.nodes.items()
            if nid != node_id and n._running
        }
        
        try:
            await node.stop()
        except Exception as e:
            print(f'[Scenario] Error stopping node: {e}')
            return False
        
        del self.nodes[node_id]
        
        await self.wait_for_convergence(timeout=15)
        await self.wait_for_migrations(timeout=30)
        
        return True
    
    async def cleanup(self):
        print(f'[Scenario] Cleaning up {len(self.nodes)} nodes...')
        for node in list(self.nodes.values()):
            try:
                await node.stop()
            except Exception as e:
                print(f'[Scenario] Error during cleanup: {e}')
        self.nodes.clear()
        await asyncio.sleep(1)


async def scenario_1_graceful_leave():
    """
    场景1: 节点正常退出时,原来归它负责的缓存先迁到接管节点再下线
    3个节点写入一批数据后停掉其中一个,等集群收敛再读这些key,应该还能全部读到原值
    """
    print('\n' + '=' * 80)
    print('场景1: 节点正常退出 - 数据先迁移再下线')
    print('=' * 80)
    
    tester = AdvancedScenarioTester()
    try:
        print('\n1. 启动3节点集群...')
        node_ids = await tester.setup_cluster(3)
        print(f'   节点: {node_ids}')
        
        print('\n2. 写入100个key...')
        client = CacheClient('127.0.0.1', tester.base_port, auto_refresh=False)
        client.connect()
        
        test_data = {}
        for i in range(100):
            key = f'scenario1-key-{i:03d}'
            value = f'value-{i}-original'
            test_data[key] = value
            client.set(key, value, ttl=3600)
        
        print('   数据写入完成')
        await asyncio.sleep(1)
        
        print('\n3. 验证初始读取...')
        initial_success = 0
        for key, expected in test_data.items():
            actual = client.get(key)
            if actual == expected:
                initial_success += 1
        print(f'   初始读取成功率: {initial_success}/100')
        
        print('\n4. 优雅停止 node-1...')
        node_to_stop = node_ids[1]
        await tester.stop_node_gracefully(node_to_stop)
        
        print('\n5. 集群收敛后重新读取所有key...')
        client._refresh_members()
        await asyncio.sleep(2)
        
        final_success = 0
        missing_keys = []
        wrong_values = []
        
        for key, expected in test_data.items():
            actual = client.get(key)
            if actual == expected:
                final_success += 1
            elif actual is None:
                missing_keys.append(key)
            else:
                wrong_values.append((key, expected, actual))
        
        print(f'\n   最终读取成功率: {final_success}/100')
        
        if missing_keys:
            print(f'   丢失的key ({len(missing_keys)}): {missing_keys[:10]}...')
        if wrong_values:
            print(f'   值错误的key ({len(wrong_values)}): {wrong_values[:5]}...')
        
        if final_success == 100:
            print('\n   ✅ 场景1通过: 所有数据在节点退出后仍然可访问!')
            return True
        else:
            print(f'\n   ❌ 场景1失败: 丢失 {100 - final_success} 个key')
            return False
            
    finally:
        client.close()
        await tester.cleanup()


async def scenario_2_migration_write_new_value():
    """
    场景2: 加新节点并触发迁移时,迁移过程中继续改同一个key,
    希望最后保留下来的是迁移期间写入的新值,不要被旧值覆盖
    """
    print('\n' + '=' * 80)
    print('场景2: 迁移期间写入新值 - 新值不被旧值覆盖')
    print('=' * 80)
    
    tester = AdvancedScenarioTester()
    try:
        print('\n1. 启动3节点集群...')
        node_ids = await tester.setup_cluster(3)
        print(f'   节点: {node_ids}')
        
        print('\n2. 写入20个测试key,每个key写入初始值...')
        client = CacheClient('127.0.0.1', tester.base_port, auto_refresh=False)
        client.connect()
        
        test_keys = [f'scenario2-key-{i:02d}' for i in range(20)]
        for key in test_keys:
            client.set(key, 'initial-value', ttl=3600)
        
        await asyncio.sleep(1)
        
        print('\n3. 找出一个会被迁移的key(归属node-0或node-2的)...')
        ring = HashRing(virtual_nodes=100)
        for nid in node_ids:
            ring.add_node(nid)
        ring.add_node('adv-node-3')
        
        target_key = None
        for key in test_keys:
            old_node = ring.get_node(key)
            ring.remove_node('adv-node-3')
            new_node = ring.get_node(key)
            ring.add_node('adv-node-3')
            if old_node != new_node:
                target_key = key
                target_old_node = old_node
                target_new_node = new_node
                print(f'   选中key: {target_key}')
                print(f'   旧归属: {target_old_node}, 新归属: {target_new_node}')
                break
        
        if target_key is None:
            print('   未找到会被迁移的key,跳过测试')
            return False
        
        print('\n4. 加入第4个节点触发迁移,同时持续更新该key...')
        new_node_id = 'adv-node-3'
        new_config = CacheNodeConfig(
            node_id=new_node_id,
            host='127.0.0.1',
            tcp_port=tester.base_port + 6,
            udp_port=tester.base_port + 7,
            virtual_nodes=100
        )
        new_node = CacheNode(new_config)
        
        migration_started = asyncio.Event()
        
        async def join_and_wait():
            await new_node.start(seed_host='127.0.0.1', seed_udp_port=tester.base_port + 1)
            tester.nodes[new_node_id] = new_node
            migration_started.set()
        
        join_task = asyncio.create_task(join_and_wait())
        
        await asyncio.sleep(0.5)
        
        print('   迁移进行中,持续写入新值...')
        write_count = 0
        for i in range(50):
            new_value = f'new-value-{i:03d}'
            client.set(target_key, new_value, ttl=3600)
            write_count += 1
            if write_count % 10 == 0:
                print(f'   已写入 {write_count} 次, 当前值: {new_value}')
            await asyncio.sleep(0.1)
        
        final_written_value = new_value
        print(f'   最终写入值: {final_written_value}')
        
        print('\n5. 等待迁移完成...')
        await join_task
        await tester.wait_for_convergence(timeout=10)
        await tester.wait_for_migrations(timeout=30)
        
        print('\n6. 刷新客户端视图并验证最终值...')
        client._refresh_members()
        await asyncio.sleep(2)
        
        actual = client.get(target_key)
        print(f'   读取到的值: {actual}')
        print(f'   期望的值: {final_written_value}')
        
        if actual == final_written_value:
            print('\n   ✅ 场景2通过: 新值没有被旧值覆盖!')
            return True
        elif actual == 'initial-value':
            print('\n   ❌ 场景2失败: 新值被旧值覆盖了!')
            return False
        else:
            print(f'\n   ❌ 场景2失败: 值不正确!')
            return False
            
    finally:
        client.close()
        await tester.cleanup()


async def scenario_3_migration_new_key():
    """
    场景3: 迁移还在跑的时候,如果写入一个之前不存在但按新拓扑属于新节点的key,
    希望迁移结束后按新路由也能读到,不要出现写成功了、拓扑刷新后反而查不到的情况
    """
    print('\n' + '=' * 80)
    print('场景3: 迁移期间新增key - 新节点接管后可访问')
    print('=' * 80)
    
    tester = AdvancedScenarioTester()
    try:
        print('\n1. 启动3节点集群...')
        node_ids = await tester.setup_cluster(3)
        print(f'   节点: {node_ids}')
        
        print('\n2. 预测新节点加入后的键归属...')
        new_node_id = 'adv-node-3'
        ring_with_new = HashRing(virtual_nodes=100)
        for nid in node_ids:
            ring_with_new.add_node(nid)
        ring_with_new.add_node(new_node_id)
        
        new_keys = []
        for i in range(1000):
            candidate = f'scenario3-candidate-{i:04d}'
            if ring_with_new.get_node(candidate) == new_node_id:
                new_keys.append(candidate)
                if len(new_keys) >= 20:
                    break
        
        print(f'   找到 {len(new_keys)} 个按新拓扑归属于新节点的key')
        print(f'   示例: {new_keys[:3]}')
        
        print('\n3. 加入第4个节点,在迁移完成前写入这些新key...')
        new_config = CacheNodeConfig(
            node_id=new_node_id,
            host='127.0.0.1',
            tcp_port=tester.base_port + 6,
            udp_port=tester.base_port + 7,
            virtual_nodes=100
        )
        new_node = CacheNode(new_config)
        
        join_task = asyncio.create_task(
            new_node.start(seed_host='127.0.0.1', seed_udp_port=tester.base_port + 1)
        )
        
        await asyncio.sleep(1)
        tester.nodes[new_node_id] = new_node
        
        client = CacheClient('127.0.0.1', tester.base_port, auto_refresh=False)
        client.connect()
        
        print('   迁移进行中,写入新key...')
        written_keys = {}
        for i, key in enumerate(new_keys):
            value = f'scenario3-value-{i:04d}'
            success = client.set(key, value, ttl=3600)
            if success:
                written_keys[key] = value
            if (i + 1) % 5 == 0:
                print(f'   已写入 {i + 1}/{len(new_keys)} 个key')
        
        print(f'   成功写入 {len(written_keys)} 个新key')
        
        print('\n4. 等待迁移完成...')
        await join_task
        await tester.wait_for_convergence(timeout=10)
        await tester.wait_for_migrations(timeout=30)
        
        print('\n5. 刷新客户端视图,按新拓扑读取...')
        client._refresh_members()
        await asyncio.sleep(2)
        
        success_count = 0
        missing_keys = []
        wrong_values = []
        
        for key, expected in written_keys.items():
            actual = client.get(key)
            if actual == expected:
                success_count += 1
            elif actual is None:
                missing_keys.append(key)
            else:
                wrong_values.append((key, expected, actual))
        
        print(f'\n   读取成功率: {success_count}/{len(written_keys)}')
        
        if missing_keys:
            print(f'   丢失的key ({len(missing_keys)}): {missing_keys[:5]}...')
        if wrong_values:
            print(f'   值错误的key ({len(wrong_values)}): {wrong_values[:3]}...')
        
        if success_count == len(written_keys):
            print('\n   ✅ 场景3通过: 所有迁移期间写入的新key都可访问!')
            return True
        else:
            print(f'\n   ❌ 场景3失败: 丢失 {len(written_keys) - success_count} 个key')
            return False
            
    finally:
        client.close()
        await tester.cleanup()


async def scenario_4_stale_client_forwarding():
    """
    场景4: 客户端成员视图还没刷新时发到旧节点的读写请求,
    希望旧节点能根据当前迁移或归属关系转发到正确节点,
    get、set、delete 三类操作都要有一致的路由结果
    """
    print('\n' + '=' * 80)
    print('场景4: 客户端视图陈旧 - 旧节点自动转发')
    print('=' * 80)
    
    tester = AdvancedScenarioTester()
    try:
        print('\n1. 启动3节点集群...')
        node_ids = await tester.setup_cluster(3)
        print(f'   节点: {node_ids}')
        
        client_stale = CacheClient('127.0.0.1', tester.base_port, auto_refresh=False)
        client_stale.connect()
        client_fresh = CacheClient('127.0.0.1', tester.base_port, auto_refresh=False)
        client_fresh.connect()
        
        print('\n2. 加入第4个节点...')
        new_node_id = 'adv-node-3'
        new_config = CacheNodeConfig(
            node_id=new_node_id,
            host='127.0.0.1',
            tcp_port=tester.base_port + 6,
            udp_port=tester.base_port + 7,
            virtual_nodes=100
        )
        new_node = CacheNode(new_config)
        await new_node.start(seed_host='127.0.0.1', seed_udp_port=tester.base_port + 1)
        tester.nodes[new_node_id] = new_node
        
        await tester.wait_for_convergence(timeout=10)
        await tester.wait_for_migrations(timeout=30)
        await asyncio.sleep(2)
        
        print('\n3. 找出归属于新节点的key...')
        ring = HashRing(virtual_nodes=100)
        for nid in node_ids + [new_node_id]:
            ring.add_node(nid)
        
        test_keys_new_node = []
        test_keys_old_nodes = []
        
        for i in range(100):
            key = f'scenario4-key-{i:03d}'
            owner = ring.get_node(key)
            if owner == new_node_id:
                test_keys_new_node.append(key)
            else:
                test_keys_old_nodes.append((key, owner))
        
        print(f'   归属于新节点的key: {len(test_keys_new_node)} 个')
        print(f'   归属于旧节点的key: {len(test_keys_old_nodes)} 个')
        
        print('\n4. 测试GET转发 (客户端视图陈旧)...')
        print('   先用新视图写入数据...')
        client_fresh._refresh_members()
        await asyncio.sleep(1)
        
        get_test_data = {}
        for key in test_keys_new_node[:10]:
            value = f'get-test-{key}'
            client_fresh.set(key, value, ttl=3600)
            get_test_data[key] = value
        
        print('   用陈旧视图读取(应该自动转发)...')
        get_success = 0
        for key, expected in get_test_data.items():
            actual = client_stale.get(key)
            if actual == expected:
                get_success += 1
            else:
                print(f'   GET失败: {key}, expected={expected}, actual={actual}')
        
        print(f'   GET转发成功率: {get_success}/{len(get_test_data)}')
        
        print('\n5. 测试SET转发 (客户端视图陈旧)...')
        set_test_data = {}
        for i, key in enumerate(test_keys_new_node[10:20]):
            value = f'set-test-{i:02d}'
            success = client_stale.set(key, value, ttl=3600)
            if success:
                set_test_data[key] = value
        
        print(f'   SET写入成功: {len(set_test_data)}/10')
        print('   用新视图验证...')
        set_verify_success = 0
        for key, expected in set_test_data.items():
            actual = client_fresh.get(key)
            if actual == expected:
                set_verify_success += 1
            else:
                print(f'   SET验证失败: {key}, expected={expected}, actual={actual}')
        
        print(f'   SET转发+验证成功率: {set_verify_success}/{len(set_test_data)}')
        
        print('\n6. 测试DELETE转发 (客户端视图陈旧)...')
        del_test_data = {}
        for i, key in enumerate(test_keys_new_node[20:30]):
            value = f'del-test-{i:02d}'
            client_fresh.set(key, value, ttl=3600)
            del_test_data[key] = value
        
        print(f'   已写入 {len(del_test_data)} 个key,准备删除...')
        
        del_success = 0
        for key in del_test_data:
            result = client_stale.delete(key)
            if result:
                del_success += 1
        
        print(f'   DELETE转发成功率: {del_success}/{len(del_test_data)}')
        print('   用新视图验证已删除...')
        del_verify_success = 0
        for key in del_test_data:
            actual = client_fresh.get(key)
            if actual is None:
                del_verify_success += 1
            else:
                print(f'   DELETE验证失败: {key}, 仍然可读取到: {actual}')
        
        print(f'   DELETE验证成功率: {del_verify_success}/{len(del_test_data)}')
        
        all_success = (get_success == len(get_test_data) and 
                      set_verify_success == len(set_test_data) and 
                      del_verify_success == len(del_test_data))
        
        if all_success:
            print('\n   ✅ 场景4通过: GET/SET/DELETE 三类操作转发全部正确!')
            return True
        else:
            print('\n   ❌ 场景4失败: 部分操作转发不正确')
            return False
            
    finally:
        client_stale.close()
        client_fresh.close()
        await tester.cleanup()


async def run_all_scenarios():
    print('=' * 80)
    print('分布式缓存集群 - 高级场景测试')
    print('=' * 80)
    
    results = {}
    
    try:
        results['场景1'] = await scenario_1_graceful_leave()
    except Exception as e:
        print(f'\n场景1异常: {e}')
        import traceback
        traceback.print_exc()
        results['场景1'] = False
    
    try:
        results['场景2'] = await scenario_2_migration_write_new_value()
    except Exception as e:
        print(f'\n场景2异常: {e}')
        import traceback
        traceback.print_exc()
        results['场景2'] = False
    
    try:
        results['场景3'] = await scenario_3_migration_new_key()
    except Exception as e:
        print(f'\n场景3异常: {e}')
        import traceback
        traceback.print_exc()
        results['场景3'] = False
    
    try:
        results['场景4'] = await scenario_4_stale_client_forwarding()
    except Exception as e:
        print(f'\n场景4异常: {e}')
        import traceback
        traceback.print_exc()
        results['场景4'] = False
    
    print('\n' + '=' * 80)
    print('测试结果汇总')
    print('=' * 80)
    for name, passed in results.items():
        status = '✅ 通过' if passed else '❌ 失败'
        print(f'  {name}: {status}')
    
    total = len(results)
    passed = sum(1 for v in results.values() if v)
    print(f'\n总计: {passed}/{total} 场景通过')
    
    return passed == total


if __name__ == '__main__':
    success = asyncio.run(run_all_scenarios())
    sys.exit(0 if success else 1)
