import asyncio
import time
import sys
import uuid
from typing import List

from node import CacheNode, CacheNodeConfig


async def start_nodes(count: int, base_port: int = 9000) -> List[CacheNode]:
    nodes = []
    
    for i in range(count):
        config = CacheNodeConfig(
            node_id=f'node-{i}',
            host='127.0.0.1',
            tcp_port=base_port + i * 2,
            udp_port=base_port + i * 2 + 1,
            virtual_nodes=100
        )
        
        node = CacheNode(config)
        
        if i == 0:
            await node.start()
        else:
            await node.start(
                seed_host='127.0.0.1',
                seed_udp_port=base_port + 1
            )
        
        nodes.append(node)
        await asyncio.sleep(0.5)
    
    return nodes


async def demo_cluster_lifecycle():
    print('=' * 80)
    print('分布式缓存集群演示 - 集群生命周期')
    print('=' * 80)
    
    print('\n1. 启动初始集群 (3个节点)...')
    nodes = await start_nodes(3)
    await asyncio.sleep(3)
    
    for node in nodes:
        members = node.get_alive_members()
        print(f'   {node.node_id}: 看到 {len(members)} 个活跃节点')
    
    print('\n2. 第4个节点加入集群...')
    config4 = CacheNodeConfig(
        node_id='node-3',
        host='127.0.0.1',
        tcp_port=9006,
        udp_port=9007,
        virtual_nodes=100
    )
    node4 = CacheNode(config4)
    await node4.start(seed_host='127.0.0.1', seed_udp_port=9001)
    nodes.append(node4)
    await asyncio.sleep(5)
    
    for node in nodes:
        members = node.get_alive_members()
        ring = node.get_hash_ring()
        print(f'   {node.node_id}: 活跃节点={len(members)}, 哈希环节点={len(ring)}')
    
    print('\n3. 节点退出集群 (node-1)...')
    await nodes[1].stop()
    await asyncio.sleep(5)
    
    remaining_nodes = [n for n in nodes if n.node_id != 'node-1']
    for node in remaining_nodes:
        members = node.get_alive_members()
        print(f'   {node.node_id}: 活跃节点={len(members)}')
    
    print('\n4. 清理所有节点...')
    for node in remaining_nodes:
        await node.stop()
    
    print('\n集群生命周期演示完成!')


async def demo_cache_operations():
    print('\n' + '=' * 80)
    print('分布式缓存集群演示 - 缓存操作')
    print('=' * 80)
    
    print('\n1. 启动3节点集群...')
    nodes = await start_nodes(3)
    await asyncio.sleep(3)
    
    print('\n2. 预热数据 (写入100个键)...')
    from client import CacheClient
    
    with CacheClient('127.0.0.1', 9000) as client:
        await asyncio.sleep(1)
        
        for i in range(100):
            key = f'key-{i:03d}'
            value = f'value-{i}'
            client.set(key, value, ttl=3600)
        
        print('   数据写入完成')
        await asyncio.sleep(1)
        
        print('\n3. 验证数据分布...')
        distribution = {}
        for i in range(100):
            key = f'key-{i:03d}'
            node_info = client.locate_key(key)
            if node_info:
                distribution[node_info.node_id] = distribution.get(node_info.node_id, 0) + 1
        
        total = sum(distribution.values())
        for node_id, count in sorted(distribution.items()):
            percent = count / total * 100
            bar = '█' * int(percent / 5)
            print(f'   {node_id}: {count:3d} keys ({percent:5.1f}%) {bar}')
        
        print(f'\n   负载均衡度: {client.get_load_distribution()}')
        
        print('\n4. 读取验证...')
        success = 0
        for i in range(100):
            key = f'key-{i:03d}'
            expected = f'value-{i}'
            actual = client.get(key)
            if actual == expected:
                success += 1
        print(f'   读取成功率: {success}/100')
        
        print('\n5. 第4个节点加入，触发数据迁移...')
        config4 = CacheNodeConfig(
            node_id='node-3',
            host='127.0.0.1',
            tcp_port=9006,
            udp_port=9007,
            virtual_nodes=100
        )
        node4 = CacheNode(config4)
        await node4.start(seed_host='127.0.0.1', seed_udp_port=9001)
        nodes.append(node4)
        
        print('   迁移进行中，继续读写...')
        for i in range(100, 150):
            key = f'key-{i:03d}'
            value = f'value-{i}'
            client.set(key, value, ttl=3600)
        
        await asyncio.sleep(5)
        
        print('\n6. 迁移完成后验证数据完整性...')
        success = 0
        for i in range(150):
            key = f'key-{i:03d}'
            expected = f'value-{i}'
            actual = client.get(key)
            if actual == expected:
                success += 1
        print(f'   读取成功率: {success}/150')
        
        print('\n7. 新的键分布...')
        distribution = {}
        for i in range(150):
            key = f'key-{i:03d}'
            node_info = client.locate_key(key)
            if node_info:
                distribution[node_info.node_id] = distribution.get(node_info.node_id, 0) + 1
        
        total = sum(distribution.values())
        for node_id, count in sorted(distribution.items()):
            percent = count / total * 100
            bar = '█' * int(percent / 5)
            print(f'   {node_id}: {count:3d} keys ({percent:5.1f}%) {bar}')
        
        print('\n8. 节点本地键数量统计:')
        for node in nodes:
            print(f'   {node.node_id}: {node.get_local_keys_count()} 个键')
    
    print('\n9. 清理所有节点...')
    for node in nodes:
        await node.stop()
    
    print('\n缓存操作演示完成!')


async def demo_gossip_consistency():
    print('\n' + '=' * 80)
    print('分布式缓存集群演示 - Gossip 最终一致性')
    print('=' * 80)
    
    print('\n1. 启动5节点集群...')
    nodes = await start_nodes(5)
    await asyncio.sleep(4)
    
    print('\n2. 各节点看到的成员视图:')
    for i, node in enumerate(nodes):
        members = node.get_alive_members()
        member_ids = sorted(members.keys())
        print(f'   {node.node_id}: {member_ids}')
    
    print('\n3. 验证所有节点成员视图一致:')
    views = [set(node.get_alive_members().keys()) for node in nodes]
    all_consistent = all(v == views[0] for v in views)
    print(f'   视图一致性: {"✓ 一致" if all_consistent else "✗ 不一致"}')
    
    print('\n4. 关闭 node-2，观察传播过程...')
    await nodes[2].stop()
    
    for t in range(8):
        await asyncio.sleep(1)
        remaining = [n for n in nodes if n.node_id != 'node-2']
        seen_counts = []
        for node in remaining:
            members = node.get_alive_members()
            seen_counts.append(len(members))
        print(f'   t={t+1}s: 各节点看到的活跃节点数 = {seen_counts}')
    
    print('\n5. 最终各节点看到的成员视图:')
    remaining = [n for n in nodes if n.node_id != 'node-2']
    for node in remaining:
        members = node.get_alive_members()
        member_ids = sorted(members.keys())
        print(f'   {node.node_id}: {member_ids}')
    
    views = [set(node.get_alive_members().keys()) for node in remaining]
    all_consistent = all(v == views[0] for v in views)
    print(f'   最终视图一致性: {"✓ 一致" if all_consistent else "✗ 不一致"}')
    
    print('\n6. 清理...')
    for node in remaining:
        await node.stop()
    
    print('\nGossip 一致性演示完成!')


async def demo_virtual_nodes_balance():
    print('\n' + '=' * 80)
    print('分布式缓存集群演示 - 虚拟节点对负载均衡的影响')
    print('=' * 80)
    
    from hash_ring import HashRing
    
    node_counts = [3, 5, 10]
    vnode_counts = [1, 10, 50, 100, 200]
    
    print('\n不同配置下的负载均衡分数 (越高越好, 1.0=完美均衡):')
    print('-' * 60)
    print(f'{"节点数":<8} {"虚拟节点数":<12} {"均衡分数":<12} {"标准差":<12}')
    print('-' * 60)
    
    for num_nodes in node_counts:
        for num_vnodes in vnode_counts:
            ring = HashRing(virtual_nodes=num_vnodes)
            for i in range(num_nodes):
                ring.add_node(f'node-{i}')
            
            score = ring.calculate_balance_score(sample_size=20000)
            
            import random, string
            sample_keys = [''.join(random.choices(string.ascii_letters + string.digits, k=20))
                          for _ in range(20000)]
            dist = ring.get_load_distribution(sample_keys)
            counts = list(dist.values())
            if counts:
                mean = sum(counts) / len(counts)
                variance = sum((c - mean) ** 2 for c in counts) / len(counts)
                std_dev = variance ** 0.5
            else:
                std_dev = 0
            
            print(f'{num_nodes:<8} {num_vnodes:<12} {score:<12.4f} {std_dev:<12.2f}')
    
    print('\n虚拟节点负载均衡演示完成!')


async def main():
    try:
        await demo_cluster_lifecycle()
        await demo_cache_operations()
        await demo_gossip_consistency()
        await demo_virtual_nodes_balance()
        
        print('\n' + '=' * 80)
        print('所有演示完成!')
        print('=' * 80)
        
    except KeyboardInterrupt:
        print('\n演示被用户中断')
    except Exception as e:
        print(f'\n演示出错: {e}')
        import traceback
        traceback.print_exc()


if __name__ == '__main__':
    asyncio.run(main())
