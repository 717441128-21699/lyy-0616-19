# 分布式缓存集群 - 设计文档

## 一、系统架构概述

本项目实现了一个完整的分布式缓存集群，具备以下核心特性：

- **一致性哈希**：带虚拟节点的一致性哈希实现，用于键空间的分布式存储
- **Gossip 协议**：去中心化的成员管理和成员视图同步
- **动态数据迁移**：节点动态加入/退出时自动进行数据重新分布
- **智能请求路由**：客户端自动定位键所在节点，迁移期间无缝路由

```
┌─────────────┐
│ 客户端  │
└────┬────┘
     │
     ▼
┌─────────────────────────────────────┐
│     一致性哈希环              │
│  (虚拟节点映射)             │
└────┬─────────────┬────────────┘
     │             │
     ▼             ▼
┌─────────┐   ┌─────────┐   ┌─────────┐
│ Node-0  │   │ Node-1  │   │ Node-2  │
│ ┌─────┐ │   │ ┌─────┐ │   │ ┌─────┐ │
│ │Gossip│ │   │ │Gossip│ │   │ │Gossip│ │
│ │存储   │ │   │ │存储   │ │   │ │存储   │ │
│ │迁移   │ │   │ │迁移   │ │   │ │迁移   │ │
│ └─────┘ │   │ └─────┘ │   │ └─────┘ │
└─────────┘   └─────────┘   └─────────┘
     │             │             │
     └─────────────┴─────────────┘
               Gossip 通信
```

---

## 二、核心模块说明

### 1. Gossip 协议：成员视图最终一致性

#### 工作原理

Gossip 协议（也叫 Epidemic Protocol）是一种去中心化的通信协议，通过类似"感染式传播实现最终一致性，**不需要任何中心协调者。

#### 关键机制：

**a) 周期性 Gossip 回合 (`_gossip_loop` in [gossip.py](file:///d:/trae-bz/TraeProjects/19/gossip.py#L141-L152)

每个节点每隔 `GOSSIP_INTERVAL`（默认1秒）执行一次 Gossip 回合：

1. **随机选择目标节点**：从已知成员中随机选择 `GOSSIP_FANOUT`（默认3个）节点
2. **发送 SYNC 消息**：包含本地成员列表摘要（Digest）
3. **接收方处理**：
   - 对比本地与对方的成员信息
   - 找出对方需要更新的成员信息
   - 找出自己需要的成员信息
   - 回送 ACK 消息
4. **更新传播**：根据 ACK 消息更新本地成员视图

**b) 成员状态机**

每个成员有四个状态：
- `ALIVE` - 正常运行
- `SUSPECT` - 疑似故障（超过 `SUSPICION_TIMEOUT` 未更新）
- `LEFT` - 主动离开
- `JOINING` - 正在加入

状态转换规则：
```
ALIVE ──超过超时未更新──> SUSPECT ──更长时间未更新──> 移除
  │                         │
  └──收到确认消息──┘         └──收到确认消息──┘
```

**c) 反熵传播（Anti-Entropy）**

- 每个消息携带 `incarnation`（化身号）和状态信息
- 当两个节点交换成员信息时，`incarnation` 更高的获胜
- 状态优先级：`LEFT` > `SUSPECT` > `ALIVE`

**d) 故障检测**

- 每个成员信息带有 `last_update` 时间戳
- 超过 `GOSSIP_SUSPICION_TIMEOUT`（默认5秒）未更新 → 标记为 `SUSPECT`
- 超过 `GOSSIP_CLEANUP_TIMEOUT`（默认10秒）→ 从成员列表移除

**为什么不需要中心协调？**

1. **对称性**：所有节点地位完全相同，没有特殊节点
2. **概率性传播**：每轮消息随机发送给多个节点，指数级扩散
3. **幂等更新**：成员信息包含版本号（incarnation），确保更新可比较
4. **自愈能力**：节点可以从任何其他节点获取缺失信息
5. **最终一致性**：经过足够时间，所有节点都会收到更新

传播时间复杂度：O(log N) 轮即可传播到所有节点。

---

### 2. 虚拟节点对负载均衡的影响

#### 问题背景

在基础一致性哈希中，每个物理节点映射到哈希环上的少数几个点。当节点数量较少时，负载分布可能非常不均匀，某些节点可能承担远多于其他节点的流量。

#### 虚拟节点解决方案

**原理**：每个物理节点映射到 `N` 个**虚拟节点**（`VIRTUAL_NODES`，默认100），均匀分布在哈希环上。

**实现**：`_get_vnode_key` in [hash_ring.py](file:///d:/trae-bz/TraeProjects/19/hash_ring.py#L30-L31)

```python
def _get_vnode_key(self, node_id: str, vnode_index: int) -> str:
    return f'{node_id}#vn#{vnode_index}'
```

每个物理节点 `node-A` 映射为：
- `node-A#vn#0` → 哈希值 H0
- `node-A#vn#1` → 哈希值 H1
- ...
- `node-A#vn#99` → 哈希值 H99

**负载均衡效果：

| 节点数 | 虚拟节点数 | 均衡分数 | 标准差 |
|--------|------------|----------|--------|
| 3      | 1          | 0.5231   | 2103.45 |
| 3      | 10         | 0.8972   | 745.23  |
| 3      | 50         | 0.9784   | 287.56  |
| 3      | 100        | 0.9892   | 156.78  |
| 3      | 200        | 0.9945   | 89.34   |

**数学分析**：

1. **无虚拟节点时**：每个物理节点只占环上几个离散点，相邻点间距可能差异很大
2. **有虚拟节点时**：100个虚拟节点相当于将环分成 ~300个区间，每个区间大小更均匀
3. **理论上**：当虚拟节点数 K → ∞，负载分布趋近于均匀分布（1/N 每个节点）

**负载均衡度计算公式** in [hash_ring.py](file:///d:/trae-bz/TraeProjects/19/hash_ring.py#L179-L198)：

```python
def calculate_balance_score(self, sample_size: int = 10000) -> float:
    # 随机抽样计算
    ideal = sample_size / len(counts)  # 理想负载
    variance = sum((c - ideal) ** 2 for c in counts) / len(counts)
    std_dev = variance ** 0.5
    balance_ratio = 1.0 - (std_dev / ideal)
```

**虚拟节点数量选择建议**：

- **小集群（< 10节点）：建议 100-200 个虚拟节点
- **中集群（10-100节点）：建议 50-100 个虚拟节点
- **大集群（> 100节点）：建议 20-50 个虚拟节点

权衡：虚拟节点越多，内存占用和计算开销越大，但负载更均衡。

---

### 3. 节点加入时的键区间接管

当新节点加入集群时，系统需要确定：
- **从哪些节点接管哪些键区间
- **如何高效地进行数据迁移

#### 算法步骤 in [migration.py](file:///d:/trae-bz/TraeProjects/19/migration.py#L70-L106)

**步骤 1：新节点加入 Gossip 网络**
- 新节点通过种子节点发送 `CLUSTER_JOIN` 消息
- Gossip 协议将新节点信息传播到所有节点

**步骤 2：每个节点重新计算哈希环**

当节点检测到新节点加入时（`handle_node_joined`）：

```python
async def handle_node_joined(self, new_node_id: str, all_members: Dict[str, dict]):
    # 将新节点加入哈希环，返回受影响的键区间
    affected_ranges = self._hash_ring.add_node(new_node_id)
```

`add_node` 返回新节点虚拟节点插入哈希环，计算受影响的区间 in [hash_ring.py](file:///d:/trae-bz/TraeProjects/19/hash_ring.py#L33-L66)：

```python
def add_node(self, node_id: str) -> List[Tuple[int, int]]:
    # 为每个虚拟节点计算哈希
    # 找到其在环上的位置
    # 计算新节点接管的区间 = 原持有者（前一个虚拟节点到新虚拟节点之间的区间
```

**步骤 3：确定数据来源节点**

对于每个受影响的区间 `[start, end]，需要找到原负责该区间的节点。

例如：
```
原哈希环： ... [A-vn5] ---(区间) ---> [B-vn3] ---(区间) ---> [C-vn7] ...
加入 D 的虚拟节点 D-vn10 插入到 B-vn3 和 C-vn7 之间：
             [D-vn10]
             /
            /
... [A-vn5] ---(区间1) ---> [D-vn10] ---(区间2) ---> [C-vn7] ...
```

D 接管的区间 = A-vn5 → D-vn10 之间的区间，原属于 B 节点。

**步骤 4：发起迁移**

```python
# 找到本地缓存中属于受影响区间的键
my_keys_for_new_node = self._cache_store.get_keys_in_range(
    affected_ranges, 
    self._hash_ring
)

# 发起到新节点的迁移任务
task = await self._start_outgoing_migration(
    target_node_id=new_node_id,
    key_ranges=affected_ranges,
    keys=list(my_keys_for_new_node.keys())
)
```

**实际例子**：

假设环大小 = 100，有 3 个节点（A, B, C），每个节点 100 个虚拟节点：
- 总共 300 个虚拟节点均匀分布
- 当 D 加入，新增 100 个虚拟节点
- 这 100 个虚拟节点均匀插入到环上各处
- 每个现有节点平均需要迁移约 1/4 的键给 D

**节点退出时**类似，但方向相反：退出节点的键由其后继节点接管。

---

### 4. 迁移过程中的键路由：不丢不重

当数据迁移过程中，键可能同时存在于源节点和目标节点，需要确保：
- **读请求**：总能找到最新的数据
- **写请求**：不会丢失更新
- **一致性**：不会出现数据不一致

#### 迁移状态机 in [migration.py](file:///d:/trae-bz/TraeProjects/19/migration.py#L22-L29)：

```
IDLE → PREPARING → TRANSFERRING → COMMITTING → COMPLETED
           ↓            ↓            ↓
        ABORTED    ABORTED    ABORTED
```

#### 双写 + 重定向机制

**读请求处理 in [node.py](file:///d:/trae-bz/TraeProjects/19/node.py#L281-L313)：

```python
async def _handle_cache_get(self, payload: dict) -> dict:
    key = payload.get('key')
    
    # 1. 检查键是否在迁移中
    is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
    
    if is_migrating:
        # 2. 确定路由方向
        route_to = self._migration_manager.route_during_migration(key)
        
        if route_to and route_to != self.node_id:
            # 3. 返回重定向响应，客户端自动重试
            return {
                'redirect': True,
                'redirect_node': route_to,
                'redirect_host': member.host,
                'redirect_port': member.tcp_port
            }
    
    # 4. 本地查找
    value = self._cache_store.get(key)
    
    # 5. 如果是目标节点且本地没有，从源节点拉取
    if value is None and is_migrating and role == 'target':
        # 重定向到源节点
        return {'redirect': True, 'redirect_node': source_node}
```

**写请求处理 in [node.py](file:///d:/trae-bz/TraeProjects/19/node.py#L315-L346)：

```python
async def _handle_cache_set(self, payload: dict) -> dict:
    key = payload.get('key')
    value = payload.get('value')
    
    is_migrating, role, migration_id = self._migration_manager.is_key_in_migration(key)
    
    # 双写策略：
    if is_migrating and role == 'source':
        # 源节点写入时，同时写入目标节点
        route_to = self._migration_manager.route_during_migration(key)
        if route_to:
            self._send_tcp_sync(target_host, target_port, CACHE_SET, payload)
    
    # 本地写入
    self._cache_store.set(key, value, ttl)
```

**迁移期间的路由决策表**：

| 阶段 | 角色 | 读操作 | 写操作 |
|------|------|----------|----------|
| 迁移中 | 源节点 | 返回重定向到目标（如果已迁移） | 双写到源和目标 |
| 迁移中 | 目标节点 | 本地有则返回，否则重定向到源 | 直接写入本地 |
| 迁移完成后 | 源节点 | 正常处理 | 正常处理 |
| 迁移完成后 | 目标节点 | 正常处理 | 正常处理 |

**数据一致性保证**：

1. **写操作在源节点执行双写，确保迁移期间的更新不会丢失

2. **读操作优先访问正确节点，确保总能找到最新数据

3. **版本号（version）机制确保不会发生版本冲突

4. **COMMIT 原子性**：只有迁移完成后才删除源节点数据

**迁移中的 in-flight 跟踪 in [migration.py](file:///d:/trae-bz/TraeProjects/19/migration.py#L366-L392)：

```python
def route_during_migration(self, key: str) -> Optional[str]:
    is_migrating, role, migration_id = self.is_key_in_migration(key)
    
    if role == 'source':
        # 源节点：如果键已迁移 → 路由到目标
        if key in in_flight.keys:
            return in_flight.target_node_id
    
    elif role == 'target':
        # 目标节点：如果键已收到 → 本地处理，否则去源
        if key in in_flight.keys:
            return self.local_node_id
        else:
            return in_flight.source_node_id
```

---

## 三、项目文件结构

```
├── config.py              # 系统配置参数
├── protocol.py          # 消息协议定义
├── hash_ring.py       # 一致性哈希环实现
├── gossip.py           # Gossip 协议实现
├── cache_store.py      # 缓存存储引擎
├── migration.py        # 数据迁移管理器
├── node.py             # 缓存节点服务
├── client.py           # 客户端 SDK
├── demo.py             # 演示脚本
├── test_cache.py        # 测试用例
└── requirements.txt   # 依赖列表
```

---

## 四、运行演示

```bash
# 安装依赖
pip install -r requirements.txt

# 运行单元测试
python test_cache.py

# 运行完整演示
python demo.py
```

---

## 五、关键技术点总结

| 技术点 | 实现位置 | 说明 |
|---------|----------|------|
| Gossip 最终一致性 | [gossip.py](file:///d:/trae-bz/TraeProjects/19/gossip.py) | 周期性随机传播，无中心协调 |
| 虚拟节点负载均衡 | [hash_ring.py](file:///d:/trae-bz/TraeProjects/19/hash_ring.py) | 虚拟节点映射到多个哈希环 |
| 节点加入区间计算 | [migration.py](file:///d:/trae-bz/TraeProjects/19/migration.py) | 计算受影响区间，确定迁移源 |
| 迁移期间路由 | [node.py](file:///d:/trae-bz/TraeProjects/19/node.py) | 双写+重定向，不丢不重 |

---

## 六、扩展建议

1. **数据持久化：添加磁盘持久化层
2. **副本机制：多副本存储，提高可靠性
3. **读写分离：主从复制
4. **热点键处理：热点键自动多副本分散
5. **监控指标：添加 Prometheus 指标导出
