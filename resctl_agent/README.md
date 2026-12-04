# 路由模块

`route_agent` 根据网络拓扑、剩余带宽和业务需求计算路由。计算与提交分开，不依赖运维智能体对象或工程 HTTP 配置。

## 计算路由

调用方准备好数据后，将 `ops.get_data()` 返回的字典传入：

```python
from route_agent import RouteAgent

agent = RouteAgent()
data = ops.get_data()
result = agent.start(data)  # 只计算，不发送请求；也可调用 agent.plan(data)

print(result.accepted)  # 已接纳业务及其路径
print(result.rejected)  # 未接纳业务及原因
```

输入字典包含以下四个字段，具体类型见 `data_class.py`：

| 字段 | 内容 |
| --- | --- |
| `link_res` | 链路 ID 到本轮可分配剩余带宽的映射，单位 bit/s，必须覆盖所有链路 |
| `network_topo` | 网络拓扑，包含节点、链路和邻接关系 |
| `clusters_graph` | 簇成员、网关、簇内连接和簇间连接 |
| `affected_services` | 本轮待计算的测试业务，格式为业务 ID 到业务对象的映射 |

嵌套对象可以使用本模块的数据类，也可以使用具有相同属性的外部对象；不直接接收嵌套 JSON 字典。业务需要提供 `service_id`、`category`、源目的节点、`priority` 和 `requirement`。`requirement` 包含时延、抖动、带宽、误码率和丢包率。

只计算 `affected_services` 中的业务；空字典表示不计算。首次规划时，调用方应放入全部待规划测试业务。输入会被复制，不修改上游数据。

**局部重算前，`link_res` 必须扣除背景业务和所有不参与本轮计算的测试业务占用，并释放本轮业务的旧占用。** 当前运维模块只扣除了背景业务，调用方还需补齐固定测试业务的预留，才能安全进行局部重算与下发。

## 提交路径

提交代码位于 `route_submitter.py`。调用方提供具有 `post_json(path, body)` 方法的客户端，并负责配置地址、鉴权、超时及关闭客户端。

```python
from route_agent import RouteSubmitter

submitter = RouteSubmitter(client)
receipts = submitter.submit_result(result, agent.services)

# 单条提交；重试同一次请求时显式复用 request_id
# submitter.submit(service, path, request_id="route-request-001")
```

提交器只下发已接纳业务，检查接口返回是否接受。失败立即停止，已成功回执保存在 `submitter.receipts`，已尝试的请求 ID 保存在 `submitter.request_ids`。不自动重试、回滚或更新运维资源账本。

## 注意事项

- 原来的 `start(ops)` 改为 `start(data)`，不再自动提交。
- 原来 `RoutePlanner.run()` 和 `submit()` 的提交职责移到 `RouteSubmitter`。
- `RouteAgent` 不再接收客户端，也不需要调用 `close()`。
- `OpsInputAdapter` 仅保留为 `RoutingInputAdapter` 的导入别名，输入同样为四字段字典。
- 搜索与优化目标保持不变：先最大化接纳优先级总和，再最小化资源成本，最后最大化 QoS 余量评分。最优性范围和求解状态见 `result.solver_info`。
- 本模块不监听事件、不自动扩大重算范围，也不维护跨轮资源预留。
- 上游 `OpsAgent.update()` 中的 `_compute_affected_services()` 应与实际方法 `compute_affected_services()` 保持一致；该问题不在本模块修改范围内。

## 测试

在工程根目录执行，测试不发送仿真请求：

```powershell
python -B -m unittest discover -s tests -v
```
