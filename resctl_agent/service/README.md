# resctl A2A 服务

在仓库根目录、conda `route` 环境中启动：

```powershell
conda activate route
python -m resctl_agent.service.server --port 9003
```

服务仅监听 `127.0.0.1`，供同一主机的总控进程调用。使用现有
`a2a_utility` 的 A2A 1.0 JSON-RPC 服务器和 Agent Card，不另建 REST `/plan`
接口。端口可配置；默认同时执行一个规划任务，其余请求等待。
`--max-concurrency` 可调整并发计算数量，不保证加速 CPU 密集型搜索。

## 总控调用

复用现有 A2A 客户端，不需要专用 resctl 客户端：

```python
from a2a_utility.a2a_client import create_agent_client
from resctl_agent.service.executor import to_jsonable

# routing_input 为包含四项输入的内部对象映射。
client = create_agent_client('http://127.0.0.1:9003/')
await client.connect()
try:
    result = await client.call(to_jsonable(routing_input), timeout=120)
finally:
    await client.close()
```

无本地 resctl 包的调用方也可自行按以下格式构造 JSON。输入放在一个 A2A
结构化 DataPart 中，不使用文本消息或 JSON 字符串。

| 字段 | 数据格式 |
| --- | --- |
| `network_topo` | `nodes`、`links`、`adjacency`；节点及链路记录对应 `data_class.py` 的字段，`link_qos` 为五项 QoS 对象 |
| `clusters_graph` | `clusters`、`cluster_adjacency`、`uav2clusters`；簇记录保留 `Cluster_id` 的大小写 |
| `link_res` | `pos-{link_id}`、`neg-{link_id}` 到方向剩余带宽的映射，单位 bit/s |
| `services` | 以 service_id 为键的测试业务映射；每项含 Service 的全部字段，`requirement` 为五项 QoS 对象 |
| `fallback_options` | 可选，沿用现有兜底搜索选项 |

集合、元组在 JSON 中使用数组；邻接表保持 `源节点 → 目的节点 → 链路 ID 数组`
结构。输入已是计算视图，服务只做对象转换，不合并带宽，也不重复校验拓扑、
业务和候选路径。必需字段直接读取，缺失时失败，不补默认值或修复输入。
簇内可空字段仍须提供，值可以为 `null`。
SDK 将数字读为浮点数，适配器会恢复业务优先级及搜索选项中的整数字段。
完整的小型输入示例见 `test_service.py` 中的 `payload()`。

## 输出与任务语义

成功任务产物名为 `routing_result`，结构化内容包含：

- `planning_result`：保障路径、拒绝原因、负载及求解统计。
- `fallback_result`：兜底路径、负载、冲突、保护可行性及求解统计。
- `all_routes`：保障和兜底路径的合并结果。

不回传输入拓扑或候选全集。输出中非有限度量（例如零跳路径的无限带宽）
编码为 JSON `null`，不使用非标准的 Infinity/NaN。

收到请求后发布 WORKING，计算成功后发布 COMPLETED；存在资源冲突仍是成功计算，
总控必须读取冲突字段决定后续操作。输入转换或算法异常发布 FAILED，原因放入状态消息。
现有 `AgentClient.call()` 对失败任务可能返回 `None`，需要详细错误时应使用 SDK
客户端读取 `task.status`，不能将空返回当作成功。

图在服务创建时编译，各请求独立转换输入并在线程中执行，不使用
`ResctlAgent.result` 共享字段。不自动下发路由；下发仍使用独立的 `RouteSubmitter`。
当前任务存储在内存中，重启不保留，不支持暂停、恢复或取消；取消请求明确返回
TaskNotCancelable。请求超时不会终止远端搜索，重复提交可能重复计算。

## 验证

```powershell
python -m unittest resctl_agent.routing.test_submission resctl_agent.service.test_service -v
```

测试启动临时本机服务子进程，通过真实 A2A 客户端验证能力发现、正常分支、
兜底冲突、并发请求隔离、失败后继续服务，完成后关闭测试子进程。
