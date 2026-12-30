# Optimize Event

本版新增 [换路判断、效果验证与安全回退](SWITCH_GUARD.md)。原启动方式及配置兼容，不需要新增环境变量。

基于 30.9564 对应的 Optimize 算法，无预测评分模块。保留原全局规划，新增变更去重、局部修复、全局复核和确认日志。

本地修改的五项调度策略、反馈参数、回放验证和适用限制见 [初始化与抢占调度](OPTIMISE_300S.md)。

## Linux 同机启动

1. 用独立目录解压，在已安装 requirements.txt 的环境运行。先确认旧版进程由其所有者正常退出，9001、9002、9003 均可用。不要用旧 run_nolog.sh，不要覆盖还在运行的代码。
2. 仿真开始且 OpenAPI 可用后，在本目录运行 python -B run_agents.py。服务器私用包自动读取 config/server.private.json，无需输入令牌。不要提交或分享私用包。也可沿用原 tools.agent_supervisor 分别启动三个模块。默认同机 http://127.0.0.1:10100/api/open/v1，按部署设置 SIM_BASE_URL、SIM_AGENT_ID、LLM_BASE_URL、LLM_API_KEY。不同容器的回环地址不能互通。脚本不启动或停止仿真。
3. 先看三项 GET 自检，再看 READY、OPS_READY、Route POST、POST_RESPONSE、Path installed 和 BATCH。SKIP 表示无需或无法换路，DEFER 表示延后再算。只有 Path installed 表示回读确认。按 Ctrl+C 退出本次三个进程。切换场景前退出重启。
4. 本机已有 28100 仿真环境用 python -B run_local.py。预检只读可单独执行 python -B preflight.py。

## 本机离线验证

在本项目根目录执行 python -B replay_local.py、python -B check_burst.py、python -B check_burst.py --partition、python -B check_http.py --stress。依赖相邻 test/logs/data/scenarios 下的场景，压缩包不含场景。HTTP 测试使用模拟网关。回放使用初始第一路径、新增业务初始空路径和模拟确认，不代表真实网络业务得分。
