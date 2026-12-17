# Replica 两个需求池的定时守护

Mini 上的 `com.oliver.replica-pool-guard` 每 5 分钟检查换人和翻译监听。它读取飞书需求池、Replica 原账号和本机运行证据。结果保存在 `data/replica-pool-guard/status.json`，首次出现的告警和成功动作写入同目录的 `service.log`。主表复刻监听使用原有服务。

## 自动处理

- 短时网络或登录桥连接失败留待下轮只读探测。只有 launchd 确认为已加载、已停止且连续三轮未恢复的服务才会被启动，已有进程由原服务管理。缺少登录、账号变化、权限不足和手动卸载进入人工告警。
- 已确认生成的换人任务沿原行、原来源锁、领取时参考图及队列票据续接。翻译检查原账号、任务、目标语言、译制回执和原附件或母版绑定。平台仍在处理或自动切换模型（如默认 Seedance 音频拒绝后自动切 `happywan` 且处于 `retrying`/运行中）时继续等待，不提前判失败也不消耗重试次数；已有已核验文件时补下载、拼接并直接回填「已完成」（如为 `happywan` 生成则在执行说明标注）。
- 写表结果未知时，锁定原行并重新读取飞书。已完成状态及附件 token、名称和精确字节数全部匹配才确认交付。上传回执不明或远端读回不一致时保留断点。
- 暂时性续接失败按 5、15、30 分钟退避，最多尝试三轮。人工补资料、审核拒绝、版权风险、票据归属不明及缺少可信媒体证据的记录保留原状态。
- 空间低于 30 GiB 时告警，低于 10 GiB 时暂停自动启动及业务恢复。换人扫描日志每 16 MiB 轮转，保留上一份；扫描内容有变化时才写逐行日志。已有的 launchd 标准输出和错误日志供维护时轮转。

## 安装、检查与维护

以下命令在 Mini 运行目录执行。部署时按项目约定暂停换人监听，检查翻译工作进程已空闲，再更新文件。保留两个原监听的运行目录和 LaunchAgent；发布后分别读回服务状态和守护回执。

```sh
.venv/bin/python scripts/replica_pool_guard.py --observe
mkdir -p data/replica-pool-guard
.venv/bin/python scripts/replica_pool_guard.py --launch-agent "$PWD" > "$HOME/Library/LaunchAgents/com.oliver.replica-pool-guard.plist"
plutil -lint "$HOME/Library/LaunchAgents/com.oliver.replica-pool-guard.plist"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.oliver.replica-pool-guard.plist"
launchctl print "gui/$(id -u)/com.oliver.replica-pool-guard"
```

`--observe` 只读探测。守护任务的动作需经原行及原票据核对，生成调用和未知请求重放在执行入口被拦截。`--observe-agent` 可生成持续观测的 LaunchAgent。维护前可创建 `data/replica-pool-guard/paused` 并等待当前批次结束，守护仍会检查状态。维护完成后移除该标记。
