# Mac mini 发布与回滚

在 Mini 的 `~/oliver/ua-dev` 开发，分支为 `main`。日常只改这个仓库。GitHub 推送会触发离线检查，生产只在显式执行发布命令后变更。发布使用提交中的文件，开发目录里的本地环境和未提交文件不会被复制。

## 日常发布

完成提交后在 Mini 运行以下命令。已推送时只需执行最后一行。

```sh
cd ~/oliver/ua-dev
git push origin main &&
./scripts/mini-release deploy
```

- `./scripts/mini-release status` 核对在用版本与当前分支，列出文件差异、涉及的服务、启动文件警告及阻塞原因。要求工作区干净。
- `./scripts/mini-release check` 只做预检。它从提交导出隔离副本，运行离线测试，按三个实际目录分别校验语法和导入。涉及变更的服务必须满足发布条件。
- `deploy` 还会核对 GitHub 的 main 和上次发布的祖先关系。首次登记要求现场逐文件匹配。返回 `registered` 表示只登记版本，`unchanged` 表示已是该版本，两种情况都不停止任何服务。实际发布成功会返回 `deployed`。只更新说明或发布工具不会消耗一次回滚机会。

## 回滚和中断恢复

```sh
cd ~/oliver/ua-dev
./scripts/mini-release rollback
```

回到上一个实际改变生产代码前的版本。首次登记没有更早版本。回滚使用本机 Git 历史，执行同样的安全检查。Git 分支、线上任务、附件和付费回执均保持原状。回滚后 `status` 仍会显示当前 main 与生产的差异。请先修复 main 再发布，否则会再次装上刚回退的代码。

若安装或健康检查失败，工具会尝试还原代码和服务。若有新工作开始、外部改动或进程被中断，先核对 `~/oliver/ua-releases/pending.json` 与现场，待空闲后运行 `./scripts/mini-release recover`。遇到未登记内容会拒绝覆盖。不要手动删除事务、任务锁或回执。版本清单在 `~/oliver/ua-releases/current.json`，每次变更的备份与回执按事务编号单独保存。

## 文件来源

[发布配置](../config/mini_release.json) 中的完整提交均须在 main 历史内。保留既有生产路径，避免迁移数据或重设定时任务。

| 角色 | Mini 上相对 ~/oliver 的目录 | 用途 |
| --- | --- | --- |
| daily | replica-listener | 日采集、主表、换人、翻译、认证桥与守护 |
| watcher | replica-weekly-listener | 周表监听，配置与技能沿用 daily 的链接 |
| weekly | afizzy-weekly-isolated-20261204.KPSnPOn1 | 周一采集、审核、CLIP、入表与核验 |

初始版本相同的受管路径自动跟随 main。已有差异固定到各角色的历史提交。修改这类文件时，先核对该角色的兼容性，再把相对路径放入对应角色的 `promote` 列表，和代码一起提交。例如周采集的 `ua_workflows/afizzy_weekly.py` 已纳入 weekly。基线里仅其他角色安装的路径需要显式加入目标角色。新增文件要检查 `status` 的目标列表。发布范围由 [managed](../scripts/mini_release.py) 限定。禁止整目录同步。

## 运行保护

有文件变化时，避开北京时间 02:30 至 06:30，周一延长至 08:30。工具检查现有锁、换人队列、相关服务与任务状态，拒绝覆盖手改文件。涉及主表或周表时，未确认的回执会阻止发布。请按原任务对账，不能清空回执绕过检查。

写生产代码前先临时停换人监听，按影响范围暂停其他服务。更新文件后校验内容、运行断点与调度配置，再恢复服务并检查心跳。因此实际变更会有短暂停顿。环境、凭据、模型缓存、业务数据、launchd 配置和 Codex 定时任务均不在发布范围。现网启动文件异常时，须先独立修复再变更对应服务，不要直接卸载仍在运行的监听。

## 仅批次审核规则变更

日采集和周采集使用独立批次进程。仅变更批次审核模块、说明及日配置中 `plugin_handoff.content_review_policy` 下的 `version` 和 `female_oriented_appeal` 时，发布、回滚与恢复均暂停换人监听，继续持有日、周批次和飞书锁。主表、周表及翻译监听不运行这些审核步骤，保留原进程和原回执。发布器逐项对照新旧配置，其他配置或监听代码同时变化时按完整文件列表判断服务及回执检查范围。
