# Imitator 上线与切换

- 域名：`https://imitator.myguru.cn/`。hk4 的入口通过独立的 loopback SSH 反向隧道连接 Mini 的 `127.0.0.1:8792`，远端端口 `18792`。
- 对外入口必须等真实 DNS、证书和 Guru OIDC 通过后才启用。现有 ACME HTTP 站点返回 503，未连到素材源站。
- 新需求池：同一 Base 的 `tbl8BXEId5O16zue`。主表 `tblwhAqPfQoBXK3Q` 保存原件和旧成品。表中的历史状态用于跟踪原任务。
- 访问策略：Imitator 接受已通过 Guru realm 签名、issuer、audience、nonce 校验的成员。使用独立的 OIDC 客户端、数据库和 HTTPS Cookie。缺少真实 OIDC 配置时禁止启用公开入口。页面本机预览不具备提交权限。

## DNS 和登录

确认阿里云权威 DNS 的 `imitator` A 记录指向 hk4 的 `43.225.173.4`，排除冲突 AAAA。保持 ACME 配置的 challenge 校验，DNS 读回以后再申请该站点的证书。启用 TLS 前执行 `nginx -t`。

用已授权的 Guru CLI 账号对 `../oidc-client.yaml` 执行 validate、plan、apply 和读回；按实际团队权限保留或调整客户端所有者。把服务端密钥以 0600 方式保存到独立的运行目录。配置包含 Guru issuer、客户端 ID、精确站点 origin、`client_secret_basic`、密钥文件路径、`access_policy: guru_realm_members`、`allowed_subjects: []` 和 `admin_subjects: []`。不在网页、仓库或日志保存密钥。

## 主表与网页并行收单

- 源站启用 `--intake-only` 后，Guru 成员提交的产品和语言配置写入飞书需求池。页面提示暂未开启自动领取。
- `main_mirror.py` 定期读取主表，按原记录和产品同步新需求、执行进度、历史成品附件和已经交付的语言。主表监听保持运行，只有主表监听会执行主表原需求。同步服务不提交 Replica 任务。
- 首次同步可用 `--dry-run` 检查计划，并用 `--once` 单次补齐。附件沿用同一个 Base 的原 token，按 token、文件名和字节数独立读回。未留存产品或语言证据时保留历史记录和附件，相关信息留空。
- 撤回网页提交时去掉 `--intake-only` 并重启本站源站。同步服务可以独立停止，保留需求行、原件及写入回执。

## 后续任务归属切换

1. 使用包含项目运行依赖和 `apps/creative-platform/requirements.txt` 的独立环境启动 `site_server.py --auth-config <私有配置>`。先保持提交关闭，核验未登录拒绝素材访问、Guru 回调、成员会话和历史成片流式读取。
2. 在主表的标准 Mini 发布流程中发布视频路由代码，使用独立的执行状态目录，不清理旧断点。迁入的旧记录继续由其执行回执所属流程推进。
3. 待旧写入已知、原任务回执已核对后，写入主表运行目录的 `logo-pool-router.json`。标记内容为 `{"app":"Adz4bj9ECaCCJrsgkj7coheYn3c","table":"tbl8BXEId5O16zue","enabled":true}`。新视频需求由新池领取，主表已领取任务继续沿原断点。图片仍走原主表流程。
4. 以 `logo_worker.py --generate` 启动独立 worker，读回绑定的 Replica 账号和飞书权限，再启用网站 `--enable-submit`。恢复或重启时只查原受理和写入回执，未知请求保持待核对。上线验收不新开付费测试任务。

回退时先关闭网页提交，确认新池当前写入已收尾并保留本地断点，再停新 worker 和恢复主表入口。已被新池领取的记录须保留在新池的跟踪范围，核对后再移交。
