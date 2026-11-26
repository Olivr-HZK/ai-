# Afizzy 03:00 日流程入口与依赖

**当前调度**：以本次原定北京时间 03:00 的执行日为准，仅处理其前一日。04:00、05:00、06:00 各检查同一批次一次。迟到及恢复均沿原日期、scope 和断点，已有批次保留原调度时间。活跃任务不另起，完成步骤不重做，写表或发送未知仅核对、不重放。五组照常采集；新批按`previous-day-delivered-cross-platform-v4`仅参考前日独立核验已入表原素材，缺证据仅受影响项待核；旧批沿原scope。同一素材日独立入表核验、有效飞书回执和企微HTTP200/errcode0成功回执齐备才算交付完成，保持原日报样式和渠道，不补跑历史、不触发复刻。

`automation-3` 在本机 `replica-listener` 项目每天新开当天执行会话。原管理会话中的 `5-30` 负责三次兜底检查，并将续接派回登记的当天会话。当天会话绑定、启动意图和续接意图记入目标日日账。具体见[当天执行会话与兜底](../skills/social-chat-browser-daily/references/headless-daily.md#当天执行会话与兜底)。

| 阶段 | 代码与持久依赖 | 完成依据 |
|---|---|---|
| 调度及准备 | 代码`/Users/ggbond/oliver/replica-listener`；显式`UA_STATE_ROOT=/Users/ggbond/oliver/afizzy-state`；该代码目录`scripts/afizzy-python`、持久目录`.env` | 实际PROJECT_ROOT/STATE_ROOT/解释器和任务元数据读回匹配 |
| 全量采集与下载 | `ua_workflows.guangdada_direct`；显式game/tool/tool2/tool3/tool4；`data/afizzy_daily/collector-state`、`raw` | 原目标日、五预设真实页/日期截止、原地址、成功/失败和媒体哈希，不用部分下载冒充完整 |
| 原素材首筛 | 当前config/skill的原尺寸和明确重投规则 | 原文件显示尺寸/源SHA绑定的排除与待核证据 |
| 封面去重 | 日内和前7自然日CLIP0.9；`data/social_chat_clip_vectors`及`social_chat_plugin_reprocess_v2/embedding-cache` | 同模型指纹、图像SHA、产品/系统身份和历史覆盖 |
| 联合审核 | 一套真实六帧/全部原图；主体、风格、D−1实际入表原素材及已核验补入项、同日模板；主要画面文字优先的单主语言 | `load_delivered_history`验证前日入表及补充回执；原审核/模板/OCR/完整音轨证据；经核验零入表建立新基线，读取失败不当零 |
| 交付及入表 | 全部合格项、既有表和附件字段、原唯一键；`ua_workflows.afizzy_attachment` 为超限附件生成可复用压缩副本 | 核验实际附件 token、名称、精确字节数及上传件和原件的来源关系；原件留在本地和精选 ZIP |
| 正式日报 | `ua_workflows.afizzy_daily_report`、既有Feishu/WeCom配置；原`report-receipt`、`wecom-report-receipt`及send-intent | minimal-v4、两端各一次、未知提交不重放；已完成只核验 |
| 日任务结束 | 保存待手动复刻清单 | 不自动触发复刻、不暂停/重启/接管独立监听 |

所有相对路径均以新代码目录为workdir，兼容链接解析到同一持久目录。不要在旧`ai-`执行每日代码或读取旧环境；历史索引中的旧绝对素材路径仍只读有效，不能因此删除旧路径入口。

## 迁移验收

先备份原任务和原业务正文，核对采集读取器、配置、去重/模板、语言/入表及日报依赖；仅改执行位置、环境绑定和早期采集示例的已确认三预设参数。原业务正文其余内容逐字保留，当前config/skill和最新覆盖规则继续优先，旧scope不重算。

只读验收包括新环境CLI help、路径解析、旧/新日期目录同一位置、向量包身份、前日模板和审核资料可读、原日scope/入表/两端日报回执哈希不变，以及调度ID/时间/状态/关联聊天不变。真实网页登录、全日下载、视觉审核与入表/发消息只能在已授权日执行中实际验收；入口检查不冒称新一日执行成功。

迁移日任务不重启独立复刻监听，不将其他开发分支的未发布改动带入生产。

所有日任务Python命令通过代码目录下的`scripts/afizzy-python`执行：它固定cwd，使用该checkout的独立.venv，推导并导出UA_STATE_ROOT，拒绝与现有UA_STATE_ROOT不一致的调用。迁移不依赖关联聊天仍保留的旧工作目录。
