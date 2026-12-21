# Afizzy 03:00 日流程入口与依赖

## 2026-12-21 男性角色不再要求恋爱剧情

新批按冻结的 `male-display-meme-v4` 和 `character-style-v3` 执行，适用于各竞品。常规素材确认无真人角色、男性为主体且有实质展示，即通过内容审核。权谋、校园竞争、冒险、战斗等可保留。女频诉求 `female_oriented_appeal` 仍如实记录，`no` 或 `uncertain` 均不影响入选。不能因缺少恋爱互动而将男性展示记为不足。

真人角色、女性主体、无主体及只有头像或短暂出镜的素材仍排除。主体、真人或男性展示存疑先补看，仍不清楚则待核。已确认的无真人色情meme例外、使用风险标注、封面与模板去重不变。旧批按原 scope 续跑，旧调度摘要不覆盖新批规则。

## 2026-12-15 推荐分与推荐理由

新批把配置中的 `recommendation_policy` 冻结到 scope。旧 scope 未启用时沿用原流程，不改历史选集或回执。推荐只给已入选素材排序参考，保留原估值排名、附件名和全部入选项，不触发复刻。

使用 `ua_workflows.afizzy_recommender` 的平衡融合版。仅使用目标日前广大大每日最新的历史反馈，复刻需求类型含「替换logo」或「替换语言」为正样本。逻辑回归占 45%，梯度提升占 55%，前 50 名按同产品已出现次数降权。按日期、系统、广告 ID 匹配本地代理图，复用 embedding-cache 的 512 维 CLIP 向量。匹配或覆盖不足时沿用基础分。

1. 原素材入表前用 `resolve_recommendation_fields(schema, scope["recommendation_policy"]["field_ids"])` 核验推荐分（数字）、推荐理由（文本）的 ID、名称、类型。缺失或不符时停止，禁止自动建列。
2. 生成完整业务字段列表 desired，含目标日期、唯一键、平台、来源和审核字段。可在评分副本附加 source_attachment_sizes。对整批调用 `plan_recommendations(client, route, schema, scope, desired)`，按唯一键将返回的两列合入对应记录，保存完整计划后再分批写入。中断续接使用原计划，禁止把辅助字段写入主表。
3. 新建独立 Feishu 会话，读回本批原记录并调用 `verify_recommendations(rows, plan)`。分差须小于 1e-6，理由逐字相同，原业务列和附件仍须按原流程核验。全部通过才登记已交付。

v3 和 v4 均保留原格式复核。调度摘要若还引用 v2，优先执行 [色情meme保留与风格标签](../skills/social-chat-browser-daily/references/headless-daily.md#2026-12-07-色情meme保留与风格标签)。对封面去重候选完成色情meme复核及恢复，再按证据联合审核。确认同类素材按格式例外保留并仅打「色情meme」，写入原素材记录并独立读回。

2026-12-03 起，新批按项目 Skill 的无头日流程生成「使用风险」高、中、低单选值，写入原素材记录并独立读回。视频检测到动态水印时直接标高。风险检查只负责标注，原有入选规则继续执行。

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
| 正式日报 | `ua_workflows.afizzy_daily_report` 由广告之神发送到飞书「afizzy素材讨论」，企业微信走既有渠道 | minimal-v4、两端各一次，续跑核对原发送意图与回执 |
| 日任务结束 | 保存待手动复刻清单 | 不自动触发复刻、不暂停/重启/接管独立监听 |

所有相对路径均以新代码目录为workdir，兼容链接解析到同一持久目录。不要在旧`ai-`执行每日代码或读取旧环境；历史索引中的旧绝对素材路径仍只读有效，不能因此删除旧路径入口。

## 迁移验收

先备份原任务和原业务正文，核对采集读取器、配置、去重/模板、语言/入表及日报依赖；仅改执行位置、环境绑定和早期采集示例的已确认三预设参数。原业务正文其余内容逐字保留，当前config/skill和最新覆盖规则继续优先，旧scope不重算。

只读验收包括新环境CLI help、路径解析、旧/新日期目录同一位置、向量包身份、前日模板和审核资料可读、原日scope/入表/两端日报回执哈希不变，以及调度ID/时间/状态/关联聊天不变。真实网页登录、全日下载、视觉审核与入表/发消息只能在已授权日执行中实际验收；入口检查不冒称新一日执行成功。

迁移日任务不重启独立复刻监听，不将其他开发分支的未发布改动带入生产。

所有日任务Python命令通过代码目录下的`scripts/afizzy-python`执行：它固定cwd，使用该checkout的独立.venv，推导并导出UA_STATE_ROOT，拒绝与现有UA_STATE_ROOT不一致的调用。迁移不依赖关联聊天仍保留的旧工作目录。
