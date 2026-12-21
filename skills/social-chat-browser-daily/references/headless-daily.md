# Afizzy 03:00 执行手册

## 2026-12-21 男性角色不再要求恋爱剧情

新批按冻结的 `male-display-meme-v4` 和 `character-style-v3` 执行，适用于各竞品。常规素材确认无真人角色、男性为主体且有实质展示，即通过内容审核。权谋、校园竞争、冒险、战斗等可保留。女频诉求 `female_oriented_appeal` 仍如实记录，`no` 或 `uncertain` 均不影响入选。不能因缺少恋爱互动而将男性展示记为不足。

真人角色、女性主体、无主体及只有头像或短暂出镜的素材仍排除。主体、真人或男性展示存疑先补看，仍不清楚则待核。已确认的无真人色情meme例外、使用风险标注、封面与模板去重不变。旧批按原 scope 续跑，旧调度摘要不覆盖新批规则。

## 2026-12-15 推荐分与推荐理由

新批把配置中的 `recommendation_policy` 冻结到 scope。旧 scope 未启用时沿用原流程，不改历史选集或回执。推荐只给已入选素材排序参考，保留原估值排名、附件名和全部入选项，不触发复刻。

使用 `ua_workflows.afizzy_recommender` 的平衡融合版。仅使用目标日前广大大每日最新的历史反馈，复刻需求类型含「替换logo」或「替换语言」为正样本。逻辑回归占 45%，梯度提升占 55%，前 50 名按同产品已出现次数降权。按日期、系统、广告 ID 匹配本地代理图，复用 embedding-cache 的 512 维 CLIP 向量。匹配或覆盖不足时沿用基础分。

1. 原素材入表前用 `resolve_recommendation_fields(schema, scope["recommendation_policy"]["field_ids"])` 核验推荐分（数字）、推荐理由（文本）的 ID、名称、类型。缺失或不符时停止，禁止自动建列。
2. 生成完整业务字段列表 desired，含目标日期、唯一键、平台、来源和审核字段。可在评分副本附加 source_attachment_sizes。对整批调用 `plan_recommendations(client, route, schema, scope, desired)`，按唯一键将返回的两列合入对应记录，保存完整计划后再分批写入。中断续接使用原计划，禁止把辅助字段写入主表。
3. 新建独立 Feishu 会话，读回本批原记录并调用 `verify_recommendations(rows, plan)`。分差须小于 1e-6，理由逐字相同，原业务列和附件仍须按原流程核验。全部通过才登记已交付。

## 2026-12-07 色情meme保留与风格标签

新批实际 scope 优先于早期调度摘要中的 v2 文案。按 [色情meme保留规则](content-review.md#2026-12-07-色情meme保留与风格标签) 完成封面候选复核，再用 `validate_review`、`validate_style` 校验。入表预检的 `meme_style_fields` 写入既有多选字段 `fld8kXWgtX`，与原附件同次写入并独立读回。

## 2026-12-03 新素材内容筛选（优先于旧内容规则）

2026-12-03 最新规则将内容风险用于标注。原本满足该批主体、真人排除、尺寸、重投、语言及模板等规则的素材继续入选，使用风险高、中、低与风险待核均不影响入选。

实际检查视频六帧或全部原图，结合画面文字与口播。裸露、带性意味的束缚支配、儿童/低龄角色（如小哈利和小马尔福）和性化暗示分别用 `nudity`、`bdsm`、`minor_related`、`sexualized_content` 的 `present/absent/uncertain` 记录。剧情调性使用 `warm_wholesome=yes/no/uncertain`。前四项任一明确存在为高。其余有不符温暖清水或待核为中。其余为低。普通项圈和服饰需结合情境。年龄依据不足用 `uncertain`。逐条记录实际证据 `content_safety_evidence`、版本 `usage-risk-label-v2` 及全部原件 SHA256 `safety_source_sha256s`。风险检查不更改原内容 `decision`。

视频还要核验 `dynamic_watermark=present/absent/uncertain`。叠加水印在正片中漂移、跳位、反复闪现或改变透明度等，确认后直接标高。记录水印内容、时间点和实际变化。先比对视频分布帧，证据不足时补帧或播放相关原段。固定水印、字幕、普通界面元素、片尾品牌卡或整体切镜不据此标高。无法核清记 `uncertain`，按其他证据标高或中。静态图片标 `absent`，说明静态图不适用。

新批在 scope 固定此规则，已入表的历史结果按原回执读取。新入表先验证选集与原件，输出的 `usage_risk_fields` 是逐条计算的飞书字段计划：

```sh
scripts/afizzy-python -m ua_workflows.social_chat_content_policy --run-dir "RUN" --output "RUN/content-safety-before-ingestion.json"
```

写入前使用 `resolve_usage_risk_field(schema)` 核对主表「使用风险」为单选且选项恰为高、中、低。写每条原素材时以 `usage_risk_fields(scope["content_safety_policy"], item)` 生成单选值，并入同一记录的 `fields` 和写入意图。独立读回以原选集重新计算并校验该列。常规与限大小附件上传均传 `review=item["review"]`，完整选集预检核对全部原件哈希；单个附件和缓存 token 校验绑定原文件。没有把握时填写待核依据，计算结果为中；审核缺失先补证据。

`automation-3` 在 `replica-listener` 项目每天新开执行会话。执行日 R 取北京时间原定 03:00 所属日，素材日 D 固定为 R 的前一天。管理会话里的 `5-30` 每天在 04:00、05:00、06:00 检查同一批次。迟到、跨日或接管沿用原日期、scope 和断点。日期存疑先核对，不补跑历史。

## 1. 环境与恢复

工作目录为 `/Users/ggbond/oliver/replica-listener`，持久数据根为 `/Users/ggbond/oliver/afizzy-state`。所有 Python 命令用 `scripts/afizzy-python`。启动器固定代码目录和独立环境，并校验 `UA_STATE_ROOT`。先确认 `PROJECT_ROOT`、`STATE_ROOT`、`DATA_DIR` 和 `project_env_path()` 均指向本部署。凭据从持久数据根的 `.env` 读取，不输出凭据、签名 URL 或企微 webhook。流程配置见 [social_chat_browser_daily.json](../../../config/social_chat_browser_daily.json)。

先读 `data/afizzy_daily/D/` 的 scope、阶段断点、写入意图和回执，并核对主任务的实际执行回合。有活跃执行者就不另起。回合已结束而交付不齐按中断处理，即使仍有持锁或语言辅助进程。接续前确认旧执行者无法再写，再取得同一日批独占锁。锁、PID 或文件更新时间单独都不能证明进度。已核验的步骤只核对，不重做。翻页、上传、建记录或发送结果不明时，只核对原意图、标识、远端状态与回执，不重放。已齐备三项交付凭证的批次安静退出。

新批记录真实 `execution_origin=scheduled`、`collection_origin=guangdada-direct`、触发日期、目标日及配置哈希。冻结 scope，绑定原包和采集摘要哈希。旧批继续使用原 scope、预设、目录和请求标识。每阶段落盘已核验项、证据、缺口和下一步。恢复时查对应断点，避免加载整段聊天或整日原始账。

### 当天执行会话与兜底

- 日账 `runtime/execution-thread.json` 登记 R、D、原定触发时间、调度 ID、会话 ID、host ID、项目和启动来源。会话 ID 用本轮 `CODEX_THREAD_ID` 或可验证的原生会话元数据。以 `runtime/dispatch.lock` 串行核对和原子写入绑定、启动意图及续接意图。执行会话先取得同一 `runtime/task-owner.lock` 的独占执行权，核对绑定，再做业务。发现其他会话已绑定或有未核清的启动意图，先对账。有已绑定会话就沿原会话继续。
- 兜底只在管理会话核对。用 `read_thread` 或 `wait_threads` 核实原生回合，结合日账判断。确认已中断、旧执行者不能再写且无未知外部提交后，持 `dispatch.lock` 写入续接意图，绑定当日会话、已结束回合 ID 和核验断点。释放协调锁后用 `send_message_to_thread` 派发一次，只交接日期、日账路径和断点。各时段先核对既有意图。同一结束回合或未知派发结果只读对账。执行会话收到后重新取得日批独占锁，核对自己的会话 ID 和原 scope。
- 如未登记会话，先核对原生派发记录和同日候选会话。找到原会话则核实后绑定。只有取得 03:00 确未派发的证据、没有同日会话、没有活跃执行者且无待核意图，才在 `dispatch.lock` 下原子保存启动意图和唯一启动标识。用 `create_thread` 在本机 `replica-listener` 项目派发一次，传入原 R、D、日账、启动标识及手册入口。取得 ID 后登记。兜底新会话可用匹配的启动标识核实并自登记。若原调度晚到，其他回合只核对已有意图或绑定。派发无明确结果时核对既有意图和原生记录，状态未明就报告阻塞。

## 2. 采集与验收

把 shell 变量 `D` 设为已核实的素材日 `YYYY-MM-DD`。新批使用五个预设，每组重新设置并读回 D 的起止日期，按最新创意采到日期截止或末页。全采不传小样、`--only` 或页数上限。

```sh
caffeinate -i -s scripts/afizzy-python -m ua_workflows.guangdada_direct run \
  --date "${D:?请设置已核实的素材日}" --presets game tool tool2 tool3 tool4 \
  --state-dir data/afizzy_daily/collector-state --output data/afizzy_daily/raw \
  --credentials-env /Users/ggbond/oliver/afizzy-state/.env
```

新批断点在 `collector-state/runs/D_game_tool_tool2_tool3_tool4`，输出在 `raw/D_game_tool_tool2_tool3_tool4`，均相对日数据目录。中断后用原参数 `resume`。网页已采完就复用原清单，缺媒体按 [采集器手册](../../../docs/guangdada-direct.md) 的下载恢复入口处理。沿独立无头读取器和原址下载预算。正常登录最多一次，遇验证码或账号冲突就留证、停在断点并报告。

核对五组范围、页码连续性、日期、素材身份和所属预设。按广告 ID 与系统跨预设去重。核验原件大小、SHA-256、ZIP CRC 和解码，复用同源已核验证据。分别记录 `collection_complete`、`all_media_downloaded`、`full_day_complete`。仅媒体取得缺口可用已取得项继续，采集范围或关键身份、估值、日期、哈希无法核实时如实报缺口。Playable 仅静态存档。

## 3. 筛选与联合审核

1. 根据原包和采集摘要建立规范索引与未审核 scope。定时批次按真实采集来源登记，手动 ZIP 的 `prepare` 入口不适用。
2. 按原文件显示尺寸先排横屏，保留方形和竖屏。视频考虑旋转和像素宽高比，图片考虑 EXIF。多图逐张去横图，有剩余才继续。尺寸不明留待核，排除与待核绑定原件哈希。再剔明确重投，重投未知按未知记账。
3. 将已核实同产品的 iOS 与 Android 合并做 CLIP 0.9 日内及前七自然日封面去重。冻结产品映射，保留原 App ID 与系统，不猜测别名。历史使用同一模型指纹，缺日留账。输入、缓存和审核队列见 [预筛规则](pre-review.md)。
4. 实际查看视频六个分布帧或全部原图。按本批 scope 核验主体、男性展示和真人证据，v4 的女频诉求仅记录，按本文顶部新批规则保留并打标色情meme，同时记录风格、模板和原件证据。存疑补看，仍不明确则待核。
5. 新批固定 `previous-day-delivered-cross-platform-v4`。用 `load_delivered_history(前日目录, current=row, scope=scope)` 取 D−1 已独立核验入表的同产品原素材，包含 `delivered-supplements.json` 的已核验补入项。跨端按实际画面结构、动作和核心对白比对。缺证据只将受影响项待核，只有独立确认本产品前日零入表才能建立新基线。剔除与前日同模板的当天项，日内用 `representatives(records, scope=scope)` 每组留最高展示估值代表。判例与原件补证见 [内容与模板审核](content-review.md)。
6. 全部合格代表按估值降序交付。主语言优先取主要画面文字，辅以 OCR 和完整音轨。无主文案时取有效口播，品牌、界面小字和背景歌不决定语言。逐项留证，校验精选 ZIP 并保存次日所需封面向量。

## 4. 原素材入表

向现有 Base `Adz4bj9ECaCCJrsgkj7coheYn3c` 的表 `tblwhAqPfQoBXK3Q` 写入素材。先按字段 ID 核对 schema，附件 `fldRHIjFcO`、原链接 `fldM60UZFW`、主语言 `fldcaMX7YL`。持共享表锁，按既有唯一键和命名串行上传与建记录。

本阶段统一调用 `ua_workflows.afizzy_attachment.upload_for_ingestion` 上传选集附件，传入已核验的 `source_sha256`、原 `name`、记录 `unique_key`、该附件既有或新建的 `receipt_path`、批内 `ingestion/attachment-variants` 作为 `variants_dir`，以及原素材尺寸核验证据 `original_media`。该入口在发请求前自动检查大小，超过 20,000,000 字节先生成并核验 `_压缩` 副本，再使用实际附件提交一次并保存回执。回执记录原件与上传件的两个哈希和大小，以及 HTTP 状态、飞书请求 ID 和 Log ID（响应提供时）。原件、精选 ZIP 和审核证据继续保留。续接用同一 `receipt_path` 核对并复用已有 token；结果不明只对账，不能用新副本绕过旧意图。

用独立新进程完整读回本批记录，核对唯一键、业务字段，并用 `verify_ingestion_attachment(receipt, remote_attachment, original_path)` 核对实际附件 token、名称、精确大小和上传件哈希，同时核对原件哈希与冻结选集一致。将验证结果和哈希绑定到 `sync-receipt.json`。已有 `sync-latest.json` 时同时核对其指针、哈希和独立核验数量。前日模板继续使用经入表核验绑定的本地原件。

## 5. 双端日报与完成判定

独立入表核验通过后，用原日目录准备并发送。同批已有发送意图或回执时先核对，复用已冻结的 payload。

```sh
scripts/afizzy-python -m ua_workflows.afizzy_daily_report prepare --run-dir "data/afizzy_daily/${D:?请设置已核实的素材日}"
scripts/afizzy-python -m ua_workflows.afizzy_daily_report send --run-dir "data/afizzy_daily/${D:?请设置已核实的素材日}"
```

广告之神通过 `afizzy_completion_report` 配置向飞书「afizzy素材讨论」发送正式日报，企业微信走既有渠道。两端各发一次，采用 `minimal-v4` 样式和当日名称及地区快照，显示 D 的总上新、实际入表、逐竞品双端合并明细及素材表入口。上新只计五组范围内首次发现日为 D 的广告，含下载缺失及 Playable，日期外截止卡不计。失败、剔除和待核明细留在日账。只发送正式日报，无启动消息、测试消息或 @全体。

目标日从 2026-11-23 起，日报按飞书「竞品List维护」的「竞品名称」归并名称。匹配使用该表的别名、已有名称映射及实际名称栏中显示的商店 ID。首次准备日报时保存当日名称映射，两端从同一份日报数据展示名称和计数。

同一素材日必须同时具备以下凭证才记交付完成：

- 入表独立核验通过。
- 飞书 `report-receipt.json` 有有效 `message_id` 且核验通过。遇 `99991672` 权限限制时可按既有规则核验发送响应，记 `verified_by_send_response`，说明独立消息读回受限。
- 企微 `wecom-report-receipt.json` 为 `accepted_by_webhook`，HTTP 200 且 `errcode=0`。

两端独立续办。成功端只查回执，未知发送只做对账。凭证缺项如实记未完成或部分完成。阶段进展在本会话简报，结束时报告目标日、实际入表数、缺口、日报回执、精选 ZIP 和证据路径。复刻仅留待手动触发清单。
