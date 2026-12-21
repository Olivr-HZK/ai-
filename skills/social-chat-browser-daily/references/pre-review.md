# 先去重，再按产品一次联合审核

## 2026-12-21 男性角色不再要求恋爱剧情

新批按冻结的 `male-display-meme-v4` 和 `character-style-v3` 执行，适用于各竞品。常规素材确认无真人角色、男性为主体且有实质展示，即通过内容审核。权谋、校园竞争、冒险、战斗等可保留。女频诉求 `female_oriented_appeal` 仍如实记录，`no` 或 `uncertain` 均不影响入选。不能因缺少恋爱互动而将男性展示记为不足。

真人角色、女性主体、无主体及只有头像或短暂出镜的素材仍排除。主体、真人或男性展示存疑先补看，仍不清楚则待核。已确认的无真人色情meme例外、使用风险标注、封面与模板去重不变。旧批按原 scope 续跑，旧调度摘要不覆盖新批规则。

## 2026-12-07 色情meme保留与风格标签

新批封面去重后另有 `meme_cover_review_queue`，详见 [色情meme复核凭证](content-review.md#2026-12-07-色情meme保留与风格标签)。用 `--meme-cover-review` 补交原件 SHA256 绑定结果，恢复确认或待核条目。一并保留原封面决策。

## 2026-12-03 新素材内容筛选（优先于旧内容规则）

2026-12-03 最新规则将内容风险用于标注。原本满足该批主体、真人排除、尺寸、重投、语言及模板等规则的素材继续入选，使用风险高、中、低与风险待核均不影响入选。

实际检查视频六帧或全部原图，结合画面文字与口播。裸露、带性意味的束缚支配、儿童/低龄角色（如小哈利和小马尔福）和性化暗示分别用 `nudity`、`bdsm`、`minor_related`、`sexualized_content` 的 `present/absent/uncertain` 记录。剧情调性使用 `warm_wholesome=yes/no/uncertain`。前四项任一明确存在为高。其余有不符温暖清水或待核为中。其余为低。普通项圈和服饰需结合情境。年龄依据不足用 `uncertain`。逐条记录实际证据 `content_safety_evidence`、版本 `usage-risk-label-v2` 及全部原件 SHA256 `safety_source_sha256s`。风险检查不更改原内容 `decision`。

视频还要核验 `dynamic_watermark=present/absent/uncertain`。叠加水印在正片中漂移、跳位、反复闪现或改变透明度等，确认后直接标高。记录水印内容、时间点和实际变化。先比对视频分布帧，证据不足时补帧或播放相关原段。固定水印、字幕、普通界面元素、片尾品牌卡或整体切镜不据此标高。无法核清记 `uncertain`，按其他证据标高或中。静态图片标 `absent`，说明静态图不适用。

新批在 scope 固定此规则，已入表的历史结果按原回执读取。新入表先验证选集与原件，输出的 `usage_risk_fields` 是逐条计算的飞书字段计划：

```sh
scripts/afizzy-python -m ua_workflows.social_chat_content_policy --run-dir "RUN" --output "RUN/content-safety-before-ingestion.json"
```

写入前使用 `resolve_usage_risk_field(schema)` 核对主表「使用风险」为单选且选项恰为高、中、低。写每条原素材时以 `usage_risk_fields(scope["content_safety_policy"], item)` 生成单选值，并入同一记录的 `fields` 和写入意图。独立读回以原选集重新计算并校验该列。常规与限大小附件上传均传 `review=item["review"]`，完整选集预检核对全部原件哈希；单个附件和缓存 token 校验绑定原文件。没有把握时填写待核依据，计算结果为中；审核缺失先补证据。

**2026-11-20当前模板规则优先**：新批固定`previous-day-delivered-cross-platform-v4`。保留11月16日已确认的前日参考范围：仅前一天独立核验已入表的原素材及已核验补入项；读取`load_delivered_history(前日目录, current=row, scope=scope)`，依原回执及附件证据核验。已核实同产品双端合并比较前日模板，日内调用`representatives(records, scope=scope)`仅留同模板最高估值；不再先按os拆组或把系统拼入template_key。保留实际app/app_id/os，交付行的app_name/platform同样支持。已核验本产品前日零入表可建新基线；读取失败、坏哈希、已入表原件缺失或身份冲突仍待核。旧scope版本及旧交付保持原样；历史全部已确认模板库策略仅供其原scope使用。


**2026-11-03后续新批前置规则**：先按新scope.orientation_filter核验原素材显示宽高，排除宽>高的横屏，再构建下述当日非横屏规范索引并执行重投/向量去重。正方形保留；未知尺寸pending。排除证据与完整原始账独立保存在excluded-landscape.json，不覆盖旧批或原报告，不从代理图猜原视频方向。历史向量覆盖仍按原scope保留，不为新方向规则重算历史库。

新scope固定`processing_policy.version=dedupe-first-joint-review-v3`、`ranking.mode=all`。四道筛选：①横屏原素材及插件报告的明确重投标签；②日内CLIP0.9向量；③目标日前7自然日跨日向量；④按产品一次六帧主体/风格/模板联合审核。第四道结束后保留每个合格同模板组的最高估值代表，全部合格项排序、打包、入表，不截前100/前10%。旧v1及历史scope保留原规则与哈希，25号旧86条不自动重算。

## 实际入口与输入

`prepare`仍仅接收ZIP，不能把收件算作去重、审核或入表。核对原报告/重投/媒体映射后，标准化为JSON列表（或`{"records":[...]}`）。每项字段：唯一`id`、`day`目标素材日期、`kind`视频/图片、实际`app`完整名称、`os`iOS/Android、`app_id`已知才填、数值`value`展示估值、`sources`原文件path/sha256列表、`proxy`代理图path/sha256。路径为实际本地绝对路径。原索引保留所有已下载项及原文件映射；新scope另固定`media_orientation_policy=non-landscape-original-media-v1`，先从实际原文件取显示尺寸，横屏剔除、未知暂缓，只有剩余项需要封面向量。不预先按旧`decision=exclude/review`删除候选。

视频代理为原站封面，缺封面时用3%真实帧；图片代理为第一张原图（多图限制须披露，实际审核仍看全部）。原有`frames`六项与`manifest/manifest_sha256`可携带供复用。第一道先剔除明确重投及横屏；宽>高为横屏，方形保留，计入视频旋转/SAR、图片EXIF。多图逐张检查、任一横屏整条剔除，原图不齐或尺寸未知暂缓；结果和源SHA256保存在`media_orientation_filter`逐项账。旧scope未固定此规则时不自动迁移。`relaunch=confirmed/true/重投`或插件结构化`relaunch.value=true`不会进入去重。未见重投标签仍为未知，不填假false。历史只取前7自然日的本地非重投媒体，不限已入表或审核通过；无数据日期单列，不假装覆盖完整7天。

向量缓存目录每张图为`<proxy_sha256>.json`：`image_sha256`、非空`model_fingerprint`和512维数值`vector`；全部须同一已核实本机CLIP ViT-B/32模型。复用须核对同图SHA及模型身份，缺失先用本机模型计算；不采用来源未知的裸向量，不调用OpenRouter。入口不联网计算、不获取媒体，不调用旧VE爬虫。

```bash
.venv/bin/python scripts/run_social_chat_browser_daily.py pre-review \
  --run-dir /本批目录 \
  --media-index /已核对的标准化素材与历史清单.json \
  --embedding-cache /同模型的本机向量缓存目录
```

目标日从本批scope读取；显式`--date`必须与scope相同。要求已接收原ZIP，`--apply`不适用。输出`pre-review/plan.json`：第一道尺寸剔除/暂缓账、两轮逐项去重账、缺失历史日/身份、按已核实同产品双端合并分组的`review_queue`，状态仅`JOINT_REVIEW_PENDING`。拒绝缺目标App身份、缺估值/向量、混模型缓存或变更图像；不把这些项当零或独立新素材。

## 便携历史向量包

只迁移CLIP去重历史时，使用`social-chat-clip-vectors/v1`包：512维little-endian float32向量、代理图SHA索引、日期/App/系统/广告ID/估值和模型元数据。包内不带媒体、历史图片或机器绝对路径，也不自动合并旧VE/Arrow2库；模型指纹不同则拒绝混用。原ZIP另行保留作人工复核来源。

```bash
.venv/bin/python -m ua_workflows.social_chat_clip_vectors pack \
  --index /标准化素材索引.json --cache /向量缓存目录 \
  --date YYYY-MM-DD --output-dir data/social_chat_clip_vectors
```

缓存上一级须有生成时的model-provenance.json，向量逐个验证模型和图片哈希；包包含目标日及前7天有记录的项，文件名标明实际日期范围。新素材本机生成同模型向量后，pre-review额外传`--history-vector-pack /历史包.zip`；历史记录只读向量和身份索引，不要求历史图片/视频。它只导入目标日前7天，包中其他日期自动不参与；记录ID与本地索引冲突时拒绝身份不一致，不能静默覆盖。

读取包会校验CRC、每项SHA256、向量维度/有限值/大小及模型身份。缺日和身份不明仍按原规则列出；包不认证内容/模板/风格审核，也不替代新素材原文件与六帧证据。可执行`python -m ua_workflows.social_chat_clip_vectors inspect /历史包.zip`只读查看清单。

## 一套证据、一次人工检查

新批额外在scope固定`previous_day_template_dedupe`：第四道联合审核还须对照目标日前一天已核实同产品双端完整已确认模板库，确认重复剔除当天项、存疑不纳入；缺前一天证据记pending，详见[前一天模板去重](content-review.md#前一天模板去重)。前7天向量比对仍只对封面，向量包不携带完整模板审核证据，不能替代前一天六帧/原图及模板记录。pre-review输出JOINT_REVIEW_PENDING不认证此步骤。

只对review_queue核验视频完整解码（源SHA匹配的既有解码回执可复用），再准备完整六帧；按产品并列查看，同一次填写`joint_review.content/template/style`及实际证据与画面理由。已有六帧先核对原媒体SHA、manifest哈希、六个采样位置与帧哈希，匹配才复用；入口输出`reuse_verified_six_frames`。没有则`extract_one_six_frame_set`，按现有frames脚本生成一套；同参数3%代理可纳入同套并补其余五帧。静态图输出`view_all_original_images`，逐原图一次审核三项。计划不认证人工查看完成，不自动填content/template/style或继承旧准入结论。

去重与旧封面逻辑同用连通聚类：A像B、B像C可能连成一组，非直接命中要保留证据，不能称确定整条视频重复。跨日命中在7天内才剔除，17号不在25号的窗口内。历史App不明会列出具体ID及缺失覆盖，目标App不明直接阻止排队。

内容或模板不确定可针对性补帧/播放，不为“一次”省略核验；仍存疑不纳入。只有内容通过项写正式风格。确认同模板的合格组只留最高估值，若没有合格项不恢复前序去重项补数。保持原素材、逐阶段理由和最终可追溯排名；第四道后所有合格项全部打包、上传并逐条读回，不截数量；旧scope仍按原规则。
