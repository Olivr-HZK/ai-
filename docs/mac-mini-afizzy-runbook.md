# Mac mini：Afizzy采集、筛选、复刻写回

用户于2026-11-03确认：后续在Mac mini执行**独立无头爬取 → 筛选 → 合格原素材入表核验 → 等待用户手动触发复刻 → 结果回填**。本机只开发、检查与部署文档/脚本，不在本机继续处理11月2日筛选。本次部署不启动业务任务或定时。

## 在Mac mini开始

部署工作目录：`/Users/ggbond/oliver/afizzy-workflow-20261103`。它是原项目Git仓库的独立工作目录，保留`/Users/ggbond/oliver/ai-`的未提交改动；凭据和Python环境沿现有项目配置使用，不放进Git或交付包。

```sh
cd /Users/ggbond/oliver/afizzy-workflow-20261103
./scripts/afizzy-daily doctor
./scripts/afizzy-daily task --date 2026-11-02
```

`doctor`只检查解释器、配置是否存在及模块可用性，不认证账号、不打开浏览器；缺少CLIP等依赖须按项目要求在Mac mini准备后再筛选。`task`只输出给本机Agent的完整执行指令，没有自动生成审核结论或业务写入。

可以直接在Mac mini的项目对话中说：

> 按docs/mac-mini-afizzy-runbook.md处理2026-11-02。已有原始包先复用，先完成筛选，再将合格项入表核验，整理待复刻清单后停止，等待我另行启动复刻。外链补不到就留原因，不反复补。

## 1. 独立采集

已有指定日原包/断点时，先检查并复用。11月2日已取得原包，无需重新采集：

- 私有断点：`~/.local/share/gdd-direct/runs/2026-11-02_both/`
- 原包与MD：`~/Downloads/广大大独立采集/2026-11-02_both/game/`及`tool/`
- 工具组以断点`archive`指向的最新`_retry1.zip`为准，不同时导入旧包和重试包。
- 本批602文件、2重复、4未取回；4项为两张原图CDN404、一个无原视频、一个YouTube地址截断。完整采集不等于全部媒体成功。

新目标日才执行（替换日期）：

```sh
./scripts/afizzy-daily crawl --date 2026-11-02
# 暂停后明确恢复原任务
./scripts/afizzy-daily resume-crawl --date 2026-11-02
# 结束网页采集，只下载已保存地址
./scripts/afizzy-daily download-collected --date 2026-11-02
```

采集器使用已验证的`~/oliver/guangdada-direct-0.2.1/.venv/bin/python`，也可用`--crawler-python`或`AFIZZY_CRAWLER_PYTHON`显式指定。代码从当前项目载入；不加载浏览器扩展。游戏选「afizzy竞品游戏」，工具选「afizzy竞品」；每组应用预设后均重新设置开始/结束为指定日，再选最新创意。先持久保存地址，再关闭浏览器三路下载CDN。账号挤下线或验证时停止网页读取，保留断点；不抢登录或绕过验证。

外链首次解析失败留账，不要求全部补齐；CDN失败、缺原地址和外链失败分开记录。不用封面或App图标冒充原视频。`all_media_downloaded=false`不得改称全部成功。

## 2. 收件和筛选

```sh
# 默认从两组采集断点选择最新、日期匹配且哈希正确的ZIP
./scripts/afizzy-daily prepare --date 2026-11-02
# 也可显式交接一份或多份原包，重复传--source-zip
./scripts/afizzy-daily prepare --date 2026-11-02 --source-zip "/absolute/original.zip"
./scripts/afizzy-daily status --date 2026-11-02
```

`prepare`只接收包，状态`PACKAGE_RECEIVED`不表示审核通过。逐卡读取原下载报告及元数据，保留原页/位置/广告ID，核对媒体SHA256；不按导出时间认素材日期，不按App名猜App ID。

遵循`skills/social-chat-browser-daily/SKILL.md`及其`plugin-handoff.md`、`pre-review.md`、`content-review.md`：

1. 明确重投先剔除，未见标签保持未知；只审核已取得的视频和全部原图，Playable不执行、不进入当前筛选/复刻。
2. 全部非重投项先做同App/系统CLIP0.9日内去重，每簇留最高估值者，再比对目标日前7个自然日；历史缺日、缺身份或模型证据留账。
3. 根据原报告生成标准化`media-index.json`，含实际日期、App/系统、估值、原文件/代理图路径及SHA256，向量绑定同一已核验本机CLIP模型。路径须为Mac mini实际路径，不能照抄另一台机器的绝对路径。

```sh
./scripts/afizzy-daily pre-review --date 2026-11-02 \
  --media-index /absolute/media-index.json \
  --embedding-cache /absolute/verified-clip-cache
# 如有便携历史向量包，可加--history-vector-pack /absolute/history.zip
```

4. 对固定剩余队列按产品一次实际查看3%/15%/30%/50%/70%/90%六帧或全部原图，同时完成内容、风格、模板判断；已有源/参数/哈希相符的证据复用。男性有意义展示、女频恋爱/伴侣陪伴相关、无真人主持式推广口播才可通过；存疑不纳入。
5. 对照目标日前一天同App/系统完整已确认模板记录。11月2日参考11月1日；确认重复剔除当天项，即使当天估值更高也不替换历史。历史试算不能当完整生产审核，缺证据记pending；不拿封面CLIP替代模板检查。
6. 合格同模板组留最高估值者，全部合格项排序，不截前100/前10%。最终每项依据主要画面文案及完整音轨识别，只标一个主语言；背景歌和零星外语不决定标签。逐项保留审核、证据与未纳入原因。

脚本没有`run-all`、`auto-approve`或跳过审核直接写表的入口。`JOINT_REVIEW_PENDING`仍需Agent实际看证据；不得用下载、向量计算或旧结论冒充本批审核。

## 3. 合格原素材入表并核验

审核与语言证据完成后，再沿项目既有入表代码生成本批计划并写配置指定飞书表。统一用`social_chat_media_names.media_filename`命名`日期-最终排名-广告主.原格式`，上传复用`social_chat_mixed_delivery.upload_selected`，缓存绑定名称及源SHA256。

按当前schema核对字段ID，不建旧分列：

- 原竞品附件：`fldRHIjFcO`，视频/图片/已有明确允许范围的Playable共用；当前批次筛选仍仅视频和图片。
- 主列链接：`fldM60UZFW`，写真实广大大详情URL；实际App ID未知留空。
- 文案语言：`fldcaMX7YL`，每项只写一个经证据支持的主语言。
- 复刻附件：`fld6ygGkqD`，在后续结果核验后回填。

幂等键包含目标日、源包摘要及实际广告身份。原附件真实上传，逐字段、附件token、名称和精确大小读回，保护其他批次/历史/手动记录。收件、原素材入表、复刻写回分别留回执。未完成筛选不能先把602文件全量写入。

## 4. 用户手动触发后复刻并回填

2026-11-03最新触发规则：采集、筛选和原素材入表核验照旧；入表后保存待复刻清单并停止，记awaiting_manual_trigger。视频和图片复刻都由用户明确指定批次、日期或需求记录后手动启动；历史scope里的自动复刻启用标记不能作为新启动授权。启动后按已确认范围自动排队、处理、核验及回填，不为每条重复询问。

视频沿`docs/replica-studio-cli.md`和`ua_workflows.social_chat_replica`当前接口，不用旧网页按钮；现有动作智能Logo，翻译按明确语言需求单独选择，不默认加人物图、换人或完整Pipeline业务动作。只处理本批独立核验入表的视频记录，不仅按日期选整表：

```python
# 在Mac mini由Agent从本批真实入表回执读取ID，不能手填其他日期/来源记录。
from pathlib import Path
from ua_workflows.social_chat_replica import prepare
prepare(Path("data/replica-afizzy-2026-11-02"), "2026-11-02",
        record_ids=verified_video_record_ids,
        expected_count=len(verified_video_record_ids))
```

```sh
# scope已核对且本批已授权后才启动付费处理；本次部署不执行这些命令
.venv/bin/python -m ua_workflows.social_chat_replica run --run-dir data/replica-afizzy-2026-11-02
.venv/bin/python -m ua_workflows.social_chat_replica status --run-dir data/replica-afizzy-2026-11-02
.venv/bin/python -m ua_workflows.social_chat_replica verify --run-dir data/replica-afizzy-2026-11-02
```

设备授权使用Mac mini自己的正常CLI登录，令牌不从其他机器复制。恢复沿原scope/任务ID/回执，未知付费请求只读核对、不重放。调度按当前CLI和已固定策略，不自行改服务端默认模型/并发。实际下载、精确大小/哈希及完整解码核验后，才将结果写同一记录的复刻附件。

图片按`skills/social-chat-browser-daily/references/image-replication.md`，由Mac mini的Agent用内置image_gen及认可品牌图做Afizzy品牌替换，保持原人物/画风/非品牌文案及原尺寸；原素材已核验入表且用户明确启动该批图片需求后，才生成并写回指定记录。安全拦截、结果未知及已有成功结果遵守该流程的跳过/恢复规则，不用视频CLI替代图片生成。

## 5. 完成与恢复

报告实际采集、缺址/失败、重投、日内/跨日去重、审核、入选、原素材入表和复刻写回数量及证据。保存当天全部确认模板和跨日剔除关联供次日使用。部分复刻异常不回滚原素材；已有文件、表记录、任务和结果从断点复用，不重复付费。

本机11月2日仅完成收件、明确重投分类、代理图及CLIP缓存，尚未做本批视觉/模板/语言审核、入表或复刻；这些准备结果不代表筛选完成。本次只推送和部署脚本/文档，不迁移本机运行数据、不运行Mac mini业务、不发群、不新增定时。执行入口和上述阶段约束以本页与用户当前指令为准，历史手动插件/旧爬虫说明只作备用。
