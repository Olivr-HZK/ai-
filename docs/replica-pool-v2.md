# 换人需求池 V2 本地验收与联调

指定换人已接入现有需求池调度和工作进程。测试表已实测只选 C3、复用已有成片和同一行回填。更完整的 V2 编排与媒体处理仍按各自的验收范围推进。上游原人物图和保留未选角色的结果见[能力报告](replica-pool-v2-capability-report.md)。

## 本地验收

在隔离工作目录运行固定离线 CI。

```bash
.venv/bin/python scripts/ci_offline.py
```

重点用例在 `tests/test_replica_pool_v2_flow.py`、`tests/test_replica_pool_v2.py`、`tests/test_replica_audio.py` 和 `tests/test_replica_pool_scheduler.py`。

| 场景 | 应核对的结果 |
| --- | --- |
| 分析后等待确认 | 写入冻结快照和完整人物清单读回，释放记录锁、来源锁及来源保留。分析后的 C1、C2、C3 可分别确认。 |
| 三人只换 C2 | 编排只写 C2 的参考图。C1、C3 在生成前保持各自冻结身份，提交一次完整视频。 |
| 结果未返回或进程重启 | 使用原 Job 与原票据查询，已经提交的动作从回执恢复。丢失上传、人物清单、参考图、生成或写表响应时，重复运行只尝试读回。 |
| 角色或授权变动 | 变更后的审批、角色身份与片段范围通过重新核对才允许后续写入。生成意图锁定一版确认，受理后更换确认需要新建需求或独立分析版本。 |
| 多片段与片尾 | 全部片段按已核验时间窗排列，只拼接一次片尾。配乐混音限定于剧情片段，片尾保留自带音轨。完整解码及时长校验通过后才交付。 |
| 同源保护 | V2 未完成或回执不明时保留来源。V1 调度在取得同一来源锁后读取该保留，其他来源仍可领取。 |

测试中的原生图片、角色保持、写表和生成读回使用模拟适配器。音视频拼接和校验使用实际合成媒体及 FFmpeg。上述结果用于验收本地实现和恢复行为。

## 飞书测试环境

测试主表沿用原需求池的「人物列表与特征」，展示角色、性别和中文外貌特征。同一行的「要替换的人物」固定提供 C1 到 C10，留空表示全部换人。只换部分角色时，勾选分析清单中实际出现的角色，按清单顺序在「人物参考图」上传，每人一张。两种选择共用「替换人物」入口。换脸 136 当前选中 C3，并仅保留 C3 参考图。 [测试表需求列表](https://scnmrtumk0zm.feishu.cn/base/Adz4bj9ECaCCJrsgkj7coheYn3c?table=tblu5PVgCDkc4htE&view=vewBQwRBO3)

### 人物组的用户验收

打开换脸 136，按「人物列表与特征」核对三个角色。选择 C1、C3 时，上传顺序是 C1 在前、C3 在后。分析状态为「已分析」。新编排核对当前分析后，明确选齐全部与留空效果相同。两种全部换人路径均已通过隔离编排。

136 的验收行已带入本次选中的 C3 参考图。需求列表展示文字人物清单和原有的参考图上传列。

| 上传位置 | 角色 | 性别 | 中文外貌特征 |
| --- | --- | --- | --- |
| 第 1 张 | C1 年轻女性 | 女 | 长卷棕发、五官秀气、笑容温和 |
| 第 2 张 | C2 圣诞老人 | 男 | 浓密白胡须、细框眼镜、红色天鹅绒圣诞装 |
| 第 3 张 | C3 男主（胡桃夹子） | 男 | 深棕色卷发、下颌轮廓分明、目光温柔 |

历史 `cast_members` 数组的顺序为 C1、C3、C2。表内按角色 ID 的数字顺序展示，与现有执行器的附件顺序绑定规则一致。已用 136 的真实分析快照及三个占位输入验证第 1、2、3 张分别绑定 C1、C2、C3。测试「需求列表」只显示需求行，前轮子记录验收资料已从当前视图过滤。

监听的「人物列表与特征」支持可选的中文回填。通过授权验收后设置 `REPLICA_CAST_TEXT_ZH=1`，把 Replica 的角色名称和外貌文字交给项目的文本模型翻译。执行器本地固定角色编号、性别和参考图顺序。已发布版本在继续执行时沿用，翻译失败时使用 Replica 的原描述。开关目前关闭。

## 实站验收

1. **先验收全部换人。** 取得隔离生成的授权和预算后，沿用 136 的去配乐、保留口播版，确认三位角色绑定、完整片段、口播与片尾，以及同一测试行的附件读回。混音按下方配乐处理流程验收。
2. **指定换人测试表已验收。** 换脸 136 只选 C3，监听按任务、角色、原视频与参考图 SHA-256 及原生成票据确认可以复用。40 秒带原配乐成片已回填同一行，复刻状态已完成。回下载附件的字节数和 SHA-256 与原成片相同。测试新增 Replica 生成请求 0 次。真实多人子集仍待验收。[换脸 136 测试记录](https://scnmrtumk0zm.feishu.cn/base/Adz4bj9ECaCCJrsgkj7coheYn3c?table=tblu5PVgCDkc4htE&view=vewBQwRBO3&record=reczz28gaPjVu8VF)

测试监听使用独立运行目录，`--test-record` 绑定测试表中的一条记录。`--reuse-selective-evidence` 启用已完成成品复用，凭据与飞书输入或平台票据不匹配时停止交付。正式监听使用 `REPLICA_POOL_SELECTIVE_SWAP=1` 启用指定角色，并使用同账号的已登录工作台会话。正式监听尚待部署验收。

通过隔离验收后再评估生产配置与灰度。V2 接入生产调度仍需测试表中的确认字段、真实适配器以及统一 worker 上限的现场核验。

## 配乐处理

Mini 启用音频环境后，换人监听在新视频上传前自动检查音轨。用户无需填写音频相关字段。没有检出持续伴奏时沿用原件。检出后处理副本，通过对白校验再用 Replica 后端分析和换人。角色映射如有变化，回同一行等用户确认。已有上传意图、任务或成品按原回执续跑，保持上传输入一致。

对使用去配乐副本的任务，监听在核验生成票据后自动补回原配乐，再拼接原片尾。分离后的背景轨残留对白时，先确认成片口播与上传口播一致，再从原音轨扣除上传对白避免叠音。对不齐时保留已生成的视频并暂停交付。跨同源多条需求可复用同一准备缓存。

正常运行无须 Codex。若人声轨有歌词、前后对白对不上，或者原背景轨残留对白，建议把时间范围写进执行说明。人工可以试听这些区间，必要时让 Codex 帮忙对照识别文本和时间轴、提取试听片段、准备可验收的修订音轨。音轨选择、人工确认和生成授权由需求负责人决定。平台笼统的音频拒绝按原流程记录，待核对后由授权人决定下一次提交。

### 后端联调入口

在 Apple Silicon 的独立音频环境使用 Python 3.14、FFmpeg、FFprobe、Demucs 4.0.1、Torch/Torchaudio 2.11.0、MLX 0.32.5 及 MLX Whisper 0.4.3。HTDemucs 和 Whisper 的本地权重以代码内 SHA-256 校验。运行只读取本地素材、缓存和模型文件。分离依赖独立安装，换人监听继续使用现有环境。[Demucs 官方仓库](https://github.com/facebookresearch/demucs) · [MLX Whisper 官方说明](https://github.com/ml-explore/mlx-examples/tree/main/whisper)

```bash
python scripts/replica_pool_audio.py prepare --auto \
  --source "$source_video" --cache-dir "$cache" \
  --demucs-checkpoint "$demucs_checkpoint" --whisper-model "$whisper_dir"

python scripts/replica_pool_audio.py mix \
  --audio-cache-entry "$entry" --audio-manifest-sha256 "$audio_manifest_sha256" \
  --video "$generated_video" --video-sha256 "$generated_video_sha256" \
  --story-end "$story_end_seconds" --gain 0.25 \
  --rights-decision verified_replacement_bgm --replacement-bgm "$approved_track" \
  --output "$mixed_video"
```

- 监听通过 `REPLICA_POOL_AUDIO_PYTHON`（独立 Python）、`REPLICA_POOL_AUDIO_WHISPER`（模型目录）、`REPLICA_POOL_AUDIO_DEMUCS`（固定权重路径）启用自动预检。现有上传回执优先。每个运行目录同一时间只启动一个音频处理进程，分离缓存按原视频及处理策略复用。
- 准备成功返回 `ready`。模式 `original` 使用字节一致的原片。模式 `dialogue_only` 上传缓存内的 `swap_input.mp4`。模型按伴奏分轨估算持续背景能量，再以自动识别的原口播语言核对分离前后对白。需要复核时写回原因与时间范围，暂停上传。复核后的对白轨放到运行目录的 `audio-reviewed/<原视频SHA256>.wav`，把原行改成「继续执行」后走同一校验。
- 监听用已确认的原片剧情切点混音。手工补音命令也支持同时间轴的已拼接成片，音频摘要和 SHA-256 取自当前行的冻结回执。命令用 `verified_original_bgm` 时省略 `--replacement-bgm`。其独立配乐路径使用已确认的伴奏文件。
- 当前已完成本地准备、自动上传路由和混音验收。Mini 正式启用前需测实际分离耗时、校验原行回执和音频复核说明，并补验不同语言及音乐音量的样本。
