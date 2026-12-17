# Replica Studio 多选接入

独立 HTTP CLI 已另行提供，见 [CLI 使用说明](../../docs/replica-studio-cli.md)。入口为 `./scripts/replica-studio`；它不依赖本目录的浏览器客户端。

本目录是 ua 素材项目内的客户端封装，供后续采集流程接入。尚未加载进真实 Chrome 页面，尚未启用 2026-10-29 的 173 条任务，也尚未接入飞书写回触发器。

业务范围固定为：上传原视频并自动分析 → 等待分析完成 → 一键智能 AI 换 Logo → 等待结果 → 多选保存换 Logo 视频。禁止生成人物图、视频换脸、`/api/batch/all` 完整一键生成和额外拼接。允许的请求路径在客户端中有白名单。

## 多选行为

- 多文件创建：逐文件请求 `POST /api/jobs`，最多 5 路上传；每个文件独立持久化上传标识，默认创建 1 个人物组、自动分析。返回值逐项保留 `recordId → ids`。
- 多任务换 Logo：先核对各任务分析完成，再逐个调用 `POST /api/jobs/{id}/actions/logo_replace`，`logo_mode=smart`。读取工作区现有默认值，不改服务器并发、不创建人物图或换脸任务。
- 多任务查询：最多 5 路只读请求。分析按 `step_states.analysis=done` 判断；Logo 按明确的 `logo_replace_view` 完成结果判断。不能仅依据通用 `status=completed`；智能换 Logo 后分析可能被标为待重新生成。
- 多选下载：一次 `POST /api/jobs/download/files`，传全部选中 `ids`、`languages=[source]`、`step=logo`，随后逐文件流式保存，核对精确字节和 SHA256。已有文件不覆盖；不完整的新文件不记交付。
- `pipeline.mjs` 将原始飞书记录 ID、任务 ID、项目 ID及产物文件对应起来。它返回真实完成数和不完整数；文件落盘不等于飞书已回填。

## 会话和断点

客户端必须运行在 `https://replica-studio.upupup.today` 的浏览器上下文。沿用浏览器会话 Cookie，不提取或导出 Cookie。CSRF 仅驻留内存并通过同源请求发送，不写入断点文件。

调用方必须提供持久化 journal 和 `saveMapping`。`DirectoryJournal` 可用已选择的专用目录保存断点；Web Locks 串行保护多个标签页或多个客户端。先保存操作意图，再提交请求。

上传结果未知时保留原标识，只查 `/api/source-uploads/{request_id}`。404 不视作从未上传。生成请求超时、5xx或结果保存失败时保留待核对状态，停止后续提交，不自动重复付费请求。已有人物组结果默认跳过，不发 `force_new`。更改参数不能绕过旧操作断点。

## 调用入口

`ReplicaBatchClient.createMany(items)`、`smartLogoMany(ids)`、`waitMany(ids, {stage})` 和 `saveLogoResults(ids, directory)` 可独立调用；`runReplicaBatch` 按上述顺序组合多选流程。

`items` 每项包含 `recordId`（原始飞书记录 ID）与浏览器 `File`；可附 `sha256` 和 `bytes`，上传前实际核对。完整流程强制要求 `saveMapping` 持久化写入完成后才继续下一阶段。浏览器目录授权由调用方通过正常文件夹选择器取得。

```javascript
const client = new ReplicaBatchClient({journal: new DirectoryJournal(journalDirectory)});
const result = await runReplicaBatch(client, selectedItems, resultDirectory, {
  saveMapping: persistRecordTaskMapping,
  polling: {intervalMs: 3500}
});
```

构建浏览器单文件：`node apps/replica-studio-client/build.mjs`，生成 `dist/replica-batch.js`。加载只导出 `ReplicaStudioBatch`，不会自动提交任务。项目入口仍须显式提供选中文件、飞书记录 ID、目录和持久化回调；不能把此构建称作已部署或已运行。

## 验证范围

依据 2026-10-30 实际下载的网站公开 `app.js` 与 `upload.js`：`runSourceUploadBatch` 使用最多 5 路上传，`batchAction` 对 Logo 逐项发请求，`saveSelectedToFolder` 发送一个多 ID 文件计划。源码证据位于 `data/replica-studio-api-capture-20261030/`。

执行 `node --test apps/replica-studio-client/client.test.mjs`。测试用确定性 HTTP、文件和存储适配器覆盖真实封装模块，不是多选实站或付费生成验收。本次没有在用户账号中启动新任务、上传媒体或写飞书。
