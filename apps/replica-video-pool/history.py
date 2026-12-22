"""Read-only view of the main table's local Replica receipts."""
from datetime import datetime
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
import json
import re

RECORD = re.compile(r"rec[A-Za-z0-9]+")
EXECUTION = re.compile(r"[A-Za-z0-9_-]+")
HASH = re.compile(r"[a-f0-9]{64}")
ACTIONS = {"替换logo": "logo", "替换语言": "translation"}
PRODUCTS = {"afizzy", "afmuse"}
LANGUAGE_NAMES = dict(zip(
    ("en", "ja", "de", "fr", "ko", "es", "pt", "it", "tr", "ru", "id", "ar", "zh"),
    ("英语", "日语", "德语", "法语", "韩语", "西班牙语", "葡萄牙语", "意大利语", "土耳其语", "俄语", "印尼语", "阿拉伯语", "中文"),
))
SUFFIXES = {".mp4", ".webm"}
STAGES = {
    "queued": "已排队", "source_ready": "待上传", "uploaded": "已上传", "analysis_ready": "分析完成",
    "logo_submitting": "提交中", "logo_accepted": "制作中", "logo_ready": "已生成",
    "downloaded": "待回填", "feishu_uploaded": "待回填", "verified": "已完成",
    "source_failed": "原件异常", "failed": "失败待核对", "needs_review": "待核对",
}


@lru_cache(maxsize=4)
def scope_index(root, stamp):
    scope = json.loads((root / "scope.json").read_bytes())
    if scope.get("workflow") != "main_table_replica":
        raise ValueError("Unexpected Replica scope")
    return {item["record_id"]: item for item in scope["items"]}


def state_receipts(root, record_id):
    scope = root / "scope.json"
    item = scope_index(root, scope.stat().st_mtime_ns).get(record_id)
    if item:
        execution = item.get("execution_id", "")
        if not EXECUTION.fullmatch(execution):
            raise ValueError("Invalid execution identifier")
        path = (root / "translation-followups" / execution / f"{record_id}.json" if item.get("existing_logo")
                else root / "items" / f"{record_id}.json")
        try:
            yield item, json.loads(path.read_bytes()), path.stat().st_mtime
        except FileNotFoundError:
            yield item, {"record_id": record_id, "stage": "queued"}, float(item.get("requested_at") or 0)
    for path in sorted((root / "translation-followups" / "history").glob(record_id + "-*.json")):
        data = json.loads(path.read_bytes())
        yield data["item"], data["state"], path.stat().st_mtime


def identify_result(root, receipt):
    if not receipt.get("full_decode_passed") or not HASH.fullmatch(receipt.get("sha256") or ""):
        return None
    result_root = (root / "results").resolve()
    path = Path(receipt["path"]).resolve()
    if not result_root.is_relative_to(root) or not path.is_relative_to(result_root) or path.suffix.lower() not in SUFFIXES:
        return None
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return None
    if size != receipt.get("size"):
        return None
    return {"_path": path, "_size": size, "_sha": receipt["sha256"]}


def read_history(root, row):
    rid = row.get("_record_id", "")
    if not RECORD.fullmatch(rid):
        return []
    try:
        attempts = list(state_receipts(root, rid))
    except (OSError, ValueError, KeyError, TypeError):
        raise ValueError("Unable to verify local Replica history") from None
    result = []
    for plan, state, stamp in attempts:
        if plan.get("record_id") != rid or state.get("record_id") != rid or plan.get("action") not in ACTIONS:
            continue
        action = ACTIONS[plan["action"]]
        product = (plan.get("product") or plan.get("brand") or "afizzy").lower()
        execution = plan.get("execution_id", "")
        if product not in PRODUCTS or not EXECUTION.fullmatch(execution):
            continue
        source = plan.get("source") or {}
        if source.get("file_token") != row["_file_token"] or state.get("source_sha256", row["_sha"]) != row["_sha"]:
            continue
        stage = state.get("stage") or "queued"
        status = "待核对回执" if stage.endswith("_unknown") or stage.endswith("_intent") else STAGES.get(stage, "待核对")
        languages = [LANGUAGE_NAMES.get(code, code) for code in plan.get("languages", [])]
        media = []
        if stage == "verified":
            outputs = state.get("outputs") if action == "translation" else ([state["output"]] if state.get("output") else [])
            for idx, output in enumerate(outputs or []):
                try:
                    file = identify_result(root, output)
                except (ValueError, OSError, TypeError, KeyError):
                    file = None
                if file:
                    media.append({**file, "id": f"{execution}/{idx}", "name": Path(output["name"]).name,
                                  "language": LANGUAGE_NAMES.get(output.get("language"), "")})
        job = state.get("job_id") or ""
        result.append({"id": execution, "product": product, "action": action, "languages": languages,
                       "status": status, "completed": stage == "verified",
                       "logo_used": True,
                       "at": datetime.fromtimestamp(stamp).astimezone().isoformat(timespec="seconds") if stamp else "",
                       "job": job if EXECUTION.fullmatch(job) else "", "media": media})
    return sorted(result, key=lambda history: history["at"], reverse=True)


@lru_cache(maxsize=128)
def verify_result(path, size, updated, expected):
    digest = sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest() == expected
