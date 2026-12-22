"""Local, read-only short-video feed from independently verified daily deliveries."""

from functools import lru_cache
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
import argparse
import json
import re
import shutil
import subprocess
import tempfile
import threading
from history import read_history, verify_result

ROOT = Path(__file__).resolve().parent
STATIC = {"": ("index.html", "text/html; charset=utf-8"),
          "style.css": ("style.css", "text/css; charset=utf-8"),
          "app.js": ("app.js", "text/javascript; charset=utf-8")}
DAY = re.compile(r"20[0-9]{2}-[0-9]{2}-[0-9]{2}")
ITEM = re.compile(r"R[0-9]+")
HASH = re.compile(r"[a-f0-9]{64}")
MEDIA_TYPES = {".mp4": "video/mp4", ".webm": "video/webm"}
REMOTE = "https://scnmrtumk0zm.feishu.cn/base/Adz4bj9ECaCCJrsgkj7coheYn3c"
PRODUCTS = [{"id": "afizzy", "name": "Afizzy"}, {"id": "afmuse", "name": "Afmuse"}]


def contained(root, path):
    candidate = Path(path).resolve()
    if not candidate.is_relative_to(root):
        raise ValueError("File outside configured archive")
    return candidate


def field_text(value):
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "".join(v.get("text", "") for v in value if isinstance(v, dict))
    return ""


def tags(value):
    if isinstance(value, str):
        return [value] if value else []
    return [item for item in value if isinstance(item, str) and item] if isinstance(value, list) else []


@lru_cache(maxsize=96)
def read_verified_day(root, date, selection_stamp, receipt_stamp):
    folder = contained(root, root / date)
    raw = (folder / "selection.json").read_bytes()
    selection = json.loads(raw)
    receipt = json.loads((folder / "sync-receipt.json").read_bytes())
    selected_sha = sha256(raw).hexdigest()
    if (receipt["status"] != "complete" or receipt["target_date"] != date
            or receipt["selection_sha256"] != selected_sha or selection["target_date"] != date):
        return ()
    proof_path = contained(folder, folder / receipt["validation_path"])
    proof_raw = proof_path.read_bytes()
    if sha256(proof_raw).hexdigest() != receipt["validation_sha256"]:
        return ()
    proof = json.loads(proof_raw)
    if (proof["status"] != "passed" or proof["selection_sha256"] != selected_sha
            or proof["problems"] or proof["target_date"] != date):
        return ()
    verified = {row["id"]: row for row in proof["files"]}
    readback = proof_path.with_name("independent-readback.json")
    feishu_fields = {}
    if readback.is_file():
        snapshot = readback.read_bytes()
        if sha256(snapshot).hexdigest() == proof.get("readback_sha256"):
            feishu_fields = {row["record_id"]: row["fields"] for row in json.loads(snapshot)["items"]}
    items = []
    for index, entry in enumerate(selection["items"], 1):
        if entry.get("kind") not in ("视频", "video") or not ITEM.fullmatch(entry.get("id", "")):
            continue
        row = verified.get(entry["id"])
        if (not row or not HASH.fullmatch(entry.get("sha256") or "") or row.get("ad_id") != entry.get("ad_id")
                or row.get("local_source_sha256") != entry.get("sha256")):
            continue
        try:
            path = contained(root, entry["path"])
            if path.suffix.lower() not in MEDIA_TYPES or path.stat().st_size != entry["size"]:
                continue
        except (OSError, ValueError):
            continue
        record = row.get("record_id", "")
        fields = feishu_fields.get(record, {})
        link = (REMOTE + "?" + urlencode({"table": "tblwhAqPfQoBXK3Q", "record": record})
                if re.fullmatch(r"rec[A-Za-z0-9]+", record) else "")
        key = f'{date}/{entry["id"]}'
        items.append({"id": key, "date": date, "name": entry.get("app_name") or "未命名素材",
                      "rank": entry.get("global_rank") or index, "platform": entry.get("platform", ""),
                      "advertiser": field_text(fields.get("广告主")) or field_text(entry.get("app_name")),
                      "languages": tags(fields.get("文案语言")) or tags(entry.get("language_tags")),
                      "styles": tags(fields.get("风格标签")) or tags(entry.get("style_tags")),
                      "estimate": entry.get("impressions_estimate", ""), "record": link,
                      "video": f"/video/{key}", "poster": f"/poster/{key}", "_path": path,
                      "_size": entry["size"], "_sha": entry["sha256"], "_record_id": record,
                      "_file_token": row.get("file_token")})
    return tuple(sorted(items, key=lambda row: row["rank"]))


def day_items(root, date):
    if not DAY.fullmatch(date):
        return ()
    try:
        folder = contained(root, root / date)
        return read_verified_day(root, date, (folder / "selection.json").stat().st_mtime_ns,
                                 (folder / "sync-receipt.json").stat().st_mtime_ns)
    except (OSError, ValueError, TypeError, KeyError):
        return ()


def range_for(value, size):
    if not value:
        return 0, size - 1
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", value)
    if not match or not any(match.groups()):
        raise ValueError("Invalid range")
    first, last = match.groups()
    if not first:
        if int(last) == 0:
            raise ValueError("Unsatisfiable range")
        return max(0, size - int(last)), size - 1
    start, end = int(first), min(int(last), size - 1) if last else size - 1
    if start > end:
        raise ValueError("Unsatisfiable range")
    return start, end


class PreviewServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port, archive, cache, worker):
        self.archive, self.cache = archive, cache
        self.worker = worker
        self.poster_slots = threading.BoundedSemaphore(2)
        super().__init__(("127.0.0.1", port), Handler)

    def poster(self, row):
        destination = self.cache / (row["_sha"] + ".jpg")
        if destination.is_file():
            return destination
        with self.poster_slots:
            if destination.is_file():
                return destination
            with tempfile.TemporaryDirectory(dir=self.cache) as folder:
                tmp = Path(folder) / "frame.jpg"
                command = ["ffmpeg", "-v", "error", "-ss", "1", "-i", str(row["_path"]),
                           "-frames:v", "1", "-vf", "scale=450:-2", "-q:v", "3", str(tmp)]
                subprocess.run(command, check=True, timeout=15, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
                tmp.replace(destination)
        return destination


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.handle_read()

    def do_HEAD(self):
        self.handle_read(head=True)

    def row(self, date, ident):
        return next((r for r in day_items(self.server.archive, date) if r["id"] == f"{date}/{ident}"), None)

    def send_json(self, value, head, status=200):
        self.send_bytes(json.dumps(value, ensure_ascii=False).encode(), "application/json; charset=utf-8", head, status=status)

    def valid_host(self):
        port = self.server.server_port
        return self.headers.get("Host") in {f"127.0.0.1:{port}", f"localhost:{port}"}

    def handle_read(self, head=False):
        if not self.valid_host():
            self.send_error(403)
            return
        url = urlsplit(self.path)
        path = url.path
        if path == "/" or path[1:] in STATIC and path.startswith("/"):
            filename, mime = STATIC[path[1:]]
            self.send_bytes((ROOT / "public" / filename).read_bytes(), mime, head)
            return
        if path == "/api/me":
            self.send_json({"preview": True, "authenticated": False, "can_submit": False}, head)
            return
        if path == "/api/feed":
            values = parse_qs(url.query)
            dates = [p.name for p in sorted(self.server.archive.iterdir(), reverse=True)
                     if DAY.fullmatch(p.name) and day_items(self.server.archive, p.name)]
            day = values.get("date", [dates[0] if dates else ""])[0]
            try:
                offset = max(0, int(values.get("offset", ["0"])[0]))
            except ValueError:
                self.send_error(400)
                return
            rows = day_items(self.server.archive, day)
            facets = {
                "advertisers": sorted({r["advertiser"] for r in rows if r["advertiser"]}, key=str.casefold),
                "languages": sorted({language for r in rows for language in r["languages"]}),
                "styles": sorted({style for r in rows for style in r["styles"]}),
            }
            advertiser = values.get("advertiser", [""])[0].strip().casefold()
            language = values.get("language", [""])[0]
            style = values.get("style", [""])[0]
            rows = [r for r in rows if (not advertiser or advertiser in r["advertiser"].casefold())
                    and (not language or language in r["languages"]) and (not style or style in r["styles"])]
            public = [{k: v for k, v in row.items() if not k.startswith("_")} for row in rows[offset:offset + 12]]
            self.send_json({"dates": dates, "date": day, "total": len(rows), "items": public,
                            "products": PRODUCTS, "facets": facets}, head)
            return
        history_match = re.fullmatch(r"/api/history/(20[0-9]{2}-[0-9]{2}-[0-9]{2})/(R[0-9]+)", path)
        result_match = re.fullmatch(r"/result/(20[0-9]{2}-[0-9]{2}-[0-9]{2})/(R[0-9]+)/([A-Za-z0-9_-]+)/([0-9]+)", path)
        if history_match or result_match:
            date, ident = (history_match or result_match).groups()[:2]
            row = self.row(date, ident)
            if not row:
                self.send_error(404)
                return
            try:
                entries = read_history(self.server.worker, row)
            except (ValueError, OSError, TypeError):
                self.send_error(503)
                return
            if history_match:
                result = [{**entry, "media": [{"name": v["name"], "language": v["language"],
                                               "video": f"/result/{date}/{ident}/{v['id']}"}
                                              for v in entry["media"]]} for entry in entries]
                self.send_json({"entries": result}, head)
                return
            key = "/".join(result_match.groups()[2:])
            file = next((v for entry in entries for v in entry["media"] if v["id"] == key), None)
            if not file:
                self.send_error(404)
                return
            try:
                if not verify_result(file["_path"], file["_size"], file["_path"].stat().st_mtime_ns, file["_sha"]):
                    self.send_error(404)
                    return
                self.video(file, head)
            except OSError:
                self.send_error(404)
            return
        match = re.fullmatch(r"/(video|poster)/(20[0-9]{2}-[0-9]{2}-[0-9]{2})/(R[0-9]+)", path)
        if not match:
            self.send_error(404)
            return
        kind, date, ident = match.groups()
        row = self.row(date, ident)
        if not row:
            self.send_error(404)
            return
        try:
            if kind == "poster":
                self.send_bytes(self.server.poster(row).read_bytes(), "image/jpeg", head, cache=True)
            else:
                self.video(row, head)
        except (OSError, subprocess.SubprocessError):
            self.send_error(404)

    def send_bytes(self, content, mime, head, *, cache=False, status=200):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' blob:; "
                         "media-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("Cache-Control", "private, max-age=3600" if cache else "no-store")
        self.end_headers()
        if not head:
            try:
                self.wfile.write(content)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def video(self, row, head):
        with row["_path"].open("rb") as stream:
            size = stream.seek(0, 2)
            if size != row["_size"]:
                self.send_error(404)
                return
            header = self.headers.get("Range")
            try:
                start, end = range_for(header, size)
            except ValueError:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            length = end - start + 1
            self.send_response(206 if header else 200)
            self.send_header("Content-Type", MEDIA_TYPES[row["_path"].suffix.lower()])
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(length))
            if header:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            if head:
                return
            stream.seek(start)
            try:
                while length and (block := stream.read(min(length, 128 * 1024))):
                    self.wfile.write(block)
                    length -= len(block)
            except (BrokenPipeError, ConnectionResetError):
                pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8786)
    parser.add_argument("--archive", type=Path, default=Path.home() / "oliver/afizzy-state/data/afizzy_daily")
    parser.add_argument("--cache", type=Path, default=ROOT.parents[1] / "data/replica_video_preview")
    parser.add_argument("--worker", type=Path, default=Path.home() / "oliver/afizzy-state/data/replica-main-table-worker")
    args = parser.parse_args()
    if not args.archive.is_dir() or not shutil.which("ffmpeg"):
        parser.error("需要可读的日采集归档和 ffmpeg")
    args.cache.mkdir(parents=True, exist_ok=True, mode=0o700)
    with PreviewServer(args.port, args.archive.resolve(), args.cache.resolve(), args.worker.resolve()) as server:
        print(f"http://127.0.0.1:{server.server_port}/", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
