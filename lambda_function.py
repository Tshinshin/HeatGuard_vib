# lambda_function.py
import os, json, re, csv, io
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Iterator, Optional, Tuple

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# ========== Google Drive libs (optional) ==========
try:
    from google.oauth2 import service_account
    from googleapiclient.discovery import build
    from googleapiclient.http import MediaIoBaseUpload
    HAS_GDRIVE_LIBS = True
except Exception:
    HAS_GDRIVE_LIBS = False
# ==================================================

# ==============================
# ★ ここを“ハードコード”して運用切替 ★
# ==============================
REGION              = "ap-northeast-1"

# 入力元（Firehose が書き出した S3）GDRIVE_PARENT_FOLDER_ID
INPUT_BUCKET        = "oessmart"
INPUT_PREFIX_BASE   = "vibration"  # vibration/date=YYYYMMDD/ 配下を見る

# 出力先（集計CSVを置く S3）
OUTPUT_BUCKET       = "oessmart"
OUTPUT_PREFIX       = "analytics"  # analytics/date=YYYYMMDD/devicename=XXX/....

# X/Y/Z に使うソース："rms" または "inst"
XYZ_SOURCE          = "rms"

# 日付モード：
#   "YESTERDAY" … 前日(JST)を集計（確定処理向け） ← 推奨
#   "TODAY"     … 今日(JST)の途中を随時集計（上書き用途）
#   "FIXED"     … 固定日付で集計（検証/バックフィル）
DATE_MODE           = "YESTERDAY"   # "YESTERDAY" | "TODAY" | "FIXED"
FIXED_DATE          = "20250916"    # DATE_MODE="FIXED" の時のみ使用

# デバイス名フィルタ（空なら全デバイス）
FILTER_DEVNAMES: List[str] = []     # 例: ["VIB-2P-01","VIB-2P-02"]

# 出力ファイル名：
#   True  … 時刻入りで履歴を残す（例: 20250827-0010_VIB-2P-01.csv）
#   False … 日付のみで上書き（例: 20250827_VIB-2P-01.csv）
APPEND_TIME_IN_FILENAME = False
# ==============================

_S3 = boto3.client("s3", config=Config(region_name=REGION))
_KEY_HOUR_UTC = re.compile(r"/(\d{4})/(\d{2})/(\d{2})/(\d{2})/")  # /YYYY/MM/DD/HH/

# ========== 共通ユーティリティ ==========
def _today_jst() -> datetime:
    return datetime.now(timezone(timedelta(hours=9)))

def _yyyymmdd(dt: datetime) -> str:
    return dt.strftime("%Y%m%d")

def _decide_date_jst() -> str:
    if DATE_MODE == "YESTERDAY":
        return _yyyymmdd(_today_jst() - timedelta(days=1))
    elif DATE_MODE == "TODAY":
        return _yyyymmdd(_today_jst())
    elif DATE_MODE == "FIXED":
        return FIXED_DATE
    return _yyyymmdd(_today_jst() - timedelta(days=1))

def _utc_from_key_hour(key: str) -> Optional[datetime]:
    m = _KEY_HOUR_UTC.search(key)
    if not m:
        return None
    y, M, d, h = map(int, m.groups())
    return datetime(y, M, d, h, 0, 0, tzinfo=timezone.utc)

def _safe_name(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", (name or "UNKNOWN"))
# ======================================


# ========== S3 I/O ==========
def _list_s3_objects(bucket: str, prefix: str) -> List[Dict[str, Any]]:
    keys = []
    token = None
    while True:
        kw = dict(Bucket=bucket, Prefix=prefix, MaxKeys=1000)
        if token:
            kw["ContinuationToken"] = token
        resp = _S3.list_objects_v2(**kw)
        for obj in resp.get("Contents", []):
            k = obj["Key"]
            if "/_errors/" in k:
                continue
            if k.endswith("/"):
                continue
            if obj.get("Size", 0) == 0:
                continue
            keys.append(obj)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return keys

def _iter_lines(bucket: str, key: str) -> Iterator[str]:
    body = _S3.get_object(Bucket=bucket, Key=key)["Body"]
    for line in body.iter_lines():
        if not line:
            continue
        yield line.decode("utf-8", errors="replace").strip()
# ==========================


# ========== 1 行パース ==========
def _parse_one(line: str, key: str) -> Optional[Dict[str, Any]]:
    rec = json.loads(line)

    dev_id    = rec.get("id")
    dev_name  = rec.get("devicename")   # Core2 から送られている
    dev_type  = rec.get("type")

    # type が無い場合は topic の末尾を type とみなす
    if not dev_type and isinstance(rec.get("topic"), str):
        parts = rec["topic"].split("/")
        if len(parts) >= 3:
            dev_type = parts[-1]

    # x,y,z（優先: XYZ_SOURCE → rms → inst）
    xyz_obj = rec.get(XYZ_SOURCE) or rec.get("rms") or rec.get("inst") or {}
    x, y, z = xyz_obj.get("x"), xyz_obj.get("y"), xyz_obj.get("z")

    # UTC の決定（ts_iso → ts_ms → S3キーの /YYYY/MM/DD/HH/）
    dt_utc = None
    iso = rec.get("ts_iso")
    if isinstance(iso, str):
        try:
            dt_utc = datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(timezone.utc)
        except Exception:
            dt_utc = None
    if dt_utc is None and rec.get("ts_ms") is not None:
        try:
            dt_utc = datetime.fromtimestamp(int(rec["ts_ms"]) / 1000.0, tz=timezone.utc)
        except Exception:
            dt_utc = None
    if dt_utc is None:
        dt_utc = _utc_from_key_hour(key)
    if dt_utc is None:
        return None

    # JST（naive 文字列）
    jst = timezone(timedelta(hours=9))
    ts_str = dt_utc.astimezone(jst).strftime("%Y-%m-%d %H:%M:%S")

    # devicename フォールバック
    if not dev_name:
        if isinstance(dev_id, str) and len(dev_id) >= 4:
            dev_name = f"VIB-{dev_id[-4:]}"
        else:
            dev_name = "VIB-UNKNOWN"

    return {
        "devicename": dev_name,
        "ts": ts_str,   # JST naive
        "x": x, "y": y, "z": z,
        "type": dev_type,
        # "s3_key": key,  # 軽量CSVにしたいので出力列には含めない
    }
# ==============================


# ========== CSV 生成（軽量：6列） ==========
def _write_csv(rows: List[Dict[str, Any]]) -> bytes:
    # 列は: devicename, ts, x, y, z, type
    header = ["devicename", "ts", "x", "y", "z", "type"]
    rows_sorted = sorted(rows, key=lambda r: (r.get("devicename",""), r.get("ts","")))
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    for r in rows_sorted:
        w.writerow([
            r.get("devicename",""),
            r.get("ts",""),
            r.get("x",""),
            r.get("y",""),
            r.get("z",""),
            r.get("type",""),
        ])
    return buf.getvalue().encode("utf-8")
# ===========================================


# ========== Google Drive ユーティリティ（環境変数があれば動作） ==========
def _drive_q_escape(s: str) -> str:
    if s is None:
        return ""
    return s.replace("'", "\\'")

def _gdrive_build_from_env():
    if not HAS_GDRIVE_LIBS:
        print("[GDRIVE] skipped: google-api-python-client not available (add a Layer)")
        return None
    creds_env = os.getenv("GDRIVE_CREDENTIALS_JSON")
    if not creds_env:
        print("[GDRIVE] skipped: GDRIVE_CREDENTIALS_JSON not set")
        return None
    try:
        credentials_json = json.loads(creds_env)
        creds = service_account.Credentials.from_service_account_info(
            credentials_json, scopes=["https://www.googleapis.com/auth/drive"]
        )
        svc = build("drive", "v3", credentials=creds)
        return svc
    except Exception as e:
        print(f"[GDRIVE] build failed: {e}")
        return None

def _drive_find_folder(service, parent_id: str, name: str) -> Optional[str]:
    safe = _drive_q_escape(name)
    q = (
        f"'{parent_id}' in parents and "
        "mimeType = 'application/vnd.google-apps.folder' and "
        f"name = '{safe}' and trashed = false"
    )
    res = service.files().list(q=q, fields="files(id,name)").execute()
    files = res.get("files", [])
    return files[0]["id"] if files else None

def _drive_find_or_create_folder(service, parent_id: str, name: str) -> str:
    fid = _drive_find_folder(service, parent_id, name)
    if fid:
        return fid
    meta = {
        "name": name,
        "mimeType": "application/vnd.google-apps.folder",
        "parents": [parent_id],
    }
    created = service.files().create(body=meta, fields="id").execute()
    return created["id"]

def _drive_upload_bytes(service, folder_id: str, filename: str, data: bytes, mimetype="text/csv"):
    media = MediaIoBaseUpload(io.BytesIO(data), mimetype=mimetype, resumable=False)
    meta = {"name": filename, "parents": [folder_id]}
    service.files().create(body=meta, media_body=media, fields="id").execute()

def _upload_to_gdrive_day_folder(date_jst: str,
                                 merged_name: str, merged_csv: bytes,
                                 per_dev: List[Tuple[str, bytes]]):
    parent_id = os.getenv("GDRIVE_PARENT_FOLDER_ID")
    if not parent_id:
        print("[GDRIVE] skipped: GDRIVE_PARENT_FOLDER_ID not set")
        return
    svc = _gdrive_build_from_env()
    if svc is None:
        return

    day_folder_name = f"{date_jst}_VIB"
    day_folder_id = _drive_find_or_create_folder(svc, parent_id, day_folder_name)

    # 全台まとめ
    _drive_upload_bytes(svc, day_folder_id, merged_name, merged_csv, "text/csv")

    # 台別
    for fname, csv_bytes in per_dev:
        _drive_upload_bytes(svc, day_folder_id, fname, csv_bytes, "text/csv")

    print(f"[GDRIVE] uploaded to folder '{day_folder_name}' ({day_folder_id})")
# ================================================================


# ========== メイン ==========
def lambda_handler(event, context):
    # 日付決定
    date_jst = _decide_date_jst()
    in_prefix = f"{INPUT_PREFIX_BASE}/date={date_jst}/"
    print(f"[INFO] INPUT  s3://{INPUT_BUCKET}/{in_prefix}")

    # S3 の対象オブジェクト列挙
    objs = _list_s3_objects(INPUT_BUCKET, in_prefix)
    print(f"[INFO] files={len(objs)}")

    # 1) すべて読み込んで 2) devicename でグルーピング
    rows_all: List[Dict[str, Any]] = []
    bad = 0

    for o in objs:
        key = o["Key"]
        try:
            for line in _iter_lines(INPUT_BUCKET, key):
                try:
                    r = _parse_one(line, key)
                    if not r:
                        continue
                    # デバイス絞り込み（指定があれば）
                    if FILTER_DEVNAMES and r["devicename"] not in FILTER_DEVNAMES:
                        continue
                    rows_all.append(r)
                except Exception:
                    bad += 1
        except ClientError as e:
            print(f"[WARN] get_object failed: {key}: {e}")

    print(f"[INFO] parsed_rows={len(rows_all)}, bad_lines={bad}")

    # デバイスごとにグループ化
    by_dev: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows_all:
        by_dev.setdefault(r["devicename"], []).append(r)

    # 簡単なサマリ
    if by_dev:
        print("[INFO] device summary:")
        for dev, rows in by_dev.items():
            print(f"   - {dev}: {len(rows)} rows")

    # 何も無ければ終了
    if not by_dev:
        return {
            "ok": True,
            "date_jst": date_jst,
            "files": len(objs),
            "rows": 0,
            "bad_lines": bad,
            "devices": [],
            "written": 0,
            "output_prefix": f"s3://{OUTPUT_BUCKET}/{OUTPUT_PREFIX.strip('/')}/date={date_jst}/"
        }

    # 出力・アップロード
    per_dev_payloads: List[Tuple[str, bytes]] = []
    written = 0

    for dev, rows in by_dev.items():
        safe = _safe_name(dev)
        if APPEND_TIME_IN_FILENAME:
            now_tag = _today_jst().strftime("%H%M")
            file_name = f"{date_jst}-{now_tag}_{safe}.csv"
        else:
            file_name = f"{date_jst}_{safe}.csv"

        out_key = f"{OUTPUT_PREFIX.strip('/')}/date={date_jst}/devicename={safe}/{file_name}"
        csv_bytes = _write_csv(rows)

        _S3.put_object(
            Bucket=OUTPUT_BUCKET,
            Key=out_key,
            Body=csv_bytes,
            ContentType="text/csv; charset=utf-8"
        )
        written += 1
        print(f"[INFO] wrote s3://{OUTPUT_BUCKET}/{out_key} size={len(csv_bytes)} bytes rows={len(rows)}")

        per_dev_payloads.append((file_name, csv_bytes))

    # 全台まとめ CSV も出力
    merged_rows_sorted = sorted(rows_all, key=lambda r: (r.get("devicename",""), r.get("ts","")))
    merged_csv_bytes = _write_csv(merged_rows_sorted)
    merged_name = f"{date_jst}_VIB.csv"
    merged_key  = f"{OUTPUT_PREFIX.strip('/')}/date={date_jst}/{merged_name}"
    _S3.put_object(
        Bucket=OUTPUT_BUCKET,
        Key=merged_key,
        Body=merged_csv_bytes,
        ContentType="text/csv; charset=utf-8"
    )
    print(f"[INFO] wrote MERGED s3://{OUTPUT_BUCKET}/{merged_key} size={len(merged_csv_bytes)} bytes rows={len(rows_all)}")

    # Google Drive へアップロード（環境変数が設定されている場合のみ）
    _upload_to_gdrive_day_folder(date_jst, merged_name, merged_csv_bytes, per_dev_payloads)

    return {
        "ok": True,
        "date_jst": date_jst,
        "files": len(objs),
        "rows": len(rows_all),
        "bad_lines": bad,
        "devices": list(by_dev.keys()),
        "written": written,
        "output_prefix": f"s3://{OUTPUT_BUCKET}/{OUTPUT_PREFIX.strip('/')}/date={date_jst}/"
    }
