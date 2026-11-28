"""
fetch_all_direct.py ─ 台電 11 檔直連抓取（完全不經 Cloudflare Worker）

為什麼直連：2026-11-27 17:20 起，經 Cloudflare Worker 的抓取全部 HTTP 403；
2026-11-28 21:18 在 GitHub Actions 上直連也一樣 403，log 的回應內容證實是台電站前的
Amazon CloudFront 在擋機房 IP（不是 Cloudflare、不是 Worker 的問題）。
但 CloudFront 是按 IP 段擋的：有的雲端出口通、有的不通。每次 Actions 執行抽到的
runner IP 不同，所以策略就是「高頻硬碰硬」：每 2 分鐘跑一次、多個帳號一起跑，
一個十分鐘的資料就有五十次機會抓到。走 Cloudflare（Worker）是必死，不走。

11 檔（全部直連台電官網 d006 / 開放資料平台）：
  loadpara_json    電力供需參數 json        每 10 分鐘
  loadpara_txt     電力供需參數 txt         每 10 分鐘
  genary_txt       各機組即時發電量 txt     每 10 分鐘
  genary_json      各機組即時發電量 json    每 10 分鐘
  genloadareaperc  區域用電占比 csv        每 10 分鐘
  loadfueltype     前一天能源別發電量 csv   每日凌晨換一次
  loadareas        前一天區域別用電量 csv   每日凌晨換一次
  reserve          備轉容量 csv             每日（以內容時間戳為準）
  load_today       今日負載曲線 csv         每 10 分鐘（當日累積）
  region_power     各區域發電與用電 csv     每 10 分鐘（d006019）
  region_flow      各區域間電力潮流 json    月更歷史檔（d006009，約 5MB）

歸檔規則（repo 根目錄 data/ 下，每檔一個子資料夾）：
  data/loadpara_json/      data/loadpara_txt/   data/genary_txt/
  data/genary_json/        data/genloadareaperc/ data/loadfueltype/
  data/loadareas/          data/reserve/       data/load_today/
  data/region_power/       data/region_flow/

檔名規則（民國年）：
  內容有完整時間戳 → 11 碼（11511282150 = 115 年 11 月 28 日 21:50）
  內容只有日期     → 7 碼（1151128）
  找不到時間戳     → 用抓取當下（台北時間）的 11 碼
  region_flow      → START_DATE-END_DATE（1150401-1150630）

去重：抓到先算 SHA-256，跟磁碟上同名檔案比對，一樣跳過不存，
不一樣才寫檔——五十次機會裡重複抓到的同一份資料不會重複存、也不會重複 commit。

頻率節流：region_flow 是月更歷史檔（約 5MB），每天最多抓一次；
其他每跑必抓，沒變的靠 SHA 跳過。

容錯：每條獨立 try/except，一條壞掉（403、斷線、解析失敗）不會拖垮其他條；
結尾彙整成功 / 跳過 / 失敗數。全部都失敗才 exit 1。

速度：11 條用執行緒並行跑；HTTP 403 是 CloudFront 按 IP 擋，
同一個 runner 重試也沒用，所以 403 不重試、直接放棄該條；
其他錯誤最多重試 1 次。單次執行通常 1 分鐘內完成，
配得上每 2 分鐘觸發一次的排程，不會還沒跑完就被下一次取消。

不需環境變數、不需 token。失敗時把回應內容前 500 字記進 log。
User-Agent 用瀏覽器 UA（模仿一開始直接打開有抓到的那次）。
"""

import hashlib
import re
import sys
import time
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

TAIPEI = timezone(timedelta(hours=8))

BASE_D006 = "https://www.taipower.com.tw/d006/loadGraph/loadGraph/data"
BASE_OPENDATA = "https://service.taipower.com.tw/data/opendata/apply/file"

DATA_DIR = Path(__file__).parent.parent / "data"

# 模仿瀏覽器直接開啟（2026-11-28 雲端瀏覽器實測有抓到的那次就是瀏覽器 UA）
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
}

SERIES = [
    {"key": "loadpara_json", "url": f"{BASE_D006}/loadpara.json",
     "subdir": "loadpara_json", "ext": "json", "throttle": "always"},
    {"key": "loadpara_txt", "url": f"{BASE_D006}/loadpara.txt",
     "subdir": "loadpara_txt", "ext": "txt", "throttle": "always"},
    {"key": "genary_txt", "url": f"{BASE_D006}/genary.txt",
     "subdir": "genary_txt", "ext": "txt", "throttle": "always"},
    {"key": "genary_json", "url": f"{BASE_D006}/genary.json",
     "subdir": "genary_json", "ext": "json", "throttle": "always"},
    {"key": "genloadareaperc", "url": f"{BASE_D006}/genloadareaperc.csv",
     "subdir": "genloadareaperc", "ext": "csv", "throttle": "always"},
    {"key": "loadfueltype", "url": f"{BASE_D006}/loadfueltype_1.csv",
     "subdir": "loadfueltype", "ext": "csv", "throttle": "always", "name": "date"},
    {"key": "loadareas", "url": f"{BASE_D006}/loadareas_1.csv",
     "subdir": "loadareas", "ext": "csv", "throttle": "always", "name": "date"},
    {"key": "reserve", "url": f"{BASE_D006}/reserve.csv",
     "subdir": "reserve", "ext": "csv", "throttle": "always", "name": "date"},
    {"key": "load_today", "url": f"{BASE_D006}/loadToday/D051loadToday.csv",
     "subdir": "load_today", "ext": "csv", "throttle": "always"},
    {"key": "region_power", "url": f"{BASE_OPENDATA}/d006019/001.csv",
     "subdir": "region_power", "ext": "csv", "throttle": "always"},
    {"key": "region_flow", "url": f"{BASE_OPENDATA}/d006009/001.json",
     "subdir": "region_flow", "ext": "json", "throttle": "daily"},
]


# ── 時間解析（防禦寫法：多種格式都試，找不到就用抓取時間）─────────────────

def _roc_dt(year, month, day, hour="00", minute="00"):
    """西元年 4 碼或民國年 3 碼 → 民國年 11 碼（年月日時分）。"""
    y = int(year)
    if y > 1000:
        y -= 1911
    return f"{y:03d}{month}{day}{hour}{minute}"


def _roc_d(year, month, day):
    """西元年 4 碼或民國年 3 碼 → 民國年 7 碼（年月日）。"""
    y = int(year)
    if y > 1000:
        y -= 1911
    return f"{y:03d}{month}{day}"


def parse_timestamp(text):
    """回傳 ("dt", 11 碼）或 ("d", 7 碼），找不到回傳 None。

    依序嘗試：民國 datetime、ISO datetime、斜線 datetime、
    ISO date、民國 date、斜線 date。
    """
    m = re.search(r"(\d{3})\.(\d{2})\.(\d{2})[^\d]*(\d{2}):(\d{2})", text)
    if m:
        return ("dt", _roc_dt(*m.groups()))
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})", text)
    if m:
        return ("dt", _roc_dt(*m.groups()))
    m = re.search(r"(\d{4})/(\d{2})/(\d{2})[^\d]*(\d{2}):(\d{2})", text)
    if m:
        return ("dt", _roc_dt(*m.groups()))
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return ("d", _roc_d(*m.groups()))
    m = re.search(r"(\d{3})\.(\d{2})\.(\d{2})", text)
    if m:
        return ("d", _roc_d(*m.groups()))
    m = re.search(r"(\d{4})/(\d{2})/(\d{2})", text)
    if m:
        return ("d", _roc_d(*m.groups()))
    return None


def parse_range(text):
    """d006009 專用：從 START_DATE / END_DATE 取出區間，回傳 (start7, end7) 或 None。"""
    m1 = re.search(r'"START_DATE"\s*:\s*"(\d{4})-(\d{2})-(\d{2})', text)
    m2 = re.search(r'"END_DATE"\s*:\s*"(\d{4})-(\d{2})-(\d{2})', text)
    if m1 and m2:
        return (_roc_d(*m1.groups()), _roc_d(*m2.groups()))
    return None


def filename_for(series, text, now):
    """決定存檔檔名。找不到時間戳就用抓取當下（台北時間）。

    每日檔（loadfueltype / loadareas / reserve）只取日期部分，
    因為整檔就是同一天的曲線；即時檔取完整時間戳。
    """
    if series["key"] == "region_flow":
        r = parse_range(text)
        if r:
            return f"{r[0]}-{r[1]}.{series['ext']}"
    ts = parse_timestamp(text)
    if ts is None:
        log.info(f"{series['key']}：內容無時間戳，改用抓取時間")
        if series.get("name") == "date":
            val = _roc_d(now.year, f"{now.month:02d}", f"{now.day:02d}")
        else:
            val = _roc_dt(now.year, f"{now.month:02d}", f"{now.day:02d}",
                          f"{now.hour:02d}", f"{now.minute:02d}")
        return f"{val}.{series['ext']}"
    kind, val = ts
    if series.get("name") == "date":
        return f"{val[:7]}.{series['ext']}"
    return f"{val}.{series['ext']}"


# ── 下載（直連，不經 Worker）──────────────────────────────────────────────

def fetch(file_key, url, timeout=20):
    """最多試 2 次。HTTP 403 是 CloudFront 按 IP 擋，同一個 runner 重試也沒用，
    直接放棄不重試；其他錯誤才重試 1 次。"""
    for attempt in range(1, 3):
        try:
            log.info(f"[{attempt}/2] 取得 {file_key}：{url}")
            resp = requests.get(url, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            log.info(f"成功 {len(resp.content)} bytes")
            return resp.text
        except requests.HTTPError as e:
            body = ""
            try:
                body = e.response.text[:500]
            except Exception:
                pass
            log.warning(f"HTTP {e.response.status_code}：{body!r}")
            if e.response.status_code == 403:
                return None
        except requests.RequestException as e:
            log.warning(f"連線錯誤: {e}")
        if attempt < 2:
            time.sleep(3)
    return None


# ── 節流：region_flow 每天最多抓一次 ─────────────────────────────────────

def fetched_today(d):
    today = datetime.now(TAIPEI).date()
    for f in d.glob("*"):
        if f.is_file() and datetime.fromtimestamp(f.stat().st_mtime, TAIPEI).date() == today:
            return True
    return False


# ── 每條獨立執行 ─────────────────────────────────────────────────────────

def run_series(s, now):
    """回傳 "ok" / "skip" / "fail"。"""
    d = DATA_DIR / s["subdir"]
    d.mkdir(parents=True, exist_ok=True)
    try:
        if s["throttle"] == "daily" and fetched_today(d):
            log.info(f"{s['key']}：今日已抓過，跳過")
            return "skip"

        raw = fetch(s["key"], s["url"], timeout=30 if s["key"] == "region_flow" else 20)
        if raw is None:
            log.error(f"{s['key']} 失敗，跳過")
            return "fail"

        out = d / filename_for(s, raw, now)
        new_sha = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        if out.exists():
            old_sha = hashlib.sha256(out.read_bytes()).hexdigest()
            if old_sha == new_sha:
                log.info(f"SHA 相同（{new_sha[:12]}…），跳過：{out.name}")
                return "skip"
        out.write_text(raw, encoding="utf-8")
        log.info(f"已儲存：{out}（SHA {new_sha[:12]}…）")
        return "ok"
    except Exception as e:
        log.error(f"{s['key']} 例外：{e}")
        return "fail"


# ── 主流程 ───────────────────────────────────────────────────────────────

def run():
    now = datetime.now(TAIPEI)
    counts = {"ok": 0, "skip": 0, "fail": 0}
    # 11 條並行跑：最慢的一條決定總時間，通常 1 分鐘內完成
    with ThreadPoolExecutor(max_workers=len(SERIES)) as ex:
        futs = {ex.submit(run_series, s, now): s["key"] for s in SERIES}
        for f in as_completed(futs):
            counts[f.result()] += 1
    log.info(f"完成：成功 {counts['ok']} / 跳過 {counts['skip']} / 失敗 {counts['fail']}")
    # 全部都失敗才算失敗；部分成功、或全部跳過（無新資料）都算成功
    return counts["ok"] + counts["skip"] > 0


if __name__ == "__main__":
    sys.exit(0 if run() else 1)
