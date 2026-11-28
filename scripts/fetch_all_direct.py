"""
fetch_all_direct.py ─ 台電資料檔直連抓取（完全不經 Cloudflare Worker）

為什麼直連：2026-11-27 17:20 起，經 Cloudflare Worker 的抓取全部 HTTP 403；
2026-11-28 21:18 在 GitHub Actions 上直連也一樣 403，log 的回應內容證實是台電站前的
Amazon CloudFront 在擋機房 IP（不是 Cloudflare、不是 Worker 的問題）。
但 CloudFront 是按 IP 段擋的：有的雲端出口通、有的不通。每次 Actions 執行抽到的
runner IP 不同，所以策略就是「高頻硬碰硬」：每 2 分鐘跑一次、多個帳號一起跑，
一個十分鐘的資料就有五十次機會抓到。走 Cloudflare（Worker）是必死，不走。

25 檔（全部直連台電官網 d006 / 官網頁面 / 開放資料平台）：
  即時檔（每 10 分鐘更新 → 每 2 分鐘抓）：
    loadpara_json    電力供需參數 json        loadpara_txt     電力供需參數 txt
    genary_txt       各機組即時發電量 txt    genary_json      各機組即時發電量 json
    genloadareaperc  區域用電占比 csv        load_today       十分鐘系統負載長序列
                                                        （自 2025-01-01 起的累積檔，
                                                         約 2.1MB；台電自 2026-11-22
                                                         後未再更新）
    region_power     各區域發電與用電 csv（d006019）
  前日曲線（每日凌晨換檔 → 每小時抓，01:00–23:00）：
    loadfueltype     前一天能源別發電量 csv   loadareas        前一天區域別用電量 csv
  每日檔（每日更新 → 每小時抓，01:00–23:00）：
    reserve          每日尖峰負載與備轉容量 csv
  年度歷史檔（每年一檔，靜態 → 每週抓）：
    reserve2020–reserve2025  歷年備轉容量 csv（6 檔）
  月報入口頁（每月更新 → 每天抓）：
    monthly_u040–monthly_u047  月報 PDF 入口頁（8 頁；不是資料檔本身，
    PDF 連結中間有段亂數產生，疑似需 JS 渲染（Playwright 掃頁面）
    才找得到；程式先用靜態抓法試，找不到連結就改存頁面本身，
    逐檔比對雜湊，之後再視情況改用 Playwright）
  開放資料月更歷史檔（每月更新 → 每天抓）：
    region_flow      各區域間電力潮流 json（d006009，約 5MB，2026-04-01～06-30）

抓取頻率（程式內部依台北時間判斷，一支程式、每 2 分鐘觸發一次）：
  always  每跑必抓（即時檔）
  hourly  每小時抓一次，00:00–01:00 不抓（前日曲線、每日檔）
  daily   每天抓一次（月報入口頁、region_flow）
  weekly  每週抓一次（年度歷史檔）
  沒到時間的直接跳過（不浪費請求）；到了時間但內容沒變，靠 SHA 跳過不存。

歸檔規則（repo 根目錄 data/ 下，每檔一個子資料夾）：
  data/loadpara_json/、data/genary_txt/、…（子資料夾名就是上表的 key）

檔名規則（民國年）：
  內容有完整時間戳 → 11 碼（11511282150 = 115 年 11 月 28 日 21:50）
  內容只有日期     → 7 碼（1151128）
  每日檔（loadfueltype / loadareas / reserve）只取日期部分（7 碼），
    因為整檔就是同一天的曲線
  load_today 是自 2025-01-01 起的累積長序列，取內容最後一筆時間戳
  找不到時間戳     → 用抓取當下（台北時間）
  region_flow      → START_DATE-END_DATE（1150401-1150630）
  年度歷史檔       → 原始檔名（reserve2020.csv），因為整檔就是那一年
  月報 PDF         → 抓取日期（1151128.pdf；同一頁多個 PDF 依序編號）
  月報頁面（無 PDF 連結時）→ 抓取日期（1151128.html）

去重：抓到先算 SHA-256，跟磁碟上同名檔案比對，一樣跳過不存，
不一樣才寫檔——五十次機會裡重複抓到的同一份資料不會重複存、也不會重複 commit。

容錯：每條獨立 try/except，一條壞掉（403、斷線、解析失敗）不會拖垮其他條；
結尾彙整成功 / 跳過 / 失敗數。全部都失敗也回傳成功（exit 0）：
11 條全掛是抽籤沒中，不是程式壞掉，GitHub 不必為此寄失敗通知信；
執行結果看 log 結尾的統計行。

速度：全部並行跑；HTTP 403 是 CloudFront 按 IP 擋，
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
from urllib.parse import urljoin

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

TAIPEI = timezone(timedelta(hours=8))

BASE_D006 = "https://www.taipower.com.tw/d006/loadGraph/loadGraph/data"
BASE_WWW = "https://www.taipower.com.tw"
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
    # 即時檔：每 2 分鐘抓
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
    {"key": "load_today", "url": f"{BASE_D006}/loadToday/D051loadToday.csv",
     "subdir": "load_today", "ext": "csv", "throttle": "always", "ts": "last"},
    {"key": "region_power", "url": f"{BASE_OPENDATA}/d006019/001.csv",
     "subdir": "region_power", "ext": "csv", "throttle": "always"},
    # 前日曲線 + 每日檔：每小時抓（01:00–23:00）
    {"key": "loadfueltype", "url": f"{BASE_D006}/loadfueltype_1.csv",
     "subdir": "loadfueltype", "ext": "csv", "throttle": "hourly", "name": "date"},
    {"key": "loadareas", "url": f"{BASE_D006}/loadareas_1.csv",
     "subdir": "loadareas", "ext": "csv", "throttle": "hourly", "name": "date"},
    {"key": "reserve", "url": f"{BASE_D006}/reserve.csv",
     "subdir": "reserve", "ext": "csv", "throttle": "hourly", "name": "date"},
    # 年度歷史檔：每週抓（原始檔名）
    {"key": "reserve2020", "url": f"{BASE_D006}/reserve2020.csv",
     "subdir": "reserve2020", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    {"key": "reserve2021", "url": f"{BASE_D006}/reserve2021.csv",
     "subdir": "reserve2021", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    {"key": "reserve2022", "url": f"{BASE_D006}/reserve2022.csv",
     "subdir": "reserve2022", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    {"key": "reserve2023", "url": f"{BASE_D006}/reserve2023.csv",
     "subdir": "reserve2023", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    {"key": "reserve2024", "url": f"{BASE_D006}/reserve2024.csv",
     "subdir": "reserve2024", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    {"key": "reserve2025", "url": f"{BASE_D006}/reserve2025.csv",
     "subdir": "reserve2025", "ext": "csv", "throttle": "weekly", "name": "fixed"},
    # 月報入口頁：每天抓（抓頁面裡的 PDF，找不到就存頁面）
    {"key": "monthly_u040", "url": f"{BASE_WWW}/2289/2363/48864/51157/normalPost",
     "subdir": "monthly_u040", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u041", "url": f"{BASE_WWW}/2289/2363/2367/2372/10314/normalPost",
     "subdir": "monthly_u041", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u042", "url": f"{BASE_WWW}/2289/2363/2367/2372/10317/normalPost",
     "subdir": "monthly_u042", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u043", "url": f"{BASE_WWW}/2289/2345/50429/54971/57487/normalPost",
     "subdir": "monthly_u043", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u044", "url": f"{BASE_WWW}/2289/2345/50429/54971/57690/",
     "subdir": "monthly_u044", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u045", "url": f"{BASE_WWW}/2289/2345/50429/54971/57491/normalPost",
     "subdir": "monthly_u045", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u046", "url": f"{BASE_WWW}/2289/2345/50429/54971/57668/normalPost",
     "subdir": "monthly_u046", "ext": "pdf", "throttle": "daily", "kind": "page"},
    {"key": "monthly_u047", "url": f"{BASE_WWW}/2289/2345/50429/54971/57487/",
     "subdir": "monthly_u047", "ext": "pdf", "throttle": "daily", "kind": "page"},
    # 開放資料月更歷史檔：每天抓
    {"key": "region_flow", "url": f"{BASE_OPENDATA}/d006009/001.json",
     "subdir": "region_flow", "ext": "json", "throttle": "daily"},
]

# 月報頁面裡找 PDF 連結用（每頁最多抓 5 個，多的記進 log）
PDF_RE = re.compile(r"""["']([^"']+\.pdf(?:\?[^"']*)?)["']""", re.I)
MAX_PDFS_PER_PAGE = 5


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


_TS_PATTERNS = [
    (r"(\d{3})\.(\d{2})\.(\d{2})[^\d]*(\d{2}):(\d{2})", "dt", _roc_dt),
    (r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})", "dt", _roc_dt),
    (r"(\d{4})/(\d{2})/(\d{2})[^\d]*(\d{2}):(\d{2})", "dt", _roc_dt),
    (r"(\d{4})-(\d{2})-(\d{2})", "d", _roc_d),
    (r"(\d{3})\.(\d{2})\.(\d{2})", "d", _roc_d),
    (r"(\d{4})/(\d{2})/(\d{2})", "d", _roc_d),
]


def parse_timestamp(text, last=False):
    """回傳 ("dt", 11 碼）或 ("d", 7 碼），找不到回傳 None。

    依序嘗試：民國 datetime、ISO datetime、斜線 datetime、
    ISO date、民國 date、斜線 date。last=True 取最後一筆
    （累積長序列用，例如 load_today）。
    """
    for pat, kind, conv in _TS_PATTERNS:
        hits = list(re.finditer(pat, text))
        if hits:
            m = hits[-1] if last else hits[0]
            return (kind, conv(*m.groups()))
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
    因為整檔就是同一天的曲線；即時檔取完整時間戳；
    年度歷史檔用原始檔名。
    """
    if series.get("name") == "fixed":
        return series["url"].rsplit("/", 1)[-1]
    if series["key"] == "region_flow":
        r = parse_range(text)
        if r:
            return f"{r[0]}-{r[1]}.{series['ext']}"
    ts = parse_timestamp(text, last=(series.get("ts") == "last"))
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

def _get(file_key, url, timeout=20):
    """最多試 2 次，回傳 response 或 None。
    HTTP 403 是 CloudFront 按 IP 擋，同一個 runner 重試也沒用，直接放棄不重試；
    其他錯誤才重試 1 次。"""
    for attempt in range(1, 3):
        try:
            log.info(f"[{attempt}/2] 取得 {file_key}：{url}")
            resp = requests.get(url, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            log.info(f"成功 {len(resp.content)} bytes")
            return resp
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


def fetch(file_key, url, timeout=20):
    """回傳文字內容，失敗回傳 None。"""
    resp = _get(file_key, url, timeout)
    return resp.text if resp is not None else None


def fetch_bytes(file_key, url, timeout=30):
    """回傳二進位內容（PDF 用），失敗回傳 None。"""
    resp = _get(file_key, url, timeout)
    return resp.content if resp is not None else None


# ── 節流（依台北時間判斷該不該抓）─────────────────────────────────────────

def _dir_has_file_on(d, when):
    """資料夾裡有沒有在指定日期（台北）寫入的檔案。"""
    for f in d.glob("*"):
        if f.is_file() and datetime.fromtimestamp(f.stat().st_mtime, TAIPEI).date() == when:
            return True
    return False


def _dir_has_file_in_hour(d, now):
    for f in d.glob("*"):
        if f.is_file():
            m = datetime.fromtimestamp(f.stat().st_mtime, TAIPEI)
            if m.date() == now.date() and m.hour == now.hour:
                return True
    return False


def _dir_has_recent_file(d, days):
    cutoff = datetime.now(TAIPEI) - timedelta(days=days)
    for f in d.glob("*"):
        if f.is_file() and datetime.fromtimestamp(f.stat().st_mtime, TAIPEI) >= cutoff:
            return True
    return False


def is_due(s, d, now):
    """回傳這條這次該不該抓。"""
    th = s["throttle"]
    if th == "always":
        return True
    if th == "hourly":
        if now.hour == 0:
            return False  # 00:00–01:00 不抓
        return not _dir_has_file_in_hour(d, now)
    if th == "daily":
        return not _dir_has_file_on(d, now.date())
    if th == "weekly":
        return not _dir_has_recent_file(d, 7)
    return True


# ── 存檔（SHA 去重）──────────────────────────────────────────────────────

def save_file(d, name, data):
    """data 是 bytes。SHA 相同跳過，不同才寫檔。回傳 "ok" / "skip"。"""
    out = d / name
    new_sha = hashlib.sha256(data).hexdigest()
    if out.exists():
        old_sha = hashlib.sha256(out.read_bytes()).hexdigest()
        if old_sha == new_sha:
            log.info(f"SHA 相同（{new_sha[:12]}…），跳過：{out.name}")
            return "skip"
    out.write_bytes(data)
    log.info(f"已儲存：{out}（SHA {new_sha[:12]}…）")
    return "ok"


# ── 每條獨立執行 ─────────────────────────────────────────────────────────

def run_series(s, now):
    """回傳 "ok" / "skip" / "fail"。"""
    d = DATA_DIR / s["subdir"]
    d.mkdir(parents=True, exist_ok=True)
    try:
        if not is_due(s, d, now):
            log.info(f"{s['key']}：未到抓取時間，跳過")
            return "skip"
        if s.get("kind") == "page":
            return run_page_series(s, d, now)

        raw = fetch(s["key"], s["url"], timeout=30 if s["key"] == "region_flow" else 20)
        if raw is None:
            log.error(f"{s['key']} 失敗，跳過")
            return "fail"
        return save_file(d, filename_for(s, raw, now), raw.encode("utf-8"))
    except Exception as e:
        log.error(f"{s['key']} 例外：{e}")
        return "fail"


def run_page_series(s, d, now):
    """月報入口頁：抓頁面 → 找 PDF 連結 → 下載 PDF（最多 5 個）→ 逐檔 SHA 去重。
    頁面裡沒找到 PDF 連結就改存頁面本身。回傳 "ok" / "skip" / "fail"。"""
    html = fetch(s["key"], s["url"], timeout=20)
    if html is None:
        log.error(f"{s['key']} 失敗，跳過")
        return "fail"
    date7 = _roc_d(now.year, f"{now.month:02d}", f"{now.day:02d}")
    hrefs = []
    for h in PDF_RE.findall(html):
        full = urljoin(s["url"], h)
        if full not in hrefs:
            hrefs.append(full)
    if not hrefs:
        log.warning(f"{s['key']}：頁面裡沒找到 PDF 連結，改存頁面本身")
        return save_file(d, f"{date7}.html", html.encode("utf-8"))
    if len(hrefs) > MAX_PDFS_PER_PAGE:
        log.warning(f"{s['key']}：頁面有 {len(hrefs)} 個 PDF 連結，只抓前 {MAX_PDFS_PER_PAGE} 個")
        hrefs = hrefs[:MAX_PDFS_PER_PAGE]
    results = []
    for i, pdf_url in enumerate(hrefs):
        data = fetch_bytes(f"{s['key']} pdf {i + 1}/{len(hrefs)}", pdf_url, timeout=30)
        if data is None:
            log.error(f"{s['key']}：PDF 下載失敗，跳過：{pdf_url}")
            results.append("fail")
            continue
        name = f"{date7}.pdf" if len(hrefs) == 1 else f"{date7}_{i + 1}.pdf"
        results.append(save_file(d, name, data))
    # 至少一個 PDF 存下來或確認沒變就算成功；全部下載失敗才算失敗
    return "fail" if all(r == "fail" for r in results) else ("ok" if "ok" in results else "skip")


# ── 主流程 ───────────────────────────────────────────────────────────────

def run():
    now = datetime.now(TAIPEI)
    counts = {"ok": 0, "skip": 0, "fail": 0}
    # 全部並行跑：最慢的一條決定總時間，通常 1 分鐘內完成
    with ThreadPoolExecutor(max_workers=len(SERIES)) as ex:
        futs = {ex.submit(run_series, s, now): s["key"] for s in SERIES}
        for f in as_completed(futs):
            counts[f.result()] += 1
    log.info(f"完成：成功 {counts['ok']} / 跳過 {counts['skip']} / 失敗 {counts['fail']}")
    # 全部都失敗也算執行成功（exit 0）：全掛是抽籤沒中，不是程式壞掉，
    # GitHub 不必為此寄失敗通知信。執行結果看 log 結尾的統計行。
    return True


if __name__ == "__main__":
    run()
    sys.exit(0)
