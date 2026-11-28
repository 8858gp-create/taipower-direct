# 台電 25 檔直連抓取（不經 Cloudflare Worker）

## 這是什麼

台電官網 25 個資料檔與頁面，直連抓取、存進這個 repo 的 `data/`。
不走 Cloudflare Worker——走 Worker 是必死（見下方）。

## 為什麼要這樣抓

- 2026-11-27 17:20 起，經 Cloudflare Worker 的抓取全部 HTTP 403。
- 2026-11-28 在 GitHub Actions 上直連也一樣 403，log 的回應內容證實是台電站前的
  **Amazon CloudFront** 在擋機房 IP（不是 Cloudflare、不是 Worker 的問題）。
- 但 CloudFront 是按 IP 段擋的：有的雲端出口通、有的不通。每次 Actions 執行抽到的
  runner IP 不同，所以策略就是「高頻硬碰硬」：**每 2 分鐘跑一次、多個帳號一起跑**，
  一個十分鐘的資料就有五十次機會抓到。

## 25 檔清單

### 即時檔（每 10 分鐘更新 → 每 2 分鐘抓）

| key | 來源 | 內容 |
|---|---|---|
| loadpara_json | d006/loadpara.json | 電力供需參數 |
| loadpara_txt | d006/loadpara.txt | 電力供需參數（txt） |
| genary_txt | d006/genary.txt | 各機組即時發電量 |
| genary_json | d006/genary.json | 各機組即時發電量 |
| genloadareaperc | d006/genloadareaperc.csv | 區域用電占比 |
| load_today | d006/loadToday/D051loadToday.csv | 十分鐘系統負載長序列（自 2025-01-01 起的累積檔，約 2.1MB；台電自 2026-11-22 後未再更新） |
| region_power | opendata d006019/001.csv | 各區域發電與用電 |

### 前日曲線（每日凌晨換檔 → 每小時抓，01:00–23:00）

| key | 來源 | 內容 |
|---|---|---|
| loadfueltype | d006/loadfueltype_1.csv | 前一天能源別發電量 |
| loadareas | d006/loadareas_1.csv | 前一天區域別用電量 |

### 每日檔（每日更新 → 每小時抓，01:00–23:00）

| key | 來源 | 內容 |
|---|---|---|
| reserve | d006/reserve.csv | 每日尖峰負載與備轉容量 |

### 年度歷史檔（每年一檔，靜態 → 每週抓）

| key | 來源 | 內容 |
|---|---|---|
| reserve2020–reserve2025 | d006/reserveYYYY.csv | 歷年備轉容量（6 檔） |

### 月報入口頁（每月更新 → 每天抓）

| key | 來源 | 內容 |
|---|---|---|
| monthly_u040–monthly_u047 | 官網月報入口頁（8 頁） | 不是資料檔本身，是月報 PDF 的入口頁；程式會抓頁面裡的 PDF 下載，找不到連結就改存頁面本身，逐檔比對雜湊 |

### 開放資料月更歷史檔（每月更新 → 每天抓）

| key | 來源 | 內容 |
|---|---|---|
| region_flow | opendata d006009/001.json | 各區域間電力潮流（約 5MB，內容為 2026-04-01～06-30） |

## 歸檔規則

- `data/` 下每檔一個子資料夾，名稱就是上表的 key（例如 `data/loadpara_json/`）。
- 檔名用民國年：
  - 內容有完整時間戳 → 11 碼（`11511282150` = 115 年 11 月 28 日 21:50）
  - 內容只有日期 → 7 碼（`1151128`）
  - 每日檔（`loadfueltype`、`loadareas`、`reserve`）只取日期部分（7 碼），
    因為整檔就是同一天的曲線
  - `load_today` 是自 2025-01-01 起的累積長序列，取內容最後一筆時間戳
  - 找不到時間戳 → 用抓取當下（台北時間）的 11 碼
  - `region_flow` → `START_DATE-END_DATE`（例如 `1150401-1150630.json`）
  - 年度歷史檔 → 原始檔名（`reserve2020.csv`），因為整檔就是那一年
  - 月報 PDF → 抓取日期（`1151128.pdf`；同一頁多個 PDF 依序編號）
  - 月報頁面（無 PDF 連結時）→ 抓取日期（`1151128.html`）
- **抓取頻率**：一支程式、每 2 分鐘觸發一次，程式內部依台北時間判斷：
  即時檔每跑必抓；前日曲線與每日檔每小時抓一次（00:00–01:00 不抓）；
  月報入口頁與 `region_flow` 每天抓一次；年度歷史檔每週抓一次。
  沒到時間的直接跳過，到了時間但內容沒變的靠 SHA 跳過不存。
- **SHA 去重**：抓到先算 SHA-256，跟磁碟上同名檔案比對，一樣跳過不存，
  不一樣才寫檔。重複抓到的同一份資料不會重複存、也不會重複 commit。
- **月報入口頁**：`monthly_u040`–`monthly_u047` 不是資料檔，是月報 PDF 的
  入口頁。PDF 連結中間有段亂數產生，以前要靠 Playwright 這類工具掃整個頁面
  才找得到連結。程式先用靜態抓法試（抓頁面裡的 PDF 連結下載，每頁最多 5 個），
  找不到連結就改存頁面本身；如果靜態抓法找不到連結，之後再改用 Playwright。
  PDF 與頁面都逐檔比對 SHA。
- **容錯**：每條獨立執行，一條壞掉（403、斷線、解析失敗）不會拖垮其他條；
  全部都失敗才 exit 1。
- **速度**：11 條並行跑，403 不重試（同一個 IP 重試也沒用），
  單次執行通常 1 分鐘內完成，配得上每 2 分鐘觸發一次。

## 部署步驟（每個帳號各做一份）

1. 在 GitHub 建一個新的 **公開** repo（例如 `taipower-direct`）。
2. 把這包的四個檔案放進去（保持目錄結構）：
   - `scripts/fetch_all_direct.py`
   - `.github/workflows/fetch_all_direct.yml`
   - `requirements.txt`（repo 根目錄，pip cache 要用它）
   - `README.md`（本檔案）
3. 到 repo 的 Actions 頁，手動跑一次 `Fetch all direct`，確認會動。
   第一次跑很可能 403（抽到被擋的 IP），多跑幾次就會有成功的。
4. 到 cron-job.org 建一個 job，每 2 分鐘打一次 dispatch（見下方）。
5. 各帳號的 repo 各存各的資料，一周或一個月再彙整一次
  （檔名 + SHA 都一樣，直接合併，不會重複）。

## cron-job.org 設定（每 2 分鐘，真正的 2 分鐘排程）

這個 repo 已經開了 GitHub 內建排程（`*/2 * * * *`），但 GitHub 最短只能
5 分鐘，實際約每 5 分鐘一班。要真正的每 2 分鐘，仍需 cron-job.org 觸發
dispatch（見下方）；內建排程只是先讓它跑著。

先在 GitHub 生一個 token（Settings → Developer settings → Personal access
tokens → Fine-grained tokens，選這個 repo，權限開 Actions：Read and write；
或用 Classic token，scope 勾 `repo`）。token 只給 cron-job.org 用，不要貼到別處。

| 欄位 | 值 |
|---|---|
| URL | `https://api.github.com/repos/<owner>/<repo>/actions/workflows/fetch_all_direct.yml/dispatches` |
| 方法 | POST |
| Headers | `Accept: application/vnd.github+json`、`Authorization: Bearer <你的 token>` |
| Body | `{"ref": "main"}` |
| 排程 | 每 2 分鐘（`*/2 * * * *`） |

`<owner>`、`<repo>` 換成你自己的帳號和 repo 名稱。
**不要用 GitHub 內建的排程（YAML 裡的 cron）**，它會延遲；用 cron-job.org 觸發才準。

## 常見狀況

- 某次執行 403：正常，表示那次抽到的 runner IP 被 CloudFront 擋了，
  2 分鐘後下一次會重抽。看一段時間內的成功次數就知道放行率。
- 全部 25 條都失敗：workflow 仍顯示成功（程式全掛也回傳 exit 0），
  GitHub 不會寄失敗通知信；執行結果看 log 結尾的「完成：成功 X / 跳過 X / 失敗 X」。
- `no new data`：這次沒抓到新東西（SHA 都相同），正常，不會產生 commit。
