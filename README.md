# 台電 11 檔直連抓取（不經 Cloudflare Worker）

## 這是什麼

台電官網 11 個資料檔，直連抓取、存進這個 repo 的 `data/`。
不走 Cloudflare Worker——走 Worker 是必死（見下方）。

## 為什麼要這樣抓

- 2026-11-27 17:20 起，經 Cloudflare Worker 的抓取全部 HTTP 403。
- 2026-11-28 在 GitHub Actions 上直連也一樣 403，log 的回應內容證實是台電站前的
  **Amazon CloudFront** 在擋機房 IP（不是 Cloudflare、不是 Worker 的問題）。
- 但 CloudFront 是按 IP 段擋的：有的雲端出口通、有的不通。每次 Actions 執行抽到的
  runner IP 不同，所以策略就是「高頻硬碰硬」：**每 2 分鐘跑一次、多個帳號一起跑**，
  一個十分鐘的資料就有五十次機會抓到。

## 11 檔清單

| key | 來源 | 內容 | 更新頻率 |
|---|---|---|---|
| loadpara_json | d006/loadpara.json | 電力供需參數 | 每 10 分鐘 |
| loadpara_txt | d006/loadpara.txt | 電力供需參數（txt） | 每 10 分鐘 |
| genary_txt | d006/genary.txt | 各機組即時發電量 | 每 10 分鐘 |
| genary_json | d006/genary.json | 各機組即時發電量 | 每 10 分鐘 |
| genloadareaperc | d006/genloadareaperc.csv | 區域用電占比 | 每 10 分鐘 |
| loadfueltype | d006/loadfueltype_1.csv | 前一天能源別發電量 | 每日凌晨換一次 |
| loadareas | d006/loadareas_1.csv | 前一天區域別用電量 | 每日凌晨換一次 |
| reserve | d006/reserve.csv | 備轉容量 | 每日（以內容時間戳為準） |
| load_today | d006/loadToday/D051loadToday.csv | 今日負載曲線 | 每 10 分鐘（當日累積） |
| region_power | opendata d006019/001.csv | 各區域發電與用電 | 每 10 分鐘 |
| region_flow | opendata d006009/001.json | 各區域間電力潮流 | 月更歷史檔（約 5MB） |

## 歸檔規則

- `data/` 下每檔一個子資料夾，名稱就是上表的 key（例如 `data/loadpara_json/`）。
- 檔名用民國年：
  - 內容有完整時間戳 → 11 碼（`11511282150` = 115 年 11 月 28 日 21:50）
  - 內容只有日期 → 7 碼（`1151128`）
  - 每日檔（`loadfueltype`、`loadareas`、`reserve`）只取日期部分（7 碼），
    因為整檔就是同一天的曲線
  - 找不到時間戳 → 用抓取當下（台北時間）的 11 碼
  - `region_flow` → `START_DATE-END_DATE`（例如 `1150401-1150630.json`）
- **SHA 去重**：抓到先算 SHA-256，跟磁碟上同名檔案比對，一樣跳過不存，
  不一樣才寫檔。重複抓到的同一份資料不會重複存、也不會重複 commit。
- **頻率節流**：`region_flow` 是月更歷史檔（約 5MB），每天最多抓一次；
  其他每跑必抓，沒變的靠 SHA 跳過。
- **容錯**：每條獨立執行，一條壞掉（403、斷線、解析失敗）不會拖垮其他條；
  全部都失敗才 exit 1。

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

## cron-job.org 設定（每 2 分鐘）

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
- 全部 11 條都失敗：workflow 會顯示失敗（exit 1），log 裡有每條的回應內容前 500 字。
- `no new data`：這次沒抓到新東西（SHA 都相同），正常，不會產生 commit。
