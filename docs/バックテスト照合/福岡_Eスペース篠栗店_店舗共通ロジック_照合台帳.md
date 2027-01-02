# 福岡_Eスペース篠栗店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: Eスペース篠栗店
- 対象: 店舗共通ロジック
- ロジック名: Eスペース篠栗式（`espace-sasaguri`）
- ChatGPT回答ログ: なし（深掘り確定仕様ログ: `local_data/suzaku_loop/results/store-75ed16b7ffe9_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/Eスペース篠栗店/店舗共通_Webアプリバックテスト_20270102.md`）
- 照合状態: 照合済み
- 主な差分: 本実装 `apps/web/lib/store-common-logics/espace-sasaguri.js` による全96機種 `52,607 / 52,607行` の算出スコアが完全一致（差分0）。さらに本実装 `buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail` による全933スライス（5分類［4分野＋主力18合算］＋主力個別18機種 × 全期間／未知新規 × 全日／特定日6の日／毎月6日／16日／26日／通常日 × ベース／1位／2位）すべてで **0件・0G・0BB・0RB・0枚差の完全一致** を達成。
- 最終確認日: 2027-01-02
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2027-01-02（Eスペース篠栗式 新規本実装・専用店舗設定新設・全96機種対象補完・調査レポートおよび毎月6日AT特化タブ追加）
- `apps/web/lib/store-common-logics/espace-sasaguri.js` へ `Eスペース篠栗式`（`espace-sasaguri`、`windowDays: 7`, `historyWindowDays: 90`, `gapResetDays: 14`）を独立実装し、`HUNT_SCORE_STORE_CONFIGS` へ `espace-sasaguri`（`storeNames: ["Eスペース篠栗店", "Eスペース篠栗", "Ｅスペース篠栗店", "Ｅスペース篠栗"]`, `defaultLogicKey: "espace-sasaguri"`, `resetHistoryGapDays: 14`）を新規登録した（既存汎用 `apark` 定義はテスト互換のため保持）。
- `ESPACE_SASAGURI_TARGET_MACHINES` を `APARK_KASUGA_TARGET_MACHINES` ベース＋旧期未解決12機種（`ファミスタ回胴版！！`, `パチスロハイパーラッシュ`, `もっと！クレアの秘宝伝　女神の歌声と太陽の子供達`, `桃太郎電鉄～パチスロも定番！～`, `L聖闘士星矢 海皇覚醒 CUSTOM EDITION`, `L主役は銭形４`, `てぃだどんどん`, `S台数あわせ`, `スマート沖スロ 超華祭`, `L緑ドンVIVA南米情熱編`, `L ToLOVEるダークネスS 6`, `L南国育ち`）で構成し、全96機種を漏れなく網羅した（未解決0件）。
- `MIGRATED_STORE_DEFAULT_LOGIC_KEYS` へ `espace-sasaguri` を追加（計39件）し、`HUNT_SCORE_CACHE_VERSION` を `25` へ更新した。
- 店舗調査レポート（`apps/web/lib/store-reports/espace-sasaguri.js`・総評ランク `overallRank: "moderate"`［🍀ぼちぼち・条件付き］・`jugglerHot: false`・登録と一致する実態特定日6のつく日＋案Aパターン1独立特化タブ `毎月6日（AT特化）`［主力AT7機種：15営業日1位 111.07%］・狙い台1位＆2位実測値を主力18機種・4分野全行へ直接完備・差枚／勝率表記ゼロ・店頭抽選09:45開始［会員カード不要］と並び人数目安掲載）を追加して全39店舗体制（狙い台2位付き37店舗・🍀ぼちぼち6店舗）とした。
