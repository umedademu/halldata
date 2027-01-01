# 福岡_BOOM天神本店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: BOOM天神本店
- 対象: 店舗共通ロジック
- ロジック名: BOOM天神式v2（`boom-tenjin-v2`）
- ChatGPT回答ログ: なし（深掘り確定仕様ログ: `local_data/suzaku_loop/results/store-6fb7fbd87026_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/BOOM天神本店/店舗共通_Webアプリバックテスト_20270101.md`）
- 照合状態: 照合済み
- 主な差分: 本実装 `apps/web/lib/hunt-score.js`（`buildHuntScoreSnapshots` 既定自動適用）＋ `apps/web/lib/hunt-backtest.js`（`buildHuntScoreBacktestDetail`）による全168機種 `150,575行` および **4分野＋主力18機種合計＋主力個別18機種 × 1位/2位 × 3期間（全期間・未知新規・直近90日） × 3日区分（全日・特定日3/8のつく日・通常日）＝全 414 / 414スライス** すべてで **0件・0G・0BB・0RB・0枚差の完全一致**（Main18特定日3・8付 1位 `1,691件 / 7,057,720G / +267,554枚 / 101.26%`・2位 `1,692件 / 6,766,922G / +63,046枚 / 100.31%`、未知新規特定日21日 1位 `376件 / 1,589,626G / +97,569枚 / 102.05%`、JUG6特定日 1位 `675件 / 2,995,877G / +169,730枚 / 101.89% / RB 1/321.2`・未知新規 `126件 / 749,311G / +81,694枚 / 103.63% / RB 1/309.8`、MainAT8 8のつく日 1位 `304件 / 1,520,746G / +249,873枚 / 105.48%`、Main18全日1位 `8,011件 / 23,321,447G / BB 60,767回 / RB 55,355回 / -361,191枚 / 99.48%`）。
- 最終確認日: 2027-01-01
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2027-01-01（BOOM天神式v2 上書き本実装・旧崩壊機種別の自動適用整理・調査レポート追加）
- `apps/web/lib/store-common-logics/boom-tenjin-v2.js` へ `BOOM天神式v2`（`boom-tenjin-v2`、`windowDays: 7`, `historyWindowDays: 90`, `gapResetDays: 14`）を独立実装し、`HUNT_SCORE_STORE_CONFIGS` の `boom-tenjin` 店舗設定を `targetMachines: APARK_KASUGA_TARGET_MACHINES`, `defaultLogicKey: "boom-tenjin-v2"`, `resetHistoryGapDays: 14` へ上書き刷新した（旧 `boom-tenjin` 定義は過去互換のため保持）。
- 14暦日超空白・移設自動リセット内蔵の90暦日因果窓＋RB系(`vs=1.0`)/非RB系(因果90日ボラスケール)自動調整＋6項目対称スムーズtanh合成（7日差枚凹み24・14日差枚凹み10・7日最大差枚28・7日平滑合算凹み18・前日平滑合算凹み12・7日負け率8＝計100、履歴ランプ・0.1点単位 `0.0〜99.0`・100点カンスト `0.00%`）・`huntScoreSortValue` 小数順位付けを本実装（固定台番優遇ゼロ・特定日直接加点ゼロ・空間配置なし）。
- 未知新規期間での崩壊を確認した旧機種別評価（`apps/web/lib/machine-evaluation.js` の `boom-tenjin-my`・`boom-tenjin-neo-aim` / `-normal` / `-event`）の自動既定適用および日別専用自動適用を安全解除し、店舗共通方式1本へ統一した。あわせて `MIGRATED_STORE_DEFAULT_LOGIC_KEYS` へ `boom-tenjin-v2` を追加（計34件）し、`HUNT_SCORE_CACHE_VERSION` を `18` へ更新した。
- 店舗調査レポート（`apps/web/lib/store-reports/boom-tenjin.js`・実態の特定日3・8のつく日一本化＆3の日/8の日役割分担・狙い台1位＆2位実測値を主力18機種・4分野全行へ直接完備・朝の店頭抽選と並び人数目安掲載）を追加して全32店舗体制（狙い台2位付き30店舗）とし、全207テストおよび `npm run build` の完全通過を確認した。
