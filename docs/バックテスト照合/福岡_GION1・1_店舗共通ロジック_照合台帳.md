# 福岡_GION1・1_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: GION 1・1
- 対象: 店舗共通ロジック
- ロジック名: GION 1・1式（`gion-1-1-v1`）
- ChatGPT回答ログ: なし（深掘り確定仕様ログ: `local_data/suzaku_loop/results/store-0786001981b3_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/GION 1・1/店舗共通_Webアプリバックテスト_20270101.md`）
- 照合状態: 照合済み（更新停止中・再開待ち保守枠）
- 主な差分: 本実装 `apps/web/lib/hunt-score.js`（`buildHuntScoreSnapshots` 既定自動適用）＋ `apps/web/lib/hunt-backtest.js`（`buildHuntScoreBacktestDetail`）による全87機種 `65,659行` および **4分野＋主力32機種＋現役全50機種＋現役個別50機種 × 1位/2位 × 全期間/直近90日 × 全日/特定日1付/通常日＝全 672 / 672スライス** すべてで **0件・0G・0回・0枚差の完全一致**（Core32特定日1付 1位 `560件 / 3,808,267G / +593,153枚 / 105.19%`・2位 `559件 / 3,360,674G / +449,603枚 / 104.46%`、直近90日特定日 1位 `305件 / 1,984,431G / +312,573枚 / 105.25%`、JUG5特定日 1位 `110件 / 930,091G / +143,392枚 / 105.14% / RB 1/275.0`、MainAT14特定日 1位 `244件 / 1,644,651G / +339,257枚 / 106.88%`、Active50全日1位 `6,843件 / 23,412,278G / BB 126,015回 / RB 64,499回 / -46,127枚 / 99.93%`）。
- 最終確認日: 2027-01-01
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2027-01-01（GION 1・1式 新規実装・既定採用・対象機種補完・調査レポート追加）
- `apps/web/lib/store-common-logics/gion-1-1-v1.js` へ `GION 1・1式`（`gion-1-1-v1`、`windowDays: 7`, `historyWindowDays: 90`, `gapResetDays: 14`）を独立実装し、`HUNT_SCORE_STORE_CONFIGS` へ本店舗設定 `gion-1-1`（`storeNames: ["GION 1・1", "GION1・1", "GION 1.1", "GION1.1", "ＧＩＯＮ １・１", "ＧＩＯＮ１・１", "祇園1・1"]`, `targetMachines: APARK_KASUGA_TARGET_MACHINES`, `defaultLogicKey: "gion-1-1-v1"`, `resetHistoryGapDays: 14`）を新設した。
- 14暦日超空白の内部リセット・90暦日因果窓・RB系/非RB系ボラスケール自動調整・短期7日動的コア（0〜64点スムーズ飽和・導入3日以内上限48点・0G放置-7点・100.0点カンスト `0.00%`）＋全10末尾完全対称の因果的翌日暦日末尾一致（`+36点`・固定台番優遇ゼロ・特定日直接加点ゼロ・空間配置なし）・`huntScoreSortValue` 小数順位付けを備え、2025-10-29以降みんレポ更新停止中（サイトセブン非対応）の保守枠として更新再開初日から無汚染稼働できる構成とした。
- `OTHER_TARGET_MACHINES`（`APARK_KASUGA_TARGET_MACHINES`）へ未登録だった現役18機種（`LBパチスロ ヱヴァンゲリヲン～約束の扉～`・`L主役は銭形5`・`スマスロ ドルアーガの塔` を含む全50/50現役機種網羅）を安全に補完し、`MIGRATED_STORE_DEFAULT_LOGIC_KEYS` への `gion-1-1-v1` 追加および `HUNT_SCORE_CACHE_VERSION` の `17` 更新を実施した。
- 店舗調査レポート（`apps/web/lib/store-reports/gion-1-1.js`・`反映済み・更新停止中` 保守枠明記・SアイムジャグラーEX 6台欠落注記・狙い台1位＆2位実測値を主力32機種・4分野全行へ完備・特定日1のつく日と通常日の完全分離）を追加して全31店舗体制（狙い台2位付き29店舗）とし、単体テスト（`apps/web/test/gion-1-1-v1.test.js`・`store-investigation-report.test.js`・`hunt-score-logic-selection.test.js` を含む全テスト）および `npm run build` の全通過を確認した。
