# 福岡_ベルエアMAX本城店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: ベルエアMAX本城店
- 対象: 店舗共通ロジック
- ロジック名: ベルエアMAX本城式（`belair-max-honjo`）
- ChatGPT回答ログ: なし（深掘り確定仕様ログ: `local_data/suzaku_loop/results/store-04bd5fb6c633_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/ベルエアMAX本城店/店舗共通_Webアプリバックテスト_20270102.md`）
- 照合状態: 照合済み
- 主な差分: 本実装 `apps/web/lib/store-common-logics/belair-max-honjo.js` による全111機種 `200,520 / 200,520行` の算出スコア（および本実装 `buildHuntScoreSnapshots` による主力17機種・全517営業日 `106,938 / 106,938行`）が完全一致（差分0）。さらに本実装 `buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail` による実差枚全294スライス（5分類［4分野＋主力17合算］＋主力個別17機種 × 全期間/未知新規 × 全日/特定日3・9/通常日 × ベース/1位/2位）および差枚全0期（`26/12/27〜26/12/30`）ジャグラー1位・2位すべてで **0件・0G・0BB・0RB・0枚差の完全一致** を達成。
- 最終確認日: 2027-01-02
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2027-01-02（ベルエアMAX本城式 新規上書き本実装・全111機種対象補完・調査レポート追加）
- `apps/web/lib/store-common-logics/belair-max-honjo.js` へ `ベルエアMAX本城式`（`belair-max-honjo`、`windowDays: 7`, `historyWindowDays: 90`, `gapResetDays: 10`）を独立実装し、`HUNT_SCORE_STORE_CONFIGS` へ専用店舗設定 `belair-max-honjo`（`defaultLogicKey: "belair-max-honjo"`, `resetHistoryGapDays: 10`）を新規追加した（既存汎用 `apark` 定義はテスト互換のため保持）。
- `BELAIR_MAX_HONJO_TARGET_MACHINES` を `APARK_KASUGA_TARGET_MACHINES` ベース＋旧期未解決17機種へ拡充し、全111機種を漏れなく網羅した（対象機種未登録漏れ 0件、既存個別評価・他店誤割当 0件）。
- ホールコンの直近7営業日ローリング出玉率ワースト返済法則（`d_1_7: -39.96σ`・翌日RB `-44.18σ`・店休挟み厳密7営業日 `-27.66σ`）に基づく単一物理連続式（`deficitRate7 = -ΣeffDiff / (ΣeffGames + 6000)`・因果90暦日機種別RMSボラスケール自動正規化・`0.0〜99.9` の0.1点刻み・100点カンスト `0.00%`・`huntScoreSortValue` 小数順位付け）＋10暦日超空白リセット（`26/09/02→09/16` の14暦日空白を厳密大なり判定 `gapDays > 10` で100%遮断）＋真の移設自動検知（`overlap < 0.5` のみリセットし、マイジャグラーV・カバネリ海門決戦の居座り減台は履歴保護）＋台番不在停止＋勝敗符号期／差枚0期ハイブリッドフォールバックを本実装（固定台番優遇ゼロ・特定日直接加点ゼロ・空間配置なし）。あわせて `apps/web/lib/machine-difference.js` から `readBonusDifferenceValue` を公開し、ボーナス差枚ルール非保持のRB系機種（`スマスロ タコスロ` 等）が勝敗符号期・差枚0期に `0` / `±1` を誤取得せずBB/RB残差フォールバックへ正確に遷移するよう配線した。
- `MIGRATED_STORE_DEFAULT_LOGIC_KEYS` へ `belair-max-honjo` を追加（計37件）し、`HUNT_SCORE_CACHE_VERSION` を `23` へ更新した。
- 店舗調査レポート（`apps/web/lib/store-reports/belair-max-honjo.js`・総評ランク `overallRank: "top"`［🌈最優先・超優良］・登録と完全一致の実態特定日3・9のつく日一本［特化日タブなし］・狙い台1位＆2位実測値を主力17機種・4分野全行へ直接完備・勝率表記ゼロ・`26/12/08〜12/30` 実差枚非公開期は `実差枚なし`＋平均G数・RB確率で独立補足・店頭抽選09:40目安／公式LINE入場抽選と並び人数目安掲載）を追加して全37店舗体制（狙い台2位付き35店舗・🌈11店舗）とした。
