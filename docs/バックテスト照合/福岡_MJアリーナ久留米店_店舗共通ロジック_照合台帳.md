# 福岡_MJアリーナ久留米店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: MJアリーナ久留米店
- 対象: 店舗共通ロジック
- ロジック名: MJアリーナ久留米式（`mj-arena-kurume`）
- ChatGPT回答ログ: なし（深掘り確定仕様ログ: `local_data/suzaku_loop/results/store-c2d69a036259_deep.md`／参考: 旧個別6機種の2026-06-09議事録は `docs/ChatGPT議事録/福岡/MJアリーナ久留米/` 配下に履歴保持）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/MJアリーナ久留米/店舗共通_Webアプリバックテスト_20270101.md`）
- 照合状態: 照合済み
- 主な差分: 本実装 `apps/web/lib/store-common-logics/mj-arena-kurume.js` による全74機種 `81,971 / 81,971行` の算出スコアが完全一致（差分0）。さらに本実装 `buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail` による全396スライス（4分野＋主力17合算＋主力個別17機種 × 1位/2位 × 全期間/未知新規/直近90日 × 全日/特定日0・5・8/通常日）すべてで **0件・0G・0BB・0RB・0枚差の完全一致** を達成。
- 最終確認日: 2027-01-01
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2027-01-01（MJアリーナ久留米式 新規上書き本実装・旧機種別6方式の自動適用解除・調査レポート追加）
- `apps/web/lib/store-common-logics/mj-arena-kurume.js` へ `MJアリーナ久留米式`（`mj-arena-kurume`、`windowDays: 7`, `historyWindowDays: 90`, `gapResetDays: 14`）を独立実装し、`HUNT_SCORE_STORE_CONFIGS` の `mj-arena-kurume` 店舗設定を `defaultLogicKey: "mj-arena-kurume"`, `resetHistoryGapDays: 14` へ上書き刷新した（既存汎用 `apark` 定義はテスト互換のため保持）。
- `MJ_ARENA_KURUME_TARGET_MACHINES` を `APARK_KASUGA_TARGET_MACHINES` ベース＋旧期未解決8機種へ拡充し、未登録漏れだった主力13機種（`ジャグラーガールズSS`・`ウルトラミラクルジャグラー`・主力AT8機種・沖スロ2機種・`新ハナビ`）および旧期8機種を含む全74機種を漏れなく網羅した（対象機種未登録漏れ 0件）。
- ホールコンのちょうど4週間（28暦日）累積返済法則に基づく5要素連続モデル（`d28s` 28点・`a28s` 16点・`a14s` 10点・`ld28` 5点・連続マイナス `streak` 5点・履歴立ち上がり係数 `ramp`）＋因果90暦日機種別RMSボラスケール自動正規化＋14暦日超空白リセット＆移設自動検知（Jaccard<0.5）＆台番不在停止＋0.1点刻み `0.0〜99.0`・100点カンスト `0.00%`・`huntScoreSortValue` 小数順位付けを本実装（固定台番優遇ゼロ・特定日直接加点ゼロ・空間配置なし）。
- 未知新規期間に劣化・崩壊・撤去を確認した旧機種別評価6方式（`apps/web/lib/machine-evaluation.js` の `mj-kurume-neo-aim` / `mj-kurume-aim` / `mj-kurume-gogo` / `mj-kurume-girls` / `mj-kurume-funky` / `mj-kurume-my`）の自動既定適用を安全解除し、店舗共通方式1本へ統一した。あわせて `MIGRATED_STORE_DEFAULT_LOGIC_KEYS` へ `mj-arena-kurume` を追加（計35件）し、`HUNT_SCORE_CACHE_VERSION` を `21` へ更新した。
- 店舗調査レポート（`apps/web/lib/store-reports/mj-arena-kurume.js`・総評ランク `overallRank: "strong"`［🔥優良・主力］・未登録0のつく日補完後の実態特定日0/5/8のつく日一本化＆役割分担・直近推移＆店休明け注記・狙い台1位＆2位実測値を主力17機種・4分野全行へ直接完備・朝の店頭抽選と並び人数目安掲載）を追加して全35店舗体制（狙い台2位付き33店舗・🔥12店舗）とした。
