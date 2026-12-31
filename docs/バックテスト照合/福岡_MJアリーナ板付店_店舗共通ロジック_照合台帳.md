# 福岡_MJアリーナ板付店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: MJアリーナ板付店
- 対象: 店舗共通ロジック
- ロジック名: MJアリーナ板付式（`mj-arena-itazuke`） ※既存 `mj-itazuke-neo-aim` は仕様通り維持
- 検証回答ログ: あり（`local_data/suzaku_loop/results/store-fea79707ee29_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/MJアリーナ板付店/店舗共通_Webアプリバックテスト_20261231.md`）
- 照合状態: 照合済み
- 主な差分: なし（ジャグラー7機種合算 `3,580件 / 10,927,788G / +443,660枚 / 101.35% / RB 1/320.1`・主力AT5機種合算 `2,379件 / 8,055,897G / +366,521枚 / 101.52%` すべて1G・1回・1枚差 `0` 完全一致）
- 最終確認日: 2026-12-31
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2026-12-31（MJアリーナ板付式 実装・既定差し替え）
- 店舗既定の共通ロジックを `apark` から新設の `MJアリーナ板付式`（`mj-arena-itazuke`）へ変更し、店舗名表記揺れ（`MJアリーナ板付`／`MJアリーナ板付店`）を統一した。既存ネオアイム専用 `mj-itazuke-neo-aim` は仕様通り維持している。
- 実装本体を `apps/web/lib/store-common-logics/mj-arena-itazuke.js` に切り出し、ジャグラー系（7日凹み・3日凹み・負け日数・連敗・7日合算重さ・前日出玉リセット）・AT/沖ドキ系（直近90暦日の荒さ倍率換算によるボラ正規化凹み・連敗・返済未完・前日大勝ちリセット）・非ジャグAタイプ系へ自動分岐する設計と14暦日超空白リセット・0G除外を構築した。
- 本番公式経路（`buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail`, `combineAimJuggler: false, combineHanabi: false`）でジャグラー7機種・主力AT5機種の1G・1回・1枚完全一致を確認し、`apps/web/test/mj-arena-itazuke.test.js` および `npm test`・`npm run build` 通過を確認した。
