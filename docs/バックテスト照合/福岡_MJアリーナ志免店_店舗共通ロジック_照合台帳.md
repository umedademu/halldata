# 福岡_MJアリーナ志免店_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: MJアリーナ志免店
- 対象: 店舗共通ロジック
- ロジック名: MJアリーナ志免式（`mj-arena-shime`）
- 検証回答ログ: あり（`local_data/suzaku_loop/results/store-5e2b4d9d9b6b_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/MJアリーナ志免店/店舗共通_Webアプリバックテスト_20261231.md`）
- 照合状態: 照合済み
- 主な差分: なし（ジャグラー7機種合算 `3,547件 / 9,699,798G / +454,812枚 / 101.56% / RB 1/319.5`・カバネリ海門決戦 `268件 / 103.13%` が `0.00pt` 完全一致、ネオアイム `101.70%`・AT7機種 `102.76%` も仕様値と一致）
- 最終確認日: 2026-12-31
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2026-12-31（MJアリーナ志免式 新設・専用店舗設定追加・10暦日超空白リセット・静的対象補完）
- 専用店舗設定を `HUNT_SCORE_STORE_CONFIGS` へ追加し、既定ロジックを `MJアリーナ志免式`（`mj-arena-shime`）・`resetHistoryGapDays: 10` へ設定した。あわせて未登録だった `L戦国乙女5 業火を穿つ宿焔の双刃`・`スマスロ獣王` を静的対象リストへ補完した。
- 実装本体を `apps/web/lib/store-common-logics/mj-arena-shime.js` へ独立実装し、標準Aタイプ（ジャグラー・ハナビ：多窓凹み・連敗・負け率・低稼働微調整・大勝ちブレーキ）、スマスロAT（直近90暦日の機種RBベースライン比＋28/7日凹み＋AT限定角2優遇空間配置）、沖スロ（短期1〜7日凹み・連敗）の3モード自動分岐と10暦日超空白リセット・0G除外・小数第1位タイブレークを構築した。
- 本番公式経路（`buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail`, `combineAimJuggler: false, combineHanabi: false`）でジャグラー7機種・カバネリ海門決戦・ネオアイム・AT7機種の一致を確認し、`apps/web/test/mj-arena-shime.test.js` および `npm test`・`npm run build` 通過を確認した。
