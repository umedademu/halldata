# 福岡_プラザ本店II_店舗共通ロジック_照合台帳

- 地域: 福岡
- 店舗名: プラザ本店II
- 対象: 店舗共通ロジック（＋旧ネオアイム専用既定解除・静的対象補完）
- ロジック名: プラザ本店II式（`plaza-honten-ii`） ※旧既定 `apark`・旧ネオアイム専用 `plaza-honten-ii-neo-aim` 定義自体は互換維持
- 検証回答ログ: あり（`local_data/suzaku_loop/results/store-fb750ebf992a_deep.md`）
- Webアプリ実測ログ: あり（`docs/ChatGPT議事録/福岡/プラザ本店II/店舗共通_Webアプリバックテスト_20261231.md`）
- 照合状態: 照合済み
- 主な差分: なし（ジャグラー現行3機種 `1,568件 / 7,237,964G / +124,814枚 / 100.57% / RB 1/332.0`・沖ドキ30φ3兄弟 `1,760件 / 11,087,854G / +408,222枚 / 101.23%`・L東京喰種 `587件 / 4,121,597G / +190,593枚 / 101.54%` すべて差 `0.00pt` 完全一致）
- 最終確認日: 2026-12-31
- 最終コミット: 今回の実装コミット

## 照合メモ

### 2026-12-31（プラザ本店II式 実装・既定設定・崩壊旧ネオアイム既定解除・静的対象漏れ補完）
- 店舗既定の共通ロジックを `apark` から新設の `プラザ本店II式`（`plaza-honten-ii`）へ変更し、一括 `resetHistoryDates` から `resetHistoryGapDays: 14` へ刷新した。あわせて未登録だった現行主力機種（`チバリヨ2`・`戦国コレクション6`・`スマスロ魔女と野獣`・`L牙狼 闇を照らす者` 等）を静的対象リストへ補完した。
- 実装本体を `apps/web/lib/store-common-logics/plaza-honten-ii.js` へ切り出し、ジャグラー系（低露出返済型）・沖ドキ30φ/チバリヨ系（高稼働ボラ正規化凹み＋BB引き弱返済）・AT/ハナハナ/その他Aタイプ系（純AT限定の前日初当たり良好不発加点）の3モード自動分岐と直近60暦日ベースライン・14日空白リセット・小数タイブレークを構築した。
- 未知期間で過学習崩壊していた旧 `plaza-honten-ii-neo-aim` の既定割当を解除し、`プラザ本店II式` へ一本化した（旧ロジック定義自体は互換維持）。
- 本番公式経路（`buildHuntScoreSnapshots` + `buildHuntScoreBacktestDetail`, `combineAimJuggler: false, combineHanabi: false`）でジャグラー3機種・沖ドキ3兄弟・L東京喰種の完全一致を確認し、`apps/web/test/plaza-honten-ii.test.js` および `npm test`・`npm run build` 通過を確認した。
