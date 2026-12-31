import assert from "node:assert/strict";
import test from "node:test";

import {
  getStoreInvestigationReport,
  hasStoreInvestigationReport,
  listStoreInvestigationReports,
} from "../lib/store-reports/index.js";

test("試験掲載中の店舗調査レポートはワンダーランド百年橋店のみ取得できる", () => {
  const reports = listStoreInvestigationReports();
  assert.equal(reports.length, 1);
  assert.equal(reports[0].storeId, "store-865896c003d2");
  assert.equal(reports[0].storeName, "ワンダーランド百年橋店");

  const byId = getStoreInvestigationReport({ id: "store-865896c003d2" });
  const byName = getStoreInvestigationReport({ storeName: "ワンダーランド百年橋店" });
  const byString = getStoreInvestigationReport("store-865896c003d2");

  assert.ok(byId);
  assert.equal(byId, byName);
  assert.equal(byId, byString);
  assert.equal(hasStoreInvestigationReport({ id: "store-865896c003d2" }), true);

  assert.equal(getStoreInvestigationReport({ id: "store-other", storeName: "Aパーク春日店" }), null);
  assert.equal(hasStoreInvestigationReport({ id: "store-other", storeName: "ワンダーランド南ヶ丘店" }), false);
});

test("ワンダーランド百年橋店レポートは特定日・通常日とも主力18機種・サンプル件数・RB確率を網羅している", () => {
  const report = getStoreInvestigationReport("store-865896c003d2");
  assert.ok(report);
  assert.equal(report.quickCards.length, 4);

  for (const section of [report.eventDaySection, report.normalDaySection]) {
    const allMachines = section.machineGroups.flatMap((group) => group.machines);
    assert.equal(allMachines.length, 18);

    for (const machine of allMachines) {
      assert.match(machine.baseSamples, /日/);
      assert.match(machine.nextSamples, /件/);
      assert.match(machine.recentSamples, /件/);
    }

    // ジャグラー・沖スロ・その他AタイプはすべてRB確率を含むこと
    const rbRequiredGroups = section.machineGroups.filter(
      (group) => !group.groupTitle.includes("スマスロ・AT"),
    );
    assert.equal(rbRequiredGroups.length, 3);
    for (const group of rbRequiredGroups) {
      for (const machine of group.machines) {
        assert.match(machine.baseDetail, /RB 1\//);
        assert.match(machine.nextDetail, /RB 1\//);
        assert.match(machine.recentDetail, /RB 1\//);
      }
    }
  }

  // 新ハナビの10件未満内訳に少数参考表示があること
  const shinHanabiEvent = report.eventDaySection.machineGroups
    .flatMap((group) => group.machines)
    .find((machine) => machine.name === "新ハナビ");
  assert.ok(shinHanabiEvent);
  assert.match(shinHanabiEvent.daySplit, /少数参考/);
  assert.equal(shinHanabiEvent.hasSmallSampleWarning, true);
});
