from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
import random
import re
import sys
import time
from typing import Any
from urllib.parse import urlsplit

import requests


GUI_DIR = Path(__file__).resolve().parent
ROOT_DIR = GUI_DIR.parents[1]
if str(GUI_DIR) not in sys.path:
    sys.path.insert(0, str(GUI_DIR))

from data_persistence import HistoryPersistenceService  # noqa: E402
from minrepo_scraper import (  # noqa: E402
    MachineDataset,
    MachineHistoryContext,
    MachineHistoryResult,
    MachineListResult,
    MinRepoScraper,
    ScraperAccessError,
    ScraperError,
    StoreDatePage,
    normalize_text,
)
from r2_storage import R2JsonStorage  # noqa: E402
from web_data_export import build_store_id  # noqa: E402


JST = timezone(timedelta(hours=9))
SCHEDULED_FETCH_VERSION = 1
SCHEDULED_FETCH_CONFIG_KEY = "scheduled-fetch/config.json"
SCHEDULED_FETCH_STATUS_KEY = "scheduled-fetch/status.json"
DEFAULT_SCHEDULE_TIME = "01:00"
DEFAULT_MAX_DAYS_PER_STORE = 7
DEFAULT_MIN_DELAY_SECONDS = 2.0
DEFAULT_MAX_DELAY_SECONDS = 4.0
EXCLUDED_MACHINE_NAMES = ["マイジャグラーVI"]
EXCLUDED_MACHINE_NAME_KEYS = {normalize_text(name) for name in EXCLUDED_MACHINE_NAMES}
BLOCK_HTML_MARKERS = (
    "cf-browser-verification",
    "cf-challenge",
    "challenge-platform",
    "attention required! | cloudflare",
    "just a moment...",
    "g-recaptcha",
    "h-captcha",
    "cf-turnstile",
    "verify you are human",
)


class AccessBlockedError(RuntimeError):
    """相手サイトのアクセス制限・人間確認を検知した際に即時停止するための例外。"""


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def is_minrepo_url(url: str) -> bool:
    host = urlsplit(str(url or "").strip()).netloc.lower()
    return host in {"min-repo.com", "www.min-repo.com"}


def _contains_block_marker(html: str) -> bool:
    lowered = str(html or "").lower()
    return any(marker in lowered for marker in BLOCK_HTML_MARKERS)


class PacedMinRepoScraper(MinRepoScraper):
    """1リクエストごとに必ず2〜4秒程度の揺らぎ休止を挟み、ブロック時は即中断するスクレイパー。"""

    def __init__(
        self,
        *,
        min_delay_seconds: float = DEFAULT_MIN_DELAY_SECONDS,
        max_delay_seconds: float = DEFAULT_MAX_DELAY_SECONDS,
    ) -> None:
        super().__init__()
        self.min_delay_seconds = max(2.0, float(min_delay_seconds))
        self.max_delay_seconds = max(self.min_delay_seconds, float(max_delay_seconds))
        self.request_count = 0

    def _sleep_before_request(self) -> None:
        if self.request_count > 0:
            pause = random.uniform(self.min_delay_seconds, self.max_delay_seconds)
            time.sleep(pause)
        self.request_count += 1

    def fetch_html(self, url: str, referer: str | None = None) -> str:
        self._sleep_before_request()
        try:
            html = super().fetch_html(url, referer=referer)
        except ScraperAccessError as exc:
            raise AccessBlockedError(f"アクセス制限を検知しました: {exc}") from exc
        except requests.HTTPError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            if status_code in {403, 429, 503}:
                raise AccessBlockedError(
                    f"HTTP {status_code} を検知したため中断します ({url})"
                ) from exc
            raise

        if _contains_block_marker(html):
            raise AccessBlockedError(
                f"人間確認またはアクセス制限画面を検知したため中断します ({url})"
            )
        return html


def build_index_lookup(index_payload: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    lookup: dict[str, dict[str, Any]] = {}
    stores = index_payload.get("stores", []) if isinstance(index_payload, dict) else []
    for entry in stores:
        if not isinstance(entry, dict):
            continue
        store_id = str(entry.get("id", "")).strip()
        if store_id:
            lookup[store_id] = entry
        for legacy_id in entry.get("legacyIds") or []:
            legacy_text = str(legacy_id or "").strip()
            if legacy_text and legacy_text not in lookup:
                lookup[legacy_text] = entry
    return lookup


def select_new_date_pages(
    date_pages: list[StoreDatePage],
    *,
    previous_latest_date: str,
    today_jst_text: str,
    max_days: int,
) -> list[StoreDatePage]:
    deduped_by_date: dict[str, StoreDatePage] = {}
    for page in date_pages:
        target_date = str(page.target_date or "").strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", target_date):
            continue
        if target_date > today_jst_text:
            continue
        if previous_latest_date and target_date <= previous_latest_date:
            continue
        deduped_by_date[target_date] = page

    sorted_pages = [deduped_by_date[key] for key in sorted(deduped_by_date.keys())]
    if not previous_latest_date:
        limit = max(1, min(max_days, 3))
        return sorted_pages[-limit:]
    return sorted_pages[: max(1, max_days)]


def fetch_day_datasets(
    scraper: PacedMinRepoScraper,
    context: MachineHistoryContext,
    date_page: StoreDatePage,
    *,
    min_machine_slot_count: int = 2,
) -> tuple[list[MachineDataset], str]:
    """まず ?kishu=all 一括取得を試し、BB/RB欠落等の場合のみ2台以上機種を直列個別取得する。"""
    try:
        all_result = scraper.fetch_all_machines_from_all_page_for_date_page(
            context=context,
            date_page=date_page,
            exclude_machine_names=EXCLUDED_MACHINE_NAMES,
            min_machine_slot_count=min_machine_slot_count,
            require_bonus_columns=True,
        )
        if all_result.datasets:
            return all_result.datasets, "all_page"
    except AccessBlockedError:
        raise
    except ScraperAccessError as exc:
        raise AccessBlockedError(str(exc)) from exc
    except ScraperError as all_exc:
        print(
            f"  [{date_page.target_date}] 全台一覧取得を個別取得へフォールバック: {all_exc}",
            flush=True,
        )

    try:
        _, machine_entries = scraper._load_machine_entries_from_date_page(date_page)
    except AccessBlockedError:
        raise
    except ScraperAccessError as exc:
        raise AccessBlockedError(str(exc)) from exc
    except ScraperError as date_exc:
        print(
            f"  [{date_page.target_date}] 日付ページ未公開または台データなしのためスキップ: {date_exc}",
            flush=True,
        )
        return [], "unready"

    target_entries = [
        entry
        for entry in machine_entries
        if int(entry.machine_count or 0) >= min_machine_slot_count
        and normalize_text(entry.name) not in EXCLUDED_MACHINE_NAME_KEYS
    ]
    if not target_entries:
        return [], "empty"

    machine_list = MachineListResult(
        store_name=context.store_name,
        store_url=context.store_url,
        target_date=date_page.target_date,
        date_url=date_page.date_url,
        machine_entries=machine_entries,
    )

    datasets: list[MachineDataset] = []
    for entry in target_entries:
        try:
            dataset = scraper.fetch_machine_dataset_from_entry(machine_list, entry)
        except AccessBlockedError:
            raise
        except ScraperAccessError as exc:
            raise AccessBlockedError(str(exc)) from exc
        except ScraperError:
            continue
        if len(dataset.rows) >= min_machine_slot_count:
            datasets.append(dataset)

    return datasets, "per_machine"


def process_single_store(
    *,
    scraper: PacedMinRepoScraper,
    persistence: HistoryPersistenceService,
    store_id: str,
    entry: dict[str, Any] | None,
    today_jst_text: str,
    max_days_per_store: int,
    dry_run: bool,
) -> dict[str, Any]:
    if entry is None:
        return {
            "storeId": store_id,
            "storeName": store_id,
            "status": "skipped",
            "previousLatestDate": "",
            "latestDate": "",
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": "index.json に店舗が見つかりませんでした。",
        }

    store_name = str(entry.get("storeName", "")).strip() or store_id
    store_url = str(entry.get("storeUrl", "")).strip()
    previous_latest_date = str(entry.get("latestDate", "")).strip()
    canonical_store_id = str(entry.get("id", "")).strip() or store_id

    if not is_minrepo_url(store_url):
        return {
            "storeId": canonical_store_id,
            "storeName": store_name,
            "status": "skipped",
            "previousLatestDate": previous_latest_date,
            "latestDate": previous_latest_date,
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": "みんレポ以外の取得元店舗のためスキップしました。",
        }

    computed_store_id = build_store_id(store_name, store_url)
    if computed_store_id != canonical_store_id:
        print(
            f"[WARN] {store_name}: storeId={canonical_store_id} (build_store_id={computed_store_id})",
            flush=True,
        )

    if dry_run:
        return {
            "storeId": canonical_store_id,
            "storeName": store_name,
            "status": "up_to_date",
            "previousLatestDate": previous_latest_date,
            "latestDate": previous_latest_date,
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": f"dry-run確認OK ({store_url})",
        }

    _, store_soup = scraper._load_store_page(store_url)
    all_date_pages = scraper._collect_store_date_pages(store_soup, store_url)
    candidate_pages = select_new_date_pages(
        all_date_pages,
        previous_latest_date=previous_latest_date,
        today_jst_text=today_jst_text,
        max_days=max_days_per_store,
    )

    if not candidate_pages:
        return {
            "storeId": canonical_store_id,
            "storeName": store_name,
            "status": "up_to_date",
            "previousLatestDate": previous_latest_date,
            "latestDate": previous_latest_date,
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": "新しい営業日データはありませんでした。",
        }

    context = MachineHistoryContext(
        store_name=store_name,
        store_url=store_url,
        start_date=candidate_pages[0].target_date,
        end_date=candidate_pages[-1].target_date,
        date_pages=candidate_pages,
    )

    collected_datasets: list[MachineDataset] = []
    collected_date_pages: list[StoreDatePage] = []
    added_dates: list[str] = []
    modes_used: set[str] = set()

    for date_page in candidate_pages:
        day_datasets, mode = fetch_day_datasets(
            scraper=scraper,
            context=context,
            date_page=date_page,
            min_machine_slot_count=2,
        )
        if not day_datasets:
            continue
        collected_datasets.extend(day_datasets)
        collected_date_pages.append(date_page)
        added_dates.append(date_page.target_date)
        modes_used.add(mode)

    if not collected_datasets:
        return {
            "storeId": canonical_store_id,
            "storeName": store_name,
            "status": "up_to_date",
            "previousLatestDate": previous_latest_date,
            "latestDate": previous_latest_date,
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": f"候補日 {', '.join(page.target_date for page in candidate_pages)} はまだ台データが公開されていませんでした。",
        }

    history_result = MachineHistoryResult(
        store_name=store_name,
        store_url=store_url,
        start_date=collected_date_pages[0].target_date,
        end_date=collected_date_pages[-1].target_date,
        date_pages=collected_date_pages,
        datasets=collected_datasets,
    )
    persistence_summary = persistence.save_history_result(history_result, full_day=True)
    if persistence_summary.has_errors:
        return {
            "storeId": canonical_store_id,
            "storeName": store_name,
            "status": "failed",
            "previousLatestDate": previous_latest_date,
            "latestDate": previous_latest_date,
            "daysAdded": 0,
            "recordsAdded": 0,
            "addedDates": [],
            "message": " / ".join(persistence_summary.messages),
        }

    records_added = sum(len(dataset.rows) for dataset in collected_datasets)
    new_latest_date = max([previous_latest_date, *added_dates]) if previous_latest_date else max(added_dates)
    mode_label = "全台一覧" if modes_used == {"all_page"} else "個別併用"
    return {
        "storeId": canonical_store_id,
        "storeName": store_name,
        "status": "updated",
        "previousLatestDate": previous_latest_date,
        "latestDate": new_latest_date,
        "daysAdded": len(added_dates),
        "recordsAdded": records_added,
        "addedDates": added_dates,
        "message": f"{', '.join(added_dates)} を保存（{len(collected_datasets)}機種・{records_added}台・{mode_label}）",
    }


def write_status_safely(r2_storage: R2JsonStorage, status_payload: dict[str, Any]) -> None:
    try:
        r2_storage.write_json(
            SCHEDULED_FETCH_STATUS_KEY,
            status_payload,
            cache_control="no-store",
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[WARN] status.json のR2保存に失敗しました: {exc}", flush=True)


def run_scheduled_fetch(
    *,
    dry_run: bool = False,
    force: bool = False,
    max_days_per_store: int = DEFAULT_MAX_DAYS_PER_STORE,
    only_store_ids: list[str] | None = None,
    min_delay_seconds: float = DEFAULT_MIN_DELAY_SECONDS,
    max_delay_seconds: float = DEFAULT_MAX_DELAY_SECONDS,
) -> dict[str, Any]:
    started_at = now_utc_iso()
    today_jst_text = datetime.now(JST).strftime("%Y-%m-%d")

    r2_storage = R2JsonStorage.from_environment(ROOT_DIR)
    if not r2_storage.is_configured:
        raise RuntimeError(".env.local に R2 の接続情報が設定されていません。")

    config = r2_storage.read_json(SCHEDULED_FETCH_CONFIG_KEY) or {}
    enabled = config.get("enabled", True) is not False
    schedule_time = str(config.get("scheduleTime") or DEFAULT_SCHEDULE_TIME).strip() or DEFAULT_SCHEDULE_TIME
    configured_store_ids = [
        str(item or "").strip()
        for item in (config.get("storeIds") if isinstance(config.get("storeIds"), list) else [])
        if str(item or "").strip()
    ]
    if only_store_ids:
        filter_set = {str(item or "").strip() for item in only_store_ids if str(item or "").strip()}
        target_store_ids = [sid for sid in configured_store_ids if sid in filter_set]
    else:
        target_store_ids = configured_store_ids

    if not enabled and not force:
        status_payload = {
            "version": SCHEDULED_FETCH_VERSION,
            "status": "paused",
            "startedAt": started_at,
            "finishedAt": now_utc_iso(),
            "scheduleTime": schedule_time,
            "totalStores": len(target_store_ids),
            "updatedStores": 0,
            "upToDateStores": 0,
            "skippedStores": len(target_store_ids),
            "failedStores": 0,
            "totalDaysAdded": 0,
            "totalRecordsAdded": 0,
            "message": "定期取得は現在一時停止に設定されているため実行をスキップしました。",
            "storeResults": [],
        }
        print(status_payload["message"], flush=True)
        if not dry_run:
            write_status_safely(r2_storage, status_payload)
        return status_payload

    index_payload = r2_storage.read_json("index.json")
    index_lookup = build_index_lookup(index_payload)
    persistence = HistoryPersistenceService(root_dir=ROOT_DIR, r2_storage=r2_storage)
    scraper = PacedMinRepoScraper(
        min_delay_seconds=min_delay_seconds,
        max_delay_seconds=max_delay_seconds,
    )

    store_results: list[dict[str, Any]] = []
    blocked_message = ""

    print(
        f"[START] 定期取得開始 (dry_run={dry_run}, 対象={len(target_store_ids)}店舗, 基準日={today_jst_text})",
        flush=True,
    )

    for idx, store_id in enumerate(target_store_ids, start=1):
        entry = index_lookup.get(store_id)
        display_name = str((entry or {}).get("storeName") or store_id)
        print(f"[{idx}/{len(target_store_ids)}] {display_name} ({store_id})", flush=True)

        try:
            result = process_single_store(
                scraper=scraper,
                persistence=persistence,
                store_id=store_id,
                entry=entry,
                today_jst_text=today_jst_text,
                max_days_per_store=max_days_per_store,
                dry_run=dry_run,
            )
            store_results.append(result)
            print(f"  -> {result['status']}: {result['message']}", flush=True)
        except AccessBlockedError as exc:
            blocked_message = str(exc)
            store_results.append(
                {
                    "storeId": store_id,
                    "storeName": display_name,
                    "status": "blocked",
                    "previousLatestDate": str((entry or {}).get("latestDate") or ""),
                    "latestDate": str((entry or {}).get("latestDate") or ""),
                    "daysAdded": 0,
                    "recordsAdded": 0,
                    "addedDates": [],
                    "message": blocked_message,
                }
            )
            print(f"  -> [BLOCKED] {blocked_message}", flush=True)
            break
        except Exception as exc:  # noqa: BLE001
            error_text = str(exc)
            store_results.append(
                {
                    "storeId": store_id,
                    "storeName": display_name,
                    "status": "failed",
                    "previousLatestDate": str((entry or {}).get("latestDate") or ""),
                    "latestDate": str((entry or {}).get("latestDate") or ""),
                    "daysAdded": 0,
                    "recordsAdded": 0,
                    "addedDates": [],
                    "message": error_text,
                }
            )
            print(f"  -> [ERROR] {error_text}", flush=True)

    updated_stores = sum(1 for item in store_results if item["status"] == "updated")
    up_to_date_stores = sum(1 for item in store_results if item["status"] == "up_to_date")
    skipped_stores = sum(1 for item in store_results if item["status"] == "skipped")
    failed_stores = sum(1 for item in store_results if item["status"] in {"failed", "blocked"})
    total_days_added = sum(int(item["daysAdded"]) for item in store_results)
    total_records_added = sum(int(item["recordsAdded"]) for item in store_results)

    if blocked_message:
        overall_status = "blocked"
        summary_message = f"アクセス制限を検知したため途中終了しました: {blocked_message}"
    elif failed_stores > 0:
        overall_status = "partial"
        summary_message = (
            f"更新 {updated_stores}店 / 最新済み {up_to_date_stores}店 / 失敗 {failed_stores}店"
            f"（追加 {total_days_added}日・{total_records_added}台）"
        )
    else:
        overall_status = "completed"
        summary_message = (
            f"全{len(target_store_ids)}店舗を確認完了（更新 {updated_stores}店 / 最新済み {up_to_date_stores}店 / "
            f"追加 {total_days_added}日・{total_records_added}台）"
        )

    status_payload = {
        "version": SCHEDULED_FETCH_VERSION,
        "status": overall_status,
        "startedAt": started_at,
        "finishedAt": now_utc_iso(),
        "scheduleTime": schedule_time,
        "totalStores": len(target_store_ids),
        "updatedStores": updated_stores,
        "upToDateStores": up_to_date_stores,
        "skippedStores": skipped_stores,
        "failedStores": failed_stores,
        "totalDaysAdded": total_days_added,
        "totalRecordsAdded": total_records_added,
        "message": summary_message,
        "storeResults": store_results,
    }

    print(f"[DONE] {summary_message} (HTTPリクエスト数: {scraper.request_count})", flush=True)
    if not dry_run:
        write_status_safely(r2_storage, status_payload)
    return status_payload


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="R2の scheduled-fetch/config.json に登録された店舗の最新データをみんレポから直列取得して反映します。",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="みんレポへの通信やR2保存を行わず、設定と対象店舗の解決のみ確認します。",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="一時停止設定中でも強制実行します。",
    )
    parser.add_argument(
        "--max-days-per-store",
        type=int,
        default=DEFAULT_MAX_DAYS_PER_STORE,
        help="1回の実行で1店舗あたり取得する最大新規日数（既定: 7日）。",
    )
    parser.add_argument(
        "--store-id",
        action="append",
        dest="store_ids",
        default=[],
        help="特定のstoreIdのみ実行する場合に指定（複数指定可）。",
    )
    parser.add_argument(
        "--min-delay",
        type=float,
        default=DEFAULT_MIN_DELAY_SECONDS,
        help="リクエスト間の最小休止秒数（2.0秒以上、既定: 2.0）。",
    )
    parser.add_argument(
        "--max-delay",
        type=float,
        default=DEFAULT_MAX_DELAY_SECONDS,
        help="リクエスト間の最大休止秒数（既定: 4.0）。",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    status_payload = run_scheduled_fetch(
        dry_run=args.dry_run,
        force=args.force,
        max_days_per_store=max(1, int(args.max_days_per_store)),
        only_store_ids=args.store_ids or None,
        min_delay_seconds=args.min_delay,
        max_delay_seconds=args.max_delay,
    )
    return 2 if status_payload.get("status") == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())
