from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import math
import re
import threading
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, List
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests
from bs4 import BeautifulSoup, Tag


WEEKDAYS_JP = "月火水木金土日"
WEEKDAY_VALUE_BY_JP = {
    "日": 0,
    "月": 1,
    "火": 2,
    "水": 3,
    "木": 4,
    "金": 5,
    "土": 6,
}
INLINE_COOKIE_PATTERN = re.compile(r"\$\.cookie\('([^']+)', '([^']+)'")
DATE_RANGE_PATTERN = re.compile(r"\s*[～〜~]\s*")
STORE_DATE_PATTERN = re.compile(r"^(?:(\d{4})/)?(\d{1,2})/(\d{1,2})")
GRAPH_ELEMENT_ID_PATTERN = re.compile(r"getElementById\(\s*['\"]([^'\"]+)['\"]\s*\)")
GRAPH_DATASET_DATA_PATTERN = re.compile(r"datasets\s*:\s*\[[\s\S]*?\bdata\s*:\s*\[([^\]]*)\]")
GRAPH_FALLBACK_DATA_PATTERN = re.compile(r"\bdata\s*:\s*\[([^\]]*)\]")
SLOT_NUMBER_TEXT_PATTERN = re.compile(r"^\d+[A-Za-z]?$")
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/135.0.0.0 Safari/537.36"
    )
}
MAX_FALLBACK_DATE_LOOKBACK_DAYS = 3
MACHINE_DATA_UNAVAILABLE_MESSAGES = (
    "機種別のデータ一覧テーブルが見つかりませんでした。",
    "テーブルのヘッダーが見つかりませんでした。",
    "台データが見つかりませんでした。",
)


class ScraperError(RuntimeError):
    pass


class ScraperAccessError(ScraperError):
    """データの未掲載と区別する、ページ取得自体の失敗。"""


@dataclass
class MachineEntry:
    name: str
    url: str
    section_name: str
    machine_count: int
    average_difference: str
    average_games: str
    win_rate: str
    payout_rate: str


@dataclass
class MachineListResult:
    store_name: str
    store_url: str
    target_date: str
    date_url: str
    machine_entries: List[MachineEntry]


@dataclass
class MachineDataset:
    store_name: str
    store_url: str
    target_date: str
    date_url: str
    machine_name: str
    machine_url: str
    columns: List[str]
    rows: List[List[str]]


@dataclass
class StoreDatePage:
    target_date: str
    date_url: str


@dataclass
class StoreDayStatus:
    target_date: str
    status: str
    source: str = ""
    reason: str = ""
    checked_at: str = ""
    source_updated_at: str = ""
    observed_slot_count: int | None = None
    observed_no_play_slot_count: int | None = None


@dataclass
class StoreEventSettings:
    day_tails: List[int] = field(default_factory=list)
    month_days: List[int] = field(default_factory=list)
    zoro: bool = False
    weekdays: List[int] = field(default_factory=list)
    source_text: str = ""

    def has_conditions(self) -> bool:
        return bool(self.day_tails or self.month_days or self.zoro or self.weekdays)


@dataclass
class StoreRegistrationInfo:
    store_name: str
    prefecture_name: str
    area_name: str
    event_settings: StoreEventSettings = field(default_factory=StoreEventSettings)


@dataclass
class MachineHistoryResult:
    store_name: str
    store_url: str
    start_date: str
    end_date: str
    date_pages: List[StoreDatePage]
    datasets: List[MachineDataset]
    skipped_targets: List[tuple[str, str]] = field(default_factory=list)
    skipped_dates: List[str] = field(default_factory=list)
    store_day_statuses: List[StoreDayStatus] = field(default_factory=list)


@dataclass
class MachineHistoryContext:
    store_name: str
    store_url: str
    start_date: str
    end_date: str
    date_pages: List[StoreDatePage]


@dataclass
class FetchProgress:
    current_step: int
    total_steps: int
    message: str


def parse_date_input(value: str) -> datetime:
    text = value.strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ScraperError("日付は YYYY-MM-DD 形式で入力してください。")


def parse_date_range_input(value: str) -> tuple[datetime, datetime]:
    text = value.strip()
    if not text:
        raise ScraperError("期間は YYYY-MM-DD ～ YYYY-MM-DD 形式で入力してください。")

    parts = [part.strip() for part in DATE_RANGE_PATTERN.split(text) if part.strip()]
    if len(parts) == 1:
        start_date = parse_date_input(parts[0])
        return start_date, start_date

    if len(parts) != 2:
        raise ScraperError("期間は YYYY-MM-DD ～ YYYY-MM-DD 形式で入力してください。")

    start_date = parse_date_input(parts[0])
    end_date = parse_date_input(parts[1])
    if start_date > end_date:
        raise ScraperError("期間の開始日は終了日以前で入力してください。")

    return start_date, end_date


def format_minrepo_date(date_value: datetime) -> str:
    weekday = WEEKDAYS_JP[date_value.weekday()]
    return f"{date_value.month}/{date_value.day}({weekday})"


def normalize_text(value: str) -> str:
    return re.sub(r"\s+", "", value.replace("\u3000", " ").strip())


def _sorted_int_values(values: set[int], minimum: int, maximum: int) -> List[int]:
    return sorted(value for value in values if minimum <= value <= maximum)


def parse_old_event_days_text(value: str) -> StoreEventSettings:
    source_text = re.sub(r"\s+", "", unicodedata.normalize("NFKC", str(value or ""))).strip("、,，")
    day_tails: set[int] = set()
    month_days: set[int] = set()
    weekdays: set[int] = set()

    if not source_text:
        return StoreEventSettings()

    for match in re.finditer(r"([0-9])\s*の\s*つく日", source_text):
        day_tails.add(int(match.group(1)))
    for match in re.finditer(r"末尾\s*([0-9])", source_text):
        day_tails.add(int(match.group(1)))
    for match in re.finditer(r"(?<!\d)([1-9]|[12][0-9]|3[01])\s*日", source_text):
        month_days.add(int(match.group(1)))

    zoro = "ゾロ目" in source_text
    if "土日" in source_text or "土・日" in source_text:
        weekdays.update({6, 0})
    for label, value_index in WEEKDAY_VALUE_BY_JP.items():
        if f"{label}曜日" in source_text or f"{label}曜" in source_text:
            weekdays.add(value_index)

    return StoreEventSettings(
        day_tails=_sorted_int_values(day_tails, 0, 9),
        month_days=_sorted_int_values(month_days, 1, 31),
        zoro=zoro,
        weekdays=_sorted_int_values(weekdays, 0, 6),
        source_text=source_text,
    )


class MinRepoScraper:
    def __init__(self) -> None:
        self._thread_local = threading.local()
        self._session_lock = threading.Lock()
        self.session = self._create_session()
        self._thread_local.session = self.session

    @property
    def browser_mode_active(self) -> bool:
        return getattr(self._thread_local, "browser_loader", None) is not None

    def release_browser(self) -> None:
        """他の取得元へ切り替える前に閉じる。次のみんレポ取得で再起動する。"""
        loader = getattr(self._thread_local, "browser_loader", None)
        if loader is not None:
            loader.close()

    @contextmanager
    def browser_session(self, *, visible: bool, check_cancelled: Callable[[], None], notify: Callable[[str], None]):
        from minrepo_browser import MinRepoBrowserLoader

        loader = MinRepoBrowserLoader(visible=visible, check_cancelled=check_cancelled, notify=notify)
        self._thread_local.browser_loader = loader
        try:
            yield
        finally:
            try:
                loader.close()
            finally:
                self._thread_local.browser_loader = None

    def _create_session(self) -> requests.Session:
        session = requests.Session()
        session.headers.update(DEFAULT_HEADERS)
        return session

    def _get_session(self) -> requests.Session:
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = self._create_session()
            self._copy_base_session_cookies(session)
            self._thread_local.session = session
        return session

    def _copy_cookies(self, source: requests.Session, target: requests.Session) -> None:
        for cookie in source.cookies:
            target.cookies.set_cookie(cookie)

    def _copy_base_session_cookies(self, session: requests.Session) -> None:
        if session is self.session:
            return
        with self._session_lock:
            self._copy_cookies(self.session, session)

    def _copy_session_cookies_to_base(self, session: requests.Session) -> None:
        if session is self.session:
            return
        with self._session_lock:
            self._copy_cookies(session, self.session)

    def fetch_store_name(self, store_url: str) -> str:
        store_html = self.fetch_html(store_url)
        store_soup = BeautifulSoup(store_html, "html.parser")
        return self.extract_store_name(store_soup)

    def fetch_store_registration_info(self, store_url: str) -> StoreRegistrationInfo:
        store_name, store_soup = self._load_store_page(store_url)
        prefecture_name = self.extract_prefecture_name(store_soup)
        event_settings = parse_old_event_days_text(self.extract_old_event_days_text(store_soup))
        area_name = ""

        for date_page in sorted(
            self._collect_store_date_pages(store_soup, store_url),
            key=lambda current_date_page: current_date_page.target_date,
            reverse=True,
        ):
            try:
                date_html = self.fetch_html(date_page.date_url)
            except requests.RequestException:
                continue

            date_soup = BeautifulSoup(date_html, "html.parser")
            if not prefecture_name:
                prefecture_name = self.extract_prefecture_name(date_soup)
            if not area_name:
                area_name = self.extract_area_name(date_soup)
            if prefecture_name and area_name:
                break

        return StoreRegistrationInfo(
            store_name=store_name,
            prefecture_name=prefecture_name,
            area_name=area_name,
            event_settings=event_settings,
        )

    def fetch_machine_dataset(
        self,
        store_url: str,
        target_date_input: str,
        machine_name: str,
    ) -> MachineDataset:
        machine_list = self.fetch_machine_list(store_url, target_date_input)
        machine_entry = self.find_machine_entry(machine_list.machine_entries, machine_name)
        return self.fetch_machine_dataset_from_entry(machine_list, machine_entry)

    def fetch_machine_list(
        self,
        store_url: str,
        target_date_input: str,
    ) -> MachineListResult:
        store_name, target_date, date_url, _, machine_entries = self._load_date_page(store_url, target_date_input)

        return MachineListResult(
            store_name=store_name,
            store_url=store_url,
            target_date=target_date.strftime("%Y-%m-%d"),
            date_url=date_url,
            machine_entries=machine_entries,
        )

    def fetch_machine_history_datasets(
        self,
        store_url: str,
        target_date_input: str,
        machine_names: List[str],
        skip_targets: set[tuple[str, str]] | None = None,
        progress_callback: Callable[[FetchProgress], None] | None = None,
    ) -> MachineHistoryResult:
        context = self.prepare_machine_history_context(store_url, target_date_input)
        datasets: List[MachineDataset] = []
        skipped_targets: List[tuple[str, str]] = []
        normalized_skip_targets = skip_targets or set()
        total_steps = max(1, len(context.date_pages) * (len(machine_names) + 1) + 1)
        current_step = 0

        self._notify_progress(
            progress_callback,
            current_step,
            total_steps,
            f"{len(context.date_pages)}日分の取得を準備中",
        )

        def step_callback(message: str) -> None:
            nonlocal current_step
            current_step += 1
            self._notify_progress(progress_callback, current_step, total_steps, message)

        for date_index, date_page in enumerate(context.date_pages, start=1):
            day_result = self.fetch_machine_history_for_date_page(
                context=context,
                date_page=date_page,
                machine_names=machine_names,
                skip_targets=normalized_skip_targets,
                step_callback=step_callback,
                date_index=date_index,
                total_dates=len(context.date_pages),
            )
            datasets.extend(day_result.datasets)
            skipped_targets.extend(day_result.skipped_targets)

        self._notify_progress(
            progress_callback,
            max(0, total_steps - 1),
            total_steps,
            "台データの取得完了、自動保存中",
        )

        return MachineHistoryResult(
            store_name=context.store_name,
            store_url=context.store_url,
            start_date=context.start_date,
            end_date=context.end_date,
            date_pages=context.date_pages,
            datasets=datasets,
            skipped_targets=skipped_targets,
        )

    def prepare_machine_history_context(
        self,
        store_url: str,
        target_date_input: str,
    ) -> MachineHistoryContext:
        store_name, store_soup = self._load_store_page(store_url)
        _, requested_end_date = parse_date_range_input(target_date_input)
        date_pages = self.find_date_pages_in_range(store_soup, store_url, target_date_input)
        date_pages = self._trim_unavailable_latest_date_pages(date_pages)
        if not date_pages:
            fallback_date_page, _, _ = self._load_latest_available_date_page_on_or_before(
                store_soup,
                store_url,
                requested_end_date,
                min_date=self._fallback_min_date_for_end_date(requested_end_date),
            )
            date_pages = [fallback_date_page]
        start_date = date_pages[0].target_date
        end_date = date_pages[-1].target_date
        return MachineHistoryContext(
            store_name=store_name,
            store_url=store_url,
            start_date=start_date,
            end_date=end_date,
            date_pages=date_pages,
        )

    def fetch_machine_history_for_date_page(
        self,
        context: MachineHistoryContext,
        date_page: StoreDatePage,
        machine_names: List[str],
        skip_targets: set[tuple[str, str]] | None = None,
        step_callback: Callable[[str], None] | None = None,
        date_index: int | None = None,
        total_dates: int | None = None,
    ) -> MachineHistoryResult:
        _, machine_entries = self._load_machine_entries_from_date_page(date_page)
        machine_list = MachineListResult(
            store_name=context.store_name,
            store_url=context.store_url,
            target_date=date_page.target_date,
            date_url=date_page.date_url,
            machine_entries=machine_entries,
        )

        day_prefix = ""
        if date_index is not None and total_dates is not None:
            day_prefix = f"{date_index}/{total_dates}日目 "

        if step_callback is not None:
            step_callback(f"{day_prefix}機種一覧を確認中")

        datasets: List[MachineDataset] = []
        skipped_targets_for_day: List[tuple[str, str]] = []
        normalized_skip_targets = skip_targets or set()

        for machine_index, machine_name in enumerate(machine_names, start=1):
            if (date_page.target_date, normalize_text(machine_name)) in normalized_skip_targets:
                skipped_targets_for_day.append((date_page.target_date, machine_name))
                if step_callback is not None:
                    step_callback(f"{date_page.target_date} の {machine_index}/{len(machine_names)}機種目は取得済みのためスキップ")
                continue

            try:
                machine_entry = self.find_machine_entry(machine_entries, machine_name)
            except ScraperError:
                if step_callback is not None:
                    step_callback(f"{date_page.target_date} の {machine_index}/{len(machine_names)}機種目は見つかりませんでした")
                continue

            datasets.append(self.fetch_machine_dataset_from_entry(machine_list, machine_entry))
            if step_callback is not None:
                step_callback(f"{date_page.target_date} の {machine_index}/{len(machine_names)}機種目を取得中")

        return MachineHistoryResult(
            store_name=context.store_name,
            store_url=context.store_url,
            start_date=date_page.target_date,
            end_date=date_page.target_date,
            date_pages=[date_page],
            datasets=datasets,
            skipped_targets=skipped_targets_for_day,
        )

    def fetch_all_machine_history_for_date_page(
        self,
        context: MachineHistoryContext,
        date_page: StoreDatePage,
        step_callback: Callable[[str], None] | None = None,
        date_index: int | None = None,
        total_dates: int | None = None,
        dataset_callback: Callable[[MachineHistoryResult], None] | None = None,
        day_total_callback: Callable[[str, int], None] | None = None,
        machine_parallel_workers: int = 1,
    ) -> MachineHistoryResult:
        _, machine_entries = self._load_machine_entries_from_date_page(date_page)
        if day_total_callback is not None:
            day_total_callback(date_page.target_date, len(machine_entries))
        machine_list = MachineListResult(
            store_name=context.store_name,
            store_url=context.store_url,
            target_date=date_page.target_date,
            date_url=date_page.date_url,
            machine_entries=machine_entries,
        )

        day_prefix = ""
        if date_index is not None and total_dates is not None:
            day_prefix = f"{date_index}/{total_dates}日目 "

        if step_callback is not None:
            step_callback(f"{day_prefix}全機種一覧を確認中")

        datasets: List[MachineDataset] = []
        skipped_targets_for_day: List[tuple[str, str]] = []
        machine_worker_count = max(1, min(int(machine_parallel_workers), len(machine_entries) or 1))
        if self.browser_mode_active:
            machine_worker_count = 1
        if machine_worker_count > 1:
            datasets_by_index: list[MachineDataset | None] = [None] * len(machine_entries)
            completed_count = 0
            with ThreadPoolExecutor(max_workers=machine_worker_count, thread_name_prefix="minrepo-machine") as executor:
                futures_by_index = {
                    executor.submit(self.fetch_machine_dataset_from_entry, machine_list, machine_entry): machine_index
                    for machine_index, machine_entry in enumerate(machine_entries)
                }
                for future in as_completed(futures_by_index):
                    machine_index = futures_by_index[future]
                    machine_entry = machine_entries[machine_index]
                    completed_count += 1
                    try:
                        dataset = future.result()
                    except ScraperError as exc:
                        if not self._is_machine_data_unavailable_error(exc):
                            raise
                        skipped_targets_for_day.append((date_page.target_date, machine_entry.name))
                        if step_callback is not None:
                            step_callback(f"{date_page.target_date} の {completed_count}/{len(machine_entries)}機種目は台データなし")
                        continue

                    datasets_by_index[machine_index] = dataset
                    if step_callback is not None:
                        step_callback(f"{date_page.target_date} の {completed_count}/{len(machine_entries)}機種目を取得中")
                    if dataset_callback is not None:
                        dataset_callback(
                            MachineHistoryResult(
                                store_name=context.store_name,
                                store_url=context.store_url,
                                start_date=date_page.target_date,
                                end_date=date_page.target_date,
                                date_pages=[date_page],
                                datasets=[dataset],
                            )
                        )
            datasets = [dataset for dataset in datasets_by_index if dataset is not None]
            return MachineHistoryResult(
                store_name=context.store_name,
                store_url=context.store_url,
                start_date=date_page.target_date,
                end_date=date_page.target_date,
                date_pages=[date_page],
                datasets=datasets,
                skipped_targets=skipped_targets_for_day,
            )

        for machine_index, machine_entry in enumerate(machine_entries, start=1):
            try:
                dataset = self.fetch_machine_dataset_from_entry(machine_list, machine_entry)
            except ScraperError as exc:
                if not self._is_machine_data_unavailable_error(exc):
                    raise
                skipped_targets_for_day.append((date_page.target_date, machine_entry.name))
                if step_callback is not None:
                    step_callback(f"{date_page.target_date} の {machine_index}/{len(machine_entries)}機種目は台データなし")
                continue

            datasets.append(dataset)
            if step_callback is not None:
                step_callback(f"{date_page.target_date} の {machine_index}/{len(machine_entries)}機種目を取得中")
            if dataset_callback is not None:
                dataset_callback(
                    MachineHistoryResult(
                        store_name=context.store_name,
                        store_url=context.store_url,
                        start_date=date_page.target_date,
                        end_date=date_page.target_date,
                        date_pages=[date_page],
                        datasets=[dataset],
                    )
                )

        return MachineHistoryResult(
            store_name=context.store_name,
            store_url=context.store_url,
            start_date=date_page.target_date,
            end_date=date_page.target_date,
            date_pages=[date_page],
            datasets=datasets,
            skipped_targets=skipped_targets_for_day,
        )

    def fetch_all_machines_from_all_page_for_date_page(
        self,
        context: MachineHistoryContext,
        date_page: StoreDatePage,
        *,
        target_machine_names: List[str] | None = None,
        exclude_machine_names: List[str] | None = None,
        min_machine_slot_count: int = 1,
        require_bonus_columns: bool = True,
        skip_targets: set[tuple[str, str]] | None = None,
        date_soup: BeautifulSoup | None = None,
        step_callback: Callable[[str], None] | None = None,
        date_index: int | None = None,
        total_dates: int | None = None,
        dataset_callback: Callable[[MachineHistoryResult], None] | None = None,
    ) -> MachineHistoryResult:
        """全台データ一覧ページ（?kishu=all）から1日1回のアクセスで全機種分を一括取得する。"""
        all_url = self.build_all_machines_url(date_page.date_url, date_soup)
        day_prefix = ""
        if date_index is not None and total_dates is not None:
            day_prefix = f"{date_index}/{total_dates}日目 "

        if step_callback is not None:
            step_callback(f"{day_prefix}全台データ一覧を一括取得中")

        all_html = self.fetch_html(all_url, referer=date_page.date_url)
        all_soup = BeautifulSoup(all_html, "html.parser")
        grouped_tables = self.extract_all_machines_tables(
            all_soup,
            require_bonus_columns=require_bonus_columns,
        )

        target_name_keys = (
            {normalize_text(name) for name in target_machine_names if normalize_text(name)}
            if target_machine_names is not None
            else None
        )
        exclude_name_keys = (
            {normalize_text(name) for name in exclude_machine_names if normalize_text(name)}
            if exclude_machine_names is not None
            else set()
        )
        normalized_skip_targets = skip_targets or set()
        min_slots = max(1, int(min_machine_slot_count))

        datasets: List[MachineDataset] = []
        skipped_targets_for_day: List[tuple[str, str]] = []

        for machine_name, columns, rows in grouped_tables:
            normalized_name = normalize_text(machine_name)
            if not normalized_name:
                continue
            if normalized_name in exclude_name_keys:
                continue
            if target_name_keys is not None and normalized_name not in target_name_keys:
                continue
            if len(rows) < min_slots:
                continue
            if (date_page.target_date, normalized_name) in normalized_skip_targets:
                skipped_targets_for_day.append((date_page.target_date, machine_name))
                continue

            dataset = MachineDataset(
                store_name=context.store_name,
                store_url=context.store_url,
                target_date=date_page.target_date,
                date_url=date_page.date_url,
                machine_name=machine_name,
                machine_url=all_url,
                columns=columns,
                rows=rows,
            )
            datasets.append(dataset)
            if dataset_callback is not None:
                dataset_callback(
                    MachineHistoryResult(
                        store_name=context.store_name,
                        store_url=context.store_url,
                        start_date=date_page.target_date,
                        end_date=date_page.target_date,
                        date_pages=[date_page],
                        datasets=[dataset],
                    )
                )

        if step_callback is not None:
            step_callback(f"{date_page.target_date} の全台データ一覧から {len(datasets)}機種を抽出")

        return MachineHistoryResult(
            store_name=context.store_name,
            store_url=context.store_url,
            start_date=date_page.target_date,
            end_date=date_page.target_date,
            date_pages=[date_page],
            datasets=datasets,
            skipped_targets=skipped_targets_for_day,
        )

    def fetch_machine_datasets(
        self,
        machine_list: MachineListResult,
        machine_names: List[str],
    ) -> List[MachineDataset]:
        datasets: List[MachineDataset] = []

        for machine_name in machine_names:
            machine_entry = self.find_machine_entry(machine_list.machine_entries, machine_name)
            datasets.append(self.fetch_machine_dataset_from_entry(machine_list, machine_entry))

        return datasets

    def fetch_machine_dataset_from_entry(
        self,
        machine_list: MachineListResult,
        machine_entry: MachineEntry,
    ) -> MachineDataset:
        machine_html = self.fetch_html(machine_entry.url, referer=machine_list.date_url)
        machine_soup = BeautifulSoup(machine_html, "html.parser")
        columns, rows = self.extract_machine_table(machine_soup)

        if not rows:
            raise ScraperError("台データが見つかりませんでした。")

        return MachineDataset(
            store_name=machine_list.store_name,
            store_url=machine_list.store_url,
            target_date=machine_list.target_date,
            date_url=machine_list.date_url,
            machine_name=machine_entry.name,
            machine_url=machine_entry.url,
            columns=columns,
            rows=rows,
        )

    def fetch_html(self, url: str, referer: str | None = None) -> str:
        browser_loader = getattr(self._thread_local, "browser_loader", None)
        if browser_loader is not None:
            from minrepo_browser import MinRepoBrowserError

            try:
                return browser_loader.fetch_html(url, referer=referer)
            except MinRepoBrowserError as exc:
                raise ScraperAccessError(str(exc)) from exc
        session = self._get_session()
        self._copy_base_session_cookies(session)
        request_headers = {"Referer": referer} if referer else None
        response = session.get(url, headers=request_headers, timeout=30)
        self._copy_session_cookies_to_base(session)
        response.raise_for_status()

        if self._apply_inline_cookies(response.text):
            self._copy_base_session_cookies(session)
            response = session.get(url, headers=request_headers, timeout=30)
            self._copy_session_cookies_to_base(session)
            response.raise_for_status()

        return response.text

    def _apply_inline_cookies(self, html: str) -> bool:
        changed = False
        session = self._get_session()
        for name, value in INLINE_COOKIE_PATTERN.findall(html):
            if not name.startswith("_d"):
                continue
            if session.cookies.get(name) == value:
                continue
            session.cookies.set(name, value, domain=".min-repo.com", path="/")
            changed = True
        if changed:
            self._copy_session_cookies_to_base(session)
        return changed

    def _notify_progress(
        self,
        progress_callback: Callable[[FetchProgress], None] | None,
        current_step: int,
        total_steps: int,
        message: str,
    ) -> None:
        if progress_callback is None:
            return

        progress_callback(
            FetchProgress(
                current_step=current_step,
                total_steps=max(1, total_steps),
                message=message,
            )
        )

    def extract_store_name(self, soup: BeautifulSoup) -> str:
        heading = soup.find("h1")
        if not heading:
            raise ScraperError("店舗名が見つかりませんでした。")
        return heading.get_text(strip=True)

    def extract_prefecture_name(self, soup: BeautifulSoup) -> str:
        prefecture_link = soup.select_one("div.hall_header span.todofuken a")
        if prefecture_link is not None:
            prefecture_name = prefecture_link.get_text(strip=True)
            if prefecture_name:
                return prefecture_name

        category_names = self._extract_category_breadcrumb_names(soup)
        if category_names:
            return category_names[0]
        return ""

    def extract_area_name(self, soup: BeautifulSoup) -> str:
        category_names = self._extract_category_breadcrumb_names(soup)
        if len(category_names) >= 2:
            return category_names[1]
        return ""

    def extract_old_event_days_text(self, soup: BeautifulSoup) -> str:
        for row in soup.find_all("tr"):
            row_text = row.get_text("\t", strip=True)
            if "旧イベント日" not in row_text:
                continue

            parts = [part.strip() for part in row_text.split("\t") if part.strip()]
            for index, part in enumerate(parts):
                if "旧イベント日" in part:
                    event_text = "、".join(parts[index + 1 :]).strip()
                    if event_text:
                        return event_text
                    return part.replace("旧イベント日", "").strip(" :：\t")

        lines = [line.strip() for line in soup.get_text("\n", strip=True).splitlines() if line.strip()]
        for index, line in enumerate(lines):
            if "旧イベント日" not in line:
                continue
            event_text = line.replace("旧イベント日", "").strip(" :：\t")
            if event_text:
                return event_text
            if index + 1 < len(lines):
                return lines[index + 1]
        return ""

    def _extract_category_breadcrumb_names(self, soup: BeautifulSoup) -> list[str]:
        category_names: list[str] = []
        for link in soup.select("ul.breadcrumb li a"):
            href = str(link.get("href") or "")
            if "/category/" not in href:
                continue

            category_name = link.get_text(strip=True)
            if category_name:
                category_names.append(category_name)

        return category_names

    def _load_date_page(
        self,
        store_url: str,
        target_date_input: str,
    ) -> tuple[str, datetime, str, BeautifulSoup, List[MachineEntry]]:
        _, target_date = parse_date_range_input(target_date_input)
        store_name, store_soup = self._load_store_page(store_url)
        date_page, date_soup, machine_entries = self._load_latest_available_date_page_on_or_before(
            store_soup,
            store_url,
            target_date,
        )
        date_url = date_page.date_url
        actual_target_date = parse_date_input(date_page.target_date)
        return store_name, actual_target_date, date_url, date_soup, machine_entries

    def _load_store_page(
        self,
        store_url: str,
    ) -> tuple[str, BeautifulSoup]:
        store_html = self.fetch_html(store_url)
        store_soup = BeautifulSoup(store_html, "html.parser")
        store_name = self.extract_store_name(store_soup)
        return store_name, store_soup

    def _load_machine_entries_from_date_page(
        self,
        date_page: StoreDatePage,
    ) -> tuple[BeautifulSoup, List[MachineEntry]]:
        date_html = self.fetch_html(date_page.date_url)
        date_soup = BeautifulSoup(date_html, "html.parser")
        machine_entries = self.extract_machine_entries(date_soup, date_page.date_url)
        return date_soup, machine_entries

    def _trim_unavailable_latest_date_pages(
        self,
        date_pages: List[StoreDatePage],
    ) -> List[StoreDatePage]:
        trimmed_date_pages = list(date_pages)
        while trimmed_date_pages:
            try:
                self._load_machine_entries_from_date_page(trimmed_date_pages[-1])
            except ScraperAccessError:
                raise
            except ScraperError:
                trimmed_date_pages.pop()
                continue
            break
        return trimmed_date_pages

    def _fallback_min_date_for_end_date(self, end_date: datetime) -> datetime:
        return end_date - timedelta(days=MAX_FALLBACK_DATE_LOOKBACK_DAYS)

    def _is_machine_data_unavailable_error(self, error: ScraperError) -> bool:
        error_text = str(error)
        return any(message in error_text for message in MACHINE_DATA_UNAVAILABLE_MESSAGES)

    def _load_latest_available_date_page_on_or_before(
        self,
        soup: BeautifulSoup,
        base_url: str,
        target_date: datetime,
        min_date: datetime | None = None,
    ) -> tuple[StoreDatePage, BeautifulSoup, List[MachineEntry]]:
        target_date_text = target_date.strftime("%Y-%m-%d")
        min_date_text = min_date.strftime("%Y-%m-%d") if min_date is not None else None
        candidate_pages = [
            date_page
            for date_page in self._collect_store_date_pages(soup, base_url)
            if date_page.target_date <= target_date_text
            and (min_date_text is None or date_page.target_date >= min_date_text)
        ]

        if not candidate_pages:
            if min_date_text is None:
                raise ScraperError(f"{target_date_text} 以前の日付ページが見つかりませんでした。")
            raise ScraperError(f"{min_date_text} ～ {target_date_text} の日付ページが見つかりませんでした。")

        for date_page in sorted(candidate_pages, key=lambda current_date_page: current_date_page.target_date, reverse=True):
            try:
                date_soup, machine_entries = self._load_machine_entries_from_date_page(date_page)
            except ScraperAccessError:
                raise
            except ScraperError:
                continue
            return date_page, date_soup, machine_entries

        if min_date_text is None:
            raise ScraperError(f"{target_date_text} 以前で取得可能な日付ページが見つかりませんでした。")
        raise ScraperError(f"{min_date_text} ～ {target_date_text} で取得可能な日付ページが見つかりませんでした。")

    def find_date_pages_in_range(
        self,
        soup: BeautifulSoup,
        base_url: str,
        target_date_input: str,
    ) -> List[StoreDatePage]:
        start_date, end_date = parse_date_range_input(target_date_input)
        date_pages = [
            date_page
            for date_page in self._collect_store_date_pages(soup, base_url)
            if start_date.strftime("%Y-%m-%d") <= date_page.target_date <= end_date.strftime("%Y-%m-%d")
        ]

        if not date_pages:
            fallback_date_page = self.find_latest_date_page_on_or_before(
                soup,
                base_url,
                end_date,
                min_date=self._fallback_min_date_for_end_date(end_date),
            )
            date_pages = [fallback_date_page]

        date_pages.sort(key=lambda date_page: date_page.target_date)
        return date_pages

    def find_latest_date_page_on_or_before(
        self,
        soup: BeautifulSoup,
        base_url: str,
        target_date: datetime,
        min_date: datetime | None = None,
    ) -> StoreDatePage:
        target_date_text = target_date.strftime("%Y-%m-%d")
        min_date_text = min_date.strftime("%Y-%m-%d") if min_date is not None else None
        date_pages = [
            date_page
            for date_page in self._collect_store_date_pages(soup, base_url)
            if date_page.target_date <= target_date_text
            and (min_date_text is None or date_page.target_date >= min_date_text)
        ]

        if not date_pages:
            if min_date_text is None:
                raise ScraperError(f"{target_date_text} 以前の日付ページが見つかりませんでした。")
            raise ScraperError(f"{min_date_text} ～ {target_date_text} の日付ページが見つかりませんでした。")

        return max(date_pages, key=lambda date_page: date_page.target_date)

    def find_date_url(
        self,
        soup: BeautifulSoup,
        base_url: str,
        target_date: datetime,
    ) -> str:
        return self.find_latest_date_page_on_or_before(soup, base_url, target_date).date_url

    def find_machine_url(
        self,
        soup: BeautifulSoup,
        base_url: str,
        machine_name: str,
    ) -> str:
        machine_entries = self.extract_machine_entries(soup, base_url)
        machine_entry = self.find_machine_entry(machine_entries, machine_name)
        return machine_entry.url

    def find_machine_entry(
        self,
        machine_entries: List[MachineEntry],
        machine_name: str,
    ) -> MachineEntry:
        target = normalize_text(machine_name)
        for machine_entry in machine_entries:
            if normalize_text(machine_entry.name) == target:
                return machine_entry
        raise ScraperError(f"{machine_name} の機種ページが見つかりませんでした。")

    def extract_machine_entries(
        self,
        soup: BeautifulSoup,
        base_url: str,
    ) -> List[MachineEntry]:
        machine_entries: List[MachineEntry] = []
        seen_names: set[str] = set()

        for tab_content in soup.select("div.tab_content"):
            heading = tab_content.find("h2")
            heading_text = heading.get_text(strip=True) if heading else ""

            if "機種別データ" in heading_text:
                section_name = "機種別"
            elif "バラエティ" in heading_text:
                section_name = "バラエティ"
            else:
                continue

            table = tab_content.find("table")
            if not table:
                continue

            for row in table.find_all("tr"):
                cells = row.find_all("td")
                if not cells:
                    continue

                link = cells[0].find("a")
                if link is None:
                    continue

                href = link.get("href")
                if not href:
                    continue

                name = link.get_text(" ", strip=True)
                normalized_name = normalize_text(name)
                if normalized_name in seen_names:
                    continue

                machine_count = self._extract_machine_count(row, section_name)
                average_difference, average_games, win_rate, payout_rate = self._extract_machine_summary(row, section_name)
                machine_entries.append(
                    MachineEntry(
                        name=name,
                        url=urljoin(base_url, href),
                        section_name=section_name,
                        machine_count=machine_count,
                        average_difference=average_difference,
                        average_games=average_games,
                        win_rate=win_rate,
                        payout_rate=payout_rate,
                    )
                )
                seen_names.add(normalized_name)

        if not machine_entries:
            raise ScraperError("機種一覧が見つかりませんでした。")

        return machine_entries

    def _extract_machine_count(self, row: Tag, section_name: str) -> int:
        if section_name == "バラエティ":
            return 1

        count_text = row.get("data-count", "").strip()
        if count_text.isdigit():
            return int(count_text)

        return 0

    def _extract_machine_summary(self, row: Tag, section_name: str) -> tuple[str, str, str, str]:
        cells = [cell.get_text(strip=True) for cell in row.find_all("td")]

        if section_name == "バラエティ":
            if len(cells) < 5:
                return "-", "-", "-", "-"
            return cells[2], cells[3], "-", cells[4]

        if len(cells) < 5:
            return "-", "-", "-", "-"

        return cells[1], cells[2], cells[3], cells[4]

    def build_all_machines_url(
        self,
        date_url: str,
        date_soup: BeautifulSoup | None = None,
    ) -> str:
        if date_soup is not None:
            for link in date_soup.find_all("a", href=True):
                href = str(link.get("href") or "").strip()
                if not href:
                    continue
                resolved = urljoin(date_url, href)
                query_pairs = dict(parse_qsl(urlsplit(resolved).query))
                if query_pairs.get("kishu") == "all":
                    return resolved

        parsed = urlsplit(date_url)
        query_items = [(k, v) for k, v in parse_qsl(parsed.query) if k != "kishu"]
        query_items.append(("kishu", "all"))
        return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query_items), ""))

    def extract_all_machines_tables(
        self,
        soup: BeautifulSoup,
        *,
        require_bonus_columns: bool = False,
    ) -> list[tuple[str, List[str], List[List[str]]]]:
        table = self._find_all_machines_data_table(soup)
        header_row = table.find("tr")
        if not header_row:
            raise ScraperError("全台データ一覧テーブルのヘッダーが見つかりませんでした。")

        columns = [cell.get_text(strip=True) for cell in header_row.find_all(["th", "td"])]
        machine_col_index = next(
            (idx for idx, col in enumerate(columns) if col in {"機種", "機種名"}),
            None,
        )
        slot_col_index = next(
            (idx for idx, col in enumerate(columns) if col == "台番"),
            None,
        )
        if machine_col_index is None or slot_col_index is None:
            raise ScraperError("全台データ一覧テーブルに必要な機種列または台番列がありません。")

        bb_col_index = next((idx for idx, col in enumerate(columns) if col.upper() in {"BB", "BIG"}), None)
        rb_col_index = next((idx for idx, col in enumerate(columns) if col.upper() in {"RB", "REG"}), None)
        diff_col_index = next((idx for idx, col in enumerate(columns) if col == "差枚"), None)
        if require_bonus_columns and (bb_col_index is None or rb_col_index is None):
            raise ScraperError("全台データ一覧テーブルにBB/RB列がありません。")

        output_columns = [col for idx, col in enumerate(columns) if idx != machine_col_index]
        grouped_rows: dict[str, list[List[str]]] = {}
        display_names: dict[str, str] = {}
        has_non_empty_bonus = False

        for row in table.find_all("tr")[1:]:
            if "avg_row" in (row.get("class") or []):
                continue

            raw_cells = row.find_all("td")
            values = [
                cell.get_text(" ", strip=True) if idx == machine_col_index else cell.get_text(strip=True)
                for idx, cell in enumerate(raw_cells)
            ]
            if not values or len(values) != len(columns):
                continue

            first_cell = values[0].strip()
            if first_cell in {"平均", "合計"}:
                continue

            machine_name = values[machine_col_index].strip()
            slot_value = values[slot_col_index].strip()
            if not machine_name or machine_name in {"平均", "合計"} or not slot_value or slot_value in {"平均", "合計"}:
                continue

            if bb_col_index is not None and rb_col_index is not None:
                bb_text = values[bb_col_index].strip()
                rb_text = values[rb_col_index].strip()
                if (bb_text and bb_text not in {"-", "―", "－"}) or (rb_text and rb_text not in {"-", "―", "－"}):
                    has_non_empty_bonus = True

            normalized_name = normalize_text(machine_name)
            if not normalized_name:
                continue

            if normalized_name not in grouped_rows:
                grouped_rows[normalized_name] = []
                display_names[normalized_name] = machine_name
            row_out: List[str] = []
            for idx, val in enumerate(values):
                if idx == machine_col_index:
                    continue
                if idx == diff_col_index:
                    val = val.lstrip("+＋").strip()
                row_out.append(val)
            grouped_rows[normalized_name].append(row_out)

        if not grouped_rows:
            raise ScraperError("全台データ一覧テーブルから台データを抽出できませんでした。")

        if require_bonus_columns and not has_non_empty_bonus:
            raise ScraperError("全台データ一覧テーブルのBB/RB列が空でした。")

        return [
            (display_names[key], list(output_columns), rows)
            for key, rows in grouped_rows.items()
        ]

    def _find_all_machines_data_table(self, soup: BeautifulSoup) -> Tag:
        for table in soup.find_all("table"):
            header_row = table.find("tr")
            if not header_row:
                continue
            headers = {cell.get_text(strip=True) for cell in header_row.find_all(["th", "td"])}
            if ({"機種", "台番", "差枚", "G数"} <= headers) or ({"機種名", "台番", "差枚", "G数"} <= headers):
                return table
        raise ScraperError("全台データ一覧テーブルが見つかりませんでした。")

    def extract_machine_table(self, soup: BeautifulSoup) -> tuple[List[str], List[List[str]]]:
        table = self._find_machine_data_table(soup)

        header_row = table.find("tr")
        if not header_row:
            raise ScraperError("テーブルのヘッダーが見つかりませんでした。")

        columns = [cell.get_text(strip=True) for cell in header_row.find_all("th")]
        rows: List[List[str]] = []

        for row in table.find_all("tr"):
            if "avg_row" in (row.get("class") or []):
                continue

            values = [cell.get_text(strip=True) for cell in row.find_all("td")]
            if not values:
                continue

            if len(values) != len(columns):
                continue

            if values[0] == "平均":
                continue

            rows.append(values)

        columns, rows = self._apply_graph_differences_if_sign_only(soup, columns, rows)
        return columns, rows

    @staticmethod
    def _parse_table_number(value: str) -> float | None:
        normalized = (
            str(value or "")
            .strip()
            .replace(",", "")
            .replace("＋", "+")
            .replace("−", "-")
            .replace("－", "-")
        )
        if not normalized or normalized in {"-", "―", "--"}:
            return None
        try:
            number = float(normalized)
        except ValueError:
            return None
        return number if math.isfinite(number) else None

    @classmethod
    def _table_has_only_sign_or_missing_differences(
        cls,
        rows: List[List[str]],
        diff_col_index: int,
    ) -> bool:
        if not rows:
            return False
        for row in rows:
            if diff_col_index >= len(row):
                continue
            parsed = cls._parse_table_number(row[diff_col_index])
            if parsed is not None and abs(parsed) > 1:
                return False
        return True

    @classmethod
    def _extract_canvas_slot_numbers(cls, soup: BeautifulSoup) -> dict[str, str]:
        canvas_to_slot: dict[str, str] = {}
        for canvas in soup.find_all("canvas", id=True):
            canvas_id = str(canvas.get("id") or "").strip()
            if not canvas_id:
                continue
            container = canvas.find_parent("li")
            if container is None:
                candidate = canvas.parent
                while candidate is not None and len(candidate.find_all("canvas")) == 1:
                    if candidate.find("a") is not None:
                        container = candidate
                        break
                    candidate = candidate.parent
            if container is None:
                continue

            slot_number = ""
            for link in container.find_all("a"):
                href = str(link.get("href") or "")
                link_text = normalize_text(link.get_text(strip=True))
                if not link_text:
                    continue
                if "num=" in href or SLOT_NUMBER_TEXT_PATTERN.fullmatch(link_text):
                    slot_number = link_text
                    break
            if slot_number:
                canvas_to_slot[canvas_id] = slot_number
        return canvas_to_slot

    @classmethod
    def _extract_graph_last_values_by_canvas_id(cls, soup: BeautifulSoup) -> dict[str, int]:
        last_values_by_id: dict[str, int] = {}
        for script in soup.find_all("script"):
            script_text = script.string if script.string is not None else script.get_text()
            if not script_text or "getElementById" not in script_text:
                continue

            id_matches = list(GRAPH_ELEMENT_ID_PATTERN.finditer(script_text))
            for index, match in enumerate(id_matches):
                canvas_id = match.group(1).strip()
                if not canvas_id:
                    continue
                block_start = match.end()
                block_end = id_matches[index + 1].start() if index + 1 < len(id_matches) else len(script_text)
                block = script_text[block_start:block_end]

                data_match = GRAPH_DATASET_DATA_PATTERN.search(block) or GRAPH_FALLBACK_DATA_PATTERN.search(block)
                if not data_match:
                    continue

                raw_series = data_match.group(1)
                last_finite_value: float | None = None
                for token in raw_series.split(","):
                    parsed = cls._parse_table_number(token)
                    if parsed is not None:
                        last_finite_value = parsed

                if last_finite_value is not None:
                    last_values_by_id[canvas_id] = int(round(last_finite_value))

        return last_values_by_id

    @classmethod
    def extract_graph_differences(cls, soup: BeautifulSoup) -> dict[str, int]:
        canvas_to_slot = cls._extract_canvas_slot_numbers(soup)
        if not canvas_to_slot:
            return {}
        values_by_canvas_id = cls._extract_graph_last_values_by_canvas_id(soup)
        if not values_by_canvas_id:
            return {}

        slot_differences: dict[str, int] = {}
        for canvas_id, slot_number in canvas_to_slot.items():
            if canvas_id in values_by_canvas_id:
                slot_differences[slot_number] = values_by_canvas_id[canvas_id]
        return slot_differences

    def _apply_graph_differences_if_sign_only(
        self,
        soup: BeautifulSoup,
        columns: List[str],
        rows: List[List[str]],
    ) -> tuple[List[str], List[List[str]]]:
        if not rows:
            return columns, rows

        slot_col_index = next((idx for idx, col in enumerate(columns) if col == "台番"), None)
        if slot_col_index is None:
            return columns, rows

        diff_col_index = next((idx for idx, col in enumerate(columns) if col == "差枚"), None)
        if diff_col_index is not None and not self._table_has_only_sign_or_missing_differences(rows, diff_col_index):
            return columns, rows

        graph_differences = self.extract_graph_differences(soup)
        if not graph_differences:
            return columns, rows

        matched_values = [
            graph_differences[slot_key]
            for row in rows
            if slot_col_index < len(row)
            and (slot_key := normalize_text(row[slot_col_index])) in graph_differences
        ]
        if not any(abs(value) > 1 for value in matched_values):
            return columns, rows

        updated_columns = list(columns)
        insert_diff_col = diff_col_index is None
        if insert_diff_col:
            diff_col_index = slot_col_index + 1
            updated_columns.insert(diff_col_index, "差枚")

        games_col_index = next((idx for idx, col in enumerate(updated_columns) if col == "G数"), None)
        payout_col_index = next((idx for idx, col in enumerate(updated_columns) if col == "出率"), None)
        insert_payout_col = payout_col_index is None and games_col_index is not None
        if insert_payout_col:
            payout_col_index = games_col_index + 1
            updated_columns.insert(payout_col_index, "出率")

        updated_rows: List[List[str]] = []
        for row in rows:
            new_row = list(row)
            if insert_diff_col:
                new_row.insert(diff_col_index, "-")
            if insert_payout_col:
                new_row.insert(payout_col_index, "-")
            slot_key = normalize_text(new_row[slot_col_index]) if slot_col_index < len(new_row) else ""
            if slot_key in graph_differences:
                graph_diff = graph_differences[slot_key]
                new_row[diff_col_index] = f"{graph_diff:,}"
                if payout_col_index is not None and games_col_index is not None:
                    games = self._parse_table_number(new_row[games_col_index])
                    if games is not None and games > 0:
                        payout = ((games * 3.0 + graph_diff) / (games * 3.0)) * 100.0
                        new_row[payout_col_index] = f"{payout:.1f}%"
                    else:
                        new_row[payout_col_index] = "-"
            updated_rows.append(new_row)

        return updated_columns, updated_rows

    def _find_machine_data_table(self, soup: BeautifulSoup) -> Tag:
        heading = self._find_data_list_heading(soup)
        if heading:
            table = heading.find_next("table")
            if table:
                return table

        for table in soup.find_all("table"):
            headers = [cell.get_text(strip=True) for cell in table.find_all("th")]
            header_set = set(headers)

            if {"差枚", "G数", "出率"}.issubset(header_set) and ("台番" in header_set or "機種" in header_set):
                return table

        raise ScraperError("機種別のデータ一覧テーブルが見つかりませんでした。")

    def _find_data_list_heading(self, soup: BeautifulSoup) -> Tag | None:
        for heading in soup.find_all("h2"):
            if "データ一覧" in heading.get_text(strip=True):
                return heading
        return None

    def _extract_store_page_year(self, soup: BeautifulSoup) -> int:
        time_tag = soup.find("time", class_="date")
        if time_tag:
            match = re.search(r"(\d{4})年", time_tag.get_text(strip=True))
            if match:
                return int(match.group(1))
        return datetime.now().year

    def _collect_store_date_pages(
        self,
        soup: BeautifulSoup,
        base_url: str,
    ) -> List[StoreDatePage]:
        fallback_year = self._extract_store_page_year(soup)
        current_year = fallback_year
        previous_month: int | None = None
        date_pages: List[StoreDatePage] = []

        for link in soup.select("div.table_wrap table tr td:first-child a"):
            label = link.get_text(strip=True)
            match = STORE_DATE_PATTERN.match(label)
            if not match:
                continue

            explicit_year = match.group(1)
            month = int(match.group(2))
            day = int(match.group(3))
            if explicit_year:
                current_year = int(explicit_year)
            elif previous_month is not None and month > previous_month:
                current_year -= 1

            href = link.get("href")
            if not href:
                previous_month = month
                continue

            parsed_date = datetime(current_year, month, day)
            date_pages.append(
                StoreDatePage(
                    target_date=parsed_date.strftime("%Y-%m-%d"),
                    date_url=urljoin(base_url, href),
                )
            )
            previous_month = month

        return date_pages

    def _parse_store_date_label(
        self,
        label: str,
        fallback_year: int,
    ) -> datetime | None:
        match = STORE_DATE_PATTERN.match(label)
        if not match:
            return None

        year = int(match.group(1)) if match.group(1) else fallback_year
        month = int(match.group(2))
        day = int(match.group(3))
        return datetime(year, month, day)
