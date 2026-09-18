from __future__ import annotations

from contextlib import contextmanager
import random
import threading
import time
from typing import Callable
from urllib.parse import parse_qsl, urlsplit

from bs4 import BeautifulSoup


class MinRepoBrowserError(RuntimeError):
    pass


class MinRepoBrowserLoader:
    """一回の取得操作でブラウザを使い回す。同じ作業用スレッドから使用する。"""

    _navigation_lock = threading.Lock()
    _last_navigation_at = 0.0

    def __init__(
        self,
        *,
        visible: bool = True,
        check_cancelled: Callable[[], None] = lambda: None,
        notify: Callable[[str], None] = lambda message: None,
    ) -> None:
        self.visible = visible
        self.check_cancelled = check_cancelled
        self.notify = notify
        self._playwright = None
        self._browser = None
        self._context = None
        self._page = None

    def _open(self) -> None:
        if self._page is not None:
            return
        try:
            from playwright.sync_api import sync_playwright

            self._playwright = sync_playwright().start()
            self._browser = self._playwright.chromium.launch(headless=not self.visible)
            self._context = self._browser.new_context(locale="ja-JP")
            self._page = self._context.new_page()
        except Exception as exc:
            self.close()
            raise MinRepoBrowserError(
                "みんレポ用ブラウザを起動できませんでした。ブラウザの導入状態を確認してください。"
            ) from exc

    def close(self) -> None:
        # 正常終了・失敗・中止のどの場合も、作業用ブラウザを残さない。
        for resource, method in ((self._context, "close"), (self._browser, "close"), (self._playwright, "stop")):
            if resource is not None:
                try:
                    getattr(resource, method)()
                except Exception:
                    pass
        self._page = self._context = self._browser = self._playwright = None

    def _wait(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.check_cancelled()
            # ブラウザ内の追加通信と画面遷移も待機中に進める。
            self._page.wait_for_timeout(min(100, max(1, int((deadline - time.monotonic()) * 1000))))
        self.check_cancelled()

    @contextmanager
    def _serial_navigation(self):
        while not self._navigation_lock.acquire(timeout=0.1):
            self.check_cancelled()
        try:
            delay = random.uniform(2, 4)
            elapsed = time.monotonic() - type(self)._last_navigation_at
            if elapsed < delay:
                self._wait(delay - elapsed)
            yield
        finally:
            type(self)._last_navigation_at = time.monotonic()
            self._navigation_lock.release()

    @staticmethod
    def _validate_url(url: str) -> None:
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https" or parsed.hostname != "min-repo.com"
            or parsed.port not in (None, 443) or parsed.username is not None or parsed.password is not None
        ):
            raise MinRepoBrowserError("みんレポ以外のページはブラウザ取得の対象にできません。")

    @staticmethod
    def _matches_target(actual_url: str, requested_url: str) -> bool:
        actual, requested = urlsplit(actual_url), urlsplit(requested_url)
        return (
            actual.scheme == requested.scheme and actual.netloc == requested.netloc
            and actual.path.rstrip("/") == requested.path.rstrip("/")
            and sorted(parse_qsl(actual.query)) == sorted(parse_qsl(requested.query))
        )

    @staticmethod
    def _has_data(html: str) -> bool:
        soup = BeautifulSoup(html, "html.parser")
        if soup.find("h1") is None:
            return False
        for table in soup.find_all("table"):
            headers = {cell.get_text(strip=True) for cell in table.find_all("th")}
            if {"機種", "平均G数"} <= headers or {"台番", "G数"} <= headers or {"日付", "平均G"} <= headers:
                return True
        return False

    def fetch_html(self, url: str, referer: str | None = None) -> str:
        self._validate_url(url)
        if referer:
            self._validate_url(referer)
        self.check_cancelled()
        self._open()
        from playwright.sync_api import Error as PlaywrightError

        try:
            with self._serial_navigation():
                current_url = self._page.url
                self.notify("みんレポをブラウザで読み込み中...")
                if current_url != url:
                    response = self._page.goto(
                        url,
                        referer=referer or (current_url if current_url.startswith("https://min-repo.com/") else None),
                        wait_until="domcontentloaded",
                        timeout=30000,
                    )
                else:
                    response = self._page.reload(wait_until="domcontentloaded", timeout=30000)
                if response is not None and response.status >= 400:
                    raise MinRepoBrowserError(f"みんレポのページを開けませんでした。（応答番号: {response.status}）")
                deadline = time.monotonic() + (60 if self.visible else 20)
                notified = False
                while time.monotonic() < deadline:
                    self.check_cancelled()
                    if self._page.is_closed():
                        raise MinRepoBrowserError("みんレポ用ブラウザが閉じられました。取得をやり直してください。")
                    try:
                        html = self._page.content()
                    except PlaywrightError:
                        # サイト側の自動再読み込み中は、次の画面を待つ。
                        self._wait(0.25)
                        continue
                    if self._matches_target(self._page.url, url) and self._has_data(html):
                        return html
                    if not notified:
                        self.notify(
                            "みんレポの表示待ちです。確認画面が出た場合はブラウザを確認してください。"
                            if self.visible else "非表示のブラウザでみんレポのデータ表を待っています..."
                        )
                        notified = True
                    self._wait(0.25)
                guidance = "ブラウザの確認画面を確認して再実行してください。" if self.visible else "「ブラウザを表示」をオンにして再実行してください。"
                raise MinRepoBrowserError(f"みんレポのデータ表を表示できませんでした。{guidance}")
        except PlaywrightError as exc:
            raise MinRepoBrowserError("みんレポのブラウザ読み込みに失敗しました。通信状態や確認画面を確認してください。") from exc
