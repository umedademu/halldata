from __future__ import annotations

from datetime import datetime
from pathlib import Path
import queue
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

from bs4 import BeautifulSoup

from main import DEFAULT_MINREPO_FETCH_MODE, MINREPO_FETCH_MODE_BROWSER, FetchCancelled, MinRepoApp
from minrepo_browser import MinRepoBrowserError, MinRepoBrowserLoader
from minrepo_scraper import MinRepoScraper, ScraperAccessError, StoreDatePage


URL = "https://min-repo.com/3356398/"
STORE_URL = "https://min-repo.com/tag/test/"
DATA_HTML = '<h1>9/17 店舗</h1><div class="tab_content"><h2>機種別データ</h2><table><tr><th>機種</th><th>平均G数</th></tr><tr data-count="2"><td><a href="?kishu=test">機種名</a></td><td>123</td></tr></table></div>'


class MinRepoBrowserTests(unittest.TestCase):
    def loader_with_page(self, html=DATA_HTML):
        loader = MinRepoBrowserLoader(visible=False)
        page = mock.Mock()
        page.url = URL
        page.is_closed.return_value = False
        page.content.return_value = html
        page.reload.return_value = SimpleNamespace(status=200)
        page.goto.return_value = SimpleNamespace(status=200)
        loader._page = page
        loader._wait = mock.Mock()
        return loader, page

    def test_waits_for_automatic_page_reload_then_reads_data(self):
        loader, page = self.loader_with_page()
        page.content.side_effect = ['<script>location.reload()</script>', DATA_HTML]
        self.assertEqual(loader.fetch_html(URL), DATA_HTML)
        page.reload.assert_called_once()
        loader._wait.assert_any_call(0.25)

    def test_empty_response_is_failure_not_no_data(self):
        loader, _page = self.loader_with_page('')
        with mock.patch('minrepo_browser.time.monotonic', side_effect=[0, 0, 21, 21]):
            with self.assertRaisesRegex(MinRepoBrowserError, 'ブラウザを表示'):
                loader.fetch_html(URL)

    def test_refuses_other_date_or_machine_after_redirect(self):
        loader, page = self.loader_with_page()
        page.url = "https://min-repo.com/3326861/"
        with mock.patch('minrepo_browser.time.monotonic', side_effect=[0, 0, 1, 21, 21]):
            with self.assertRaises(MinRepoBrowserError):
                loader.fetch_html(URL)

    def test_rejected_response_is_reported(self):
        loader, page = self.loader_with_page()
        page.reload.return_value = SimpleNamespace(status=403)
        with self.assertRaisesRegex(MinRepoBrowserError, '403'):
            loader.fetch_html(URL)

    def test_cancel_interrupts_page_wait_and_releases_navigation_lock(self):
        loader, _page = self.loader_with_page('')
        loader.check_cancelled = mock.Mock(side_effect=[None, FetchCancelled()])
        with mock.patch('minrepo_browser.time.monotonic', return_value=1000):
            with self.assertRaises(FetchCancelled):
                loader.fetch_html(URL)
        self.assertTrue(loader._navigation_lock.acquire(blocking=False))
        loader._navigation_lock.release()

    def test_navigation_spacing_is_shared_between_operations(self):
        loader, _page = self.loader_with_page()
        with mock.patch.object(MinRepoBrowserLoader, '_last_navigation_at', 99), mock.patch(
            'minrepo_browser.time.monotonic', return_value=100
        ), mock.patch('minrepo_browser.random.uniform', return_value=3):
            with loader._serial_navigation():
                pass
        loader._wait.assert_called_once_with(2)

    def test_rejects_external_or_credential_bearing_urls_before_launch(self):
        loader = MinRepoBrowserLoader()
        for url in ['https://example.com/', 'https://min-repo.com.evil.test/', 'https://user@min-repo.com/']:
            with self.subTest(url=url), mock.patch.object(loader, '_open') as launch:
                with self.assertRaises(MinRepoBrowserError):
                    loader.fetch_html(url)
                launch.assert_not_called()

    def test_closes_remaining_resources_when_one_close_fails(self):
        loader = MinRepoBrowserLoader()
        context, browser, playwright = mock.Mock(), mock.Mock(), mock.Mock()
        context.close.side_effect = RuntimeError('already closed')
        loader._context, loader._browser, loader._playwright = context, browser, playwright
        loader.close()
        browser.close.assert_called_once()
        playwright.stop.assert_called_once()
        loader.close()
        self.assertIsNone(loader._page)

    def test_browser_scope_is_thread_local_and_closes_on_cancel(self):
        scraper = MinRepoScraper()
        observed = []
        with mock.patch('minrepo_browser.MinRepoBrowserLoader') as factory:
            factory.return_value.fetch_html.return_value = DATA_HTML
            with self.assertRaises(FetchCancelled):
                with scraper.browser_session(visible=False, check_cancelled=lambda: None, notify=lambda m: None):
                    self.assertEqual(scraper.fetch_html(URL), DATA_HTML)
                    thread = threading.Thread(target=lambda: observed.append(scraper.browser_mode_active))
                    thread.start()
                    thread.join()
                    raise FetchCancelled()
            factory.return_value.close.assert_called_once()
        self.assertEqual(observed, [False])
        self.assertFalse(scraper.browser_mode_active)
        with mock.patch.object(scraper.session, 'get') as http_get:
            http_get.return_value.text = '通常取得'
            self.assertEqual(scraper.fetch_html(URL), '通常取得')

    def test_access_failure_does_not_trim_or_fallback_to_older_day(self):
        scraper = MinRepoScraper()
        day = StoreDatePage(target_date='2026-09-17', date_url=URL)
        with mock.patch.object(scraper, '_load_machine_entries_from_date_page', side_effect=ScraperAccessError('表示失敗')):
            with self.assertRaises(ScraperAccessError):
                scraper._trim_unavailable_latest_date_pages([day])
            with mock.patch.object(scraper, '_collect_store_date_pages', return_value=[day]):
                with self.assertRaises(ScraperAccessError):
                    scraper._load_latest_available_date_page_on_or_before(
                        BeautifulSoup('', 'html.parser'), STORE_URL, datetime(2026, 9, 17)
                    )

    def test_browser_selection_is_saved_without_changing_default(self):
        app = MinRepoApp.__new__(MinRepoApp)
        app._update_button_states = mock.Mock()
        with TemporaryDirectory() as directory:
            app.persistence_service = SimpleNamespace(root_dir=Path(directory))
            self.assertEqual(app._load_saved_minrepo_fetch_mode(), DEFAULT_MINREPO_FETCH_MODE)
            self.assertTrue(app._load_saved_minrepo_browser_visible())
            app.minrepo_fetch_mode_var = SimpleNamespace(get=lambda: MINREPO_FETCH_MODE_BROWSER)
            app.minrepo_browser_visible_var = SimpleNamespace(get=lambda: False)
            app._on_minrepo_fetch_settings_changed()
            self.assertEqual(app._load_saved_minrepo_fetch_mode(), MINREPO_FETCH_MODE_BROWSER)
            self.assertFalse(app._load_saved_minrepo_browser_visible())
            options = app._minrepo_fetch_parallel_options()
            self.assertEqual((options.date_workers, options.machine_workers), (1, 1))

    def test_other_source_releases_browser_without_disabling_browser_mode(self):
        app = MinRepoApp.__new__(MinRepoApp)
        app.scraper = MinRepoScraper()
        with mock.patch('minrepo_browser.MinRepoBrowserLoader') as factory:
            loader = factory.return_value
            loader.fetch_html.return_value = DATA_HTML
            with app.scraper.browser_session(visible=False, check_cancelled=lambda: None, notify=lambda m: None):
                app.scraper.fetch_html(URL)

                def fetch_other_source():
                    loader.close.assert_called_once()
                    return '取得完了'

                self.assertEqual(app._run_with_daidata_online_lock(fetch_other_source), '取得完了')
                self.assertTrue(app.scraper.browser_mode_active)
                self.assertEqual(app.scraper.fetch_html(URL), DATA_HTML)
        self.assertFalse(app.scraper.browser_mode_active)

    def test_quit_waits_for_browser_worker_to_clean_up(self):
        app = MinRepoApp.__new__(MinRepoApp)
        app.root = mock.Mock()
        app.status_var = mock.Mock()
        app.minrepo_cancel_event, app.site7_cancel_event = threading.Event(), threading.Event()
        worker = mock.Mock()
        worker.is_alive.return_value = True
        app._minrepo_browser_workers = [worker]
        app.tray_icon = None
        app.site7_scraper = mock.Mock()
        app._quit_application()
        self.assertTrue(app.minrepo_cancel_event.is_set())
        self.assertTrue(app.site7_cancel_event.is_set())
        app.root.destroy.assert_not_called()
        app.root.after.assert_called_once_with(100, app._quit_application)
        worker.is_alive.return_value = False
        app._quit_application()
        app.root.destroy.assert_called_once()

    def test_background_workers_use_selected_mode_and_release_browser(self):
        for operation in ['fetch', 'scheduled_fetch', 'minrepo_priority_watch', 'site7_fetch', 'scheduled_site7_fetch']:
            with self.subTest(operation=operation):
                app = MinRepoApp.__new__(MinRepoApp)
                app.root = mock.Mock()
                app._update_button_states = mock.Mock()
                app.result_queue = queue.Queue()
                app.scraper = MinRepoScraper()
                app.minrepo_fetch_mode_var = SimpleNamespace(get=lambda: MINREPO_FETCH_MODE_BROWSER)
                app.minrepo_browser_visible_var = SimpleNamespace(get=lambda: False)
                observed = []
                with mock.patch('minrepo_browser.MinRepoBrowserLoader') as factory:
                    app._start_worker(lambda: observed.append(app.scraper.browser_mode_active), operation_kind=operation)
                    for worker in app._minrepo_browser_workers:
                        worker.join(timeout=3)
                        self.assertFalse(worker.is_alive())
                    factory.return_value.close.assert_called_once()
                    self.assertFalse(factory.call_args.kwargs['visible'])
                self.assertEqual(observed, [True])


if __name__ == '__main__':
    unittest.main()
