# -*- coding: utf-8 -*-
"""Offline worker lifecycle tests; no browser, network or property data."""
from __future__ import annotations

import importlib.util
import queue
import sys
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("rosreestr_worker_lifecycle_tests", ROOT / "src" / "rosreestr_parser_app.py")
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


class TestWorkerLifecycle(unittest.TestCase):
    def make_worker(self, **cfg):
        pause = threading.Event()
        pause.set()
        worker = app.ParserWorker(cfg, queue.Queue(), threading.Event(), pause, threading.Event())
        worker.context = Mock()
        worker.playwright = Mock()
        worker.page = object()
        self.addCleanup(self.cleanup_worker, worker)
        return worker

    def cleanup_worker(self, worker):
        worker.request_shutdown()
        if worker.is_alive():
            worker.join(timeout=3)
        self.assertFalse(worker.is_alive())

    def wait_for(self, predicate):
        deadline = time.monotonic() + 3
        while not predicate() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(predicate())

    def start_active(self, worker):
        entered = threading.Event()
        excel = Mock()
        excel.log_path = None

        def run_inner():
            worker.excel = excel
            entered.set()
            if not worker.stop_event.wait(3):
                raise AssertionError("stop not received")
            raise app.StopRequested("Synthetic stop")

        worker._run_inner = Mock(side_effect=run_inner)
        worker.start()
        self.assertTrue(entered.wait(3))
        return excel

    def make_ui(self, worker):
        ui = SimpleNamespace(worker=worker, stop_event=worker.stop_event,
                             _prompted_close_task_id=0, log=Mock(),
                             refresh_action_buttons=Mock())
        ui._ask_close_browser = lambda *args: app.App._ask_close_browser(ui, *args)
        return ui

    def test_stop_saves_excel_keeps_context_and_can_restart(self):
        worker = self.make_worker(parser_mode="oss", quiet_api_mode=True)
        context, playwright, page = worker.context, worker.playwright, worker.page
        excel = self.start_active(worker)
        app.App.stop_worker(self.make_ui(worker))
        self.wait_for(lambda: worker.idle)
        excel.save.assert_called_once()
        self.assertTrue(worker._task_stopped)
        self.assertTrue(worker.is_alive())
        self.assertIs(worker.page, page)
        context.close.assert_not_called()
        playwright.stop.assert_not_called()
        second = threading.Event()

        def run_again():
            self.assertFalse(worker.stop_event.is_set())
            self.assertIs(worker.page, page)
            second.set()

        worker._run_inner = Mock(side_effect=run_again)
        worker.request_next_task({"parser_mode": "snt"})
        self.assertTrue(second.wait(3))
        self.wait_for(lambda: worker.idle and worker.completed_task_id == 2)
        self.assertFalse(worker._task_stopped)
        worker.request_shutdown()
        worker.join(timeout=3)
        context.close.assert_called_once()
        playwright.stop.assert_called_once()

    def test_stop_overrides_automatic_close_until_confirmed(self):
        worker = self.make_worker(close_browser_after_finish=True)
        context = worker.context
        self.start_active(worker)
        worker.request_stop()
        self.wait_for(lambda: worker.idle)
        context.close.assert_not_called()
        ui = self.make_ui(worker)
        with patch.object(app.messagebox, "askyesno", return_value=False) as ask:
            app.App.stop_worker(ui)
            ask.assert_called_once()
        self.assertTrue(worker.is_alive())
        context.close.assert_not_called()
        with patch.object(app.messagebox, "askyesno", return_value=True) as ask:
            app.App.stop_worker(ui)
            ask.assert_called_once()
        worker.join(timeout=3)
        context.close.assert_called_once()

    def test_normal_completion_respects_automatic_close(self):
        worker = self.make_worker(close_browser_after_finish=True)
        context = worker.context
        worker._run_inner = Mock()
        worker.start()
        worker.join(timeout=3)
        self.assertFalse(worker.is_alive())
        context.close.assert_called_once()

    def test_idle_stop_asks_instead_of_implicitly_closing(self):
        worker = self.make_worker()
        context = worker.context
        worker._run_inner = Mock()
        worker.start()
        self.wait_for(lambda: worker.idle)
        ui = self.make_ui(worker)
        with patch.object(app.messagebox, "askyesno", return_value=False):
            app.App.stop_worker(ui)
        self.assertEqual(ui._prompted_close_task_id, 1)
        self.assertFalse(worker.shutdown_event.is_set())
        context.close.assert_not_called()
        with patch.object(app.messagebox, "askyesno", return_value=True):
            app.App.stop_worker(ui)
        worker.join(timeout=3)
        context.close.assert_called_once()

    def test_stop_releases_pause_and_manual_wait(self):
        worker = self.make_worker()
        entered = threading.Event()

        def run_inner():
            entered.set()
            worker.wait_manual_continue("Synthetic wait")

        worker._run_inner = Mock(side_effect=run_inner)
        worker.start()
        self.assertTrue(entered.wait(3))
        worker.pause_event.clear()
        worker.request_stop()
        self.wait_for(lambda: worker.idle)
        self.assertTrue(worker.pause_event.is_set())
        self.assertTrue(worker._task_stopped)
        self.assertFalse(worker.shutdown_event.is_set())

    def test_explicit_shutdown_during_task_saves_and_closes(self):
        worker = self.make_worker()
        context = worker.context
        excel = self.start_active(worker)
        worker.request_shutdown()
        worker.join(timeout=3)
        self.assertFalse(worker.is_alive())
        excel.save.assert_called_once()
        context.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
