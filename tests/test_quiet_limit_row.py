# -*- coding: utf-8 -*-
"""Offline tests for the quiet-mode waiting row and manual check."""
import importlib.util
import queue
import sys
import tempfile
import threading
import tkinter as tk
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, Mock

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("rosreestr_limit_row_tests", ROOT / "src" / "rosreestr_parser_app.py")
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


class TestLimitWait(unittest.TestCase):
    def make_worker(self):
        pause = threading.Event()
        pause.set()
        return app.ParserWorker({"parser_mode": "oss", "quiet_api_mode": True},
                                queue.Queue(), threading.Event(), pause, threading.Event())

    def test_failed_probe_keeps_deadline_and_same_request(self):
        for retry_after, expected in ((None, 600), (700, 820)):
            with self.subTest(retry_after=retry_after):
                w = self.make_worker()
                clock = [0.0]
                calls = []
                state_seen = []
                def request(path, params, *, auto_retry):
                    calls.append((round(clock[0]), path, params, auto_retry))
                    if len(calls) == 1:
                        raise app.QuietApiRateLimit("Synthetic limit")
                    if len(calls) == 2:
                        raise app.QuietApiRateLimit("Synthetic limit", retry_after)
                    return []
                def sleep(seconds):
                    clock[0] += seconds
                    state = w._quiet_limit_wait
                    if state and clock[0] >= 120 and not state_seen:
                        self.assertTrue(state.request())
                        self.assertFalse(state.request())
                        state_seen.append(state)
                    elif state and state_seen:
                        self.assertIs(state, state_seen[0])
                        self.assertFalse(state.request())
                w._quiet_request_once = request
                with patch.object(app.time, "monotonic", side_effect=lambda: clock[0]), patch.object(app.time, "sleep", side_effect=sleep):
                    self.assertEqual(w.quiet_request(app.QUIET_SEARCH_PATH, {"term": "Synthetic"}), [])
                self.assertEqual([x[0] for x in calls], [0, 120, expected])
                self.assertEqual([x[3] for x in calls], [False, False, True])
                self.assertTrue(all(x[1:3] == calls[0][1:3] for x in calls))
                self.assertIsNone(w._quiet_limit_wait)

    def test_retry_after_prevents_early_check(self):
        with patch.object(app.time, "monotonic", return_value=100) as clock:
            state = app.QuietLimitWait(600, 300, 3)
            self.assertEqual(state.snapshot(), (600, False))
            self.assertFalse(state.request())
            clock.return_value = 399
            self.assertFalse(state.request())
            clock.return_value = 400
            self.assertTrue(state.request())
            self.assertTrue(state.consume())
            self.assertFalse(state.request())

    def test_successful_manual_check_finishes_wait(self):
        w = self.make_worker()
        clock = [0.0]
        w._quiet_request_once = Mock(side_effect=[app.QuietApiRateLimit("Synthetic limit"), []])
        def sleep(seconds):
            clock[0] += seconds
            if clock[0] >= 10 and not w._quiet_limit_wait.used:
                self.assertTrue(w._quiet_limit_wait.request())
        with patch.object(app.time, "monotonic", side_effect=lambda: clock[0]), patch.object(app.time, "sleep", side_effect=sleep):
            self.assertEqual(w.quiet_request(app.QUIET_CARD_PATH, {}), [])
        self.assertLess(clock[0], 11)
        self.assertIsNone(w._quiet_limit_wait)
        self.assertEqual(w._quiet_request_once.call_count, 2)

    def test_stop_clears_wait_without_retry(self):
        w = self.make_worker()
        w._quiet_request_once = Mock(side_effect=app.QuietApiRateLimit("Synthetic limit"))
        def stop(_):
            w.request_stop()
        with patch.object(app.time, "sleep", side_effect=stop):
            with self.assertRaises(app.StopRequested):
                w.quiet_request(app.QUIET_SEARCH_PATH, {})
        self.assertIsNone(w._quiet_limit_wait)
        w._quiet_request_once.assert_called_once()


class TestLimitRowUI(unittest.TestCase):
    def test_row_only_visible_in_active_mode_and_below_log(self):
        try:
            probe = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Tk display unavailable: {exc}")
        probe.destroy()
        with tempfile.TemporaryDirectory() as d:
            with patch.object(app, "app_dir", return_value=Path(d)), patch.object(app.App, "_check_update_after_launch"):
                ui = app.App()
            try:
                def settle():
                    ui.after(700, ui.quit)
                    ui.mainloop()
                settle()
                for size in ("1400x900", "1050x680"):
                    ui.geometry(size + "+20+20")
                    settle()
                    for index, mode in ((1, "oss"), (4, "snt"), (8, "gsk")):
                        ui._select_tab(index)
                        settle()
                        w = app.ParserWorker({"parser_mode": "snt" if mode != "oss" else "oss",
                                              "_gsk_mode": mode == "gsk"}, queue.Queue(),
                                             threading.Event(), threading.Event(), threading.Event())
                        w.is_alive = lambda: True
                        w.pause_event.set()
                        w._quiet_limit_wait = app.QuietLimitWait(600, None, 0)
                        ui.worker = w
                        ui._refresh_limit_rows()
                        settle()
                        row, label, button, panel = ui._limit_rows[mode]
                        self.assertTrue(row.winfo_ismapped())
                        self.assertGreaterEqual(row.winfo_rooty(), panel.winfo_rooty() + panel.winfo_height())
                        self.assertLessEqual(row.winfo_rooty() + row.winfo_height(), ui.winfo_rooty() + ui.winfo_height())
                        self.assertTrue(label.get().startswith("До повторного запроса:"))
                        self.assertEqual(str(button.cget("state")), "normal")
                        button.invoke()
                        self.assertTrue(w._quiet_limit_wait.used)
                        self.assertEqual(str(button.cget("state")), "disabled")
                        w.stop_event.set()
                        ui._refresh_limit_rows()
                        self.assertFalse(row.winfo_manager())
                        ui.worker = None
                self.assertTrue(all(not row.winfo_manager() for row, *_ in ui._limit_rows.values()))
            finally:
                ui.worker = None
                ui.destroy()


if __name__ == "__main__":
    unittest.main()
