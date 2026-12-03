# -*- coding: utf-8 -*-
"""Offline tests for persistent section highlighting and manual confirmation."""
import importlib.util
import queue
import sys
import tempfile
import threading
import tkinter as tk
import unittest
from pathlib import Path
from tkinter import ttk
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("rosreestr_action_state_tests", ROOT / "src" / "rosreestr_parser_app.py")
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


def worker(cfg=None):
    pause = threading.Event()
    pause.set()
    return app.ParserWorker(cfg or {"parser_mode": "oss"}, queue.Queue(),
                            threading.Event(), pause, threading.Event())


class TestManualConfirmation(unittest.TestCase):
    def test_only_one_confirmation_per_wait_and_no_stale_signal(self):
        w = worker()
        self.assertFalse(w.request_manual_continue())
        self.assertFalse(w.ready_event.is_set())
        results = []
        for _ in range(2):
            def wait():
                results.append(w.wait_manual_continue("Synthetic wait"))
            t = threading.Thread(target=wait, daemon=True)
            t.start()
            try:
                self.assertTrue(w._manual_waiting.wait(2))
                w.pause_event.clear()
                self.assertFalse(w.request_manual_continue())
                w.pause_event.set()
                self.assertTrue(w.request_manual_continue())
                self.assertFalse(w.request_manual_continue())
                t.join(2)
                self.assertFalse(t.is_alive())
                self.assertFalse(w.manual_continue_available())
                self.assertFalse(w.ready_event.is_set())
            finally:
                if t.is_alive():
                    w.request_stop()
                    t.join(2)
        self.assertEqual(results, [True, True])

    def test_stop_releases_manual_wait_without_confirmation(self):
        w = worker()
        stopped = threading.Event()
        def wait():
            try:
                w.wait_manual_continue("Synthetic wait")
            except app.StopRequested:
                stopped.set()
        t = threading.Thread(target=wait, daemon=True)
        t.start()
        self.assertTrue(w._manual_waiting.wait(2))
        w.request_stop()
        t.join(2)
        self.assertTrue(stopped.is_set())
        self.assertFalse(w.manual_continue_available())
        self.assertFalse(w._manual_waiting.is_set())


class TestButtonStatesUI(unittest.TestCase):
    def test_sections_and_active_manual_button(self):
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
                    ui.after(500, ui.quit)
                    ui.mainloop()
                settle()
                style = ttk.Style(ui)
                self.assertEqual(style.lookup("Open.Section.TButton", "background"), "#DCE9FF")
                self.assertNotIn(".focus", str(style.layout("Open.Section.TButton")))
                self.assertEqual(style.lookup("Section.TButton", "bordercolor", ("focus",)), "#2563EB")
                for size in ("1400x900", "1050x680"):
                    ui.geometry(size + "+20+20")
                    settle()
                    for index, mode, name in ((1, "oss", "continue_btn"), (4, "snt", "snt_continue_btn"), (8, "gsk", "gsk_continue_btn")):
                        ui._select_tab(index)
                        settle()
                        page = ui._pages[index]
                        sections = [b for b in ui._section_buttons.values() if b.winfo_ismapped()]
                        for b in sections:
                            b.invoke()
                            settle()
                            self.assertEqual(str(b.cget("style")), "Open.Section.TButton")
                            self.assertTrue(b._section_body.winfo_ismapped())
                            self.assertGreaterEqual(b.winfo_width(), b.winfo_reqwidth())
                            b.invoke()
                            settle()
                            self.assertEqual(str(b.cget("style")), "Section.TButton")
                            self.assertFalse(b._section_body.winfo_ismapped())
                        w = app.ParserWorker({"parser_mode": "oss" if mode == "oss" else "snt", "_gsk_mode": mode == "gsk"},
                                             queue.Queue(), ui.ready_event, ui.pause_event, ui.stop_event)
                        w.is_alive = lambda: True
                        w.pause_event.set()
                        ui.worker = w
                        buttons = [ui.continue_btn, ui.snt_continue_btn, ui.gsk_continue_btn]
                        btn = getattr(ui, name)
                        ui.refresh_action_buttons()
                        self.assertTrue(all(b.instate(["disabled"]) for b in buttons))
                        ui.continue_manual()
                        self.assertFalse(w.ready_event.is_set())
                        w._manual_waiting.set()
                        ui.refresh_action_buttons()
                        self.assertFalse(btn.instate(["disabled"]))
                        self.assertEqual(str(btn.cget("style")), "Primary.TButton")
                        self.assertTrue(all(b.instate(["disabled"]) for b in buttons if b is not btn))
                        w.pause_event.clear()
                        ui.refresh_action_buttons()
                        self.assertTrue(btn.instate(["disabled"]))
                        w.pause_event.set()
                        ui.refresh_action_buttons()
                        btn.invoke()
                        self.assertTrue(w.ready_event.is_set())
                        self.assertTrue(btn.instate(["disabled"]))
                        w._manual_waiting.clear()
                        w.ready_event.clear()
                        w.idle = True
                        ui._prompted_close_task_id = w.completed_task_id
                        ui.refresh_action_buttons()
                        self.assertTrue(all(b.instate(["disabled"]) for b in buttons))
                        ui.worker = None
                print("ACTION_STATES_UI_PASS")
            finally:
                ui.worker = None
                ui.destroy()


if __name__ == "__main__":
    unittest.main()
