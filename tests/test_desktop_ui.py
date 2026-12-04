# -*- coding: utf-8 -*-
"""Offline smoke tests for sidebar navigation and fixed parser controls."""
import importlib.util
import sys
import tkinter as tk
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("rosreestr_ui_tests", ROOT / "src" / "rosreestr_parser_app.py")
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


class TestDesktopUI(unittest.TestCase):
    def setUp(self):
        try:
            probe = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"Tk display unavailable: {exc}")
        probe.destroy()
        import tempfile
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        with patch.object(app, "app_dir", return_value=Path(self.temp.name)), patch.object(app.App, "_check_update_after_launch"):
            self.ui = app.App()
        self.addCleanup(self.ui.destroy)
        self.ui.update_idletasks()

    def test_sidebar_preserves_all_pages_and_home_routes(self):
        ui = self.ui
        self.assertEqual(len(ui._pages), 9)
        self.assertEqual(set(ui._nav_buttons), set(range(9)))
        self.assertEqual(ui._selected_page, 0)
        for index in (1, 2, 3, 4, 5, 6, 8, 7, 0):
            ui._nav_buttons[index].invoke()
            ui.update_idletasks()
            self.assertEqual(ui._selected_page, index)
            self.assertEqual(str(ui._nav_buttons[index].cget("style")), "Selected.Nav.TButton")
            self.assertTrue(ui._pages[index].winfo_ismapped())
            self.assertEqual(sum(p.winfo_ismapped() for p in ui._pages), 1)

    def test_fixed_controls_and_log_are_visible_at_minimum_size(self):
        ui = self.ui
        ui.geometry("1050x680")
        for index, prefix in ((1, ""), (4, "snt_"), (8, "gsk_")):
            ui._select_tab(index)
            ui.update_idletasks()
            self.assertTrue(getattr(ui, prefix + "log_text").winfo_ismapped())
            for suffix in ("start_btn", "continue_btn", "pause_btn", "stop_btn"):
                button = getattr(ui, prefix + suffix)
                self.assertTrue(button.winfo_ismapped())
                self.assertLessEqual(button.winfo_rootx() + button.winfo_width(), ui.winfo_rootx() + ui.winfo_width())
            self.assertEqual(str(getattr(ui, prefix + "start_btn").cget("style")), "Primary.TButton")
            ui._scrollable_canvases[index].yview_moveto(1)
            ui.update_idletasks()
            self.assertTrue(getattr(ui, prefix + "log_text").winfo_ismapped())

    def test_navigation_keeps_unsaved_form_values(self):
        ui = self.ui
        ui._select_tab(1)
        ui.vars["start_flat"].set("123")
        ui._select_tab(4)
        ui._select_tab(1)
        self.assertEqual(ui.vars["start_flat"].get(), "123")


if __name__ == "__main__":
    unittest.main()
