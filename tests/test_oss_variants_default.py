# -*- coding: utf-8 -*-
"""Address search variants: off by default, with one-time legacy migration."""
from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "src" / "rosreestr_parser_app.py"
spec = importlib.util.spec_from_file_location("oss_variants_default_tests", SOURCE)
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)


class TestVariantsDisabledByDefault(unittest.TestCase):
    def test_program_default_and_example_are_off(self):
        self.assertIs(app.DEFAULT_CONFIG["try_address_variants"], False)
        example = json.loads((SOURCE.parents[1] / "config.example.json").read_text(encoding="utf-8"))
        self.assertIs(example["try_address_variants"], False)

    def test_old_saved_true_is_migrated_off_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            config_path = Path(tmp) / "config.json"
            config_path.write_text(
                json.dumps({"try_address_variants": True, "start_flat": 5}),
                encoding="utf-8",
            )
            cfg = app.load_config(config_path)
            self.assertIs(cfg["try_address_variants"], False)
            self.assertIs(cfg["address_variants_default_off_applied"], True)
            self.assertEqual(cfg["start_flat"], 5)

            app.save_config(config_path, cfg)
            reloaded = app.load_config(config_path)
            self.assertIs(reloaded["try_address_variants"], False)

            # Explicitly enable and save after migration: respect this choice.
            reloaded["try_address_variants"] = True
            app.save_config(config_path, reloaded)
            self.assertIs(app.load_config(config_path)["try_address_variants"], True)

    def test_saved_profile_and_user_choice(self):
        old_profile = {"try_address_variants": True, "address_prefix": "г Тестоград ул Примерная д 42"}
        migrated = app.migrate_legacy_address_variants(old_profile)
        self.assertIs(migrated["try_address_variants"], False)
        self.assertEqual(migrated["address_prefix"], old_profile["address_prefix"])
        migrated["try_address_variants"] = True
        self.assertIs(app.migrate_legacy_address_variants(migrated)["try_address_variants"], True)

    def test_new_config_missing_option_defaults_off(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text("{}", encoding="utf-8")
            self.assertIs(app.load_config(path)["try_address_variants"], False)

    def test_snt_default_example_and_legacy_migration(self):
        self.assertIs(app.DEFAULT_CONFIG["snt_try_address_variants"], False)
        example = json.loads((SOURCE.parents[1] / "config.example.json").read_text(encoding="utf-8"))
        self.assertIs(example["snt_try_address_variants"], False)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps({"snt_try_address_variants": True,
                                       "try_address_variants": True,
                                       "address_variants_default_off_applied": True}), encoding="utf-8")
            cfg = app.load_config(path)
            self.assertIs(cfg["snt_try_address_variants"], False)
            self.assertIs(cfg["try_address_variants"], True)
            self.assertIs(cfg["snt_address_variants_default_off_applied"], True)
            cfg["snt_try_address_variants"] = True
            app.save_config(path, cfg)
            self.assertIs(app.load_config(path)["snt_try_address_variants"], True)


class TestParserLogActions(unittest.TestCase):
    def shell(self, root):
        ui = SimpleNamespace(base_dir=root, cfg={}, vars={}, snt_vars={},
                             log_text=Mock(), snt_log_text=Mock(),
                             clipboard_clear=Mock(), clipboard_append=Mock())
        ui.log_text.get.return_value = "Журнал ОСС"
        ui.snt_log_text.get.return_value = "Журнал СНТ"
        return ui

    def test_log_actions_target_only_chosen_widget(self):
        ui = self.shell(Path("."))
        app.App.copy_selected_log(ui, ui.snt_log_text)
        ui.clipboard_append.assert_called_once_with("Журнал СНТ")
        ui.snt_log_text.get.assert_called_once_with("sel.first", "sel.last")
        app.App.copy_all_log(ui, ui.log_text)
        ui.clipboard_append.assert_called_with("Журнал ОСС")
        app.App.select_all_log(ui, ui.snt_log_text)
        ui.snt_log_text.tag_add.assert_called_once_with("sel", "1.0", "end-1c")
        ui.log_text.tag_add.assert_not_called()
        with patch.object(app.messagebox, "askyesno", return_value=False):
            app.App.clear_log(ui, ui.snt_log_text)
        ui.snt_log_text.delete.assert_not_called()
        with patch.object(app.messagebox, "askyesno", return_value=True):
            app.App.clear_log(ui, ui.snt_log_text)
        ui.snt_log_text.delete.assert_called_once_with("1.0", app.tk.END)
        ui.log_text.delete.assert_not_called()

    def test_save_selected_tab_utf8_and_cancel(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ui = self.shell(root)
            output_dir = root / "output"
            output_dir.mkdir()
            ui.snt_vars["snt_output_path"] = Mock(get=Mock(return_value="output/synthetic.xlsx"))
            path = output_dir / "synthetic.txt"
            with patch.object(app.filedialog, "asksaveasfilename", return_value=str(path)) as dialog, patch.object(app.messagebox, "showinfo"):
                app.App.save_log_txt(ui, ui.snt_log_text, "snt")
            self.assertEqual(path.read_text(encoding="utf-8-sig"), "Журнал СНТ")
            self.assertEqual(dialog.call_args.kwargs["initialdir"], str(output_dir))
            self.assertTrue(dialog.call_args.kwargs["initialfile"].startswith("log_snt_"))
            ui.log_text.get.assert_not_called()
            with patch.object(app.filedialog, "asksaveasfilename", return_value=""):
                app.App.save_log_txt(ui, ui.log_text, "oss")
            self.assertEqual(list(output_dir.glob("*.txt")), [path])

    def test_empty_log_and_keyboard(self):
        ui = self.shell(Path("."))
        ui.snt_log_text.get.return_value = ""
        with patch.object(app.filedialog, "asksaveasfilename") as dialog, patch.object(app.messagebox, "showinfo"):
            app.App.save_log_txt(ui, ui.snt_log_text, "snt")
        dialog.assert_not_called()
        ui.select_all_log = Mock()
        ui.copy_selected_log = Mock()
        self.assertEqual(app.App._log_ctrl_keypress(ui, SimpleNamespace(keycode=65, widget=ui.snt_log_text)), "break")
        ui.select_all_log.assert_called_once_with(ui.snt_log_text)
        self.assertEqual(app.App._log_ctrl_keypress(ui, SimpleNamespace(keycode=67, widget=ui.log_text)), "break")
        ui.copy_selected_log.assert_called_once_with(ui.log_text)


if __name__ == "__main__":
    unittest.main()
