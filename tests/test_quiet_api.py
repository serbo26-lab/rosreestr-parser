# -*- coding: utf-8 -*-
"""Offline regressions for experimental API mode. Synthetic records only."""
from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from openpyxl import Workbook, load_workbook

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("rosreestr_quiet_api_tests", ROOT / "src" / "rosreestr_parser_app.py")
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)

C1 = "00:00:000000:1001"
C2 = "00:00:000000:1002"
ADDR = "г. Тестоград, ул. Макетная, д. 42, кв. 8"
QUERY = "г Тестоград ул Макетная д 42 кв 8"
R1 = "00-00/001/2020-001"
R2 = "00-00/001/2020-002"


def search_item(cad=C1, address=ADDR, actual=True):
    return {"cadnum": cad, "full_name": address, "actual": actual, "type": "FLAT"}


def right(part, reg=R1, kind="Общая долевая собственность", ownership="01"):
    return {"rightTypeDesc": kind, "rightNumber": reg, "rightRegDate": 1577836800000,
            "part": part, "ownershipType": ownership}


def card(cad=C1, rights=None, status="1", address=ADDR):
    return {"count": 1, "elements": [{
        "cadNumber": cad, "status": status, "objType": "002001003000",
        "address": {"readableAddress": address}, "area": "45.5",
        "purpose": "206002000000", "rights": [] if rights is None else rights,
    }]}


def parse(payload, cad=C1, actual=True):
    return app.quiet_api_card(payload, {"cad": cad, "actual": actual}, "8", QUERY,
                              strict_street=True, strict_house=True)


def worker_shell():
    w = app.ParserWorker.__new__(app.ParserWorker)
    w.cfg = {"parser_mode": "oss", "quiet_api_mode": True, "resume_enabled": False,
             "strict_house_match": True, "strict_street_match": True}
    w.metrics = {}
    w.processed_cadastrals = set()
    w.page = object()
    w.log = Mock()
    w.wait_control = lambda: True
    w.detect_captcha = lambda: False
    w.detect_rate_limit = lambda: False
    w.is_login_page = lambda: False
    w.controlled_sleep = Mock(return_value=True)
    w.wait_manual_continue = Mock(side_effect=app.StopRequested("Synthetic manual stop"))
    w._quiet_numbered_active = True
    return w


class TestQuietMapping(unittest.TestCase):
    def test_default_and_supported_modes(self):
        self.assertFalse(app.DEFAULT_CONFIG["quiet_api_mode"])
        self.assertFalse(app.quiet_api_enabled({}))
        for mode in ("oss", "cadastral", "full"):
            self.assertTrue(app.quiet_api_enabled({"quiet_api_mode": True, "parser_mode": mode}))
        for mode in ("snt", "cad_queue"):
            self.assertFalse(app.quiet_api_enabled({"quiet_api_mode": True, "parser_mode": mode}))
        self.assertTrue(app.quiet_api_enabled({"quiet_api_mode": True, "include_unnumbered_house_objects": True}))
        self.assertFalse(app.quiet_api_enabled({"parser_mode": "cadastral", "quiet_api_mode": True, "include_unnumbered_house_objects": True}))
        self.assertTrue(app.quiet_api_enabled({"quiet_api_mode": True, "oss_export_format": "roskvartal"}))
        self.assertTrue(app.quiet_api_enabled({"quiet_api_mode": True, "oss_export_format": "roskvartal", "include_unnumbered_house_objects": True}))
        self.assertFalse(app.quiet_api_enabled({"quiet_api_mode": True, "oss_export_format": "unsupported"}))

    def test_separate_progress(self):
        w = worker_shell()
        quiet = w.build_progress_path(Path("synthetic"), QUERY, 1, 10)
        w.cfg["quiet_api_mode"] = False
        self.assertNotEqual(quiet, w.build_progress_path(Path("synthetic"), QUERY, 1, 10))
        self.assertIn("quiet", quiet.name)
        w.cfg.update(quiet_api_mode=True, oss_export_format="roskvartal")
        ros_quiet = w.build_progress_path(Path("synthetic"), QUERY, 1, 10)
        self.assertNotEqual(quiet, ros_quiet)
        self.assertIn("roskvartal", ros_quiet.name)

    def test_search_valid_empty_and_malformed(self):
        self.assertEqual(app.quiet_api_search_rows([]), [])
        self.assertEqual(app.quiet_api_search_rows([search_item()])[0]["cad"], C1)
        for payload in ({}, {"error": "limit"}, [None], [dict(search_item(), actual="true")],
                        [search_item(), search_item(actual=False)]):
            with self.subTest(payload=type(payload)), self.assertRaises(app.QuietApiError):
                app.quiet_api_search_rows(payload)

    def test_unequal_fractions_and_utc_date(self):
        info = parse(card(rights=[right("1/4"), right("3/4", R2)]))
        self.assertEqual(info.status, "Актуально")
        self.assertEqual(info.area, "45.5")
        self.assertEqual(info.purpose, "Жилое")
        self.assertEqual([app.share_for_right(r, info.rights) for r in info.rights], [("", "1/4"), ("", "3/4")])
        self.assertEqual([r.reg_date for r in info.rights], ["01.01.2020"] * 2)
        self.assertEqual(app.quiet_share_warning(info.rights), "")

    def test_missing_and_invalid_fractions_are_not_invented(self):
        for part in (None, "", "0/2", "2/0", "7/3", "bad", 0.5):
            r = app.quiet_api_right(right(part))
            self.assertEqual(app.share_for_right(r, [r]), ("", "."))
            self.assertTrue(app.quiet_share_warning([r]))
        info = parse(card(rights=[right("1/4"), right("1/4", R2)]))
        self.assertIn("не равна 1/1", app.quiet_share_warning(info.rights))

    def test_joint_and_individual(self):
        joint = app.quiet_api_right(right(None, kind="Общая совместная собственность"))
        own = app.quiet_api_right(right(None, kind="Собственность"))
        self.assertEqual(app.share_for_right(joint, [joint]), ("да", "1/1"))
        self.assertEqual(app.share_for_right(own, [own]), ("", "1/1"))
        self.assertEqual(app.quiet_share_warning([joint, joint]), "")
        self.assertTrue(app.quiet_share_warning([joint, own]))

    def test_card_identity_address_and_status_are_mandatory(self):
        for payload in (card(cad=C2), card(address=ADDR.replace("кв. 8", "кв. 9")),
                        card(status="2"), {"elements": [], "count": 0},
                        {"elements": card()["elements"], "count": 2},
                        {"elements": [dict(card()["elements"][0], rights=None)], "count": 1}):
            with self.subTest(payload=payload.get("count")), self.assertRaises(app.QuietApiError):
                parse(payload)
        self.assertEqual(parse(card(status="2"), actual=False).status, "Погашено")

    def test_no_deduplication_by_registration_number(self):
        info = parse(card(rights=[right("1/4"), right("3/4")]))
        self.assertEqual(len(info.rights), 2)
        self.assertEqual([r.api_share for r in info.rights], ["1/4", "3/4"])


class TestQuietTransport(unittest.TestCase):
    def test_transport_returns_only_expected_json_and_uses_fixed_origin(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 200, "payload": []}))
        self.assertEqual(w.quiet_request(app.QUIET_SEARCH_PATH, {"term": QUERY, "objType": "all"}), [])
        script, args = w.page.evaluate.call_args.args
        self.assertEqual(args["origin"], app.QUIET_ORIGIN)
        self.assertIn('credentials: "same-origin"', script)
        self.assertIn('redirect: "error"', script)
        self.assertEqual(w.page.evaluate.call_count, 1)

    def test_blocks_and_non_json_never_retry_or_fall_back(self):
        for response in ({"status": 403},
                         {"status": 200, "invalid": True}, {"status": 0}, None):
            w = worker_shell()
            w.page = SimpleNamespace(evaluate=Mock(return_value=response))
            with self.subTest(response=response), self.assertRaises(app.QuietApiError):
                w.quiet_request(app.QUIET_SEARCH_PATH, {"term": QUERY, "objType": "all"})
            self.assertEqual(w.page.evaluate.call_count, 1)
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock())
        w.detect_captcha = lambda: True
        with self.assertRaises(app.StopRequested):
            w.quiet_request(app.QUIET_SEARCH_PATH, {})
        w.page.evaluate.assert_not_called()

    def test_stop_checked_before_request(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock())
        w.wait_control = lambda: False
        with self.assertRaises(app.StopRequested):
            w.quiet_request(app.QUIET_SEARCH_PATH, {})
        w.page.evaluate.assert_not_called()

    def test_worker_reuses_selection_without_clicks(self):
        w = worker_shell()
        w.excel = SimpleNamespace(append_search_result=Mock(), append_rejected=Mock(),
                                  append_disputed=Mock(), append_error=Mock())
        w.open_service_page = Mock(side_effect=AssertionError("UI navigation forbidden in quiet mode"))
        w.click_find = Mock(side_effect=AssertionError("UI click forbidden in quiet mode"))
        w.open_candidate_and_parse = Mock(side_effect=AssertionError("UI card forbidden in quiet mode"))
        w.write_object_rows = Mock()
        payloads = {C1: card(C1, [right("1/4"), right("3/4", R2)]), C2: card(C2, [])}
        calls = []
        def request(path, params):
            calls.append(path)
            if path == app.QUIET_SEARCH_PATH:
                return [search_item(C1), search_item(C2), search_item(C1)]
            return payloads[params["cadNumbers"][0]]
        w.quiet_request = request
        w.process_flat("8", QUERY)
        self.assertEqual(calls, [app.QUIET_SEARCH_PATH, app.QUIET_CARD_PATH, app.QUIET_CARD_PATH])
        self.assertEqual(w.write_object_rows.call_args.args[0].cadastral_number, C1)
        w.open_candidate_and_parse.assert_not_called()

    def test_worker_does_not_turn_malformed_card_into_not_found(self):
        w = worker_shell()
        w.excel = SimpleNamespace(append_search_result=Mock(), append_rejected=Mock(),
                                  append_disputed=Mock(), append_error=Mock())
        w.write_object_rows = Mock()
        w.quiet_request = Mock(side_effect=[[search_item()], {"count": 0, "elements": []}])
        with self.assertRaises(app.QuietApiError):
            w.process_flat("8", QUERY)
        self.assertEqual(w.quiet_request.call_count, 2)
        w.write_object_rows.assert_not_called()
        w.excel.append_error.assert_not_called()

    def test_cadastral_only_does_not_open_cards(self):
        w = worker_shell()
        w.cfg["parser_mode"] = "cadastral"
        w.excel = SimpleNamespace(append_search_result=Mock(), append_rejected=Mock(),
                                  append_cadastral_only=Mock(), append_error=Mock())
        w.quiet_request = Mock(return_value=[search_item()])
        w.process_flat("8", QUERY)
        self.assertEqual(w.quiet_request.call_count, 1)
        self.assertEqual(w.excel.append_cadastral_only.call_count, 1)


class TestQuietRoskvartal(unittest.TestCase):
    def make_output(self, folder, rights):
        w = worker_shell()
        w.cfg["oss_export_format"] = "roskvartal"
        path = folder / "result_synthetic.xlsx"
        w.excel = app.ExcelOutput(ROOT / "template_roskvartal.xlsx", path, w.log, export_format="roskvartal")
        w.write_object_rows(parse(card(rights=rights)))
        w.excel.save()
        return path, w

    def test_export_fractions_and_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, w = self.make_output(Path(tmp), [right("1/4"), right("3/4", R2)])
            wb = load_workbook(path)
            self.assertEqual(wb.sheetnames, ["Roskvartal"])
            ws = wb.active
            self.assertEqual([c.value for c in ws[1]], app.ROSKVARTAL_HEADERS)
            self.assertEqual([ws["F2"].value, ws["F3"].value], ["1/4", "3/4"])
            self.assertTrue(ws["F2"].comment.text.startswith(app.API_SHARE_MARKER))
            log = load_workbook(w.excel.log_path)
            self.assertEqual(wb.properties.identifier, log.properties.identifier)
            self.assertEqual(log["Данные"]["C2"].value, C1)
            self.assertTrue(log["Данные"]["E2"].comment.text.startswith(app.API_SHARE_MARKER))
            log.close(); wb.close()
            w.excel = app.ExcelOutput(ROOT / "template_roskvartal.xlsx", path, w.log, append_existing=True, export_format="roskvartal")
            self.assertEqual(w.excel.ws.max_row, 3)
            self.assertEqual(w.excel.ws["E2"].value, "1/4")
            self.assertTrue(w.excel.ws["E2"].comment.text.startswith(app.API_SHARE_MARKER))
            w.excel.save()
            wb = load_workbook(path)
            self.assertEqual(wb.active.max_row, 3)
            wb.close()

    def test_technical_unknown_and_calculated_export(self):
        for rights, share, marker in [([], "1", app.API_TECHNICAL_SHARE_MARKER), ([right(None)], None, app.API_UNKNOWN_SHARE_MARKER), ([right("1/4"), right(None, R2)], "3/4", app.API_CALCULATED_SHARE_MARKER)]:
            with self.subTest(share=share), tempfile.TemporaryDirectory() as tmp:
                path, _ = self.make_output(Path(tmp), rights)
                wb = load_workbook(path)
                ws = wb.active
                cell = ws.cell(ws.max_row, 6)
                self.assertEqual(cell.value, share)
                self.assertTrue(cell.comment.text.startswith(marker))
                self.assertTrue(cell.fill.fgColor.rgb.endswith("FFF2CC"))
                if not rights:
                    self.assertIsNone(ws["G2"].value)
                    self.assertEqual(ws["H2"].value, ".")
                wb.close()

    def test_reconcile_joint_and_protected_shares(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path, w = self.make_output(folder, [right("1/4"), right("3/4", R2)])
            old = folder / "synthetic_old.xlsx"
            wb = Workbook()
            wb.active.append(["Номер помещения", "ФИО", "Сведения о праве", "Доля"])
            wb.active.append(["8", "Примеров Тест Тестович", "Собственность № " + R1, "1/2"])
            wb.active.append(["8", "Образцова Тест Тестовна", "Собственность № " + R2, "1/2"])
            wb.save(old); wb.close()
            output = folder / "matched_synthetic.xlsx"
            stats = app.reconcile_registries(path, old, output, export_format="roskvartal")
            self.assertEqual(stats["matched_fio"], 2)
            wb = load_workbook(output)
            self.assertEqual([wb.active["F2"].value, wb.active["F3"].value], ["1/4", "3/4"])
            self.assertTrue(wb.active["F2"].comment.text.startswith(app.API_SHARE_MARKER))
            self.assertNotEqual(wb.active["D2"].value, ".")
            wb.close()
            # Joint ownership remains a single import row, with the original rows in the log.
            w.excel = app.ExcelOutput(ROOT / "template_roskvartal.xlsx", path, w.log, export_format="roskvartal")
            w.write_object_rows(parse(card(rights=[right(None, kind="Общая совместная собственность"), right(None, kind="Общая совместная собственность")])))
            w.excel.ws["I2"] = "Примеров"; w.excel.ws["I3"] = "Образцова"
            w.excel.save()
            wb = load_workbook(path)
            self.assertEqual(wb.active.max_row, 2)
            self.assertEqual(wb.active["D2"].value, "Примеров, Образцова")
            self.assertEqual(wb.active["F2"].value, "1")
            self.assertTrue(wb.active["F2"].comment.text.startswith(app.API_TYPE_SHARE_MARKER))
            wb.close()

    def test_standalone_validation_retains_technical_warning_and_joint_sum(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path, w = self.make_output(folder, [])
            checked = folder / "checked_synthetic.xlsx"
            app.validate_existing_registry_excel(path, checked)
            wb = load_workbook(checked)
            self.assertTrue(any(app.TECHNICAL_SHARE_WARNING in str(c.value) for row in wb["Проверка"] for c in row))
            wb.close()
            path, w = self.make_output(folder, [right(None, kind="Общая совместная собственность"), right(None, kind="Общая совместная собственность")])
            app.validate_existing_registry_excel(path, checked)
            wb = load_workbook(checked)
            self.assertFalse(any("Сумма долей по помещению" in str(c.value) for row in wb["Проверка"] for c in row))
            wb.close()

    def test_empty_result_and_missing_or_changed_companion(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path = folder / "result_synthetic.xlsx"
            w = worker_shell()
            w.excel = app.ExcelOutput(ROOT / "template_roskvartal.xlsx", path, w.log, export_format="roskvartal")
            w.excel.save()
            wb = load_workbook(path)
            self.assertEqual(wb.sheetnames, ["Roskvartal"])
            self.assertTrue(app.restore_roskvartal_data(wb, path))
            self.assertEqual(wb["Данные"].max_row, 1)
            wb.close()
            path, w = self.make_output(folder, [right("1/1")])
            wb = load_workbook(path)
            wb.active["F2"] = "1/2"
            with self.assertRaises(ValueError):
                app.restore_roskvartal_data(wb, path)
            wb.close()
            w.excel.log_path.unlink()
            wb = load_workbook(path)
            with self.assertRaises(ValueError):
                app.restore_roskvartal_data(wb, path)
            wb.close()


class TestQuietExcel(unittest.TestCase):
    def test_not_found_is_not_an_error(self):
        w = worker_shell()
        w.excel = Mock()
        w.quiet_request = Mock(return_value=[])
        w.process_flat("8", QUERY)
        self.assertEqual(w.metrics["Не найдено"], 1)
        self.assertEqual(w.metrics.get("Ошибок", 0), 0)
        self.assertEqual(w.excel.append_error.call_args.args[2], "Не найдено")

    def test_unconfirmed_share_count_matches_disputed_sheet(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = worker_shell()
            w.excel = app.ExcelOutput(Path(tmp) / "absent.xlsx", Path(tmp) / "result.xlsx", w.log, export_format="burmistr")
            w.write_object_rows(parse(card(rights=[])))
            self.assertEqual(w.metrics["Спорных результатов"], 1)
            self.assertEqual(w.excel.disputed_ws.max_row - 1, 1)
            self.assertEqual(w.excel.ws["E2"].value, "1/1")
            self.assertEqual(w.metrics.get("Ошибок", 0), 0)

    def write(self, folder, rights):
        w = worker_shell()
        path = folder / "synthetic_api.xlsx"
        w.excel = app.ExcelOutput(ROOT / "template_burmistr.xlsx", path, w.log, export_format="burmistr")
        w.write_object_rows(parse(card(rights=rights)))
        w.excel.save()
        return path

    def test_actual_different_shares_survive_reconciliation(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            new_path = self.write(folder, [right("1/4"), right("3/4", R2)])
            wb = load_workbook(new_path)
            ws = wb["Данные"]
            self.assertEqual([ws["E2"].value, ws["E3"].value], ["1/4", "3/4"])
            self.assertEqual(ws["B2"].value, 45.5)
            self.assertTrue(ws["E2"].comment.text.startswith(app.API_SHARE_MARKER))
            wb.close()
            old_path = folder / "synthetic_old.xlsx"
            old_wb = Workbook()
            old_wb.active.append(["Номер помещения", "ФИО", "Сведения о праве", "Доля"])
            old_wb.active.append(["8", "Примеров Тест Тестович", "Собственность № " + R1, "1/2"])
            old_wb.active.append(["8", "Образцова Тест Тестовна", "Собственность № " + R2, "1/2"])
            old_wb.save(old_path)
            out = folder / "synthetic_matched.xlsx"
            stats = app.reconcile_registries(new_path, old_path, out)
            self.assertEqual(stats["matched_by_reg"], 2)
            result = load_workbook(out)
            data = result["Данные"]
            self.assertEqual([data["E2"].value, data["E3"].value], ["1/4", "3/4"])
            self.assertNotEqual(data["I2"].value, ".")
            self.assertTrue(data["E2"].comment.text.startswith(app.API_SHARE_MARKER))
            self.assertTrue(data["E2"].fill.fgColor.rgb.endswith("FFF2CC"))
            result.close()

    def test_single_partial_share_keeps_calculated_placeholder(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [right("1/3")])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertEqual([ws["E2"].value, ws["E3"].value], ["1/3", "2/3"])
            self.assertEqual(ws["G3"].value, ".")
            self.assertTrue(ws["E2"].fill.fgColor.rgb.endswith("FFF2CC"))
            self.assertTrue(ws["E3"].comment.text.startswith(app.API_CALCULATED_SHARE_MARKER))
            self.assertFalse(app.api_verified_share_cell(ws, 3, 5))
            wb.close()

    def test_textual_registered_share_preserves_right_and_calculates_only_residual(self):
        for part in ("в совместной собственности", "в праве общей совместной собственности",
                     "Общая долевая  собственность ", None, ""):
            with self.subTest(part=part), tempfile.TemporaryDirectory() as tmp:
                folder = Path(tmp)
                path = self.write(folder, [right("1/7"), right(part, R2), right("2/7", R1 + "-3")])
                wb = load_workbook(path)
                ws = wb["Данные"]
                self.assertEqual([ws[f"E{i}"].value for i in range(2, 5)], ["1/7", "4/7", "2/7"])
                self.assertEqual(ws["G3"].value, R2)
                self.assertNotEqual(ws["D3"].value, "да")
                self.assertTrue(ws["E3"].comment.text.startswith(app.API_CALCULATED_SHARE_MARKER))
                self.assertIn("Исходное значение part:", ws["E3"].comment.text)
                if part:
                    self.assertIn(part.strip(), ws["E3"].comment.text)
                self.assertFalse(app.api_verified_share_cell(ws, 3, 5))
                self.assertTrue(app.api_verified_share_cell(ws, 2, 5))
                self.assertEqual(ws.max_row, 4)
                wb.close()

    def test_incomplete_registered_set_has_separate_residual_row(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [right("1/6"), right("1/2", R2)])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertEqual([ws[f"E{i}"].value for i in range(2, 5)], ["1/6", "1/2", "1/3"])
            self.assertEqual(ws["G4"].value, ".")
            self.assertIn(ws["H4"].value, (None, ""))
            self.assertTrue(ws["E4"].comment.text.startswith(app.API_CALCULATED_SHARE_MARKER))
            wb.close()

    def test_calculated_share_refuses_ambiguous_or_invalid_input(self):
        for rights in (
            [right("1/5"), right(None, R2), right(None, R1 + "-3")],
            [right("1/1"), right(None, R2)],
            [right("3/4"), right("1/2", R2)],
            [right("1/5"), right("2/0", R2)],
            [right("1/5"), right("unrecognized", R2)],
            [right(None)],
            [right("1/5"), right(None, R2, kind="Общая совместная собственность")],
        ):
            with self.subTest(rights=rights):
                info = parse(card(rights=rights))
                rows, warning = app.quiet_oss_share_rows(info.rights)
                self.assertEqual(len(rows), len(info.rights))
                self.assertEqual([r.api_share for r in rows], [r.api_share for r in info.rights])
                self.assertTrue(warning)
                self.assertFalse(any(r.share_source == "calculated" for r in rows))

    def test_calculated_share_survives_matching_and_remains_unconfirmed(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            new_path = self.write(folder, [right("1/5"), right("в совместной собственности", R2)])
            old = Workbook()
            old.active.append(["Номер помещения", "ФИО", "Сведения о праве", "Доля"])
            old.active.append(["8", "Примеров Тест Тестович", "Собственность № " + R1, "1/2"])
            old_path = folder / "synthetic_old.xlsx"
            old.save(old_path)
            out = folder / "synthetic_matched.xlsx"
            stats = app.reconcile_registries(new_path, old_path, out)
            result = load_workbook(out)
            data = result["Данные"]
            self.assertEqual([data["E2"].value, data["E3"].value], ["1/5", "4/5"])
            self.assertTrue(data["E3"].comment.text.startswith(app.API_CALCULATED_SHARE_MARKER))
            self.assertIn("в совместной собственности", data["E3"].comment.text)
            self.assertFalse(app.api_verified_share_cell(data, 3, 5))
            result.close()
            log_wb = load_workbook(stats["log_output"])
            try:
                self.assertTrue(any("Расчётный остаток" in str(cell.value) for row in log_wb["Проверка"] for cell in row))
            finally:
                log_wb.close()

    def test_no_rights_has_technical_whole_area_share(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            path = self.write(folder, [])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertEqual(ws["E2"].value, "1/1")
            self.assertEqual(ws["B2"].value, 45.5)
            self.assertEqual(ws["G2"].value, ".")
            self.assertFalse(ws["H2"].value)
            self.assertEqual(ws["I2"].value, ".")
            self.assertFalse(ws["D2"].value)
            self.assertTrue(ws["E2"].comment.text.startswith(app.API_TECHNICAL_SHARE_MARKER))
            self.assertFalse(app.api_verified_share_cell(ws, 2, 5))
            self.assertTrue(ws["E2"].fill.fgColor.rgb.endswith("FFF2CC"))
            cols = app.get_new_header_columns(ws, 1)
            self.assertTrue(any(app.TECHNICAL_SHARE_WARNING in row[-1] for row in app.build_reconcile_validation_rows(ws, 1, cols)))
            wb.close()

    def test_registered_right_unknown_fraction_stays_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [right(None)])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertEqual(ws["E2"].value, ".")
            self.assertTrue(ws["E2"].comment.text.startswith(app.API_UNKNOWN_SHARE_MARKER))
            self.assertNotEqual(ws["G2"].value, ".")
            wb.close()

    def test_technical_share_can_be_replaced_by_old_document_share(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertFalse(app.api_verified_share_cell(ws, 2, 5))
            app.record_transferred_api_share(ws["E2"])
            self.assertTrue(ws["E2"].comment.text.startswith(app.API_OLD_SHARE_MARKER))
            wb.close()



class TestQuietAudit(unittest.TestCase):
    def test_invalid_present_area_is_not_silently_exported(self):
        for invalid in (False, 0, -1, "invalid"):
            payload = card(rights=[right("1/1")])
            payload["elements"][0]["area"] = invalid
            with self.subTest(area=invalid), self.assertRaises(app.QuietApiError):
                parse(payload)

    def test_interrupted_unit_raises_stop_instead_of_returning_completed(self):
        w = worker_shell()
        w.excel = Mock()
        w.wait_control = lambda: False
        with self.assertRaises(app.StopRequested):
            w.process_flat("8", QUERY)
        w.excel.append_data.assert_not_called()

    def test_resume_does_not_select_other_candidate_when_one_is_already_done(self):
        w = worker_shell()
        w.cfg["resume_enabled"] = True
        w.processed_cadastrals = {C1}
        w.excel = Mock()
        w.quiet_request = Mock(return_value=[search_item(C1), search_item(C2)])
        w.write_object_rows = Mock()
        w.process_flat("8", QUERY)
        self.assertEqual(w.quiet_request.call_count, 1)
        w.write_object_rows.assert_not_called()
        w.excel.append_disputed.assert_called_once()

    def test_confirmed_type_share_protected_and_origin_copied(self):
        from openpyxl.comments import Comment
        wb = Workbook()
        ws = wb.active
        ws["E2"] = "1/1"
        ws["E2"].comment = Comment(app.API_TYPE_SHARE_MARKER, "Test")
        self.assertTrue(app.api_verified_share_cell(ws, 2, 5))
        app.copy_api_share_origin(ws, 2, 3, 5)
        self.assertTrue(app.api_verified_share_cell(ws, 3, 5))
        self.assertTrue(app.should_skip_old_share_override(ws, 1, {"share": 5}, 2, "8", "1/2", expanded=True))

    def test_old_registry_share_keeps_distinct_origin(self):
        from openpyxl.comments import Comment
        wb = Workbook()
        ws = wb.active
        ws["E2"] = "1/3"
        ws["E2"].comment = Comment(app.API_UNKNOWN_SHARE_MARKER, "Test")
        app.record_transferred_api_share(ws["E2"])
        app.highlight_reconcile_rows(ws, [2], share_col=5, reason="Проверка")
        self.assertTrue(ws["E2"].comment.text.startswith(app.API_OLD_SHARE_MARKER))
        self.assertFalse(app.api_verified_share_cell(ws, 2, 5))

    def test_equal_and_unequal_repeated_rights(self):
        old = [SimpleNamespace(flat_no="8"), SimpleNamespace(flat_no="8")]
        marker = app.API_SHARE_MARKER
        self.assertTrue(app.quiet_group_needs_review([(marker,"1/4",False),(marker,"3/4",False)], old, "8"))
        self.assertTrue(app.quiet_group_needs_review([(marker,"1/2",False),(marker,"1/2",False)], old[:1], "8"))
        self.assertFalse(app.quiet_group_needs_review([(marker,"1/2",False),(marker,"1/2",False)], old, "8"))
        self.assertFalse(app.quiet_group_needs_review([("","1/4",False),("","3/4",False)], old, "8"))

    def test_unknown_share_not_mistaken_for_bad_arithmetic(self):
        from openpyxl.comments import Comment
        wb = Workbook()
        ws = wb.active
        ws.append(["Номер помещения", "Доля"])
        ws.append(["8", "1/3"])
        ws.append(["8", "."])
        ws["B2"].comment = Comment(app.API_SHARE_MARKER, "Test")
        ws["B3"].comment = Comment(app.API_UNKNOWN_SHARE_MARKER, "Test")
        rows = app.build_reconcile_validation_rows(ws, 1, {"flat":1,"share":2})
        self.assertTrue(any(row[1] == "Предупреждение" and "Не все доли" in row[-1] for row in rows), rows)
        self.assertFalse(any(row[1] == "Ошибка" for row in rows), rows)

    def test_repeated_unequal_right_does_not_assign_names_by_position(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            w = worker_shell()
            new_path = folder / "synthetic_api.xlsx"
            w.excel = app.ExcelOutput(ROOT / "template_burmistr.xlsx", new_path, w.log, export_format="burmistr")
            w.write_object_rows(parse(card(rights=[right("1/4"), right("3/4")])))
            w.excel.save()
            old_path = folder / "synthetic_old.xlsx"
            old_wb = Workbook()
            old_wb.active.append(["Номер помещения", "ФИО", "Сведения о праве", "Доля"])
            old_wb.active.append(["8", "Примеров Тест Тестович", "Собственность № " + R1, "3/4"])
            old_wb.active.append(["8", "Образцова Тест Тестовна", "Собственность № " + R1, "1/4"])
            old_wb.save(old_path)
            out = folder / "synthetic_matched.xlsx"
            stats = app.reconcile_registries(new_path, old_path, out)
            self.assertEqual(stats["matched_by_reg"], 0)
            result = load_workbook(out)
            data = result["Данные"]
            self.assertEqual([data["E2"].value, data["E3"].value], ["1/4", "3/4"])
            self.assertEqual([data["I2"].value, data["I3"].value], [".", "."])
            self.assertTrue(data["E2"].comment.text.startswith(app.API_SHARE_MARKER))
            result.close()



class TestQuietInactiveEmptyCard(unittest.TestCase):
    def test_only_inactive_exact_empty_response_can_be_skipped(self):
        empty = {"count": 0, "elements": []}
        self.assertIsNone(parse(empty, actual=False))
        with self.assertRaises(app.QuietApiError):
            parse(empty, actual=True)
        for malformed in ({"count": False, "elements": []}, {"count": 0, "elements": [{}]}, {"count": 1, "elements": []}):
            with self.assertRaises(app.QuietApiError):
                parse(malformed, actual=False)

    def test_inactive_empty_card_does_not_stop_valid_candidate(self):
        w = worker_shell()
        w.excel = Mock()
        w.write_object_rows = Mock()
        old = search_item(C2, ADDR, False)
        new = search_item(C1, "Российская Федерация, " + ADDR)
        calls = []
        def request(path, params):
            if path == app.QUIET_SEARCH_PATH:
                return [old, new]
            cad = params["cadNumbers"][0]
            calls.append(cad)
            return {"count": 0, "elements": []} if cad == C2 else card(C1, [right("1/4"), right("3/4", R2)])
        w.quiet_request = request
        w.process_flat("8", QUERY)
        self.assertEqual(calls, [C2, C1])
        self.assertEqual(w.write_object_rows.call_args.args[0].cadastral_number, C1)
        self.assertEqual(w.metrics["Неактуальных КН без карточки API"], 1)
        w.excel.append_error.assert_not_called()

    def test_only_inactive_empty_card_is_skipped_without_false_ownership(self):
        w = worker_shell()
        w.excel = Mock()
        w.write_object_rows = Mock()
        w.quiet_request = Mock(side_effect=[[search_item(C2, actual=False)], {"count": 0, "elements": []}])
        w.process_flat("8", QUERY)
        w.write_object_rows.assert_not_called()
        self.assertEqual(w.metrics["Неактуальных КН без карточки API"], 1)
        self.assertEqual(w.excel.append_error.call_args.args[2], "Пропущено")
        self.assertEqual(w.metrics["Номеров пропущено (только погашенные объекты)"], 1)
        self.assertEqual(w.metrics.get("Ошибок", 0), 0)
        self.assertEqual(w.metrics.get("Не найдено", 0), 0)




class TestQuietLimitReporting(unittest.TestCase):
    def test_explicit_limit_retries_same_request_after_wait(self):
        for result in ({"status": 429}, {"status": 503, "limited": True}):
            w = worker_shell()
            w.page = SimpleNamespace(evaluate=Mock(side_effect=[result, {"status": 200, "payload": []}]))
            self.assertEqual(w.quiet_request(app.QUIET_CARD_PATH, {"cadNumbers": [C1]}), [])
            self.assertEqual(w.page.evaluate.call_count, 2)
            self.assertEqual(w.page.evaluate.call_args_list[0].args[1], w.page.evaluate.call_args_list[1].args[1])
            waits = [c.args[0] for c in w.controlled_sleep.call_args_list if c.kwargs.get("reason")]
            self.assertEqual(waits, [600])
            self.assertEqual(w.metrics["Лимитов Росреестра"], 1)
            self.assertEqual(w.quiet_stats().automatic_retries, 1)

    def test_retry_after_is_respected_even_above_one_hour(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[
            {"status": 503, "limited": True, "retryAfter": 7200}, {"status": 429, "retryAfter": 300},
            {"status": 200, "payload": []}]))
        w.quiet_request(app.QUIET_CARD_PATH, {})
        self.assertEqual([c.args[0] for c in w.controlled_sleep.call_args_list if c.kwargs.get("reason")], [7200, 300])

    def test_limit_has_no_queue_ending_retry_count(self):
        w = worker_shell()
        w.cfg["rate_limit_retry_count"] = 0  # belongs to ordinary mode
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[{"status": 503, "limited": True}] * 6 + [{"status": 200, "payload": []}]))
        self.assertEqual(w.quiet_request(app.QUIET_CARD_PATH, {}), [])
        self.assertEqual(w.page.evaluate.call_count, 7)
        self.assertEqual(w.metrics["Лимитов Росреестра"], 6)
        self.assertEqual([c.args[0] for c in w.controlled_sleep.call_args_list if c.kwargs.get("reason")], [600] + [120] * 5)

    def test_stop_during_backoff_never_retries(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 429}))
        w.controlled_sleep.return_value = False
        with self.assertRaises(app.StopRequested):
            w.quiet_request(app.QUIET_CARD_PATH, {})
        w.page.evaluate.assert_called_once()

    def test_generic_service_unavailability_recovers_without_counting_limit(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[{"status": 503, "limited": False}, {"status": 200, "payload": []}]))
        self.assertEqual(w.quiet_request(app.QUIET_CARD_PATH, {}), [])
        self.assertNotIn("Лимитов Росреестра", w.metrics)
        self.assertEqual(w.metrics["Временных ошибок API"], 1)
        self.assertIn(30, [c.args[0] for c in w.controlled_sleep.call_args_list])

    def test_transient_retries_remain_bounded(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 503, "limited": False}))
        with self.assertRaises(app.QuietApiError):
            w.quiet_request(app.QUIET_CARD_PATH, {})
        self.assertEqual(w.page.evaluate.call_count, 3)
        self.assertEqual([c.args[0] for c in w.controlled_sleep.call_args_list if c.kwargs.get("reason")], [30, 60])

    def test_auth_failure_during_retry_requires_manual_action(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 429}))
        def sleep(*args, **kwargs):
            w.is_login_page = lambda: True
            return True
        w.controlled_sleep.side_effect = sleep
        with self.assertRaises(app.StopRequested):
            w.quiet_request(app.QUIET_CARD_PATH, {})
        w.page.evaluate.assert_called_once()
        w.wait_manual_continue.assert_called_once()

    def test_401_resumes_only_after_explicit_manual_action(self):
        w = worker_shell()
        w.wait_manual_continue = Mock(return_value=True)
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[{"status": 401}, {"status": 200, "payload": []}]))
        self.assertEqual(w.quiet_request(app.QUIET_SEARCH_PATH, {}), [])
        w.wait_manual_continue.assert_called_once()
        self.assertEqual(w.page.evaluate.call_count, 2)
        self.assertEqual(w.quiet_stats().automatic_retries, 0)

    def test_403_does_not_retry_even_if_limit_field_present(self):
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 403, "limited": True}))
        with self.assertRaises(app.QuietApiError):
            w.quiet_request(app.QUIET_CARD_PATH, {})
        w.page.evaluate.assert_called_once()
        w.wait_manual_continue.assert_not_called()


class TestQuietPacingAndStats(unittest.TestCase):
    def test_presets_and_safe_custom(self):
        for preset, interval in (("Быстро", 2), ("Обычно", 3), ("Медленно", 5)):
            self.assertEqual(app.quiet_api_interval({"pause_preset": preset, "quiet_api_interval_seconds": 8}), interval)
        self.assertEqual(app.quiet_api_interval({"pause_preset": "Пользовательский", "quiet_api_interval_seconds": 4.5}), 4.5)
        for invalid in ("nan", "inf", "bad", None):
            self.assertEqual(app.quiet_api_interval({"pause_preset": "Пользовательский", "quiet_api_interval_seconds": invalid}), 3)
        self.assertEqual(app.quiet_api_interval({"pause_preset": "Пользовательский", "quiet_api_interval_seconds": 0}), 2)
        self.assertEqual(app.quiet_limit_delay({"quiet_limit_initial_seconds": 0}, 1, None), 600)
        self.assertEqual(app.quiet_limit_delay({"quiet_limit_repeat_seconds": 0}, 2, None), 120)
        self.assertEqual(app.quiet_limit_delay({"quiet_limit_repeat_seconds": 240}, 2, 360), 360)

    def test_pacing_starts_after_slow_response_and_credits_existing_pause(self):
        w = worker_shell()
        w.cfg["pause_preset"] = "Обычно"
        clock = [100.0]
        def monotonic():
            return clock[0]
        def evaluate(*args):
            clock[0] += 4.0
            return {"status": 200, "payload": []}
        def sleep(seconds, **kwargs):
            clock[0] += seconds
            return True
        w.page = SimpleNamespace(evaluate=Mock(side_effect=evaluate))
        w.controlled_sleep.side_effect = sleep
        with patch.object(app.time, "monotonic", side_effect=monotonic):
            w.quiet_request(app.QUIET_SEARCH_PATH, {})
            self.assertEqual(w._quiet_last_response, 104)
            clock[0] += 1
            w.quiet_request(app.QUIET_CARD_PATH, {})
            self.assertEqual(w._quiet_last_response, 111)
            self.assertEqual([c.args[0] for c in w.controlled_sleep.call_args_list], [2])
            clock[0] += 5
            w.quiet_request(app.QUIET_SEARCH_PATH, {})
            self.assertEqual(w.controlled_sleep.call_count, 1)
            stats = w.quiet_stats()
            self.assertEqual(stats.calls, {"GET": 2, "POST": 1})
            self.assertEqual(stats.duration, {"GET": 8.0, "POST": 4.0})
            self.assertEqual(stats.waits["pace"], 2)

    def test_summary_separates_waits_and_counts(self):
        with patch.object(app.time, "monotonic", return_value=100):
            stats = app.QuietApiStats()
        stats.queue_started = 110
        stats.queue_finished = 810
        stats.record_request(app.QUIET_SEARCH_PATH, 1, ok=True, auto_retry=False)
        stats.record_request(app.QUIET_CARD_PATH, 2, ok=False, auto_retry=False)
        stats.record_request(app.QUIET_CARD_PATH, 4, ok=True, auto_retry=True)
        stats.waits.update(pace=3, unit=5, limit=600, transient=30, manual=20)
        result = stats.summary(1, now=820)
        self.assertEqual(result["Попыток API всего"], 3)
        self.assertEqual(result["Успешных ответов API"], 2)
        self.assertEqual(result["Автоматических повторных запросов API"], 1)
        self.assertEqual(result["Средняя длительность вызова POST, сек"], 3)
        self.assertEqual(result["Программные паузы скорости всего, сек"], 8)
        self.assertEqual(result["Время очереди без учтённых ожиданий, сек"], 42)
        self.assertEqual(result["Длительность запуска всего, сек"], 720)
        self.assertEqual(result["Среднее время на завершённый номер (с ожиданиями), сек"], 700)



class TestQuietRequestRecoveryIntegration(unittest.TestCase):
    def make_worker(self):
        w = worker_shell()
        w.excel = SimpleNamespace(append_search_result=Mock(), append_rejected=Mock(),
                                  append_disputed=Mock(), append_error=Mock())
        w.write_object_rows = Mock()
        return w

    def test_limit_on_second_card_does_not_repeat_search_or_first_card(self):
        w = self.make_worker()
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[
            {"status": 200, "payload": [search_item(C1), search_item(C2)]},
            {"status": 200, "payload": card(C1, [right("1/4"), right("3/4", R2)])},
            {"status": 503, "limited": True},
            {"status": 200, "payload": card(C2, [])},
        ]))
        w.process_flat("8", QUERY)
        calls = [call.args[1] for call in w.page.evaluate.call_args_list]
        self.assertEqual([call["path"] for call in calls],
                         [app.QUIET_SEARCH_PATH, app.QUIET_CARD_PATH, app.QUIET_CARD_PATH, app.QUIET_CARD_PATH])
        self.assertEqual([call["params"]["cadNumbers"] for call in calls[1:]], [[C1], [C2], [C2]])
        w.write_object_rows.assert_called_once()
        self.assertEqual(w.write_object_rows.call_args.args[0].cadastral_number, C1)
        w.excel.append_error.assert_not_called()
        self.assertEqual(w.quiet_stats().automatic_retries, 1)
        self.assertEqual(w.metrics["Лимитов Росреестра"], 1)

    def test_stop_after_first_card_leaves_current_unit_unwritten(self):
        w = self.make_worker()
        w.page = SimpleNamespace(evaluate=Mock(side_effect=[
            {"status": 200, "payload": [search_item(C1), search_item(C2)]},
            {"status": 200, "payload": card(C1, [right("1/4"), right("3/4", R2)])},
            {"status": 503, "limited": True},
        ]))
        w.controlled_sleep.side_effect = lambda seconds, **kwargs: not bool(kwargs.get("reason"))
        with self.assertRaises(app.StopRequested):
            w.process_flat("8", QUERY)
        self.assertEqual(w.page.evaluate.call_count, 3)
        w.write_object_rows.assert_not_called()

    def test_captcha_waits_for_manual_confirmation_before_network(self):
        w = self.make_worker()
        w.detect_captcha = lambda: True
        def confirm(*args):
            w.page.evaluate.assert_not_called()
            w.detect_captcha = lambda: False
            return True
        w.wait_manual_continue = Mock(side_effect=confirm)
        w.page = SimpleNamespace(evaluate=Mock(return_value={"status": 200, "payload": []}))
        self.assertEqual(w.quiet_request(app.QUIET_SEARCH_PATH, {}), [])
        w.wait_manual_continue.assert_called_once()
        w.page.evaluate.assert_called_once()



class TestOssTransportSelector(unittest.TestCase):
    def test_selection_persists_only_transport_and_legacy_config_loads(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            app.save_config(path, {"quiet_api_mode": False, "start_flat": 7, "custom_field": "synthetic"})
            app.persist_oss_transport(path, True)
            self.assertTrue(app.load_config(path)["quiet_api_mode"])
            self.assertEqual(app.load_config(path)["start_flat"], 7)
            self.assertEqual(app.load_config(path)["custom_field"], "synthetic")
            app.persist_oss_transport(path, False)
            self.assertFalse(app.load_config(path)["quiet_api_mode"])
            self.assertFalse(path.with_name("config.json.transport.tmp").exists())

    def test_selection_can_be_saved_before_first_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            app.persist_oss_transport(path, True)
            self.assertTrue(app.load_config(path)["quiet_api_mode"])
            self.assertEqual(app.load_config(path)["pause_preset"], app.DEFAULT_CONFIG["pause_preset"])

    def test_failed_atomic_save_keeps_previous_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            app.save_config(path, {"quiet_api_mode": False})
            with patch.object(app.os, "replace", side_effect=OSError("synthetic failure")):
                with self.assertRaises(OSError):
                    app.persist_oss_transport(path, True)
            self.assertFalse(app.load_config(path)["quiet_api_mode"])

    def test_switch_does_not_modify_active_worker(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            original = {"quiet_api_mode": False}
            ui = SimpleNamespace(cfg=original, config_path=path,
                                 quiet_api_var=Mock(), _transport_task_running=Mock(return_value=True),
                                 _refresh_oss_transport_ui=Mock(), update_progress_label=Mock(), log=Mock())
            ui.quiet_api_var.get.return_value = False
            app.App._select_oss_transport(ui, True)
            self.assertFalse(path.exists())
            ui.quiet_api_var.set.assert_not_called()
            ui._transport_task_running.return_value = False
            app.App._select_oss_transport(ui, True)
            self.assertTrue(app.load_config(path)["quiet_api_mode"])
            self.assertFalse(original["quiet_api_mode"])
            ui.quiet_api_var.set.assert_called_once_with(True)
            ui.update_progress_label.assert_called_once()

    def test_selected_segment_and_api_controls_update_together(self):
        ui = SimpleNamespace(cfg={"pause_preset": "Обычно"}, vars={},
                             quiet_api_var=Mock(), _transport_buttons={True: Mock(), False: Mock()},
                             _transport_hint_var=Mock(), _transport_hint_label=Mock(), _api_speed_frame=Mock())
        ui.quiet_api_var.get.return_value = True
        ui._api_speed_frame.winfo_manager.return_value = ""
        app.App._refresh_oss_transport_ui(ui)
        self.assertTrue(ui._transport_buttons[True].configure.call_args.kwargs["text"].startswith("✓"))
        self.assertFalse(ui._transport_buttons[False].configure.call_args.kwargs["text"].startswith("✓"))
        self.assertIn("При ограничении запросов возможны паузы", ui._transport_hint_var.set.call_args.args[0])
        ui._api_speed_frame.pack.assert_called_once()
        ui.quiet_api_var.get.return_value = False
        ui._api_speed_frame.winfo_manager.return_value = "pack"
        app.App._refresh_oss_transport_ui(ui)
        ui._api_speed_frame.pack_forget.assert_called_once()
        self.assertTrue(ui._transport_buttons[False].configure.call_args.kwargs["text"].startswith("✓"))

    def test_incompatible_mode_is_explicit_and_not_silently_changed(self):
        ui = SimpleNamespace(cfg={"quiet_api_mode": True}, vars={},
                             quiet_api_var=Mock(), _transport_buttons={True: Mock(), False: Mock()},
                             _transport_hint_var=Mock(), _transport_hint_label=Mock(), parser_mode_var=Mock())
        ui.quiet_api_var.get.return_value = True
        ui.parser_mode_var.get.return_value = "Реестр по списку кадастровых номеров"
        app.App._refresh_oss_transport_ui(ui)
        self.assertIn("недоступен", ui._transport_hint_var.set.call_args.args[0])
        ui.quiet_api_var.set.assert_not_called()
        self.assertTrue(ui.cfg["quiet_api_mode"])

class TestQuietUnnumbered(unittest.TestCase):
    HOUSE = "г. Тестоград, ул. Макетная, д. 42"
    C3 = "00:00:000000:1003"
    C4 = "00:00:000000:1004"

    def search(self, cad, kind="FLAT", actual=True, address=None):
        return dict(search_item(cad, address or self.HOUSE, actual), type=kind)

    def payload(self, cad, kind="002001003000", address=None):
        result = card(cad, [right("1/1", kind="Собственность")], address=address or self.HOUSE)
        result["elements"][0]["objType"] = kind
        return result

    def worker(self, root, append=False):
        w = worker_shell()
        w.cfg.update(address_prefix=self.HOUSE + ", кв", include_unnumbered_house_objects=True, resume_enabled=True)
        w.done_units = set()
        w.progress_state = {}
        w.progress_path = root / "state.json"
        w.excel = app.ExcelOutput(root / "absent.xlsx", root / "result.xlsx", Mock(), append_existing=append, export_format="burmistr", quiet_unnumbered_atomic=True)
        return w

    def test_house_filter_excludes_units_and_other_houses(self):
        for addr in [self.HOUSE, "г. Тестоград, ул. Макетная, 42"]:
            for strict in (False, True):
                self.assertTrue(app.quiet_unnumbered_address_matches(self.HOUSE, addr, strict_street=strict, strict_house=True))
        for addr in [self.HOUSE + ", кв. 8", self.HOUSE + ", пом. 8", self.HOUSE + ", 8",
                     self.HOUSE.replace("42", "420"), self.HOUSE.replace("42", "42/1"),
                     self.HOUSE.replace("Тестоград", "Другоград"), ""]:
            with self.subTest(addr=addr):
                self.assertFalse(app.quiet_unnumbered_address_matches(self.HOUSE, addr, strict_street=False, strict_house=True))

    def test_land_number_marker_and_exact_house_suffix(self):
        plot = self.HOUSE.replace("д. 42", "з/у 42")
        self.assertTrue(app.quiet_unnumbered_address_matches(self.HOUSE, plot, strict_street=True, strict_house=True, land=True))
        self.assertFalse(app.quiet_unnumbered_address_matches(self.HOUSE, plot, strict_street=True, strict_house=True))
        self.assertFalse(app.quiet_unnumbered_address_matches(self.HOUSE, plot.replace("42", "420"), strict_street=False, strict_house=True, land=True))
        self.assertFalse(app.quiet_unnumbered_address_matches(self.HOUSE, self.HOUSE.replace("42", "42-1"), strict_street=False, strict_house=True))
        self.assertTrue(app.quiet_unnumbered_address_matches(self.HOUSE, self.HOUSE.replace("42", "№42"), strict_street=True, strict_house=True))

    def test_one_search_routes_all_types_and_preserves_shares(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            w = self.worker(root)
            land_address = self.HOUSE.replace("д. 42", "з/у 42")
            land = self.payload(C2, "002001001000", address=land_address)
            land["elements"][0]["permittedUseByDoc"] = "Для макета"
            room = self.payload(C1)
            room["elements"][0]["rights"] = [right("1/4"), right("3/4", R2)]
            w.quiet_request = Mock(side_effect=[
                [self.search(C1), self.search(C2, "PARCEL", address=land_address), self.search(self.C3, "OKS"),
                 self.search(self.C4, actual=False), self.search(C1), self.search("00:00:000000:1005", address=self.HOUSE + ", кв 8")],
                room, land, self.payload(self.C3, "002001002000")])
            w.run_quiet_unnumbered_stage()
            self.assertEqual(w.quiet_request.call_count, 4)
            self.assertEqual(w.quiet_request.call_args_list[0].args[0], app.QUIET_SEARCH_PATH)
            self.assertEqual(w.metrics["Карточек без номеров API записано"], 3)
            self.assertEqual(w.metrics["Отклонённых строк поиска"], 1)
            self.assertEqual(w.excel.rejected_ws.max_row - 1, 1)
            self.assertEqual(w.metrics["Зданий/участков"], 2)
            self.assertEqual(w.done_units, {"__UNNUMBERED__"})
            wb = load_workbook(w.excel.output_path)
            self.assertEqual(wb["Данные"].max_row, 3)
            self.assertEqual([wb["Данные"].cell(i, 5).value for i in (2, 3)], ["1/4", "3/4"])
            self.assertEqual(wb["Здания и участки"].max_row, 3)
            self.assertEqual(wb["Здания и участки"].cell(2, 7).value, "Для макета")
            wb.close()

    def test_resume_uses_excel_for_aux_and_room_and_keeps_stage_pending_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            w = self.worker(root)
            search = [self.search(C1), self.search(C2, "PARCEL"), self.search(self.C3)]
            w.quiet_request = Mock(side_effect=[search, self.payload(C1), self.payload(C2, "002001001000"), {"count": 0, "elements": []}])
            with self.assertRaises(app.QuietApiError):
                w.run_quiet_unnumbered_stage()
            self.assertNotIn("__UNNUMBERED__", w.done_units)
            w2 = self.worker(root, append=True)
            w2.quiet_request = Mock(side_effect=[search, self.payload(self.C3)])
            w2.run_quiet_unnumbered_stage()
            self.assertEqual(w2.quiet_request.call_count, 2)
            self.assertEqual(w2.metrics["КН без номеров уже в Excel"], 2)
            self.assertEqual(w2.done_units, {"__UNNUMBERED__"})
            wb = load_workbook(w2.excel.output_path)
            self.assertEqual(wb["Данные"].max_row, 3)
            self.assertEqual(wb["Здания и участки"].max_row, 2)
            wb.close()
            w2.quiet_request.reset_mock()
            w2.run_quiet_unnumbered_stage()
            w2.quiet_request.assert_not_called()

    def test_building_only_result_resumes_without_corrupting_main_sheet(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            w = self.worker(root)
            search = [self.search(C2, "PARCEL"), self.search(C1)]
            w.quiet_request = Mock(side_effect=[search, self.payload(C2, "002001001000"), {"count": 0, "elements": []}])
            with self.assertRaises(app.QuietApiError):
                w.run_quiet_unnumbered_stage()
            wb = load_workbook(w.excel.output_path)
            self.assertIn("Данные", wb.sheetnames)
            self.assertEqual(wb["Данные"].cell(1, 3).value, "Кадастровый номер")
            self.assertEqual(wb["Здания и участки"].max_row, 2)
            wb.close()
            w2 = self.worker(root, append=True)
            w2.quiet_request = Mock(side_effect=[search, self.payload(C1)])
            w2.run_quiet_unnumbered_stage()
            self.assertEqual(w2.quiet_request.call_count, 2)
            wb = load_workbook(w2.excel.output_path)
            self.assertEqual(wb["Данные"].cell(2, 3).value, C1)
            self.assertEqual(wb["Здания и участки"].cell(2, 4).value, C2)
            wb.close()

    def test_card_must_confirm_address_and_type(self):
        candidate = {"cad": C1, "actual": True, "api_type": "FLAT"}
        for payload in [self.payload(C1, address=self.HOUSE + ", кв. 8"),
                        self.payload(C1, "002001002000"), self.payload(C2)]:
            with self.assertRaises(app.QuietApiError):
                app.quiet_api_card(payload, candidate, ".", self.HOUSE, strict_street=False, strict_house=True, house_only=True)



class TestQuietFullExport(unittest.TestCase):
    HOUSE = "г. Тестоград, ул. Макетная, д. 42"

    def workbook(self, root, append=False):
        return app.ExcelOutput(root / "absent.xlsx", root / "full.xlsx", Mock(), append_existing=append, export_format="full")

    def full_card(self):
        p = card(C1, [right("1/4"), right("3/4", R2),
                      right(None, "00-00/001/2020-003", "Хозяйственное ведение", "02")])
        p["elements"][0].update(
            cadQuarter="00:00:000000", regDate=1577836800000, infoUpdateDate=1577836800000,
            cadCost="12345.67", cadCostDeterminationDate=1577836800000,
            cadCostRegistrationDate=1577836800000, levelFloor="3",
            oldNumbers=[{"numType": "Инвентарный номер", "numValue": "001"},
                        {"numType": "Инвентарный номер", "numValue": "002"}],
            encumbrances=[{"type": "022007000000", "typeDesc": "Ипотека", "encumbranceNumber": R1, "startDate": 1577836800000},
                          {"type": "022098000000", "typeDesc": "", "encumbranceNumber": R2, "startDate": 1577836800000}],
            mainCharacters=[{"code": "05", "description": "Площадь", "value": 45.5, "unitCode": "055", "unitDescription": "кв.м"}],
            roomAdditionalValue="=1+1", undergroundFloor=0, databaseName="synthetic", token="not-exported")
        return p

    def parse(self, p, cad=C1, kind="FLAT", flat="8", address=QUERY, house_only=False):
        return app.quiet_api_card(p, {"cad": cad, "actual": True, "api_type": kind}, flat, address,
                                  strict_street=True, strict_house=True, house_only=house_only, full=True)

    def test_api_all_fields_all_rights_and_details_in_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = self.workbook(root)
            info = self.parse(self.full_card())
            self.assertEqual(len(info.rights), 3)
            self.assertEqual(out.append_full_object_info(info, QUERY), 3)
            self.assertEqual(out.append_full_object_info(info, QUERY), 0)
            out.append_error("8", QUERY, "Проверка", "Синтетическая запись")
            out.save()
            wb = load_workbook(out.output_path)
            self.assertEqual(set(wb.sheetnames), app.FULL_RESULT_SHEETS)
            ws = wb["Полные сведения"]
            self.assertEqual(ws.max_column, 39)
            self.assertEqual(ws.cell(1, 18).value, "Комментарий")
            self.assertEqual(ws.max_row, 4)
            self.assertEqual(ws.cell(4, 15).value, "Хозяйственное ведение")
            self.assertEqual(ws.cell(4, 14).value, "Государственная федеральная")
            self.assertEqual(ws.cell(2, 23).value, "1/4")
            self.assertEqual(ws.cell(3, 23).value, "3/4")
            self.assertIn(ws.cell(4, 23).value, (None, ""))
            self.assertEqual(ws.cell(2, 12).value, "01.01.2020")
            self.assertEqual(ws.cell(2, 29).value, "0")
            self.assertEqual(ws.cell(2, 33).value, "001; 002")
            self.assertEqual(ws.cell(2, 39).value, 2)
            self.assertEqual(wb["Обременения"].max_row, 3)
            self.assertEqual(wb["Обременения"].cell(3, 4).value, "Код: 022098000000")
            self.assertEqual(wb["Ранее присвоенные номера"].max_row, 3)
            self.assertEqual(wb["Характеристики объектов"].max_row, 2)
            detail = {r[11].value: r for r in wb["Все сведения карточки"].iter_rows(min_row=2)}
            self.assertIn("rights[3].rightTypeDesc", detail)
            self.assertIn("oldNumbers[2].numValue", detail)
            self.assertNotIn("databaseName", detail)
            self.assertNotIn("token", detail)
            self.assertEqual(detail["roomAdditionalValue"][9].data_type, "s")
            self.assertEqual(detail["roomAdditionalValue"][9].value, "=1+1")
            wb.close()
            lw = load_workbook(out.log_path)
            self.assertIn("Ошибки", lw.sheetnames)
            self.assertFalse(app.FULL_RESULT_SHEETS & set(lw.sheetnames))
            lw.close()

    def test_house_objects_and_parking(self):
        land_address = self.HOUSE.replace("д. 42", "з/у 42")
        p = card(C1, [], address=land_address)
        p["elements"][0].update(objType="002001001000", purpose=None,
                                landCategory="003002000000", permittedUse=["141001020000"],
                                permittedUseByDoc="Для макета", mainCharacters=[])
        land = self.parse(p, kind="PARCEL", flat=".", address=self.HOUSE, house_only=True)
        self.assertEqual(land.object_type, "Земельный участок")
        self.assertEqual(land.purpose, "Для макета")
        fields, _, _, _ = app.full_api_export_fields(land.full_api_data)
        self.assertEqual(fields[6], "Земли населенных пунктов")
        self.assertEqual(fields[8], "141001020000")
        p = card(C2, [], address=self.HOUSE + ", машино-место 8")
        p["elements"][0].update(objType="002001009000", purpose=None)
        parking = self.parse(p, cad=C2, address=self.HOUSE + ", машино-место 8")
        self.assertEqual(parking.object_type, "Машино-место")
        with self.assertRaises(app.QuietApiError):
            self.parse(p, cad=C2, address=self.HOUSE + ", кв 8")
        self.assertTrue(app.full_numbered_address_matches(self.HOUSE + ", кладовая 8",
                         self.HOUSE + ", кладовка 8", "8", strict_street=True, strict_house=True))

    def test_invalid_full_data_and_missing_rights(self):
        p = self.full_card()
        p["elements"][0]["encumbrances"] = "invalid"
        with self.assertRaises(app.QuietApiError):
            self.parse(p)
        with tempfile.TemporaryDirectory() as tmp:
            out = self.workbook(Path(tmp))
            info = self.parse(card())
            self.assertEqual(out.append_full_object_info(info, QUERY), 1)
            self.assertIn(out.full_wide_ws.cell(2, 23).value, ("", None))
            self.assertEqual(out.full_wide_ws.cell(2, 16).value, ".")

    def test_visual_expands_fields_and_nonownership_rights(self):
        raw = (
            "Общая информация\nВид объекта недвижимости\nПомещение\nСтатус объекта\nАктуально\n"
            f"Кадастровый номер\n{C1}\nДата присвоения кадастрового номера\n01.01.2020\n"
            f"Характеристики объекта\nАдрес (местоположение)\n{ADDR}\nПлощадь, кв.м\n45.5\n"
            "Назначение\nЖилое\nЭтаж\n3\nРанее присвоенные номера\nИнвентарный номер\n001\n"
            "Сведения о правах и ограничениях (обременениях)\nВид, номер и дата государственной регистрации права\n"
            f"Собственность\n№ {R1}\nот 01.01.2020\nХозяйственное ведение\n№ {R2}\nот 01.01.2020\n"
            f"Ограничение прав и обременение объекта недвижимости\nИпотека\n№ {R1}\nот 01.01.2020\n")
        with tempfile.TemporaryDirectory() as tmp:
            out = self.workbook(Path(tmp))
            info = app.parse_card_text(raw, "8")
            self.assertEqual(out.append_full_object_info(info, QUERY), 2)
            self.assertEqual(out.full_wide_ws.cell(3, 15).value, "Хозяйственное ведение")
            self.assertEqual(out.full_wide_ws.cell(2, 20).value, "01.01.2020")
            self.assertIn(out.full_wide_ws.cell(2, 23).value, ("", None))
            self.assertEqual(out.full_detail_sheets["Обременения"].max_row, 2)
            self.assertEqual(out.full_detail_sheets["Ранее присвоенные номера"].cell(2, 5).value, "001")

    def test_resume_legacy_and_transaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wb = Workbook()
            ws = wb.active
            ws.title = "Полные сведения"
            ws.append(app.FULL_WIDE_HEADERS[:18])
            ws.append(["", "", "8", C1] + [""] * 14)
            wb.save(root / "full.xlsx")
            out = self.workbook(root, append=True)
            self.assertEqual(out.full_wide_ws.max_column, 39)
            self.assertEqual(out.full_wide_ws.cell(2, 4).value, C1)
            self.assertEqual(out.append_full_object_info(self.parse(self.full_card()), QUERY), 0)
            info = self.parse(card(C2), cad=C2)
            baseline = {ws.title: ws.max_row for ws in [out.full_wide_ws, out.full_info_ws, *out.full_detail_sheets.values()]}
            original = out._append_full_row
            def fail(ws, row):
                original(ws, row)
                if ws is out.full_info_ws:
                    raise RuntimeError("synthetic write failure")
            with patch.object(out, "_append_full_row", side_effect=fail):
                with self.assertRaises(RuntimeError):
                    out.append_full_object_info(info, QUERY)
            for name, count in baseline.items():
                self.assertEqual(out.wb[name].max_row, count)
            self.assertNotIn(C2, out.full_saved_cadastrals)
            self.assertEqual(out.append_full_object_info(info, QUERY), 1)
            out.save()
            resumed = self.workbook(root, append=True)
            self.assertEqual(resumed.full_saved_cadastrals, {C1, C2})

    def test_full_worker_numbered_and_unnumbered(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            w = worker_shell()
            w.cfg.update(parser_mode="full", address_prefix=self.HOUSE + ", кв",
                         include_unnumbered_house_objects=True, resume_enabled=True)
            w.excel = self.workbook(root)
            w.done_units = set()
            w.progress_state = {}
            w.progress_path = root / "state.json"
            w.quiet_request = Mock(side_effect=[[search_item()], self.full_card()])
            w.process_flat("8", QUERY)
            self.assertEqual(w.metrics["Полных карточек"], 1)
            w.excel.save()
            land_address = self.HOUSE.replace("д. 42", "з/у 42")
            p = card(C2, [], address=land_address)
            p["elements"][0].update(objType="002001001000", purpose=None, landCategory="003002000000")
            w.quiet_request = Mock(side_effect=[[dict(search_item(C2, land_address), type="PARCEL")], p])
            w.run_quiet_unnumbered_stage()
            self.assertEqual(w.done_units, {"__UNNUMBERED__"})
            self.assertEqual(w.metrics["Полных карточек"], 2)
            self.assertIn(C2, w.excel.full_saved_cadastrals)
            wb = load_workbook(w.excel.output_path)
            self.assertEqual(wb["Полные сведения"].max_row, 5)
            self.assertIn("Обременения", wb.sheetnames)
            wb.close()


class TestQuietSnt(unittest.TestCase):
    CITY = "Тестоград"
    NAME = "Макетное"
    PLOT = "8"
    ADDRESS = "г. Тестоград, СНТ Макетное, участок 8"

    def candidate(self, cad=C1, actual=True, kind="PARCEL"):
        return {"cad": cad, "actual": actual, "api_type": kind}

    def payload(self, cad=C1, status="1", kind="002001001000"):
        return {"count": 1, "elements": [{
            "cadNumber": cad, "status": status, "objType": kind,
            "address": {"readableAddress": self.ADDRESS}, "area": "600",
            "landCategory": "003002000000", "permittedUseByDoc": "Для сада",
            "cadCost": "123456.78", "cadCostDeterminationDate": 1577836800000,
            "cadCostRegistrationDate": 1577836800000, "rights": [right("1/1", kind="Собственность")] if status == "1" else [],
            "purpose": "204005000000" if kind != "002001001000" else None,
            "floor": "2", "oksWallMaterial": "Дерево", "oksYearBuild": "2000",
        }]}

    def parse(self, payload, candidate):
        return app.quiet_snt_card(payload, candidate, self.PLOT, city=self.CITY, name=self.NAME, quarters=[])

    def test_independent_modes_and_pacing(self):
        self.assertFalse(app.quiet_api_enabled({"parser_mode": "snt", "quiet_api_mode": True}))
        self.assertTrue(app.quiet_api_enabled({"parser_mode": "snt", "snt_quiet_api_mode": True, "include_unnumbered_house_objects": True}))
        self.assertFalse(app.quiet_api_enabled({"parser_mode": "oss", "snt_quiet_api_mode": True}))
        cfg = {"parser_mode": "snt", "pause_preset": "Пользовательский", "snt_quiet_api_interval_seconds": 7, "quiet_api_interval_seconds": 3, "snt_quiet_limit_initial_seconds": 800}
        self.assertEqual(app.quiet_api_interval(cfg), 7)
        self.assertEqual(app.quiet_limit_delay(cfg, 1, None), 800)

    def test_active_redeemed_and_building(self):
        active = self.parse(self.payload(), self.candidate())
        self.assertEqual(active.status, "Актуально")
        self.assertEqual(active.snt_api_fields["vri"], "Для сада")
        self.assertEqual(active.snt_api_fields["category"], "Земли населенных пунктов")
        self.assertEqual(active.snt_api_fields["cost_date"], "01.01.2020")
        inactive = self.parse(self.payload(status="0"), self.candidate(actual=False))
        self.assertEqual(inactive.status, "Погашено")
        self.assertEqual(inactive.rights, [])
        building = self.parse(self.payload(kind="002001002000"), self.candidate(kind="OKS"))
        self.assertEqual(building.purpose, "Садовый дом")
        self.assertEqual(building.snt_api_fields["floors"], "2")

    def test_empty_inactive_card_never_silently_discarded(self):
        with self.assertRaises(app.QuietApiError):
            self.parse({"count": 0, "elements": []}, self.candidate(actual=False))

    def test_status_address_type_and_cad_validation(self):
        for key, value in [("status", "0"), ("address", {"readableAddress": "г. Тестоград, СНТ Макетное, участок 9"}), ("objType", "002001002000"), ("cadNumber", C2)]:
            data = self.payload()
            data["elements"][0][key] = value
            with self.subTest(key=key), self.assertRaises(app.QuietApiError):
                self.parse(data, self.candidate())

    def test_structured_excel_and_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "synthetic_snt.xlsx"
            x = app.ExcelOutput(ROOT / "template_snt.xlsx", out, Mock(), export_format="snt")
            x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
            x.append_snt_land(self.parse(self.payload(), self.candidate()), self.PLOT)
            x.append_snt_building(self.parse(self.payload(C2, kind="002001002000"), self.candidate(C2, kind="OKS")), self.PLOT)
            x.save()
            self.assertTrue(app.snt_workbook_matches_transport(out, True))
            self.assertFalse(app.snt_workbook_matches_transport(out, False))
            wb = load_workbook(out)
            self.assertEqual(wb["Земельные участки"].cell(2, 8).value, "Для сада")
            self.assertEqual(wb["Здания"].cell(2, 9).value, "2")
            wb.close()

    def test_progress_and_preference_separate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = {"snt_city": self.CITY, "snt_name": self.NAME, "parser_mode": "snt"}
            self.assertNotEqual(app.snt_progress_path(root, cfg, 1, 10), app.snt_progress_path(root, dict(cfg, snt_quiet_api_mode=True), 1, 10))
            path = root / "config.json"
            app.persist_oss_transport(path, True)
            app.persist_oss_transport(path, True, snt=True)
            app.persist_oss_transport(path, False)
            saved = app.load_config(path)
            self.assertTrue(saved["snt_quiet_api_mode"])
            self.assertFalse(saved["quiet_api_mode"])

    def make_worker(self):
        w = worker_shell()
        w.cfg.update(parser_mode="snt", snt_quiet_api_mode=True, snt_city=self.CITY, snt_name=self.NAME, snt_try_address_variants=False)
        w.excel = SimpleNamespace(append_search_result=Mock(), append_rejected=Mock(), append_disputed=Mock(),
                                  append_snt_land=Mock(), append_snt_building=Mock(), append_snt_not_found=Mock(), remove_snt_not_found_rows=Mock())
        return w

    def test_two_statuses_and_building_preserved(self):
        w = self.make_worker()
        c3 = "00:00:000000:1003"
        w.quiet_request = Mock(side_effect=[
            [dict(search_item(C1, self.ADDRESS), type="PARCEL"), dict(search_item(C2, self.ADDRESS, False), type="PARCEL"), dict(search_item(c3, self.ADDRESS), type="OKS")],
            self.payload(), self.payload(C2, status="0"), self.payload(c3, kind="002001002000")])
        w.process_quiet_snt_plot(self.PLOT)
        self.assertEqual(w.excel.append_snt_land.call_count, 2)
        w.excel.append_snt_building.assert_called_once()
        w.excel.append_snt_not_found.assert_not_called()

    def test_second_card_failure_does_not_remove_existing_not_found_or_write_partial(self):
        w = self.make_worker()
        w.cfg["snt_recheck_not_found"] = True
        w.quiet_request = Mock(side_effect=[
            [dict(search_item(C1, self.ADDRESS), type="PARCEL"), dict(search_item(C2, self.ADDRESS, False), type="PARCEL")],
            self.payload(), {"count": 1, "elements": []}])
        with self.assertRaises(app.QuietApiError):
            w.process_quiet_snt_plot(self.PLOT)
        w.excel.append_snt_land.assert_not_called()
        w.excel.remove_snt_not_found_rows.assert_not_called()
        w.excel.append_snt_not_found.assert_not_called()

    def test_filter_quarters_and_disabled_status(self):
        w = self.make_worker()
        w.cfg["snt_include_redeemed"] = False
        w.quiet_request = Mock(side_effect=[[dict(search_item(C2, self.ADDRESS, False), type="PARCEL")]])
        w.process_quiet_snt_plot(self.PLOT)
        self.assertEqual(w.quiet_request.call_count, 1)
        w.excel.append_snt_land.assert_not_called()
        w.excel.append_snt_not_found.assert_called_once()

    def test_disabled_candidates_never_request_cards(self):
        for settings, kind, actual in [
            ({"snt_include_actual": False}, "PARCEL", True),
            ({"snt_include_redeemed": False}, "PARCEL", False),
            ({"snt_write_buildings": False}, "OKS", True),
        ]:
            with self.subTest(settings=settings):
                w = self.make_worker()
                w.cfg.update(settings)
                w.quiet_request = Mock(side_effect=[[dict(search_item(C1, self.ADDRESS, actual), type=kind)]])
                self.assertTrue(w.process_quiet_snt_plot(self.PLOT))
                self.assertEqual(w.quiet_request.call_count, 1)
                w.excel.append_snt_land.assert_not_called()
                w.excel.append_snt_building.assert_not_called()

    def test_inactive_empty_preserves_identity_and_other_cards(self):
        w = self.make_worker()
        w.quiet_request = Mock(side_effect=[
            [dict(search_item(C1, self.ADDRESS, False), type="PARCEL"),
             dict(search_item(C2, self.ADDRESS), type="PARCEL")],
            {"count": 0, "elements": []}, self.payload(C2)])
        self.assertFalse(w.process_quiet_snt_plot(self.PLOT))
        w.excel.append_disputed.assert_called_once()
        self.assertIn(C1, w.excel.append_disputed.call_args.args)
        w.excel.append_snt_land.assert_called_once()
        w.excel.append_snt_not_found.assert_not_called()
        self.assertEqual(w.processed_cadastrals, {C2})

    def test_active_empty_still_stops(self):
        w = self.make_worker()
        w.quiet_request = Mock(side_effect=[
            [dict(search_item(C1, self.ADDRESS), type="PARCEL")],
            {"count": 0, "elements": []}])
        with self.assertRaises(app.QuietApiError):
            w.process_quiet_snt_plot(self.PLOT)
        w.excel.append_snt_land.assert_not_called()
        w.excel.append_snt_not_found.assert_not_called()

    def test_pending_plot_does_not_stop_next_plot_or_checkpoint_pending(self):
        import threading
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            w = self.make_worker()
            w.cfg.update(resume_enabled=True, pause_min_seconds=0, pause_max_seconds=0)
            w.stop_event = threading.Event()
            w.done_units = set()
            w.progress_state = {}
            w.progress_path = root / "state.json"
            w.metrics = {"Обработано участков СНТ за запуск": 0, "Пропущено как уже обработанные": 0, "Ошибок": 0}
            w.excel = app.ExcelOutput(root / "absent.xlsx", root / "synthetic_quiet.xlsx", Mock(), export_format="snt")
            w.excel.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
            address9 = self.ADDRESS.replace("участок 8", "участок 9")
            p2 = self.payload(C2)
            p2["elements"][0]["address"]["readableAddress"] = address9
            w.quiet_request = Mock(side_effect=[
                [dict(search_item(C1, self.ADDRESS, False), type="PARCEL")], {"count": 0, "elements": []},
                [dict(search_item(C2, address9), type="PARCEL")], p2])
            w.process_quiet_snt_queue(["8", "9"], self.CITY, self.NAME)
            self.assertEqual(w.done_units, {"9"})
            self.assertEqual(w.load_progress_state(w.progress_path)["done_units"], ["9"])
            self.assertEqual(w.metrics["Участков с неполными карточками"], 1)
            self.assertTrue(w._quiet_task_interrupted)
            self.assertEqual(w.metrics["Ошибок"], 0)
            self.assertEqual(w.excel.snt_ws.max_row, 2)
            self.assertEqual(w.excel.snt_ws.cell(2, 3).value, C2)

    def test_range_extension_candidates_are_scoped_and_explicit(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "synthetic_quiet.xlsx"
            x = app.ExcelOutput(root / "absent.xlsx", out, Mock(), export_format="snt")
            x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
            x.save()
            cfg = {"parser_mode": "snt", "snt_quiet_api_mode": True, "snt_city": self.CITY,
                   "snt_name": self.NAME, "output_path": str(root / "result.xlsx")}
            old = app.snt_progress_path(root, cfg, 1, 10)
            old.parent.mkdir()
            state = {"start_flat": 1, "end_flat": 10, "address_prefix": f"{self.CITY} {self.NAME}",
                     "output_path": str(out), "done_units": ["8"]}
            old.write_text(json.dumps(state), encoding="utf-8")
            self.assertEqual(app.quiet_snt_extension_candidates(root, cfg, 1, 20), [(old, state)])
            for changed in ({"snt_quiet_api_mode": False}, {"resume_enabled": False},
                            {"snt_append_existing": False}, {"snt_cadastral_quarters": "00:00:000001"},
                            {"snt_name": "Другое"}, {"auto_output_filename": False}):
                self.assertEqual(app.quiet_snt_extension_candidates(root, dict(cfg, **changed), 1, 20), [])
            self.assertEqual(app.quiet_snt_extension_candidates(root, cfg, 2, 20), [])
            target = app.snt_progress_path(root, cfg, 1, 20)
            target.write_text("{}", encoding="utf-8")
            self.assertEqual(app.quiet_snt_extension_candidates(root, cfg, 1, 20), [])
            target.unlink()
            out.unlink()
            self.assertEqual(app.quiet_snt_extension_candidates(root, cfg, 1, 20), [])


    def test_snt_output_default_migration_preserves_custom_paths(self):
        default = "output/snt/result.xlsx"
        self.assertEqual(app.DEFAULT_CONFIG["snt_output_path"], default)
        for old in ("output/result.xlsx", r"output\result.xlsx", "", None):
            cfg = app.sanitize_loaded_config({"snt_output_path": old, "output_path": "output/result.xlsx"})
            self.assertEqual(cfg["snt_output_path"], default)
            self.assertEqual(cfg["output_path"], "output/result.xlsx")
        self.assertEqual(app.sanitize_loaded_config({})["snt_output_path"], default)
        self.assertEqual(app.sanitize_loaded_config({"snt_output_path": "custom/results.xlsx"})["snt_output_path"], "custom/results.xlsx")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            custom = str(root / "output" / "result.xlsx")
            self.assertEqual(app.sanitize_loaded_config({"snt_output_path": custom})["snt_output_path"], custom)

    def test_new_snt_results_and_legacy_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            default = root / app.DEFAULT_CONFIG["snt_output_path"]
            for quiet in (False, True):
                cfg = {"parser_mode": "snt", "snt_quiet_api_mode": quiet,
                       "snt_city": self.CITY, "snt_name": self.NAME}
                new, append = app.select_snt_output_path(default, cfg, {}, "Synthetic", 1, 10)
                self.assertEqual(new.parent, root / "output" / "snt")
                self.assertFalse(append)
                old = root / "output" / ("synthetic_quiet.xlsx" if quiet else "synthetic.xlsx")
                x = app.ExcelOutput(root / "absent.xlsx", old, Mock(), export_format="snt")
                if quiet:
                    x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
                x.save()
                previous = {"output_path": str(old)}
                self.assertEqual(app.select_snt_output_path(default, cfg, previous, "Synthetic", 1, 10), (old, True))
                self.assertEqual(app.select_snt_output_path(old, dict(cfg, snt_recheck_not_found=True), {}, "Synthetic", 1, 10), (old, True))

    def test_snt_range_extension_accepts_legacy_default_folder_only(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            old_result = root / "output" / "synthetic_quiet.xlsx"
            x = app.ExcelOutput(root / "absent.xlsx", old_result, Mock(), export_format="snt")
            x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
            x.save()
            cfg = {"parser_mode": "snt", "snt_quiet_api_mode": True, "snt_city": self.CITY,
                   "snt_name": self.NAME, "output_path": app.DEFAULT_CONFIG["snt_output_path"]}
            checkpoint = app.snt_progress_path(root, cfg, 1, 10)
            checkpoint.parent.mkdir()
            state = {"start_flat": 1, "end_flat": 10, "address_prefix": f"{self.CITY} {self.NAME}",
                     "output_path": str(old_result), "done_units": ["8"]}
            checkpoint.write_text(json.dumps(state), encoding="utf-8")
            self.assertEqual(app.quiet_snt_extension_candidates(root, cfg, 1, 20), [(checkpoint, state)])
            self.assertEqual(app.quiet_snt_extension_candidates(root, dict(cfg, output_path="custom/result.xlsx"), 1, 20), [])

    def test_old_snt_settings_migrate_then_remain_independent(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            app.save_config(path, {"pause_preset": "Медленно", "pause_min_seconds": 6, "pause_max_seconds": 12, "resume_enabled": False})
            cfg = app.load_config(path)
            self.assertEqual(cfg["snt_pause_preset"], "Медленно")
            self.assertFalse(cfg["snt_resume_enabled"])
            cfg.update(pause_preset="Быстро", pause_min_seconds=1, pause_max_seconds=3, resume_enabled=True)
            app.save_config(path, cfg)
            reloaded = app.load_config(path)
            self.assertEqual(reloaded["snt_pause_min_seconds"], 6)
            self.assertFalse(reloaded["snt_resume_enabled"])

    def test_output_routing_never_overwrites_other_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            visual, quiet = root / "synthetic.xlsx", root / "synthetic_quiet.xlsx"
            for path, is_quiet in ((visual, False), (quiet, True)):
                x = app.ExcelOutput(root / "absent.xlsx", path, Mock(), export_format="snt")
                if is_quiet:
                    x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
                x.save()
            cfg = {"parser_mode": "snt", "snt_quiet_api_mode": True, "auto_output_filename": False, "snt_append_existing": True}
            before = visual.read_bytes(), quiet.read_bytes()
            new_path, append = app.select_snt_output_path(visual, cfg, {}, "Synthetic", 1, 10)
            self.assertNotIn(new_path, (visual, quiet))
            self.assertFalse(append)
            self.assertEqual(app.select_snt_output_path(quiet, cfg, {}, "Synthetic", 1, 10), (quiet, True))
            with self.assertRaises(app.QuietApiError):
                app.select_snt_output_path(quiet, dict(cfg, snt_quiet_api_mode=False, snt_append_existing=False), {}, "Synthetic", 1, 10)
            with self.assertRaises(app.QuietApiError):
                app.select_snt_output_path(visual, dict(cfg, snt_recheck_not_found=True), {}, "Synthetic", 1, 10)
            self.assertEqual(app.select_snt_output_path(quiet, dict(cfg, snt_recheck_not_found=True), {"output_path": str(visual)}, "Synthetic", 1, 10), (quiet, True))
            self.assertEqual((visual.read_bytes(), quiet.read_bytes()), before)

    def test_atomic_save_failure_preserves_previous_workbook(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "synthetic.xlsx"
            wb = Workbook()
            wb.active["A1"] = "before"
            app.atomic_save_workbook(wb, out)
            previous = out.read_bytes()
            wb.active["A1"] = "after"
            with patch.object(app.os, "replace", side_effect=OSError("synthetic blocked write")):
                with self.assertRaises(OSError):
                    app.atomic_save_workbook(wb, out)
            self.assertEqual(out.read_bytes(), previous)
            self.assertEqual(list(Path(tmp).glob(".rosreestr-*")), [])

    def test_recheck_does_not_remove_placeholder_when_nothing_found_and_write_disabled(self):
        w = self.make_worker()
        w.cfg.update(snt_recheck_not_found=True, snt_write_not_found=False)
        w.quiet_request = Mock(return_value=[])
        w.process_quiet_snt_plot(self.PLOT)
        w.excel.remove_snt_not_found_rows.assert_not_called()
        w.excel.append_snt_not_found.assert_not_called()

    def test_queue_real_workbook_checkpoint_and_resume_after_second_card_failure(self):
        import threading
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "synthetic_quiet.xlsx"
            w = self.make_worker()
            w.cfg.update(resume_enabled=True, pause_min_seconds=0, pause_max_seconds=0)
            w.stop_event = threading.Event()
            w.done_units = set()
            w.progress_state = {}
            w.progress_path = root / "state.json"
            w.metrics = {"Участков в диапазоне": 2, "Обработано участков СНТ за запуск": 0, "Пропущено как уже обработанные": 0, "Ошибок": 0}
            w.excel = app.ExcelOutput(root / "absent.xlsx", out, Mock(), export_format="snt")
            w.excel.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
            address9 = self.ADDRESS.replace("участок 8", "участок 9")
            c3 = "00:00:000000:1003"
            p2, p3 = self.payload(C2), self.payload(c3, status="0")
            for p in (p2, p3):
                p["elements"][0]["address"]["readableAddress"] = address9
            w.quiet_request = Mock(side_effect=[
                [dict(search_item(C1, self.ADDRESS), type="PARCEL")], self.payload(),
                [dict(search_item(C2, address9), type="PARCEL"), dict(search_item(c3, address9, False), type="PARCEL")],
                p2, {"count": 1, "elements": []}])
            w.process_quiet_snt_queue(["8","9"], self.CITY, self.NAME)
            self.assertTrue(w._quiet_task_interrupted)
            self.assertEqual(w.done_units, {"8"})
            self.assertEqual(w.metrics["Обработано участков СНТ за запуск"], 1)
            self.assertEqual(w.load_progress_state(w.progress_path)["done_units"], ["8"])
            wb = load_workbook(out)
            self.assertEqual(wb["Земельные участки"].max_row, 2)
            wb.close()
            # Simulate fresh launch with same Excel and progress, including a stale ID.
            w2 = self.make_worker()
            w2.cfg.update(w.cfg)
            w2.stop_event = threading.Event()
            w2.progress_path = w.progress_path
            w2.progress_state = w2.load_progress_state(w2.progress_path)
            w2.done_units = set(w2.progress_state["done_units"])
            w2.processed_cadastrals = {C1, C2}
            w2.metrics = {"Участков в диапазоне": 2, "Обработано участков СНТ за запуск": 0, "Пропущено как уже обработанные": 0, "Ошибок": 0}
            w2.excel = app.ExcelOutput(root / "absent.xlsx", out, Mock(), append_existing=True, export_format="snt")
            w2.quiet_request = Mock(side_effect=[
                [dict(search_item(C2, address9), type="PARCEL"), dict(search_item(c3, address9, False), type="PARCEL")], p2, p3])
            w2.process_quiet_snt_queue(["8","9"], self.CITY, self.NAME)
            self.assertFalse(w2._quiet_task_interrupted)
            self.assertEqual(w2.done_units, {"8", "9"})
            self.assertEqual(w2.metrics["Обработано участков СНТ за запуск"], 1)
            self.assertEqual(w2.metrics["Пропущено как уже обработанные"], 1)
            wb = load_workbook(out)
            self.assertEqual(wb["Земельные участки"].max_row, 4)
            self.assertEqual({wb["Земельные участки"].cell(i, 3).value for i in range(2, 5)}, {C1, C2, c3})
            wb.close()

    def test_summary_snt_includes_actual_count_and_api_status(self):
        import threading
        w = self.make_worker()
        w.stop_event = threading.Event()
        w.run_started_at = "synthetic"
        w.metrics.update({"Участков в диапазоне": 100, "Обработано участков СНТ за запуск": 37,
                          "Пропущено как уже обработанные": 1, "Статус очереди API": "Прервана", "Временных ошибок API": 2})
        w.excel.write_summary = Mock()
        w.excel.snt_result_totals = Mock(return_value={})
        w.write_run_summary("Synthetic", 1, 100)
        result = w.excel.write_summary.call_args.args[0]
        self.assertEqual(result["Обработано в текущем запуске"], 37)
        self.assertEqual(result["Осталось в очереди"], 62)
        self.assertEqual(result["Статус очереди"], "Прервана")
        self.assertEqual(result["Временных ошибок API"], 2)

    def test_visual_vri_never_returns_next_field_header(self):
        self.assertEqual(app.snt_permitted_use_from_text("Вид разрешенного использования\nКадастровая стоимость (руб)\n100"), "")
        self.assertEqual(app.snt_permitted_use_from_text("Вид разрешенного\nиспользования\nДля сада\nКадастровая стоимость (руб)"), "Для сада")
        self.assertEqual(app.snt_permitted_use_from_text("Вид разрешённого использования: Для сада"), "Для сада")

    def test_oks_must_not_be_flat(self):
        with self.assertRaises(app.QuietApiError):
            self.parse(self.payload(kind="002001003000"), self.candidate(kind="OKS"))

    def test_empty_and_building_only_workbooks_keep_transport_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for quiet in (False, True):
                out = root / ("synthetic_quiet.xlsx" if quiet else "synthetic.xlsx")
                x = app.ExcelOutput(root / "absent.xlsx", out, Mock(), export_format="snt")
                if quiet:
                    x.wb.properties.identifier = app.SNT_QUIET_WORKBOOK_MARKER
                x.save()
                self.assertTrue(app.snt_workbook_matches_transport(out, quiet))
                wb = load_workbook(out)
                self.assertEqual(wb.sheetnames, ["Земельные участки"])
                self.assertEqual(wb.active.cell(1, 3).value, "Кадастровый номер")
                wb.close()
                x.append_snt_building(self.parse(self.payload(kind="002001002000"), self.candidate(kind="OKS")), self.PLOT)
                x.save()
                self.assertTrue(app.snt_workbook_matches_transport(out, quiet))
                self.assertFalse(app.snt_workbook_matches_transport(out, not quiet))
            legacy = root / "legacy.xlsx"
            wb = Workbook()
            wb.active.title = "Данные"
            wb.active["A1"] = "Нет данных"
            wb.save(legacy)
            self.assertTrue(app.snt_workbook_matches_transport(legacy, False))
            unrelated = root / "other.xlsx"
            wb.active["A1"] = "synthetic data"
            wb.save(unrelated)
            with self.assertRaises(app.QuietApiError):
                app.select_snt_output_path(unrelated, {"parser_mode": "snt", "auto_output_filename": False, "snt_append_existing": False}, {}, "Synthetic", 1, 10)



class TestGarageCooperative(unittest.TestCase):
    CITY = "Тестоград"
    NAME = "Макет"
    ADDR = "Вымышленная область, г.Тестоград, ГСК «Макет», гараж 8"

    def matches(self, address, number="8", name=NAME, cad=C1):
        return app.gsk_candidate_match_reason(address, cad, city=self.CITY, name=name,
                                              plot_no=number, quarters=["00:00:000000"])[0]

    def test_strict_garage_address_forms(self):
        for addr in (
            self.ADDR,
            "г Тестоград ГК Макет гараж №8",
            "г. Тестоград, ул. Макетная, д. 42, гаражно-строительный кооператив Макет, гараж 8",
            "г. Тестоград, ГСК«Макет»бокс №8",
            "г. Тестоград, гаражный кооператив «Макет», №8",
            "г. Тестоград, ГСК Макет, участок 8",
            "г. Тестоград, ГСК Макет, 8",
        ):
            with self.subTest(addr=addr):
                self.assertTrue(self.matches(addr))
        for addr in (
            self.ADDR.replace("гараж 8", "гараж 81"),
            self.ADDR.replace("гараж 8", "гараж 8/1"),
            self.ADDR.replace("гараж 8", "гараж 8А"),
            self.ADDR.replace("ГСК", "СНТ"),
            self.ADDR.replace("«Макет»", "«Макет Восток»"),
            self.ADDR.replace("«Макет»", "«Макетный»"),
            self.ADDR.replace("«Макет»", "«Другой», Макет"),
            self.ADDR.replace("Тестоград,", "Демо-град,"),
            self.ADDR.replace("гараж 8", "гараж 8, бокс 9"),
            "Вымышленная область, г. Тестоград, ГСК «Макет»",
        ):
            with self.subTest(addr=addr):
                self.assertFalse(self.matches(addr))
        self.assertTrue(self.matches(self.ADDR.replace("гараж 8", "гараж 8/1"), "8/1"))
        self.assertFalse(self.matches(self.ADDR, cad="00:00:000001:1001"))

    def test_query_variants_and_settings_are_independent(self):
        before = {"parser_mode": "oss", "snt_name": "Садовое", "snt_quiet_api_mode": False}
        cfg = app.gsk_worker_config(before, {"city": self.CITY, "name": self.NAME, "start": "1", "end": "10"})
        self.assertEqual(before, {"parser_mode": "oss", "snt_name": "Садовое", "snt_quiet_api_mode": False})
        self.assertTrue(app.quiet_api_enabled(cfg))
        self.assertFalse(cfg["snt_try_address_variants"])
        self.assertEqual(app.build_gsk_search_addresses(self.CITY, self.NAME, "8"), ["Тестоград Макет 8"])
        self.assertIn("Тестоград ГСК Макет гараж 8", app.build_gsk_search_addresses(self.CITY, self.NAME, "8", True))
        self.assertNotEqual(app.snt_progress_path(Path("."), cfg, 1, 10),
                            app.snt_progress_path(Path("."), dict(cfg, _gsk_mode=False), 1, 10))

    def test_cards_and_unknown_types_remain_pending(self):
        helper = TestQuietSnt()
        w = helper.make_worker()
        w.cfg.update(_gsk_mode=True, snt_city=self.CITY, snt_name=self.NAME)
        land = helper.payload()
        building = helper.payload(C2, status="0", kind="002001002000")
        land["elements"][0]["address"]["readableAddress"] = self.ADDR
        building["elements"][0]["address"]["readableAddress"] = self.ADDR
        building["elements"][0]["purpose"] = "204001000000"
        c3 = "00:00:000000:1003"
        w.quiet_request = Mock(side_effect=[
            [dict(search_item(C1, self.ADDR), type="PARCEL"),
             dict(search_item(C2, self.ADDR, False), type="OKS"),
             dict(search_item(c3, self.ADDR, False), type="FLAT")],
            land, building])
        self.assertFalse(w.process_quiet_snt_plot("8"))
        self.assertEqual(w.quiet_request.call_count, 3)
        w.excel.append_snt_land.assert_called_once()
        w.excel.append_snt_building.assert_called_once()
        self.assertEqual(w.excel.append_snt_building.call_args.args[0].purpose, "Нежилое")
        w.excel.append_disputed.assert_called_once()
        w.excel.append_snt_not_found.assert_not_called()
        self.assertEqual(w.processed_cadastrals, {C1, C2})

    def test_gsk_diagnostics_use_garage_labels(self):
        helper = TestQuietSnt()
        w = helper.make_worker()
        w.cfg.update(_gsk_mode=True, snt_city=self.CITY, snt_name=self.NAME)
        w.quiet_request = Mock(return_value=[dict(search_item(C1, self.ADDR.replace("гараж 8", "гараж 81")), type="PARCEL")])
        self.assertTrue(w.process_quiet_snt_plot("8"))
        self.assertEqual(w.excel.append_rejected.call_args.args[4], "Отклонён в ГСК")
        self.assertIn("по номеру гаража", w.excel.append_snt_not_found.call_args.args[2])
        self.assertTrue(any("ГСК API: номер гаража 8" in c.args[0] for c in w.log.call_args_list))
        with self.assertRaisesRegex(app.QuietApiError, "API ГСК"):
            app.quiet_snt_card({}, {}, "8", city=self.CITY, name=self.NAME, quarters=[], gsk=True)
        with self.assertRaisesRegex(app.QuietApiError, "API СНТ"):
            app.quiet_snt_card({}, {}, "8", city=self.CITY, name=self.NAME, quarters=[])

    def test_gsk_log_headers_preserve_result_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            x = app.ExcelOutput(root / "absent.xlsx", root / "synthetic_gsk.xlsx", Mock(), export_format="snt")
            x.ensure_snt_building_sheet()
            x.use_gsk_log_headers()
            self.assertEqual(x.search_ws.cell(1, 3).value, "Номер гаража")
            self.assertEqual(x.wb["Земельные участки"].cell(1, 2).value, "Номер участка")
            self.assertEqual(x.wb["Здания"].cell(1, 2).value, "Номер участка/дома")

    def test_gsk_summary_labels_and_queue_totals(self):
        import threading
        w = TestQuietSnt().make_worker()
        w.cfg.update(_gsk_mode=True, snt_city=self.CITY, snt_name=self.NAME)
        w.stop_event = threading.Event()
        w.run_started_at = "synthetic"
        w.metrics.update({"Участков в диапазоне": 20, "Обработано участков СНТ за запуск": 9,
                          "Пропущено как уже обработанные": 0, "Статус очереди API": "Прервана"})
        w.excel.write_summary = Mock()
        w.excel.snt_result_totals = Mock(return_value={})
        w.write_run_summary("Synthetic", 1, 20)
        result = w.excel.write_summary.call_args.args[0]
        self.assertEqual(result["Название гаражного кооператива"], self.NAME)
        self.assertEqual(result["Номеров гаражей в очереди"], 20)
        self.assertEqual(result["Обработано в текущем запуске"], 9)
        self.assertEqual(result["Осталось в очереди"], 11)
        self.assertNotIn("Участков в диапазоне", result)
        w.cfg["_gsk_mode"] = False
        w.write_run_summary("Synthetic", 1, 20)
        result = w.excel.write_summary.call_args.args[0]
        self.assertEqual(result["Участков в диапазоне"], 20)
        self.assertEqual(result["Название товарищества"], self.NAME)

    def test_workbooks_cannot_be_mixed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gsk = root / "synthetic_gsk.xlsx"
            snt = root / "synthetic_snt.xlsx"
            for path, marker in ((gsk, app.GSK_QUIET_WORKBOOK_MARKER), (snt, app.SNT_QUIET_WORKBOOK_MARKER)):
                x = app.ExcelOutput(root / "absent.xlsx", path, Mock(), export_format="snt")
                x.wb.properties.identifier = marker
                x.save()
            self.assertTrue(app.snt_workbook_matches_transport(gsk, True, gsk=True))
            self.assertFalse(app.snt_workbook_matches_transport(gsk, True))
            self.assertFalse(app.snt_workbook_matches_transport(gsk, False))
            self.assertFalse(app.snt_workbook_matches_transport(snt, True, gsk=True))
            cfg = app.gsk_worker_config({}, {"city": self.CITY, "name": self.NAME, "auto": False})
            with self.assertRaises(app.QuietApiError):
                app.select_snt_output_path(snt, cfg, {}, "Synthetic", 1, 10)
            self.assertEqual(app.select_snt_output_path(gsk, cfg, {}, "Synthetic", 1, 10), (gsk, True))


if __name__ == "__main__":
    unittest.main()
