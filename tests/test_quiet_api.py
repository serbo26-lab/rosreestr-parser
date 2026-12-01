# -*- coding: utf-8 -*-
"""Offline regressions for experimental API mode. Synthetic records only."""
from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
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
    w._quiet_numbered_active = True
    return w


class TestQuietMapping(unittest.TestCase):
    def test_default_and_supported_modes(self):
        self.assertFalse(app.DEFAULT_CONFIG["quiet_api_mode"])
        self.assertFalse(app.quiet_api_enabled({}))
        for mode in ("oss", "cadastral"):
            self.assertTrue(app.quiet_api_enabled({"quiet_api_mode": True, "parser_mode": mode}))
        for mode in ("full", "snt", "cad_queue"):
            self.assertFalse(app.quiet_api_enabled({"quiet_api_mode": True, "parser_mode": mode}))
        self.assertFalse(app.quiet_api_enabled({"quiet_api_mode": True, "include_unnumbered_house_objects": True}))
        self.assertFalse(app.quiet_api_enabled({"quiet_api_mode": True, "oss_export_format": "roskvartal"}))

    def test_separate_progress(self):
        w = worker_shell()
        quiet = w.build_progress_path(Path("synthetic"), QUERY, 1, 10)
        w.cfg["quiet_api_mode"] = False
        self.assertNotEqual(quiet, w.build_progress_path(Path("synthetic"), QUERY, 1, 10))
        self.assertIn("quiet", quiet.name)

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
        for response in ({"status": 401}, {"status": 403}, {"status": 429}, {"status": 500},
                         {"status": 200, "invalid": True}, {"status": 0}, None):
            w = worker_shell()
            w.page = SimpleNamespace(evaluate=Mock(return_value=response))
            with self.subTest(response=response), self.assertRaises(app.QuietApiError):
                w.quiet_request(app.QUIET_SEARCH_PATH, {"term": QUERY, "objType": "all"})
            self.assertEqual(w.page.evaluate.call_count, 1)
        w = worker_shell()
        w.page = SimpleNamespace(evaluate=Mock())
        w.detect_captcha = lambda: True
        with self.assertRaises(app.QuietApiError):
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


class TestQuietExcel(unittest.TestCase):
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

    def test_single_partial_share_keeps_unknown_placeholder(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [right("1/3")])
            wb = load_workbook(path)
            ws = wb["Данные"]
            self.assertEqual([ws["E2"].value, ws["E3"].value], ["1/3", "."])
            self.assertTrue(ws["E2"].fill.fgColor.rgb.endswith("FFF2CC"))
            self.assertTrue(ws["E3"].comment.text.startswith(app.API_UNKNOWN_SHARE_MARKER))
            wb.close()

    def test_no_rights_is_unknown_not_confirmed_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write(Path(tmp), [])
            wb = load_workbook(path)
            self.assertEqual(wb["Данные"]["E2"].value, ".")
            wb.close()


if __name__ == "__main__":
    unittest.main()
