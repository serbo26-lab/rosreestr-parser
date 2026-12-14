# -*- coding: utf-8 -*-
"""Offline regressions for compound units and reconciliation. All data is fictional."""
from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from openpyxl import Workbook, load_workbook

SOURCE = Path(__file__).resolve().parents[1] / "src" / "rosreestr_parser_app.py"
spec = importlib.util.spec_from_file_location("rosreestr_registry_regression_tests", SOURCE)
assert spec and spec.loader
app = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app
spec.loader.exec_module(app)

HOUSE = "г Тестоград ул Макетная д 42"
C1 = "00:00:000000:1001"
C2 = "00:00:000000:1002"
C3 = "00:00:000000:1003"
C4 = "00:00:000000:1004"
REG1 = "00-00/001/2020-001"
REG2 = "00-00/001/2020-002"
REG3 = "00-00/001/2020-003"


def search_row(cad, unit, current=True, house=HOUSE, kind="FLAT"):
    return {"cadnum": cad, "full_name": house + (" кв " + unit if unit else ""),
            "actual": current, "type": kind}


def api_card(row):
    return {"count": 1, "elements": [{
        "cadNumber": row["cadnum"], "status": "1" if row["actual"] else "0",
        "objType": "002001003000", "address": {"readableAddress": row["full_name"]},
        "rights": [], "area": "50.0", "purpose": "206002000000",
    }]}


def worker_for(rows):
    wb = Workbook()
    ws = wb.active
    ws.title = "Данные"
    ws.append(list(app.REQUIRED_HEADERS))
    state = SimpleNamespace(opened=[], saved=[], disputes=[], errors=[], search=[])
    w = app.ParserWorker.__new__(app.ParserWorker)
    w.cfg = {"resume_enabled": False, "skip_done_cadastrals": False,
             "strict_street_match": True, "address_prefix": HOUSE + " кв"}
    w.metrics = {}
    w.processed_cadastrals = set()
    w._quiet_numbered_active = True
    w.page = object()
    w.is_full_info_mode = lambda: False
    w.is_cadastral_mode = lambda: False
    w.wait_control = lambda: True
    w.back_to_results = lambda: None
    w.log = lambda msg: None
    w.excel = SimpleNamespace(
        wb=wb, ws=ws,
        append_disputed=lambda *a: state.disputes.append(a),
        append_error=lambda *a: state.errors.append(a),
        append_search_result=lambda *a: state.search.append(a),
        append_rejected=lambda *a: None,
        save=lambda: None,
    )

    def request(path, data):
        if path == app.QUIET_SEARCH_PATH:
            return rows
        cad = data["cadNumbers"][0]
        state.opened.append(cad)
        return api_card(next(row for row in rows if row["cadnum"] == cad))

    def write(info):
        state.saved.append((info.cadastral_number, info.flat_no))
        ws.append([info.flat_no, 50.0, info.cadastral_number, "", "1/1", "", ".", "", ".", ".", "."])
        w.processed_cadastrals.add(info.cadastral_number)

    w.quiet_request = request
    w.write_object_rows = write
    return w, state


class CompoundUnits(unittest.TestCase):
    def test_explicit_ranges_and_lists_preserve_label(self):
        self.assertEqual(app.extract_flat_no(HOUSE + " кв 1–7"), "1-7")
        self.assertEqual(app.extract_flat_no(HOUSE + " пом 1-13, 21-25"), "1-13,21-25")
        self.assertEqual(app.clean_unit_number("1-13,21-25"), "1-13,21-25")
        self.assertTrue(app.compound_unit_contains("1-13,21-25", "22"))
        self.assertFalse(app.compound_unit_contains("1-13,21-25", "20"))
        self.assertEqual(app.extract_compound_unit(HOUSE + " кв 12/1"), "")
        self.assertEqual(app.extract_compound_unit(HOUSE + " кв 2-Н"), "")
        self.assertEqual(app.extract_compound_unit("г Тестоград ул Макетная д 1-7"), "")

    def test_composite_and_exact_objects_are_independent_and_saved_once(self):
        w, state = worker_for([search_row(C1, "1-7"), search_row(C2, "3")])
        w.process_flat("3", HOUSE + " кв 3")
        w.process_flat("1", HOUSE + " кв 1")
        w.process_flat("7", HOUSE + " кв 7")
        self.assertEqual(state.saved, [(C1, "1-7"), (C2, "3")])
        self.assertEqual(state.opened.count(C1), 1)
        self.assertEqual(state.errors, [])
        self.assertEqual(w.metrics["Составных помещений записано"], 1)

    def test_inactive_and_foreign_compound_objects_never_written(self):
        w, state = worker_for([
            search_row(C1, "1-7", False),
            search_row(C2, "1-7", house=HOUSE.replace("42", "43")),
            search_row(C3, "1-7", house=HOUSE.replace("Тестоград", "Примероград")),
        ])
        w.process_flat("1", HOUSE + " кв 1")
        self.assertEqual(state.saved, [])
        self.assertEqual(state.opened, [])
        self.assertEqual(w.metrics["Не найдено"], 1)

    def test_conflicting_current_compound_cards_are_disputed(self):
        w, state = worker_for([search_row(C1, "1-7"), search_row(C2, "1-7")])
        w.process_flat("1", HOUSE + " кв 1")
        self.assertEqual(state.saved, [])
        self.assertEqual(len(state.disputes), 1)

    def test_cadastral_only_does_not_duplicate_a_compound_number(self):
        w, state = worker_for([search_row(C1, "1-7")])
        w.is_cadastral_mode = lambda: True
        cad_rows = []
        w.excel.append_cadastral_only = lambda *a: cad_rows.append(a)
        w.process_flat("1", HOUSE + " кв 1")
        w.process_flat("7", HOUSE + " кв 7")
        self.assertEqual(len(cad_rows), 1)
        self.assertEqual(cad_rows[0][1:3], ("1-7", C1))
        self.assertEqual(state.opened, [])
        self.assertEqual(w.metrics["Кадастровых номеров без открытия карточек"], 1)

    def test_card_must_confirm_full_compound_label(self):
        row = search_row(C1, "1-7")
        candidate = {**app.quiet_api_search_rows([row])[0], "compound_unit": "1-7"}
        changed = api_card(search_row(C1, "1"))
        with self.assertRaises(app.QuietApiError):
            app.quiet_api_card(changed, candidate, "1-7", HOUSE,
                               strict_street=True, strict_house=True)

    def test_house_pass_writes_composite_and_unnumbered_separately(self):
        w, state = worker_for([search_row(C1, "1-7"), search_row(C2, ""),
                               search_row(C3, "2"), search_row(C4, "1-13,21-25", False)])
        w._quiet_numbered_active = False
        w.process_quiet_unnumbered_house_objects()
        self.assertEqual(state.saved, [(C1, "1-7"), (C2, ".")])
        self.assertEqual(w.metrics["Составных помещений записано"], 1)
        self.assertEqual(w.metrics["Карточек без номеров API записано"], 1)


def registry_row(flat, cad, reg, share="1/1", joint="", last=".", first=".", patr="."):
    return [flat, 50, cad, joint, share, "", reg, "01.01.2020",
            last, first, patr, "", "", ""]


def workbook(rows):
    wb = Workbook()
    ws = wb.active
    ws.title = "Данные"
    ws.append(list(app.REQUIRED_HEADERS))
    for row in rows:
        ws.append(row)
    return wb, ws


class ReconcileRegression(unittest.TestCase):
    def test_stats_and_final_log_rows_after_joint_expansion(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td)
            new, old, output = p / "new.xlsx", p / "old.xlsx", p / "matched.xlsx"
            nw, _ = workbook([registry_row("4", C1, REG1, joint="да"),
                              registry_row("5", C2, REG2),
                              registry_row("6", C3, REG3)])
            nw.save(new)
            ow, _ = workbook([
                registry_row("4", C1, REG1, joint="да", last="Примеров", first="Тест"),
                registry_row("4", C1, REG1, joint="да", last="Образцова", first="Тест"),
                registry_row("5", C2, REG2, last="Макетов", first="Тест"),
                registry_row("6", C3, REG3, last=".", first=".", patr="."),
            ])
            ow.save(old)
            result = app.reconcile_registries(new, old, output)
            self.assertEqual(result["matched_by_reg"], 4)
            self.assertEqual(result["matched_fio"], 3)
            self.assertEqual(result["matched_without_fio"], 1)
            self.assertEqual(result["filled_fio_rows"], 3)
            self.assertEqual(result["unfilled_fio_rows"], 1)
            ws = load_workbook(output)["Данные"]
            log = load_workbook(result["log_output"])["Сопоставление"]
            for row in list(log.values)[1:]:
                if row[3] == "найдено":
                    self.assertEqual(str(ws.cell(row[0], 1).value), str(row[1]))
                    self.assertEqual(ws.cell(row[0], 7).value, row[2])
                    if row[1] == "6":
                        self.assertFalse(row[5])
                        self.assertIn("отсутствует", row[7])

    def test_unnumbered_units_validated_by_cad_not_grouped_together(self):
        _, ws = workbook([
            registry_row(".", C1, REG1, "1/2"),
            registry_row(".", C2, REG2, "1/1"),
        ])
        cols = app.get_new_header_columns(ws, 1)
        rows = app.build_reconcile_validation_rows(ws, 1, cols)
        self.assertEqual(sum(r[4] == "Номер помещения" for r in rows), 2)
        errors = [r for r in rows if r[1] == "Ошибка"]
        self.assertEqual(len(errors), 1)
        self.assertIn(C1, errors[0][5])
        self.assertNotIn(C2, errors[0][5])
        self.assertTrue(app.should_skip_old_share_override(ws, 1, cols, 2, "", "1/1"))

    def test_deleted_log_reference_is_explicit_and_survivors_shift(self):
        log = [[3, "x"], [5, "y"], ["2, 4, 6", "z"]]
        app.shift_reconcile_log_rows(log, after=2, shift=2)
        self.assertEqual([r[0] for r in log], [5, 7, "2, 6, 8"])
        app.shift_reconcile_log_rows(log, deleted=(5, 6))
        self.assertEqual(log[0][0], "удалена (до удаления: 5)")
        self.assertEqual(log[1][0], 5)
        self.assertEqual(log[2][0], "2, удалена (до удаления: 6), 6")


if __name__ == "__main__":
    unittest.main()
