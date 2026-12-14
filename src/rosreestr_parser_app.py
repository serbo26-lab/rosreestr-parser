# -*- coding: utf-8 -*-
"""
Локальный парсер справочной информации Росреестра.

Что делает:
- открывает видимый браузер;
- даёт пользователю вручную авторизоваться и вручную пройти капчу, если она появится;
- перебирает квартиры по адресу;
- берёт только актуальные объекты с точным совпадением адреса;
- сохраняет результат в Excel по шаблону.

Важно: программа не обходит капчу, не заказывает выписки и не выполняет юридически значимые действия.
"""

from __future__ import annotations

import json
import math
import os
import queue
import random
import re
import sys
import threading
import time
import traceback
import hashlib
import webbrowser
import urllib.request
import shutil
import subprocess
import zipfile
import tempfile
from copy import copy
from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Any, Callable, Iterable

import tkinter as tk
from tkinter import filedialog, messagebox, simpledialog, ttk


APP_TITLE = "Парсер Росреестра — V1.5"
APP_VERSION_CODE = 15

REQUIRED_HEADERS = [
    "Номер помещения (обяз.)",
    "Площадь помещения, м2 (обяз.)",
    "Кадастровый номер",
    "Признак совместной собс. (\"да\" для сов. собс.)",
    "Доля (1/1, 1/2, 1/3 и т.д.) (обяз., сумма в помещении должна быть 1/1)",
    "Муницип. собс. (\"да\" для муниц. собс.)",
    "Номер регистрации (обяз.)",
    "Дата регистрации",
    "Фамилия / Наименование организации (обяз.)",
    "Имя (обяз. для физ лиц)",
    "Отчество",
    "ИНН (обяз. для юр лиц)",
    "ОГРН (ОГРНИП)",
    "Снилс",
]

ERROR_HEADERS = [
    "Дата/время",
    "Номер помещения",
    "Поисковый адрес",
    "Статус",
    "Причина",
    "Кадастровый номер",
    "Адрес из Росреестра",
]

BUILDING_LAND_HEADERS = [
    "Дата/время",
    "Вид объекта",
    "Статус объекта",
    "Кадастровый номер",
    "Адрес (местоположение)",
    "Площадь, кв.м",
    "Назначение / ВРИ",
    "Кадастровая стоимость",
    "Источник поиска",
]

SEARCH_RESULTS_HEADERS = [
    "Дата/время",
    "Поисковый запрос",
    "Номер помещения",
    "Кадастровый номер",
    "Текст строки выдачи",
    "Решение",
    "Причина",
]

DISPUTED_HEADERS = [
    "Дата/время",
    "Поисковый запрос",
    "Номер помещения",
    "Кадастровый номер",
    "Текст строки выдачи / адрес",
    "Что сделал парсер",
    "Причина",
    "Выбранный кадастровый номер",
]

REJECTED_HEADERS = DISPUTED_HEADERS

DUPLICATE_HEADERS = [
    "Дата/время",
    "Тип дубля",
    "Ключ",
    "Где найдено",
    "Кадастровый номер",
    "Номер регистрации",
    "Комментарий",
]

SUMMARY_HEADERS = [
    "Показатель",
    "Значение",
]

def snt_log_headers(headers: list[str]) -> list[str]:
    """Для СНТ в служебных листах заменяет ОСС-термины на участки."""
    return [
        str(h).replace("Номер помещения", "Номер участка").replace("Поисковый адрес", "Поисковый запрос")
        for h in headers
    ]


VALIDATION_HEADERS = [
    "Дата/время",
    "Уровень",
    "Лист",
    "Строка",
    "Поле",
    "Сообщение",
]

CADASTRAL_ONLY_HEADERS = [
    "Дата/время",
    "Поисковый запрос",
    "Номер помещения",
    "Кадастровый номер",
    "Текст строки выдачи / адрес",
    "Статус принятия",
    "Причина",
]

FULL_INFO_HEADERS = [
    "Дата/время",
    "Поисковый запрос",
    "Номер помещения",
    "Кадастровый номер",
    "Адрес (местоположение)",
    "Вид объекта",
    "Статус объекта",
    "Раздел",
    "Поле",
    "Значение",
    "Порядок",
]

SNT_LAND_HEADERS = [
    "Дата/время",
    "Номер участка",
    "Кадастровый номер",
    "Статус объекта",
    "Адрес",
    "Площадь",
    "Категория земель",
    "Вид разрешенного использования",
    "Кадастровая стоимость",
    "Дата определения кадастровой стоимости",
    "Дата внесения кадастровой стоимости",
    "Вид права",
    "Номер регистрации",
    "Дата регистрации",
    "Поисковый запрос",
    "Комментарий",
]

ROSKVARTAL_HEADERS = [
    "Номер помещения",
    "Площадь помещения",
    "Тип помещения",
    "ФИО собственника",
    "Название организации",
    "Доля",
    "Тип документа",
    "Номер регистрации",
    "Дата регистрации",
    "Email",
    "Телефон",
    "Уникальное помещение",
]

ROSKVARTAL_INTERNAL_DATA_HEADERS = [
    "Тип помещения",
    "Вид права",
]

OSS_EXPORT_FORMATS = {
    "Burmistr": "burmistr",
    "Roskvartal": "roskvartal",
}

OSS_EXPORT_FORMAT_LABELS = {v: k for k, v in OSS_EXPORT_FORMATS.items()}


PARSER_MODES = {
    "Реестр для ОСС": "oss",
    "Реестр по списку кадастровых номеров": "cad_queue",
    "Полные сведения по объектам": "full",
    "Реестр кадастровых номеров": "cadastral",
}

PARSER_MODE_LABELS = {v: k for k, v in PARSER_MODES.items()}
PARSER_MODE_LABELS["snt"] = "СНТ / земли"

SNT_DEFAULT_OUTPUT_PATH = "output/snt/result.xlsx"

DEFAULT_CONFIG = {
    "login_url": "https://lk.rosreestr.ru/login",
    "service_url": "https://lk.rosreestr.ru/eservices/real-estate-objects-online",
    "address_prefix": "г Город ул Улица д 1 кв",
    "search_numbered_units": True,
    "try_address_variants": False,
    "quiet_api_mode": False,
    "snt_quiet_api_mode": False,
    "gsk_settings": {},
    "snt_pause_preset": "Обычно",
    "snt_pause_min_seconds": 3,
    "snt_pause_max_seconds": 7,
    "snt_retry_count": 3,
    "snt_retry_delay_seconds": 10,
    "snt_rate_limit_pause_seconds": 10,
    "snt_rate_limit_retry_count": 12,
    "snt_search_numbered_units": True,
    "snt_auto_output_filename": True,
    "snt_resume_enabled": True,
    "snt_skip_done_units": True,
    "snt_skip_done_cadastrals": True,
    "snt_quiet_api_interval_seconds": 3,
    "snt_quiet_limit_initial_seconds": 600,
    "snt_quiet_limit_repeat_seconds": 120,
    "quiet_api_interval_seconds": 3,
    "quiet_limit_initial_seconds": 600,
    "quiet_limit_repeat_seconds": 120,
    "strict_street_match": False,
    "strict_house_match": True,
    "include_unnumbered_house_objects": False,
    "unnumbered_max_pages": 10,
    "auto_output_filename": True,
    "pause_preset": "Обычно",
    "parser_mode": "oss",
    "oss_export_format": "burmistr",
    "match_oss_export_format": "burmistr",
    "collect_cadastral_only": False,
    "start_flat": 1,
    "end_flat": 100,
    "extra_unit_numbers": "",
    "manual_unit_numbers": "",
    "manual_unit_file_path": "",
    "cadastral_queue_file_path": "",
    "cadastral_queue_validate_address": True,
    "snt_city": "",
    "snt_name": "",
    "snt_cadastral_quarters": "",
    "snt_start_plot": 1,
    "snt_end_plot": 100,
    "snt_extra_unit_numbers": "",
    "snt_manual_unit_numbers": "",
    "snt_manual_unit_file_path": "",
    "snt_output_path": SNT_DEFAULT_OUTPUT_PATH,
    "snt_template_path": "template_snt.xlsx",
    "full_info_template_path": "template_full_info.xlsx",
    "snt_include_actual": True,
    "snt_include_redeemed": True,
    "snt_only_land": False,
    "snt_write_buildings": True,
    "snt_write_not_found": True,
    "snt_append_existing": True,
    "snt_try_address_variants": False,
    "pause_min_seconds": 3,
    "pause_max_seconds": 7,
    "retry_count": 3,
    "retry_delay_seconds": 10,
    "rate_limit_pause_seconds": 10,
    "rate_limit_retry_count": 12,
    "browser_profile_dir": "profile_rosreestr",
    "browser_channel": "chrome",
    "template_path": "template_burmistr.xlsx",
    "output_path": "output/result.xlsx",
    "slow_mo_ms": 120,
    "save_after_each_flat": True,
    "close_browser_after_finish": False,
    "resume_enabled": True,
    "skip_done_units": True,
    "skip_done_cadastrals": True,
    "match_new_registry_path": "",
    "match_old_registry_path": "",
    "match_output_path": "",
    "match_transfer_shares": True,
    "match_allow_contracts_for_empty_right": True,
    "match_expand_empty_right_rows": True,
    "match_preserve_existing_fio": True,
    "match_allow_address_surname": False,
    "last_dir_new_registry": "",
    "last_dir_old_registry": "",
    "last_dir_match_output": "",
    "last_dir_template": "",
    "last_dir_output": "",
    "last_dir_manual_queue": "",
    "last_dir_cadastral_queue": "",
    "last_dir_browser_profile": "",
    "repository_url": "https://github.com/serbo26-lab/rosreestr-parser",
    "update_manifest_url": "https://raw.githubusercontent.com/serbo26-lab/rosreestr-parser/main/latest.json",
    "update_channel": "stable",
}


SPEED_PRESETS = {
    "Быстро": (1, 3),
    "Обычно": (3, 7),
    "Медленно": (6, 12),
}
SPEED_PRESET_VALUES = ["Быстро", "Обычно", "Медленно", "Пользовательский"]


@dataclass
class RightInfo:
    right_type: str
    reg_number: str
    reg_date: str
    api_share: str | None = None  # None: обычный режим; '.': неизвестно
    share_source: str = ""
    api_ownership_form: str | None = None
    api_part_text: str | None = None  # raw non-numeric API part; None for unsupported types


class RateLimitError(RuntimeError):
    pass


class StopRequested(RuntimeError):
    pass


@dataclass
class ObjectInfo:
    flat_no: str
    area: str
    cadastral_number: str
    ownership_form: str
    address: str
    object_type: str
    status: str
    purpose: str
    floor: str
    cadastral_cost: str
    rights: list[RightInfo]
    raw_text: str = ""
    from_quiet_api: bool = False
    snt_api_fields: dict[str, str] | None = None
    full_api_data: dict[str, Any] | None = None




@dataclass
class CadastralQueueItem:
    unit_no: str
    cadastral_number: str
    sheet: str = ""
    row_no: int = 0
    source_note: str = ""
@dataclass
class OldRegistryRecord:
    source_file: str
    sheet: str
    row: int
    flat_no: str
    cadastral_number: str
    right_key: str
    reg_number: str
    reg_date: str
    is_contract: bool
    contract_text: str
    fio_original: str
    last_name: str
    first_name: str
    patronymic: str
    share: str
    raw_right: str
    confidence: str
    old_address: str = ""


# ----------------------------- paths / config -----------------------------


def app_dir() -> Path:
    """Папка программы. Для exe PyInstaller учитываем sys._MEIPASS."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parents[1]


def resource_path(name: str) -> Path:
    """Путь к ресурсу рядом с exe или внутри временной папки PyInstaller."""
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        p = Path(sys._MEIPASS) / name  # type: ignore[attr-defined]
        if p.exists():
            return p
    return app_dir() / name


def migrate_legacy_address_variants(cfg: dict[str, Any]) -> dict[str, Any]:
    """Switch the old always-on default off once, then preserve user choices."""
    cfg = dict(cfg or {})
    marker = "address_variants_default_off_applied"
    if not cfg.get(marker):
        cfg["try_address_variants"] = False
        cfg[marker] = True
    snt_marker = "snt_address_variants_default_off_applied"
    if not cfg.get(snt_marker):
        cfg["snt_try_address_variants"] = False
        cfg[snt_marker] = True
    return cfg


SNT_SHARED_SETTINGS = ("pause_preset", "pause_min_seconds", "pause_max_seconds", "retry_count", "retry_delay_seconds",
                       "rate_limit_pause_seconds", "rate_limit_retry_count", "search_numbered_units",
                       "auto_output_filename", "resume_enabled", "skip_done_units", "skip_done_cadastrals")


def migrate_snt_shared_settings(loaded: dict[str, Any]) -> dict[str, Any]:
    cfg = dict(loaded)
    for key in SNT_SHARED_SETTINGS:
        cfg.setdefault("snt_" + key, cfg.get(key, DEFAULT_CONFIG[key]))
    return cfg


def load_config(config_path: Path) -> dict[str, Any]:
    cfg = DEFAULT_CONFIG.copy()
    if config_path.exists():
        try:
            with config_path.open("r", encoding="utf-8") as f:
                loaded = json.load(f)
            if isinstance(loaded, dict):
                cfg.update(migrate_snt_shared_settings(loaded))
        except Exception:
            pass
    return migrate_legacy_address_variants(cfg)


def save_config(config_path: Path, cfg: dict[str, Any]) -> None:
    config_path.parent.mkdir(parents=True, exist_ok=True)
    with config_path.open("w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)


def persist_oss_transport(config_path: Path, quiet: bool, *, snt: bool = False) -> None:
    """Save only the transport preference; do not commit other unsaved UI fields."""
    persist_transport_preferences(config_path, {"snt_quiet_api_mode" if snt else "quiet_api_mode": bool(quiet)})


def persist_transport_preferences(config_path: Path, choices: dict[str, bool]) -> None:
    cfg = {}
    if config_path.exists():
        with config_path.open("r", encoding="utf-8") as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict):
            raise ValueError("config.json не является JSON-объектом")
    for key in ("quiet_api_mode", "snt_quiet_api_mode"):
        if key in choices:
            cfg[key] = choices[key] is True
    # Atomic replacement preserves the previous settings if the write fails.
    config_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = config_path.with_name(config_path.name + ".transport.tmp")
    try:
        save_config(tmp, cfg)
        os.replace(tmp, config_path)
    finally:
        if tmp.exists():
            tmp.unlink()


def normalize_snt_output_setting(value: Any) -> str:
    """Migrate only the former shared default; keep explicitly chosen paths."""
    raw = str(value or "").strip()
    if not raw or Path(raw.replace("\\", "/")) == Path("output/result.xlsx"):
        return SNT_DEFAULT_OUTPUT_PATH
    return raw


def sanitize_loaded_config(cfg: dict[str, Any]) -> dict[str, Any]:
    """Мягкая миграция старых config.json после разделения ОСС и СНТ.

    В ранней V1.2 вкладка СНТ могла сохранить общий parser_mode=snt и
    address_prefix="Город СНТ", из-за чего после перезапуска вкладка ОСС
    открывалась в СНТ-режиме и с СНТ-адресом. Исправляем это при загрузке.
    """
    cfg = dict(cfg or {})

    # Старые СНТ-поля могли храниться в общих start/end/manual/output.
    # Если отдельных СНТ-полей ещё нет, переносим значения один раз, но
    # не перетираем ОСС-поля дальше.
    if "snt_start_plot" not in cfg:
        cfg["snt_start_plot"] = cfg.get("start_flat", DEFAULT_CONFIG.get("snt_start_plot", 1))
    if "snt_end_plot" not in cfg:
        cfg["snt_end_plot"] = cfg.get("end_flat", DEFAULT_CONFIG.get("snt_end_plot", 100))
    if "snt_extra_unit_numbers" not in cfg:
        cfg["snt_extra_unit_numbers"] = cfg.get("extra_unit_numbers", "")
    if "snt_manual_unit_numbers" not in cfg:
        cfg["snt_manual_unit_numbers"] = cfg.get("manual_unit_numbers", "")
    if "snt_manual_unit_file_path" not in cfg:
        cfg["snt_manual_unit_file_path"] = cfg.get("manual_unit_file_path", "")
    if "snt_output_path" not in cfg:
        cfg["snt_output_path"] = cfg.get("output_path", SNT_DEFAULT_OUTPUT_PATH)
    cfg["snt_output_path"] = normalize_snt_output_setting(cfg["snt_output_path"])
    if "snt_template_path" not in cfg:
        cfg["snt_template_path"] = "template_snt.xlsx"
    if "full_info_template_path" not in cfg:
        cfg["full_info_template_path"] = "template_full_info.xlsx"

    # Вкладка ОСС не должна открываться в режиме СНТ. СНТ запускается
    # отдельной кнопкой и передаёт parser_mode=snt только worker'у.
    if str(cfg.get("parser_mode") or "").strip() in {"snt", "cad_queue"}:
        cfg["parser_mode"] = "oss"
        cfg["collect_cadastral_only"] = False
        city_name = f"{cfg.get('snt_city') or ''} {cfg.get('snt_name') or ''}".strip()
        if city_name and normalize_text(cfg.get("address_prefix")) == normalize_text(city_name):
            cfg["address_prefix"] = DEFAULT_CONFIG.get("address_prefix", "г Город ул Улица д 1 кв")

    # Если после старого СНТ-сохранения общий шаблон стал СНТ-шаблоном,
    # возвращаем для ОСС обычный Burmistr-шаблон.
    if str(cfg.get("template_path") or "").strip().lower() == "template_snt.xlsx":
        cfg["template_path"] = "template_burmistr.xlsx"

    return cfg


# ----------------------------- text helpers -----------------------------


def normalize_text(s: Any) -> str:
    s = "" if s is None else str(s)
    s = s.replace("ё", "е").replace("Ё", "Е")
    s = re.sub(r"\s+", " ", s)
    return s.strip().lower()


def compact_text(s: Any) -> str:
    return re.sub(r"[^0-9a-zа-я]+", "", normalize_text(s))


def normalize_compound_unit(value: Any) -> str:
    """A list/range is one premises label, never several premises."""
    text = re.sub(r"\s+", "", str(value or "")).replace("–", "-").replace("—", "-")
    if not re.fullmatch(r"\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*", text):
        return ""
    if "-" not in text and "," not in text:
        return ""
    for part in text.split(","):
        if "-" in part:
            first, last = map(int, part.split("-"))
            if first >= last:
                return ""
    return text


def extract_compound_unit(address: str) -> str:
    # Only an explicit apartment/premises marker can introduce a compound label.
    match = re.search(
        r"(?<![а-яa-z])(?:квартира|кв\.?|помещение|пом\.?)[\s.№:]*"
        r"(\d+(?:\s*[-–—]\s*\d+)?(?:\s*,\s*\d+(?:\s*[-–—]\s*\d+)?)*)"
        r"(?![\dа-яa-z/\\-]|\s*[-–—,]\s*\d)",
        normalize_text(address), re.I,
    )
    return normalize_compound_unit(match.group(1)) if match else ""


def compound_unit_contains(label: str, expected: str) -> bool:
    label = normalize_compound_unit(label)
    expected = str(expected or "").strip()
    if not label:
        return False
    if label == normalize_compound_unit(expected):
        return True
    if not re.fullmatch(r"\d+", expected):
        return False
    number = int(expected)
    for part in label.split(","):
        bounds = list(map(int, part.split("-")))
        if bounds[0] <= number <= bounds[-1]:
            return True
    return False


def compound_house_matches(house: str, address: str, *, strict_street: bool) -> bool:
    """Compound discovery always requires a confirmed house number and locality."""
    q_house, r_house = extract_house_no(house), extract_house_no(address)
    return bool(q_house and q_house == r_house and settlement_matches(house, address)
                and house_address_matches(house, address, strict_street=strict_street, strict_house=True))


def house_for_numbered_query(search_address: str, flat: str) -> str:
    prefix = re.sub(r"[\s,№]+" + re.escape(str(flat or "")) + r"\s*$", "", search_address)
    return house_address_from_prefix(prefix)

def extract_flat_no(address: str) -> str:
    """Извлекает номер квартиры/помещения: кв 1, квартира №1, пом. 1, помещение 1, №1."""
    compound = extract_compound_unit(address)
    if compound:
        return compound
    t = normalize_text(address)
    pattern_value = r"([0-9]+[а-яa-z0-9/-]*|[а-яa-z][0-9]+[а-яa-z0-9/-]*)"
    m = re.search(rf"(?:кв\.?|квартира|пом\.?|помещение)[\s\.№:-]*{pattern_value}\b", t, re.I)
    if m:
        return m.group(1).upper()
    # Некоторые адреса пишут как "..., №1" без слова "кв/пом".
    m = re.search(rf"(?:^|[\s,])№\s*{pattern_value}\b", t, re.I)
    if m:
        return m.group(1).upper()
    return ""


def cad_queue_unit_from_result_row(row_text: Any, target_cadastral: str) -> tuple[str, str]:
    """
    В режиме списка КН восстанавливает номер помещения из адреса строки
    выдачи, содержащей именно искомый КН. Порядок строк Excel не используется.
    """
    source = str(row_text or "")
    target = clean_cadastral_number(target_cadastral)
    if not target or clean_cadastral_number(source) != target:
        return "", ""

    for raw_line in source.splitlines():
        address = re.sub(r"\s+", " ", raw_line).strip()
        unit = clean_unit_number(extract_flat_no(address))
        if not unit:
            continue
        # Строка "Помещение 2" без адреса не является номером квартиры.
        if not re.search(
            r"(?<![а-яa-z])(?:ул\.?|улица|д\.?|дом|пер\.?|переулок|"
            r"просп\.?|проспект|пр-кт|проезд|шоссе|бульвар)"
            r"(?=[\s,])",
            normalize_text(address),
        ):
            continue
        return unit, address
    return "", ""


def address_has_trailing_unit(address: str, expected_no: str, search_house_no: str = "") -> bool:
    """
    Понимает редкий формат адреса без маркера помещения: '..., д 66, 1'.

    Важно: не считаем голый адрес дома '..., ул Улица, 7' квартирой 7.
    Такая ошибка была причиной того, что земельный участок/дом подтягивался вместо кв. 7.
    Без явного маркера кв/пом допускаем совпадение только если в результате есть
    отдельный дом и отдельный хвост помещения, например 'д 7, 7'.
    """
    expected = normalize_text(expected_no).strip().upper()
    if not expected:
        return False

    text = normalize_text(address)
    parts = [p.strip(" .№") for p in re.split(r",+", text) if p.strip()]
    if len(parts) < 2:
        return False

    last = parts[-1].strip(" .№")
    if last.upper() != expected:
        return False

    # Если последний фрагмент сам является "д 7" / "дом 7" — это дом, не помещение.
    if re.search(r"(?:^|\s)(д|дом)\s*\.?\s*№?\s*" + re.escape(last) + r"$", last):
        return False

    # Если в адресе нет явного дома "д/дом", а хвост равен номеру дома из запроса,
    # это почти наверняка голый адрес дома/земельного участка: "... ул Улица, 7".
    # Не принимаем его как квартиру 7.
    if search_house_no and last.upper() == str(search_house_no).strip().upper():
        has_explicit_house = bool(re.search(r"(?:^|[\s,])(?:д\.?|дом)\s*№?\s*" + re.escape(str(search_house_no).strip()), text, re.I))
        occurrences = len(re.findall(r"(?<!\d)" + re.escape(str(search_house_no).strip()) + r"(?!\d)", text))
        if not has_explicit_house and occurrences <= 1:
            return False

    return True


def has_extra_trailing_unit_without_marker(address: str, search_house_no: str = "") -> bool:
    """
    Для поиска по голому адресу дома: отсекает результаты вида 'д 7, 7',
    то есть когда после дома есть отдельный номер без слов кв/пом/№.
    Голый адрес 'ул Улица, 7' при этом не отсекается.
    """
    text = normalize_text(address)
    parts = [p.strip(" .№") for p in re.split(r",+", text) if p.strip()]
    if len(parts) < 2:
        return False
    last = parts[-1].strip(" .№")
    if not re.fullmatch(r"[0-9]+[а-яa-z0-9/-]*", last, flags=re.I):
        return False
    if re.search(r"(?:^|\s)(д|дом)\s*\.?\s*№?\s*" + re.escape(last) + r"$", last):
        return False

    # Если дом указан явно, и после него отдельный номер — это не голый объект дома,
    # а помещение/квартира с номером без слова.
    if search_house_no:
        has_explicit_house = bool(re.search(r"(?:^|[\s,])(?:д\.?|дом)\s*№?\s*" + re.escape(str(search_house_no).strip()), text, re.I))
        if has_explicit_house:
            return True

    return False


def extract_house_no(address: str) -> str:
    """
    Номер дома.

    Сначала ищем явный маркер д/дом.
    Затем fallback для адресов без слова "улица", например:
    "Тестоград, Макетная, 7, кв 7" — дом 7, квартира 7.

    Это важно: иначе строгая проверка дома не работает для коротких адресов,
    и поиск может принять "Братский, д 12, кв 7" как подходящий результат
    для запроса "Братский, 7, кв 7".
    """
    t = normalize_text(address)

    # Явный дом: "д 7", "дом 7", "д. №7".
    m = re.search(r"(?:^|[\s,])(?:д\.?|дом)[\s\.№:-]*([0-9]+(?:/[0-9]+)?[а-яa-z]?)\b", t, re.I)
    if m:
        return m.group(1).upper()

    # Росреестр иногда пишет дом без "д": "ул Улица, 10, кв 66".
    m = re.search(r"(?:ул\.?|улица)\s+.+?[,\s]+([0-9]+(?:/[0-9]+)?[а-яa-z]?)\s*,?\s*(?:кв\.?|квартира|пом\.?|помещение|№)\b", t, re.I)
    if m:
        return m.group(1).upper()

    # Короткий пользовательский адрес без маркера улицы: "Город, Братский, 7, кв 7".
    # Берём число непосредственно перед маркером квартиры/помещения/№.
    m = re.search(r"(?:^|[,\s])([0-9]+(?:/[0-9]+)?[а-яa-z]?)\s*,?\s*(?:кв\.?|квартира|пом\.?|помещение|№)\b", t, re.I)
    if m:
        return m.group(1).upper()

    return ""


def extract_street_name(address: str) -> str:
    """Извлекает название улицы для строгого сравнения: название А != название Б."""
    t = normalize_address_markers(address)
    # Берём текст между маркером улицы и домом/квартирой/помещением.
    m = re.search(r"(?:^|[,\s])(?:ул\.?|улица)\s+(.+?)(?=\s*,?\s*(?:д\.?|дом|кв\.?|квартира|пом\.?|помещение|№)\b|$)", t, re.I)
    if not m:
        return ""
    street = m.group(1).strip(" ,")
    street = re.sub(r"\s+", " ", street)
    # Убираем служебные хвосты, если regex не поймал дом.
    street = re.sub(r"\s+(?:д\.?|дом)\s*.*$", "", street, flags=re.I).strip(" ,")
    return street


def street_matches(search_address: str, result_address: str, *, strict: bool = False) -> bool:
    if not strict:
        return True
    q = extract_street_name(search_address)
    r = extract_street_name(result_address)
    if not q or not r:
        # Если улицу не удалось достать, не считаем это совпадением в строгом режиме.
        return False
    return compact_text(q) == compact_text(r)


def house_address_from_prefix(address_prefix: str) -> str:
    """Возвращает голый адрес дома без хвоста 'кв/пом/№'."""
    prefix = re.sub(r"\s+", " ", str(address_prefix or "")).strip(" ,")
    if not prefix:
        return ""
    # Убираем явный маркер квартиры в конце.
    prefix = re.sub(
        r"(?:,\s*)?(?:кв|квартира|к\.|пом(?:ещение)?|пом\.)\s*\.?\s*$",
        "",
        prefix,
        flags=re.I,
    ).strip(" ,")
    # Убираем хвост вида ', №' если пользователь задал его как маркер.
    prefix = re.sub(r"(?:,\s*)?№\s*$", "", prefix).strip(" ,")
    return prefix


def filename_slug(value: str, max_len: int = 90) -> str:
    """Безопасная часть имени файла Windows: без точек, запятых и запрещённых символов."""
    v = str(value or "").replace("ё", "е").replace("Ё", "Е")
    v = re.sub(r"[<>:\"/\\|?*.,;№]+", " ", v)
    v = re.sub(r"\s+", "_", v).strip(" _.-")
    if not v:
        v = "address"
    return v[:max_len].strip(" _.-") or "address"


def unique_path(path: Path) -> Path:
    """Если файл уже есть, добавляет _2, _3 и т.д."""
    if not path.exists():
        return path
    for i in range(2, 1000):
        candidate = path.with_name(f"{path.stem}_{i}{path.suffix}")
        if not candidate.exists():
            return candidate
    return path


def build_auto_output_path(base_output_path: Path, address_prefix: str, start_flat: int, end_flat: int) -> Path:
    house = house_address_from_prefix(address_prefix) or address_prefix or "address"
    slug = filename_slug(house)
    stamp = datetime.now().strftime("%d%m%Y")
    name = f"result_{slug}_{stamp}.xlsx"
    return unique_path(base_output_path.parent / name)


def build_matched_output_path(new_registry_path: Path, fallback_dir: Path | None = None) -> Path:
    """Итог сопоставления: имя от нового реестра, result_ заменяем на matched_."""
    folder = new_registry_path.parent if new_registry_path and new_registry_path.parent else (fallback_dir or Path("output"))
    stem = new_registry_path.stem if new_registry_path else "registry"
    if stem.lower().startswith("result_"):
        out_stem = "matched_" + stem[len("result_"):]
    elif stem.lower().startswith("matched_"):
        out_stem = stem
    else:
        out_stem = "matched_" + stem
    return unique_path(folder / f"{out_stem}.xlsx")


def build_log_output_path(output_path: Path, kind: str = "") -> Path:
    """Отдельный лог-файл Excel рядом с результатом."""
    stem = output_path.stem
    if stem.lower().startswith("result_"):
        log_stem = "log_result_" + stem[len("result_"):]
    elif stem.lower().startswith("matched_"):
        log_stem = "log_matched_" + stem[len("matched_"):]
    elif kind:
        log_stem = f"log_{kind}_{stem}"
    else:
        log_stem = "log_" + stem
    return output_path.with_name(log_stem + output_path.suffix)


RESULT_SHEETS = {"Данные", "Здания и участки", "Кадастровые номера", "Земельные участки"}

FULL_WIDE_HEADERS = [
    "Дата/время",
    "Поисковый запрос",
    "Номер помещения",
    "Кадастровый номер",
    "Вид объекта",
    "Статус объекта",
    "Адрес",
    "Площадь",
    "Назначение / ВРИ",
    "Этаж",
    "Кадастровая стоимость",
    "Дата определения кадастровой стоимости",
    "Дата внесения кадастровой стоимости",
    "Форма собственности",
    "Вид права",
    "Номер регистрации",
    "Дата регистрации",
    "Комментарий",
]

# The original 18 columns remain in their exact order.
FULL_WIDE_HEADERS += [
    "Кадастровый квартал", "Дата присвоения КН", "Дата обновления сведений",
    "Дата снятия с учёта", "Доля собственности", "Признак совместной собственности",
    "Категория земель", "Вид разрешённого использования", "Код разрешённого использования",
    "Количество этажей", "Количество подземных этажей", "Материал наружных стен",
    "Год завершения строительства", "Год ввода в эксплуатацию", "Инвентарные номера",
    "Условные номера", "Ранее присвоенные кадастровые номера", "Иные ранее присвоенные номера",
    "Родительский кадастровый номер", "Дочерние кадастровые номера", "Количество обременений",
]
FULL_WIDE_WIDTHS = {1: 18, 2: 55, 3: 18, 4: 24, 5: 22, 6: 18, 7: 70, 8: 16, 9: 35, 10: 12, 11: 20, 12: 24, 13: 24, 14: 24, 15: 35, 16: 30, 17: 18, 18: 55}
FULL_WIDE_WIDTHS.update({i: (40 if i in (25, 26, 30, 32, 33, 34, 35, 36, 37, 38) else 25) for i in range(19, 40)})
FULL_DETAIL_SHEETS = {
    "Обременения": ["Кадастровый номер", "Адрес", "№ записи", "Вид обременения", "Код", "Номер регистрации", "Дата начала", "Дата обременения", "Связанное право", "Исходное описание", "Источник"],
    "Ранее присвоенные номера": ["Кадастровый номер", "Адрес", "№ записи", "Вид номера", "Номер", "Источник"],
    "Характеристики объектов": ["Кадастровый номер", "Адрес", "№ записи", "Код", "Характеристика", "Значение", "Код единицы", "Единица измерения", "Источник"],
}
FULL_RESULT_SHEETS = {"Полные сведения", "Все сведения карточки", *FULL_DETAIL_SHEETS}



def workbook_copy(wb):
    bio = BytesIO()
    wb.save(bio)
    bio.seek(0)
    from openpyxl import load_workbook
    return load_workbook(bio)


def worksheet_has_data(ws) -> bool:
    """True, если на листе есть данные кроме строки заголовков."""
    if ws.max_row <= 1:
        return False
    for row in ws.iter_rows(min_row=2, values_only=True):
        if any(str(v or "").strip() for v in row):
            return True
    return False


def looks_like_datetime_value(value: Any) -> bool:
    s = str(value or "").strip()
    if not s:
        return False
    return bool(
        re.match(r"^\d{2}\.\d{2}\.\d{4}(?:\s+\d{1,2}:\d{2}(?::\d{2})?)?$", s)
        or re.match(r"^\d{4}-\d{2}-\d{2}", s)
    )


SNT_LAND_WIDTHS = {1: 20, 2: 18, 3: 24, 4: 18, 5: 70, 6: 16, 7: 30, 8: 42, 9: 18, 10: 22, 11: 22, 12: 35, 13: 28, 14: 18, 15: 55, 16: 45}

SNT_BUILDING_HEADERS = [
    "Дата/время",
    "Номер участка/дома",
    "Кадастровый номер",
    "Статус объекта",
    "Вид объекта",
    "Адрес",
    "Площадь",
    "Назначение",
    "Количество этажей",
    "Материал наружных стен",
    "Год завершения строительства",
    "Кадастровая стоимость",
    "Дата определения кадастровой стоимости",
    "Дата внесения кадастровой стоимости",
    "Вид права",
    "Номер регистрации",
    "Дата регистрации",
    "Поисковый запрос",
    "Комментарий",
]

SNT_BUILDING_WIDTHS = {1: 18, 2: 18, 3: 24, 4: 18, 5: 22, 6: 70, 7: 16, 8: 28, 9: 18, 10: 28, 11: 24, 12: 18, 13: 24, 14: 24, 15: 35, 16: 28, 17: 18, 18: 55, 19: 50}

SNT_UPDATE_STATUS_HEADER = "Статус актуализации"
SNT_UPDATE_COMMENT_HEADER = "Комментарий актуализации"

SNT_UPDATE_CHANGE_HEADERS = [
    "Дата/время",
    "Лист",
    "Строка",
    "Номер участка",
    "Кадастровый номер",
    "Поле",
    "Было",
    "Стало",
    "Статус",
    "Комментарий",
]

SNT_UPDATE_AMBIGUOUS_HEADERS = [
    "Дата/время",
    "Лист",
    "Строка",
    "Номер участка",
    "Кадастровый номер",
    "Причина",
    "Варианты",
    "Комментарий",
]


def normalize_snt_land_sheet_headers(ws) -> None:
    """
    Исправляет старую ошибку шаблона СНТ:
    раньше в template_snt.xlsx не было колонки «Дата/время», а строки уже писались с датой в первом столбце.
    """
    first_header = normalize_text(ws.cell(1, 1).value)
    if first_header == normalize_text("Номер участка"):
        # Если данные были записаны без даты в первом столбце, вставляем пустую колонку даты.
        # Если в первом столбце уже дата, достаточно только переписать заголовки.
        first_data_value = ws.cell(2, 1).value if ws.max_row >= 2 else ""
        if first_data_value not in (None, "") and not looks_like_datetime_value(first_data_value):
            ws.insert_cols(1)
    for idx, header in enumerate(SNT_LAND_HEADERS, start=1):
        ws.cell(1, idx).value = header
        ws.column_dimensions[ws.cell(1, idx).column_letter].width = SNT_LAND_WIDTHS.get(idx, 18)
    try:
        ws.freeze_panes = "A2"
    except Exception:
        pass


def remove_sheets_except(wb, keep_names: set[str], fallback_name: str = "Лист", *, keep_empty: set[str] | None = None) -> None:
    # Оставляем листы с данными, а для нового прохода — также обязательный заголовок.
    existing_keep = [name for name in wb.sheetnames if name in keep_names and (worksheet_has_data(wb[name]) or name in (keep_empty or set()))]
    if not existing_keep:
        if fallback_name in keep_names and fallback_name in wb.sheetnames:
            # Empty SNT results retain the real headers and can be resumed.
            existing_keep = [fallback_name]
        else:
            # Нельзя удалить все листы, поэтому оставляем fallback с пояснением.
            ws = wb.create_sheet(fallback_name)
            ws.cell(1, 1).value = "Нет данных"
            existing_keep = [ws.title]
    for name in list(wb.sheetnames):
        if name not in existing_keep:
            del wb[name]


def atomic_save_workbook(wb, path: Path) -> None:
    fd, filename = tempfile.mkstemp(prefix=".rosreestr-", suffix=".xlsx", dir=path.parent)
    os.close(fd)
    tmp = Path(filename)
    try:
        wb.save(tmp)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def save_result_and_log_workbooks(wb, output_path: Path, *, result_sheets: set[str] | None = None, log_path: Path | None = None, log_kind: str = "", atomic: bool = False, keep_empty_result: set[str] | None = None) -> Path:
    """
    Сохраняет два файла:
    - основной файл только с результатами;
    - отдельный log_ файл со служебными листами.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    result_sheets = set(result_sheets or RESULT_SHEETS)
    roskvartal_export = result_sheets == {"Roskvartal"}
    if roskvartal_export:
        from uuid import uuid4
        wb.properties.identifier = "rosreestr-parser:roskvartal:" + uuid4().hex
        keep_empty_result = {"Roskvartal"}
    log_path = log_path or build_log_output_path(output_path, log_kind)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    result_wb = workbook_copy(wb)
    fallback = "Земельные участки" if result_sheets == {"Земельные участки", "Здания"} else "Данные"
    remove_sheets_except(result_wb, result_sheets, fallback_name=fallback, keep_empty=keep_empty_result)
    if atomic:
        atomic_save_workbook(result_wb, output_path)
    else:
        result_wb.save(output_path)

    log_wb = workbook_copy(wb)
    log_sheets = {name for name in (set(log_wb.sheetnames) - result_sheets) if worksheet_has_data(log_wb[name])}
    if roskvartal_export and "Данные" in log_wb.sheetnames:
        log_sheets.add("Данные")
    if log_sheets:
        remove_sheets_except(log_wb, log_sheets, fallback_name="Лог", keep_empty={"Данные"} if roskvartal_export else None)
        if atomic:
            atomic_save_workbook(log_wb, log_path)
        else:
            log_wb.save(log_path)
    else:
        log_path = None
    return log_path


def important_address_tokens(address: str) -> list[str]:
    """Ключевые слова адреса без служебных маркеров. название улицы сравнивается без служебных маркеров."""
    skip_tokens = {"край", "город", "дом", "квартира", "улица", "кв", "ул", "г", "д", "№", "пом", "помещение"}
    tokens: list[str] = []
    # Точки заменяем пробелом, чтобы сокращение с точкой не склеивалось в одно слово.
    text = normalize_text(address).replace(".", " ")
    for token in re.split(r"[\s,]+", text):
        token = token.strip(" .№")
        if len(token) >= 3 and token not in skip_tokens:
            ct = compact_text(token)
            if ct and ct not in tokens:
                tokens.append(ct)
    return tokens


def has_apartment_marker(address: str) -> bool:
    """Отличаем обычные квартиры от помещений без номера/нежилых при поиске по голому дому."""
    return bool(re.search(r"\b(кв|квартира|к\.)\b", normalize_text(address), re.I))


def has_unit_marker(address: str) -> bool:
    """Есть ли в адресе явный маркер квартиры/помещения."""
    return bool(re.search(r"\b(кв\.?|квартира|пом\.?|помещение)\b|(?:^|[\s,])№\s*[0-9]", normalize_text(address), re.I))


def numbered_candidate_priority(row_text: str, expected_flat: str, search_house_no: str = "") -> int:
    """
    Чем меньше число, тем раньше открываем результат.
    0 — явная квартира/помещение с нужным номером.
    1 — безопасный хвост после дома "д 7, 7".
    9 — прочее.
    """
    if extract_flat_no(row_text) == str(expected_flat).strip().upper():
        return 0
    if address_has_trailing_unit(row_text, expected_flat, search_house_no):
        return 1
    return 9


def _clean_place_name(value: Any) -> str:
    s = normalize_address_markers(value)
    s = re.sub(r"^[\s,]*(?:г\.?|город|п\.?|пос\.?|поселок|посёлок|с\.?|село|д\.?|деревня|станица|ст-ца)\s+", "", s, flags=re.I)
    s = re.sub(r"\s+", " ", s).strip(" ,.")
    return s


def normalize_address_markers(address: Any) -> str:
    """Normalize spaces after dotted address abbreviations, without changing names."""
    t = normalize_text(address)
    # Do not split compound abbreviations such as г.о. or с.т.
    return re.sub(
        r"(?<![\w.])(?:г|п|пос|с|д|ул|пер|просп|кв|пом|уч)\.(?=[а-яa-zё0-9])"
        r"(?![а-яa-zё]\.)",
        lambda m: m.group(0) + " ", t, flags=re.I,
    )


def extract_explicit_settlement(address: Any) -> str:
    """Достаёт населённый пункт из адреса по явным маркерам: г/город/село/посёлок."""
    t = normalize_address_markers(address)
    if not t:
        return ""
    pattern = (
        r"(?:^|[\s,])(?:г\.?|город|п\.?|пос\.?|поселок|посёлок|с\.?|село|д\.?|деревня|станица|ст-ца)\s+"
        r"([а-яa-zё][а-яa-zё\-]*(?:\s+[а-яa-zё][а-яa-zё\-]*){0,2}?)"
        r"(?=\s*,|\s+(?:ул\.?|улица|просп\.?|проспект|пр-кт|проезд|пер\.?|переулок|д\.?|дом|кв\.?|квартира|пом\.?|помещение|с/т|с\s*/\s*т|снт|днт|дск|ст|№|участок|уч-к|домостроитель|\d)\b|$)"
    )
    m = re.search(pattern, t, flags=re.I)
    return _clean_place_name(m.group(1)) if m else ""


def extract_query_settlement(address: Any) -> str:
    """Населённый пункт из пользовательского запроса. Поддерживает и короткое: 'Тестоград, Макетная, 7, кв 1'."""
    explicit = extract_explicit_settlement(address)
    if explicit:
        return explicit
    t = normalize_text(address)
    if not t:
        return ""
    first = re.split(r"[,;]", t)[0].strip(" .")
    if not first:
        return ""
    # Если первый фрагмент уже похож на улицу/дом, город явно не задан.
    if re.search(r"\b(ул\.?|улица|проспект|проезд|пер\.?|переулок|д\.?|дом|снт|днт|дск|ст|с/т)\b", first, flags=re.I):
        return ""
    # Короткий адрес часто начинается с города: 'Тестоград, Макетная, 7, кв 1'.
    if re.search(r"[а-яa-zё]", first, flags=re.I) and not re.search(r"\d", first):
        return _clean_place_name(first)
    return ""


def settlement_matches(search_address_or_city: Any, result_address: Any) -> bool:
    """
    Проверяет именно населённый пункт, а не регион.
    Важно: 'Тестоград' не должен совпадать только с 'Тестоградская область'.
    """
    q = extract_query_settlement(search_address_or_city)
    if not q:
        q = _clean_place_name(search_address_or_city)
    q_key = compact_text(q)
    if not q_key:
        return True

    r = extract_explicit_settlement(result_address)
    r_key = compact_text(r)
    if r_key:
        return r_key == q_key

    # Fallback для редких строк без 'г.': первый адресный фрагмент должен совпасть с городом целиком.
    t = normalize_text(result_address)
    first = re.split(r"[,;]", t)[0].strip(" .")
    first_key = compact_text(_clean_place_name(first))
    if first_key == q_key:
        return True

    return False


def house_address_matches(
    search_house_address: str,
    result_address: str,
    *,
    strict_street: bool = False,
    strict_house: bool = True,
    allow_unit_without_marker: bool = False,
) -> bool:
    """Совпадение по дому без требования квартиры/помещения."""
    q_house = extract_house_no(search_house_address)
    r_house = extract_house_no(result_address)
    if strict_house and q_house and r_house and q_house != r_house:
        return False
    if strict_street and not street_matches(search_house_address, result_address, strict=True):
        return False
    r_compact = compact_text(result_address)
    for token in important_address_tokens(search_house_address):
        # В мягком режиме токен улицы достаточно совпадает; короткие служебные части всё равно игнорируются.
        if token and token not in r_compact:
            return False
    return True


def extract_cadastral(text: str) -> str:
    m = re.search(r"\b\d{2}:\d{2}:\d{3,}:\d+\b", text or "")
    return m.group(0) if m else ""


def build_search_addresses(address_prefix: str, flat_no: str, *, enabled: bool = True) -> list[str]:
    """
    Формирует варианты поискового адреса для домов, где Росреестр по-разному пишет помещение:
    - ..., кв 1 / кв №1
    - ..., квартира 1 / квартира №1
    - ..., пом. 1 / пом. №1
    - ..., помещение 1 / помещение №1
    - ..., №1

    Вариант "без слова" (..., 1) убран из обычного диапазона, потому что он
    часто цепляет голый адрес дома/земли. Для этого есть отдельный этап
    "Поиск помещений без номеров" после диапазона.
    """
    prefix = re.sub(r"\s+", " ", str(address_prefix or "")).strip(" ,")
    flat = str(flat_no).strip()
    if not prefix:
        return [flat]

    # Если варианты выключены, оставляем старое поведение: пользователь сам отвечает за точную строку.
    if not enabled:
        return [f"{prefix} {flat}".strip()]

    house_prefix = house_address_from_prefix(prefix) or prefix
    prefix_has_unit_tail = bool(re.search(r"(?:кв\.?|квартира|пом\.?|помещение|№)\s*$", normalize_text(prefix), re.I))

    variants = []
    if prefix_has_unit_tail:
        variants.extend([
            f"{prefix} {flat}",
            f"{prefix} №{flat}",
            f"{prefix} № {flat}",
        ])

    variants.extend([
        f"{house_prefix}, кв {flat}",
        f"{house_prefix}, кв №{flat}",
        f"{house_prefix}, кв № {flat}",
        f"{house_prefix}, квартира {flat}",
        f"{house_prefix}, квартира №{flat}",
        f"{house_prefix}, квартира № {flat}",
        f"{house_prefix}, пом. {flat}",
        f"{house_prefix}, пом. №{flat}",
        f"{house_prefix}, пом. № {flat}",
        f"{house_prefix}, помещение {flat}",
        f"{house_prefix}, помещение №{flat}",
        f"{house_prefix}, помещение № {flat}",
        f"{house_prefix}, №{flat}",
        f"{house_prefix}, № {flat}",
    ])

    # Убираем дубли, не меняя порядок.
    result: list[str] = []
    seen: set[str] = set()
    for v in variants:
        v = re.sub(r"\s+", " ", v).strip(" ,")
        key = normalize_text(v)
        if v and key not in seen:
            seen.add(key)
            result.append(v)
    return result



def normalize_plot_number(value: Any) -> str:
    """Нормализует номер участка: № 860-А -> 860А, участок 860/1 -> 860/1."""
    s = clean_unit_number(value)
    if not s:
        return ""
    s = re.sub(r"(?<=\d)-(?=[A-ZА-ЯЁ])", "", s.upper())
    return s


def parse_cadastral_quarters(value: Any) -> list[str]:
    raw = str(value or "")
    parts = re.split(r"[\s,;]+", raw)
    result: list[str] = []
    seen: set[str] = set()
    for part in parts:
        m = re.search(r"\b\d{2}:\d{2}:\d{3,}\b", part)
        if not m:
            continue
        q = m.group(0)
        if q not in seen:
            seen.add(q)
            result.append(q)
    return result


def cadastral_quarter_ok(cad: str, quarters: list[str], enabled: bool = True) -> bool:
    if not enabled or not quarters:
        return True
    cad_s = str(cad or "").strip()
    return any(cad_s.startswith(q + ":") for q in quarters)


def extract_snt_plot_number(address_or_row: Any) -> str:
    """
    Извлекает номер участка из адресов СНТ:
    № 860, участок №860, земельный участок № 1309, д. 236, товарищество, 428.
    """
    raw = str(address_or_row or "")
    raw = re.sub(r"\b\d{2}:\d{2}:\d{3,}:\d+\b", " ", raw)
    t = normalize_address_markers(raw).replace("ё", "е")

    pattern_value = r"([0-9]+[а-яa-z]?(?:\s*[-/]\s*[0-9а-яa-z]+)?)"
    patterns = [
        rf"(?:земельный\s+участок|участок|уч\.?)\s*№?\s*{pattern_value}\b",
        rf"(?<!\w)садовый\s+дом(?:ик)?\s*№?\s*{pattern_value}(?![\w/-])",
        rf"(?:уч\s*-\s*к\.?|уч-к\.?|учк)\s*№?\s*{pattern_value}\b",
        rf"(?:д\.?|дом)\s*№?\s*{pattern_value}\b",
        rf"(?:^|[\s,])№\s*{pattern_value}\b",
        rf"[,\\n]\s*{pattern_value}\s*$",
    ]
    for pat in patterns:
        m = re.search(pat, t, re.I)
        if m:
            return normalize_plot_number(m.group(1))
    return ""


def build_snt_search_addresses(city: str, name: str, plot_no: str, try_variants: bool = True) -> list[str]:
    """Варианты поиска участка СНТ. Форма организации используется как вариант запроса, но не как фильтр."""
    city = re.sub(r"\s+", " ", str(city or "")).strip()
    name = re.sub(r"\s+", " ", str(name or "")).strip().strip('"')
    plot = str(plot_no or "").strip()
    base = f"{city} {name}".strip() or name or city

    # Быстрый режим: один основной запрос. Нужен, чтобы не зависать на десятках вариантов,
    # если конкретный участок не найден.
    if not try_variants:
        return [re.sub(r"\s+", " ", f"{base} {plot}").strip()]

    forms = [
        f"{base} {plot}",
        f"{base} №{plot}",
        f"{base} № {plot}",
        f"{base} участок {plot}",
        f"{base} участок №{plot}",
        f"{base} участок № {plot}",
        f"{base} земельный участок {plot}",
        f"{base} земельный участок №{plot}",
        f"{base} земельный участок № {plot}",
        f"{base} уч {plot}",
        f"{base} уч. №{plot}",
        f"{base} д {plot}",
        f"{base} д. {plot}",
        f"{base} дом {plot}",
    ]
    for org in ["СНТ", "СТ", "ДНТ", "ДСК"]:
        forms.extend([
            f"{city} {org} {name} {plot}".strip(),
            f"{city} {org} {name} участок {plot}".strip(),
            f"{city} {org} {name} №{plot}".strip(),
        ])
    result: list[str] = []
    seen: set[str] = set()
    for v in forms:
        v = re.sub(r"\s+", " ", v).strip()
        key = normalize_text(v)
        if v and key not in seen:
            seen.add(key)
            result.append(v)
    return result


def snt_candidate_match_reason(row_text: str, cad: str, *, city: str, name: str, plot_no: str, quarters: list[str]) -> tuple[bool, str]:
    row_compact = compact_text(row_text)
    reasons: list[str] = []

    city_key = compact_text(city)
    if city_key and not settlement_matches(city, row_text):
        reasons.append("населённый пункт не совпал")

    name_key = compact_text(name)
    if name_key and name_key not in row_compact:
        reasons.append("название не найдено")

    if quarters and not cadastral_quarter_ok(cad, quarters, enabled=True):
        reasons.append("кадастровый квартал не совпал")

    expected_plot = normalize_plot_number(plot_no)
    found_plot = extract_snt_plot_number(row_text)
    if expected_plot:
        if not found_plot:
            reasons.append("номер участка не найден в адресе")
        elif found_plot != expected_plot:
            reasons.append(f"номер участка не совпал: найден {found_plot}")

    if reasons:
        return False, "; ".join(reasons)
    return True, "город/название/квартал/номер участка совпали"



# GSK is a separate task type using the tested quiet land/building pipeline.
# Do not change the СНТ number extraction or its address variants.
GSK_ORG_RE = r"(?:гск|гк|гпк|пгск|пгк|агк|гаражно[-\s]+строительн\w*\s+(?:кооператив\w*|кооп\.?)|гаражн\w*\s+(?:потребительск\w*\s+)?(?:кооператив\w*|товариществ\w*)|потребительск\w*\s+гаражн\w*\s+(?:кооператив\w*|товариществ\w*|обществ\w*))"
GSK_NUMBER_RE = r"([0-9]+[а-яa-z]?(?:\s*[-/]\s*[0-9а-яa-z]+)?)"


def gsk_name_key(name: str) -> str:
    name = normalize_text(name)
    name = re.sub(rf"^{GSK_ORG_RE}(?!\w)\s*", "", name)
    return name.strip(" «»\"'.,").strip()


def gsk_candidate_match_reason(row_text: str, cad: str, *, city: str, name: str,
                               plot_no: str, quarters: list[str]) -> tuple[bool, str]:
    text = normalize_address_markers(re.sub(r"\b\d{2}:\d{2}:\d{3,}:\d+\b", " ", str(row_text)))
    key = gsk_name_key(name)
    reasons = []
    city_text = re.sub(rf"(?<!\w){GSK_ORG_RE}(?!\w)", ",", text, count=1)
    if not city or not settlement_matches(city, city_text):
        reasons.append("населённый пункт не совпал")
    if quarters and not cadastral_quarter_ok(cad, quarters):
        reasons.append("кадастровый квартал не совпал")
    # Match the organization name as a full token sequence, not a substring.
    # Require a garage organization marker; an identically named СНТ is not a GSK.
    org = re.search(rf"(?<!\w){GSK_ORG_RE}(?!\w)", text)
    name_pattern = r"""[\s«"'„]*""" + re.escape(key).replace(r"\ ", r"\s+") + r"(?![\w/-])"
    match = re.match(name_pattern, text[org.end():]) if org and key else None
    if not match:
        reasons.append("гаражный кооператив не подтверждён")
    else:
        # Prefer the explicit garage number to a preceding street-house number.
        # Only accept a single unambiguous number, not a prefix of a longer one.
        tail = text[org.end() + match.end():].strip(" «»\"'.,")
        # A longer organization name is not the selected organization.
        if tail and not re.match(r"(?:№|\d|гараж(?:ный\s+бокс)?\b|бокс\b|помещение\b|пом\.?|земельный\s+участок\b|участок\b|уч\.?|д\.?|дом\b)", tail):
            return False, "название кооператива не совпало"
        explicit = re.findall(rf"(?<!\w)(?:гараж|бокс|гаражный\s+бокс|помещение|пом\.?)\s*№?\s*{GSK_NUMBER_RE}(?![\w/-])", tail)
        if not explicit:
            explicit = re.findall(rf"(?<!\w)(?:земельный\s+участок|участок|уч\.?|д\.?|дом)\s*№?\s*{GSK_NUMBER_RE}(?![\w/-])", tail)
        if not explicit:
            bare = re.fullmatch(rf"\s*№?\s*{GSK_NUMBER_RE}\s*", tail)
            explicit = [bare.group(1)] if bare else []
        numbers = {normalize_plot_number(v) for v in explicit if normalize_plot_number(v)}
        if not numbers:
            reasons.append("номер гаража не найден в адресе")
        elif numbers != {normalize_plot_number(plot_no)}:
            reasons.append("номер гаража не совпал или неоднозначен")
    return (False, "; ".join(reasons)) if reasons else (True, "город/кооператив/квартал/номер гаража совпали")


def build_gsk_search_addresses(city: str, name: str, number: str, try_variants: bool = False) -> list[str]:
    key = re.sub(rf"^{GSK_ORG_RE}(?!\w)\s*", "", name.strip(), flags=re.I).strip(" «»\"'.,").strip()
    base = f"{city} {name} {number}".strip()
    if not try_variants:
        return [base]
    forms = [base, f"{city} {name} гараж {number}", f"{city} {name} гараж №{number}",
             f"{city} {name} бокс {number}", f"{city} {name} бокс №{number}"]
    for org in ("ГСК", "ГК", "гаражный кооператив", "гаражно-строительный кооператив"):
        forms.extend((f"{city} {org} {key} {number}", f"{city} {org} {key} гараж {number}"))
    return list(dict.fromkeys(re.sub(r"\s+", " ", v).strip() for v in forms))


def gsk_worker_config(base: dict[str, Any], settings: dict[str, Any]) -> dict[str, Any]:
    """Transient mapping only; never overwrite saved СНТ/ОСС preferences."""
    cfg = dict(base)
    cfg.update({
        "parser_mode": "snt", "_gsk_mode": True, "snt_quiet_api_mode": True,
        "snt_city": str(settings.get("city") or "").strip(),
        "snt_name": str(settings.get("name") or "").strip(),
        "snt_cadastral_quarters": str(settings.get("quarters") or ""),
        "start_flat": int(settings.get("start") or 1), "end_flat": int(settings.get("end") or 1),
        "extra_unit_numbers": str(settings.get("extra") or ""),
        "manual_unit_numbers": str(settings.get("manual") or ""),
        "manual_unit_file_path": "", "search_numbered_units": bool(settings.get("range", True)),
        "output_path": str(settings.get("output") or "output/gsk/result.xlsx"),
        "snt_template_path": "template_snt.xlsx", "collect_cadastral_only": False,
        "auto_output_filename": bool(settings.get("auto", True)),
        "resume_enabled": bool(settings.get("resume", True)),
        "skip_done_units": True, "skip_done_cadastrals": True, "snt_append_existing": bool(settings.get("resume", True)),
        "snt_include_actual": bool(settings.get("actual", True)),
        "snt_include_redeemed": bool(settings.get("inactive", True)),
        "snt_write_buildings": True, "snt_write_not_found": True,
        "snt_try_address_variants": bool(settings.get("variants", False)),
        "snt_recheck_not_found": False, "snt_only_land": False,
        "pause_preset": settings.get("preset") if settings.get("preset") in SPEED_PRESETS else "Обычно",
        "snt_quiet_api_interval_seconds": 3, "snt_quiet_limit_initial_seconds": 600,
        "snt_quiet_limit_repeat_seconds": 120,
    })
    cfg["pause_min_seconds"], cfg["pause_max_seconds"] = SPEED_PRESETS[cfg["pause_preset"]]
    return cfg


def is_land_object(object_type: str) -> bool:
    t = normalize_text(object_type)
    return "земель" in t or "участ" in t


def card_field(text: str, label: str, extra: str | None = None) -> str:
    return find_line_value(split_lines(text), label, extra_label_part=extra)


def snt_permitted_use_from_text(text: str) -> str:
    """Read VRI without accidentally returning the next field heading."""
    lines = split_lines(text)
    label = "вид разрешенного использования"
    for i, line in enumerate(lines):
        normalized = normalize_text(line)
        end = i
        if normalized == "вид разрешенного" and i + 1 < len(lines) and normalize_text(lines[i + 1]).startswith("использования"):
            end = i + 1
            tail = re.sub(r"^использования\s*[:—-]?\s*", "", lines[end], flags=re.I).strip()
        elif normalized == label or normalized.startswith(label + ":"):
            tail = line[len(label):].strip(" :—-")
        else:
            continue
        value = tail or (lines[end + 1] if end + 1 < len(lines) else "")
        if normalize_text(value).startswith(("кадастровая стоимость", "дата определения", "дата внесения", "категория земель", "вид, номер", "сведения о", "характеристики объекта", "общая информация")):
            return ""
        return value
    return ""


def clean_unit_number(value: Any) -> str:
    """
    Очищает номер помещения: 'кв № 9А' -> '9А', 'пом. 12/1' -> '12/1'.
    Случайные слова без цифр не считаем номером.
    """
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    s = str(value or "").strip()
    if not s:
        return ""
    s = s.replace("№", " № ")
    s = re.sub(r"(?i)^\s*(?:кв\.?|квартира|пом\.?|помещение|офис|каб\.?|комната|№)\s*", "", s)
    s = re.sub(r"\s+", "", s)
    s = s.strip(" ,.;:")
    if not s:
        return ""
    # Номер должен содержать цифру. Это защищает от случайных слов из файлов.
    if not re.search(r"\d", s):
        return ""
    compound = normalize_compound_unit(s)
    if compound:
        return compound
    # Разрешаем типичные форматы: 1, 3А, 12/1, 2-Н, 15Б.
    if not re.fullmatch(r"[0-9A-Za-zА-Яа-яЁё/_\\-]+", s):
        return ""
    return s.upper()


def parse_extra_unit_numbers(value: Any) -> list[str]:
    """
    Разбирает номера помещений из свободного текста.

    Поддерживает формы:
    1 2 3 4 5 15 29
    1, 2, 3, 4, 5, 15, 29
    1; 2; 3; 4; 5; 15; 29
    1\\n2\\n3
    кв 1, кв 2, квартира 3А, пом. 4
    """
    raw = str(value or "")
    raw = raw.replace("\r\n", "\n").replace("\r", "\n")
    # Вставляем пробел после маркеров, если пользователь написал слитно: кв1, пом3А, №5.
    raw = re.sub(r"(?i)\b(кв|квартира|пом|помещение|офис|каб|комната)\.?\s*№?\s*([0-9])", r"\1 \2", raw)
    raw = re.sub(r"№\s*([0-9])", r" \1", raw)

    # Разделители: запятая, точка с запятой, новая строка, табуляция, обычный пробел.
    parts = re.split(r"[\s,;]+", raw)

    result: list[str] = []
    seen: set[str] = set()
    for part in parts:
        cleaned = clean_unit_number(part)
        if not cleaned:
            continue
        key = cleaned.upper()
        if key not in seen:
            seen.add(key)
            result.append(cleaned)
    return result


def read_manual_units_from_file(path_value: Any) -> list[str]:
    """
    Читает ручную очередь из файла:
    - txt/csv — весь текст;
    - xlsx/xlsm — все видимые ячейки всех листов;
    - docx — таблицы и абзацы.
    Структура не важна: строка, столбик, через пробел/запятую/точку с запятой.
    """
    path_str = str(path_value or "").strip().strip('"')
    if not path_str:
        return []
    path = Path(path_str)
    if not path.exists():
        return []

    ext = path.suffix.lower()
    chunks: list[str] = []

    if ext in [".txt", ".csv"]:
        try:
            chunks.append(path.read_text(encoding="utf-8"))
        except UnicodeDecodeError:
            chunks.append(path.read_text(encoding="cp1251", errors="ignore"))
    elif ext in [".xlsx", ".xlsm", ".xltx", ".xltm"]:
        from openpyxl import load_workbook
        wb = load_workbook(path, data_only=True, read_only=True)
        for ws in wb.worksheets:
            for row in ws.iter_rows(values_only=True):
                for value in row:
                    if value is not None:
                        chunks.append(str(value))
        try:
            wb.close()
        except Exception:
            pass
    elif ext == ".docx":
        try:
            from docx import Document
        except Exception as e:
            raise RuntimeError("Для чтения .docx нужен пакет python-docx. Для source-версии запустите 00_SETUP.bat; для EXE-версии скачайте свежий rosreestr_parser.zip из Releases.") from e
        doc = Document(str(path))
        for table in doc.tables:
            for row in table.rows:
                for cell in row.cells:
                    if cell.text.strip():
                        chunks.append(cell.text)
        for p in doc.paragraphs:
            if p.text.strip():
                chunks.append(p.text)
    else:
        raise RuntimeError(f"Формат файла ручной очереди не поддержан: {ext}. Поддерживаются .txt/.csv/.xlsx/.xlsm/.docx")

    return parse_extra_unit_numbers("\n".join(chunks))




CADASTRAL_NUMBER_RE = re.compile(r"\b\d{2}:\d{2}:\d{3,}:\d+\b")


def clean_cadastral_number(value: Any) -> str:
    """Достаёт первый кадастровый номер из значения ячейки/текста."""
    m = CADASTRAL_NUMBER_RE.search(str(value or ""))
    return m.group(0) if m else ""


def _header_has_any(header: Any, words: list[str]) -> bool:
    h = normalize_text(header)
    return any(w in h for w in words)


def _guess_unit_from_row(row: tuple[Any, ...], unit_col: int | None = None) -> str:
    """Пытается взять номер помещения из строки Excel-очереди."""
    if unit_col is not None and 0 <= unit_col < len(row):
        direct = clean_unit_number(row[unit_col])
        if direct:
            return direct
        from_addr = extract_flat_no(str(row[unit_col] or ""))
        if from_addr:
            return from_addr

    # Сначала адресные значения вида "кв. 37".
    for value in row:
        if clean_cadastral_number(value):
            continue
        from_addr = extract_flat_no(str(value or ""))
        if from_addr:
            return from_addr

    # Затем простая двухколоночная очередь: квартира | кадастровый номер или наоборот.
    non_cad_values = [v for v in row if str(v or "").strip() and not clean_cadastral_number(v)]
    for value in non_cad_values[:3]:
        cleaned = clean_unit_number(value)
        if cleaned:
            return cleaned
    return ""


def read_cadastral_queue_from_file(path_value: Any) -> list[CadastralQueueItem]:
    """
    Читает очередь для МКД по готовому списку кадастровых номеров.

    Поддерживаемый основной формат Excel:
    - колонка с номером помещения/квартиры;
    - колонка с кадастровым номером.

    Если заголовки не распознаны, допускается простой чистый лист:
    квартира | кадастровый номер
    или
    кадастровый номер | квартира.
    """
    path_str = str(path_value or "").strip().strip('"')
    if not path_str:
        return []
    path = Path(path_str)
    if not path.exists():
        raise RuntimeError(f"Файл списка кадастровых номеров не найден: {path}")
    ext = path.suffix.lower()
    items: list[CadastralQueueItem] = []
    seen: set[str] = set()

    def add_item(unit_no: str, cad: str, sheet: str = "", row_no: int = 0, note: str = "") -> None:
        cad_clean = clean_cadastral_number(cad)
        if not cad_clean:
            return
        if cad_clean in seen:
            return
        seen.add(cad_clean)
        items.append(CadastralQueueItem(unit_no=clean_unit_number(unit_no) or str(unit_no or "").strip() or ".", cadastral_number=cad_clean, sheet=sheet, row_no=row_no, source_note=note))

    if ext in [".xlsx", ".xlsm", ".xltx", ".xltm"]:
        from openpyxl import load_workbook
        wb = load_workbook(path, data_only=True, read_only=True)
        try:
            for ws in wb.worksheets:
                header_row_idx: int | None = None
                cad_col: int | None = None
                unit_col: int | None = None
                rows_cache: list[tuple[Any, ...]] = []
                for row in ws.iter_rows(values_only=True):
                    rows_cache.append(tuple(row or ()))
                for r_idx, row in enumerate(rows_cache[:15], start=1):
                    headers = [normalize_text(v) for v in row]
                    for c_idx, header in enumerate(headers):
                        if not header:
                            continue
                        if cad_col is None and ("кадастр" in header or header in {"кн", "кад номер", "кад. номер"}):
                            cad_col = c_idx
                            header_row_idx = r_idx
                        if unit_col is None and _header_has_any(header, ["номер помещения", "номер квартиры", "квартира", "помещение", "кв.", "кв"]):
                            unit_col = c_idx
                            header_row_idx = r_idx
                    if cad_col is not None:
                        break

                start_idx = header_row_idx if header_row_idx is not None else 0
                for r_idx, row in enumerate(rows_cache[start_idx:], start=start_idx + 1):
                    cad = ""
                    if cad_col is not None and cad_col < len(row):
                        cad = clean_cadastral_number(row[cad_col])
                    if not cad:
                        for value in row:
                            cad = clean_cadastral_number(value)
                            if cad:
                                break
                    if not cad:
                        continue
                    unit_no = _guess_unit_from_row(row, unit_col)
                    add_item(unit_no, cad, ws.title, r_idx)
        finally:
            try:
                wb.close()
            except Exception:
                pass
    elif ext in [".txt", ".csv"]:
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            text = path.read_text(encoding="cp1251", errors="ignore")
        for r_idx, line in enumerate(text.splitlines(), start=1):
            cad = clean_cadastral_number(line)
            if not cad:
                continue
            line_without_cad = CADASTRAL_NUMBER_RE.sub(" ", line)
            unit_no = _guess_unit_from_row(tuple(re.split(r"[;,	 ]+", line_without_cad)))
            add_item(unit_no, cad, path.name, r_idx)
    else:
        raise RuntimeError(f"Формат файла списка КН не поддержан: {ext}. Поддерживаются .xlsx/.xlsm/.txt/.csv")

    return items


def cadastral_queue_preview_text(path: Path | str, max_items: int = 80) -> str:
    # Проверка файла списка КН: сводка + реальные проблемные места.
    #
    # Нормальные варианты:
    # 1) только кадастровые номера;
    # 2) кадастровые номера + номера квартир/помещений.
    #
    # Поэтому отсутствие номера помещения НЕ считается проблемой.
    p = Path(path)
    cad_re = re.compile(r"\b\d{2}:\d{2}:\d{3,}:\d+\b")

    def cell_text(value) -> str:
        if value is None:
            return ""
        try:
            if hasattr(value, "strftime"):
                return value.strftime("%d.%m.%Y")
        except Exception:
            pass
        return str(value).strip()

    def find_cad(value) -> str:
        m = cad_re.search(str(value or ""))
        return m.group(0) if m else ""

    def norm_header(value) -> str:
        return normalize_text(value)

    def looks_like_unit_header(value) -> bool:
        n = norm_header(value)
        if not n or "кадастр" in n:
            return False
        return (
            ("номер" in n and ("помещ" in n or "кварт" in n or "объект" in n))
            or n in {"квартира", "кв", "помещение", "пом", "номер квартиры", "номер помещения"}
        )

    def looks_like_cad_header(value) -> bool:
        return "кадастр" in norm_header(value)

    def is_real_unit(value) -> bool:
        raw = str(value or "").strip()
        if not raw or raw == ".":
            return False
        # owner:2, Sheet1:15, Лист1:20 — служебный источник, не номер квартиры.
        if re.fullmatch(r"(?i)[a-zа-яё0-9 _.-]{1,40}:\d{1,7}", raw):
            return False
        if cad_re.search(raw):
            return False
        cleaned = clean_unit_number(raw)
        if not cleaned or cleaned == ".":
            return False
        return bool(re.search(r"\d", cleaned))

    def norm_unit(value) -> str:
        return clean_unit_number(value or "")

    def short_list(values: list[str], limit: int = 40) -> str:
        vals = [str(v) for v in values if str(v).strip()]
        if not vals:
            return "нет"
        head = vals[:limit]
        suffix = "" if len(vals) <= limit else f" ... ещё {len(vals) - limit}"
        return ", ".join(head) + suffix

    raw_rows: list[dict[str, str]] = []
    units_without_cad: list[str] = []

    if not p.exists():
        raise RuntimeError(f"Файл не найден: {p}")

    suffix = p.suffix.lower()

    if suffix in {".xlsx", ".xlsm", ".xltx", ".xltm"}:
        from openpyxl import load_workbook
        wb = load_workbook(p, data_only=True, read_only=True)

        for ws in wb.worksheets:
            rows = list(ws.iter_rows(values_only=True))
            if not rows:
                continue

            header_idx = None
            unit_col = None
            cad_col = None

            for i, row in enumerate(rows[:30]):
                for c, val in enumerate(row):
                    if unit_col is None and looks_like_unit_header(val):
                        unit_col = c
                    if cad_col is None and looks_like_cad_header(val):
                        cad_col = c
                if cad_col is not None or unit_col is not None:
                    header_idx = i
                    if cad_col is not None:
                        break

            start_row = (header_idx + 1) if header_idx is not None else 0

            for row in rows[start_row:]:
                values = [cell_text(v) for v in row]
                if not any(values):
                    continue

                cad = ""
                if cad_col is not None and cad_col < len(values):
                    cad = find_cad(values[cad_col])
                if not cad:
                    cad = find_cad(" ".join(values))

                unit_raw = ""
                if unit_col is not None and unit_col < len(values):
                    unit_raw = values[unit_col]
                elif cad_col is not None:
                    for i, value in enumerate(values):
                        if i == cad_col:
                            continue
                        if is_real_unit(value):
                            unit_raw = value
                            break

                unit = norm_unit(unit_raw) if is_real_unit(unit_raw) else ""

                if cad:
                    raw_rows.append({"cad": clean_cadastral_number(cad), "unit": unit})
                elif unit:
                    # Это реальная проблема: номер помещения указан, а КН нет.
                    units_without_cad.append(unit)

    else:
        text = p.read_text(encoding="utf-8", errors="ignore")
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            cad = find_cad(line)
            unit = ""
            if cad:
                rest = line.replace(cad, " ")
                parts = [x.strip(" ,;|\t") for x in re.split(r"[;,\t|]+|\s{2,}", rest) if x.strip(" ,;|\t")]
                for part in parts:
                    if is_real_unit(part):
                        unit = norm_unit(part)
                        break
                raw_rows.append({"cad": clean_cadastral_number(cad), "unit": unit})
            else:
                if is_real_unit(line):
                    units_without_cad.append(norm_unit(line))

    # Уникализируем по КН, чтобы строки собственников не раздували очередь.
    by_cad: dict[str, dict[str, str]] = {}
    duplicate_cads_source: set[str] = set()
    for row in raw_rows:
        cad = row.get("cad") or ""
        unit = row.get("unit") or ""
        if not cad:
            continue
        if cad in by_cad:
            duplicate_cads_source.add(cad)
            if not by_cad[cad].get("unit") and unit:
                by_cad[cad]["unit"] = unit
        else:
            by_cad[cad] = {"cad": cad, "unit": unit}

    queue_rows = list(by_cad.values())
    cads = [r["cad"] for r in queue_rows if r.get("cad")]
    units = [r["unit"] for r in queue_rows if r.get("unit")]

    unit_to_cads: dict[str, set[str]] = {}
    for row in queue_rows:
        if row.get("unit") and row.get("cad"):
            unit_to_cads.setdefault(row["unit"], set()).add(row["cad"])

    units_with_multiple_cads = sorted(
        [unit for unit, vals in unit_to_cads.items() if len(vals) > 1],
        key=lambda x: (len(x), x),
    )

    missing_numeric_units: list[str] = []
    numeric_units: list[int] = []
    for u in set(units):
        if re.fullmatch(r"\d+", str(u)):
            try:
                numeric_units.append(int(u))
            except Exception:
                pass
    if len(numeric_units) >= 3:
        lo, hi = min(numeric_units), max(numeric_units)
        existing = set(numeric_units)
        if 0 < hi - lo <= 1000:
            missing_numeric_units = [str(x) for x in range(lo, hi + 1) if x not in existing]

    lines: list[str] = []
    lines.append("Проверка файла списка кадастровых номеров")
    lines.append("")
    lines.append(f"Файл: {p}")
    lines.append("")
    lines.append("Сводка:")
    lines.append(f"- строк очереди к обработке: {len(queue_rows)}")
    lines.append(f"- кадастровых номеров: {len(set(cads))}")

    if units:
        lines.append(f"- номеров помещений: {len(set(units))}")
        lines.append("- распознанный формат: кадастровый номер + номер помещения")
    else:
        lines.append("- номеров помещений: не обнаружены")
        lines.append("- распознанный формат: только кадастровые номера")
        lines.append("  Это допустимо: парсер будет искать по КН. Номер помещения можно будет проверить или заполнить вручную при необходимости.")

    lines.append("")

    problems: list[tuple[str, str]] = []

    if units_without_cad:
        problems.append((
            "Строки, где номер помещения есть, а КН пустой",
            short_list(sorted(set(units_without_cad), key=lambda x: (len(x), x))),
        ))

    if units_with_multiple_cads:
        details = []
        for unit in units_with_multiple_cads[:40]:
            vals = sorted(unit_to_cads.get(unit, set()))
            details.append(f"{unit}: {', '.join(vals[:5])}" + (f" ... ещё {len(vals)-5}" if len(vals) > 5 else ""))
        if len(units_with_multiple_cads) > 40:
            details.append(f"... ещё {len(units_with_multiple_cads) - 40}")
        problems.append(("Один номер помещения связан с несколькими КН", "\n  " + "\n  ".join(details)))

    if missing_numeric_units:
        problems.append((
            f"В числовом диапазоне помещений {min(numeric_units)}–{max(numeric_units)} отсутствуют номера",
            short_list(missing_numeric_units),
        ))

    lines.append("Проблемные моменты:")
    if problems:
        for title, body in problems:
            lines.append(f"- {title}:")
            lines.append(f"  {body}")
    else:
        lines.append("- Проблем не найдено.")

    lines.append("")
    lines.append("Для запуска режима нажмите «Включить режим списка КН», выберите итоговый Excel и нажмите «Старт».")

    return "\n".join(lines)

def merge_unit_lists(*lists: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for items in lists:
        for item in items:
            cleaned = clean_unit_number(item)
            if not cleaned:
                continue
            key = cleaned.upper()
            if key not in seen:
                seen.add(key)
                result.append(cleaned)
    return result


def unit_sort_key(unit: str) -> tuple[int, int, str]:
    """
    Сортировка дополнительных номеров:
    9А идёт после 9, 15Б после 15, Н1 — в конец.
    """
    u = clean_unit_number(unit)
    m = re.match(r"^(\d+)(.*)$", u, flags=re.I)
    if m:
        num = int(m.group(1))
        suffix = m.group(2) or ""
        return (0, num, suffix)
    return (1, 10**9, u)


def build_unit_queue(start_flat: int, end_flat: int, extra_numbers: Any = "") -> list[str]:
    """
    Строит очередь обработки:
    диапазон 1..10 + дополнительные 9А, 9Б => 1,2,...,9,9А,9Б,10.
    Дубли убираются без изменения смысла номеров.
    """
    queue: list[str] = []
    seen: set[str] = set()

    def add(value: Any) -> None:
        cleaned = clean_unit_number(value)
        if not cleaned:
            return
        key = cleaned.upper()
        if key not in seen:
            seen.add(key)
            queue.append(cleaned)

    extras = parse_extra_unit_numbers(extra_numbers)
    by_base: dict[int, list[str]] = {}
    tail: list[str] = []
    for extra in extras:
        m = re.match(r"^(\d+)(.*)$", extra, flags=re.I)
        if m:
            base = int(m.group(1))
            if start_flat <= base <= end_flat:
                by_base.setdefault(base, []).append(extra)
            else:
                tail.append(extra)
        else:
            tail.append(extra)

    if end_flat >= start_flat:
        for num in range(start_flat, end_flat + 1):
            add(str(num))
            for extra in sorted(by_base.get(num, []), key=unit_sort_key):
                # Не добавляем "9" второй раз, если его указали в дополнительных.
                if clean_unit_number(extra) != str(num):
                    add(extra)

    for extra in sorted(tail, key=unit_sort_key):
        add(extra)

    return queue


def build_full_unit_queue(
    start_flat: int,
    end_flat: int,
    extra_numbers: Any = "",
    manual_numbers: Any = "",
    manual_file_path: Any = "",
    *,
    include_range: bool = True,
) -> list[str]:
    """
    Итоговая очередь:
    - если include_range=True: диапазон + доп. номера;
    - затем ручная очередь из поля и файла, без дублей.
    Если диапазон выключен, можно использовать только ручную очередь.
    """
    queue = build_unit_queue(start_flat, end_flat, extra_numbers) if include_range else []
    manual_from_text = parse_extra_unit_numbers(manual_numbers)
    manual_from_file = read_manual_units_from_file(manual_file_path)
    return merge_unit_lists(queue, manual_from_text, manual_from_file)


def address_matches(
    search_address: str,
    result_address: str,
    expected_flat: str | None = None,
    *,
    strict_street: bool = False,
    strict_house: bool = True,
    allow_unit_without_marker: bool = False,
) -> bool:
    """
    Точное практическое совпадение: номер помещения должен совпасть.
    Дом и улица проверяются по настройкам строгости.
    """
    q_flat = extract_flat_no(search_address)
    r_flat = extract_flat_no(result_address)
    expected_flat_norm = str(expected_flat or q_flat or "").strip().upper()
    q_house = extract_house_no(search_address)
    r_house = extract_house_no(result_address)

    # Если ищем конкретную квартиру/помещение, результат без номера помещения или с другим номером не подходит.
    # Допускаем только безопасный редкий формат Росреестра без маркера: "..., д 66, 1".
    # Голый адрес дома/участка вроде "..., ул Улица, 7" больше не считается квартирой 7.
    if expected_flat_norm:
        if not r_flat:
            if not allow_unit_without_marker:
                return False
            if not address_has_trailing_unit(result_address, expected_flat_norm, q_house):
                return False
        elif r_flat != expected_flat_norm:
            return False
    elif q_flat:
        if not r_flat or q_flat != r_flat:
            return False

    if strict_house and q_house and r_house and q_house != r_house:
        return False

    if strict_street and not street_matches(search_address, result_address, strict=True):
        return False

    if not settlement_matches(search_address, result_address):
        return False

    r_compact = compact_text(result_address)

    # Проверяем ключевые части адреса. Региональный префикс в Росреестре допускается.
    for token in important_address_tokens(search_address):
        if token and token not in r_compact:
            return False

    return True


def clean_reg_number(value: str) -> str:
    value = value or ""
    value = re.sub(r"(?i)\b(собственность|общая|долевая|совместная|право|вид|номер|дата|государственной|регистрации)\b", " ", value)
    value = value.replace("№", " ")
    value = re.sub(r"(?i)\bот\b.*$", "", value)
    value = re.sub(r"\s+", "", value)
    # Точку внутри/в конце регистрационного номера сохраняем: 26-01/...-192.3 и .2 — разные права.
    return value.strip(" ,:;№") or "."


def clean_reg_date(value: str) -> str:
    m = re.search(r"\b\d{2}\.\d{2}\.\d{4}\b", value or "")
    return m.group(0) if m else "."


def split_lines(text: str) -> list[str]:
    return [re.sub(r"\s+", " ", line).strip() for line in (text or "").splitlines() if line.strip()]


def find_line_value(lines: list[str], label: str, *, extra_label_part: str | None = None) -> str:
    """Ищет значение после строки-метки. Учитывает метки, разбитые на две строки."""
    label_n = normalize_text(label)
    extra_n = normalize_text(extra_label_part) if extra_label_part else None

    for i, line in enumerate(lines):
        ln = normalize_text(line)

        # Не ищем короткие метки как подстроки: "Этаж" не должен совпасть с "Количество этажей".
        matched_label = (
            ln == label_n
            or ln.startswith(label_n + ":")
            or (extra_n is not None and label_n in ln)
            or (label_n == "кадастровая стоимость" and ln.startswith(label_n))
        )
        if matched_label:
            j = i
            if extra_n:
                # Например: "Вид объекта" + следующая строка "недвижимости".
                for k in range(i + 1, min(i + 3, len(lines))):
                    if extra_n in normalize_text(lines[k]):
                        j = k
                        break
            # Если значение стоит в этой же строке после метки.
            tail = re.sub(re.escape(label), "", line, flags=re.I).strip(" :—-\t")
            if tail and tail != line and not extra_n and not tail.startswith("("):
                return tail
            # Иначе берём ближайшую следующую строку, которая не похожа на заголовок раздела.
            for k in range(j + 1, min(j + 5, len(lines))):
                candidate = lines[k].strip()
                c_norm = normalize_text(candidate)
                if not candidate:
                    continue
                if c_norm in {"общая информация", "характеристики объекта", "сведения о кадастровой стоимости"}:
                    continue
                if c_norm.startswith(("вид объекта", "статус объекта", "кадастровый номер", "дата присвоения")):
                    continue
                return candidate
    return ""


def parse_rights_from_text(text: str) -> list[RightInfo]:
    lines = split_lines(text)
    rights: list[RightInfo] = []

    # Берём только строки после блока прав, если блок найден. Если сайт меняет порядок — fallback по всему тексту.
    start_idx = 0
    for i, line in enumerate(lines):
        ln = normalize_text(line)
        if "вид, номер" in ln and "регистрации права" in ln:
            start_idx = i + 1
            break

    scan_lines = lines[start_idx:]
    for i, line in enumerate(scan_lines):
        ln = normalize_text(line)
        if "сведения о" in ln and "прав" not in ln and i > 0:
            break
        if "вид, номер" in ln:
            continue
        if "собствен" not in ln:
            continue

        # Каждая строка "Общая долевая собственность" / "Общая совместная собственность"
        # считается отдельной записью права. Не удаляем дубли: Росреестр часто показывает один
        # и тот же номер регистрации несколько раз — это разные собственники/доли.
        combined = " ".join(scan_lines[i : min(i + 5, len(scan_lines))])
        m = re.search(r"№\s*([^\s]+)\s*от\s*(\d{2}\.\d{2}\.\d{4})", combined, flags=re.I)
        if not m:
            # Иногда символ № может отсутствовать в innerText. Важно не терять суффиксы .2/.3.
            m = re.search(r"\b(\d{2}(?:[:\-]\d{1,2}){1,3}[0-9А-Яа-яA-Za-z:/\-.]*(?:[-/]\d+(?:\.\d+)?)+)\s+от\s*(\d{2}\.\d{2}\.\d{4})", combined, flags=re.I)
        if not m:
            continue

        reg_number = clean_reg_number(m.group(1))
        reg_date = clean_reg_date(m.group(2))

        if "совмест" in ln:
            right_type = "Общая совместная собственность" if "общ" in ln else "Совместная собственность"
        elif "общ" in ln and "долев" in ln:
            right_type = "Общая долевая собственность"
        else:
            right_type = "Собственность"

        rights.append(RightInfo(right_type=right_type, reg_number=reg_number, reg_date=reg_date))

    return rights

def detect_card_object_type(text: str, lines: list[str]) -> str:
    object_type = find_line_value(lines, "Вид объекта", extra_label_part="недвижимости")
    t = normalize_text(text)

    def explicit_type() -> str:
        if "машино-место" in t or "машино место" in t:
            return "Машино-место"
        if "земельный участок" in t:
            return "Земельный участок"
        if re.search(r"(^|\n|\s)здание(\s|\n|$)", t, re.I):
            return "Здание"
        if "помещение" in t:
            return "Помещение"
        return ""

    if not object_type:
        return explicit_type()

    # Иногда find_line_value цепляет служебную подпись, проверяем по явным словам карточки.
    ot = normalize_text(object_type)
    known = any(x in ot for x in ["земель", "участ", "здание", "помещ", "машино"])
    if not known:
        return explicit_type() or object_type

    if "машино" in ot:
        return "Машино-место"
    if "земель" in ot or "участ" in ot:
        return "Земельный участок"
    if "здание" in ot:
        return "Здание"
    if "помещ" in ot:
        return "Помещение"
    return object_type


FULL_INFO_SECTIONS = {
    normalize_text("Общая информация"),
    normalize_text("Характеристики объекта"),
    normalize_text("Сведения о кадастровой стоимости"),
    normalize_text("Ранее присвоенные номера"),
    normalize_text("Сведения о правах и ограничениях (обременениях)"),
}

FULL_INFO_LABELS = [
    "Дата обновления информации",
    "Вид объекта недвижимости",
    "Статус объекта",
    "Кадастровый номер",
    "Дата присвоения кадастрового номера",
    "Форма собственности",
    "Адрес (местоположение)",
    "Адрес",
    "Площадь, кв.м",
    "Площадь, кв. м",
    "Площадь",
    "Назначение",
    "Этаж",
    "Кадастровая стоимость (руб)",
    "Кадастровая стоимость",
    "Дата определения кадастровой стоимости",
    "Дата внесения кадастровой стоимости",
    "Дата определения",
    "Дата внесения",
    "Инвентарный номер",
    "Условный номер",
    "Категория земель",
    "Вид разрешенного использования",
    "Количество этажей",
    "Количество подземных этажей",
    "Материал наружных стен",
    "Год завершения строительства",
    "Вид, номер и дата государственной регистрации права",
    "Ограничение прав и обременение объекта недвижимости",
    "Кадастровый квартал", "Дата снятия с учета", "Дата снятия с учёта",
    "Дата прекращения существования объекта", "Год ввода в эксплуатацию", "Иной номер",
    "Родительский кадастровый номер", "Дочерние кадастровые номера",
]


def full_label_matches(lines: list[str], index: int, label: str) -> tuple[bool, int]:
    label_n = normalize_text(label)
    line_n = normalize_text(lines[index] if index < len(lines) else "")
    next_n = normalize_text(lines[index + 1] if index + 1 < len(lines) else "")
    combined_n = normalize_text((lines[index] if index < len(lines) else "") + " " + (lines[index + 1] if index + 1 < len(lines) else ""))

    if line_n == label_n:
        return True, 1
    if combined_n == label_n:
        return True, 2

    # Некоторые подписи в DOM могут быть "Кадастровая стоимость (руб)" или "Дата обновления информации: 29.12.2023".
    if line_n.startswith(label_n + ":"):
        return True, 1
    return False, 0


def is_full_section_line(line: str) -> bool:
    return normalize_text(line) in FULL_INFO_SECTIONS


def is_any_full_label_start(lines: list[str], index: int) -> bool:
    if index >= len(lines):
        return False
    for label in FULL_INFO_LABELS:
        ok, _consumed = full_label_matches(lines, index, label)
        if ok:
            return True
    return False


def add_full_field(
    result: list[tuple[str, str, str, int]],
    seen: set[tuple[str, str, str]],
    section: str,
    field: str,
    value: Any,
    order: int,
) -> int:
    value_s = str(value or "").strip()
    if not value_s or value_s == ".":
        return order
    key = (section, field, value_s)
    if key not in seen:
        result.append((section, field, value_s, order))
        seen.add(key)
        order += 1
    return order


def ensure_structured_full_fields(text: str, result: list[tuple[str, str, str, int]], seen: set[tuple[str, str, str]], order: int) -> int:
    """
    Добавляет важные поля из структурированного разбора, если общий full-разбор их не поймал.
    Особенно важно для кадастровой стоимости и объектов разных типов.
    """
    lines = split_lines(text)
    info = parse_card_text(text, fallback_flat=".", fallback_cadastral="")
    section_common = "Общая информация"
    section_char = "Характеристики объекта"
    section_cost = "Сведения о кадастровой стоимости"

    order = add_full_field(result, seen, section_common, "Вид объекта недвижимости", info.object_type, order)
    order = add_full_field(result, seen, section_common, "Статус объекта", info.status, order)
    order = add_full_field(result, seen, section_common, "Кадастровый номер", info.cadastral_number, order)
    order = add_full_field(result, seen, section_common, "Форма собственности", info.ownership_form, order)

    cad_assign_date = find_line_value(lines, "Дата присвоения", extra_label_part="кадастрового номера")
    order = add_full_field(result, seen, section_common, "Дата присвоения кадастрового номера", cad_assign_date, order)

    order = add_full_field(result, seen, section_char, "Адрес (местоположение)", info.address, order)
    order = add_full_field(result, seen, section_char, "Площадь, кв.м", info.area, order)
    order = add_full_field(result, seen, section_char, "Назначение / ВРИ / Категория", info.purpose, order)
    order = add_full_field(result, seen, section_char, "Этаж", info.floor, order)

    for label, extra in [
        ("Категория земель", None),
        ("Вид разрешенного", "использования"),
        ("Количество этажей", None),
        ("Количество подземных", "этажей"),
        ("Материал наружных стен", None),
        ("Год завершения", "строительства"),
    ]:
        value = find_line_value(lines, label, extra_label_part=extra)
        nice_label = label if extra is None else f"{label} {extra}"
        order = add_full_field(result, seen, section_char, nice_label, value, order)

    # Кадастровая стоимость — важное поле для полного парсинга.
    cost = info.cadastral_cost or find_line_value(lines, "Кадастровая стоимость", extra_label_part="руб")
    order = add_full_field(result, seen, section_cost, "Кадастровая стоимость (руб)", cost, order)
    order = add_full_field(result, seen, section_cost, "Дата определения", find_line_value(lines, "Дата определения"), order)
    order = add_full_field(result, seen, section_cost, "Дата внесения", find_line_value(lines, "Дата внесения"), order)

    for label in ["Инвентарный номер", "Условный номер"]:
        order = add_full_field(result, seen, "Ранее присвоенные номера", label, find_line_value(lines, label), order)

    return order


def extract_full_info_fields(text: str) -> list[tuple[str, str, str, int]]:
    """
    Возвращает строки полного парсинга: раздел, поле, значение, порядок.
    Это не заменяет основной разбор, а сохраняет максимум видимых сведений карточки.
    """
    lines = split_lines(text)
    result: list[tuple[str, str, str, int]] = []
    seen: set[tuple[str, str, str]] = set()
    section = ""
    i = 0
    order = 1

    while i < len(lines):
        line = lines[i]

        if is_full_section_line(line):
            section = line
            i += 1
            continue

        # Строки вида "Дата обновления информации: 29.12.2023".
        m = re.match(r"^\s*(Дата\s+обновления\s+информации)\s*:\s*(.+?)\s*$", line, flags=re.I)
        if m:
            key = (section, m.group(1), m.group(2))
            if key not in seen:
                result.append((section, m.group(1), m.group(2), order))
                seen.add(key); order += 1
            i += 1
            continue

        matched = False
        # Длинные подписи проверяем первыми.
        for label in sorted(FULL_INFO_LABELS, key=len, reverse=True):
            ok, consumed = full_label_matches(lines, i, label)
            if not ok:
                continue

            value_parts: list[str] = []
            # Если значение в этой же строке после двоеточия.
            if ":" in line and consumed == 1:
                after = line.split(":", 1)[1].strip()
                if after:
                    value_parts.append(after)

            j = i + consumed
            while j < len(lines):
                if is_full_section_line(lines[j]) or is_any_full_label_start(lines, j):
                    break
                value_parts.append(lines[j])
                j += 1

            value = " | ".join(p for p in value_parts if p).strip()
            if value:
                key = (section, label, value)
                if key not in seen:
                    result.append((section, label, value, order))
                    seen.add(key); order += 1
            i = max(j, i + consumed)
            matched = True
            break

        if matched:
            continue
        i += 1

    # Добавляем контрольные структурированные поля, если общий разбор их не поймал.
    order = ensure_structured_full_fields(text, result, seen, order)

    # Отдельно добавляем структурированные права, чтобы их было удобно фильтровать.
    for idx, right in enumerate(parse_rights_from_text(text), start=1):
        rows = [
            ("Сведения о правах и ограничениях (обременениях)", f"Право {idx}: вид", right.right_type, order),
            ("Сведения о правах и ограничениях (обременениях)", f"Право {idx}: номер регистрации", right.reg_number, order + 1),
            ("Сведения о правах и ограничениях (обременениях)", f"Право {idx}: дата регистрации", right.reg_date, order + 2),
        ]
        for section_name, field, value, ord_no in rows:
            if value and value != ".":
                key = (section_name, field, value)
                if key not in seen:
                    result.append((section_name, field, value, ord_no))
                    seen.add(key)
        order += 3

    return result


def parse_card_text(text: str, fallback_flat: str, fallback_cadastral: str = "") -> ObjectInfo:
    lines = split_lines(text)
    object_type = detect_card_object_type(text, lines)
    status = find_line_value(lines, "Статус объекта")

    # На странице в DOM иногда остаётся поисковая форма с подписью
    # "Адрес или кадастровый номер". Старый разбор мог принять текст
    # "Адрес или" за кадастровый номер. Поэтому кадастровый номер
    # считаем валидным только если он реально похож на 00:00:000000:1001.
    raw_cadastral = find_line_value(lines, "Кадастровый номер")
    cadastral_number = raw_cadastral if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", raw_cadastral or "") else ""
    if not cadastral_number and fallback_cadastral:
        cadastral_number = fallback_cadastral
    if not cadastral_number:
        cadastral_number = extract_cadastral(text)

    ownership_form = find_line_value(lines, "Форма собственности")
    address = find_line_value(lines, "Адрес (местоположение)") or find_line_value(lines, "Адрес")
    area = find_line_value(lines, "Площадь, кв.м") or find_line_value(lines, "Площадь, кв. м")
    purpose = (
        find_line_value(lines, "Назначение")
        or find_line_value(lines, "Вид разрешенного", extra_label_part="использования")
        or find_line_value(lines, "Категория земель")
    )
    floor = find_line_value(lines, "Этаж")
    cadastral_cost = find_line_value(lines, "Кадастровая стоимость", extra_label_part="руб")
    rights = parse_rights_from_text(text)

    flat_from_address = extract_flat_no(address)
    flat_no = flat_from_address or str(fallback_flat)

    return ObjectInfo(
        flat_no=flat_no,
        area=area or ".",
        cadastral_number=cadastral_number or ".",
        ownership_form=ownership_form or "",
        address=address or "",
        object_type=object_type or "",
        status=status or "",
        purpose=purpose or "",
        floor=floor or "",
        cadastral_cost=cadastral_cost or "",
        rights=rights,
        raw_text=text or "",
    )


def confirmed_card_section(text: str, expected_cad: str) -> str:
    """Return a card's details only when its own field confirms the requested KN.

    A KN in the search results, sidebar or an older open card is not evidence.
    """
    expected = clean_cadastral_number(expected_cad)
    if not expected:
        return ""
    lines = split_lines(text)
    headings = [
        i for i, line in enumerate(lines)
        if normalize_text(line) in {"общая информация", "сведения об объекте"}
    ]
    for start in reversed(headings):
        end = next(
            (i for i in range(start + 1, len(lines))
             if normalize_text(lines[i]) in {
                 "характеристики объекта", "общая информация", "сведения об объекте",
                 "сведения о правах и ограничениях (обременениях)",
             }),
            len(lines),
        )
        # The identity fields live in the compact "Общая информация" section.
        identity = lines[start + 1:min(end, start + 32)]
        cad = find_line_value(identity, "Кадастровый номер")
        status = find_line_value(identity, "Статус объекта")
        if cad and status and status != ".":
            # Do not fall back to an older card when a different card is visible.
            return "\n".join(lines[start:]) if cad == expected else ""
    return ""


def has_registered_ownership(info: ObjectInfo) -> bool:
    """A real ownership registration, not a blank placeholder."""
    return any(
        "собствен" in normalize_text(right.right_type)
        and bool(re.search(r"\d", str(right.reg_number or "")))
        and str(right.reg_number or "").strip() not in {"", ".", "-"}
        for right in info.rights
    )


def choose_oss_current_card(cards: list[ObjectInfo]) -> tuple[ObjectInfo | None, str]:
    """Pick a unique current card; never guess between equal current rights."""
    current = [
        card for card in cards
        if normalize_text(card.status).startswith("актуаль")
    ]
    if len(current) == 1:
        return current[0], "единственный подтверждённый актуальный объект"
    if len(current) > 1:
        with_rights = [card for card in current if has_registered_ownership(card)]
        if len(with_rights) == 1:
            return with_rights[0], "из актуальных объектов только у этого есть зарегистрированное право собственности"
        return None, "несколько актуальных объектов; по сведениям о собственности нельзя выбрать один"
    return None, "ни одна проверенная карточка не имеет подтверждённого статуса «Актуально»"


def municipal_value(ownership_form: str) -> str:
    form = normalize_text(ownership_form)
    if "муницип" in form or "государ" in form:
        return "да"
    return ""


def is_building_or_land(object_type: str) -> bool:
    """Здание и земельный участок не пишем в основной лист собственников."""
    t = normalize_text(object_type)
    return "земель" in t or "участ" in t or "здание" in t


def aux_purpose_value(info: ObjectInfo) -> str:
    """Для вспомогательного листа: назначение здания или ВРИ/категория участка, если удалось распарсить."""
    return info.purpose or ""



# ----------------------------- experimental quiet transport -----------------------------
QUIET_ORIGIN = "https://lk.rosreestr.ru"
QUIET_SEARCH_PATH = "/account-back/address/search"
QUIET_CARD_PATH = "/account-back/on"
QUIET_MIN_INTERVAL_SECONDS = 2.0
QUIET_API_PRESETS = {"Быстро": 2.0, "Обычно": 3.0, "Медленно": 5.0}
QUIET_LIMIT_INITIAL_MIN = 600.0
QUIET_LIMIT_REPEAT_MIN = 120.0


def quiet_seconds(value: Any, default: float, minimum: float) -> float:
    try:
        seconds = float(value)
        if not math.isfinite(seconds):
            return default
        return max(minimum, seconds)
    except (ValueError, TypeError, OverflowError):
        return default


def quiet_api_interval(cfg: dict[str, Any]) -> float:
    preset = str(cfg.get("pause_preset") or "Обычно")
    if preset in QUIET_API_PRESETS:
        return QUIET_API_PRESETS[preset]
    key = "snt_quiet_api_interval_seconds" if cfg.get("parser_mode") == "snt" else "quiet_api_interval_seconds"
    return quiet_seconds(cfg.get(key), 3.0, QUIET_MIN_INTERVAL_SECONDS)


def quiet_limit_delay(cfg: dict[str, Any], hits: int, retry_after: int | None) -> float:
    prefix = "snt_" if cfg.get("parser_mode") == "snt" else ""
    if hits == 1:
        delay = quiet_seconds(cfg.get(prefix + "quiet_limit_initial_seconds"), 600.0, QUIET_LIMIT_INITIAL_MIN)
    else:
        delay = quiet_seconds(cfg.get(prefix + "quiet_limit_repeat_seconds"), 120.0, QUIET_LIMIT_REPEAT_MIN)
    return max(delay, retry_after or 0)


class QuietLimitWait:
    """One optional manual check within the original monotonic waiting period."""

    def __init__(self, delay: float, retry_after: int | None, interval: float):
        now = time.monotonic()
        self.deadline = now + delay
        self.not_before = now + max(interval, retry_after or 0)
        self._lock = threading.Lock()
        self.used = False
        self.pending = False

    def snapshot(self) -> tuple[int, bool]:
        with self._lock:
            now = time.monotonic()
            return (max(0, math.ceil(self.deadline - now)),
                    not self.used and self.not_before <= now < self.deadline)

    def request(self) -> bool:
        with self._lock:
            now = time.monotonic()
            if self.used or not self.not_before <= now < self.deadline:
                return False
            self.used = self.pending = True
            return True

    def consume(self) -> bool:
        with self._lock:
            pending = self.pending
            self.pending = False
            return pending and time.monotonic() < self.deadline

    def extend_for_server(self, retry_after: int | None) -> None:
        with self._lock:
            if retry_after is not None:
                self.deadline = max(self.deadline, time.monotonic() + retry_after)


class QuietApiStats:
    """Per-run aggregates only; never retain raw requests, identifiers or headers."""

    def __init__(self) -> None:
        self.started = time.monotonic()
        self.queue_started: float | None = None
        self.queue_finished: float | None = None
        self.calls = {"GET": 0, "POST": 0}
        self.ok = {"GET": 0, "POST": 0}
        self.duration = {"GET": 0.0, "POST": 0.0}
        self.minimum: float | None = None
        self.maximum = 0.0
        self.automatic_retries = 0
        self.waits = {"pace": 0.0, "unit": 0.0, "limit": 0.0, "transient": 0.0, "manual": 0.0}

    def record_request(self, path: str, duration: float, *, ok: bool, auto_retry: bool) -> None:
        method = "GET" if path == QUIET_SEARCH_PATH else "POST"
        duration = max(0.0, duration)
        self.calls[method] += 1
        self.ok[method] += int(ok)
        self.duration[method] += duration
        self.minimum = duration if self.minimum is None else min(self.minimum, duration)
        self.maximum = max(self.maximum, duration)
        self.automatic_retries += int(auto_retry)

    def summary(self, completed: int, now: float | None = None) -> dict[str, Any]:
        now = time.monotonic() if now is None else now
        start = self.queue_started if self.queue_started is not None else self.started
        end = self.queue_finished if self.queue_finished is not None else now
        queue_time = max(0.0, end - start)
        elapsed = max(0.0, now - self.started)
        total = sum(self.calls.values())
        request_time = sum(self.duration.values())
        programmed = self.waits["pace"] + self.waits["unit"]
        recovery = self.waits["limit"] + self.waits["transient"]
        active = max(0.0, queue_time - programmed - recovery - self.waits["manual"])
        avg = lambda v, n: round(v / n, 2) if n else 0
        return {
            "=== Производительность API (текущий запуск) ===": "",
            "Попыток API всего": total,
            "Попыток GET (поиск)": self.calls["GET"],
            "Попыток POST (карточки)": self.calls["POST"],
            "Успешных ответов API": sum(self.ok.values()),
            "Автоматических повторных запросов API": self.automatic_retries,
            "Средняя длительность вызова GET, сек": avg(self.duration["GET"], self.calls["GET"]),
            "Средняя длительность вызова POST, сек": avg(self.duration["POST"], self.calls["POST"]),
            "Средняя длительность вызова API, сек": avg(request_time, total),
            "Мин. длительность вызова API, сек": round(self.minimum or 0, 2),
            "Макс. длительность вызова API, сек": round(self.maximum, 2),
            "Суммарная длительность вызовов API, сек": round(request_time, 2),
            "Запросов в минуту очереди (с ожиданиями)": avg(total * 60, queue_time),
            "Запросов в минуту без ожиданий восстановления": avg(total * 60, max(0, queue_time - recovery - self.waits["manual"])),
            "Паузы между API-запросами, сек": round(self.waits["pace"], 2),
            "Паузы между номерами, сек": round(self.waits["unit"], 2),
            "Программные паузы скорости всего, сек": round(programmed, 2),
            "Ожидание снятия лимитов, сек": round(self.waits["limit"], 2),
            "Ожидание после временных ошибок, сек": round(self.waits["transient"], 2),
            "Ожидание ручного действия, сек": round(self.waits["manual"], 2),
            "Время очереди без учтённых ожиданий, сек": round(active, 2),
            "Время очереди всего, сек": round(queue_time, 2),
            "Среднее время на завершённый номер (с ожиданиями), сек": avg(queue_time, completed),
            "Длительность запуска всего, сек": round(elapsed, 2),
        }

API_SHARE_MARKER = "Источник: Росреестр API (part)"
API_TYPE_SHARE_MARKER = "Источник: вид права Росреестра API"
API_UNKNOWN_SHARE_MARKER = "Источник: Росреестр API; доля не установлена"
API_OLD_SHARE_MARKER = "Источник: старый реестр (API не подтвердило долю)"
API_CALCULATED_SHARE_MARKER = "Источник: расчётный остаток; не подтверждён Росреестром API"
API_TECHNICAL_SHARE_MARKER = "Источник: техническая доля; право собственности не подтверждено"
TECHNICAL_SHARE_WARNING = "Отсутствуют сведения о зарегистрированных правах. Доля 1/1 техническая, учитывает всю площадь помещения и не подтверждает право собственности."
API_SHARE_ORIGINS = (API_SHARE_MARKER, API_TYPE_SHARE_MARKER, API_UNKNOWN_SHARE_MARKER, API_OLD_SHARE_MARKER, API_CALCULATED_SHARE_MARKER, API_TECHNICAL_SHARE_MARKER)
QUIET_OBJECT_TYPES = {
    "002001001000": "Земельный участок",
    "002001002000": "Здание",
    "002001003000": "Помещение",
    "002001004000": "Сооружение",
    "002001005000": "Объект незавершенного строительства",
    "002001006000": "Предприятие как имущественный комплекс",
    "002001008000": "Единый недвижимый комплекс",
    "002001009000": "Машино-место",
    "002001010000": "Иной объект недвижимости",
}
QUIET_ROOM_PURPOSES = {"206001000000": "Нежилое", "206002000000": "Жилое"}
QUIET_OWNERSHIP_FORMS = {
    "01": "Частная", "02": "Государственная федеральная",
    "03": "Государственная субъекта РФ", "04": "Муниципальная",
    "05": "Иная публичная",
}


class QuietApiError(RuntimeError):
    """Stop the experimental task without retrying, marking done or bypassing restrictions."""


class QuietApiManualAction(QuietApiError):
    """Visible login/CAPTCHA or expired session requires explicit user action."""


class QuietApiTemporaryError(QuietApiError):
    """A temporary failure of a read-only request; Retry-After is seconds."""

    def __init__(self, message: str, retry_after: int | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class QuietApiRateLimit(QuietApiTemporaryError):
    """The service explicitly signalled a request limit."""


def quiet_retry_after(value: Any) -> int | None:
    # Browser returns only a sanitized numeric delay, never raw headers.
    return value if type(value) is int and value >= 0 else None


def quiet_api_enabled(cfg: dict[str, Any]) -> bool:
    mode = str(cfg.get("parser_mode") or "oss")
    if mode == "snt":
        return cfg.get("snt_quiet_api_mode") is True
    return (
        cfg.get("quiet_api_mode") is True
        and mode in {"oss", "cadastral", "full"}
        and (mode in {"oss", "full"} or not cfg.get("include_unnumbered_house_objects", False))
        and (mode != "oss" or str(cfg.get("oss_export_format") or "burmistr") in {"burmistr", "roskvartal"})
    )


def quiet_api_search_rows(payload: Any) -> list[dict[str, Any]]:
    """An empty valid list is not-found; malformed responses must never be treated as empty."""
    if not isinstance(payload, list):
        raise QuietApiError("API поиска: неизвестная структура ответа.")
    rows = []
    statuses: dict[str, bool] = {}
    for item in payload:
        if not isinstance(item, dict):
            raise QuietApiError("API поиска: некорректная запись.")
        cad, address, actual = item.get("cadnum"), item.get("full_name"), item.get("actual")
        if (
            not isinstance(cad, str) or not re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", cad)
            or not isinstance(address, str) or not address.strip()
            or type(actual) is not bool
            or not isinstance(item.get("type"), str) or not item["type"]
        ):
            raise QuietApiError("API поиска: отсутствует КН, адрес, тип или статус.")
        if cad in statuses and statuses[cad] != actual:
            raise QuietApiError("API поиска: противоречивый статус одного КН.")
        statuses[cad] = actual
        rows.append({"cad": cad, "text": f"{address} {cad}", "actual": actual, "api_type": item["type"]})
    return rows


def quiet_api_date(value: Any) -> str:
    """The service sends UTC epoch milliseconds, not a local-time timestamp."""
    if value is None or value == "":
        return ""
    if type(value) is not int:
        raise QuietApiError("API карточки: неизвестный формат даты.")
    try:
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc).strftime("%d.%m.%Y")
    except (ValueError, OverflowError, OSError):
        raise QuietApiError("API карточки: некорректная дата.") from None


def quiet_api_right(record: Any) -> RightInfo | None:
    if not isinstance(record, dict) or not isinstance(record.get("rightTypeDesc"), str):
        raise QuietApiError("API карточки: неизвестная структура права.")
    description = record["rightTypeDesc"].strip()
    if not description:
        raise QuietApiError("API карточки: отсутствует вид права.")
    rt = normalize_text(description)
    if "собствен" not in rt:
        return None
    if "совмест" in rt:
        kind = "Общая совместная собственность"
    elif "долев" in rt:
        kind = "Общая долевая собственность"
    elif rt == "собственность":
        kind = "Собственность"
    else:
        raise QuietApiError("API карточки: неизвестный вид собственности.")
    number = record.get("rightNumber")
    if not isinstance(number, str) or not number.strip() or not re.search(r"\d", number):
        raise QuietApiError("API карточки: отсутствует номер зарегистрированного права.")
    part = record.get("part")
    fraction = parse_fraction_share(part) if isinstance(part, str) else None
    valid = fraction is not None and 0 < fraction <= 1
    form = QUIET_OWNERSHIP_FORMS.get(str(record.get("ownershipType") or ""), "")
    if "совмест" in rt:
        share, source = "1/1", "type"
        if part is not None and not (valid and fraction == 1):
            source = "joint-conflict"
    elif valid:
        share, source = f"{fraction.numerator}/{fraction.denominator}", "api"
    elif "долев" not in rt and part is None:
        share, source = "1/1", "type"
    else:
        share, source = ".", "unknown"
    if kind == "Собственность" and valid and fraction != 1:
        source = "api-conflict"
    return RightInfo(kind, clean_reg_number(number), quiet_api_date(record.get("rightRegDate")),
                     api_share=share, share_source=source, api_ownership_form=form,
                     api_part_text=(part if isinstance(part, str) else "" if part is None else None) if source == "unknown" else None)


def quiet_unnumbered_address_matches(house: str, address: str, *, strict_street: bool, strict_house: bool, land: bool = False) -> bool:
    # Work with the address itself, not the search text with an appended KN.
    if not address:
        return False
    if land:
        # The land search/card can use "з/у" in place of the house marker.
        # This does not relax the required match of street, locality or number.
        address = re.sub(r"(?i)(?:^|(?<=[\s,]))(?:з\s*/\s*у\.?|земельный\s+участок|участок)\s*№?\s*(?=\d)", "д. ", address)
    # A number sign belonging to the house is not an apartment marker.
    address = re.sub(r"(?i)((?:^|[\s,])(?:д\.?|дом)\s*)№\s*(?=\d)", r"\1", address)
    house = re.sub(r"(?i)((?:^|[\s,])(?:д\.?|дом)\s*)№\s*(?=\d)", r"\1", house)
    if has_unit_marker(address):
        return False
    def house_no(value: str) -> str:
        explicit = re.search(r"(?:^|[\s,])(?:д\.?|дом)[\s.№:]*([0-9]+(?:[/-][0-9]+)*[а-яa-z]?)(?=$|[\s,.;])", normalize_text(value), re.I)
        if explicit:
            return explicit.group(1).upper()
        tail = normalize_text(value).rsplit(",", 1)[-1].strip()
        return tail.upper() if re.fullmatch(r"[0-9]+(?:[/-][0-9]+)*[а-яa-z]?", tail, re.I) else ""
    expected = house_no(house)
    if not expected or house_no(address) != expected:
        return False
    if has_extra_trailing_unit_without_marker(address, expected):
        return False
    settlement = extract_query_settlement(house)
    if settlement and not settlement_matches(settlement, address):
        return False
    # Strict street extraction expects an explicit house marker. Normalize only
    # the verified trailing bare house number, never a numbered unit.
    def explicit_house(value: str) -> str:
        if extract_house_no(value):
            return value
        return value.rsplit(",", 1)[0].rstrip() + ", д. " + expected
    return house_address_matches(explicit_house(house), explicit_house(address),
                                 strict_street=strict_street, strict_house=strict_house)


# Explicit special unit labels are supported only in the full-information scenario.
FULL_SPECIAL_UNIT_RE = r"(?:машино[\s-]*место|м\s*/\s*м|кладов(?:ая|ка)|кладовое\s+помещение)"
def full_unit_kind(address: str) -> str:
    m = re.search(r"(?<![а-яa-z])(" + FULL_SPECIAL_UNIT_RE + r")(?=\s*[.№:\-]*\s*\d|\s*$)", normalize_text(address), re.I)
    return ("storage" if "клад" in m.group(1) else "parking") if m else ""


def full_normalize_unit_address(address: str) -> str:
    return re.sub(r"(?i)(?<![а-яa-z])" + FULL_SPECIAL_UNIT_RE + r"(?=\s*[.№:\-]*\s*\d|\s*$)", "пом", address)


def full_numbered_address_matches(search: str, result: str, flat: str, *, strict_street: bool, strict_house: bool) -> bool:
    q_kind, r_kind = full_unit_kind(search), full_unit_kind(result)
    if q_kind and q_kind != r_kind:
        return False
    if r_kind and not q_kind and has_apartment_marker(search):
        return False
    return address_matches(full_normalize_unit_address(search), full_normalize_unit_address(result), flat,
                           strict_street=strict_street, strict_house=strict_house, allow_unit_without_marker=False)


def full_house_address(prefix: str) -> str:
    return house_address_from_prefix(full_normalize_unit_address(prefix))


def full_search_addresses(prefix: str, flat: str, *, enabled: bool) -> list[str]:
    if full_unit_kind(prefix):
        prefix = prefix.rstrip(" ,.")
        return [f"{prefix} {flat}", f"{prefix} №{flat}", f"{prefix} № {flat}"] if enabled else [f"{prefix} {flat}"]
    return build_search_addresses(prefix, flat, enabled=enabled)


def full_api_right(record: Any) -> RightInfo:
    if not isinstance(record, dict):
        raise QuietApiError("API полных сведений: некорректная запись права.")
    description, code = record.get("rightTypeDesc"), record.get("rightType")
    if not isinstance(description, str) or not description.strip():
        if not isinstance(code, str) or not code.strip():
            raise QuietApiError("API полных сведений: не указан вид права.")
        description = "Код: " + code
    number = record.get("rightNumber")
    if not isinstance(number, str) or not number.strip() or not re.search(r"\d", number):
        raise QuietApiError("API полных сведений: не подтверждён номер права.")
    part = record.get("part")
    if part is not None and not isinstance(part, str):
        raise QuietApiError("API полных сведений: неизвестный формат доли.")
    return RightInfo(description.strip(), clean_reg_number(number), quiet_api_date(record.get("rightRegDate")),
                     api_share=part or "", api_ownership_form=quiet_snt_label(record.get("ownershipType"), QUIET_OWNERSHIP_FORMS))


def quiet_api_card(payload: Any, candidate: dict[str, Any], flat: str,
                   search_address: str, *, strict_street: bool, strict_house: bool,
                   house_only: bool = False, full: bool = False) -> ObjectInfo | None:
    if not isinstance(payload, dict) or not isinstance(payload.get("elements"), list):
        raise QuietApiError("API карточки: неизвестная структура ответа.")
    elements = payload["elements"]
    # A search-index entry for an inactive object may have no detail card.
    # Only skip a structurally valid empty response for a known inactive KN.
    if type(payload.get("count")) is int and payload["count"] == 0 and not elements and candidate.get("actual") is False:
        return None
    if type(payload.get("count")) is not int or payload["count"] != 1 or len(elements) != 1:
        raise QuietApiError("API карточки: ожидается ровно один объект; требуется проверка.")
    obj = elements[0]
    if not isinstance(obj, dict) or obj.get("cadNumber") != candidate.get("cad"):
        raise QuietApiError("API карточки: кадастровый номер не подтверждён.")
    status = obj.get("status")
    if not isinstance(status, str) or not status.strip() or type(candidate.get("actual")) is not bool:
        raise QuietApiError("API карточки: статус не подтверждён.")
    current = status == "1"
    if current != candidate["actual"]:
        raise QuietApiError("API карточки: статус расходится с выдачей поиска.")
    object_type = QUIET_OBJECT_TYPES.get(str(obj.get("objType") or ""))
    address_data = obj.get("address")
    address = address_data.get("readableAddress") if isinstance(address_data, dict) else None
    if not object_type or not isinstance(address, str) or not address.strip():
        raise QuietApiError("API карточки: отсутствует тип объекта или читаемый адрес.")
    if candidate.get("compound_unit"):
        if candidate.get("api_type") != "FLAT" or str(obj.get("objType")) not in {"002001003000", "002001009000"}:
            raise QuietApiError("API составного помещения: тип объекта не подтверждён.")
        if extract_compound_unit(address) != flat or not compound_house_matches(
                search_address, address, strict_street=strict_street):
            raise QuietApiError("API составного помещения: адрес или составной номер не подтверждён.")
    elif house_only:
        kinds = {"PARCEL": {"002001001000"}, "OKS": {"002001002000", "002001004000", "002001005000"},
                 "FLAT": {"002001003000", "002001009000"}}
        expected = kinds.get(candidate.get("api_type"))
        if (expected is not None and str(obj.get("objType")) not in expected) or (expected is None and not full):
            raise QuietApiError("API без номера: вид объекта не совпадает с выдачей.")
        checked_address = full_normalize_unit_address(address) if full else address
        if not quiet_unnumbered_address_matches(search_address, checked_address, strict_street=strict_street, strict_house=strict_house, land=candidate.get("api_type") == "PARCEL"):
            raise QuietApiError("API без номера: адрес карточки не подтверждает объект дома без номера.")
    elif full:
        kinds = {"PARCEL": {"002001001000"}, "OKS": {"002001002000", "002001004000", "002001005000"},
                 "FLAT": {"002001003000", "002001009000"}}
        expected = kinds.get(candidate.get("api_type"))
        if expected is not None and str(obj.get("objType")) not in expected:
            raise QuietApiError("API полных сведений: тип объекта не совпадает с выдачей.")
        if not full_numbered_address_matches(search_address, address, flat, strict_street=strict_street, strict_house=strict_house):
            raise QuietApiError("API полных сведений: адрес или номер помещения не совпадает с заданием.")
    elif not address_matches(search_address, address, flat, strict_street=strict_street,
                             strict_house=strict_house, allow_unit_without_marker=False):
        raise QuietApiError("API карточки: адрес или номер помещения не совпадает с заданием.")
    rights_data = obj.get("rights")
    if not isinstance(rights_data, list):
        raise QuietApiError("API карточки: список прав отсутствует или неполон.")
    rights = []
    for record in rights_data:
        right = full_api_right(record) if full else quiet_api_right(record)
        if right is not None:
            rights.append(right)
    if full:
        for key in ("oldNumbers", "encumbrances", "mainCharacters"):
            value = obj.get(key)
            if value is not None and (not isinstance(value, list) or any(not isinstance(x, dict) for x in value)):
                raise QuietApiError("API полных сведений: неизвестная структура " + key + ".")
        for key in ("regDate", "cancelDate", "infoUpdateDate", "cadCostDeterminationDate", "cadCostRegistrationDate"):
            quiet_api_date(obj.get(key))
        for item in obj.get("encumbrances") or []:
            quiet_api_date(item.get("startDate"))
            quiet_api_date(item.get("encumbranceDate"))
    area = obj.get("area")
    if area not in (None, "") and (type(area) not in (str, int, float) or burmistr_area_number(area) is None):
        raise QuietApiError("API карточки: неизвестный формат или недопустимая площадь.")
    purpose = QUIET_ROOM_PURPOSES.get(str(obj.get("purpose") or ""), "")
    if (house_only and candidate.get("api_type") == "OKS") or (full and object_type == "Здание"):
        purpose = quiet_snt_label(obj.get("purpose"), QUIET_BUILDING_PURPOSES)
    elif (house_only and candidate.get("api_type") == "PARCEL") or (full and object_type == "Земельный участок"):
        purpose = quiet_snt_scalar(obj.get("permittedUseByDoc")) or quiet_snt_label(obj.get("landCategory"), QUIET_LAND_CATEGORIES)
    elif full:
        purpose = quiet_snt_label(obj.get("purpose"), QUIET_ROOM_PURPOSES)
    return ObjectInfo(
        flat_no=flat, area=str(area) if area not in (None, "") else ".",
        cadastral_number=obj["cadNumber"],
        ownership_form=QUIET_OWNERSHIP_FORMS.get(str(obj.get("ownershipType") or ""), ""),
        address=address, object_type=object_type, status="Актуально" if current else "Погашено",
        purpose=purpose,
        floor=(quiet_snt_scalar(obj.get("levelFloor")) if full else str(obj.get("levelFloor") or obj.get("floor") or "")),
        cadastral_cost=(quiet_snt_scalar(obj.get("cadCost")) if full else str(obj.get("cadCost") or "")),
        rights=rights, from_quiet_api=True, full_api_data=full_card_data(obj) if full else None,
    )


QUIET_LAND_CATEGORIES = {
    "003001000000": "Земли сельскохозяйственного назначения",
    "003002000000": "Земли населенных пунктов",
    "003003000000": "Земли промышленности, энергетики, транспорта, связи, радиовещания, телевидения, информатики, земли для обеспечения космической деятельности, земли обороны, безопасности и земли иного специального назначения",
    "003004000000": "Земли особо охраняемых территорий и объектов",
    "003005000000": "Земли лесного фонда",
    "003006000000": "Земли водного фонда",
    "003007000000": "Земли запаса",
    "003008000000": "Категория не установлена",
}
QUIET_BUILDING_PURPOSES = {
    "204001000000": "Нежилое", "204002000000": "Жилой дом",
    "204003000000": "Многоквартирный дом", "204005000000": "Садовый дом",
    "204006000000": "Гараж",
}
SNT_QUIET_WORKBOOK_MARKER = "rosreestr-parser:snt:quiet"
GSK_QUIET_WORKBOOK_MARKER = "rosreestr-parser:gsk:quiet"


def snt_workbook_matches_transport(path: Path, quiet: bool, *, gsk: bool = False) -> bool:
    """Legacy unmarked workbooks are visual. Never append across transports."""
    from openpyxl import load_workbook
    wb = load_workbook(path, read_only=True)
    try:
        has_result = bool({"Земельные участки", "Здания"}.intersection(wb.sheetnames))
        # Older versions could emit a single empty fallback sheet, including
        # when the first request was interrupted or not-found rows were disabled.
        if not has_result and wb.sheetnames == ["Данные"]:
            ws = wb["Данные"]
            has_result = ws.max_row == 1 and ws.max_column == 1 and ws["A1"].value == "Нет данных"
        if gsk:
            return has_result and quiet and wb.properties.identifier == GSK_QUIET_WORKBOOK_MARKER
        return has_result and wb.properties.identifier != GSK_QUIET_WORKBOOK_MARKER and ((wb.properties.identifier == SNT_QUIET_WORKBOOK_MARKER) == quiet)
    finally:
        wb.close()


def select_snt_output_path(path: Path, cfg: dict[str, Any], progress: dict[str, Any],
                           address_prefix: str, start: int, end: int) -> tuple[Path, bool]:
    """Resolve resume/append/recheck without mixing transports or overwriting a quiet result."""
    quiet = quiet_api_enabled(cfg)
    recheck = bool(cfg.get("snt_recheck_not_found"))
    gsk = bool(cfg.get("_gsk_mode"))
    mode = "ГСК" if gsk else "СНТ"
    previous = Path(str(progress["output_path"])) if cfg.get("resume_enabled", True) and progress.get("output_path") else None
    if recheck or (previous is not None and previous.is_file()):
        selected = path if recheck else previous
        if not selected.is_file() or not snt_workbook_matches_transport(selected, quiet, gsk=gsk):
            raise QuietApiError(f"{mode}: прежний Excel не соответствует выбранному способу парсинга.")
        return selected, True
    auto = bool(cfg.get("auto_output_filename", True))
    if auto:
        path = build_auto_output_path(path, address_prefix, start, end)
        if path.exists():
            raise QuietApiError(f"{mode}: не удалось подобрать свободное имя результата.")
    elif path.exists():
        if not path.is_file():
            raise QuietApiError(f"{mode}: вместо Excel выбрана папка.")
        compatible = snt_workbook_matches_transport(path, quiet, gsk=gsk)
        if gsk and not compatible:
            raise QuietApiError("ГСК: выбран Excel другого режима. Укажите отдельный файл ГСК.")
        if not quiet and not compatible:
            raise QuietApiError("СНТ: выбран Excel другого режима или не итоговый файл СНТ. Укажите другой файл.")
        if compatible and cfg.get("snt_append_existing", True):
            return path, True
    if quiet:
        stem = path.stem if re.search(r"_quiet(?:_\d+)?$", path.stem, re.I) else path.stem + "_quiet"
        selected = unique_path(path.with_name(stem + path.suffix))
        if selected.exists():
            raise QuietApiError(f"{mode}: не удалось подобрать свободное имя результата.")
        return selected, False
    return path, False


def snt_progress_path(base: Path, cfg: dict[str, Any], start: int, end: int) -> Path:
    city = str(cfg.get("snt_city") or "").strip()
    name = str(cfg.get("snt_name") or "").strip()
    quarters = "_".join(parse_cadastral_quarters(cfg.get("snt_cadastral_quarters") or "")) or "all_quarters"
    prefix = "gsk_quiet" if cfg.get("_gsk_mode") else ("snt_quiet" if cfg.get("snt_quiet_api_mode") is True else "snt")
    slug = filename_slug(f"{prefix}_{city}_{name}_{quarters}_{start}-{end}") or prefix
    return base / "state" / f"progress_{slug}.json"


def quiet_snt_extension_candidates(base: Path, cfg: dict[str, Any], start: int, end: int) -> list[tuple[Path, dict[str, Any]]]:
    """Offer explicit continuation only for an unambiguous earlier quiet range."""
    if cfg.get("_gsk_mode"):
        return []
    if not (quiet_api_enabled(cfg) and cfg.get("resume_enabled", True)
            and cfg.get("snt_append_existing", True) and cfg.get("auto_output_filename", True)
            and cfg.get("skip_done_cadastrals", True)
            and cfg.get("search_numbered_units", True) and not cfg.get("snt_recheck_not_found")):
        return []
    target = snt_progress_path(base, cfg, start, end)
    if target.exists():
        return []
    address = f"{cfg.get('snt_city') or ''} {cfg.get('snt_name') or ''}".strip()
    output = Path(cfg.get("output_path") or SNT_DEFAULT_OUTPUT_PATH)
    if not output.is_absolute():
        output = base / output
    allowed_parents = {output.parent.resolve()}
    # Existing checkpoints in the former default folder remain eligible.
    if output.resolve() == (base / SNT_DEFAULT_OUTPUT_PATH).resolve():
        allowed_parents.add((base / "output").resolve())
    candidates = {}
    for path in target.parent.glob("progress_snt_quiet_*.json"):
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
            old_start, old_end = state.get("start_flat"), state.get("end_flat")
            if (type(old_start) is not int or type(old_end) is not int
                    or old_start != start or not start <= old_end < end
                    or state.get("address_prefix") != address
                    or path != snt_progress_path(base, cfg, old_start, old_end)
                    or not isinstance(state.get("done_units"), list)):
                continue
            previous = Path(state["output_path"])
            if (not previous.is_absolute() or previous.parent.resolve() not in allowed_parents
                    or not previous.is_file() or not snt_workbook_matches_transport(previous, True)):
                continue
            key = previous.resolve()
            if key not in candidates or old_end > candidates[key][1]["end_flat"]:
                candidates[key] = (path, state)
        except Exception:
            # Invalid, foreign or inaccessible checkpoints are not adopted.
            continue
    return list(candidates.values())


def quiet_snt_scalar(value: Any) -> str:
    if value is None or value == "":
        return ""
    if type(value) not in (str, int, float) or (type(value) is float and not math.isfinite(value)):
        raise QuietApiError("API: неизвестный формат поля карточки.")
    return str(value)


def quiet_snt_label(value: Any, dictionary: dict[str, str]) -> str:
    raw = quiet_snt_scalar(value)
    return dictionary.get(raw, f"Код: {raw}" if raw.isdigit() else raw)


def quiet_snt_card(payload: Any, candidate: dict[str, Any], plot: str, *, city: str,
                   name: str, quarters: list[str], gsk: bool = False) -> ObjectInfo:
    """Land and inactive cards are mandatory; a missing card is not not-found."""
    mode = "ГСК" if gsk else "СНТ"
    if not isinstance(payload, dict) or type(payload.get("count")) is not int or payload["count"] != 1:
        raise QuietApiError(f"API {mode}: карточка не получена полностью, номер не завершён.")
    elements = payload.get("elements")
    if not isinstance(elements, list) or len(elements) != 1 or not isinstance(elements[0], dict):
        raise QuietApiError(f"API {mode}: неизвестная структура карточки.")
    obj = elements[0]
    if obj.get("cadNumber") != candidate.get("cad"):
        raise QuietApiError(f"API {mode}: кадастровый номер карточки не совпал.")
    status = obj.get("status")
    if status not in ("0", "1") or type(candidate.get("actual")) is not bool or (status == "1") != candidate["actual"]:
        raise QuietApiError(f"API {mode}: статус карточки не подтверждён.")
    code = str(obj.get("objType") or "")
    object_type = QUIET_OBJECT_TYPES.get(code)
    expected_kind = candidate.get("api_type")
    if not object_type or not ((expected_kind == "PARCEL" and code == "002001001000") or
                               (expected_kind == "OKS" and code in {"002001002000", "002001004000", "002001005000"})):
        raise QuietApiError(f"API {mode}: вид объекта не совпадает с поисковой выдачей.")
    address_data = obj.get("address")
    address = address_data.get("readableAddress") if isinstance(address_data, dict) else None
    if not isinstance(address, str) or not address.strip():
        raise QuietApiError(f"API {mode}: отсутствует читаемый адрес.")
    matcher = gsk_candidate_match_reason if gsk else snt_candidate_match_reason
    ok, _reason = matcher(address, obj["cadNumber"], city=city, name=name, plot_no=plot, quarters=quarters)
    if not ok:
        raise QuietApiError(f"API {mode}: адрес карточки не совпал с заданием.")
    rights_data = obj.get("rights")
    if not isinstance(rights_data, list):
        raise QuietApiError(f"API {mode}: не получен список прав.")
    rights = []
    for record in rights_data:
        right = quiet_api_right(record)
        if right is not None:
            rights.append(right)
    area = quiet_snt_scalar(obj.get("area"))
    if area and burmistr_area_number(area) is None:
        raise QuietApiError(f"API {mode}: некорректная площадь.")
    fields = {
        "category": quiet_snt_label(obj.get("landCategory"), QUIET_LAND_CATEGORIES),
        "vri": quiet_snt_scalar(obj.get("permittedUseByDoc")),
        "cost_date": quiet_api_date(obj.get("cadCostDeterminationDate")),
        "cost_input_date": quiet_api_date(obj.get("cadCostRegistrationDate")),
        "floors": quiet_snt_scalar(obj.get("floor")),
        "walls": quiet_snt_label(obj.get("oksWallMaterial"), {}),
        "build_year": quiet_snt_scalar(obj.get("oksYearBuild")),
    }
    # The free-text permitted use is what the UI displays. If absent, keep
    # explicit codes rather than fabricate a dictionary label or adjacent value.
    if not fields["vri"] and obj.get("permittedUse"):
        codes = obj["permittedUse"]
        if not isinstance(codes, list):
            raise QuietApiError(f"API {mode}: неизвестный формат разрешённого использования.")
        fields["vri"] = "; ".join(quiet_snt_label(v, {}) for v in codes)
    purpose = quiet_snt_label(obj.get("purpose"), {**QUIET_ROOM_PURPOSES, **QUIET_BUILDING_PURPOSES})
    return ObjectInfo(flat_no=plot, area=area or ".", cadastral_number=obj["cadNumber"],
                      ownership_form="", address=address, object_type=object_type,
                      status="Актуально" if status == "1" else "Погашено",
                      purpose=purpose, floor=fields["floors"], cadastral_cost=quiet_snt_scalar(obj.get("cadCost")),
                      rights=rights, from_quiet_api=True, snt_api_fields=fields)


def quiet_share_warning(rows: list[RightInfo]) -> str:
    from fractions import Fraction
    if not rows:
        return "API не подтвердило зарегистрированные права и доли."
    if any(r.share_source in {"unknown", "api-conflict", "joint-conflict"} for r in rows):
        return "API не подтвердило все доли или доля противоречит виду права; требуется проверка."
    joint_flags = ["совмест" in normalize_text(r.right_type) for r in rows]
    if all(joint_flags):
        return ""
    if any(joint_flags):
        return "Смешанная совместная и долевая собственность; требуется ручная проверка."
    fractions = [parse_fraction_share(r.api_share) for r in rows]
    if any(f is None for f in fractions) or sum(fractions, Fraction(0, 1)) != Fraction(1, 1):
        return "Сумма долей по сведениям API не равна 1/1; исходные доли сохранены."
    return ""


def quiet_oss_share_rows(rights: list[RightInfo]) -> tuple[list[RightInfo], str]:
    """Prepare OSS output without presenting arithmetic as a registered fraction."""
    from fractions import Fraction

    rows = list(rights)
    if not rows:
        return [RightInfo(".", ".", "", api_share="1/1", share_source="technical")], TECHNICAL_SHARE_WARNING

    # The joint flag in the export represents the whole object, not joint
    # ownership of a fractional share. Keep the registered right type intact.
    if not all(normalize_text(r.right_type) == "общая долевая собственность" for r in rows):
        return rows, quiet_share_warning(rows)
    unknown = [r for r in rows if r.share_source == "unknown"]
    known = [r for r in rows if r.share_source != "unknown"]
    fractions = [parse_fraction_share(r.api_share) for r in known]
    if not known or len(unknown) > 1 or any(r.share_source != "api" for r in known):
        return rows, quiet_share_warning(rows)
    if any(f is None or not 0 < f <= 1 for f in fractions):
        return rows, quiet_share_warning(rows)
    remaining = Fraction(1, 1) - sum(fractions, Fraction(0, 1))
    if remaining <= 0:
        return rows, quiet_share_warning(rows)

    calculated = f"{remaining.numerator}/{remaining.denominator}"
    if unknown:
        original = unknown[0]
        # Only missing values and recognized textual ownership descriptions
        # qualify. Malformed numeric values and unfamiliar formats stay unknown.
        if original.api_part_text is None or normalize_text(original.api_part_text) not in {
            "", ".", "общая долевая собственность", "долевая собственность",
            "в совместной собственности", "в общей совместной собственности",
            "в праве совместной собственности", "в праве общей совместной собственности",
            "общая совместная собственность", "совместная собственность",
        }:
            return rows, quiet_share_warning(rows)
        replacement = copy(original)
        replacement.api_share = calculated
        replacement.share_source = "calculated"
        rows[rows.index(original)] = replacement
        note = "Размер зарегистрированной доли не указан числом; записан расчётный остаток. Требуется проверка."
        if "совмест" in normalize_text(original.api_part_text):
            note = "API указывает совместную собственность на долю; размер доли рассчитан как остаток. Требуется проверка."
        return rows, note

    rows.append(RightInfo("Общая долевая собственность (договор/незарегистрированная доля)", ".", "",
                          api_share=calculated, share_source="calculated"))
    return rows, "Сведения о праве на оставшуюся долю не получены; добавлена строка с расчётным остатком. Требуется проверка."


def api_share_origin(ws, row_idx: int, share_col: int | None) -> str:
    if not share_col:
        return ""
    cell = ws.cell(row_idx, share_col)
    text = cell.comment.text if cell.comment else ""
    return next((marker for marker in API_SHARE_ORIGINS if text.startswith(marker)), "")


def api_verified_share_cell(ws, row_idx: int, share_col: int | None) -> bool:
    return api_share_origin(ws, row_idx, share_col) in {API_SHARE_MARKER, API_TYPE_SHARE_MARKER}


def record_transferred_api_share(cell) -> None:
    """An old share filling an unknown API share must not become a verified API share."""
    if cell.comment and cell.comment.text.startswith((API_UNKNOWN_SHARE_MARKER, API_CALCULATED_SHARE_MARKER, API_TECHNICAL_SHARE_MARKER)):
        from openpyxl.comments import Comment
        previous = cell.comment.text
        cell.comment = Comment(API_OLD_SHARE_MARKER + "\n" + previous, "RosreestrParser")


def copy_api_share_origin(ws, src_row: int, dst_row: int, share_col: int | None) -> None:
    if api_share_origin(ws, src_row, share_col):
        ws.cell(dst_row, share_col).comment = copy(ws.cell(src_row, share_col).comment)


def quiet_group_needs_review(group: list[tuple[str, str, bool]], old_records: list[OldRegistryRecord], flat: str) -> bool:
    """Never pair differing or missing API fractions with names by arbitrary row order."""
    if len(group) <= 1 or not any(marker for marker, _share, _joint in group):
        return False
    local_records = [r for r in old_records if r.flat_no.upper() == flat.upper()]
    if len(local_records) != len(group):
        return True
    if all(joint for _marker, _share, joint in group):
        return False
    if any(joint for _marker, _share, joint in group):
        return True
    fractions = [parse_fraction_share(share) for _marker, share, _joint in group]
    return (any(marker == API_CALCULATED_SHARE_MARKER for marker, _share, _joint in group)
            or any(f is None for f in fractions) or len(set(fractions)) != 1)


def share_for_right(right: RightInfo, all_rights: list[RightInfo]) -> tuple[str, str]:
    """Возвращает (признак совместной, доля)."""
    rt = normalize_text(right.right_type)
    if "совмест" in rt:
        return "да", "1/1"
    if right.api_share is not None:
        return "", right.api_share
    if "общ" in rt and "долев" in rt:
        dolevaya_count = sum(1 for r in all_rights if "общ" in normalize_text(r.right_type) and "долев" in normalize_text(r.right_type))
        return "", f"1/{max(dolevaya_count, 1)}"
    return "", "1/1"



# ----------------------------- registry reconciliation helpers -----------------------------


def split_multiline_cell(value: Any) -> list[str]:
    raw = str(value or "").replace("\r\n", "\n").replace("\r", "\n")
    raw = re.sub(r"\s+\n", "\n", raw)
    parts = []
    for part in re.split(r"\n+|;+", raw):
        part = re.sub(r"\s+", " ", part).strip(" ,;")
        if part:
            parts.append(part)
    return parts


def split_fio_cell(value: Any) -> list[str]:
    """
    ФИО в старых реестрах бывают:
    - по строкам;
    - через точку с запятой;
    - через запятую в одной ячейке.
    Если после разделения по запятой каждая часть похожа на ФИО/организацию,
    считаем это отдельными правообладателями.
    """
    base_parts = split_multiline_cell(value)
    result: list[str] = []
    for part in base_parts:
        comma_parts = [re.sub(r"\s+", " ", p).strip(" ,;") for p in part.split(",") if p.strip()]
        if len(comma_parts) > 1 and all(looks_like_fio(p) for p in comma_parts):
            result.extend(comma_parts)
        else:
            result.append(part)
    return result


def clean_reg_date_any(value: Any) -> str:
    """Дата из текста или отдельной Excel-ячейки: 29.01.2002 / 2002-01-29 / datetime."""
    if value is None:
        return ""
    try:
        if hasattr(value, "strftime"):
            return value.strftime("%d.%m.%Y")
    except Exception:
        pass
    s = str(value or "").strip()
    if not s:
        return ""
    m = re.search(r"\b\d{2}\.\d{2}\.\d{4}\b", s)
    if m:
        return m.group(0)
    m = re.search(r"\b(\d{4})-(\d{2})-(\d{2})\b", s)
    if m:
        return f"{m.group(3)}.{m.group(2)}.{m.group(1)}"
    return ""


def looks_like_fio(value: str) -> bool:
    s = str(value or "").strip()
    if not s or s == ".":
        return False
    n = normalize_text(s)
    if any(x in n for x in ["собственность", "договор", "регистрац", "кадастр", "площад", "голос", "квартира", "помещ"]):
        return False
    if re.search(r"\b(ооо|оао|зао|пао|ао|ип|администрац|муницип|российская федерация)\b", n):
        return True
    words = [w for w in re.split(r"\s+", s) if w]
    cap_words = [w for w in words if re.match(r"^[А-ЯЁA-Z][а-яёa-zA-Z-]+$", w)]
    return len(cap_words) >= 2


def split_fio_or_org(value: str) -> tuple[str, str, str]:
    s = re.sub(r"\s+", " ", str(value or "").strip())
    if not s or s == ".":
        return ".", ".", "."
    n = normalize_text(s)
    org_markers = ["ооо", "оао", "зао", "пао", " ао ", "ип ", "администрац", "муницип", "российская федерация", "комитет", "управление"]
    if any(m in f" {n} " for m in org_markers):
        return s, ".", "."
    parts = s.split()
    # Иногда старый реестр склеивает фамилию и имя: ФамилияИмя Отчество.
    # Делим только по внутренней заглавной русской букве, чтобы не ломать обычные фамилии.
    if parts:
        m_joined = re.match(r"^([А-ЯЁ][а-яё-]{2,})([А-ЯЁ][а-яё-]{2,})$", parts[0])
        if m_joined:
            parts = [m_joined.group(1), m_joined.group(2)] + parts[1:]
    if len(parts) >= 3:
        return parts[0], parts[1], " ".join(parts[2:])
    if len(parts) == 2:
        return parts[0], parts[1], "."
    return s, ".", "."


def normalize_reg_key(value: Any) -> str:
    s = str(value or "").strip()
    if not s or s == ".":
        return ""
    cleaned = clean_reg_number(s)
    if cleaned == ".":
        return ""
    return compact_text(cleaned).upper()


def normalize_contract_key(value: Any) -> str:
    s = normalize_text(value)
    if not s:
        return ""
    if not any(w in s for w in ["договор", "приватизац", "дарени", "мена", "обмен", "купли", "продажи", "свидетельство"]):
        return ""
    date = clean_reg_date(s)
    m = re.search(r"№\s*([^,\n]+?)(?=\s+от\b|,|$)", str(value or ""), re.I)
    num = re.sub(r"\s+", "", m.group(1)).strip(" .,:;№") if m else ""
    kind = "договор"
    for k in ["приватизац", "дарени", "мена", "обмен", "купли", "продажи", "свидетельство"]:
        if k in s:
            kind = k
            break
    key = f"CONTRACT:{kind}:{num}:{date if date != '.' else ''}"
    if not num and date == ".":
        key = "CONTRACT:" + compact_text(s)[:80].upper()
    return key.upper()


def extract_share(value: Any) -> str:
    s = str(value or "")
    # Долю берём только если рядом есть слово "доля", чтобы не принять часть регномера 26-01/12-... за долю.
    m = re.search(r"(?i)дол[яи]\D{0,40}(\d+\s*/\s*\d+)", s)
    if m:
        return re.sub(r"\s+", "", m.group(1))
    return ""


def extract_share_any(value: Any) -> str:
    """Доля из отдельной колонки: принимает и чистое '1/4', и текст с 'доля 1/4'."""
    s = str(value or "")
    m = re.search(r"(\d+\s*/\s*\d+)", s)
    if m:
        return re.sub(r"\s+", "", m.group(1))
    return ""


def divide_share(share: str, count: int) -> str:
    """Делит общую долю из одной строки старого реестра между несколькими ФИО."""
    if not share or count <= 1:
        return share
    try:
        from fractions import Fraction
        m = re.fullmatch(r"(\d+)\s*/\s*(\d+)", str(share).strip())
        if not m:
            return share
        frac = Fraction(int(m.group(1)), int(m.group(2))) / count
        return f"{frac.numerator}/{frac.denominator}"
    except Exception:
        return share


def parse_right_line(value: Any) -> tuple[str, str, str, bool, str, str]:
    """
    Возвращает: (right_key, reg_number, reg_date, is_contract, contract_text, share)
    """
    raw = str(value or "").strip()
    if not raw:
        return "", "", "", False, "", ""
    n = normalize_text(raw)
    date = clean_reg_date(raw)
    if date == ".":
        m_iso = re.search(r"\b(\d{4})-(\d{2})-(\d{2})\b", raw)
        if m_iso:
            date = f"{m_iso.group(3)}.{m_iso.group(2)}.{m_iso.group(1)}"
    share = extract_share(raw)

    is_contract = any(w in n for w in ["договор", "приватизац", "дарени", "мена", "обмен", "купли", "продажи", "свидетельство"])
    if is_contract and not re.search(r"\b\d{2}[:\-]\d{2}[:/\-]", raw):
        key = normalize_contract_key(raw)
        return key, "", "" if date == "." else date, True, raw, share

    reg = ""
    m = re.search(r"№\s*([^,\n]+?)(?=\s+от\b|,|доля|$)", raw, flags=re.I)
    if m:
        reg = m.group(1).strip(" .,:;№")
    if not reg:
        # Регномер без №:
        # 26-26-12/059/2008-526
        # 00:00:000000:1002-00/001/2020-1
        # 26-0-1-117/2003/2013-71
        m = re.search(r"\b\d{2}(?:[:\-]\d{1,2}){1,3}[0-9:/\-.]*(?:[-/]\d+(?:\.\d+)*)+\b", raw)
        if m:
            reg = m.group(0).strip(" .,:;№")
    if reg:
        key = normalize_reg_key(reg)
        return key, reg, "" if date == "." else date, False, "", share

    if is_contract:
        key = normalize_contract_key(raw)
        return key, "", "" if date == "." else date, True, raw, share

    return "", "", "" if date == "." else date, False, "", share


def format_contract_for_output(rec: OldRegistryRecord) -> str:
    """Очищает старый договор для записи в колонку номера права."""
    raw = str(rec.contract_text or rec.raw_right or "").strip()
    if not raw:
        return "."
    raw = re.sub(r"(?i)^\s*(?:общая\s+)?долевая\s+собственность\s*,?\s*", "", raw)
    raw = re.sub(r"(?i)^\s*собственность\s*,?\s*", "", raw)
    raw = re.sub(r"\s+", " ", raw).strip(" ,;")
    # Номер права должен быть без "от дата"; дата пишется в отдельную колонку.
    raw = re.sub(r"(?i)\s+от\s+\d{4}-\d{2}-\d{2}\b", "", raw).strip(" ,;")
    raw = re.sub(r"(?i)\s+от\s+\d{2}\.\d{2}\.\d{4}\b", "", raw).strip(" ,;")
    # Приводим "Договор" к "договор" для единообразия, если это первое слово.
    raw = re.sub(r"(?i)^договор", "договор", raw)
    return raw or "."


def apply_inferred_shares(records: list[OldRegistryRecord]) -> None:
    """
    Если в старом реестре одна и та же долевая запись/договор повторена для нескольких ФИО,
    а доли явно не указаны, проставляем равные доли.
    """
    groups: dict[tuple[str, str], list[OldRegistryRecord]] = {}
    for rec in records:
        if not rec.right_key:
            continue
        key = (rec.flat_no.upper(), rec.right_key)
        groups.setdefault(key, []).append(rec)
    for (_flat, _key), items in groups.items():
        if len(items) <= 1:
            continue
        if any(rec.share for rec in items):
            continue
        joined = normalize_text("\n".join(rec.raw_right or rec.contract_text for rec in items))
        if "долев" in joined or any(rec.is_contract for rec in items):
            inferred = f"1/{len(items)}"
            for rec in items:
                rec.share = inferred


def all_same_nonempty_flat(records: list[OldRegistryRecord], flat: str) -> bool:
    if not records or not flat:
        return False
    f = flat.upper()
    return all((r.flat_no or "").upper() == f for r in records)


def parse_fraction_share(value: Any):
    try:
        from fractions import Fraction
        s = str(value or "").strip()
        m = re.fullmatch(r"(\d+)\s*/\s*(\d+)", s)
        if not m:
            return None
        den = int(m.group(2))
        if den == 0:
            return None
        return Fraction(int(m.group(1)), den)
    except Exception:
        return None


def burmistr_area_number(value: Any) -> float | None:
    """Burmistr V2 requires the area to be stored as a number."""
    if isinstance(value, bool):
        return None
    raw = str(value or "").strip().replace("\u00a0", "").replace(" ", "").replace(",", ".")
    if not re.fullmatch(r"\d+(?:\.\d+)?", raw):
        return None
    number = float(raw)
    return number if 0 < number < 1000000000 else None


def should_skip_old_share_override(ws, header_row: int, cols: dict[str, int | None], target_row: int, flat: str, old_share: str, *, expanded: bool = False) -> bool:
    """
    Не переносим устаревшую долю 1/1 из старого реестра, если в новом Росреестре
    по этому помещению уже есть несколько действующих прав/долей.

    Типичный случай: раньше в старом реестре у человека была 1/1,
    затем появилась новая регистрация доли. Росреестр уже верно дал 1/2 + 1/2,
    поэтому старую 1/1 нельзя перетирать поверх 1/2.

    При разворачивании нескольких старых собственников правило не применяется:
    там старые доли нужны для корректного разбиения.
    """
    if api_verified_share_cell(ws, target_row, cols.get("share")):
        return True
    if expanded:
        return False
    share_col = cols.get("share")
    flat_col = cols.get("flat")
    reg_col = cols.get("reg")
    if not flat:
        # Without a number there is no safe legacy flat-level share transaction.
        return True
    if not share_col or not flat_col or not reg_col:
        return False

    old_frac = parse_fraction_share(old_share)
    current_frac = parse_fraction_share(ws.cell(target_row, share_col).value)
    if old_frac is None or current_frac is None:
        return False

    try:
        from fractions import Fraction
        if old_frac != Fraction(1, 1):
            return False
        if current_frac == Fraction(1, 1):
            return False

        same_flat_right_rows = 0
        for r in range(header_row + 1, ws.max_row + 1):
            row_flat = clean_unit_number(ws.cell(r, flat_col).value)
            if row_flat.upper() != flat.upper():
                continue
            reg = str(ws.cell(r, reg_col).value or "").strip()
            if reg and reg != ".":
                same_flat_right_rows += 1
        return same_flat_right_rows >= 2
    except Exception:
        return False


def resolve_old_registry_paths(value: Any) -> list[Path]:
    """Список старых реестров: можно указать один файл или несколько через ;."""
    raw = str(value or "").strip()
    if not raw:
        return []
    parts = [p.strip().strip('"') for p in re.split(r";+", raw) if p.strip()]
    return [Path(p) for p in parts]


def dedupe_old_records(records: list[OldRegistryRecord]) -> list[OldRegistryRecord]:
    """
    Убирает смысловые дубли старых записей между несколькими старыми реестрами.

    Если один и тот же собственник с тем же помещением, правом и долей пришёл из двух файлов,
    это не неоднозначность. Но одинаковые записи из разных строк одного файла также схлопываем
    только когда совпадает ключ права/ФИО/доля/дата.
    """
    result: list[OldRegistryRecord] = []
    seen: set[tuple[str, str, str, str, str, str, str]] = set()
    for r in records:
        key = (
            (r.right_key or "").upper(),
            (r.flat_no or "").upper(),
            compact_text(r.cadastral_number or "").upper(),
            normalize_text(r.fio_original),
            normalize_text(r.share),
            normalize_text(r.reg_date),
            normalize_text(r.contract_text or r.raw_right),
        )
        if key in seen:
            continue
        seen.add(key)
        result.append(r)
    return result


def meaningful_person_value(value: Any) -> bool:
    return bool(re.search(r"[^\W_]", str(value or ""), re.UNICODE))


def reconcile_person_text(rec: OldRegistryRecord) -> str:
    if not meaningful_person_value(rec.last_name):
        return ""
    return " ".join(str(value).strip() for value in (rec.last_name, rec.first_name, rec.patronymic)
                    if meaningful_person_value(value))


def registry_validation_key(flat: Any, cadastral: Any) -> str:
    unit = clean_unit_number(flat)
    if unit:
        return unit.upper()
    cad = str(cadastral or "").strip()
    return f"КН {cad}" if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", cad) else ""


def shift_reconcile_log_rows(entries: list[list[Any]], *, after: int = 0, shift: int = 0,
                             deleted: tuple[int, ...] = ()) -> None:
    """Keep row references in result-sheet coordinates after structural edits."""
    for entry in entries:
        if not entry:
            continue
        value = entry[0]
        if isinstance(value, int):
            numbers = [value]
        elif isinstance(value, str) and re.fullmatch(r"\d+(?:,\s*\d+)*", value):
            numbers = [int(x) for x in value.split(",")]
        else:
            continue
        mapped = []
        for number in numbers:
            if number in deleted:
                mapped.append(f"удалена (до удаления: {number})")
            else:
                mapped.append(number + (shift if number > after else 0)
                              - sum(row < number for row in deleted))
        entry[0] = mapped[0] if isinstance(value, int) else ", ".join(map(str, mapped))

def is_empty_person_cells(ws, row_idx: int, cols: dict[str, int | None]) -> bool:
    vals = []
    for key in ["last", "first", "patr"]:
        col = cols.get(key)
        vals.append(ws.cell(row_idx, col).value if col else "")
    return not any(meaningful_person_value(value) for value in vals)


def highlight_reconcile_rows(ws, rows: list[int], *, share_col: int | None = None, reason: str = "") -> None:
    """Подсвечивает спорные строки сопоставления жёлтым цветом."""
    try:
        from openpyxl.styles import PatternFill
        from openpyxl.comments import Comment
    except Exception:
        return
    fill = PatternFill(fill_type="solid", fgColor="FFF2CC")
    max_col = ws.max_column
    for row_idx in rows:
        if not isinstance(row_idx, int) or row_idx <= 0:
            continue
        for c in range(1, max_col + 1):
            ws.cell(row_idx, c).fill = fill
        if share_col:
            cell = ws.cell(row_idx, share_col)
            if reason:
                try:
                    previous = cell.comment.text if cell.comment else ""
                    if previous.startswith(API_SHARE_ORIGINS):
                        message = previous if reason in previous else previous + "\n" + reason
                    else:
                        message = reason
                    cell.comment = Comment(message, "RosreestrParser")
                except Exception:
                    pass


def append_share_sum_warnings(ws, header_row: int, cols: dict[str, int | None], ambiguous: list[list[Any]]) -> int:
    """
    Пишет предупреждения, если по помещению сумма долей не равна 1.

    Важно: для общей совместной собственности доли 1/1 у каждого собственника — это нормально.
    Такие помещения не проверяем как обычную долевую собственность.
    """
    flat_col = cols.get("flat")
    share_col = cols.get("share")
    joint_col = cols.get("joint")
    if not flat_col or not share_col:
        return 0
    from fractions import Fraction
    groups: dict[str, list[tuple[int, Fraction | None, str, bool]]] = {}
    cad_col = cols.get("cad")
    for r in range(header_row + 1, ws.max_row + 1):
        flat = registry_validation_key(ws.cell(r, flat_col).value, ws.cell(r, cad_col).value if cad_col else "")
        if not flat:
            continue
        raw_share = str(ws.cell(r, share_col).value or "").strip()
        frac = parse_fraction_share(raw_share)
        joint_yes = False
        if joint_col:
            joint_yes = normalize_text(ws.cell(r, joint_col).value) == "да"
        groups.setdefault(flat.upper(), []).append((r, frac, raw_share, joint_yes))
    warning_count = 0
    for flat, items in groups.items():
        if not items:
            continue
        api_group = any(api_share_origin(ws, r, share_col) for r, _f, _raw, _j in items)
        if api_group:
            technical_rows = [r for r, _f, _raw, _j in items
                              if api_share_origin(ws, r, share_col) == API_TECHNICAL_SHARE_MARKER]
            if technical_rows:
                ambiguous.append([", ".join(map(str, technical_rows)), flat, "", "", TECHNICAL_SHARE_WARNING, ""])
                highlight_reconcile_rows(ws, technical_rows, share_col=share_col, reason=TECHNICAL_SHARE_WARNING)
                warning_count += 1
            calculated_rows = [r for r, _f, _raw, _j in items
                               if api_share_origin(ws, r, share_col) == API_CALCULATED_SHARE_MARKER]
            if calculated_rows:
                reason = "Расчётный остаток не подтверждён Росреестром API; требуется проверка."
                ambiguous.append([", ".join(map(str, calculated_rows)), flat, "", "", reason, ""])
                highlight_reconcile_rows(ws, calculated_rows, share_col=share_col, reason=reason)
                warning_count += 1
            joint_flags = [joint for _r, _f, _raw, joint in items]
            if any(joint_flags) and not all(joint_flags):
                reason = "Смешанная совместная и долевая собственность по API; требуется ручная проверка."
            elif any(f is None for _r, f, _raw, _j in items):
                reason = "Не все доли API подтверждены; требуется ручная проверка."
            else:
                reason = ""
            if reason:
                rows = [r for r, _f, _raw, _j in items]
                ambiguous.append([", ".join(map(str, rows)), flat, "", "", reason, ""])
                highlight_reconcile_rows(ws, rows, share_col=share_col, reason=reason)
                warning_count += 1
                continue
        if any(joint_yes for _r, _frac, _raw, joint_yes in items):
            # Совместная собственность: у каждого может быть 1/1, сумму не складываем.
            continue
        if any(frac is None for _r, frac, _raw, _joint in items):
            continue
        total = sum((frac for _r, frac, _raw, _joint in items if frac is not None), Fraction(0, 1))
        if total != Fraction(1, 1):
            rows = [r for r, _f, _raw, _joint in items]
            rows_text = ", ".join(str(r) for r in rows)
            shares = ", ".join(raw for _r, _f, raw, _joint in items)
            reason = f"Сумма долей по помещению = {total}, не равна 1/1"
            ambiguous.append([rows_text, flat, "", "", reason, shares])
            highlight_reconcile_rows(ws, rows, share_col=share_col, reason=reason)
            warning_count += 1
    return warning_count



def commit_old_share_transfers(
    ws,
    header_row: int,
    cols: dict[str, int | None],
    pending: list[tuple[Any, str, str, int]],
    match_log: list[list[Any]],
) -> list[tuple[str, str]]:
    """
    Применяем старые доли одной транзакцией на помещение. Если предложенные
    доли вместе не дают 1/1, не меняем НИ ОДНУ долю этого помещения.
    ФИО и номера прав, уже сопоставленные по прежним правилам, сохраняются.

    Храним ссылки на Excel-ячейки, а не номера строк: при разворачивании
    старых договоров openpyxl перемещает существующие ячейки.
    """
    from fractions import Fraction

    flat_col, share_col = cols.get("flat"), cols.get("share")
    if not flat_col or not share_col or not pending:
        return []

    groups: dict[str, list[int]] = {}
    for row_idx in range(header_row + 1, ws.max_row + 1):
        flat = clean_unit_number(ws.cell(row_idx, flat_col).value).upper()
        if flat:
            groups.setdefault(flat, []).append(row_idx)

    pending_groups: dict[str, list[tuple[Any, str, int]]] = {}
    for cell, old_share, flat, log_idx in pending:
        pending_groups.setdefault(flat.upper(), []).append((cell, old_share, log_idx))

    conflicts: list[tuple[str, str]] = []
    for flat, proposals in pending_groups.items():
        rows = groups.get(flat, [])
        valid_refs = all(
            ws.cell(cell.row, cell.column) is cell
            and cell.row in rows
            and cell.column == share_col
            for cell, _share, _log_idx in proposals
        )
        projected = {
            cell.row: str(share).strip()
            for cell, share, _log_idx in proposals
            if valid_refs
        }
        joint_col = cols.get("joint")
        joint_flags = [bool(joint_col) and normalize_text(ws.cell(r, joint_col).value) == "да" for r in rows]
        joint = any(joint_flags)
        api_group = any(api_share_origin(ws, r, share_col) for r in rows)
        protected_proposal = api_group and any(api_verified_share_cell(ws, cell.row, share_col) for cell, _s, _i in proposals)
        mixed_api_group = api_group and joint and not all(joint_flags)
        proposed_fracs = [
            parse_fraction_share(projected.get(r, ws.cell(r, share_col).value))
            for r in rows
        ]
        projected_total = (
            sum(proposed_fracs, Fraction(0, 1))
            if all(f is not None for f in proposed_fracs) else None
        )

        # В старой приватизации может остаться пустая строка с ".".
        # Существующая очистка удалит её, если остальные строки покрывают 1/1.
        removable_placeholder = False
        reg_col = cols.get("reg")
        if valid_refs and not joint and reg_col and rows:
            real_fracs = []
            placeholder_count = 0
            for row_idx, frac in zip(rows, proposed_fracs):
                reg = str(ws.cell(row_idx, reg_col).value or "").strip()
                placeholder = (not reg or reg == ".") and is_empty_person_cells(ws, row_idx, cols)
                if placeholder:
                    placeholder_count += 1
                else:
                    real_fracs.append(frac)
            removable_placeholder = (
                placeholder_count > 0
                and bool(real_fracs)
                and all(f is not None for f in real_fracs)
                and sum(real_fracs, Fraction(0, 1)) == Fraction(1, 1)
            )

        if valid_refs and not protected_proposal and not mixed_api_group and (joint or projected_total == Fraction(1, 1) or removable_placeholder):
            for cell, share, log_idx in proposals:
                cell.value = share
                record_transferred_api_share(cell)
                if 0 <= log_idx < len(match_log) and match_log[log_idx][3] == "доля предложена":
                    match_log[log_idx][3] = "доля перенесена"
            continue

        if projected_total is None:
            detail = "не все доли после переноса можно проверить"
        else:
            detail = f"сумма долей после переноса = {projected_total} вместо 1/1"
        if not valid_refs:
            detail = "после разворачивания строк не удалось однозначно связать переносимые доли"
        elif protected_proposal:
            detail = "предложение изменяет защищённую долю Росреестра API"
        elif mixed_api_group:
            detail = "смешанная совместная и долевая собственность требует ручной проверки"
        reason = (
            f"Доли старого и нового реестров расходятся: {detail}. "
            "Старые доли не применены, сохранены доли Росреестра. Требуется ручная проверка."
        )
        conflicts.append((flat, reason))
        for _cell, _share, log_idx in proposals:
            if 0 <= log_idx < len(match_log):
                log_row = match_log[log_idx]
                if log_row[3] == "доля предложена":
                    log_row[3] = "доля не перенесена"
                log_row[7] = (str(log_row[7] or "") + "; " + reason).strip("; ")
    return conflicts


def mark_old_share_conflicts(
    ws,
    header_row: int,
    cols: dict[str, int | None],
    conflicts: list[tuple[str, str]],
    ambiguous: list[list[Any]],
    match_log: list[list[Any]],
) -> None:
    """После удаления лишних строк отмечаем итоговые строки Excel."""
    flat_col = cols.get("flat")
    if not flat_col:
        return
    for flat, reason in conflicts:
        rows = [
            r for r in range(header_row + 1, ws.max_row + 1)
            if clean_unit_number(ws.cell(r, flat_col).value).upper() == flat
        ]
        row_text = ", ".join(str(r) for r in rows)
        ambiguous.append([row_text, flat, "", "", reason, ""])
        highlight_reconcile_rows(ws, rows, share_col=cols.get("share"), reason=reason)
        match_log.append([
            row_text, flat, "", "доли не перенесены",
            "проверка суммы долей по помещению", "", "", reason,
        ])


def header_score(value: Any, keywords: list[str]) -> int:
    n = normalize_text(value)
    return sum(1 for kw in keywords if kw in n)


def find_header_row(ws, max_rows: int = 30) -> tuple[int, dict[str, int]]:
    """Ищет строку заголовков по смыслу колонок."""
    best_row = 1
    best_score = -1
    best_map: dict[str, int] = {}
    for r in range(1, min(max_rows, ws.max_row) + 1):
        row_map: dict[str, int] = {}
        score = 0
        for c in range(1, ws.max_column + 1):
            val = ws.cell(r, c).value
            n = normalize_text(val)
            if not n:
                continue
            if any(k in n for k in ["фио", "правооблад", "собственник", "владелец"]):
                row_map.setdefault("fio", c); score += 3
            if "дата" in n and ("регистрац" in n or "права" in n or "право" in n):
                row_map.setdefault("date", c); score += 2
            if (
                "правооблад" not in n
                and not ("дата" in n and ("регистрац" in n or "права" in n or "право" in n))
                and (
                    n == "права"
                    or "сведения о прав" in n
                    or "правоустанавлива" in n
                    or "регистрац" in n
                    or "договор" in n
                    or ("право" in n and "фио" not in n)
                    or "документ" in n
                )
            ):
                row_map.setdefault("right", c); score += 3
            if any(k in n for k in ["номер помещения", "номер пом", "№ помещения", "помещение", "квартира", "номер кв"]):
                row_map.setdefault("flat", c); score += 2
            if "кадастров" in n:
                row_map.setdefault("cad", c); score += 2
            if any(k in n for k in ["доля", "голос"]):
                row_map.setdefault("share", c); score += 1
        if score > best_score:
            best_score = score
            best_row = r
            best_map = row_map
    return best_row, best_map


def find_new_data_sheet(wb):
    """Ищет лист нового реестра по колонке номера регистрации и ФИО."""
    for ws in wb.worksheets:
        header_row, hmap = find_header_row(ws)
        headers = [normalize_text(ws.cell(header_row, c).value) for c in range(1, ws.max_column + 1)]
        has_reg = any("номер регистрации" in h or ("регистрац" in h and "номер" in h) for h in headers)
        has_fio = any("фамилия" in h or "наименование организации" in h for h in headers)
        has_cad = any("кадастров" in h for h in headers)
        if has_reg and has_fio and has_cad:
            return ws, header_row
    return wb.active, 1


def get_col_by_header(ws, header_row: int, patterns: list[str]) -> int | None:
    for c in range(1, ws.max_column + 1):
        n = normalize_text(ws.cell(header_row, c).value)
        if all(p in n for p in patterns):
            return c
    return None


def get_new_header_columns(ws, header_row: int) -> dict[str, int | None]:
    return {
        "flat": get_col_by_header(ws, header_row, ["номер", "помещ"]) or get_col_by_header(ws, header_row, ["номер", "кварт"]),
        "cad": get_col_by_header(ws, header_row, ["кадастров"]),
        "reg": get_col_by_header(ws, header_row, ["номер", "регистрац"]),
        "reg_date": get_col_by_header(ws, header_row, ["дата", "регистрац"]),
        "share": get_col_by_header(ws, header_row, ["доля"]),
        "joint": get_col_by_header(ws, header_row, ["совмест"]),
        "room_type": get_col_by_header(ws, header_row, ["тип", "помещ"]) or get_col_by_header(ws, header_row, ["вид", "объект"]),
        "right_type": get_col_by_header(ws, header_row, ["вид", "права"]),
        "last": get_col_by_header(ws, header_row, ["фамилия"]),
        "first": get_col_by_header(ws, header_row, ["имя"]),
        "patr": get_col_by_header(ws, header_row, ["отчество"]),
    }


def read_text_docx(path: Path) -> list[list[str]]:
    try:
        from docx import Document
    except Exception as e:
        raise RuntimeError("Для чтения .docx нужен пакет python-docx. Для source-версии запустите 00_SETUP.bat; для EXE-версии скачайте свежий rosreestr_parser.zip из Releases.") from e
    doc = Document(str(path))
    rows: list[list[str]] = []
    for table in doc.tables:
        for row in table.rows:
            rows.append([cell.text.strip() for cell in row.cells])
    # Если таблиц нет, берём абзацы как одну колонку.
    if not rows:
        for p in doc.paragraphs:
            if p.text.strip():
                rows.append([p.text.strip()])
    return rows


def extract_old_records_from_rows(rows: list[list[Any]], source_file: str, sheet_name: str) -> list[OldRegistryRecord]:
    records: list[OldRegistryRecord] = []
    if not rows:
        return records

    # Превращаем список в псевдотаблицу и ищем заголовок вручную.
    best_idx = 0
    best_score = -1
    hmap: dict[str, int] = {}
    for i, row in enumerate(rows[:30]):
        local: dict[str, int] = {}
        score = 0
        for c, val in enumerate(row):
            n = normalize_text(val)
            if "фамил" in n or "наименование организации" in n:
                local.setdefault("last", c); score += 3
            elif n == "имя" or "имя (" in n:
                local.setdefault("first", c); score += 2
            elif "отчеств" in n:
                local.setdefault("patr", c); score += 2
            elif any(k in n for k in ["фио", "правооблад", "собственник"]):
                local.setdefault("fio", c); score += 3
            if "адрес" in n:
                local.setdefault("address", c); score += 3
            if "дата" in n and ("регистрац" in n or "права" in n or "право" in n):
                local.setdefault("date", c); score += 2
            if (
                "правооблад" not in n
                and not ("дата" in n and ("регистрац" in n or "права" in n or "право" in n))
                and (
                    n == "права"
                    or "сведения о прав" in n
                    or "правоустанавлива" in n
                    or "регистрац" in n
                    or "договор" in n
                    or ("право" in n and "фио" not in n)
                )
            ):
                local.setdefault("right", c); score += 3
            if any(k in n for k in ["номер помещения", "номер пом", "помещение", "квартира"]):
                local.setdefault("flat", c); score += 2
            if "кадастров" in n:
                local.setdefault("cad", c); score += 2
            if any(k in n for k in ["доля", "голос"]):
                local.setdefault("share", c); score += 1
        if score > best_score:
            best_score = score; best_idx = i; hmap = local

    for ri, row in enumerate(rows[best_idx + 1:], start=best_idx + 2):
        def cell(key: str) -> str:
            idx = hmap.get(key)
            return str(row[idx]).strip() if idx is not None and idx < len(row) and row[idx] is not None else ""

        address_text = cell("address")
        flat = clean_unit_number(cell("flat"))
        if not flat and address_text:
            flat = clean_unit_number(extract_flat_no(address_text))
        cad = extract_cadastral(cell("cad")) or cell("cad")
        fio_text = cell("fio")
        # Старые/новые реестры часто хранят ФИО раздельно: Фамилия | Имя | Отчество.
        last_part = cell("last")
        first_part = cell("first")
        patr_part = cell("patr")
        if not fio_text and (last_part or first_part or patr_part):
            fio_text = " ".join(p for p in [last_part, first_part, patr_part] if p).strip()
        right_text = cell("right")
        date_text = cell("date")
        share_text = cell("share")

        if not right_text:
            # если колонка не определилась, ищем ячейку с правом/договором в строке
            for val in row:
                txt = str(val or "")
                ntxt = normalize_text(txt)
                if "правооблад" in ntxt:
                    continue
                if any(k in ntxt for k in ["собственность", "договор", "регистрац", "правоустанавлива"]):
                    right_text = txt
                    break
        if not fio_text:
            for val in row:
                txt = str(val or "")
                if looks_like_fio(txt):
                    fio_text = txt
                    break

        fio_lines = split_fio_cell(fio_text)
        right_lines = split_multiline_cell(right_text)
        share_from_column_total = extract_share_any(share_text)

        if not fio_lines and not right_lines:
            continue
        if not right_lines:
            right_lines = [""]
        if not fio_lines:
            fio_lines = ["."]

        pair_count = max(len(fio_lines), len(right_lines))
        for idx in range(pair_count):
            fio = fio_lines[idx] if idx < len(fio_lines) else (fio_lines[0] if len(fio_lines) == 1 else ".")
            right_raw = right_lines[idx] if idx < len(right_lines) else (right_lines[0] if len(right_lines) == 1 else "")
            key, reg, reg_date, is_contract, contract_text, share_from_right = parse_right_line(right_raw)
            separate_date = clean_reg_date_any(date_text)
            if not reg_date and separate_date:
                reg_date = separate_date
            if share_from_right:
                share = share_from_right
            elif share_from_column_total:
                # Если в одной старой строке несколько ФИО и одна общая доля 1/1,
                # делим её между ФИО. Если ФИО один — берём долю как есть.
                if len(fio_lines) > 1 and len(right_lines) == 1:
                    share = divide_share(share_from_column_total, len(fio_lines))
                else:
                    share = share_from_column_total
            else:
                share = ""
            last, first, patr = split_fio_or_org(fio)
            fio_from_named_column = bool(fio_text.strip() and hmap.get("fio") is not None)
            address_surname_record = bool(not key and fio_from_named_column and (flat or address_text))
            if not key and not looks_like_fio(fio) and not address_surname_record:
                continue
            if key and fio and fio != ".":
                confidence = "высокая"
            elif address_surname_record:
                confidence = "адрес+фамилия"
            else:
                confidence = "низкая"
            records.append(OldRegistryRecord(
                source_file=source_file,
                sheet=sheet_name,
                row=ri,
                flat_no=flat,
                cadastral_number=str(cad or "").strip(),
                right_key=key,
                reg_number=reg,
                reg_date=reg_date,
                is_contract=is_contract,
                contract_text=contract_text,
                fio_original=fio,
                last_name=last,
                first_name=first,
                patronymic=patr,
                share=share,
                raw_right=right_raw,
                confidence=confidence,
                old_address=address_text,
            ))
    return records


def read_xls_rows(path: Path) -> list[tuple[str, list[list[Any]]]]:
    """
    Читает старые .xls через xlrd.
    Используется для реестров вида LicInfo.xls: Адрес / Фамилия.
    """
    try:
        import xlrd
    except Exception as e:
        raise RuntimeError("Для чтения .xls нужен пакет xlrd. Для source-версии запустите 00_SETUP.bat; для EXE-версии скачайте свежий rosreestr_parser.zip из Releases.") from e

    book = xlrd.open_workbook(str(path))
    result: list[tuple[str, list[list[Any]]]] = []
    for sheet in book.sheets():
        rows: list[list[Any]] = []
        for r in range(sheet.nrows):
            row: list[Any] = []
            for c in range(sheet.ncols):
                cell = sheet.cell(r, c)
                value: Any = cell.value
                if cell.ctype == xlrd.XL_CELL_DATE:
                    try:
                        value = xlrd.xldate.xldate_as_datetime(value, book.datemode)
                    except Exception:
                        pass
                row.append(value)
            rows.append(row)
        result.append((sheet.name, rows))
    return result


def extract_old_registry_records(path: Path) -> list[OldRegistryRecord]:
    ext = path.suffix.lower()
    records: list[OldRegistryRecord] = []
    if ext in [".xlsx", ".xlsm", ".xltx", ".xltm"]:
        from openpyxl import load_workbook
        wb = load_workbook(path, data_only=True)
        for ws in wb.worksheets:
            rows = [[ws.cell(r, c).value for c in range(1, ws.max_column + 1)] for r in range(1, ws.max_row + 1)]
            records.extend(extract_old_records_from_rows(rows, path.name, ws.title))
    elif ext == ".xls":
        for sheet_name, rows in read_xls_rows(path):
            records.extend(extract_old_records_from_rows(rows, path.name, sheet_name))
    elif ext == ".docx":
        rows = read_text_docx(path)
        records.extend(extract_old_records_from_rows(rows, path.name, "DOCX"))
    else:
        raise RuntimeError(f"Формат старого реестра пока не поддержан: {ext}. Поддерживаются .xlsx/.xlsm/.xls/.docx")
    apply_inferred_shares(records)
    return records


def copy_row_style(ws, src_row: int, dst_row: int) -> None:
    for c in range(1, ws.max_column + 1):
        src = ws.cell(src_row, c)
        dst = ws.cell(dst_row, c)
        dst._style = copy(src._style)
        if src.number_format:
            dst.number_format = src.number_format
        if src.alignment:
            dst.alignment = copy(src.alignment)
        if src.font:
            dst.font = copy(src.font)
        if src.fill:
            dst.fill = copy(src.fill)
        if src.border:
            dst.border = copy(src.border)


def set_cell(ws, row_idx: int, col_idx: int | None, value: Any) -> None:
    if col_idx:
        ws.cell(row_idx, col_idx).value = value


def dedupe_ambiguous_rows(rows: list[list[Any]]) -> list[list[Any]]:
    """
    Убирает повторы в листе «Неоднозначные».
    Ключ: номер помещения + номер права + причина.
    """
    result: list[list[Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for row in rows:
        flat = str(row[1] if len(row) > 1 else "").strip()
        reg = str(row[2] if len(row) > 2 else "").strip()
        reason = normalize_text(row[4] if len(row) > 4 else "")
        key = (flat.upper(), compact_text(reg).upper(), reason)
        if key in seen:
            continue
        seen.add(key)
        result.append(row)
    return result


def is_org_name(value: str) -> bool:
    t = normalize_text(value)
    return any(k in t for k in ["ооо", "ао", "пао", "зао", "нко", "тсж", "жск", "администрац", "муницип", "собственность рф", "российская федерация"])


def fraction_to_roskvartal_share(value: Any, joint: bool = False) -> str:
    if joint:
        return "1"
    s = str(value or "").strip()
    if not s or s == ".":
        return ""
    if s == "1/1":
        return "1"
    return s


def roskvartal_document_type(row: dict[str, Any]) -> str:
    """Тип документа/вида права для Roskvartal."""
    raw_right = str(row.get("right_type") or "").strip()
    t = normalize_text(raw_right)
    reg = str(row.get("reg") or "").strip()
    share = str(row.get("share") or "").strip()
    if reg == "." or "договор" in normalize_text(reg) or "договор" in t or "старое право" in t:
        return "Договор / старое право"
    if row.get("joint") or "совмест" in t:
        return "Общая совместная собственность"
    if "долев" in t:
        return "Общая долевая собственность"
    if share and share not in {"1", "1/1", "."}:
        return "Общая долевая собственность"
    return "Собственность"


def roskvartal_person_name(last: Any, first: Any, patr: Any) -> tuple[str, str]:
    parts = [str(last or "").strip(), str(first or "").strip(), str(patr or "").strip()]
    clean = [p for p in parts if p and p != "."]
    if not clean:
        return ".", ""
    if len(clean) == 1 and is_org_name(clean[0]):
        return "", clean[0]
    return " ".join(clean), ""


def infer_roskvartal_room_type(row: dict[str, Any]) -> str:
    # Roskvartal принимает тип так, как он указан в справочной информации Росреестра.
    for key in ["type", "Тип помещения", "Тип объекта", "Вид объекта", "Назначение"]:
        val = str(row.get(key) or "").strip()
        if val and val != ".":
            return val
    return "Квартира"


def build_roskvartal_sheet_from_data(wb, *, source_sheet: str = "Данные", target_sheet: str = "Roskvartal") -> None:
    from openpyxl.styles import Font, Alignment
    from openpyxl.utils import get_column_letter

    if source_sheet not in wb.sheetnames:
        return
    ws = wb[source_sheet]
    headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}

    def col(*names: str) -> int | None:
        for name in names:
            c = headers.get(normalize_text(name))
            if c:
                return c
        return None

    col_flat = col("Номер помещения (обяз.)", "Номер помещения")
    col_area = col("Площадь помещения, м2 (обяз.)", "Площадь помещения")
    col_cad = col("Кадастровый номер")
    col_joint = col('Признак совместной собс. ("да" для сов. собс.)', "Признак совместной собственности")
    col_share = col("Доля (1/1, 1/2, 1/3 и т.д.) (обяз., сумма в помещении должна быть 1/1)", "Доля")
    col_reg = col("Номер регистрации (обяз.)", "Номер регистрации")
    col_date = col("Дата регистрации")
    col_last = col("Фамилия / Наименование организации (обяз.)", "Фамилия", "ФИО собственника")
    col_first = col("Имя (обяз. для физ лиц)", "Имя")
    col_patr = col("Отчество")
    col_type = col("Тип помещения", "Вид объекта", "Тип объекта", "Назначение")
    col_right_type = col("Вид права", "Тип документа", "Вид права Росреестра")

    # Если источник содержит полный лист «Все сведения», подхватываем оттуда вид объекта по КН.
    full_type_by_cad: dict[str, str] = {}
    if "Все сведения" in wb.sheetnames:
        full_ws = wb["Все сведения"]
        full_headers = {normalize_text(full_ws.cell(1, c).value): c for c in range(1, full_ws.max_column + 1) if full_ws.cell(1, c).value}
        cad_c = full_headers.get(normalize_text("Кадастровый номер"))
        field_c = full_headers.get(normalize_text("Поле"))
        val_c = full_headers.get(normalize_text("Значение"))
        if cad_c and field_c and val_c:
            for rr in range(2, full_ws.max_row + 1):
                field_name = normalize_text(full_ws.cell(rr, field_c).value)
                if "вид объекта" in field_name:
                    cad_val = str(full_ws.cell(rr, cad_c).value or "").strip()
                    val = str(full_ws.cell(rr, val_c).value or "").strip()
                    if cad_val and val and val != ".":
                        full_type_by_cad.setdefault(cad_val, val)

    rows: list[dict[str, Any]] = []
    for r in range(2, ws.max_row + 1):
        def get(c: int | None) -> Any:
            return ws.cell(r, c).value if c else ""
        flat = str(get(col_flat) or "").strip()
        if not flat:
            continue
        rows.append({
            "row_idx": r,
            "flat": flat,
            "area": str(get(col_area) or "").strip(),
            "cad": str(get(col_cad) or "").strip(),
            "joint": normalize_text(get(col_joint)) == "да",
            "share": str(get(col_share) or "").strip(),
            "reg": str(get(col_reg) or "").strip(),
            "date": str(get(col_date) or "").strip(),
            "last": str(get(col_last) or "").strip(),
            "first": str(get(col_first) or "").strip(),
            "patr": str(get(col_patr) or "").strip(),
            "type": str(get(col_type) or full_type_by_cad.get(str(get(col_cad) or "").strip(), "")).strip(),
            "right_type": str(get(col_right_type) or "").strip(),
            "share_comment": ws.cell(r, col_share).comment if col_share else None,
            "share_origin": api_share_origin(ws, r, col_share),
            "share_fill": ws.cell(r, col_share).fill if col_share else None,
        })

    if target_sheet in wb.sheetnames:
        del wb[target_sheet]
    out = wb.create_sheet(target_sheet)
    for i, h in enumerate(ROSKVARTAL_HEADERS, start=1):
        out.cell(1, i).value = h
        out.cell(1, i).font = Font(bold=True)
        out.cell(1, i).alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    widths = {1: 16, 2: 16, 3: 18, 4: 38, 5: 30, 6: 12, 7: 18, 8: 28, 9: 18, 10: 24, 11: 18, 12: 18}
    for idx, width in widths.items():
        out.column_dimensions[get_column_letter(idx)].width = width
    try:
        out.freeze_panes = "A2"
    except Exception:
        pass

    distinct_cads_by_flat: dict[str, set[str]] = {}
    for row in rows:
        flat_key = clean_unit_number(row.get("flat")) or str(row.get("flat") or "").upper()
        cad = str(row.get("cad") or "").strip()
        if flat_key and cad and cad != ".":
            distinct_cads_by_flat.setdefault(flat_key, set()).add(cad)

    used_row_ids: set[int] = set()
    output_rows: list[list[Any]] = []
    output_sources: list[list[dict[str, Any]]] = []

    def append_ros_row(base: dict[str, Any], fio: str, org: str, share: str, doc_type: str | None = None, sources: list[dict[str, Any]] | None = None) -> None:
        flat_key = clean_unit_number(base.get("flat")) or str(base.get("flat") or "").upper()
        unique = "да" if len(distinct_cads_by_flat.get(flat_key, set())) > 1 else "нет"
        output_sources.append(sources or [base])
        if doc_type is None and base.get("reg") == "." and base.get("share_origin") in {API_TECHNICAL_SHARE_MARKER, API_CALCULATED_SHARE_MARKER}:
            # No confirmed document: do not label a placeholder as an old contract.
            doc_type = ""
        output_rows.append([
            base.get("flat") or ".",
            base.get("area") or ".",
            infer_roskvartal_room_type(base),
            fio or ".",
            org or "",
            share,
            roskvartal_document_type(base) if doc_type is None else doc_type,
            base.get("reg") or ".",
            base.get("date") or "",
            "",
            "",
            unique,
        ])

    joint_groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for row in rows:
        if row.get("joint"):
            key = (
                (clean_unit_number(row.get("flat")) or str(row.get("flat") or "")).upper(),
                str(row.get("cad") or ""),
                normalize_reg_key(str(row.get("reg") or "")) or str(row.get("reg") or ""),
            )
            joint_groups.setdefault(key, []).append(row)

    for _key, group in joint_groups.items():
        for row in group:
            used_row_ids.add(int(row["row_idx"]))
        base = group[0]
        fio_parts: list[str] = []
        org_parts: list[str] = []
        for row in group:
            fio, org = roskvartal_person_name(row.get("last"), row.get("first"), row.get("patr"))
            if fio and fio != ".":
                fio_parts.append(fio)
            if org:
                org_parts.append(org)
        append_ros_row(base, ", ".join(fio_parts) if fio_parts else ".", ", ".join(org_parts), "1", "Общая совместная собственность", sources=group)

    for row in rows:
        if int(row["row_idx"]) in used_row_ids:
            continue
        fio, org = roskvartal_person_name(row.get("last"), row.get("first"), row.get("patr"))
        append_ros_row(row, fio, org, fraction_to_roskvartal_share(row.get("share"), joint=False))

    for r_idx, row in enumerate(output_rows, start=2):
        for c_idx, val in enumerate(row, start=1):
            cell = out.cell(r_idx, c_idx)
            cell.value = val
            if c_idx in {1, 8, 9}:
                cell.number_format = "@"
        from openpyxl.comments import Comment
        sources = output_sources[r_idx - 2]
        comments = list(dict.fromkeys(source["share_comment"].text for source in sources if source["share_comment"]))
        if comments:
            out.cell(r_idx, 6).comment = Comment("\n\n".join(comments), "RosreestrParser")
        for source in sources:
            fill = source["share_fill"]
            if fill is not None and fill.patternType == "solid" and str(fill.fgColor.rgb).endswith("FFF2CC"):
                for cell in out[r_idx]:
                    cell.fill = copy(fill)
                break


def restore_roskvartal_data(wb, input_path: Path) -> bool:
    """Recover the lossless source from its paired log, not from import-only columns."""
    if "Roskvartal" not in wb.sheetnames or "Данные" in wb.sheetnames:
        return False
    from openpyxl import Workbook, load_workbook
    tag = wb.properties.identifier
    tagged = isinstance(tag, str) and tag.startswith("rosreestr-parser:roskvartal:")
    headers = REQUIRED_HEADERS + ROSKVARTAL_INTERNAL_DATA_HEADERS

    def projection(ws):
        return [tuple(str(ws.cell(r, c).value or "") for c in range(1, len(ROSKVARTAL_HEADERS) + 1))
                for r in range(1, ws.max_row + 1)]

    candidates = dict.fromkeys(build_log_output_path(input_path, kind) for kind in ("result", "matched"))
    matches = []
    for path in candidates:
        if not path.exists():
            continue
        with_log = load_workbook(path)
        try:
            if tagged and with_log.properties.identifier != tag:
                continue
            if "Данные" not in with_log.sheetnames:
                continue
            source = with_log["Данные"]
            by_header = {normalize_text(cell.value): cell.column for cell in source[1] if cell.value}
            if not all(normalize_text(h) in by_header for h in headers):
                continue
            tmp = Workbook()
            tmp.active.title = "Данные"
            dst = tmp.active
            for c, header in enumerate(headers, 1):
                for r in range(1, source.max_row + 1):
                    old = source.cell(r, by_header[normalize_text(header)])
                    new = dst.cell(r, c, old.value)
                    new.number_format = old.number_format
                    new.fill = copy(old.fill)
                    if old.comment:
                        new.comment = copy(old.comment)
            build_roskvartal_sheet_from_data(tmp)
            if projection(tmp["Roskvartal"]) == projection(wb["Roskvartal"]):
                if "Здания и участки" in with_log.sheetnames:
                    aux = tmp.create_sheet("Здания и участки")
                    for row in with_log["Здания и участки"].iter_rows():
                        for old in row:
                            cell = aux.cell(old.row, old.column, old.value)
                            cell.number_format = old.number_format
                            cell.fill = copy(old.fill)
                            if old.comment:
                                cell.comment = copy(old.comment)
                matches.append(tmp)
            else:
                tmp.close()
        finally:
            with_log.close()
    if len(matches) != 1:
        for tmp in matches:
            tmp.close()
        raise ValueError("Roskvartal: нужен соответствующий исходному результату log-файл с листом «Данные». Не изменяйте импортный лист отдельно от служебного файла.")
    tmp = matches[0]
    dst = wb.create_sheet("Данные", 0)
    for row in tmp["Данные"].iter_rows():
        for old in row:
            cell = dst.cell(old.row, old.column, old.value)
            cell.number_format = old.number_format
            cell.fill = copy(old.fill)
            if old.comment:
                cell.comment = copy(old.comment)
    if "Здания и участки" in tmp.sheetnames and "Здания и участки" not in wb.sheetnames:
        aux = wb.create_sheet("Здания и участки")
        for row in tmp["Здания и участки"].iter_rows():
            for old in row:
                cell = aux.cell(old.row, old.column, old.value)
                cell.number_format = old.number_format
                cell.fill = copy(old.fill)
                if old.comment:
                    cell.comment = copy(old.comment)
    tmp.close()
    wb.active = wb.index(dst)
    return True


def append_sheet_rows(wb, name: str, headers: list[str], rows: list[list[Any]]) -> None:
    if name in wb.sheetnames:
        del wb[name]
    ws = wb.create_sheet(name)
    for c, h in enumerate(headers, start=1):
        ws.cell(1, c).value = h
    for r, row in enumerate(rows, start=2):
        for c, v in enumerate(row, start=1):
            ws.cell(r, c).value = v
    for c in range(1, len(headers) + 1):
        ws.column_dimensions[ws.cell(1, c).column_letter].width = 24
    try:
        ws.freeze_panes = "A2"
    except Exception:
        pass


def split_old_search_result_sheets(wb) -> None:
    """
    Если новый реестр был создан старой версией, в листе «Спорные результаты»
    могли лежать и реальные спорные случаи, и обычные отклонённые строки выдачи.
    Разносим их по двум листам.
    """
    source_name = "Спорные результаты"
    if source_name not in wb.sheetnames:
        return
    src = wb[source_name]
    rows = list(src.iter_rows(values_only=True))
    if not rows:
        return

    headers = [str(v or "") for v in rows[0]]
    rejected_rows: list[list[Any]] = []
    disputed_rows: list[list[Any]] = []

    for row in rows[1:]:
        values = list(row)
        joined = normalize_text(" ".join(str(v or "") for v in values))
        # Обычные отклонения выдачи обычно содержат решения/причины "отклонено", "не совпал", "не подходит".
        is_rejected = any(x in joined for x in [
            "отклон",
            "не совпал",
            "не совпадает",
            "не подходит",
            "другой дом",
            "другая квартира",
            "не точное совпадение",
        ])
        if is_rejected:
            rejected_rows.append(values)
        else:
            disputed_rows.append(values)

    del wb[source_name]
    append_sheet_rows(wb, "Отклонённые результаты поиска", headers, rejected_rows)
    append_sheet_rows(wb, "Спорные результаты", headers, disputed_rows)


def remove_redundant_placeholder_rows(ws, header_row: int, cols: dict[str, int | None], ambiguous: list[list[Any]], match_log: list[list[Any]]) -> int:
    """
    Удаляет лишние строки-заготовки с правом "." после сопоставления,
    если остальные строки этого помещения уже покрывают долю 1/1.

    Это исправляет ситуацию:
    - парсер создал строку "." под старую приватизацию;
    - сопоставление развернуло старых собственников;
    - строка "." осталась лишней и ломает сумму долей.
    """
    flat_col = cols.get("flat")
    share_col = cols.get("share")
    reg_col = cols.get("reg")
    if not flat_col or not share_col or not reg_col:
        return 0

    groups: dict[str, list[int]] = {}
    for r in range(header_row + 1, ws.max_row + 1):
        flat = clean_unit_number(ws.cell(r, flat_col).value)
        if flat:
            groups.setdefault(flat.upper(), []).append(r)

    rows_to_delete: list[int] = []
    try:
        from fractions import Fraction
        for flat, rows in groups.items():
            placeholder_rows: list[int] = []
            real_fracs: list[Any] = []
            unknown_real_share = False
            api_group = any(api_share_origin(ws, r, share_col) for r in rows)
            for r in rows:
                reg = str(ws.cell(r, reg_col).value or "").strip()
                share = str(ws.cell(r, share_col).value or "").strip()
                is_placeholder = (not reg or reg == ".") and is_empty_person_cells(ws, r, cols)
                frac = parse_fraction_share(share)
                if is_placeholder:
                    placeholder_rows.append(r)
                elif frac is not None:
                    real_fracs.append(frac)
                else:
                    unknown_real_share = True
            if api_group and unknown_real_share:
                continue  # the known fractions alone do not prove that no placeholder is needed
            if placeholder_rows and real_fracs:
                total = sum(real_fracs, Fraction(0, 1))
                if total == Fraction(1, 1):
                    rows_to_delete.extend(placeholder_rows)
                    ambiguous.append([
                        ", ".join(str(r) for r in placeholder_rows),
                        flat,
                        ".",
                        "",
                        "Удалена лишняя строка '.' после полного сопоставления долей 1/1",
                        "",
                    ])
                    for r in placeholder_rows:
                        match_log.append([r, flat, ".", "удалено", "лишняя строка '.'", "", "", "Остальные строки помещения покрывают 1/1"])
    except Exception:
        return 0

    deleted = tuple(sorted(set(rows_to_delete)))
    for r in reversed(deleted):
        ws.delete_rows(r, 1)
    shift_reconcile_log_rows(match_log, deleted=deleted)
    shift_reconcile_log_rows(ambiguous, deleted=deleted)
    return len(deleted)


def build_reconcile_validation_rows(ws, header_row: int, cols: dict[str, int | None]) -> list[list[Any]]:
    """Проверка итогового файла после сопоставления."""
    rows: list[list[Any]] = []
    now = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
    flat_col = cols.get("flat")
    share_col = cols.get("share")
    joint_col = cols.get("joint")

    def add(level: str, row_idx: Any, field: str, message: str) -> None:
        rows.append([now, level, ws.title, row_idx, field, message])

    # Доли по помещению.
    if flat_col and share_col:
        from fractions import Fraction
        groups: dict[str, list[tuple[int, Any, str, bool]]] = {}
        cad_col = cols.get("cad")
        for r in range(header_row + 1, ws.max_row + 1):
            raw_flat = ws.cell(r, flat_col).value
            cad = ws.cell(r, cad_col).value if cad_col else ""
            if not clean_unit_number(raw_flat):
                add("Предупреждение", r, "Номер помещения",
                    f"Номер помещения отсутствует; КН {cad or '.'}. Не подставлен вымышленный номер; проверьте требования импорта.")
            flat = registry_validation_key(raw_flat, cad)
            if not flat:
                continue
            raw_share = str(ws.cell(r, share_col).value or "").strip()
            frac = parse_fraction_share(raw_share)
            joint_yes = False
            if joint_col:
                joint_yes = normalize_text(ws.cell(r, joint_col).value) == "да"
            groups.setdefault(flat.upper(), []).append((r, frac, raw_share, joint_yes))

        for flat, items in groups.items():
            if any(api_share_origin(ws, r, share_col) for r, _f, _raw, _j in items):
                joint_flags = [j for _r, _f, _raw, j in items]
                row_text = ", ".join(str(r) for r, _f, _raw, _j in items)
                technical_rows = [r for r, _f, _raw, _j in items
                                  if api_share_origin(ws, r, share_col) == API_TECHNICAL_SHARE_MARKER]
                if technical_rows:
                    add("Предупреждение", ", ".join(map(str, technical_rows)), "Доля", TECHNICAL_SHARE_WARNING)
                calculated_rows = [r for r, _f, _raw, _j in items
                                   if api_share_origin(ws, r, share_col) == API_CALCULATED_SHARE_MARKER]
                if calculated_rows:
                    add("Предупреждение", ", ".join(map(str, calculated_rows)), "Доля", "Расчётный остаток не подтверждён Росреестром API; требуется проверка.")
                if any(joint_flags) and not all(joint_flags):
                    add("Предупреждение", row_text, "Доля", "Смешанная совместная и долевая собственность по API; требуется проверка.")
                    continue
                if any(f is None for _r, f, _raw, _j in items):
                    add("Предупреждение", row_text, "Доля", "Не все доли API подтверждены; требуется проверка.")
                    continue
            if any(joint_yes for _r, _frac, _raw, joint_yes in items):
                # Совместная собственность: 1/1 у каждого совместного собственника допустимо.
                continue
            if any(frac is None for _r, frac, raw, _joint in items if raw and raw != "."):
                bad = ", ".join(f"{r}: {raw}" for r, frac, raw, _joint in items if raw and raw != "." and frac is None)
                add("Ошибка", ", ".join(str(r) for r, _f, _raw, _joint in items), "Доля", f"Некорректная доля по помещению {flat}: {bad}")
                continue
            fracs = [frac for _r, frac, raw, _joint in items if frac is not None]
            if not fracs:
                continue
            total = sum(fracs, Fraction(0, 1))
            if total != Fraction(1, 1):
                shares = ", ".join(raw for _r, _f, raw, _joint in items)
                add("Ошибка", ", ".join(str(r) for r, _f, _raw, _joint in items), "Доля", f"Сумма долей по помещению {flat} = {total}, не равна 1/1. Доли: {shares}")

    # Шумные предупреждения по одинаковому КН + номеру права намеренно не пишем.
    # Для долевой/совместной собственности это часто нормальная ситуация.
    return rows


def stable_share_from_old_records(records: list[OldRegistryRecord]) -> str:
    # Возвращает долю, если по группе старых записей есть ровно одна устойчивая
    # непустая доля. Используется для спорных случаев: ФИО не переносим, но
    # известную долю по сохранившемуся номеру права переносим.
    shares: list[str] = []
    seen: set[str] = set()
    for rec in records or []:
        share = str(getattr(rec, "share", "") or "").strip()
        if not share or share == ".":
            continue
        key = normalize_text(share)
        if key not in seen:
            seen.add(key)
            shares.append(share)
    return shares[0] if len(shares) == 1 else ""


def apply_stable_share_to_ambiguous_row(
    ws,
    header_row: int,
    cols: dict[str, int | None],
    row_idx: int,
    flat: str,
    reg_raw: str,
    records: list[OldRegistryRecord],
    transfer_shares: bool,
    match_log: list[list[Any]],
    note: str,
    pending_share_overrides: list[tuple[Any, str, str, int]] | None = None,
) -> str:
    # При неоднозначном ФИО переносит только устойчивую долю из старого реестра.
    if not transfer_shares or not cols.get("share") or not records:
        return ""

    stable_share = stable_share_from_old_records(records)
    if not stable_share:
        return ""

    if should_skip_old_share_override(ws, header_row, cols, row_idx, flat, stable_share, expanded=False):
        current = ws.cell(row_idx, cols.get("share")).value if cols.get("share") else ""
        msg = f"устойчивая доля {stable_share} не перенесена, сохранена доля Росреестра {current}"
        match_log.append([row_idx, flat, reg_raw, "доля не перенесена", "неоднозначное ФИО", "", stable_share, f"{note}; {msg}"])
        return msg

    old_value = ws.cell(row_idx, cols.get("share")).value if cols.get("share") else ""
    sources = "; ".join(f"{r.source_file}/{r.sheet}/строка {r.row}" for r in records[:5])
    if pending_share_overrides is None:
        set_cell(ws, row_idx, cols.get("share"), stable_share)
        status = "доля перенесена"
        msg = f"ФИО неоднозначны, но доля перенесена по совпавшему номеру права: {old_value} -> {stable_share}"
    else:
        pending_share_overrides.append((ws.cell(row_idx, cols["share"]), stable_share, flat, len(match_log)))
        status = "доля предложена"
        msg = f"ФИО неоднозначны, доля {stable_share} проверяется перед переносом"
    match_log.append([row_idx, flat, reg_raw, status, "неоднозначное ФИО, устойчивая доля", "", stable_share, f"{note}; {sources}"])
    return msg


def reconcile_registries(
    new_path: Path,
    old_path: Path | str | list[Path],
    output_path: Path,
    *,
    transfer_shares: bool = True,
    allow_contracts_for_empty_right: bool = True,
    expand_empty_right_rows: bool = True,
    preserve_existing_fio: bool = True,
    allow_address_surname_match: bool = False,
    export_format: str = "burmistr",
) -> dict[str, Any]:
    from openpyxl import load_workbook

    if isinstance(old_path, list):
        old_paths = old_path
    else:
        old_paths = resolve_old_registry_paths(old_path)
        if not old_paths and old_path:
            old_paths = [Path(str(old_path))]

    old_records: list[OldRegistryRecord] = []
    for one_old_path in old_paths:
        old_records.extend(extract_old_registry_records(Path(one_old_path)))
    old_records = dedupe_old_records(old_records)

    reg_index: dict[str, list[OldRegistryRecord]] = {}
    contract_by_flat: dict[str, list[OldRegistryRecord]] = {}
    surname_by_flat: dict[str, list[OldRegistryRecord]] = {}
    for rec in old_records:
        if rec.right_key:
            if rec.is_contract:
                if rec.flat_no:
                    contract_by_flat.setdefault(rec.flat_no.upper(), []).append(rec)
            else:
                reg_index.setdefault(rec.right_key, []).append(rec)
        elif rec.flat_no and rec.last_name and rec.last_name != ".":
            # Низкоуверенный реестр без прав: Адрес + Фамилия.
            surname_by_flat.setdefault(rec.flat_no.upper(), []).append(rec)

    wb = load_workbook(new_path)
    restore_roskvartal_data(wb, new_path)

    split_old_search_result_sheets(wb)

    # Старые файлы парсинга могли содержать шумные служебные листы.
    # При сопоставлении пересобираем их заново, чтобы не переносить старый шум в итоговый файл.
    for noisy_sheet in ["Проверка", "Дубли", "Неоднозначные", "Сопоставление", "Распознанный старый реестр", "Сводка сопоставления"]:
        if noisy_sheet in wb.sheetnames:
            del wb[noisy_sheet]

    ws, header_row = find_new_data_sheet(wb)
    cols = get_new_header_columns(ws, header_row)

    new_rows_by_flat: dict[str, int] = {}
    new_rows_by_flat_reg: dict[tuple[str, str], list[int]] = {}
    quiet_right_groups: dict[tuple[str, str], list[tuple[str, str, bool]]] = {}
    for r in range(header_row + 1, ws.max_row + 1):
        f = clean_unit_number(ws.cell(r, cols["flat"]).value if cols.get("flat") else "")
        if f:
            f_key = f.upper()
            new_rows_by_flat[f_key] = new_rows_by_flat.get(f_key, 0) + 1
            reg_val = str(ws.cell(r, cols["reg"]).value if cols.get("reg") else "").strip()
            reg_key_val = normalize_reg_key(reg_val)
            if reg_key_val:
                key = (f_key, reg_key_val)
                new_rows_by_flat_reg.setdefault(key, []).append(r)
                share_col, joint_col = cols.get("share"), cols.get("joint")
                quiet_right_groups.setdefault(key, []).append((
                    api_share_origin(ws, r, share_col),
                    str(ws.cell(r, share_col).value or "") if share_col else "",
                    bool(joint_col) and normalize_text(ws.cell(r, joint_col).value) == "да",
                ))

    recognized_rows = []
    for rec in old_records:
        recognized_rows.append([
            rec.source_file, rec.sheet, rec.row, rec.flat_no, rec.cadastral_number,
            rec.old_address, rec.right_key, rec.reg_number, rec.reg_date, "да" if rec.is_contract else "",
            rec.fio_original, rec.last_name, rec.first_name, rec.patronymic,
            rec.share, rec.raw_right, rec.confidence,
        ])

    match_log: list[list[Any]] = []
    ambiguous: list[list[Any]] = []
    pending_share_overrides: list[tuple[Any, str, str, int]] = []
    stats = {"matched_by_reg": 0, "matched_by_contract": 0, "matched_by_address_surname": 0, "expanded_rows": 0, "ambiguous": 0, "not_found": 0, "skipped_existing": 0}

    def try_address_surname_match(row_idx: int, flat: str, reg_raw: str) -> bool:
        """Низкоуверенное сопоставление по реестру Адрес+Фамилия."""
        if not flat:
            return False
        records = surname_by_flat.get(flat.upper(), [])
        if not records:
            return False

        variants = "; ".join(
            f"{r.fio_original} [{r.old_address or 'без адреса'}; {r.source_file}:{r.row}]"
            for r in records
        )

        if not allow_address_surname_match:
            stats["ambiguous"] += 1
            reason = "Адрес+Фамилия: слабое сопоставление отключено, ФИО не перенесено"
            ambiguous.append([row_idx, flat, reg_raw, "", reason, variants])
            highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
            match_log.append([row_idx, flat, reg_raw, "не перенесено", "адрес + фамилия отключено", "", "", variants])
            return True

        if len(records) == 1 and new_rows_by_flat.get(flat.upper(), 0) == 1:
            rec = records[0]
            if preserve_existing_fio and not is_empty_person_cells(ws, row_idx, cols):
                stats["skipped_existing"] += 1
                match_log.append([row_idx, flat, reg_raw, "пропущено", "Адрес+Фамилия: ФИО уже заполнено", rec.fio_original, "", f"{rec.source_file} / {rec.sheet} / строка {rec.row}"])
                return True
            set_cell(ws, row_idx, cols.get("last"), rec.last_name or ".")
            set_cell(ws, row_idx, cols.get("first"), rec.first_name or ".")
            set_cell(ws, row_idx, cols.get("patr"), rec.patronymic or ".")
            stats["matched_by_address_surname"] += 1
            reason = "Адрес+Фамилия: перенесено с низкой уверенностью, проверить вручную"
            ambiguous.append([row_idx, flat, reg_raw, "", reason, variants])
            stats["ambiguous"] += 1
            highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
            match_log.append([
                row_idx, flat, reg_raw, "найдено", "адрес + фамилия (низкая уверенность, подсвечено)",
                reconcile_person_text(rec), "", f"{rec.source_file} / {rec.sheet} / строка {rec.row}; адрес: {rec.old_address}",
            ])
            return True

        stats["ambiguous"] += 1
        reason = "Адрес+Фамилия: неоднозначное сопоставление"
        if len(records) > 1:
            reason += f"; в старом реестре несколько строк по помещению {flat}"
        if new_rows_by_flat.get(flat.upper(), 0) > 1:
            reason += f"; в новом реестре несколько строк по помещению {flat}"
        ambiguous.append([row_idx, flat, reg_raw, "", reason, variants])
        highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
        match_log.append([row_idx, flat, reg_raw, "неоднозначно", "адрес + фамилия", "", "", variants])
        return True

    # Идём снизу вверх, чтобы можно было вставлять строки для разворачивания договоров.
    for row_idx in range(ws.max_row, header_row, -1):
        flat = clean_unit_number(ws.cell(row_idx, cols["flat"]).value if cols.get("flat") else "")
        reg_raw = str(ws.cell(row_idx, cols["reg"]).value if cols.get("reg") else "").strip()
        share_current = str(ws.cell(row_idx, cols["share"]).value if cols.get("share") else "").strip()
        reg_key = normalize_reg_key(reg_raw)

        chosen: list[OldRegistryRecord] = []
        match_type = ""
        comment = ""

        should_expand = False
        if reg_key:
            records = reg_index.get(reg_key, [])
            if records and quiet_group_needs_review(quiet_right_groups.get((flat.upper(), reg_key), []), records, flat):
                reason = "Один номер права в нескольких строках API с разными/неизвестными долями или числом записей; ФИО по порядку не перенесено."
                stats["ambiguous"] += 1
                ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in records)])
                highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
                match_log.append([row_idx, flat, reg_raw, "не перенесено", "неоднозначное соответствие строк API", "", "", reason])
                continue
            if len(records) == 1:
                chosen = records
                match_type = "номер регистрации"
            elif len(records) > 1:
                by_flat = [r for r in records if flat and r.flat_no.upper() == flat.upper()]
                if len(by_flat) == 1:
                    chosen = by_flat
                    match_type = "номер регистрации + помещение"
                elif len(by_flat) > 1 and expand_empty_right_rows:
                    # В старых реестрах один номер регистрации может повторяться на нескольких ФИО
                    # по одному помещению. Если в новом реестре есть несколько строк с этим правом,
                    # привязываем по порядку. Если в Росреестре совместная собственность одной строкой —
                    # разворачиваем в несколько строк с признаком совместной собственности.
                    same_new_rows = sorted(new_rows_by_flat_reg.get((flat.upper(), reg_key), [])) if flat else []
                    joint_col = cols.get("joint")
                    is_joint_row = False
                    if joint_col:
                        is_joint_row = normalize_text(ws.cell(row_idx, joint_col).value) == "да"

                    if is_joint_row and len(same_new_rows) <= 1:
                        chosen = by_flat
                        match_type = "совместная собственность, развёрнуто по старому реестру"
                        should_expand = True
                        stats["ambiguous"] += 1
                        reason = "Совместная собственность развёрнута по старому реестру, проверить вручную"
                        ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in by_flat)])
                        highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
                    elif same_new_rows:
                        ordinal = same_new_rows.index(row_idx) if row_idx in same_new_rows else 0
                        if len(same_new_rows) < len(by_flat):
                            # Если старых записей несколько, но это один и тот же ФИО
                            # из разных старых файлов/строк, это не неоднозначность.
                            # Схлопываем варианты и переносим единственного человека.
                            unique_by_person: dict[str, OldRegistryRecord] = {}
                            for rec in by_flat:
                                person_key = normalize_text(" ".join([rec.last_name, rec.first_name, rec.patronymic])) or normalize_text(rec.fio_original)
                                share_key = normalize_text(rec.share)
                                unique_by_person.setdefault(f"{person_key}|{share_key}", rec)
                            if len(unique_by_person) == 1:
                                chosen = [next(iter(unique_by_person.values()))]
                                should_expand = False
                                match_type = "номер регистрации + помещение, одинаковый ФИО в старых реестрах"
                            else:
                                stats["ambiguous"] += 1
                                reason = f"Старых записей по праву больше ({len(by_flat)}), чем строк Росреестра с этим правом ({len(same_new_rows)}); ФИО не перенесено автоматически"
                                share_msg = apply_stable_share_to_ambiguous_row(
                                    ws,
                                    header_row,
                                    cols,
                                    row_idx,
                                    flat,
                                    reg_raw,
                                    by_flat,
                                    transfer_shares,
                                    match_log,
                                    reason,
                                    pending_share_overrides=pending_share_overrides,
                                )
                                if share_msg:
                                    reason += f"; {share_msg}"
                                ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in by_flat)])
                                highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
                                match_log.append([row_idx, flat, reg_raw, "не перенесено", "неоднозначно: старых ФИО больше, чем новых строк", "", stable_share_from_old_records(by_flat) if share_msg else "", "; ".join(r.fio_original for r in by_flat)])
                                continue
                        if ordinal < len(by_flat):
                            chosen = [by_flat[ordinal]]
                            should_expand = False
                            match_type = "номер регистрации + помещение, по порядку"
                        else:
                            stats["ambiguous"] += 1
                            reason = f"В новом реестре строк по праву больше ({len(same_new_rows)}), чем записей в старом ({len(by_flat)}); требуется проверка"
                            ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in by_flat)])
                            highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
                            continue
                    else:
                        chosen = by_flat
                        match_type = "номер регистрации + помещение, развёрнуто"
                        should_expand = True
                else:
                    stats["ambiguous"] += 1
                    reason = "Один номер права найден у нескольких ФИО, но не удалось однозначно привязать к помещению"
                    share_records = by_flat if flat and by_flat else []
                    share_msg = apply_stable_share_to_ambiguous_row(
                        ws,
                        header_row,
                        cols,
                        row_idx,
                        flat,
                        reg_raw,
                        share_records,
                        transfer_shares,
                        match_log,
                        reason,
                        pending_share_overrides=pending_share_overrides,
                    )
                    if share_msg:
                        reason += f"; {share_msg}"
                    ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in records)])
                    highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
                    continue
            else:
                if try_address_surname_match(row_idx, flat, reg_raw):
                    continue
                stats["not_found"] += 1
                match_log.append([row_idx, flat, reg_raw, "не найдено", "новое право / нет в старом реестре", "", "", "Нет совпадения по номеру регистрации"])
                continue
        else:
            # Только если в новом реестре номер регистрации "."/пустой — можно сопоставлять старые договоры.
            if allow_contracts_for_empty_right and flat:
                records = contract_by_flat.get(flat.upper(), [])
                if records:
                    chosen = records
                    match_type = "договор при пустом новом праве"
                    should_expand = len(records) > 1 and expand_empty_right_rows
                else:
                    if try_address_surname_match(row_idx, flat, reg_raw):
                        continue
                    stats["not_found"] += 1
                    match_log.append([row_idx, flat, reg_raw, "не найдено", "пустое право", "", "", "Пустое право, договоры по помещению не найдены"])
                    continue
            else:
                continue

        if not chosen:
            continue

        # A calculated residual is one aggregate, not a confirmed share for
        # each old owner. Do not copy it to multiple rows by position.
        if len(chosen) > 1 and api_share_origin(ws, row_idx, cols.get("share")) == API_CALCULATED_SHARE_MARKER:
            reason = "Расчётный остаток относится к нескольким старым записям; требуется ручная проверка."
            stats["ambiguous"] += 1
            ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in chosen)])
            highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)
            match_log.append([row_idx, flat, reg_raw, "не перенесено", "расчётный остаток", "", "", reason])
            continue

        if len(chosen) > 1 and should_expand:
            # Текущую строку заполняем первой записью, остальные вставляем ниже.
            base_values = [ws.cell(row_idx, c).value for c in range(1, ws.max_column + 1)]
            for extra_i in range(len(chosen) - 1):
                ws.insert_rows(row_idx + 1)
                shift_reconcile_log_rows(match_log, after=row_idx, shift=1)
                shift_reconcile_log_rows(ambiguous, after=row_idx, shift=1)
                copy_row_style(ws, row_idx, row_idx + 1)
                for c, v in enumerate(base_values, start=1):
                    ws.cell(row_idx + 1, c).value = v
                copy_api_share_origin(ws, row_idx, row_idx + 1, cols.get("share"))
            target_rows = [row_idx + i for i in range(len(chosen))]
            if api_share_origin(ws, row_idx, cols.get("share")) == API_TECHNICAL_SHARE_MARKER:
                # A whole-area placeholder is not an individual owner's share.
                from openpyxl.comments import Comment
                for target_row in target_rows:
                    cell = ws.cell(target_row, cols["share"])
                    cell.value = "."
                    cell.comment = Comment(API_UNKNOWN_SHARE_MARKER + "\nТехническая доля 1/1 не распределяется между старыми правообладателями; требуется подтверждение долей.", "RosreestrParser")
            stats["expanded_rows"] += max(0, len(chosen) - 1)
        else:
            target_rows = [row_idx]
            if len(chosen) > 1:
                # Не разворачиваем — берём первую, остальные пишем в неоднозначные.
                stats["ambiguous"] += 1
                reason = "Найдено несколько старых записей, строка не развёрнута"
                ambiguous.append([row_idx, flat, reg_raw, "", reason, "; ".join(r.fio_original for r in chosen)])
                highlight_reconcile_rows(ws, [row_idx], share_col=cols.get("share"), reason=reason)

        for target_row, rec in zip(target_rows, chosen):
            if preserve_existing_fio and not is_empty_person_cells(ws, target_row, cols):
                stats["skipped_existing"] += 1
                match_log.append([
                    target_row, flat, reg_raw, "пропущено", "ФИО уже заполнено",
                    rec.fio_original, rec.share, f"{rec.source_file} / {rec.sheet} / строка {rec.row}",
                ])
                continue

            set_cell(ws, target_row, cols.get("last"), rec.last_name or ".")
            set_cell(ws, target_row, cols.get("first"), rec.first_name or ".")
            set_cell(ws, target_row, cols.get("patr"), rec.patronymic or ".")
            if "совместная собственность" in match_type:
                set_cell(ws, target_row, cols.get("joint"), "да")
                set_cell(ws, target_row, cols.get("share"), "1/1")
            if rec.is_contract and (not reg_raw or reg_raw == "."):
                # В номер регистрации нового формата пишем очищенный договор без "Собственность/Долевая собственность" и без даты.
                # Дату договора пишем в отдельную колонку даты.
                visible_contract = format_contract_for_output(rec)
                set_cell(ws, target_row, cols.get("reg"), visible_contract)
                if cols.get("right_type"):
                    set_cell(ws, target_row, cols.get("right_type"), "Договор / старое право")
                if cols.get("reg_date") and rec.reg_date:
                    set_cell(ws, target_row, cols.get("reg_date"), rec.reg_date)
            elif cols.get("right_type") and "совместная собственность" in match_type:
                set_cell(ws, target_row, cols.get("right_type"), "Общая совместная собственность")
            share_note = ""
            share_staged = False
            if transfer_shares and rec.share and cols.get("share") and "совместная собственность" not in match_type:
                if should_skip_old_share_override(ws, header_row, cols, target_row, flat, rec.share, expanded=bool(should_expand and len(chosen) > 1)):
                    share_note = f"; доля из старого реестра {rec.share} не перенесена, сохранена доля Росреестра {ws.cell(target_row, cols.get('share')).value}"
                    if api_verified_share_cell(ws, target_row, cols.get("share")) and parse_fraction_share(rec.share) != parse_fraction_share(ws.cell(target_row, cols["share"]).value):
                        reason = "Доля старого реестра отличается от подтверждённой доли API. Сохранена доля Росреестра."
                        ambiguous.append([target_row, flat, reg_raw, "", reason, ""])
                        highlight_reconcile_rows(ws, [target_row], share_col=cols["share"], reason=reason)
                        stats["ambiguous"] += 1
                else:
                    share_staged = True

            if rec.is_contract:
                stats["matched_by_contract"] += 1
            else:
                stats["matched_by_reg"] += 1
            log_idx = len(match_log)
            person_text = reconcile_person_text(rec)
            person_note = "" if person_text else "; фамилия/наименование отсутствует в старом реестре"
            match_log.append([
                target_row, flat, reg_raw, "найдено", match_type,
                person_text, rec.share, f"{rec.source_file} / {rec.sheet} / строка {rec.row}{share_note}{person_note}",
            ])
            if share_staged:
                pending_share_overrides.append((ws.cell(target_row, cols["share"]), rec.share, flat, log_idx))

    share_conflicts = commit_old_share_transfers(
        ws, header_row, cols, pending_share_overrides, match_log
    )
    removed_placeholders = remove_redundant_placeholder_rows(ws, header_row, cols, ambiguous, match_log)
    mark_old_share_conflicts(ws, header_row, cols, share_conflicts, ambiguous, match_log)
    stats["removed_placeholders"] = removed_placeholders

    share_warning_count = append_share_sum_warnings(ws, header_row, cols, ambiguous)
    stats["ambiguous"] += share_warning_count

    validation_rows = build_reconcile_validation_rows(ws, header_row, cols)
    matched_entries = [entry for entry in match_log if entry[3] == "найдено"]
    stats["matched_fio"] = sum(meaningful_person_value(entry[5]) for entry in matched_entries)
    stats["matched_without_fio"] = len(matched_entries) - stats["matched_fio"]
    last_col = cols.get("last")
    stats["filled_fio_rows"] = sum(
        bool(last_col) and meaningful_person_value(ws.cell(r, last_col).value)
        for r in range(header_row + 1, ws.max_row + 1)
    )
    stats["unfilled_fio_rows"] = max(0, ws.max_row - header_row - stats["filled_fio_rows"])

    append_sheet_rows(
        wb,
        "Распознанный старый реестр",
        ["Файл", "Лист", "Строка", "Номер помещения", "Кадастровый номер", "Адрес старого реестра", "Ключ права", "Номер регистрации", "Дата", "Договор", "ФИО исходное", "Фамилия/Орг", "Имя", "Отчество", "Доля", "Исходный текст права", "Уверенность"],
        recognized_rows,
    )
    append_sheet_rows(
        wb,
        "Сопоставление",
        ["Строка нового", "Номер помещения", "Номер права новый", "Статус", "Тип совпадения", "ФИО перенесено", "Доля", "Источник"],
        match_log,
    )
    ambiguous = dedupe_ambiguous_rows(ambiguous)
    stats["ambiguous"] = len(ambiguous)

    append_sheet_rows(
        wb,
        "Неоднозначные",
        ["Строка нового", "Номер помещения", "Номер права", "Кадастровый номер", "Причина", "Варианты"],
        ambiguous,
    )
    append_sheet_rows(
        wb,
        "Проверка",
        VALIDATION_HEADERS,
        validation_rows,
    )
    append_sheet_rows(
        wb,
        "Сводка сопоставления",
        ["Показатель", "Значение"],
        [
            ["Старых записей распознано", len(old_records)],
            ["Совпадений по номеру регистрации", stats["matched_by_reg"]],
            ["Совпадений по договору при пустом праве", stats["matched_by_contract"]],
            ["Совпадений по адресу и фамилии", stats["matched_by_address_surname"]],
            ["ФИО/наименование фактически перенесено", stats["matched_fio"]],
            ["Совпадений без ФИО/наименования в старом реестре", stats["matched_without_fio"]],
            ["Итоговых строк с заполненным собственником", stats["filled_fio_rows"]],
            ["Итоговых строк без заполненного собственника", stats["unfilled_fio_rows"]],
            ["Добавлено строк при разворачивании", stats["expanded_rows"]],
            ["Неоднозначных случаев", stats["ambiguous"]],
            ["Замечаний проверки", len(validation_rows)],
            ["Не найдено", stats["not_found"]],
            ["Пропущено, потому что ФИО уже было заполнено", stats.get("skipped_existing", 0)],
            ["Удалено лишних строк с точкой", stats.get("removed_placeholders", 0)],
            ["Старых реестров обработано", len(old_paths)],
            ["Перенос долей", "да" if transfer_shares else "нет"],
            ["Договоры при пустом праве", "да" if allow_contracts_for_empty_right else "нет"],
            ["Разворачивать пустые строки", "да" if expand_empty_right_rows else "нет"],
            ["Слабое сопоставление Адрес+Фамилия", "да" if allow_address_surname_match else "нет"],
        ],
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if str(export_format or "burmistr") == "roskvartal":
        build_roskvartal_sheet_from_data(wb)
        result_sheets = {"Roskvartal"}
    else:
        result_sheets = RESULT_SHEETS
    log_path = save_result_and_log_workbooks(wb, output_path, result_sheets=result_sheets, log_kind="matched", atomic=result_sheets == {"Roskvartal"})
    return {"old_records": len(old_records), **stats, "output": str(output_path), "log_output": str(log_path)}



# ----------------------------- standalone Excel validation -----------------------------


def validate_existing_registry_excel(input_path: Path, output_path: Path) -> dict[str, Any]:
    """Проверяет уже готовый Excel без запуска парсинга. Создаёт/перезаписывает листы Проверка и Дубли."""
    from openpyxl import load_workbook

    wb = load_workbook(input_path)
    restore_roskvartal_data(wb, input_path)
    roskvartal_input = "Roskvartal" in wb.sheetnames
    ws, header_row = find_new_data_sheet(wb)
    cols = get_new_header_columns(ws, header_row)

    def make_sheet(name: str, headers: list[str]):
        if name in wb.sheetnames:
            del wb[name]
        sheet = wb.create_sheet(name)
        for c, h in enumerate(headers, start=1):
            sheet.cell(1, c).value = h
            sheet.column_dimensions[sheet.cell(1, c).column_letter].width = 24
        try:
            sheet.freeze_panes = "A2"
        except Exception:
            pass
        return sheet

    check_ws = make_sheet("Проверка", VALIDATION_HEADERS)
    dup_ws = make_sheet("Дубли", DUPLICATE_HEADERS)

    def add_check(level: str, sheet: str, row_idx: Any, field: str, message: str) -> None:
        r = check_ws.max_row + 1
        vals = [datetime.now().strftime("%d.%m.%Y %H:%M:%S"), level, sheet, row_idx, field, message]
        for c, v in enumerate(vals, start=1):
            check_ws.cell(r, c).value = v

    def add_dup(dup_type: str, key: str, where: str, cad: str = "", reg: str = "", comment: str = "") -> None:
        r = dup_ws.max_row + 1
        vals = [datetime.now().strftime("%d.%m.%Y %H:%M:%S"), dup_type, key, where, cad, reg, comment]
        for c, v in enumerate(vals, start=1):
            dup_ws.cell(r, c).value = v

    area_col = get_col_by_header(ws, header_row, ["площад"])
    data_cads: set[str] = set()
    aux_cads: set[str] = set()
    seen_reg_pairs: set[tuple[str, str]] = set()
    flat_groups: dict[str, list[tuple[int, Any, str]]] = {}
    reg_to_people: dict[str, set[str]] = {}

    for row_idx in range(header_row + 1, ws.max_row + 1):
        flat = clean_unit_number(ws.cell(row_idx, cols["flat"]).value if cols.get("flat") else "")
        cad = str(ws.cell(row_idx, cols["cad"]).value if cols.get("cad") else "").strip()
        reg = str(ws.cell(row_idx, cols["reg"]).value if cols.get("reg") else "").strip()
        reg_date = str(ws.cell(row_idx, cols["reg_date"]).value if cols.get("reg_date") else "").strip()
        share = str(ws.cell(row_idx, cols["share"]).value if cols.get("share") else "").strip()
        area = str(ws.cell(row_idx, area_col).value if area_col else "").strip()
        last = str(ws.cell(row_idx, cols["last"]).value if cols.get("last") else "").strip()
        first = str(ws.cell(row_idx, cols["first"]).value if cols.get("first") else "").strip()
        patr = str(ws.cell(row_idx, cols["patr"]).value if cols.get("patr") else "").strip()

        if not cad or cad == ".":
            add_check("Ошибка", ws.title, row_idx, "Кадастровый номер", "Пустой кадастровый номер")
        if not flat or flat == ".":
            add_check("Предупреждение", ws.title, row_idx, "Номер помещения", "Пустой номер помещения")
        if not area or area == ".":
            add_check("Предупреждение", ws.title, row_idx, "Площадь", "Пустая площадь")
        if reg == "." and reg_date:
            add_check("Ошибка", ws.title, row_idx, "Дата регистрации", "Если номер регистрации '.', дата должна быть пустой")
        if reg and reg != "." and not reg_date and "договор" not in normalize_text(reg):
            add_check("Предупреждение", ws.title, row_idx, "Дата регистрации", "Есть номер регистрации, но дата регистрации пустая")

        frac = parse_fraction_share(share)
        if share and share != "." and frac is None:
            add_check("Ошибка", ws.title, row_idx, "Доля", f"Некорректный формат доли: {share}")
        if not roskvartal_input and flat and flat != ".":
            flat_groups.setdefault(flat.upper(), []).append((row_idx, frac, share))

        if cad and cad != ".":
            data_cads.add(cad)
        if cad and cad != "." and reg:
            pair = (cad, reg)
            if pair in seen_reg_pairs:
                add_dup("Кадастровый номер + регистрация", f"{cad}|{reg}", f"{ws.title}!{row_idx}", cad, reg, "Повтор в основном листе")
            seen_reg_pairs.add(pair)

        if reg and reg != ".":
            person_key = normalize_text(" ".join([last, first, patr])).strip()
            if person_key and person_key != ".":
                reg_to_people.setdefault(normalize_reg_key(reg) or reg, set()).add(person_key)

    try:
        from fractions import Fraction
        for flat, items in flat_groups.items():
            if not items or any(frac is None for _r, frac, raw in items if raw and raw != "."):
                continue
            fractions = [frac for _r, frac, _raw in items if frac is not None]
            if not fractions:
                continue
            total = sum(fractions, Fraction(0, 1))
            if total != Fraction(1, 1):
                rows = ", ".join(str(r) for r, _f, _raw in items)
                shares = ", ".join(str(raw) for _r, _f, raw in items)
                add_check("Ошибка", ws.title, rows, "Доля", f"Сумма долей по помещению {flat} = {total}, не равна 1/1. Доли: {shares}")
    except Exception as e:
        add_check("Предупреждение", ws.title, "", "Доля", f"Не удалось проверить суммы долей: {e}")

    if roskvartal_input:
        for _now, level, sheet, row, field, message in build_reconcile_validation_rows(ws, header_row, cols):
            if field == "Доля":
                add_check(level, sheet, row, field, message)
    for reg_key, people in reg_to_people.items():
        if len(people) > 1:
            add_check("Предупреждение", ws.title, "", "Номер регистрации", f"Один номер права встречается у разных ФИО: {reg_key}; {', '.join(sorted(people)[:5])}")

    if "Здания и участки" in wb.sheetnames:
        aux = wb["Здания и участки"]
        # В этом листе КН обычно в 4 колонке.
        for row_idx in range(2, aux.max_row + 1):
            cad = str(aux.cell(row_idx, 4).value or "").strip()
            if cad and cad != ".":
                if cad in aux_cads:
                    add_dup("Кадастровый номер", cad, f"Здания и участки!{row_idx}", cad, "", "Повтор на листе зданий/участков")
                if cad in data_cads:
                    add_dup("КН в основном и вспомогательном листе", cad, f"Здания и участки!{row_idx}", cad, "", "Один КН есть и в основном листе, и в зданиях/участках")
                aux_cads.add(cad)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_path)
    return {"checks": max(0, check_ws.max_row - 1), "duplicates": max(0, dup_ws.max_row - 1), "output": str(output_path)}


# ----------------------------- Excel writer -----------------------------


def collect_snt_not_found_plots_from_workbook(path: Path) -> list[str]:
    """Читает итоговый файл СНТ и возвращает номера участков со строками «не найдено»."""
    try:
        from openpyxl import load_workbook
        wb = load_workbook(path, data_only=True)
    except Exception:
        return []
    if "Земельные участки" not in wb.sheetnames:
        return []
    ws = wb["Земельные участки"]
    headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}
    plot_col = headers.get(normalize_text("Номер участка"))
    cad_col = headers.get(normalize_text("Кадастровый номер"))
    comment_col = headers.get(normalize_text("Комментарий"))
    status_col = headers.get(normalize_text("Статус объекта"))
    if not plot_col:
        return []
    result: list[str] = []
    seen: set[str] = set()
    for r in range(2, ws.max_row + 1):
        plot = normalize_plot_number(ws.cell(r, plot_col).value)
        if not plot:
            continue
        cad = str(ws.cell(r, cad_col).value or "").strip() if cad_col else ""
        comment = normalize_text(ws.cell(r, comment_col).value) if comment_col else ""
        status = normalize_text(ws.cell(r, status_col).value) if status_col else ""
        is_not_found = (
            "не найден" in comment
            or (cad in {"", "."} and status in {"", "."})
        )
        if is_not_found and plot not in seen:
            seen.add(plot)
            result.append(plot)
    return result


def snt_result_totals_from_sheet(ws) -> dict[str, int]:
    """Итоги по всему листу «Земельные участки», считая и строки, и уникальные номера участков."""
    headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}
    plot_col = headers.get(normalize_text("Номер участка"))
    cad_col = headers.get(normalize_text("Кадастровый номер"))
    status_col = headers.get(normalize_text("Статус объекта"))
    comment_col = headers.get(normalize_text("Комментарий"))
    if not plot_col:
        return {
            "Строк в итоговый файле по земельным участкам": 0,
            "Уникальных земельных участков в итоговый файле": 0,
            "Актуальных земельных участков, уникально": 0,
            "Погашенных земельных участков, уникально": 0,
            "Не найдено участков, уникально": 0,
            "Участков с несколькими статусами": 0,
        }
    all_plots: set[str] = set()
    actual: set[str] = set()
    redeemed: set[str] = set()
    not_found: set[str] = set()
    status_by_plot: dict[str, set[str]] = {}
    data_rows = 0
    for r in range(2, ws.max_row + 1):
        row_has_data = any(str(ws.cell(r, c).value or "").strip() for c in range(1, ws.max_column + 1))
        if not row_has_data:
            continue
        data_rows += 1
        plot = normalize_plot_number(ws.cell(r, plot_col).value)
        if not plot:
            continue
        all_plots.add(plot)
        cad = str(ws.cell(r, cad_col).value or "").strip() if cad_col else ""
        status = normalize_text(ws.cell(r, status_col).value) if status_col else ""
        comment = normalize_text(ws.cell(r, comment_col).value) if comment_col else ""
        if "погаш" in status:
            redeemed.add(plot)
            status_by_plot.setdefault(plot, set()).add("Погашено")
        elif "не найден" in comment or (cad in {"", "."} and status in {"", "."}):
            not_found.add(plot)
            status_by_plot.setdefault(plot, set()).add("Не найдено")
        else:
            actual.add(plot)
            status_by_plot.setdefault(plot, set()).add("Актуально")
    not_found = {p for p in not_found if p not in actual and p not in redeemed}
    multi_status = {p for p, statuses in status_by_plot.items() if len(statuses - {"Не найдено"}) > 1}
    return {
        "Строк в итоговый файле по земельным участкам": data_rows,
        "Уникальных земельных участков в итоговый файле": len(all_plots),
        "Актуальных земельных участков, уникально": len(actual),
        "Погашенных земельных участков, уникально": len(redeemed),
        "Не найдено участков, уникально": len(not_found),
        "Участков с несколькими статусами": len(multi_status),
    }


def snt_building_totals_from_sheet(ws) -> dict[str, int]:
    """Итоги по листу «Здания» для режима СНТ."""
    headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}
    plot_col = headers.get(normalize_text("Номер участка/дома"))
    status_col = headers.get(normalize_text("Статус объекта"))
    cad_col = headers.get(normalize_text("Кадастровый номер"))
    if not plot_col:
        return {"Зданий в итоговый файле, строк": 0, "Зданий в итоговый файле, уникально": 0}
    rows = 0
    unique: set[str] = set()
    actual: set[str] = set()
    redeemed: set[str] = set()
    for r in range(2, ws.max_row + 1):
        row_has_data = any(str(ws.cell(r, c).value or "").strip() for c in range(1, ws.max_column + 1))
        if not row_has_data:
            continue
        rows += 1
        plot = normalize_plot_number(ws.cell(r, plot_col).value) or str(ws.cell(r, plot_col).value or "").strip()
        cad = str(ws.cell(r, cad_col).value or "").strip() if cad_col else ""
        key = f"{plot}|{cad}" if cad else plot
        if key:
            unique.add(key)
        status = normalize_text(ws.cell(r, status_col).value) if status_col else ""
        if "погаш" in status:
            redeemed.add(key)
        elif key:
            actual.add(key)
    return {
        "Зданий в итоговый файле, строк": rows,
        "Зданий в итоговый файле, уникально": len(unique),
        "Актуальных/действующих зданий в итоговый файле": len(actual),
        "Погашенных зданий в итоговый файле": len(redeemed),
    }


# ----------------------------- full information export -----------------------------
# Only real estate card fields are exported. No transport metadata or secrets.
FULL_CARD_FIELDS = {
    "cadNumber", "cadQuarter", "status", "objType", "area", "address", "regDate",
    "rights", "oldNumbers", "cadCost", "cadCostDate", "cadCostDeterminationDate",
    "cadCostRegistrationDate", "infoUpdateDate", "levelFloor", "purpose", "mainCharacters",
    "encumbrances", "cancelDate", "landCategory", "permittedUse", "permittedUseByDoc",
    "floor", "undergroundFloor", "oksWallMaterial", "oksYearBuild", "oksCommisioningYear",
    "ownershipType", "parentCadNumber", "childCadNumbers", "cadEngFIO", "cadEngPhone", "cadEngCertNumber",
}
FULL_ADDRESS_FIELDS = {
    "addition", "address", "apartment", "apartmentType", "building", "buildingType",
    "city", "cityType", "district", "fiasGuid", "house", "houseType", "liter", "locality",
    "localityType", "readableAddress", "region", "sovietVillage", "sovietVillageType",
    "street", "streetType", "structure", "structureType", "urbanDistrict", "urbanDistrictType",
}
FULL_COLLECTION_FIELDS = {
    "rights": {"ownershipType", "part", "rightNumber", "rightRegDate", "rightType", "rightTypeDesc", "sharedOwnershipType"},
    "oldNumbers": {"numType", "numValue"},
    "encumbrances": {"encumbranceDate", "encumbranceNumber", "rightNum", "startDate", "type", "typeDesc"},
    "mainCharacters": {"code", "description", "unitCode", "unitDescription", "value"},
}
FULL_EXCLUDED_FIELDS = {"databaseName", "objectId", "regionKey"}
FULL_PRIVATE_KEY_RE = re.compile(r"token|cookie|secret|password|authorization|credential|session|passport|snils|inn|email|owner|person|holder|phone|fio", re.I)
FULL_PROPERTY_KEY_RE = re.compile(r"^(?:cad(?:Number|Quarter|Cost|Price|Date|Value)|land|oks|building|room|property|area|floor|purpose|address|parentCad|childCad|regDate|cancelDate|infoUpdate|mainCharacter|permittedUse|construction|commission|wall|restriction|encumbrance|right(?:Type|Number|RegDate|Num)|num(?:Type|Value)|unit(?:Code|Description)|description|code|value|date|number|type|size|height|length|volume|depth|year)", re.I)


def full_property_key(key: str) -> bool:
    return key not in FULL_EXCLUDED_FIELDS and not FULL_PRIVATE_KEY_RE.search(key) and bool(FULL_PROPERTY_KEY_RE.match(key))


def full_card_data(obj: dict[str, Any]) -> dict[str, Any]:
    """Keep known real estate fields and recognizable new property fields."""
    def clean(value: Any, allowed: set[str] | None = None) -> Any:
        if isinstance(value, dict):
            return {k: clean(v) for k, v in value.items()
                    if isinstance(k, str) and ((allowed is not None and k in allowed) or full_property_key(k))}
        if isinstance(value, list):
            return [clean(v, allowed) for v in value]
        if value is None or type(value) in (str, bool, int, float):
            return value
        raise QuietApiError("API полных сведений: неизвестный формат значения.")
    result = {}
    for key, value in obj.items():
        if key in FULL_CARD_FIELDS or full_property_key(key):
            allowed = FULL_ADDRESS_FIELDS if key == "address" else FULL_COLLECTION_FIELDS.get(key)
            result[key] = clean(value, allowed)
    return result


def full_text(value: Any) -> str:
    if value is None:
        return ""
    if type(value) is bool:
        return "да" if value else "нет"
    if type(value) in (str, int, float):
        return str(value).strip()
    if isinstance(value, list):
        return "; ".join(full_text(v) for v in value if full_text(v))
    return ""


FULL_API_FIELD_LABELS = {
    "cadNumber": "Кадастровый номер", "cadQuarter": "Кадастровый квартал",
    "status": "Статус объекта", "objType": "Вид объекта недвижимости",
    "area": "Площадь, кв.м", "regDate": "Дата присвоения кадастрового номера",
    "cancelDate": "Дата снятия с учёта", "infoUpdateDate": "Дата обновления информации",
    "cadCost": "Кадастровая стоимость (руб)", "cadCostDate": "Дата кадастровой стоимости",
    "cadCostDeterminationDate": "Дата определения кадастровой стоимости",
    "cadCostRegistrationDate": "Дата внесения кадастровой стоимости",
    "levelFloor": "Этаж", "floor": "Количество этажей", "undergroundFloor": "Количество подземных этажей",
    "purpose": "Назначение", "landCategory": "Категория земель",
    "permittedUse": "Код разрешённого использования", "permittedUseByDoc": "Вид разрешённого использования",
    "oksWallMaterial": "Материал наружных стен", "oksYearBuild": "Год завершения строительства",
    "oksCommisioningYear": "Год ввода в эксплуатацию",
    "ownershipType": "Форма собственности", "parentCadNumber": "Родительский кадастровый номер",
    "childCadNumbers": "Дочерний кадастровый номер",
    "readableAddress": "Адрес (местоположение)", "part": "Доля", "rightTypeDesc": "Вид права",
    "rightType": "Код права", "rightNumber": "Номер регистрации права",
    "rightRegDate": "Дата регистрации права", "sharedOwnershipType": "Признак общей собственности API",
    "numType": "Вид ранее присвоенного номера", "numValue": "Ранее присвоенный номер",
    "type": "Код обременения", "typeDesc": "Вид обременения", "encumbranceNumber": "Номер обременения",
    "startDate": "Дата начала обременения", "encumbranceDate": "Дата обременения", "rightNum": "Связанное право",
    "code": "Код характеристики", "description": "Наименование характеристики",
    "unitCode": "Код единицы измерения", "unitDescription": "Единица измерения", "value": "Значение характеристики",
    "cadEngFIO": "ФИО кадастрового инженера", "cadEngPhone": "Телефон кадастрового инженера",
    "cadEngCertNumber": "Номер аттестата кадастрового инженера",
}
FULL_API_DATE_FIELDS = {"regDate", "cancelDate", "infoUpdateDate", "cadCostDate", "cadCostDeterminationDate",
                        "cadCostRegistrationDate", "rightRegDate", "startDate", "encumbranceDate"}


def full_api_display(key: str, value: Any, data: dict[str, Any]) -> str:
    if key in FULL_API_DATE_FIELDS and type(value) is int:
        return quiet_api_date(value)
    if key == "objType":
        return quiet_snt_label(value, QUIET_OBJECT_TYPES)
    if key == "status":
        return {"1": "Актуально", "0": "Погашено"}.get(full_text(value), full_text(value))
    if key == "ownershipType":
        return quiet_snt_label(value, QUIET_OWNERSHIP_FORMS)
    if key == "landCategory":
        return quiet_snt_label(value, QUIET_LAND_CATEGORIES)
    if key == "purpose":
        dictionary = QUIET_BUILDING_PURPOSES if data.get("objType") == "002001002000" else QUIET_ROOM_PURPOSES
        return quiet_snt_label(value, dictionary)
    return full_text(value)


def full_api_vertical(data: dict[str, Any]) -> list[tuple[str, str, str, int, str, str]]:
    """One leaf per row, retaining raw code and array index, including zero/false."""
    rows = []
    def walk(value: Any, path: str, key: str, root: str) -> None:
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, path + "." + k, k, root)
        elif isinstance(value, list):
            for i, v in enumerate(value, 1):
                walk(v, f"{path}[{i}]", key, root)
        elif value is not None and value != "":
            section = ("Сведения о правах и ограничениях (обременениях)" if root in {"rights", "encumbrances"}
                       else "Ранее присвоенные номера" if root == "oldNumbers"
                       else "Сведения о кадастровой стоимости" if root.startswith("cadCost")
                       else "Кадастровый инженер" if root.startswith("cadEng")
                       else "Общая информация" if root in {"cadNumber", "cadQuarter", "objType", "status", "regDate", "cancelDate", "infoUpdateDate", "ownershipType"}
                       else "Характеристики объекта")
            display = full_api_display(key, value, data)
            raw = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
            for pos in range(0, max(len(display), len(raw), 1), 30000):
                rows.append((section, FULL_API_FIELD_LABELS.get(key, key), display[pos:pos+30000],
                             len(rows) + 1, path, raw[pos:pos+30000]))
    for key, value in data.items():
        walk(value, key, key, key)
    return rows


def full_api_export_fields(data: dict[str, Any]) -> tuple[list[Any], list[list[Any]], list[list[Any]], list[list[Any]]]:
    old = [[i, full_text(r.get("numType")), full_text(r.get("numValue")), "API"]
           for i, r in enumerate(data.get("oldNumbers") or [], 1)]
    enc = [[i, full_text(r.get("typeDesc")) or quiet_snt_label(r.get("type"), {}),
            full_text(r.get("type")), full_text(r.get("encumbranceNumber")),
            quiet_api_date(r.get("startDate")), quiet_api_date(r.get("encumbranceDate")),
            full_text(r.get("rightNum")), "", "API"]
           for i, r in enumerate(data.get("encumbrances") or [], 1)]
    chars = [[i, full_text(r.get("code")), full_text(r.get("description")), full_text(r.get("value")),
              full_text(r.get("unitCode")), full_text(r.get("unitDescription")), "API"]
             for i, r in enumerate(data.get("mainCharacters") or [], 1)]
    def old_values(kind: str) -> str:
        return "; ".join(r[2] for r in old if normalize_text(r[1]) == kind and r[2])
    other = "; ".join(r[2] for r in old if normalize_text(r[1]) not in {"инвентарный номер", "условный номер", "кадастровый номер"} and r[2])
    extra = [
        full_text(data.get("cadQuarter")), quiet_api_date(data.get("regDate")),
        quiet_api_date(data.get("infoUpdateDate")), quiet_api_date(data.get("cancelDate")), "", "",
        quiet_snt_label(data.get("landCategory"), QUIET_LAND_CATEGORIES), full_text(data.get("permittedUseByDoc")),
        full_text(data.get("permittedUse")), full_text(data.get("floor")), full_text(data.get("undergroundFloor")),
        full_text(data.get("oksWallMaterial")), full_text(data.get("oksYearBuild")), full_text(data.get("oksCommisioningYear")),
        old_values("инвентарный номер"), old_values("условный номер"), old_values("кадастровый номер"), other,
        full_text(data.get("parentCadNumber")), full_text(data.get("childCadNumbers")),
        len(enc) if isinstance(data.get("encumbrances"), list) else "",
    ]
    return extra, enc, old, chars


def full_visible_records(value: str) -> list[tuple[str, str, str]]:
    """Parse explicit visible registrations; raw blocks remain in the detail sheet."""
    value = re.sub(r"(?i)\s*\|?\s*вернуться к результатам поиска.*$", "", value).strip(" |")
    pattern = r"([^№]+?)\s*№\s*([^\s|]+)\s*(?:\|\s*)?от\s*(\d{2}\.\d{2}\.\d{4})"
    result = []
    for m in re.finditer(pattern, value, re.I):
        kind = m.group(1).strip(" |")
        if kind:
            result.append((kind, clean_reg_number(m.group(2)), m.group(3)))
    return result


def full_visual_export_fields(info: ObjectInfo, rows: list[tuple[str, str, str, int]]) -> tuple[list[Any], list[RightInfo], list[list[Any]], list[list[Any]], list[list[Any]]]:
    def field(*labels: str, section: str = "") -> str:
        keys = {normalize_text(x) for x in labels}
        for sec, name, value, _ in rows:
            if normalize_text(name) in keys and (not section or normalize_text(sec) == normalize_text(section)):
                value = re.sub(r"(?i)\s*\|?\s*вернуться к результатам поиска.*$", "", value).strip(" |")
                if normalize_text(value) not in {"", ".", "-", "нет данных", "не указано"}:
                    return value
        return ""
    rights_block = field("Вид, номер и дата государственной регистрации права")
    rights = [RightInfo(kind, number, date) for kind, number, date in full_visible_records(rights_block)]
    from collections import Counter
    parsed = Counter((r.reg_number, r.reg_date) for r in rights)
    for r in info.rights:
        key = (r.reg_number, r.reg_date)
        if parsed[key]:
            parsed[key] -= 1
        else:
            rights.append(r)
    old = []
    for label in ("Инвентарный номер", "Условный номер", "Кадастровый номер", "Иной номер"):
        value = field(label, section="Ранее присвоенные номера")
        for item in value.split(" | ") if value else []:
            old.append([len(old) + 1, label, item, "Визуальный"])
    enc_block = field("Ограничение прав и обременение объекта недвижимости")
    enc = [[i, kind, "", number, date, "", "", "", "Визуальный"]
           for i, (kind, number, date) in enumerate(full_visible_records(enc_block), 1)]
    if enc_block and not enc:
        enc.append([1, "", "", "", "", "", "", enc_block, "Визуальный"])
    chars = []
    for label, unit in (("Площадь, кв.м", "кв.м"), ("Назначение", ""), ("Этаж", ""),
                        ("Количество этажей", ""), ("Количество подземных этажей", ""),
                        ("Материал наружных стен", ""), ("Год завершения строительства", ""),
                        ("Год ввода в эксплуатацию", ""), ("Категория земель", ""),
                        ("Вид разрешенного использования", "")):
        value = field(label)
        if value:
            chars.append([len(chars)+1, "", label, value, "", unit, "Визуальный"])
    extra = [
        field("Кадастровый квартал"), field("Дата присвоения кадастрового номера"),
        field("Дата обновления информации"), field("Дата снятия с учета", "Дата прекращения существования объекта"), "", "",
        field("Категория земель"), field("Вид разрешенного использования"), "",
        field("Количество этажей"), field("Количество подземных этажей"), field("Материал наружных стен"),
        field("Год завершения строительства"), field("Год ввода в эксплуатацию"),
        field("Инвентарный номер", section="Ранее присвоенные номера"),
        field("Условный номер", section="Ранее присвоенные номера"),
        field("Кадастровый номер", section="Ранее присвоенные номера"),
        field("Иной номер", section="Ранее присвоенные номера"),
        field("Родительский кадастровый номер"), field("Дочерние кадастровые номера"),
        len(enc) if enc and all(r[3] for r in enc) else "",
    ]
    return extra, rights, enc, old, chars


class ExcelOutput:
    def __init__(self, template_path: Path, output_path: Path, log: Callable[[str], None], append_existing: bool = False, export_format: str = "burmistr", *, quiet_unnumbered_atomic: bool = False):
        self.quiet_unnumbered_atomic = quiet_unnumbered_atomic
        self.template_path = template_path
        self.output_path = output_path
        self.log = log
        self.append_existing = append_existing
        self.export_format = str(export_format or "burmistr")
        self.log_path = build_log_output_path(output_path, "result")

        try:
            from openpyxl import Workbook, load_workbook
        except Exception as e:
            raise RuntimeError("Не установлен openpyxl. Запустите setup.bat") from e

        if append_existing and output_path.exists():
            self.wb = load_workbook(output_path)
            if self.export_format == "roskvartal":
                restore_roskvartal_data(self.wb, output_path)
            self.ws = self.wb.active
            if quiet_unnumbered_atomic and export_format == "burmistr":
                # Old numbered quiet results may contain only the auxiliary sheet.
                self.ws = self.wb["Данные"] if "Данные" in self.wb.sheetnames else self.wb.create_sheet("Данные", 0)
                self.wb.active = self.wb.index(self.ws)
            self._merge_existing_log_workbook()
        elif template_path.exists():
            self.wb = load_workbook(template_path)
            self.ws = self.wb.active
        else:
            self.wb = Workbook()
            self.ws = self.wb.active
            self.ws.title = "Данные"

        if self.export_format == "roskvartal":
            # The import template has different headers, including duplicate names.
            # Collect canonical rows in a clean sheet and project only on export.
            if not append_existing:
                for sheet in list(self.wb.worksheets):
                    self.wb.remove(sheet)
                self.ws = self.wb.create_sheet("Данные", 0)
            elif "Данные" in self.wb.sheetnames:
                self.ws = self.wb["Данные"]
            else:
                raise ValueError("Roskvartal: отсутствует исходный лист «Данные» для продолжения.")
            self.wb.active = self.wb.index(self.ws)
        self.ws.title = self.ws.title or "Данные"
        self._seen_cadastral: set[str] = set()
        self._seen_reg_keys: set[tuple[str, str]] = set()

        if self.export_format == "full":
            self.full_wide_ws = self._make_sheet("Полные сведения", FULL_WIDE_HEADERS, FULL_WIDE_WIDTHS)
            self._prepare_errors_sheet()
            self._prepare_extra_sheets()
            # Existing detailed rows from the companion log are kept on resume.
            for i, header in enumerate(("Путь API", "Исходное значение API"), len(FULL_INFO_HEADERS) + 1):
                self.full_info_ws.cell(1, i).value = header
                self.full_info_ws.column_dimensions[self.full_info_ws.cell(1, i).column_letter].width = 45
            self.full_detail_sheets = {name: self._make_sheet(name, headers) for name, headers in FULL_DETAIL_SHEETS.items()}
            for ws in [self.full_wide_ws, self.full_info_ws, *self.full_detail_sheets.values()]:
                ws.auto_filter.ref = ws.dimensions
            for ws in self.full_detail_sheets.values():
                for col in range(1, ws.max_column + 1):
                    ws.column_dimensions[ws.cell(1, col).column_letter].width = 55 if col in (2, 10) else 27
            self.full_saved_cadastrals = {
                str(self.full_wide_ws.cell(i, 4).value or "") for i in range(2, self.full_wide_ws.max_row + 1)
                if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", str(self.full_wide_ws.cell(i, 4).value or ""))
            }
            self.wb.active = self.wb.index(self.full_wide_ws)
        elif self.export_format == "snt":
            # СНТ не должен подготавливать листы ОСС/Burmistr.
            # При дозаписи в существующий итоговый файл старые строки сохраняем.
            if "Земельные участки" in self.wb.sheetnames:
                self.snt_ws = self.wb["Земельные участки"]
                normalize_snt_land_sheet_headers(self.snt_ws)
                if not append_existing and worksheet_has_data(self.snt_ws):
                    self.snt_ws.delete_rows(2, self.snt_ws.max_row - 1)
                    normalize_snt_land_sheet_headers(self.snt_ws)
            else:
                self.snt_ws = self._make_sheet("Земельные участки", SNT_LAND_HEADERS, SNT_LAND_WIDTHS)
                normalize_snt_land_sheet_headers(self.snt_ws)
            if "Здания" in self.wb.sheetnames:
                self.snt_building_ws = self.wb["Здания"]
                if not append_existing and worksheet_has_data(self.snt_building_ws):
                    self.snt_building_ws.delete_rows(2, self.snt_building_ws.max_row - 1)
            else:
                self.snt_building_ws = None
            self._prepare_errors_sheet()
            self._prepare_extra_sheets()
        else:
            self._prepare_data_sheet()
            self._prepare_errors_sheet()
            self._prepare_building_land_sheet()
            self._prepare_extra_sheets()

    def _merge_existing_log_workbook(self) -> None:
        """При продолжении подмешивает старые служебные листы из log_result_ в текущую книгу."""
        log_path = build_log_output_path(self.output_path, "result")
        if not log_path or not Path(log_path).exists():
            return
        try:
            from openpyxl import load_workbook
            log_wb = load_workbook(log_path)
            for sheet_name in log_wb.sheetnames:
                if sheet_name in self.wb.sheetnames:
                    continue
                src = log_wb[sheet_name]
                dst = self.wb.create_sheet(sheet_name)
                for row in src.iter_rows():
                    for cell in row:
                        dst.cell(cell.row, cell.column).value = cell.value
                try:
                    dst.freeze_panes = src.freeze_panes
                except Exception:
                    pass
                for key, dim in src.column_dimensions.items():
                    try:
                        dst.column_dimensions[key].width = dim.width
                    except Exception:
                        pass
            self.log(f"Продолжение: старый служебный log-файл подмешан: {log_path}")
        except Exception as e:
            self.log(f"Не удалось подмешать старый служебный log-файл: {e}")

    def remove_snt_not_found_rows(self, plot_no: str) -> int:
        """Удаляет старые строки «не найдено» по участку перед перепроверкой или успешной записью."""
        if "Земельные участки" not in self.wb.sheetnames:
            return 0
        ws = self.wb["Земельные участки"]
        headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}
        plot_col = headers.get(normalize_text("Номер участка"))
        cad_col = headers.get(normalize_text("Кадастровый номер"))
        status_col = headers.get(normalize_text("Статус объекта"))
        comment_col = headers.get(normalize_text("Комментарий"))
        if not plot_col:
            return 0
        target = normalize_plot_number(plot_no)
        to_delete: list[int] = []
        for r in range(2, ws.max_row + 1):
            plot = normalize_plot_number(ws.cell(r, plot_col).value)
            if plot != target:
                continue
            cad = str(ws.cell(r, cad_col).value or "").strip() if cad_col else ""
            status = normalize_text(ws.cell(r, status_col).value) if status_col else ""
            comment = normalize_text(ws.cell(r, comment_col).value) if comment_col else ""
            if "не найден" in comment or (cad in {"", "."} and status in {"", "."}):
                to_delete.append(r)
        for r in reversed(to_delete):
            ws.delete_rows(r, 1)
        return len(to_delete)

    def snt_result_totals(self) -> dict[str, int]:
        totals: dict[str, int] = {}
        if "Земельные участки" in self.wb.sheetnames:
            totals.update(snt_result_totals_from_sheet(self.wb["Земельные участки"]))
        if "Здания" in self.wb.sheetnames:
            totals.update(snt_building_totals_from_sheet(self.wb["Здания"]))
        return totals

    def _prepare_data_sheet(self) -> None:
        ws = self.ws
        # Сохраняем стили второй строки, если они были в шаблоне.
        self.row_style = []
        if ws.max_row >= 2:
            for cell in ws[2]:
                self.row_style.append(copy(cell._style))
        else:
            self.row_style = []

        # Первая строка — заголовки. Если в шаблоне не хватает ФИО-колонок, добавляем их.
        self.data_headers = list(REQUIRED_HEADERS)
        if self.export_format == "roskvartal":
            self.data_headers += [h for h in ROSKVARTAL_INTERNAL_DATA_HEADERS if h not in self.data_headers]
        existing = [ws.cell(1, col).value for col in range(1, max(ws.max_column, len(self.data_headers)) + 1)]
        existing_norm = [normalize_text(v) for v in existing]
        col = 1
        for header in self.data_headers:
            h_norm = normalize_text(header)
            if h_norm in existing_norm:
                continue
            while ws.cell(1, col).value not in (None, ""):
                col += 1
            ws.cell(1, col).value = header
            existing_norm.append(h_norm)
            col += 1

        # Перестраиваем карту заголовков после добавления.
        self.header_map: dict[str, int] = {}
        for c in range(1, ws.max_column + 1):
            value = ws.cell(1, c).value
            if value:
                self.header_map[normalize_text(value)] = c

        # Удаляем примеры/старые данные, оставляем только заголовок.
        # При продолжении с места старые строки результата сохраняем и дописываем новые.
        if ws.max_row > 1 and not self.append_existing:
            ws.delete_rows(2, ws.max_row - 1)

        # Ширины колонок — чтобы файл был читаемый.
        widths = {
            1: 18,
            2: 24,
            3: 22,
            4: 28,
            5: 42,
            6: 28,
            7: 32,
            8: 16,
            9: 34,
            10: 22,
            11: 22,
            12: 22,
            13: 22,
            14: 22,
        }
        for col_idx, width in widths.items():
            ws.column_dimensions[ws.cell(1, col_idx).column_letter].width = width

        try:
            ws.freeze_panes = "A2"
        except Exception:
            pass

    def _prepare_errors_sheet(self) -> None:
        if "Ошибки" in self.wb.sheetnames:
            self.err_ws = self.wb["Ошибки"]
            if not self.append_existing:
                self.err_ws.delete_rows(1, self.err_ws.max_row)
        else:
            self.err_ws = self.wb.create_sheet("Ошибки")
        headers = snt_log_headers(ERROR_HEADERS) if self.export_format == "snt" else ERROR_HEADERS
        for idx, header in enumerate(headers, start=1):
            self.err_ws.cell(1, idx).value = header
            self.err_ws.column_dimensions[self.err_ws.cell(1, idx).column_letter].width = 25
        from openpyxl.utils import get_column_letter
        self.err_ws.column_dimensions[get_column_letter(3)].width = 55
        self.err_ws.column_dimensions[get_column_letter(5)].width = 55
        self.err_ws.column_dimensions[get_column_letter(7)].width = 55
        try:
            self.err_ws.freeze_panes = "A2"
        except Exception:
            pass

    def _prepare_building_land_sheet(self) -> None:
        sheet_name = "Здания и участки"
        if sheet_name in self.wb.sheetnames:
            self.aux_ws = self.wb[sheet_name]
            if not self.append_existing:
                self.aux_ws.delete_rows(1, self.aux_ws.max_row)
        else:
            self.aux_ws = self.wb.create_sheet(sheet_name)
        for idx, header in enumerate(BUILDING_LAND_HEADERS, start=1):
            self.aux_ws.cell(1, idx).value = header
        widths = {
            1: 20,
            2: 22,
            3: 18,
            4: 24,
            5: 60,
            6: 18,
            7: 28,
            8: 22,
            9: 45,
        }
        for idx, width in widths.items():
            self.aux_ws.column_dimensions[self.aux_ws.cell(1, idx).column_letter].width = width
        try:
            self.aux_ws.freeze_panes = "A2"
        except Exception:
            pass

    def append_building_land(self, info: ObjectInfo, source: str = "") -> None:
        row_idx = self.aux_ws.max_row + 1
        row = [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            info.object_type or ".",
            info.status or ".",
            info.cadastral_number or ".",
            info.address or ".",
            info.area or ".",
            aux_purpose_value(info) or ".",
            info.cadastral_cost or ".",
            source or "",
        ]
        for idx, val in enumerate(row, start=1):
            cell = self.aux_ws.cell(row_idx, idx)
            cell.value = val
            if idx in {4}:
                cell.number_format = "@"

    def _make_sheet(self, name: str, headers: list[str], widths: dict[int, int] | None = None):
        if name in self.wb.sheetnames:
            ws = self.wb[name]
            if not self.append_existing:
                ws.delete_rows(1, ws.max_row)
        else:
            ws = self.wb.create_sheet(name)
        for idx, header in enumerate(headers, start=1):
            ws.cell(1, idx).value = header
        for idx, width in (widths or {}).items():
            ws.column_dimensions[ws.cell(1, idx).column_letter].width = width
        try:
            ws.freeze_panes = "A2"
        except Exception:
            pass
        return ws

    def _prepare_extra_sheets(self) -> None:
        if self.export_format == "snt":
            search_headers = snt_log_headers(SEARCH_RESULTS_HEADERS)
            rejected_headers = snt_log_headers(REJECTED_HEADERS)
            disputed_headers = snt_log_headers(DISPUTED_HEADERS)
            cad_headers = snt_log_headers(CADASTRAL_ONLY_HEADERS)
            full_headers = snt_log_headers(FULL_INFO_HEADERS)
        else:
            search_headers = SEARCH_RESULTS_HEADERS
            rejected_headers = REJECTED_HEADERS
            disputed_headers = DISPUTED_HEADERS
            cad_headers = CADASTRAL_ONLY_HEADERS
            full_headers = FULL_INFO_HEADERS
        self.search_ws = self._make_sheet("Все результаты поиска", search_headers, {2: 55, 4: 24, 5: 80, 6: 22, 7: 55})
        self.rejected_ws = self._make_sheet("Отклонённые результаты поиска", rejected_headers, {2: 55, 4: 24, 5: 80, 6: 24, 7: 55, 8: 24})
        self.disputed_ws = self._make_sheet("Спорные результаты", disputed_headers, {2: 55, 4: 24, 5: 80, 6: 24, 7: 55, 8: 24})
        self.duplicates_ws = self._make_sheet("Дубли", DUPLICATE_HEADERS, {2: 24, 3: 40, 4: 32, 5: 24, 6: 32, 7: 55})
        self.summary_ws = self._make_sheet("Сводка", SUMMARY_HEADERS, {1: 42, 2: 80})
        self.validation_ws = self._make_sheet("Проверка", VALIDATION_HEADERS, {2: 14, 3: 22, 4: 12, 5: 28, 6: 75})
        self.cad_only_ws = self._make_sheet("Кадастровые номера", cad_headers, {2: 55, 4: 24, 5: 80, 6: 24, 7: 55})
        self.full_info_ws = self._make_sheet("Все сведения карточки", full_headers, {2: 55, 3: 18, 4: 24, 5: 65, 6: 22, 8: 38, 9: 42, 10: 90})

    def use_gsk_log_headers(self) -> None:
        """Only diagnostic labels; result sheet schema stays compatible with resume."""
        for ws in (self.err_ws, self.search_ws, self.rejected_ws, self.disputed_ws,
                   self.cad_only_ws, self.full_info_ws):
            for cell in ws[1]:
                if cell.value == "Номер участка":
                    cell.value = "Номер гаража"

    def _append_row(self, ws, row: list[Any]) -> None:
        row_idx = ws.max_row + 1
        for idx, val in enumerate(row, start=1):
            ws.cell(row_idx, idx).value = val

    def append_search_result(self, search_address: str, flat_no: str, cad: str, row_text: str, decision: str, reason: str) -> None:
        self._append_row(self.search_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            search_address,
            flat_no,
            cad,
            row_text,
            decision,
            reason,
        ])

    def set_cadastral_queue_search_unit(self, search_cad: str, result_cad: str, flat_no: str) -> bool:
        """Update accepted diagnostic search row with the final unit number."""
        ws = getattr(self, "search_ws", None)
        if ws is None:
            return False
        for row_idx in range(ws.max_row, 1, -1):
            if (str(ws.cell(row_idx, 2).value or "") == search_cad
                    and str(ws.cell(row_idx, 4).value or "") == result_cad
                    and str(ws.cell(row_idx, 6).value or "") == "Принят к открытию"):
                ws.cell(row_idx, 3).value = flat_no or "."
                return True
        return False

    def append_disputed(self, search_address: str, flat_no: str, cad: str, row_text: str, action: str, reason: str, chosen_cad: str = "") -> None:
        self._append_row(self.disputed_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            search_address,
            flat_no,
            cad,
            row_text,
            action,
            reason,
            chosen_cad,
        ])

    def append_rejected(self, search_address: str, flat_no: str, cad: str, row_text: str, action: str, reason: str, chosen_cad: str = "") -> None:
        self._append_row(self.rejected_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            search_address,
            flat_no,
            cad,
            row_text,
            action,
            reason,
            chosen_cad,
        ])

    def append_duplicate(self, dup_type: str, key: str, where: str, cad: str = "", reg_number: str = "", comment: str = "") -> None:
        self._append_row(self.duplicates_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            dup_type,
            key,
            where,
            cad,
            reg_number,
            comment,
        ])

    def append_cadastral_only(self, search_address: str, flat_no: str, cad: str, row_text: str, status: str, reason: str) -> None:
        self._append_row(self.cad_only_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            search_address,
            flat_no,
            cad,
            row_text,
            status,
            reason,
        ])

    def _append_full_row(self, ws, row: list[Any]) -> None:
        # Remote text must not be interpreted by Excel as a formula.
        from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
        self._append_row(ws, [ILLEGAL_CHARACTERS_RE.sub("", value) if isinstance(value, str) else value for value in row])
        for cell in ws[ws.max_row]:
            if isinstance(cell.value, str):
                cell.data_type = "s"

    def append_full_object_info(self, info: ObjectInfo, search_address: str = "") -> int:
        """All content sheets belong to the result workbook, not the technical log."""
        if info.cadastral_number in self.full_saved_cadastrals:
            return 0
        data = info.full_api_data
        raw = info.raw_text or ""
        if data is not None:
            extra, enc, old, chars = full_api_export_fields(data)
            rights = info.rights
            api_rights = data.get("rights") or []
            if len(api_rights) != len(rights):
                raise QuietApiError("API полных сведений: число записей прав не совпало.")
            cost_date = quiet_api_date(data.get("cadCostDeterminationDate"))
            cost_input_date = quiet_api_date(data.get("cadCostRegistrationDate"))
            details = full_api_vertical(data)
        else:
            visible = extract_full_info_fields(raw)
            extra, rights, enc, old, chars = full_visual_export_fields(info, visible)
            api_rights = []
            cost_date = card_field(raw, "Дата определения") or ""
            cost_input_date = card_field(raw, "Дата внесения") or ""
            details = [(*r, "", "") for r in visible]
            if not details:
                details = [
                    ("Общая информация", "Вид объекта недвижимости", info.object_type or ".", 1, "", ""),
                    ("Общая информация", "Статус объекта", info.status or ".", 2, "", ""),
                    ("Общая информация", "Кадастровый номер", info.cadastral_number or ".", 3, "", ""),
                    ("Характеристики объекта", "Адрес (местоположение)", info.address or ".", 4, "", ""),
                    ("Характеристики объекта", "Площадь, кв.м", info.area or ".", 5, "", ""),
                    ("Характеристики объекта", "Назначение", info.purpose or ".", 6, "", ""),
                    ("Характеристики объекта", "Этаж", info.floor or ".", 7, "", ""),
                    ("Сведения о кадастровой стоимости", "Кадастровая стоимость", info.cadastral_cost or ".", 8, "", ""),
                ]
        sheets = [self.full_wide_ws, self.full_info_ws, *self.full_detail_sheets.values()]
        before = {ws.title: ws.max_row for ws in sheets}
        now = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
        try:
            for i, right in enumerate(rights or [RightInfo(".", ".", "")]):
                extra_row = list(extra)
                ownership = info.ownership_form or ""
                if i < len(api_rights):
                    source = api_rights[i]
                    ownership = right.api_ownership_form or ownership
                    extra_row[4] = full_text(source.get("part"))
                    # The generic sharedOwnershipType flag is not exclusively
                    # joint ownership; use the explicit right description.
                    extra_row[5] = "да" if "совмест" in normalize_text(right.right_type) else ""
                elif "совмест" in normalize_text(right.right_type):
                    extra_row[5] = "да"
                self._append_full_row(self.full_wide_ws, [
                    now, search_address, info.flat_no or ".", info.cadastral_number or ".",
                    info.object_type or ".", info.status or ".", info.address or ".", info.area or ".",
                    info.purpose or ".", info.floor or "", info.cadastral_cost or "",
                    cost_date, cost_input_date, ownership, right.right_type or ".",
                    right.reg_number or ".", right.reg_date or "",
                    "Полные сведения по карточке объекта (API)" if data is not None else "Полные сведения по карточке объекта",
                    *extra_row,
                ])
            for sheet, rows in zip(FULL_DETAIL_SHEETS, (enc, old, chars)):
                ws = self.full_detail_sheets[sheet]
                for row in rows:
                    self._append_full_row(ws, [info.cadastral_number, info.address, *row])
            for section, field, value, order, path, raw_value in details:
                self._append_full_row(self.full_info_ws, [
                    now, search_address, info.flat_no or ".", info.cadastral_number or ".",
                    info.address or ".", info.object_type or ".", info.status or ".",
                    section, field, value, order, path, raw_value,
                ])
            for ws in sheets:
                ws.auto_filter.ref = ws.dimensions
        except Exception:
            for ws in sheets:
                if ws.max_row > before[ws.title]:
                    ws.delete_rows(before[ws.title] + 1, ws.max_row - before[ws.title])
                ws.auto_filter.ref = ws.dimensions
            raise
        self.full_saved_cadastrals.add(info.cadastral_number)
        return len(rights) or 1

    def ensure_snt_sheet(self):
        if hasattr(self, "snt_ws") and self.snt_ws is not None:
            normalize_snt_land_sheet_headers(self.snt_ws)
            return self.snt_ws
        if "Земельные участки" in self.wb.sheetnames:
            self.snt_ws = self.wb["Земельные участки"]
            normalize_snt_land_sheet_headers(self.snt_ws)
            return self.snt_ws
        self.snt_ws = self._make_sheet("Земельные участки", SNT_LAND_HEADERS, SNT_LAND_WIDTHS)
        normalize_snt_land_sheet_headers(self.snt_ws)
        return self.snt_ws

    def ensure_snt_building_sheet(self):
        if hasattr(self, "snt_building_ws") and self.snt_building_ws is not None:
            return self.snt_building_ws
        if "Здания" in self.wb.sheetnames:
            self.snt_building_ws = self.wb["Здания"]
            return self.snt_building_ws
        self.snt_building_ws = self._make_sheet("Здания", SNT_BUILDING_HEADERS, SNT_BUILDING_WIDTHS)
        return self.snt_building_ws

    def append_snt_building(self, info: ObjectInfo, plot_no: str, search_address: str = "", comment: str = "") -> int:
        """Пишет здание/дом, найденный в СНТ, на отдельный лист итоговый файла."""
        ws = self.ensure_snt_building_sheet()
        raw = info.raw_text or ""
        fields = info.snt_api_fields
        floors = fields["floors"] if fields is not None else card_field(raw, "Количество этажей") or ""
        walls = fields["walls"] if fields is not None else card_field(raw, "Материал наружных стен") or ""
        build_year = fields["build_year"] if fields is not None else card_field(raw, "Год завершения", "строительства") or ""
        cost_date = fields["cost_date"] if fields is not None else card_field(raw, "Дата определения") or ""
        cost_input_date = fields["cost_input_date"] if fields is not None else card_field(raw, "Дата внесения") or ""
        rights = info.rights or [RightInfo(".", ".", "")]
        count = 0
        for right in rights:
            self._append_row(ws, [
                datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
                plot_no or info.flat_no or ".",
                info.cadastral_number or ".",
                info.status or ".",
                info.object_type or ".",
                info.address or ".",
                info.area or ".",
                info.purpose or ".",
                floors or ".",
                walls or ".",
                build_year or ".",
                info.cadastral_cost or ".",
                cost_date or "",
                cost_input_date or "",
                right.right_type or ".",
                right.reg_number or ".",
                right.reg_date or "",
                search_address,
                comment or "Здание/дом, найденный по номеру участка. Связь с земельным участком требует проверки по кадастровой карте.",
            ])
            count += 1
        return count

    def append_snt_land(self, info: ObjectInfo, plot_no: str, search_address: str = "", comment: str = "") -> int:
        """Пишет земельный участок СНТ. Если прав несколько — отдельная строка на каждое право."""
        self.remove_snt_not_found_rows(plot_no)
        ws = self.ensure_snt_sheet()
        raw = info.raw_text or ""
        fields = info.snt_api_fields
        category = fields["category"] if fields is not None else card_field(raw, "Категория земель") or ""
        vri = fields["vri"] if fields is not None else snt_permitted_use_from_text(raw)
        cost_date = fields["cost_date"] if fields is not None else card_field(raw, "Дата определения") or ""
        cost_input_date = fields["cost_input_date"] if fields is not None else card_field(raw, "Дата внесения") or ""
        rights = info.rights or [RightInfo(".", ".", "")]
        count = 0
        for right in rights:
            self._append_row(ws, [
                datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
                plot_no or info.flat_no or ".",
                info.cadastral_number or ".",
                info.status or ".",
                info.address or ".",
                info.area or ".",
                category or ".",
                vri or ".",
                info.cadastral_cost or ".",
                cost_date or "",
                cost_input_date or "",
                right.right_type or ".",
                right.reg_number or ".",
                right.reg_date or "",
                search_address,
                comment or "",
            ])
            count += 1
        return count

    def append_snt_not_found(self, plot_no: str, search_address: str, comment: str) -> None:
        ws = self.ensure_snt_sheet()
        self._append_row(ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            plot_no,
            ".",
            ".",
            ".",
            ".",
            ".",
            ".",
            ".",
            "",
            "",
            ".",
            ".",
            "",
            search_address,
            comment,
        ])

    def write_summary(self, summary: dict[str, Any]) -> None:
        self.summary_ws.delete_rows(1, self.summary_ws.max_row)
        for idx, header in enumerate(SUMMARY_HEADERS, start=1):
            self.summary_ws.cell(1, idx).value = header
        for key, value in summary.items():
            self._append_row(self.summary_ws, [key, value])
        try:
            self.summary_ws.freeze_panes = "A2"
        except Exception:
            pass

    def append_validation(self, level: str, sheet: str, row_idx: Any, field: str, message: str) -> None:
        self._append_row(self.validation_ws, [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            level,
            sheet,
            row_idx,
            field,
            message,
        ])

    def validate_result(self) -> None:
        if self.export_format == "full":
            return
        # Очищаем старые результаты проверки, оставляя заголовок.
        self.validation_ws.delete_rows(2, self.validation_ws.max_row)
        headers = {normalize_text(self.ws.cell(1, c).value): c for c in range(1, self.ws.max_column + 1) if self.ws.cell(1, c).value}

        def get(row_idx: int, header: str) -> Any:
            col = headers.get(normalize_text(header))
            return self.ws.cell(row_idx, col).value if col else ""

        validation_seen_reg_keys: set[tuple[str, str]] = set()
        flat_groups: dict[str, list[tuple[int, Any, str]]] = {}
        joint_flat_rows: dict[str, int] = {}
        reg_to_people: dict[str, set[str]] = {}

        for row_idx in range(2, self.ws.max_row + 1):
            cad = str(get(row_idx, "Кадастровый номер") or "").strip()
            flat = str(get(row_idx, "Номер помещения (обяз.)") or "").strip()
            area = str(get(row_idx, "Площадь помещения, м2 (обяз.)") or "").strip()
            reg = str(get(row_idx, "Номер регистрации (обяз.)") or "").strip()
            reg_date = str(get(row_idx, "Дата регистрации") or "").strip()
            joint = str(get(row_idx, 'Признак совместной собс. ("да" для сов. собс.)') or "").strip()
            share = str(get(row_idx, "Доля (1/1, 1/2, 1/3 и т.д.) (обяз., сумма в помещении должна быть 1/1)") or "").strip()
            last = str(get(row_idx, "Фамилия / Наименование организации (обяз.)") or "").strip()
            first = str(get(row_idx, "Имя (обяз. для физ лиц)") or "").strip()
            patr = str(get(row_idx, "Отчество") or "").strip()

            if not cad or cad == ".":
                self.append_validation("Ошибка", "Данные", row_idx, "Кадастровый номер", "Пустой кадастровый номер")
            if not clean_unit_number(flat):
                self.append_validation("Предупреждение", "Данные", row_idx, "Номер помещения",
                                       f"Номер помещения отсутствует; КН {cad or '.'}. Не подставлен вымышленный номер; проверьте требования импорта.")
            if not area or area == ".":
                self.append_validation("Предупреждение", "Данные", row_idx, "Площадь", "Пустая площадь")
            elif self.export_format == "burmistr" and burmistr_area_number(area) is None:
                self.append_validation("Ошибка", "Данные", row_idx, "Площадь", "В Burmistr V2 площадь должна быть числом")
            if reg == "." and reg_date:
                self.append_validation("Ошибка", "Данные", row_idx, "Дата регистрации", "Если номер регистрации '.', дата должна быть пустой")
            if reg and reg != "." and not reg_date and "договор" not in normalize_text(reg):
                self.append_validation("Предупреждение", "Данные", row_idx, "Дата регистрации", "Есть номер регистрации, но дата регистрации пустая")
            if joint == "да" and share != "1/1":
                self.append_validation("Ошибка", "Данные", row_idx, "Доля", "Для совместной собственности доля должна быть 1/1")

            frac = parse_fraction_share(share)
            if share and share != "." and frac is None:
                self.append_validation("Ошибка", "Данные", row_idx, "Доля", f"Некорректный формат доли: {share}")
            origin = api_share_origin(self.ws, row_idx, get_col_by_header(self.ws, 1, ["доля"]))
            if origin == API_CALCULATED_SHARE_MARKER:
                self.append_validation("Предупреждение", "Данные", row_idx, "Доля", "Расчётный остаток не подтверждён Росреестром API; требуется проверка.")
            elif origin == API_TECHNICAL_SHARE_MARKER:
                self.append_validation("Предупреждение", "Данные", row_idx, "Доля", TECHNICAL_SHARE_WARNING)
            elif origin and frac is None:
                message = ("Отсутствуют сведения о зарегистрированных правах." if not reg or reg == "."
                           else "Не удалось подтвердить размер зарегистрированной доли; требуется проверка.")
                self.append_validation("Предупреждение", "Данные", row_idx, "Доля", message)
            object_key = registry_validation_key(flat, cad)
            if object_key:
                flat_groups.setdefault(object_key, []).append((row_idx, frac, share))
                if joint == "да":
                    joint_flat_rows[object_key] = joint_flat_rows.get(object_key, 0) + 1

            if cad and cad != "." and reg:
                # Одинаковый КН + номер регистрации может законно повторяться для нескольких собственников/долей.
                # Не пишем это как дубль, чтобы не пугать пользователя ложными ошибками.
                validation_seen_reg_keys.add((cad, reg))

            if reg and reg != ".":
                person_key = normalize_text(" ".join([last, first, patr])).strip()
                if person_key and person_key != ".":
                    reg_to_people.setdefault(normalize_reg_key(reg) or reg, set()).add(person_key)

        try:
            from fractions import Fraction
            for flat, items in flat_groups.items():
                if items and joint_flat_rows.get(flat, 0) == len(items):
                    continue  # joint owners each have 1/1
                if not items or any(frac is None for _r, frac, raw in items if raw and raw != "."):
                    continue
                share_col = get_col_by_header(self.ws, 1, ["доля"])
                if any(api_share_origin(self.ws, r, share_col) for r, _f, _raw in items):
                    if joint_flat_rows.get(flat, 0):
                        self.append_validation("Предупреждение", "Данные", ", ".join(str(r) for r, _f, _raw in items), "Доля", "Смешанная совместная и долевая собственность по API; требуется проверка.")
                        continue
                    if any(frac is None for _r, frac, _raw in items):
                        continue  # incomplete information is not an arithmetic error
                fractions = [frac for _r, frac, _raw in items if frac is not None]
                if not fractions:
                    continue
                total = sum(fractions, Fraction(0, 1))
                if total != Fraction(1, 1):
                    rows = ", ".join(str(r) for r, _f, _raw in items)
                    shares = ", ".join(str(raw) for _r, _f, raw in items)
                    self.append_validation("Ошибка", "Данные", rows, "Доля", f"Сумма долей по помещению {flat} = {total}, не равна 1/1. Доли: {shares}")
        except Exception as e:
            self.append_validation("Предупреждение", "Данные", "", "Доля", f"Не удалось проверить суммы долей: {e}")

        for reg_key, people in reg_to_people.items():
            if len(people) > 1:
                self.append_validation("Предупреждение", "Данные", "", "Номер регистрации", f"Один номер права встречается у разных ФИО: {reg_key}; {', '.join(sorted(people)[:5])}")

        # Земля/здания не должны попадать в основной лист. Проверяем хотя бы дубли между основным листом и листом "Здания и участки".
        data_cads = set()
        cad_col = headers.get(normalize_text("Кадастровый номер"))
        if cad_col:
            for row_idx in range(2, self.ws.max_row + 1):
                cad = str(self.ws.cell(row_idx, cad_col).value or "").strip()
                if cad and cad != ".":
                    data_cads.add(cad)

        aux_cads = set()
        for row_idx in range(2, self.aux_ws.max_row + 1):
            cad = str(self.aux_ws.cell(row_idx, 4).value or "").strip()
            if cad and cad != ".":
                if cad in aux_cads:
                    self.append_duplicate("Кадастровый номер", cad, f"Здания и участки!{row_idx}", cad, "", "Повтор на листе зданий/участков")
                if cad in data_cads:
                    self.append_duplicate("КН в основном и вспомогательном листе", cad, f"Здания и участки!{row_idx}", cad, "", "Один КН есть и в основном листе, и в зданиях/участках")
                aux_cads.add(cad)

    def append_data(self, values: dict[str, Any]) -> None:
        row_idx = self.ws.max_row + 1
        cad_for_dupe = str(values.get("Кадастровый номер", "") or "").strip()
        reg_for_dupe = str(values.get("Номер регистрации (обяз.)", "") or "").strip()
        if cad_for_dupe and reg_for_dupe:
            # Одинаковый КН + регистрация может быть нормой для долевой/совместной собственности.
            self._seen_reg_keys.add((cad_for_dupe, reg_for_dupe))

        headers_to_write = getattr(self, "data_headers", REQUIRED_HEADERS)
        for header in headers_to_write:
            col_idx = self.header_map.get(normalize_text(header))
            if not col_idx:
                continue
            val = values.get(header, "")
            cell = self.ws.cell(row_idx, col_idx)
            if self.export_format == "burmistr" and header == "Площадь помещения, м2 (обяз.)":
                numeric = burmistr_area_number(val)
                cell.value = numeric if numeric is not None else val
            else:
                cell.value = val
            if self.row_style and col_idx - 1 < len(self.row_style):
                cell._style = copy(self.row_style[col_idx - 1])
            # Номера регистрации, кадастровые номера и даты прав держим как текст.
            if header in {"Кадастровый номер", "Номер регистрации (обяз.)", "Дата регистрации", "ИНН (обяз. для юр лиц)", "ОГРН (ОГРНИП)", "Снилс"}:
                cell.number_format = "@"
        if values.get("_api_share_source"):
            from openpyxl.comments import Comment
            share_col = get_col_by_header(self.ws, 1, ["доля"])
            if share_col:
                source = values["_api_share_source"]
                marker = (API_SHARE_MARKER if source in {"api", "api-conflict"} else
                          API_TYPE_SHARE_MARKER if source in {"type", "joint-conflict"} else
                          API_CALCULATED_SHARE_MARKER if source == "calculated" else
                          API_TECHNICAL_SHARE_MARKER if source == "technical" else API_UNKNOWN_SHARE_MARKER)
                raw_part = values.get("_api_part_text")
                if raw_part is not None:
                    marker += "\nИсходное значение part: " + (raw_part.strip() or "(пусто)")
                self.ws.cell(row_idx, share_col).comment = Comment(marker, "RosreestrParser")
                if values.get("_api_share_warning"):
                    highlight_reconcile_rows(self.ws, [row_idx], share_col=share_col, reason=str(values["_api_share_warning"]))

    def append_error(self, flat_no: str, search_address: str, status: str, reason: str, cadastral: str = "", rr_address: str = "") -> None:
        row_idx = self.err_ws.max_row + 1
        row = [
            datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
            flat_no,
            search_address,
            status,
            reason,
            cadastral,
            rr_address,
        ]
        for idx, val in enumerate(row, start=1):
            self.err_ws.cell(row_idx, idx).value = val

    def save(self) -> None:
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        if self.export_format == "roskvartal":
            build_roskvartal_sheet_from_data(self.wb)
            result_sheets = {"Roskvartal"}
        elif self.export_format == "snt":
            result_sheets = {"Земельные участки", "Здания"}
        elif self.export_format == "full":
            result_sheets = FULL_RESULT_SHEETS
        else:
            result_sheets = RESULT_SHEETS
        self.log_path = save_result_and_log_workbooks(self.wb, self.output_path, result_sheets=result_sheets, log_kind="result",
                                                     atomic=self.export_format in {"full", "roskvartal"} or (self.export_format == "snt" and self.wb.properties.identifier in {SNT_QUIET_WORKBOOK_MARKER, GSK_QUIET_WORKBOOK_MARKER}) or getattr(self, "quiet_unnumbered_atomic", False),
                                                     keep_empty_result=FULL_RESULT_SHEETS if self.export_format == "full" else {"Данные"} if getattr(self, "quiet_unnumbered_atomic", False) else None)


# ----------------------------- Playwright worker -----------------------------


class ParserWorker(threading.Thread):
    def __init__(self, cfg: dict[str, Any], log_queue: queue.Queue[str], ready_event: threading.Event, pause_event: threading.Event, stop_event: threading.Event):
        super().__init__(daemon=True)
        self.cfg = cfg
        self.log_queue = log_queue
        self.ready_event = ready_event
        self.pause_event = pause_event
        self.stop_event = stop_event
        self.shutdown_event = threading.Event()
        self._manual_wait_lock = threading.Lock()
        self._manual_waiting = threading.Event()
        self._quiet_limit_wait: QuietLimitWait | None = None
        self._quiet_probe_consumed = False
        self._task_stopped = False
        self.playwright = None
        self.context = None
        self.page = None
        self.excel: ExcelOutput | None = None
        self.next_task_event = threading.Event()
        self.idle = False
        self.completed_task_id = 0
        self.metrics: dict[str, int] = {}
        self.run_started_at = ""

    def log(self, msg: str) -> None:
        self.log_queue.put(msg)

    def parser_mode(self) -> str:
        mode = str(self.cfg.get("parser_mode") or "").strip()
        if not mode:
            mode = "cadastral" if bool(self.cfg.get("collect_cadastral_only", False)) else "oss"
        return mode

    def is_snt_mode(self) -> bool:
        return self.parser_mode() == "snt"

    def is_cadastral_mode(self) -> bool:
        return self.parser_mode() == "cadastral"

    def is_cadastral_queue_mode(self) -> bool:
        return self.parser_mode() == "cad_queue"

    def is_full_info_mode(self) -> bool:
        return self.parser_mode() == "full"

    def wait_control(self) -> bool:
        while not self.stop_event.is_set() and not self.pause_event.is_set():
            time.sleep(0.2)
        return not self.stop_event.is_set()

    def manual_continue_available(self) -> bool:
        return (self._manual_waiting.is_set() and not self.ready_event.is_set()
                and self.pause_event.is_set() and not self.stop_event.is_set()
                and not self.shutdown_event.is_set() and not self.idle)

    def request_manual_continue(self) -> bool:
        with self._manual_wait_lock:
            if not self.manual_continue_available():
                return False
            self.ready_event.set()
            return True

    def wait_manual_continue(self, reason: str) -> bool:
        with self._manual_wait_lock:
            if self.stop_event.is_set():
                raise StopRequested("Остановка во время ожидания входа/капчи")
            self.ready_event.clear()
            self._manual_waiting.set()
        try:
            self.log(reason)
            self.log("Нажмите кнопку «Продолжить после входа/капчи», когда можно идти дальше.")
            while not self.stop_event.is_set():
                if self.ready_event.wait(timeout=0.5):
                    if not self.wait_control():
                        raise StopRequested("Остановка во время ожидания входа/капчи")
                    return True
            raise StopRequested("Остановка во время ожидания входа/капчи")
        finally:
            with self._manual_wait_lock:
                self._manual_waiting.clear()
                self.ready_event.clear()

    def human_delay(self) -> None:
        lo = float(self.cfg.get("pause_min_seconds", 3) or 0)
        hi = float(self.cfg.get("pause_max_seconds", 7) or lo)
        if hi < lo:
            hi = lo
        delay = random.uniform(lo, hi)
        self.controlled_sleep(delay)

    def controlled_sleep(self, seconds: float, *, log_every: int = 30, reason: str = "", monotonic_clock: bool = False) -> bool:
        """Сон, который уважает Пауза/Стоп. Возвращает False при Stop."""
        clock = time.monotonic if monotonic_clock else time.time
        end = clock() + max(0.0, float(seconds))
        state = getattr(self, "_quiet_limit_wait", None) if monotonic_clock and reason == "Ожидание снятия лимита Росреестра" else None
        if state is not None:
            end = state.deadline
        next_log = clock() + log_every
        while clock() < end:
            if not self.wait_control():
                return False
            now = clock()
            if state is not None and state.consume():
                self._quiet_probe_consumed = True
                return True
            if reason and now >= next_log:
                left = int(max(0, end - now))
                self.log(f"  {reason}: осталось примерно {left} сек.")
                next_log = now + log_every
            time.sleep(0.2)
        return not self.stop_event.is_set()

    def build_progress_path(self, base: Path, address_prefix: str, start_flat: int, end_flat: int) -> Path:
        mode = self.parser_mode()
        if mode == "snt":
            return snt_progress_path(base, self.cfg, start_flat, end_flat)

        # Прогресс ОСС, полного режима, режима кадастровых номеров и очереди КН должен быть раздельным.
        # Иначе один режим может отметить квартиры обработанными, а другой режим пропустит их и сохранит пустой result.
        if mode == "cad_queue":
            queue_path = str(self.cfg.get("cadastral_queue_file_path") or "").strip()
            source = Path(queue_path).stem if queue_path else (house_address_from_prefix(address_prefix) or address_prefix or "queue")
            slug = filename_slug(f"cad_queue_{source}") or "cad_queue"
            return base / "state" / f"progress_{slug}.json"

        house = house_address_from_prefix(address_prefix) or address_prefix or "house"
        mode_prefix = mode if mode in {"oss", "full", "cadastral"} else "oss"
        if mode == "oss" and str(self.cfg.get("oss_export_format") or "burmistr") == "roskvartal":
            mode_prefix += "_roskvartal"
        if quiet_api_enabled(self.cfg):
            mode_prefix += "_quiet"
        slug = filename_slug(f"{mode_prefix}_{house}_kv_{start_flat}-{end_flat}") or f"progress_{mode_prefix}"
        return base / "state" / f"progress_{slug}.json"

    def load_progress_state(self, path: Path) -> dict[str, Any]:
        if not path.exists():
            return {}
        try:
            with path.open("r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception as e:
            self.log(f"Не удалось прочитать прогресс {path}: {e}")
            return {}

    def save_progress_state(self) -> None:
        path = getattr(self, "progress_path", None)
        if not path:
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            state = getattr(self, "progress_state", {}) or {}
            state["updated_at"] = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
            state["done_units"] = sorted(getattr(self, "done_units", set()))
            state["done_cadastrals"] = sorted(getattr(self, "processed_cadastrals", set()))
            if self.excel:
                state["output_path"] = str(self.excel.output_path)
            if quiet_api_enabled(self.cfg) and (self.is_snt_mode() or self.is_full_info_mode() or self.cfg.get("include_unnumbered_house_objects", False)):
                fd, filename = tempfile.mkstemp(prefix=".progress-", suffix=".tmp", dir=path.parent)
                os.close(fd)
                tmp = Path(filename)
                try:
                    save_config(tmp, state)
                    os.replace(tmp, path)
                finally:
                    tmp.unlink(missing_ok=True)
            else:
                with path.open("w", encoding="utf-8") as f:
                    json.dump(state, f, ensure_ascii=False, indent=2)
        except Exception as e:
            self.log(f"Не удалось сохранить прогресс: {e}")
            if quiet_api_enabled(self.cfg) and (self.is_snt_mode() or self.is_full_info_mode() or self.cfg.get("include_unnumbered_house_objects", False)):
                raise QuietApiError("Не удалось сохранить файл прогресса тихого режима.") from None

    def mark_unit_done(self, unit_no: str, status: str = "done") -> None:
        if not bool(self.cfg.get("resume_enabled", True)):
            return
        key = clean_unit_number(unit_no) or str(unit_no)
        if not hasattr(self, "done_units"):
            self.done_units = set()
        self.done_units.add(key.upper())
        state = getattr(self, "progress_state", {}) or {}
        state["last_unit"] = key
        state["last_status"] = status
        self.progress_state = state
        self.save_progress_state()

    def run(self) -> None:
        """
        Рабочий поток живёт между задачами, если браузер оставлен открытым.
        Это позволяет запустить следующий дом/объект без повторной авторизации:
        пользователь меняет настройки и снова нажимает «Старт».
        """
        while not self.shutdown_event.is_set():
            self.idle = False
            self._task_stopped = False
            self._quiet_task_interrupted = False
            try:
                if not self.stop_event.is_set():
                    self._run_inner()
            except StopRequested:
                self._task_stopped = True
                self._quiet_task_interrupted = quiet_api_enabled(self.cfg)
                self.log("Текущая задача остановлена.")
            except Exception:
                self._quiet_task_interrupted = quiet_api_enabled(self.cfg)
                self.log("Критическая ошибка:\n" + traceback.format_exc())
            finally:
                try:
                    if self.excel:
                        self.excel.save()
                        self.log(f"Excel сохранён: {self.excel.output_path}")
                        self.log(f"Лог Excel сохранён: {self.excel.log_path}") if self.excel.log_path else None
                except Exception as e:
                    self.log(f"Не удалось сохранить Excel: {e}")
                self.excel = None

            self._task_stopped = self._task_stopped or self.stop_event.is_set()
            self.completed_task_id += 1

            if self.shutdown_event.is_set():
                break

            if self.cfg.get("close_browser_after_finish", False) and not self._task_stopped:
                break

            self.idle = True
            task_status = "Задача прервана, очередь не завершена. " if self._task_stopped or self._quiet_task_interrupted else "Задача завершена. "
            self.log(
                task_status + "Браузер пока оставлен открытым. "
                "Можно изменить настройки и нажать «Старт» — следующая задача пойдёт в этом же браузере без новой авторизации. "
                "Чтобы закрыть браузер, нажмите «Стоп» или выберите закрытие в появившемся вопросе."
            )

            # Остановка задачи не завершает браузерную сессию.
            # Ждём следующую задачу или подтверждённое закрытие браузера.
            while not self.shutdown_event.is_set():
                if self.next_task_event.wait(timeout=0.5):
                    self.next_task_event.clear()
                    break

            if self.shutdown_event.is_set():
                break

            self.log("Запускаю следующую задачу в уже открытом браузере.")
            # цикл продолжится и вызовет _run_inner() с тем же self.context/page

        self.idle = False
        self.close_browser()
        self.log("Работа завершена.")

    def request_next_task(self, cfg: dict[str, Any]) -> None:
        if self.shutdown_event.is_set():
            return
        self.cfg = cfg.copy()
        self.stop_event.clear()
        self.idle = False
        self.next_task_event.set()

    def request_stop(self) -> None:
        self.stop_event.set()
        self.pause_event.set()
        self.ready_event.set()

    def request_shutdown(self) -> None:
        self.shutdown_event.set()
        self.idle = False
        self.request_stop()
        self.next_task_event.set()

    def close_browser(self) -> None:
        try:
            if self.context:
                self.context.close()
        except Exception:
            pass
        self.context = None
        self.page = None
        try:
            if self.playwright:
                self.playwright.stop()
        except Exception:
            pass
        self.playwright = None

    def _run_inner(self) -> None:
        try:
            from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
            from playwright.sync_api import sync_playwright
        except Exception as e:
            raise RuntimeError("Не установлен Playwright. Запустите setup.bat") from e

        base = app_dir()
        template_path = Path(self.cfg.get("template_path") or "template_burmistr.xlsx")
        if self.parser_mode() == "snt":
            template_path = Path(self.cfg.get("snt_template_path") or "template_snt.xlsx")
        elif self.parser_mode() == "full":
            template_path = Path(self.cfg.get("full_info_template_path") or "template_full_info.xlsx")
        elif self.parser_mode() == "oss" and str(self.cfg.get("oss_export_format") or "burmistr") == "burmistr" and template_path.name.lower() in {"template.xlsx", "", "template_snt.xlsx"}:
            template_path = Path("template_burmistr.xlsx")
        elif self.parser_mode() == "oss" and str(self.cfg.get("oss_export_format") or "burmistr") == "roskvartal" and template_path.name.lower() in {"template.xlsx", "template_burmistr.xlsx", "", "template_snt.xlsx"}:
            template_path = Path("template_roskvartal.xlsx")
        if not template_path.is_absolute():
            # Сначала рядом с программой, потом как ресурс PyInstaller.
            p1 = base / template_path
            p2 = resource_path(str(template_path))
            template_path = p1 if p1.exists() else p2
        default_output = ("output/gsk/result.xlsx" if self.cfg.get("_gsk_mode") else
                          SNT_DEFAULT_OUTPUT_PATH if self.is_snt_mode() else "output/result.xlsx")
        output_path = Path(self.cfg.get("output_path") or default_output)
        if not output_path.is_absolute():
            output_path = base / output_path

        start_flat = int(self.cfg.get("start_flat") or 1)
        end_flat = int(self.cfg.get("end_flat") or start_flat)
        address_prefix = str(self.cfg.get("address_prefix") or "").strip()
        if self.parser_mode() == "snt":
            address_prefix = f"{self.cfg.get('snt_city') or ''} {self.cfg.get('snt_name') or ''}".strip() or address_prefix
            if self.cfg.get("_gsk_mode"):
                address_prefix = "ГСК " + address_prefix

        resume_enabled = bool(self.cfg.get("resume_enabled", True))
        self.progress_path = self.build_progress_path(base, address_prefix, start_flat, end_flat)
        self.progress_state = self.load_progress_state(self.progress_path) if resume_enabled else {}
        if self.is_snt_mode() and quiet_api_enabled(self.cfg) and self.cfg.get("_snt_extend_from"):
            choices = quiet_snt_extension_candidates(base, self.cfg, start_flat, end_flat)
            if len(choices) != 1 or str(choices[0][0]) != self.cfg["_snt_extend_from"]:
                raise QuietApiError("СНТ: прежний прогресс изменился; запустите задачу повторно.")
            self.progress_state = choices[0][1]
            self.log(f"СНТ: расширение диапазона с сохранением прежнего Excel: {self.progress_state['output_path']}")
        if resume_enabled and self.progress_state.get("output_path") and not Path(str(self.progress_state.get("output_path"))).exists():
            self.log(
                "Найден файл прогресса, но прежний Excel-результат отсутствует. "
                "Вероятно, итоговый файл был перенесён или удалён. Прогресс для пропуска объектов сброшен."
            )
            self.progress_state = {}
        append_existing = False

        if self.is_snt_mode():
            output_path, append_existing = select_snt_output_path(output_path, self.cfg, self.progress_state, address_prefix, start_flat, end_flat)
            if str(self.progress_state.get("output_path") or "") != str(output_path):
                self.progress_state = {}
            mode = "ГСК" if self.cfg.get("_gsk_mode") else "СНТ"
            self.log(f"{mode}: {'продолжение/дозапись' if append_existing else 'новый результат'}: {output_path}")
        else:
            if resume_enabled and self.progress_state.get("output_path") and Path(str(self.progress_state.get("output_path"))).exists():
                output_path = Path(str(self.progress_state.get("output_path")))
                append_existing = True
                self.log(f"Продолжение с места: использую прежний Excel: {output_path}")
            elif bool(self.cfg.get("auto_output_filename", True)):
                output_path = build_auto_output_path(output_path, address_prefix, start_flat, end_flat)
                self.log(f"Автоимя итогового файла: {output_path}")
            if quiet_api_enabled(self.cfg) and not append_existing:
                output_path = unique_path(output_path.with_name(output_path.stem + "_quiet" + output_path.suffix))
                self.log(f"Тихий режим: отдельный файл результата: {output_path}")

        if self.parser_mode() == "snt":
            export_format = "snt"
        elif self.parser_mode() == "full":
            export_format = "full"
        elif self.parser_mode() in {"oss", "cad_queue"}:
            export_format = str(self.cfg.get("oss_export_format") or "burmistr")
        else:
            export_format = "burmistr"
        self.excel = ExcelOutput(template_path, output_path, self.log, append_existing=append_existing, export_format=export_format,
                                 quiet_unnumbered_atomic=self.parser_mode() == "oss" and quiet_api_enabled(self.cfg) and self.cfg.get("include_unnumbered_house_objects", False))
        if self.is_snt_mode() and quiet_api_enabled(self.cfg):
            self.excel.wb.properties.identifier = GSK_QUIET_WORKBOOK_MARKER if self.cfg.get("_gsk_mode") else SNT_QUIET_WORKBOOK_MARKER
            if self.cfg.get("_gsk_mode"):
                self.excel.use_gsk_log_headers()
        elif self.is_snt_mode() and self.excel.wb.properties.identifier == SNT_QUIET_WORKBOOK_MARKER:
            self.excel.wb.properties.identifier = None
        self.run_started_at = datetime.now().strftime("%d.%m.%Y %H:%M:%S")
        self._quiet_stats = QuietApiStats() if quiet_api_enabled(self.cfg) else None
        self.metrics = {
            "Заданий всего": 0,
            "Участков в диапазоне": 0,
            "Обработано участков СНТ за запуск": 0,
            "Пропущено как уже обработанные": 0,
            "Найдено помещений/квартир": 0,
            "Не найдено": 0,
            "Номеров пропущено (только погашенные объекты)": 0,
            "Ошибок": 0,
            "Погашенных": 0,
            "Лимитов Росреестра": 0,
            "Зданий/участков": 0,
            "Кадастровых номеров без открытия карточек": 0,
            "Спорных результатов": 0,
            "Отклонённых строк поиска": 0,
            "Найдено зданий СНТ": 0,
        }

        self.done_units: set[str] = set(str(x).upper() for x in (self.progress_state.get("done_units", []) if resume_enabled else []))
        self.processed_cadastrals: set[str] = set(str(x) for x in (self.progress_state.get("done_cadastrals", []) if resume_enabled else []))
        if self.is_full_info_mode() and append_existing:
            self.processed_cadastrals.update(self.excel.full_saved_cadastrals)
        if resume_enabled:
            self.progress_state.update({
                "version": APP_TITLE,
                "address_prefix": address_prefix,
                "start_flat": start_flat,
                "end_flat": end_flat,
                "output_path": str(output_path),
                "started_at": self.progress_state.get("started_at") or self.run_started_at,
            })
            self.save_progress_state()
            if self.done_units:
                self.log(f"Продолжение с места включено. Уже обработано номеров: {len(self.done_units)}. Служебный файл прогресса: {self.progress_path}")

        profile_dir = Path(self.cfg.get("browser_profile_dir") or "profile_rosreestr")
        if not profile_dir.is_absolute():
            profile_dir = base / profile_dir
        profile_dir.mkdir(parents=True, exist_ok=True)

        if self.context is None or self.page is None or self.playwright is None:
            self.log("Открываю браузер. Авторизуйтесь вручную, если сайт попросит вход через Госуслуги/Росреестр.")
            self.playwright = sync_playwright().start()

            launch_kwargs = {
                "headless": False,
                "slow_mo": int(self.cfg.get("slow_mo_ms") or 0),
                "args": ["--disable-blink-features=AutomationControlled"],
            }

            channel = (self.cfg.get("browser_channel") or "").strip()
            try:
                if channel:
                    self.context = self.playwright.chromium.launch_persistent_context(str(profile_dir), channel=channel, **launch_kwargs)
                else:
                    self.context = self.playwright.chromium.launch_persistent_context(str(profile_dir), **launch_kwargs)
            except Exception as e:
                self.log(f"Не удалось открыть Chrome channel={channel!r}: {e}")
                self.log("Пробую открыть Playwright Chromium. Если ошибка повторится — запустите setup.bat.")
                self.context = self.playwright.chromium.launch_persistent_context(str(profile_dir), **launch_kwargs)

            self.page = self.context.pages[0] if self.context.pages else self.context.new_page()
            self.page.set_default_timeout(30000)
            self.page.goto(self.cfg.get("login_url"), wait_until="domcontentloaded", timeout=60000)

            if not self.wait_manual_continue("После успешной авторизации откройте/дождитесь личного кабинета и нажмите продолжение в этой программе."):
                return
        else:
            self.log("Использую уже открытый браузер и текущую авторизованную сессию.")
            try:
                self.page.set_default_timeout(30000)
            except Exception:
                pass

        self.open_service_page()
        self._quiet_numbered_active = False
        # Preserve the last completed request time across tasks in this worker.
        if not hasattr(self, "_quiet_last_response"):
            self._quiet_last_response = None
        if quiet_api_enabled(self.cfg):
            self.log("Тихий режим (экспериментальный): авторизованный браузер остаётся открытым, поиск выполняется последовательными запросами API.")
            self.log(f"  Пресет: {self.cfg.get('pause_preset') or 'Обычно'}; интервал после ответа API: {quiet_api_interval(self.cfg):g} сек. Паузы между номерами не складываются с этим интервалом.")
            self.log(f"  Лимит: первое ожидание {quiet_limit_delay(self.cfg, 1, None):g} сек., дальнейшее {quiet_limit_delay(self.cfg, 2, None):g} сек.; учитывается Retry-After.")
        elif self.cfg.get("quiet_api_mode") and self.parser_mode() != "snt":
            self.log("Тихий режим недоступен для этой комбинации настроек; используется обычный режим.")

        if self.is_snt_mode():
            self.process_snt_mode(start_flat, end_flat)
            if self.excel:
                try:
                    self.write_run_summary(address_prefix, start_flat, end_flat)
                except Exception as e:
                    mode = "ГСК" if self.cfg.get("_gsk_mode") else "СНТ"
                    self.log(f"Не удалось выполнить сводку {mode}: {e}")
                self.excel.save()
                prefix = "Частичный результат тихого режима" if self._quiet_task_interrupted else "Готово"
                self.log(f"{prefix}: {self.excel.output_path}")
                self.log(f"Лог-файл: {self.excel.log_path}") if self.excel.log_path else None
            return

        if self.is_cadastral_queue_mode():
            self.process_cadastral_queue_mode()
            if self.excel:
                try:
                    self.excel.validate_result()
                    self.write_run_summary(address_prefix, start_flat, end_flat)
                except Exception as e:
                    self.log(f"Не удалось выполнить проверку/сводку режима списка КН: {e}")
                self.excel.save()
                self.log(f"Готово: {self.excel.output_path}")
                self.log(f"Лог-файл: {self.excel.log_path}") if self.excel.log_path else None
            return

        search_numbered = bool(self.cfg.get("search_numbered_units", True))
        try_variants = bool(self.cfg.get("try_address_variants", False))

        manual_numbers = str(self.cfg.get("manual_unit_numbers") or "")
        manual_file_path = str(self.cfg.get("manual_unit_file_path") or "")
        extra_numbers = str(self.cfg.get("extra_unit_numbers") or "")
        unit_queue = build_full_unit_queue(start_flat, end_flat, extra_numbers, manual_numbers, manual_file_path, include_range=search_numbered)

        quiet_interrupted = False
        quiet_mode = quiet_api_enabled(self.cfg)
        if quiet_mode:
            self.quiet_stats().queue_started = time.monotonic()
            self.metrics["Номеров в очереди API"] = len(unit_queue)
            self.metrics["Временных ошибок API"] = 0
            self.metrics["Остановок тихого режима"] = 0
            self.metrics["Обработано номеров API за запуск"] = 0
            self.metrics["Пропущено по прогрессу API"] = 0
            self.metrics["Осталось номеров API"] = len(unit_queue)
        if unit_queue:
            if search_numbered:
                self.log(f"Этап 1: поиск квартир/помещений. Очередь: {len(unit_queue)} номеров.")
            else:
                self.log(f"Этап 1: диапазон выключен, используется ручная очередь. Очередь: {len(unit_queue)} номеров.")
            if extra_numbers.strip() and search_numbered:
                self.log("  Дополнительные номера: " + ", ".join(parse_extra_unit_numbers(extra_numbers)))
            manual_from_text = parse_extra_unit_numbers(manual_numbers)
            if manual_from_text:
                self.log("  Ручная очередь из поля: " + ", ".join(manual_from_text))
            if manual_file_path.strip():
                try:
                    manual_from_file = read_manual_units_from_file(manual_file_path)
                    self.log(f"  Ручная очередь из файла: {len(manual_from_file)} номеров — " + ", ".join(manual_from_file[:30]) + (" ..." if len(manual_from_file) > 30 else ""))
                except Exception as e:
                    self.log(f"  Не удалось прочитать файл ручной очереди: {e}")
            for idx, flat in enumerate(unit_queue, start=1):
                    if not self.wait_control():
                        break
                    flat_key = (clean_unit_number(flat) or str(flat)).upper()
                    if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_units", True)) and flat_key in getattr(self, "done_units", set()):
                        self.log(f"[{idx}/{len(unit_queue)}] Пропуск помещения {flat}: уже обработано по файлу прогресса.")
                        if quiet_mode:
                            self.metrics["Пропущено по прогрессу API"] += 1
                            self.metrics["Осталось номеров API"] -= 1
                        continue
                    search_addresses = (full_search_addresses if self.is_full_info_mode() else build_search_addresses)(address_prefix, str(flat), enabled=try_variants)
                    primary_address = search_addresses[0] if search_addresses else f"{address_prefix} {flat}".strip()
                    self.log(f"[{idx}/{len(unit_queue)}] Ищу помещение {flat}: {primary_address}")
                    if try_variants and len(search_addresses) > 1:
                        self.log("  Варианты поиска: " + " | ".join(search_addresses))
                    try:
                        self.metrics["Заданий всего"] = self.metrics.get("Заданий всего", 0) + 1
                        if quiet_api_enabled(self.cfg):
                            self._quiet_numbered_active = True
                        try:
                            self.process_flat(str(flat), search_addresses)
                        finally:
                            self._quiet_numbered_active = False
                    except QuietApiError as e:
                        quiet_interrupted = True
                        self.log(f"Тихий режим остановлен: {e} Текущий номер не отмечен обработанным. Проверьте браузер и ограничения сервиса перед новым запуском.")
                        self.metrics["Остановок тихого режима"] = self.metrics.get("Остановок тихого режима", 0) + 1
                        limited = isinstance(e, QuietApiRateLimit)
                        if self.excel:
                            self.excel.append_error(str(flat), primary_address, "Лимит Росреестра" if limited else "Тихий режим остановлен", str(e))
                        break
                    except StopRequested:
                        quiet_interrupted = quiet_api_enabled(self.cfg)
                        break
                    except Exception:
                        self.log(f"Ошибка по помещению {flat}:\n{traceback.format_exc()}")
                        if self.excel:
                            self.excel.append_error(str(flat), primary_address, "Ошибка", "Исключение при обработке. Подробности в логе.")
                        if quiet_api_enabled(self.cfg):
                            quiet_interrupted = True
                            self.log("Тихий режим остановлен, номер не отмечен обработанным.")
                            break
                    if quiet_api_enabled(self.cfg):
                        if self.excel:
                            self.excel.save()
                        # process_flat returned normally, so the unit is complete even if Stop arrived just after it.
                        self.mark_unit_done(str(flat))
                        self.metrics["Обработано номеров API за запуск"] += 1
                        self.metrics["Осталось номеров API"] -= 1
                    else:
                        if not self.stop_event.is_set():
                            self.mark_unit_done(str(flat))
                        if self.excel and self.cfg.get("save_after_each_flat", True):
                            self.excel.save()
                    if quiet_mode:
                        if idx < len(unit_queue) and not self.stop_event.is_set():
                            lo = max(0.0, float(self.cfg.get("pause_min_seconds", 3) or 0))
                            hi = max(lo, float(self.cfg.get("pause_max_seconds", 7) or lo))
                            if not self.quiet_wait(random.uniform(lo, hi), "unit"):
                                quiet_interrupted = True
                                break
                    else:
                        self.human_delay()
        else:
            if search_numbered:
                self.log("Очередь квартир/помещений пустая. Этап квартир пропущен.")
            else:
                self.log("Этап квартир/помещений по номерам выключен, ручная очередь пустая.")

        if quiet_mode and self.metrics["Осталось номеров API"] > 0:
            quiet_interrupted = True
        if bool(self.cfg.get("include_unnumbered_house_objects", False)) and not self.stop_event.is_set():
            if quiet_mode:
                if quiet_interrupted:
                    self.metrics["Этап без номеров API"] = "Не начат: этап номеров прерван"
                else:
                    try:
                        self.run_quiet_unnumbered_stage()
                    except StopRequested:
                        quiet_interrupted = True
                        self.metrics["Этап без номеров API"] = "Прерван"
                    except Exception as exc:
                        quiet_interrupted = True
                        self.metrics["Этап без номеров API"] = "Прерван"
                        self.metrics["Остановок тихого режима"] += 1
                        reason = str(exc) if isinstance(exc, QuietApiError) else "Ошибка обработки или сохранения объекта без номера."
                        self.log(f"Тихий поиск без номеров остановлен: {reason}")
                        self.excel.append_error(".", house_address_from_prefix(address_prefix), "Тихий режим остановлен", reason)
            elif bool(self.cfg.get("resume_enabled", True)) and "__UNNUMBERED__" in getattr(self, "done_units", set()):
                self.log("Этап 2 пропущен: поиск помещений без номеров уже был выполнен по файлу прогресса.")
            else:
                self.log("Этап 2: поиск помещений без номеров по голому адресу дома.")
                self.process_unnumbered_house_objects()
                if not self.stop_event.is_set():
                    self.mark_unit_done("__UNNUMBERED__")
        elif not self.stop_event.is_set():
            self.log("Этап поиска помещений без номеров выключен.")

        self._quiet_task_interrupted = quiet_api_enabled(self.cfg) and (quiet_interrupted or self.stop_event.is_set())
        if quiet_api_enabled(self.cfg):
            self.quiet_stats().queue_finished = time.monotonic()
            self.metrics["Статус очереди API"] = "Прервана" if self._quiet_task_interrupted else "Завершена"
            self.log(f"Очередь API: всего {len(unit_queue)}, обработано за запуск {self.metrics['Обработано номеров API за запуск']}, пропущено по прогрессу {self.metrics['Пропущено по прогрессу API']}, осталось {self.metrics['Осталось номеров API']}.")
        if self.excel:
            try:
                self.excel.validate_result()
                self.write_run_summary(address_prefix, start_flat, end_flat)
            except Exception as e:
                self.log(f"Не удалось выполнить проверку/сводку: {e}")
            self.excel.save()
            prefix = "Частичный результат тихого режима" if self._quiet_task_interrupted else "Готово"
            self.log(f"{prefix}: {self.excel.output_path}")
            self.log(f"Лог-файл: {self.excel.log_path}") if self.excel.log_path else None

    def write_run_summary(self, address_prefix: str, start_flat: int, end_flat: int) -> None:
        if not self.excel:
            return
        if self.is_snt_mode():
            summary = {
                "Версия программы": APP_TITLE,
                "Дата/время начала": self.run_started_at,
                "Дата/время окончания": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
                "Режим парсинга": "ГСК — гаражи и земельные участки" if self.cfg.get("_gsk_mode") else "Реестр земельных участков / СНТ",
                "Способ получения данных": "Тихий API (экспериментальный)" if quiet_api_enabled(self.cfg) else "Обычный браузер",
                "Город / населённый пункт": str(self.cfg.get("snt_city") or "").strip(),
                "Название товарищества": str(self.cfg.get("snt_name") or "").strip(),
                "Кадастровые кварталы": str(self.cfg.get("snt_cadastral_quarters") or "").strip(),
                "Диапазон участков": f"{start_flat}–{end_flat}",
                "Дополнительные участки": str(self.cfg.get("extra_unit_numbers") or "").strip(),
                "Ручная очередь участков": str(self.cfg.get("manual_unit_numbers") or "").strip(),
                "Файл ручной очереди": str(self.cfg.get("manual_unit_file_path") or "").strip(),
                "Перебирать участки по диапазону": "да" if self.cfg.get("search_numbered_units") else "нет",
                "Пробовать варианты адреса": "да" if self.cfg.get("snt_try_address_variants") else "нет",
                "Записывать актуальные участки": "да" if self.cfg.get("snt_include_actual") else "нет",
                "Записывать погашенные участки": "да" if self.cfg.get("snt_include_redeemed") else "нет",
                "Записывать найденные здания": "да" if self.cfg.get("snt_write_buildings", True) else "нет",
                "Добавлять не найденные участки": "да" if self.cfg.get("snt_write_not_found") else "нет",
                "Пресет пауз": self.cfg.get("pause_preset", ""),
                "=== Текущий запуск ===": "",
                "Участков в диапазоне": self.metrics.get("Участков в диапазоне", self.metrics.get("Заданий всего", 0)),
                "Пропущено как уже обработанные": self.metrics.get("Пропущено как уже обработанные", 0),
                "Обработано в текущем запуске": self.metrics.get("Обработано участков СНТ за запуск", 0),
                "Осталось в очереди": max(0, self.metrics.get("Участков в диапазоне", 0) - self.metrics.get("Обработано участков СНТ за запуск", 0) - self.metrics.get("Пропущено как уже обработанные", 0)),
                "Найдено актуальных/действующих участков за запуск": self.metrics.get("Найдено земельных участков СНТ", 0),
                "Найдено погашенных участков за запуск": self.metrics.get("Погашенных", 0),
                "Не найдено участков за запуск": self.metrics.get("Не найдено", 0),
                "Найдено зданий за запуск": self.metrics.get("Найдено зданий СНТ", 0),
                "Отклонённых строк поиска за запуск": self.metrics.get("Отклонённых строк поиска", 0),
                "Спорных участков за запуск": self.metrics.get("Спорных результатов", 0),
                "Ошибок за запуск": self.metrics.get("Ошибок", 0),
                "Лимитов Росреестра за запуск": self.metrics.get("Лимитов Росреестра", 0),
                "Статус очереди": self.metrics.get("Статус очереди API", "Завершена" if not self.stop_event.is_set() else "Прервана"),
                "=== Весь итоговый файл ===": "",
            }
            try:
                summary.update(self.excel.snt_result_totals() if self.excel else {})
            except Exception as e:
                summary["Итог итоговый файла"] = f"Не удалось посчитать: {e}"
        else:
            summary = {
                "Версия программы": APP_TITLE,
                "Дата/время начала": self.run_started_at,
                "Дата/время окончания": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
                "Адрес до номера": address_prefix,
                "Режим парсинга": PARSER_MODE_LABELS.get(str(self.cfg.get("parser_mode") or "oss"), str(self.cfg.get("parser_mode") or "oss")),
                "Способ получения данных": "Тихий API (экспериментальный)" if quiet_api_enabled(self.cfg) else "Обычный браузер",
                "Диапазон": f"{start_flat}–{end_flat}",
                "Дополнительные номера": str(self.cfg.get("extra_unit_numbers") or "").strip(),
                "Ручная очередь": str(self.cfg.get("manual_unit_numbers") or "").strip(),
                "Файл ручной очереди": str(self.cfg.get("manual_unit_file_path") or "").strip(),
                "Файл списка кадастровых номеров": str(self.cfg.get("cadastral_queue_file_path") or "").strip(),
                "Искать квартиры/помещения по диапазону": "да" if self.cfg.get("search_numbered_units") else "нет",
                "Поиск помещений без номеров": "да" if self.cfg.get("include_unnumbered_house_objects") else "нет",
                "Только собрать кадастровые номера": "да" if self.cfg.get("collect_cadastral_only") else "нет",
                "Пресет пауз": self.cfg.get("pause_preset", ""),
            }
            if self.parser_mode() in {"oss", "cad_queue"}:
                summary["Формат выгрузки ОСС"] = OSS_EXPORT_FORMAT_LABELS.get(str(self.cfg.get("oss_export_format") or "burmistr"), str(self.cfg.get("oss_export_format") or "burmistr"))
            summary.update(self.metrics)
            summary["Не найдено номеров (без погашенных)"] = self.metrics.get("Не найдено", 0)
            summary["Технических ошибок обработки"] = self.metrics.get("Ошибок", 0)
            summary["Номеров со спорным выбором КН"] = self.metrics.get("Номеров со спорным выбором КН", 0)
            summary["Составных помещений записано"] = self.metrics.get("Составных помещений записано", 0)
        if quiet_api_enabled(self.cfg):
            summary.update({
                "Временных ошибок API": self.metrics.get("Временных ошибок API", 0),
                "Остановок тихого режима": self.metrics.get("Остановок тихого режима", 0),
                "API: интервал после ответа (текущая настройка), сек": quiet_api_interval(self.cfg),
                "API: первое ожидание лимита, сек": quiet_limit_delay(self.cfg, 1, None),
                "API: последующие ожидания лимита, сек": quiet_limit_delay(self.cfg, 2, None),
                "API: область отсчёта повторов лимита": "Для каждого отдельного запроса; Retry-After учитывается",
            })
            if self.is_snt_mode():
                summary["Участков с неполными карточками"] = self.metrics.get("Участков с неполными карточками", 0)
            summary.update(self.quiet_stats().summary(int(self.metrics.get("Обработано участков СНТ за запуск" if self.is_snt_mode() else "Обработано номеров API за запуск", 0))))
        if self.is_snt_mode() and self.cfg.get("_gsk_mode"):
            labels = {
                "Название товарищества": "Название гаражного кооператива",
                "Диапазон участков": "Диапазон номеров гаражей",
                "Дополнительные участки": "Дополнительные номера гаражей",
                "Ручная очередь участков": "Ручная очередь номеров гаражей",
                "Файл ручной очереди": "Файл ручной очереди номеров гаражей",
                "Перебирать участки по диапазону": "Перебирать номера гаражей по диапазону",
                "Записывать актуальные участки": "Записывать актуальные объекты",
                "Записывать погашенные участки": "Записывать погашенные объекты",
                "Добавлять не найденные участки": "Добавлять номера без найденных объектов",
                "Участков в диапазоне": "Номеров гаражей в очереди",
                "Не найдено участков за запуск": "Номеров без найденных объектов за запуск",
                "Спорных участков за запуск": "Спорных результатов за запуск",
                "Участков с неполными карточками": "Номеров гаражей с неполными карточками",
                "Не найдено участков, уникально": "Номеров без найденных объектов, уникально",
            }
            summary = {labels.get(key, key): value for key, value in summary.items()}
        self.excel.write_summary(summary)

    def detect_captcha(self) -> bool:
        try:
            text = self.page.inner_text("body", timeout=3000) if self.page else ""
        except Exception:
            return False
        return any(word in normalize_text(text) for word in ["капча", "captcha", "введите символы", "проверочный код"])

    def detect_rate_limit(self) -> bool:
        """Росреестр иногда показывает toast: превышен лимит обращений."""
        try:
            if getattr(self, "visible_cadastral_rows_count", None) and self.visible_cadastral_rows_count() > 0:
                try:
                    self.close_rosreestr_notifications()
                except Exception:
                    pass
                return False
            text = self.page.inner_text("body", timeout=3000) if self.page else ""
        except Exception:
            return False
        t = normalize_text(text)
        found = (
            "превышен лимит обращений" in t
            or ("попробуйте позже" in t and "список объектов" in t)
            or "не удалось получить список объектов недвижимости" in t
        )
        if found:
            try:
                self.close_rosreestr_notifications()
            except Exception:
                pass
        return found

    def is_login_page(self) -> bool:
        """Понимаем, что сайт вернул на авторизацию. Это не ошибка: ждём пользователя."""
        assert self.page is not None
        url = (self.page.url or "").lower()
        if "/login" in url or "esia" in url or "gosuslugi" in url:
            return True
        try:
            text = normalize_text(self.page.inner_text("body", timeout=3000))
        except Exception:
            text = ""
        login_markers = [
            "войти",
            "авторизац",
            "госуслуг",
            "единая система идентификации",
            "логин",
            "пароль",
        ]
        service_markers = [
            "справочная информация по объектам недвижимости",
            "адрес или кадастровый номер",
            "выберите тип поиска",
        ]
        if any(m in text for m in service_markers):
            return False
        return any(m in text for m in login_markers)

    def service_page_ready(self) -> bool:
        assert self.page is not None
        try:
            text = normalize_text(self.page.inner_text("body", timeout=5000))
        except Exception:
            return False
        return (
            "справочная информация по объектам недвижимости" in text
            or "адрес или кадастровый номер" in text
            or "выберите тип поиска" in text
        )

    def safe_goto(self, url: str, timeout: int = 60000) -> None:
        """Переход без падения на типовом редиректе Росреестра service -> login."""
        assert self.page is not None
        try:
            self.page.goto(url, wait_until="domcontentloaded", timeout=timeout)
        except Exception as e:
            msg = str(e)
            if "interrupted by another navigation" in msg or "NS_BINDING_ABORTED" in msg:
                self.log("  Переход был прерван редиректом сайта, продолжаю проверку текущей страницы.")
                try:
                    self.page.wait_for_load_state("domcontentloaded", timeout=15000)
                except Exception:
                    pass
            else:
                raise
        try:
            self.page.wait_for_load_state("networkidle", timeout=15000)
        except Exception:
            pass

    def open_service_page(self) -> None:
        assert self.page is not None
        service_url = self.cfg.get("service_url")

        # Росреестр часто редиректит service_url на /login, если авторизация ещё не завершена
        # или если ЕСИА открыла промежуточную страницу. Это не критическая ошибка — даём
        # пользователю вручную завершить вход и нажать «Продолжить».
        for step in range(1, 6):
            self.safe_goto(service_url, timeout=60000)

            if self.detect_captcha():
                if not self.wait_manual_continue("Похоже, появилась капча. Введите её вручную в браузере."):
                    return
                continue

            if self.service_page_ready():
                return

            if self.is_login_page():
                if not self.wait_manual_continue(
                    "Сайт вернул на страницу входа. Завершите авторизацию в браузере и нажмите «Продолжить»."
                ):
                    return
                continue

            # Иногда после входа ЛК открывает главную страницу, а не нужный сервис.
            # Повторяем прямой переход несколько раз; если не получится — просим открыть сервис вручную.
            if step < 5:
                self.log("  Сервисная страница пока не открылась, повторяю переход.")
                time.sleep(2)
                continue

            if not self.wait_manual_continue(
                "Не удалось автоматически открыть страницу сервиса. Откройте её вручную в браузере и нажмите «Продолжить»."
            ):
                return
            if self.service_page_ready():
                return

        if not self.service_page_ready():
            raise RuntimeError("Не удалось открыть страницу сервиса справочной информации")

    def run_quiet_unnumbered_stage(self) -> None:
        """Checkpoint only after the entire extra pass and its Excel are saved."""
        if self.cfg.get("resume_enabled", True) and self.cfg.get("skip_done_units", True) and "__UNNUMBERED__" in self.done_units:
            self.metrics["Этап без номеров API"] = "Пропущен по прогрессу"
            return
        self.metrics["Этап без номеров API"] = "В работе"
        self.process_quiet_unnumbered_house_objects()
        self.excel.save()
        self.mark_unit_done("__UNNUMBERED__")
        self.metrics["Этап без номеров API"] = "Завершён"

    def process_quiet_unnumbered_house_objects(self) -> None:
        """One house search, sequential verified cards, no DOM pagination."""
        full = self.is_full_info_mode()
        house = (full_house_address if full else house_address_from_prefix)(str(self.cfg.get("address_prefix") or ""))
        if not house:
            raise QuietApiError("API без номера: не задан адрес дома.")
        if not self.wait_control():
            raise StopRequested("Остановка до поиска без номеров")
        # Actual workbook rows are authoritative for this pass, including auxiliary
        # objects written by the numbered pass or before a checkpoint interruption.
        saved = set()
        for sheet_name in (("Полные сведения",) if full else ("Данные", "Здания и участки")):
            if sheet_name not in self.excel.wb.sheetnames:
                continue
            ws = self.excel.wb[sheet_name]
            col = get_col_by_header(ws, 1, ["кадастровый номер"])
            if col:
                for idx in range(2, ws.max_row + 1):
                    cad = str(ws.cell(idx, col).value or "").strip()
                    if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", cad):
                        saved.add(cad)
        self.log(f"Этап 2: тихий поиск объектов без номера по адресу {house}")
        rows = quiet_api_search_rows(self.quiet_request(QUIET_SEARCH_PATH, {"term": house, "objType": "all"}))
        self.metrics["Строк поиска без номеров API"] = len(rows)
        self.metrics["Карточек без номеров API записано"] = 0
        self.metrics["КН без номеров уже в Excel"] = 0
        strict_street = bool(self.cfg.get("strict_street_match", False))
        strict_house = bool(self.cfg.get("strict_house_match", True))
        compound_rows = []
        for row in rows:
            address = row["text"].removesuffix(" " + row["cad"])
            unit = extract_compound_unit(address)
            if unit and row["api_type"] == "FLAT" and compound_house_matches(
                    house, address, strict_street=strict_street):
                compound_rows.append({**row, "compound_unit": unit})
        if compound_rows:
            self.process_compound_candidates(compound_rows, house, house, quiet=True, save_each=True)
        compound_cads = {row["cad"] for row in compound_rows}
        seen = set()
        for row in rows:
            if row["cad"] in compound_cads:
                continue
            if not self.wait_control():
                raise StopRequested("Остановка при обработке объектов без номеров")
            cad = row["cad"]
            address = row["text"].removesuffix(" " + cad)
            checked_address = full_normalize_unit_address(address) if full else address
            if not quiet_unnumbered_address_matches(house, checked_address, strict_street=strict_street, strict_house=strict_house, land=row["api_type"] == "PARCEL"):
                reason = "Не объект этого дома без номера"
                self.excel.append_search_result(house, ".", cad, row["text"], "Отклонён", reason)
                self.excel.append_rejected(house, ".", cad, row["text"], "Отклонён в выдаче", reason)
                self.metrics["Отклонённых строк поиска"] = self.metrics.get("Отклонённых строк поиска", 0) + 1
                continue
            if cad in seen:
                continue
            seen.add(cad)
            if cad in saved:
                self.metrics["КН без номеров уже в Excel"] += 1
                continue
            if row["actual"] is False:
                self.excel.append_search_result(house, ".", cad, row["text"], "Пропущено", "Погашенный объект")
                self.metrics["Погашенных"] = self.metrics.get("Погашенных", 0) + 1
                continue
            if not full and row["api_type"] not in {"PARCEL", "OKS", "FLAT"}:
                self.excel.append_disputed(house, ".", cad, row["text"], "Требуется ручная проверка", "Неизвестный тип объекта без номера", cad)
                self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                raise QuietApiError("API без номера: неизвестный тип объекта в поиске.")
            self.excel.append_search_result(house, ".", cad, row["text"], "Принят к открытию", "Дом совпал, номера помещения нет")
            payload = self.quiet_request(QUIET_CARD_PATH, {"filterType": "cadastral", "cadNumbers": [cad]})
            info = quiet_api_card(payload, row, ".", house, strict_street=strict_street, strict_house=strict_house, house_only=True, full=full)
            if info is None or info.status != "Актуально":
                raise QuietApiError("API без номера: актуальная карточка не подтверждена.")
            if not self.wait_control():
                raise StopRequested("Остановка до записи объекта без номера")
            auxiliary = row["api_type"] in {"PARCEL", "OKS"}
            target = self.excel.full_wide_ws if full else self.excel.aux_ws if auxiliary else self.excel.ws
            before = target.max_row
            try:
                if full:
                    self.excel.append_full_object_info(info, search_address=house)
                    metric = "Полных карточек"
                elif auxiliary:
                    self.excel.append_building_land(info, source=f"Поиск по голому адресу: {house}")
                    metric = "Зданий/участков"
                else:
                    self.write_object_rows(info)
                    metric = "Найдено помещений/квартир"
            except Exception:
                # A partially written multi-right object must not be persisted by
                # the outer cleanup or mistaken for a complete card on resume.
                if target.max_row > before:
                    target.delete_rows(before + 1, target.max_row - before)
                self.processed_cadastrals.discard(cad)
                raise
            self.excel.save()
            saved.add(cad)
            self.processed_cadastrals.add(cad)
            if self.cfg.get("resume_enabled", True):
                self.save_progress_state()
            self.metrics[metric] = self.metrics.get(metric, 0) + 1
            self.metrics["Карточек без номеров API записано"] += 1
        self.log(f"Тихий поиск без номеров завершён: записано объектов {self.metrics['Карточек без номеров API записано']}.")

    def process_unnumbered_house_objects(self) -> None:
        """Дополнительный проход: поиск по голому адресу дома. Помещения без номера идут в основной лист, здания/участки — в отдельный лист."""
        assert self.page is not None
        assert self.excel is not None

        address_prefix = str(self.cfg.get("address_prefix") or "").strip()
        house_address = (full_house_address if self.is_full_info_mode() else house_address_from_prefix)(address_prefix)
        if not house_address:
            self.log("Поиск помещений без номеров пропущен: не задан адрес дома.")
            return

        self.log(f"Поиск помещений без номеров по голому адресу: {house_address}")
        max_pages = int(self.cfg.get("unnumbered_max_pages") or 10)
        rate_limit_retry_count = int(self.cfg.get("rate_limit_retry_count") or 12)
        rate_limit_hits = 0

        while True:
            try:
                self.open_service_page()
                self.fill_search_address(house_address)
                self.click_find()
                self.wait_results()
                break
            except RateLimitError as e:
                rate_limit_hits += 1
                if rate_limit_hits > rate_limit_retry_count:
                    self.excel.append_error(".", house_address, "Лимит", f"Лимит обращений при поиске помещений без номеров: {e}")
                    return
                pause = float(self.cfg.get("rate_limit_pause_seconds") or 300)
                self.log(f"  Лимит при голом адресе. Жду {int(pause)} сек. ({rate_limit_hits}/{rate_limit_retry_count}).")
                if not self.controlled_sleep(pause, reason="Ожидание лимита Росреестра"):
                    return
            except Exception as e:
                self.excel.append_error(".", house_address, "Ошибка", f"Не удалось выполнить поиск по голому адресу: {e}")
                return

        total_added = 0
        page_no = 1
        while page_no <= max_pages and not self.stop_event.is_set():
            if not self.wait_control():
                return
            try:
                candidates = self.collect_house_candidates(house_address)
                compound_rows = [candidate for candidate in candidates if candidate.get("compound_unit")]
                if compound_rows:
                    before = self.metrics.get("Составных помещений записано", 0)
                    self.process_compound_candidates(compound_rows, house_address, house_address, quiet=False)
                    total_added += self.metrics.get("Составных помещений записано", 0) - before
                    candidates = [candidate for candidate in candidates if not candidate.get("compound_unit")]
                self.log(f"  Голый адрес, страница {page_no}: кандидатов без 'кв' найдено {len(candidates)}")
                for cand in candidates:
                    if not self.wait_control():
                        return
                    cad = cand.get("cad") or ""
                    if cad and cad in getattr(self, "processed_cadastrals", set()):
                        continue
                    info = self.open_candidate_and_parse(cand, ".", house_address)
                    if not info:
                        self.excel.append_error(".", house_address, "Ошибка", "Не удалось открыть карточку помещения без номера", cad)
                        self.back_to_results()
                        continue
                    if "погаш" in normalize_text(info.status):
                        self.log(f"  Пропуск погашенного объекта без номера: {info.cadastral_number}")
                        self.excel.append_error(info.flat_no or ".", house_address, "Пропущено", "Погашенный объект", info.cadastral_number, info.address)
                        self.back_to_results()
                        continue
                    if self.is_full_info_mode():
                        rows_added = self.excel.append_full_object_info(info, search_address=house_address)
                        self.processed_cadastrals.add(info.cadastral_number)
                        self.metrics["Полных карточек"] = self.metrics.get("Полных карточек", 0) + int(rows_added > 0)
                        self.log(f"  Полный парсинг по голому адресу: записано строк в широкий лист {rows_added}; КН {info.cadastral_number}")
                    elif is_building_or_land(info.object_type):
                        self.metrics["Зданий/участков"] = self.metrics.get("Зданий/участков", 0) + 1
                        self.excel.append_building_land(info, source=f"Поиск по голому адресу: {house_address}")
                        self.log(f"  Здание/участок записан на отдельный лист: {info.object_type}; КН {info.cadastral_number}")
                    else:
                        self.write_object_rows(info)
                        self.metrics["Найдено помещений/квартир"] = self.metrics.get("Найдено помещений/квартир", 0) + 1
                        self.log(f"  Помещение без номера записано в основной лист: КН {info.cadastral_number}")
                    total_added += 1
                    if self.excel and self.cfg.get("save_after_each_flat", True):
                        self.excel.save()
                    self.back_to_results()
                    self.human_delay()

                if not self.click_next_results_page():
                    break
                page_no += 1
                self.page.wait_for_timeout(1500)
                if self.detect_rate_limit():
                    raise RateLimitError("Превышен лимит обращений Росреестра")
            except RateLimitError as e:
                rate_limit_hits += 1
                if rate_limit_hits > rate_limit_retry_count:
                    self.excel.append_error(".", house_address, "Лимит", f"Лимит обращений при перелистывании голого адреса: {e}")
                    return
                pause = float(self.cfg.get("rate_limit_pause_seconds") or 300)
                self.log(f"  Лимит при обработке голого адреса. Жду {int(pause)} сек. ({rate_limit_hits}/{rate_limit_retry_count}).")
                if not self.controlled_sleep(pause, reason="Ожидание лимита Росреестра"):
                    return
                self.open_service_page()
                self.fill_search_address(house_address)
                self.click_find()
                self.wait_results()
                page_no = 1
            except Exception as e:
                self.excel.append_error(".", house_address, "Ошибка", f"Ошибка при обработке помещений без номеров: {e}")
                return

        self.log(f"Поиск помещений без номеров завершён. Добавлено карточек: {total_added}")

    def collect_house_candidates(self, house_address: str) -> list[dict[str, Any]]:
        """Кандидаты по голому дому: тот же дом, без обычного маркера квартиры 'кв'. Здания/участки тоже собираем, но потом пишем отдельно."""
        assert self.page is not None
        rows = self.page.evaluate(
            r"""
            () => {
                const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                const found = [];
                const seen = new Set();
                for (const sel of selectors) {
                    for (const row of Array.from(document.querySelectorAll(sel))) {
                        const text = (row.innerText || '').trim();
                        if (!text || seen.has(text)) continue;
                        seen.add(text);
                        const rect = row.getBoundingClientRect();
                        if (rect.height <= 0 || rect.width <= 0) continue;
                        const cad = text.match(/\b\d{2}:\d{2}:\d{3,}:\d+\b/);
                        if (!cad) continue;
                        found.push({text, cad: cad[0]});
                    }
                }
                return found;
            }
            """
        )
        candidates: list[dict[str, Any]] = []
        seen: set[str] = set()
        processed = getattr(self, "processed_cadastrals", set())
        for row in rows:
            text = row.get("text") or ""
            cad = row.get("cad") or ""
            if not cad or cad in seen or cad in processed:
                continue
            # Этап "поиск помещений без номеров" работает наоборот:
            # игнорируем все строки с кв/пом/№ и также строки вида "д 7, 7".
            # Оставляем только голые объекты дома: здание, участок, помещение без номера.
            checked_text = full_normalize_unit_address(text) if self.is_full_info_mode() else text
            unit = extract_compound_unit(checked_text)
            if unit and compound_house_matches(house_address, checked_text, strict_street=bool(self.cfg.get("strict_street_match", False))):
                seen.add(cad)
                candidates.append({**row, "compound_unit": unit, "row_no": len(candidates)})
                continue
            if has_unit_marker(checked_text) or has_extra_trailing_unit_without_marker(checked_text, extract_house_no(house_address)):
                continue
            if not house_address_matches(house_address, checked_text, strict_street=bool(self.cfg.get("strict_street_match", False)), strict_house=bool(self.cfg.get("strict_house_match", True))):
                continue
            seen.add(cad)
            row["row_no"] = len(candidates)
            candidates.append(row)
        return candidates

    def click_next_results_page(self) -> bool:
        """Пытается перейти на следующую страницу результатов. Возвращает True, если клик выполнен."""
        assert self.page is not None
        try:
            clicked = self.page.evaluate(
                r"""
                () => {
                    function visible(el) {
                        const r = el.getBoundingClientRect();
                        const st = window.getComputedStyle(el);
                        return r.width > 0 && r.height > 0 && st.visibility !== 'hidden' && st.display !== 'none';
                    }
                    const bodyText = document.body.innerText || '';
                    let cur = null, total = null;
                    const m = bodyText.match(/Страница\s+(\d+)\s+из\s+(\d+)/i);
                    if (m) { cur = parseInt(m[1], 10); total = parseInt(m[2], 10); }
                    if (cur !== null && total !== null && cur >= total) return false;

                    const nodes = Array.from(document.querySelectorAll('button, a, li, [role=button]')).filter(visible);
                    const enabled = nodes.filter(el => !el.disabled && !el.classList.contains('disabled') && el.getAttribute('aria-disabled') !== 'true');

                    const nextByText = enabled.find(el => {
                        const t = ((el.innerText || el.textContent || el.getAttribute('aria-label') || el.getAttribute('title') || '')).trim().toLowerCase();
                        return t === '>' || t === '›' || t === '»' || t.includes('след') || t.includes('next');
                    });
                    if (nextByText) { nextByText.click(); return true; }

                    if (cur !== null) {
                        const nextNum = String(cur + 1);
                        const nextButton = enabled.find(el => ((el.innerText || el.textContent || '').trim() === nextNum));
                        if (nextButton) { nextButton.click(); return true; }
                    }
                    return false;
                }
                """
            )
            return bool(clicked)
        except Exception:
            return False

    def seed_snt_progress_from_excel(self) -> None:
        """Подхватывает уже записанные участки и КН из существующего итоговый файла СНТ."""
        if not self.excel or "Земельные участки" not in self.excel.wb.sheetnames:
            return
        try:
            ws = self.excel.wb["Земельные участки"]
            headers = {normalize_text(ws.cell(1, c).value): c for c in range(1, ws.max_column + 1) if ws.cell(1, c).value}
            plot_col = headers.get(normalize_text("Номер участка"))
            cad_col = headers.get(normalize_text("Кадастровый номер"))
            added_plots = 0
            added_cads = 0
            for r in range(2, ws.max_row + 1):
                if plot_col:
                    plot = normalize_plot_number(ws.cell(r, plot_col).value)
                    if plot and plot != "." and plot.upper() not in getattr(self, "done_units", set()):
                        self.done_units.add(plot.upper())
                        added_plots += 1
                if cad_col:
                    cad = str(ws.cell(r, cad_col).value or "").strip()
                    if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", cad) and cad not in getattr(self, "processed_cadastrals", set()):
                        self.processed_cadastrals.add(cad)
                        added_cads += 1
            if added_plots or added_cads:
                self.log(f"СНТ: из существующего Excel подхвачено участков: {added_plots}, кадастровых номеров: {added_cads}.")
                self.save_progress_state()
        except Exception as e:
            self.log(f"СНТ: не удалось подхватить прогресс из Excel: {e}")

    def process_snt_mode(self, start_flat: int, end_flat: int) -> None:
        assert self.excel is not None
        city = str(self.cfg.get("snt_city") or "").strip()
        name = str(self.cfg.get("snt_name") or "").strip()
        gsk = bool(self.cfg.get("_gsk_mode"))
        mode = "ГСК" if gsk else "СНТ"
        if not city or not name:
            self.log(f"Режим {mode}: заполните город и название " + ("гаражного кооператива." if gsk else "товарищества."))
            return

        search_numbered = bool(self.cfg.get("search_numbered_units", True))
        unit_queue = build_full_unit_queue(
            start_flat,
            end_flat,
            str(self.cfg.get("extra_unit_numbers") or ""),
            str(self.cfg.get("manual_unit_numbers") or ""),
            str(self.cfg.get("manual_unit_file_path") or ""),
            include_range=search_numbered,
        )
        self.metrics["Заданий всего"] = len(unit_queue)
        self.metrics["Участков в диапазоне"] = len(unit_queue)
        self.log(f"Режим {mode}: {city} / {name}. {'Номеров гаражей' if gsk else 'Участков'} в очереди: {len(unit_queue)}.")
        quarters = parse_cadastral_quarters(self.cfg.get("snt_cadastral_quarters") or "")
        if quarters:
            self.log("  Фильтр кадастровых кварталов: " + "; ".join(quarters))
        if not unit_queue:
            self.log("Очередь номеров гаражей пустая." if gsk else "Очередь участков пустая.")
            return

        if quiet_api_enabled(self.cfg):
            self.process_quiet_snt_queue(unit_queue, city, name)
            return
        self.seed_snt_progress_from_excel()

        for idx, plot in enumerate(unit_queue, start=1):
            if not self.wait_control():
                break
            plot_key = normalize_plot_number(plot) or str(plot).upper()
            if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_units", True)) and plot_key in getattr(self, "done_units", set()):
                self.metrics["Пропущено как уже обработанные"] = self.metrics.get("Пропущено как уже обработанные", 0) + 1
                self.log(f"[{idx}/{len(unit_queue)}] Пропуск участка {plot}: уже обработан по файлу прогресса.")
                continue
            self.log(f"[{idx}/{len(unit_queue)}] Ищу участок {plot}: {city} {name}")
            try:
                self.process_snt_plot(str(plot))
            except StopRequested:
                break
            except Exception:
                self.log(f"Ошибка по участку {plot}:\n{traceback.format_exc()}")
                if self.excel:
                    self.excel.append_snt_not_found(str(plot), f"{city} {name} {plot}", "Ошибка при обработке, подробности в логе")
            if self.stop_event.is_set():
                break
            if not self.stop_event.is_set():
                self.metrics["Обработано участков СНТ за запуск"] = self.metrics.get("Обработано участков СНТ за запуск", 0) + 1
                self.mark_unit_done(plot_key)
            if self.excel and self.cfg.get("save_after_each_flat", True):
                self.excel.save()
            self.human_delay()

    def seed_quiet_snt_cadastrals(self) -> None:
        # A partial plot may have been saved before its progress checkpoint.
        # Recover cadastral IDs only, never infer completed plots from rows.
        if not (self.cfg.get("resume_enabled", True) or self.cfg.get("snt_recheck_not_found")):
            return
        saved_cadastrals = set()
        for sheet in ("Земельные участки", "Здания"):
            if sheet not in self.excel.wb.sheetnames:
                continue
            ws = self.excel.wb[sheet]
            col = get_col_by_header(ws, 1, ["кадастровый номер"])
            if col:
                for r in range(2, ws.max_row + 1):
                    cad = str(ws.cell(r, col).value or "").strip()
                    if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", cad):
                        saved_cadastrals.add(cad)
        self.processed_cadastrals = saved_cadastrals

    def process_quiet_snt_queue(self, unit_queue: list[str], city: str, name: str) -> None:
        gsk = bool(self.cfg.get("_gsk_mode"))
        mode = "ГСК" if gsk else "СНТ"
        stats = self.quiet_stats()
        stats.queue_started = time.monotonic()
        self.metrics["Временных ошибок API"] = 0
        self.metrics["Остановок тихого режима"] = 0
        self.metrics["Участков с неполными карточками"] = 0
        interrupted = False
        try:
            self.seed_quiet_snt_cadastrals()
            for idx, plot in enumerate(unit_queue, start=1):
                if not self.wait_control():
                    interrupted = True
                    break
                key = (normalize_plot_number(plot) or str(plot)).upper()
                if self.cfg.get("resume_enabled", True) and self.cfg.get("skip_done_units", True) and key in self.done_units:
                    self.metrics["Пропущено как уже обработанные"] += 1
                    continue
                self.log(f"[{idx}/{len(unit_queue)}] Ищу {'объекты по номеру гаража' if gsk else 'участок'} {plot}: {city} {name} (API)")
                try:
                    complete = self.process_quiet_snt_plot(str(plot))
                    # Save available rows and diagnostics before checkpointing.
                    self.excel.save()
                    if complete:
                        self.mark_unit_done(key)
                        self.metrics["Обработано участков СНТ за запуск"] += 1
                    else:
                        # Keep the plot eligible for a later ordinary resume.
                        self.done_units.discard(key)
                        if self.cfg.get("resume_enabled", True):
                            self.save_progress_state()
                        self.metrics["Участков с неполными карточками"] += 1
                except StopRequested:
                    interrupted = True
                    break
                except Exception as exc:
                    interrupted = True
                    self.metrics["Остановок тихого режима"] += 1
                    self.metrics["Ошибок"] += 1
                    reason = str(exc) if isinstance(exc, QuietApiError) else ("Не удалось обработать или сохранить объекты по номеру гаража." if gsk else "Не удалось обработать или сохранить участок.")
                    self.log(f"Тихий {mode} остановлен: {reason} " + ("Текущий номер гаража" if gsk else "Текущий участок") + " не отмечен завершённым.")
                    self.excel.append_error(str(plot), f"{city} {name} {plot}", "Тихий режим остановлен", reason)
                    break
                if idx < len(unit_queue) and not self.stop_event.is_set():
                    lo = max(0.0, float(self.cfg.get("pause_min_seconds", 3) or 0))
                    hi = max(lo, float(self.cfg.get("pause_max_seconds", 7) or lo))
                    if not self.quiet_wait(random.uniform(lo, hi), "unit"):
                        interrupted = True
                        break
        finally:
            stats.queue_finished = time.monotonic()
            pending = self.metrics["Участков с неполными карточками"]
            stopped = interrupted or self.stop_event.is_set()
            self._quiet_task_interrupted = stopped or bool(pending)
            self.metrics["Статус очереди API"] = "Прервана" if stopped else "Не завершена: отсутствуют карточки" if pending else "Завершена"
            self.log(f"Очередь {mode} API: всего {len(unit_queue)}, обработано {self.metrics['Обработано участков СНТ за запуск']}, пропущено {self.metrics['Пропущено как уже обработанные']}, неполных {pending}.")

    def process_quiet_snt_plot(self, plot_no: str) -> bool:
        city = str(self.cfg.get("snt_city") or "").strip()
        name = str(self.cfg.get("snt_name") or "").strip()
        quarters = parse_cadastral_quarters(self.cfg.get("snt_cadastral_quarters") or "")
        gsk = bool(self.cfg.get("_gsk_mode"))
        mode = "ГСК" if gsk else "СНТ"
        builder = build_gsk_search_addresses if gsk else build_snt_search_addresses
        matcher = gsk_candidate_match_reason if gsk else snt_candidate_match_reason
        variants = builder(city, name, plot_no, try_variants=bool(self.cfg.get("snt_try_address_variants", False)))
        # Stage a whole plot before writing anything, including removing an old
        # not-found row. Incomplete/blocked responses never become not-found.
        staged = []
        seen = set()
        already_saved = False
        opened = False
        pending = False
        filtered = False
        for search in variants:
            rows = quiet_api_search_rows(self.quiet_request(QUIET_SEARCH_PATH, {"term": search, "objType": "all"}))
            for row in rows:
                cad = row["cad"]
                ok, reason = matcher(row["text"], cad, city=city, name=name, plot_no=plot_no, quarters=quarters)
                self.excel.append_search_result(search, plot_no, cad, row["text"], "Принят к открытию" if ok else "Отклонён", reason)
                if not ok:
                    self.excel.append_rejected(search, plot_no, cad, row["text"], f"Отклонён в {mode}", reason)
                    self.metrics["Отклонённых строк поиска"] = self.metrics.get("Отклонённых строк поиска", 0) + 1
                    continue
                if cad in seen:
                    continue
                seen.add(cad)
                if (self.cfg.get("snt_recheck_not_found") or (self.cfg.get("resume_enabled", True) and self.cfg.get("skip_done_cadastrals", True))) and cad in self.processed_cadastrals:
                    already_saved = True
                    continue
                if row["api_type"] not in {"PARCEL", "OKS"}:
                    if gsk:
                        if (row["actual"] and self.cfg.get("snt_include_actual", True)) or (not row["actual"] and self.cfg.get("snt_include_redeemed", True)):
                            pending = True
                            self.excel.append_disputed(search, plot_no, cad, row["text"], "Требуется перепроверка ГСК", "Помещение/иной тип: обработка карточек пока не подтверждена", cad)
                            self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                        else:
                            filtered = True
                        continue
                    self.excel.append_disputed(search, plot_no, cad, row["text"], f"Не записано в {mode}", "Вид объекта не земля или ОКС", cad)
                    self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                    continue
                redeemed = row["actual"] is False
                if (redeemed and not self.cfg.get("snt_include_redeemed", True)
                        or not redeemed and not self.cfg.get("snt_include_actual", True)):
                    filtered = True
                    continue
                if row["api_type"] == "OKS" and not self.cfg.get("snt_write_buildings", True):
                    filtered = True
                    self.excel.append_disputed(search, plot_no, cad, row["text"], f"Не записано в {mode}", "Запись зданий выключена", cad)
                    self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                    continue
                payload = self.quiet_request(QUIET_CARD_PATH, {"filterType": "cadastral", "cadNumbers": [cad]})
                # Only the exact empty schema for a confirmed inactive search entry
                # is recoverable. Keep its identity in the journal and leave the
                # plot pending; an active or malformed card still stops the queue.
                if (redeemed and isinstance(payload, dict) and type(payload.get("count")) is int
                        and payload["count"] == 0 and payload.get("elements") == []):
                    pending = True
                    self.excel.append_disputed(search, plot_no, cad, row["text"], "Требуется перепроверка", "Погашенный объект в поиске, карточка API отсутствует", cad)
                    self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                    self.log(f"  {mode} API: погашенный КН {cad} без карточки; {'номер гаража' if gsk else 'участок'} будет перепроверен при продолжении.")
                    continue
                info = quiet_snt_card(payload, row, plot_no, city=city, name=name, quarters=quarters, gsk=True) if gsk else quiet_snt_card(payload, row, plot_no, city=city, name=name, quarters=quarters)
                opened = True
                building = not is_land_object(info.object_type)
                staged.append((info, search, building))
            if staged or already_saved:
                break  # same first-successful-variant semantics as the visual mode
        if not self.wait_control():
            raise StopRequested("Остановка до сохранения объектов ГСК" if gsk else "Остановка до сохранения участка СНТ")
        if staged or already_saved or pending:
            self.excel.remove_snt_not_found_rows(plot_no)
        for info, search, building in staged:
            if building:
                self.excel.append_snt_building(info, plot_no, search_address=search, comment="Гараж/ОКС, найденный по номеру. Связь с землёй требует проверки." if gsk else "Объект, найденный по номеру участка. Связь с землёй требует проверки.")
                metric = "Найдено зданий СНТ"
            else:
                self.excel.append_snt_land(info, plot_no, search_address=search, comment="Погашенный участок" if info.status == "Погашено" else "Актуальный участок")
                metric = "Погашенных" if info.status == "Погашено" else "Найдено земельных участков СНТ"
            self.processed_cadastrals.add(info.cadastral_number)
            self.metrics[metric] = self.metrics.get(metric, 0) + 1
        if not staged and not already_saved and not pending:
            self.metrics["Не найдено"] = self.metrics.get("Не найдено", 0) + 1
            if self.cfg.get("snt_write_not_found", True):
                reason = "Найдены объекты, но запись отключена настройками" if filtered or opened else ("Не найдено подходящих объектов по номеру гаража" if gsk else "Не найдено подходящих земельных участков")
                self.excel.remove_snt_not_found_rows(plot_no)
                self.excel.append_snt_not_found(plot_no, variants[0] if variants else plot_no, reason)
        self.log(f"  {mode} API: {'номер гаража' if gsk else 'участок'} {plot_no}, записано объектов: {len(staged)}.")
        return not pending

    def collect_snt_candidates(self, search_address: str, plot_no: str) -> list[dict[str, Any]]:
        assert self.page is not None
        assert self.excel is not None
        rows = self.page.evaluate(
            r"""
            () => {
                const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                const found = [];
                const seen = new Set();
                for (const sel of selectors) {
                    for (const row of Array.from(document.querySelectorAll(sel))) {
                        const text = (row.innerText || '').trim();
                        if (!text || seen.has(text)) continue;
                        seen.add(text);
                        const rect = row.getBoundingClientRect();
                        if (rect.height <= 0 || rect.width <= 0) continue;
                        const cad = text.match(/\b\d{2}:\d{2}:\d{3,}:\d+\b/);
                        if (!cad) continue;
                        found.push({text, cad: cad[0]});
                    }
                }
                return found;
            }
            """
        )
        city = str(self.cfg.get("snt_city") or "").strip()
        name = str(self.cfg.get("snt_name") or "").strip()
        quarters = parse_cadastral_quarters(self.cfg.get("snt_cadastral_quarters") or "")
        candidates: list[dict[str, Any]] = []
        self.log(f"  Строк в выдаче с кадастровыми номерами: {len(rows)}")
        for row in rows:
            text = row.get("text") or ""
            cad = row.get("cad") or ""
            ok, reason = snt_candidate_match_reason(text, cad, city=city, name=name, plot_no=plot_no, quarters=quarters)
            if ok:
                row["row_no"] = len(candidates)
                candidates.append(row)
                self.excel.append_search_result(search_address, str(plot_no), cad, text, "Принят к открытию", reason)
                self.log(f"    [кандидат СНТ] {cad} | {text[:180]}")
            else:
                self.excel.append_search_result(search_address, str(plot_no), cad, text, "Отклонён", reason)
                self.excel.append_rejected(search_address, str(plot_no), cad, text, "Отклонён в СНТ", reason)
                self.metrics["Отклонённых строк поиска"] = self.metrics.get("Отклонённых строк поиска", 0) + 1
        self.log(f"  Найдено подходящих строк СНТ в выдаче: {len(candidates)}")
        return candidates

    def process_snt_plot(self, plot_no: str) -> None:
        assert self.page is not None
        assert self.excel is not None

        city = str(self.cfg.get("snt_city") or "").strip()
        name = str(self.cfg.get("snt_name") or "").strip()
        if bool(self.cfg.get("snt_recheck_not_found", False)) and self.excel:
            removed = self.excel.remove_snt_not_found_rows(plot_no)
            if removed:
                self.log(f"  СНТ: удалены старые строки «не найдено» по участку {plot_no}: {removed}")
        search_addresses = build_snt_search_addresses(city, name, plot_no, try_variants=bool(self.cfg.get("snt_try_address_variants", False)))
        if not bool(self.cfg.get("snt_try_address_variants", False)):
            self.log("  СНТ: перебор вариантов адреса выключен, используется один основной запрос.")
        retry_count = int(self.cfg.get("retry_count") or 3)
        rate_limit_retry_count = int(self.cfg.get("rate_limit_retry_count") or 12)
        rate_limit_hits = 0
        opened_any = False
        written = 0
        saw_redeemed = False

        for search_address in search_addresses:
            if not self.wait_control():
                return
            for attempt in range(1, retry_count + 1):
                try:
                    self.open_service_page()
                    if self.stop_event.is_set():
                        raise StopRequested("Остановка перед вводом поискового запроса")
                    self.fill_search_address(search_address)
                    self.click_find()
                    self.wait_results()
                    candidates = self.collect_snt_candidates(search_address, plot_no)
                    if not candidates:
                        break

                    for candidate in candidates:
                        if not self.wait_control():
                            return
                        cand_cad = candidate.get("cad") or ""
                        if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_cadastrals", True)) and cand_cad and cand_cad in getattr(self, "processed_cadastrals", set()):
                            self.log(f"  Пропуск КН {cand_cad}: уже был обработан ранее.")
                            continue

                        info = self.open_candidate_and_parse(candidate, str(plot_no), search_address)
                        opened_any = True
                        if not info:
                            self.back_to_results()
                            continue

                        status_n = normalize_text(info.status)
                        if "погаш" in status_n:
                            saw_redeemed = True
                            if not bool(self.cfg.get("snt_include_redeemed", True)):
                                self.log(f"  Погашенный участок пропущен по настройке: {info.cadastral_number}")
                                self.back_to_results()
                                continue
                            comment = "Погашенный участок"
                        elif "актуаль" in status_n or not info.status:
                            if not bool(self.cfg.get("snt_include_actual", True)):
                                self.log(f"  Актуальный участок пропущен по настройке: {info.cadastral_number}")
                                self.back_to_results()
                                continue
                            comment = "Актуальный участок"
                        else:
                            comment = f"Статус: {info.status}"

                        if not is_land_object(info.object_type):
                            if bool(self.cfg.get("snt_write_buildings", True)):
                                building_comment = "Здание/дом, найденный по номеру участка. Точная связь с земельным участком проверяется по кадастровой карте."
                                rows_added = self.excel.append_snt_building(info, str(plot_no), search_address=search_address, comment=building_comment)
                                written += rows_added
                                self.metrics["Найдено зданий СНТ"] = self.metrics.get("Найдено зданий СНТ", 0) + 1
                                if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", info.cadastral_number or ""):
                                    self.processed_cadastrals.add(info.cadastral_number)
                                self.log(f"  СНТ: записано здание строк {rows_added}; участок/дом {plot_no}; КН {info.cadastral_number}; статус {info.status}")
                                self.back_to_results()
                                self.human_delay()
                                continue
                            self.excel.append_disputed(search_address, str(plot_no), info.cadastral_number or "", info.address or "", "Не записано в СНТ", f"Вид объекта не земельный участок: {info.object_type}", info.cadastral_number or "")
                            self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                            self.log(f"  Не земельный участок, отправлено в спорные: {info.object_type}; {info.cadastral_number}")
                            self.back_to_results()
                            continue

                        rows_added = self.excel.append_snt_land(info, str(plot_no), search_address=search_address, comment=comment)
                        written += rows_added
                        if "погаш" in status_n:
                            self.metrics["Погашенных"] = self.metrics.get("Погашенных", 0) + 1
                        else:
                            self.metrics["Найдено земельных участков СНТ"] = self.metrics.get("Найдено земельных участков СНТ", 0) + 1
                        if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", info.cadastral_number or ""):
                            self.processed_cadastrals.add(info.cadastral_number)
                        self.log(f"  СНТ: записано строк {rows_added}; участок {plot_no}; КН {info.cadastral_number}; статус {info.status}")
                        self.back_to_results()
                        self.human_delay()

                    if written:
                        return
                    break
                except StopRequested:
                    raise
                except RateLimitError as e:
                    rate_limit_hits += 1
                    if rate_limit_hits > rate_limit_retry_count:
                        self.metrics["Лимитов Росреестра"] = self.metrics.get("Лимитов Росреестра", 0) + 1
                        self.excel.append_snt_not_found(str(plot_no), search_address, f"Лимит обращений после {rate_limit_retry_count} ожиданий: {e}")
                        return
                    pause = float(self.cfg.get("rate_limit_pause_seconds") or 300)
                    self.log(f"  Лимит при поиске участка. Жду {int(pause)} сек. ({rate_limit_hits}/{rate_limit_retry_count}).")
                    if not self.controlled_sleep(pause, reason="Ожидание лимита Росреестра"):
                        return
                except Exception as e:
                    self.log(f"  СНТ участок {plot_no}, попытка {attempt}/{retry_count} не удалась: {e}")
                    if attempt < retry_count:
                        self.controlled_sleep(float(self.cfg.get("retry_delay_seconds") or 10))
                    else:
                        break

        if self.stop_event.is_set():
            raise StopRequested("Остановка во время обработки участка")

        if not written:
            self.metrics["Не найдено"] = self.metrics.get("Не найдено", 0) + 1
            if bool(self.cfg.get("snt_write_not_found", True)) and (normalize_plot_number(plot_no).upper() not in getattr(self, "done_units", set())):
                reason = "Не найдено подходящих земельных участков"
                if saw_redeemed and not bool(self.cfg.get("snt_include_redeemed", True)):
                    reason = "Найдены только погашенные, но они выключены настройкой"
                elif opened_any:
                    reason = "Карточки открывались, но подходящий земельный участок не записан"
                self.excel.append_snt_not_found(str(plot_no), search_addresses[0] if search_addresses else str(plot_no), reason)
            self.log(f"  СНТ: участок {plot_no} не найден/не записан.")


    def process_cadastral_queue_mode(self) -> None:
        assert self.page is not None
        assert self.excel is not None
        queue_path = str(self.cfg.get("cadastral_queue_file_path") or "").strip()
        items = read_cadastral_queue_from_file(queue_path)
        self.metrics["Заданий всего"] = len(items)
        self.log(f"Режим списка кадастровых номеров: найдено {len(items)} уникальных КН в файле.")
        if not items:
            self.log("Очередь КН пустая. Проверьте Excel: нужна колонка с кадастровыми номерами.")
            return
        self.log(cadastral_queue_preview_text(queue_path, max_items=12))

        for idx, item in enumerate(items, start=1):
            if not self.wait_control():
                break
            cad = item.cadastral_number
            if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_cadastrals", True)) and cad in getattr(self, "processed_cadastrals", set()):
                self.metrics["Пропущено как уже обработанные"] = self.metrics.get("Пропущено как уже обработанные", 0) + 1
                self.log(f"[{idx}/{len(items)}] Пропуск КН {cad}: уже обработан по файлу прогресса.")
                continue
            self.log(f"[{idx}/{len(items)}] Ищу по КН {cad}; помещение: {item.unit_no or '.'}")
            try:
                self.process_cadastral_queue_item(item)
            except Exception:
                self.metrics["Ошибок"] = self.metrics.get("Ошибок", 0) + 1
                self.log(f"Ошибка по КН {cad}:\n{traceback.format_exc()}")
                self.excel.append_error(item.unit_no or ".", cad, "Ошибка", "Исключение при обработке КН. Подробности в логе.", cad, "")
            if not self.stop_event.is_set():
                self.processed_cadastrals.add(cad)
                self.save_progress_state()
            if self.excel and self.cfg.get("save_after_each_flat", True):
                self.excel.save()
            self.human_delay()

    def wait_cadastral_queue_search_settled(self, target_cad: str, timeout_seconds: float = 35.0) -> None:
        # Дополнительная страховка именно для режима списка КН.
        # Для точного КН ждём появления нужного кадастрового номера или стабильного отсутствия результатов.
        assert self.page is not None
        deadline = time.time() + float(timeout_seconds)
        zero_seen_at: float | None = None

        loading_markers = [
            "идет загрузка списка объектов",
            "идёт загрузка списка объектов",
            "подождите идет загрузка",
            "подождите идёт загрузка",
            "загрузка списка объектов недвижимости",
        ]
        zero_markers = [
            "найдено результатов: 0",
            "найдено результатов 0",
            "по заданным критериям поиска объекты не найдены",
            "объекты не найдены",
        ]

        while time.time() < deadline:
            if self.detect_rate_limit():
                raise RateLimitError("Превышен лимит обращений Росреестра")
            try:
                body_text = self.page.inner_text("body", timeout=3000)
            except Exception:
                body_text = ""
            body_norm = normalize_text(body_text)

            if target_cad and target_cad in body_text:
                return
            if "сведения об объекте" in body_norm or "общая информация" in body_norm or "статус объекта" in body_norm:
                return

            loading = any(marker in body_norm for marker in loading_markers)
            if loading:
                zero_seen_at = None
                self.page.wait_for_timeout(500)
                continue

            if any(marker in body_norm for marker in zero_markers):
                if zero_seen_at is None:
                    zero_seen_at = time.time()
                # Для режима точного КН ждём дольше, чем в общем wait_results.
                if time.time() - zero_seen_at >= 12:
                    return
                self.page.wait_for_timeout(500)
                continue

            zero_seen_at = None
            self.page.wait_for_timeout(500)

    def collect_cadastral_queue_candidates(self, item: CadastralQueueItem) -> list[dict[str, Any]]:
        assert self.page is not None
        target = item.cadastral_number
        self.wait_cadastral_queue_search_settled(target)
        rows = self.page.evaluate(
            r"""
            () => {
                const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                const found = [];
                const seen = new Set();
                for (const sel of selectors) {
                    for (const row of Array.from(document.querySelectorAll(sel))) {
                        const text = (row.innerText || '').trim();
                        if (!text || seen.has(text)) continue;
                        seen.add(text);
                        const rect = row.getBoundingClientRect();
                        if (rect.height <= 0 || rect.width <= 0) continue;
                        const cad = text.match(/\b\d{2}:\d{2}:\d{3,}:\d+\b/);
                        if (!cad) continue;
                        found.push({text, cad: cad[0]});
                    }
                }
                return found;
            }
            """
        )
        candidates: list[dict[str, Any]] = []
        self.log(f"  Строк в выдаче с кадастровыми номерами: {len(rows)}")
        for row in rows:
            text = row.get("text") or ""
            cad = clean_cadastral_number(row.get("cad") or text)
            if cad == target:
                row["cad"] = cad
                row["priority"] = 0
                row["row_no"] = len(candidates)
                candidates.append(row)
                self.excel.append_search_result(target, item.unit_no or ".", cad, text, "Принят к открытию", "кадастровый номер совпал точно")
                self.log(f"    [кандидат КН] {cad} | {text[:180]}")
            else:
                self.excel.append_search_result(target, item.unit_no or ".", cad, text, "Отклонён", "кадастровый номер не совпал с очередью")
        return candidates

    def cad_queue_replacement_search_queries(self, redeemed_info: ObjectInfo, item: CadastralQueueItem) -> list[str]:
        # Строит несколько поисковых запросов для поиска актуальной замены погашенного КН.
        queries: list[str] = []
        seen: set[str] = set()

        def add(value: Any) -> None:
            q = re.sub(r"\s+", " ", str(value or "").strip(" ,;"))
            if not q:
                return
            key = normalize_text(q)
            if key and key not in seen:
                seen.add(key)
                queries.append(q)

        unit_no = clean_unit_number(item.unit_no or redeemed_info.flat_no or "")
        raw_address = str(redeemed_info.address or "").strip()
        add(raw_address)

        cfg_prefix = str(self.cfg.get("address_prefix") or "").strip()
        if unit_no and cfg_prefix:
            add(f"{cfg_prefix} {unit_no}")
            if not re.search(r"(?i)\b(кв|квартира|пом|помещение)\b", cfg_prefix):
                add(f"{cfg_prefix} кв {unit_no}")
                add(f"{cfg_prefix} квартира {unit_no}")

        if raw_address and unit_no:
            base = re.sub(r"(?i)(,?\s*(кв\.?|квартира|пом\.?|помещение)\s*№?\s*" + re.escape(unit_no) + r"\s*)$", "", raw_address).strip(" ,;")
            if base and base != raw_address:
                add(f"{base}, кв. {unit_no}")
                add(f"{base}, квартира {unit_no}")

        return queries

    def collect_visible_cadastral_rows_for_replacement(self) -> list[dict[str, Any]]:
        assert self.page is not None
        rows = self.page.evaluate(
            r"""
            () => {
                const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                const found = [];
                const seen = new Set();
                for (const sel of selectors) {
                    for (const row of Array.from(document.querySelectorAll(sel))) {
                        const text = (row.innerText || '').trim();
                        if (!text || seen.has(text)) continue;
                        seen.add(text);
                        const rect = row.getBoundingClientRect();
                        if (rect.height <= 0 || rect.width <= 0) continue;
                        const cad = text.match(/\b\d{2}:\d{2}:\d{3,}:\d+\b/);
                        if (!cad) continue;
                        found.push({text, cad: cad[0]});
                    }
                }
                return found;
            }
            """
        )
        return rows if isinstance(rows, list) else []

    def cad_queue_row_matches_unit_soft(self, row_text: str, unit_no: str, reference_address: str = "") -> tuple[bool, str, int]:
        # Мягко проверяет, похожа ли строка выдачи на нужную квартиру.
        # Возвращает: ok, reason, priority. Чем меньше priority, тем раньше кандидат открывается.
        unit = clean_unit_number(unit_no)
        text = str(row_text or "")
        priority = 0

        if unit:
            found_flat = clean_unit_number(extract_flat_no(text) or "")
            if found_flat:
                if found_flat != unit:
                    return False, f"номер помещения не совпал: найден {found_flat}, нужен {unit}", 999
            else:
                priority += 30

        expected_house_source = house_address_from_prefix(str(self.cfg.get("address_prefix") or "")) or reference_address
        expected_house = extract_house_no(expected_house_source)
        row_house = extract_house_no(text)

        if expected_house and row_house and expected_house != row_house:
            return False, f"номер дома не совпал: найден {row_house}, нужен {expected_house}", 999
        if expected_house and not row_house:
            priority += 10

        if expected_house_source:
            try:
                if not street_matches(expected_house_source, text, strict=False):
                    priority += 20
            except Exception:
                priority += 20
            try:
                if not settlement_matches(expected_house_source, text):
                    priority += 20
            except Exception:
                priority += 20

        return True, "похожий адрес/номер помещения", priority

    def collect_redeemed_replacement_candidates(self, search_query: str, unit_no: str, old_cad: str, reference_address: str = "") -> list[dict[str, Any]]:
        assert self.page is not None
        rows = self.collect_visible_cadastral_rows_for_replacement()
        candidates: list[dict[str, Any]] = []
        seen: set[str] = set()
        self.log(f"  Замена погашенного КН: строк в выдаче по адресу: {len(rows)}")

        for row in rows:
            text = row.get("text") or ""
            cad = clean_cadastral_number(row.get("cad") or text)
            if not cad:
                continue
            if cad == old_cad:
                if self.excel:
                    self.excel.append_search_result(search_query, unit_no or ".", cad, text, "Отклонён", "это исходный погашенный КН")
                continue
            if cad in seen:
                continue

            ok, reason, priority = self.cad_queue_row_matches_unit_soft(text, unit_no, reference_address)
            if not ok:
                if self.excel:
                    self.excel.append_search_result(search_query, unit_no or ".", cad, text, "Отклонён", reason)
                continue

            seen.add(cad)
            row["cad"] = cad
            row["priority"] = priority
            row["row_no"] = len(candidates)
            candidates.append(row)
            if self.excel:
                self.excel.append_search_result(search_query, unit_no or ".", cad, text, "Кандидат замены", reason)
            self.log(f"    [кандидат замены] {cad} p={priority} | {text[:180]}")

        candidates.sort(key=lambda r: (int(r.get("priority", 99)), len(str(r.get("text") or ""))))
        return candidates

    def cad_queue_address_soft_match(self, actual_address: str, unit_no: str = "") -> tuple[bool, str]:
        # Мягкая проверка адреса для режима поиска по точному КН.
        actual = str(actual_address or "")
        expected = house_address_from_prefix(str(self.cfg.get("address_prefix") or "")) or str(self.cfg.get("address_prefix") or "")
        unit = clean_unit_number(unit_no)

        if not expected or not actual:
            return True, "нет адреса для строгой проверки"

        if unit:
            actual_flat = clean_unit_number(extract_flat_no(actual) or "")
            if actual_flat and actual_flat != unit:
                return False, f"номер помещения в карточке {actual_flat}, ожидался {unit}"

        expected_house = extract_house_no(expected)
        actual_house = extract_house_no(actual)
        if expected_house and actual_house and expected_house != actual_house:
            return False, f"номер дома в карточке {actual_house}, ожидался {expected_house}"

        try:
            if not street_matches(expected, actual, strict=False):
                return False, "улица в карточке не похожа на адрес дома"
        except Exception:
            pass

        expected_n = normalize_text(expected)
        actual_n = normalize_text(actual)
        if "ставропол" in expected_n and "ставропол" not in actual_n:
            return False, "населённый пункт в карточке не похож на адрес дома"

        return True, "адрес похож"

    def find_actual_replacement_for_redeemed_cad_queue(self, redeemed_info: ObjectInfo, item: CadastralQueueItem, original_search_query: str) -> ObjectInfo | None:
        # Когда исходный КН из старого реестра погашен, ищем актуальный объект
        # по адресу из погашенной карточки и по адресу дома + номеру помещения.
        assert self.page is not None
        unit_no = item.unit_no or redeemed_info.flat_no or "."
        old_cad = clean_cadastral_number(item.cadastral_number or "")
        reference_address = str(redeemed_info.address or "").strip()

        if not reference_address and not str(self.cfg.get("address_prefix") or "").strip():
            self.log(f"  Погашенный КН {old_cad}: нет адреса для поиска актуальной замены.")
            return None

        queries = self.cad_queue_replacement_search_queries(redeemed_info, item)
        if not queries:
            self.log(f"  Погашенный КН {old_cad}: не удалось построить запросы для поиска актуальной замены.")
            return None

        opened_cads: set[str] = set()

        for query_idx, query in enumerate(queries, start=1):
            if not self.wait_control():
                return None

            self.log(f"  Погашенный КН {old_cad}: поиск актуальной замены {query_idx}/{len(queries)}: {query}")

            try:
                self.open_service_page()
                self.fill_search_address(query)
                self.click_find()
                self.wait_results()
                if self.detect_captcha():
                    if not self.wait_manual_continue("Появилась капча. Введите её вручную в браузере."):
                        return None
                    self.click_find()
                    self.wait_results()

                candidates = self.collect_redeemed_replacement_candidates(query, unit_no, old_cad, reference_address)
                if not candidates:
                    self.log(f"  Погашенный КН {old_cad}: по запросу не найдено кандидатов актуальной замены.")
                    continue

                for candidate in candidates:
                    cand_cad = clean_cadastral_number(candidate.get("cad") or "")
                    if not cand_cad or cand_cad in opened_cads:
                        continue
                    opened_cads.add(cand_cad)

                    info = self.open_candidate_and_parse(candidate, unit_no or ".", query)
                    if not info:
                        continue

                    info.flat_no = unit_no or info.flat_no or "."
                    info_cad = clean_cadastral_number(info.cadastral_number or cand_cad)

                    if info_cad == old_cad:
                        try:
                            self.back_to_results()
                        except Exception:
                            pass
                        continue

                    if "погаш" in normalize_text(info.status):
                        self.log(f"  Погашенный КН {old_cad}: кандидат {info.cadastral_number or cand_cad} тоже погашен, пропускаю.")
                        try:
                            self.back_to_results()
                        except Exception:
                            pass
                        continue

                    if is_building_or_land(info.object_type):
                        self.log(f"  Погашенный КН {old_cad}: кандидат {info.cadastral_number or cand_cad} не помещение ({info.object_type}), пропускаю.")
                        try:
                            self.back_to_results()
                        except Exception:
                            pass
                        continue

                    addr_ok, addr_reason = self.cad_queue_address_soft_match(info.address or "", unit_no)
                    if not addr_ok:
                        self.log(f"  Погашенный КН {old_cad}: кандидат {info.cadastral_number or cand_cad} отклонён после открытия: {addr_reason}.")
                        try:
                            self.back_to_results()
                        except Exception:
                            pass
                        continue

                    if not info.cadastral_number or info.cadastral_number == ".":
                        info.cadastral_number = cand_cad or "."

                    self.log(f"  Погашенный КН {old_cad}: найдена актуальная замена {info.cadastral_number} для помещения {unit_no}.")
                    return info

            except RateLimitError:
                raise
            except StopRequested:
                raise
            except Exception as e:
                self.log(f"  Погашенный КН {old_cad}: запрос замены не удался: {e}")

        self.log(f"  Погашенный КН {old_cad}: актуальная замена не найдена после {len(queries)} запросов.")
        return None

    def _write_cadastral_queue_info(
        self,
        info: ObjectInfo,
        item: CadastralQueueItem,
        search_query: str,
        result_row_text: str = "",
    ) -> bool:
        assert self.excel is not None
        queued_unit = clean_unit_number(item.unit_no)
        card_unit = clean_unit_number(extract_flat_no(info.address or "")) or clean_unit_number(info.flat_no)
        row_unit, row_address = cad_queue_unit_from_result_row(
            result_row_text, item.cadastral_number
        )
        if not str(info.address or "").strip(" .") and row_address:
            info.address = row_address

        if not queued_unit and card_unit and row_unit and card_unit != row_unit:
            info.flat_no = "."
            self.log(
                f"  КН {item.cadastral_number}: номера помещения противоречат друг другу: "
                f"карточка {card_unit}, выдача {row_unit}. Требуется ручная проверка."
            )
            self.excel.append_disputed(
                search_query, ".", item.cadastral_number, info.address or row_address or ".",
                "Разные номера помещения",
                f"В карточке {card_unit}, в выдаче {row_unit}; автоматически выбирать номер нельзя.",
                item.cadastral_number,
            )
        else:
            info.flat_no = queued_unit or card_unit or row_unit or "."
            if not queued_unit and not card_unit and row_unit:
                self.log(
                    f"  Номер помещения {row_unit} восстановлен из адреса выдачи "
                    f"для точного КН {item.cadastral_number}."
                )
            if not clean_unit_number(info.flat_no):
                self.log(
                    f"  КН {item.cadastral_number}: номер помещения не определён; "
                    "строка будет записана с точкой и отметкой для ручной проверки."
                )
                self.excel.append_disputed(
                    search_query, ".", item.cadastral_number,
                    info.address or row_address or ".",
                    "Номер помещения не определён",
                    "Исходный список содержит только КН; в адресе карточки и "
                    "строке выдачи номер помещения не обнаружен.",
                    item.cadastral_number,
                )

        if not info.cadastral_number or info.cadastral_number == ".":
            info.cadastral_number = item.cadastral_number

        opened_cad = clean_cadastral_number(info.cadastral_number or "")
        original_cad = clean_cadastral_number(item.cadastral_number or "")
        search_cad = clean_cadastral_number(search_query or "")
        allowed_cads = {c for c in [original_cad, search_cad] if c}
        if opened_cad and allowed_cads and opened_cad not in allowed_cads:
            self.excel.append_error(item.unit_no or ".", search_query, "Ошибка", f"Открылась карточка другого КН: {info.cadastral_number}", item.cadastral_number, info.address)
            return False

        if "погаш" in normalize_text(info.status):
            self.metrics["Погашенных"] = self.metrics.get("Погашенных", 0) + 1

            replacement = self.find_actual_replacement_for_redeemed_cad_queue(info, item, search_query)
            if replacement is not None:
                new_cad = clean_cadastral_number(replacement.cadastral_number or "") or replacement.cadastral_number or "."
                self.metrics["Актуальных замен погашенным КН"] = self.metrics.get("Актуальных замен погашенным КН", 0) + 1
                try:
                    self.excel.append_disputed(
                        search_query,
                        item.unit_no or ".",
                        item.cadastral_number,
                        replacement.address or info.address or ".",
                        "Погашенный КН заменён актуальным",
                        f"Исходный КН {item.cadastral_number} погашен; по адресу погашенной карточки найден актуальный КН {new_cad}.",
                        str(new_cad),
                    )
                except Exception:
                    pass
                return self._write_cadastral_queue_info(replacement, item, str(new_cad))

            self.metrics["Погашенных записано в реестр"] = self.metrics.get("Погашенных записано в реестр", 0) + 1
            try:
                self.excel.append_disputed(
                    search_query,
                    item.unit_no or ".",
                    item.cadastral_number,
                    info.address or ".",
                    "Погашенный объект записан",
                    "Исходный КН погашен, актуальная замена по адресу не найдена. Объект записан в реестр, чтобы помещение не исчезло из списка; проверьте вручную.",
                    item.cadastral_number,
                )
                self.excel.append_error(
                    item.unit_no or ".",
                    search_query,
                    "Погашенный записан",
                    "Объект найден по КН, но статус погашенный; актуальная замена по адресу не найдена, поэтому погашенный объект записан в основной реестр для сохранения помещения в списке.",
                    item.cadastral_number,
                    info.address,
                )
            except Exception:
                pass

            self.excel.set_cadastral_queue_search_unit(
                item.cadastral_number, item.cadastral_number, info.flat_no
            )
            self.write_object_rows(info)
            self.metrics["Найдено помещений/квартир"] = self.metrics.get("Найдено помещений/квартир", 0) + 1
            return True

        # В режиме точного КН адрес может относиться к другому населенному пункту.
        # Адресные несовпадения сами по себе не считаются спорным результатом.

        if is_building_or_land(info.object_type):
            self.metrics["Зданий/участков"] = self.metrics.get("Зданий/участков", 0) + 1
            self.excel.append_building_land(info, source=f"Найдено при поиске по списку КН: помещение {item.unit_no or '.'}, КН {item.cadastral_number}")
            self.excel.append_error(item.unit_no or ".", search_query, "Не помещение", "По КН найден объект типа здание/земельный участок; перенесён на служебный лист", item.cadastral_number, info.address)
            return False

        self.excel.set_cadastral_queue_search_unit(
            item.cadastral_number, item.cadastral_number, info.flat_no
        )
        self.write_object_rows(info)
        self.metrics["Найдено помещений/квартир"] = self.metrics.get("Найдено помещений/квартир", 0) + 1
        return True

    def process_cadastral_queue_item(self, item: CadastralQueueItem) -> None:
        assert self.page is not None
        assert self.excel is not None
        retry_count = int(self.cfg.get("retry_count") or 3)
        rate_limit_retry_count = int(self.cfg.get("rate_limit_retry_count") or 12)
        rate_limit_hits = 0
        attempt = 1
        search_query = item.cadastral_number

        while attempt <= retry_count:
            if not self.wait_control():
                return
            try:
                self.open_service_page()
                self.fill_search_address(search_query)
                self.click_find()
                self.wait_results()
                if self.detect_captcha():
                    if not self.wait_manual_continue("Появилась капча. Введите её вручную в браузере."):
                        return
                    self.click_find()
                    self.wait_results()

                try:
                    body_text = self.page.inner_text("body", timeout=10000)
                except Exception:
                    body_text = ""
                body_norm = normalize_text(body_text)
                if search_query in body_text and ("сведения об объекте" in body_norm or "общая информация" in body_norm or "статус объекта" in body_norm):
                    info = parse_card_text(body_text, item.unit_no or ".", search_query)
                    self._write_cadastral_queue_info(info, item, search_query)
                    return

                candidates = self.collect_cadastral_queue_candidates(item)
                if not candidates:
                    self.metrics["Не найдено"] = self.metrics.get("Не найдено", 0) + 1
                    self.excel.append_error(item.unit_no or ".", search_query, "Не найдено", "В выдаче нет точного совпадения кадастрового номера", item.cadastral_number, "")
                    return

                for candidate in candidates:
                    info = self.open_candidate_and_parse(candidate, item.unit_no or ".", search_query)
                    if not info:
                        continue
                    if self._write_cadastral_queue_info(
                        info, item, search_query, str(candidate.get("text") or "")
                    ):
                        return
                    try:
                        self.back_to_results()
                    except Exception:
                        pass
                return
            except RateLimitError as e:
                rate_limit_hits += 1
                if rate_limit_hits > rate_limit_retry_count:
                    self.metrics["Лимитов Росреестра"] = self.metrics.get("Лимитов Росреестра", 0) + 1
                    self.excel.append_error(item.unit_no or ".", search_query, "Лимит", f"Лимит обращений после {rate_limit_retry_count} ожиданий: {e}", item.cadastral_number, "")
                    return
                pause = float(self.cfg.get("rate_limit_pause_seconds") or 300)
                self.log(f"  Росреестр сообщил о лимите обращений. Жду {int(pause)} сек. и повторяю этот КН ({rate_limit_hits}/{rate_limit_retry_count}).")
                if not self.controlled_sleep(pause, reason="Ожидание лимита Росреестра"):
                    return
                continue
            except StopRequested:
                raise
            except Exception as e:
                self.log(f"  КН {search_query}: попытка {attempt}/{retry_count} не удалась: {e}")
                if attempt < retry_count:
                    self.controlled_sleep(float(self.cfg.get("retry_delay_seconds") or 10))
                else:
                    self.metrics["Ошибок"] = self.metrics.get("Ошибок", 0) + 1
                    self.excel.append_error(item.unit_no or ".", search_query, "Ошибка", f"Ошибка после {retry_count} попыток: {e}", item.cadastral_number, "")
                    return
                attempt += 1


    def quiet_stats(self) -> QuietApiStats:
        stats = getattr(self, "_quiet_stats", None)
        if stats is None:
            stats = self._quiet_stats = QuietApiStats()
        return stats

    def quiet_wait(self, seconds: float, category: str, *, reason: str = "") -> bool:
        start = time.monotonic()
        try:
            return self.controlled_sleep(seconds, log_every=30, reason=reason, monotonic_clock=True)
        finally:
            self.quiet_stats().waits[category] += max(0.0, time.monotonic() - start)

    def quiet_request(self, path: str, params: dict[str, Any]) -> Any:
        """Wait on temporary limits; retry only the same read-only request."""
        if path not in {QUIET_SEARCH_PATH, QUIET_CARD_PATH}:
            raise QuietApiError("API: неизвестный маршрут.")
        transient_retries = max(0, min(2, int(self.cfg.get("retry_count", 3)) - 1))
        limit_hits = transient_hits = 0
        auto_retry = False
        limit_wait = None
        manual_probe = False
        while True:
            try:
                payload = self._quiet_request_once(path, params, auto_retry=auto_retry)
                if limit_hits or transient_hits:
                    self.log("  API: ответ получен, продолжаю текущий номер.")
                return payload
            except QuietApiManualAction as e:
                limit_wait = None
                manual_probe = False
                started = time.monotonic()
                try:
                    if not self.wait_manual_continue(str(e)):
                        raise StopRequested("Остановка во время ожидания входа/капчи")
                finally:
                    self.quiet_stats().waits["manual"] += max(0.0, time.monotonic() - started)
                auto_retry = False  # explicit user action, not an automatic access retry
                continue
            except QuietApiTemporaryError as e:
                if manual_probe and limit_wait is not None:
                    # Preserve the original deadline, extending it only if the
                    # service specifies a fresh mandatory wait.
                    if isinstance(e, QuietApiRateLimit):
                        self.metrics["Лимитов Росреестра"] = self.metrics.get("Лимитов Росреестра", 0) + 1
                    else:
                        self.metrics["Временных ошибок API"] = self.metrics.get("Временных ошибок API", 0) + 1
                    limit_wait.extend_for_server(e.retry_after)
                    delay = max(0.0, limit_wait.deadline - time.monotonic())
                    reason = "Ожидание снятия лимита Росреестра"
                    category = "limit"
                    attempt = "ручная проверка не удалась, исходный отсчёт сохранён"
                elif isinstance(e, QuietApiRateLimit):
                    limit_hits += 1
                    self.metrics["Лимитов Росреестра"] = self.metrics.get("Лимитов Росреестра", 0) + 1
                    delay = quiet_limit_delay(self.cfg, limit_hits, e.retry_after)
                    reason = "Ожидание снятия лимита Росреестра"
                    category = "limit"
                    limit_wait = QuietLimitWait(delay, e.retry_after, quiet_api_interval(self.cfg))
                    attempt = f"повтор {limit_hits}"
                else:
                    limit_wait = None
                    transient_hits += 1
                    self.metrics["Временных ошибок API"] = self.metrics.get("Временных ошибок API", 0) + 1
                    if transient_hits > transient_retries:
                        raise QuietApiError("API временно недоступно; повторы исчерпаны. Сохранён прогресс.") from None
                    base = quiet_seconds(self.cfg.get("retry_delay_seconds"), 30.0, 30.0)
                    delay = max(base * (2 ** (transient_hits - 1)), e.retry_after or 0)
                    reason = "Ожидание восстановления API"
                    category = "transient"
                    attempt = f"повтор {transient_hits}/{transient_retries}"
                self.log(f"  {e} {reason}: {int(delay)} сек.; {attempt}.")
                self._quiet_probe_consumed = False
                self._quiet_limit_wait = limit_wait if category == "limit" else None
                try:
                    if not self.quiet_wait(delay, category, reason=reason):
                        raise StopRequested("Остановка во время ожидания API") from None
                    manual_probe = self._quiet_probe_consumed
                finally:
                    self._quiet_limit_wait = None
                auto_retry = not manual_probe
                if manual_probe:
                    self.log("  API: ручная проверка текущего запроса.")

    def _quiet_request_once(self, path: str, params: dict[str, Any], *, auto_retry: bool = False) -> Any:
        """Same-origin sequential read-only calls inside the existing manually authorized page."""
        if path not in {QUIET_SEARCH_PATH, QUIET_CARD_PATH}:
            raise QuietApiError("API: неизвестный маршрут.")
        if not self.wait_control():
            raise StopRequested("Остановка до API-запроса")
        if self.page is None:
            raise QuietApiError("Браузер закрыт.")
        previous = getattr(self, "_quiet_last_response", None)
        if previous is not None:
            # Account for any intervening processing and between-unit pause.
            remaining = quiet_api_interval(self.cfg) - (time.monotonic() - previous)
            if remaining > 0 and not self.quiet_wait(remaining, "pace"):
                raise StopRequested("Остановка перед следующим API-запросом")
        if not self.wait_control():
            raise StopRequested("Остановка перед API-запросом")
        if self.detect_captcha() or self.is_login_page():
            raise QuietApiManualAction("В браузере требуется ручная авторизация или ввод капчи.")
        if self.detect_rate_limit():
            raise QuietApiRateLimit("В браузере обнаружен лимит обращений.")
        started = time.monotonic()
        result = None
        try:
            result = self.page.evaluate(
                """
                async ({origin, path, params, search}) => {
                    if (location.origin !== origin) return {status: 0};
                    const controller = new AbortController();
                    const timer = setTimeout(() => controller.abort(), 30000);
                    try {
                        const url = new URL(path, origin);
                        const options = {method: search ? "GET" : "POST", credentials: "same-origin",
                            redirect: "error", cache: "no-store", signal: controller.signal,
                            headers: {"Accept": "application/json, text/plain, */*"}};
                        if (search) {
                            for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value);
                        } else {
                            options.headers["Content-Type"] = "application/json;charset=UTF-8";
                            options.body = JSON.stringify(params);
                        }
                        const response = await fetch(url, options);
                        const isJson = (response.headers.get("content-type") || "").toLowerCase().includes("application/json");
                        if (!response.ok) {
                            let limited = response.status === 429;
                            if (!limited && isJson) {
                                try {
                                    const error = await response.json();
                                    limited = typeof error?.error === "string" &&
                                        error.error.toLowerCase().includes("превышен лимит обращений");
                                } catch (_) {}
                            }
                            const retry = response.headers.get("Retry-After");
                            let retryAfter = null;
                            if (retry && /^\d+$/.test(retry.trim())) {
                                const seconds = Number(retry);
                                if (Number.isSafeInteger(seconds)) retryAfter = seconds;
                            } else if (retry) {
                                const deadline = Date.parse(retry);
                                if (Number.isFinite(deadline)) retryAfter = Math.max(0, Math.ceil((deadline - Date.now()) / 1000));
                            }
                            return {status: response.status, limited, retryAfter};
                        }
                        if (!isJson)
                            return {status: response.status, invalid: true};
                        return {status: response.status, payload: await response.json()};
                    } catch (error) {
                        return {status: 0, timeout: error?.name === "AbortError"};
                    } finally {
                        clearTimeout(timer);
                    }
                }
                """,
                {"origin": QUIET_ORIGIN, "path": path, "params": params, "search": path == QUIET_SEARCH_PATH},
            )
        except Exception:
            raise QuietApiError("API-запрос не завершён: браузер или сеть недоступны.") from None
        finally:
            finished = time.monotonic()
            self._quiet_last_response = finished
            ok = isinstance(result, dict) and result.get("status") == 200 and not result.get("invalid") and "payload" in result
            self.quiet_stats().record_request(path, finished - started, ok=ok, auto_retry=auto_retry)
        if not self.wait_control():
            raise StopRequested("Остановка после API-запроса")
        if not isinstance(result, dict) or type(result.get("status")) is not int:
            raise QuietApiError("API: неизвестный ответ транспорта.")
        status = result["status"]
        retry_after = quiet_retry_after(result.get("retryAfter"))
        if status == 429 or (status == 503 and result.get("limited") is True):
            raise QuietApiRateLimit(f"Росреестр ограничил обращения (HTTP {status}).", retry_after)
        if status == 403:
            raise QuietApiError("API: HTTP 403, требуется ручная проверка доступа.")
        if status == 401 or self.detect_captcha() or self.is_login_page():
            raise QuietApiManualAction("Сессия истекла или требуется ручное действие. Восстановите доступ в открытом браузере.")
        if self.detect_rate_limit():
            raise QuietApiRateLimit("В браузере обнаружен лимит обращений.", retry_after)
        if status in {500, 502, 503, 504} or (status == 0 and result.get("timeout") is True):
            raise QuietApiTemporaryError(f"API: временная ошибка (HTTP {status}).", retry_after)
        if status != 200 or result.get("invalid") or "payload" not in result:
            raise QuietApiError(f"API: HTTP {status}, не получен ожидаемый JSON. Не повторяем запрос автоматически.")
        return result["payload"]

    def quiet_card_for_candidate(self, candidate: dict[str, Any], flat_no: str, search_address: str) -> ObjectInfo | None:
        payload = self.quiet_request(QUIET_CARD_PATH, {"filterType": "cadastral", "cadNumbers": [candidate["cad"]]})
        return quiet_api_card(payload, candidate, flat_no, search_address,
                              strict_street=bool(self.cfg.get("strict_street_match", False)),
                              strict_house=bool(self.cfg.get("strict_house_match", True)),
                              full=self.is_full_info_mode())

    def process_compound_candidates(self, candidates: list[dict[str, Any]], house: str,
                                    search_address: str, *, quiet: bool, save_each: bool = False) -> bool:
        """Verify and save compound premises independently of ordinary numbered candidates."""
        assert self.excel is not None
        strict_street = bool(self.cfg.get("strict_street_match", False))
        saved = set(getattr(self, "processed_cadastrals", set()))
        # Excel may have been saved immediately before a checkpoint interruption.
        for sheet_name in ("Данные", "Полные сведения"):
            if sheet_name not in self.excel.wb.sheetnames:
                continue
            sheet = self.excel.wb[sheet_name]
            column = get_col_by_header(sheet, 1, ["кадастровый номер"])
            if column:
                saved.update(str(sheet.cell(r, column).value or "") for r in range(2, sheet.max_row + 1))
        grouped: dict[str, dict[str, dict[str, Any]]] = {}
        for candidate in candidates:
            label = candidate["compound_unit"]
            grouped.setdefault(label, {}).setdefault(candidate["cad"], candidate)
        found = False
        for label, by_cad in grouped.items():
            cards = []
            existing = []
            for cad, candidate in by_cad.items():
                if not self.wait_control():
                    raise StopRequested("Остановка при обработке составного помещения")
                if cad in saved and candidate.get("actual") is not False:
                    existing.append(cad)
                    continue
                if quiet:
                    if candidate.get("actual") is False:
                        self.excel.append_search_result(search_address, label, cad, candidate["text"], "Пропущено", "Погашенный составной объект")
                        continue
                    info = self.quiet_card_for_candidate(candidate, label, house)
                else:
                    info = self.open_candidate_and_parse(candidate, label, search_address)
                    self.back_to_results()
                    if not info:
                        self.excel.append_error(label, search_address, "Ошибка", "Не удалось открыть карточку составного помещения", cad)
                        self.metrics["Ошибок"] = self.metrics.get("Ошибок", 0) + 1
                        continue
                if not info or not normalize_text(info.status).startswith("актуаль"):
                    continue
                if (extract_compound_unit(info.address) != label
                        or not compound_house_matches(house, info.address, strict_street=strict_street)
                        or is_building_or_land(info.object_type)):
                    if quiet:
                        raise QuietApiError("API составного помещения: карточка не подтвердила адрес или тип.")
                    self.excel.append_disputed(search_address, label, cad, info.address, "Требуется ручная проверка",
                                               "Карточка не подтвердила составной номер или тип объекта")
                    self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                    continue
                cards.append(info)
            if existing and not cards and len(existing) == 1:
                found = True
                continue
            chosen, reason = choose_oss_current_card(cards)
            if existing or (cards and chosen is None):
                self.excel.append_disputed(search_address, label, ", ".join(by_cad), "", "Требуется ручная проверка",
                                           "Несколько КН составного помещения; автоматический выбор невозможен")
                self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                continue
            if chosen is None:
                continue
            chosen.flat_no = label
            target = self.excel.full_wide_ws if self.is_full_info_mode() else self.excel.ws
            before = target.max_row
            try:
                if self.is_full_info_mode():
                    added = self.excel.append_full_object_info(chosen, search_address=search_address)
                    self.metrics["Полных карточек"] = self.metrics.get("Полных карточек", 0) + int(added > 0)
                else:
                    self.write_object_rows(chosen)
                    self.metrics["Найдено помещений/квартир"] = self.metrics.get("Найдено помещений/квартир", 0) + 1
                if save_each:
                    self.excel.save()
            except Exception:
                if target.max_row > before:
                    target.delete_rows(before + 1, target.max_row - before)
                self.processed_cadastrals.discard(chosen.cadastral_number)
                raise
            self.processed_cadastrals.add(chosen.cadastral_number)
            saved.add(chosen.cadastral_number)
            self.metrics["Составных помещений записано"] = self.metrics.get("Составных помещений записано", 0) + 1
            self.excel.append_search_result(search_address, label, chosen.cadastral_number, chosen.address,
                                           "Записан", "Составной номер сохранён целиком; " + reason)
            found = True
        return found


    def process_flat(self, flat_no: str, search_addresses: str | list[str]) -> None:
        assert self.page is not None
        assert self.excel is not None

        retry_count = int(self.cfg.get("retry_count") or 3)
        rate_limit_retry_count = int(self.cfg.get("rate_limit_retry_count") or 12)
        rate_limit_hits = 0
        attempt = 1

        if isinstance(search_addresses, str):
            variants = [search_addresses]
        else:
            variants = [a for a in search_addresses if str(a).strip()]
        if not variants:
            variants = [flat_no]
        primary_address = variants[0]

        while attempt <= retry_count:
            if not self.wait_control():
                if getattr(self, "_quiet_numbered_active", False):
                    raise StopRequested("Остановка во время обработки номера API")
                return
            got_any_exact_candidate = False
            got_actual = False
            got_redeemed = False
            got_aux_object = False
            got_compound = False

            try:
                for variant_idx, search_address in enumerate(variants, start=1):
                    if not self.wait_control():
                        if getattr(self, "_quiet_numbered_active", False):
                            raise StopRequested("Остановка во время обработки номера API")
                        return
                    if variant_idx > 1:
                        self.log(f"  Пробую вариант адреса {variant_idx}/{len(variants)}: {search_address}")

                    if getattr(self, "_quiet_numbered_active", False):
                        rows = quiet_api_search_rows(self.quiet_request(QUIET_SEARCH_PATH, {"term": search_address, "objType": "all"}))
                        candidates = self.filter_numbered_candidates(rows, search_address, flat_no)
                    else:
                        self.open_service_page()
                        self.fill_search_address(search_address)
                        self.click_find()
                        self.wait_results()

                        if self.detect_captcha():
                            if not self.wait_manual_continue("Появилась капча. Введите её вручную в браузере."):
                                return
                            self.click_find()
                            self.wait_results()

                        candidates = self.collect_candidates(search_address, flat_no)
                    if not candidates:
                        continue

                    if not self.is_cadastral_mode():
                        compound_rows = [candidate for candidate in candidates if candidate.get("compound_unit")]
                        if compound_rows:
                            house = house_for_numbered_query(search_address, flat_no)
                            got_compound = self.process_compound_candidates(
                                compound_rows, house, search_address,
                                quiet=getattr(self, "_quiet_numbered_active", False)) or got_compound
                            candidates = [candidate for candidate in candidates if not candidate.get("compound_unit")]
                            if not candidates:
                                continue

                    if self.is_cadastral_mode():
                        added = 0
                        for cand in candidates:
                            cad = cand.get("cad") or ""
                            compound = cand.get("compound_unit")
                            if compound and cad in getattr(self, "processed_cadastrals", set()):
                                continue
                            if self.excel:
                                self.excel.append_cadastral_only(
                                    search_address, compound or flat_no, cad, cand.get("text") or "",
                                    "Принят", "составной номер из выдачи, карточка не открывалась" if compound
                                    else "точное совпадение выдачи, карточка не открывалась")
                            if compound and cad:
                                self.processed_cadastrals.add(cad)
                            added += 1
                        self.metrics["Кадастровых номеров без открытия карточек"] = self.metrics.get("Кадастровых номеров без открытия карточек", 0) + added
                        self.log(f"  Режим только КН: добавлено кадастровых номеров из выдачи: {added}")
                        return

                    got_any_exact_candidate = True
                    # Multiple rows can describe the same KN. Inspect each different
                    # cadastral object only once, regardless of search-result order.
                    unique_candidates: list[dict[str, Any]] = []
                    seen_candidate_cads: set[str] = set()
                    for candidate in candidates:
                        candidate_cad = str(candidate.get("cad") or "").strip()
                        if not candidate_cad or candidate_cad in seen_candidate_cads:
                            continue
                        seen_candidate_cads.add(candidate_cad)
                        unique_candidates.append(candidate)

                    compare_multiple = len(unique_candidates) > 1
                    api_cards: dict[str, ObjectInfo | None] = {}
                    if getattr(self, "_quiet_numbered_active", False):
                        if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_cadastrals", True)):
                            already = [c["cad"] for c in unique_candidates if c["cad"] in getattr(self, "processed_cadastrals", set())]
                            if already:
                                if not compare_multiple:
                                    self.log(f"  Пропуск КН {already[0]}: уже был обработан ранее.")
                                    return
                                reason = "Среди нескольких кандидатов есть уже обработанный КН; нельзя выбирать оставшийся без проверки."
                                all_cads = ", ".join(c["cad"] for c in unique_candidates)
                                self.excel.append_disputed(search_address, flat_no, all_cads, "", "Требуется ручная проверка", reason)
                                self.excel.append_error(flat_no, search_address, "Спорно", reason)
                                self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                                self.metrics["Номеров со спорным выбором КН"] = self.metrics.get("Номеров со спорным выбором КН", 0) + 1
                                return
                        for candidate in unique_candidates:
                            cad = candidate["cad"]
                            if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_cadastrals", True)) and cad in getattr(self, "processed_cadastrals", set()):
                                continue
                            api_cards[cad] = self.quiet_card_for_candidate(candidate, flat_no, search_address)
                    verified_rooms: list[ObjectInfo] = []
                    for candidate in unique_candidates:
                        if not self.wait_control():
                            if getattr(self, "_quiet_numbered_active", False):
                                raise StopRequested("Остановка во время обработки номера API")
                            return
                        cand_cad = candidate.get("cad") or ""
                        if bool(self.cfg.get("resume_enabled", True)) and bool(self.cfg.get("skip_done_cadastrals", True)) and cand_cad and cand_cad in getattr(self, "processed_cadastrals", set()):
                            self.log(f"  Пропуск КН {cand_cad}: уже был обработан ранее.")
                            continue
                        if getattr(self, "_quiet_numbered_active", False):
                            info = api_cards.get(cand_cad)
                            if info is None and cand_cad in api_cards and candidate.get("actual") is False:
                                got_redeemed = True
                                self.metrics["Погашенных"] = self.metrics.get("Погашенных", 0) + 1
                                self.metrics["Неактуальных КН без карточки API"] = self.metrics.get("Неактуальных КН без карточки API", 0) + 1
                                self.log(f"  Пропуск неактуального КН {cand_cad}: API вернул пустую карточку (count=0).")
                                continue
                        else:
                            info = self.open_candidate_and_parse(candidate, flat_no, search_address)
                        if not info:
                            continue
                        if "погаш" in normalize_text(info.status):
                            got_redeemed = True
                            self.metrics["Погашенных"] = self.metrics.get("Погашенных", 0) + 1
                            self.log(f"  Пропуск погашенного объекта: {info.cadastral_number}")
                            self.back_to_results()
                            continue
                        if "актуаль" not in normalize_text(info.status) and info.status:
                            self.log(f"  Неожиданный статус объекта: {info.status}")

                        if self.is_full_info_mode() and not compare_multiple:
                            rows_added = self.excel.append_full_object_info(info, search_address=search_address)
                            self.processed_cadastrals.add(info.cadastral_number)
                            self.metrics["Полных карточек"] = self.metrics.get("Полных карточек", 0) + int(rows_added > 0)
                            self.log(f"  Полный парсинг: записано строк в широкий лист {rows_added}; КН {info.cadastral_number}")
                            got_actual = True
                            return

                        if self.is_full_info_mode() and is_building_or_land(info.object_type):
                            rows_added = self.excel.append_full_object_info(info, search_address=search_address)
                            self.processed_cadastrals.add(info.cadastral_number)
                            self.metrics["Полных карточек"] = self.metrics.get("Полных карточек", 0) + int(rows_added > 0)
                            got_actual = True
                            self.back_to_results()
                            continue

                        if is_building_or_land(info.object_type):
                            got_aux_object = True
                            self.metrics["Зданий/участков"] = self.metrics.get("Зданий/участков", 0) + 1
                            self.excel.append_building_land(info, source=f"Попалось при поиске номера {flat_no}: {search_address}")
                            self.log(f"  Объект {info.object_type} перенесён на лист «Здания и участки»: {info.cadastral_number}")
                            self.back_to_results()
                            continue

                        if compare_multiple:
                            verified_rooms.append(info)
                            self.log(
                                f"  Кандидат {info.cadastral_number}: статус {info.status or 'не указан'}, "
                                f"зарегистрированное право собственности: "
                                f"{'есть' if has_registered_ownership(info) else 'нет'}."
                            )
                            self.back_to_results()
                            continue

                        self.write_object_rows(info)
                        self.metrics["Найдено помещений/квартир"] = self.metrics.get("Найдено помещений/квартир", 0) + 1
                        got_actual = True
                        return

                    if compare_multiple and verified_rooms:
                        chosen, reason = choose_oss_current_card(verified_rooms)
                        all_cads = ", ".join(str(c.get("cad") or "") for c in unique_candidates)
                        if chosen is None:
                            self.log(
                                f"  Помещение {flat_no}: автоматический выбор КН невозможен. "
                                f"{reason}. Кандидаты: {all_cads}."
                            )
                            self.excel.append_disputed(
                                search_address, flat_no, all_cads,
                                "Несколько кадастровых номеров с одинаковым адресом",
                                "Требуется ручная проверка",
                                reason,
                            )
                            self.excel.append_error(
                                flat_no, search_address, "Спорно",
                                f"{reason}. Проверить: {all_cads}",
                            )
                            self.metrics["Спорных результатов"] = (
                                self.metrics.get("Спорных результатов", 0) + 1
                            )
                            self.metrics["Номеров со спорным выбором КН"] = self.metrics.get("Номеров со спорным выбором КН", 0) + 1
                            return

                        self.log(
                            f"  Выбран КН {chosen.cadastral_number} для помещения {flat_no}: "
                            f"{reason}. Проверены: {all_cads}."
                        )
                        if self.is_full_info_mode():
                            rows_added = self.excel.append_full_object_info(
                                chosen, search_address=search_address
                            )
                            self.processed_cadastrals.add(chosen.cadastral_number)
                            self.metrics["Полных карточек"] = self.metrics.get("Полных карточек", 0) + int(rows_added > 0)
                            self.log(
                                f"  Полный парсинг: записано строк {rows_added}; "
                                f"КН {chosen.cadastral_number}"
                            )
                        else:
                            self.write_object_rows(chosen)
                            self.metrics["Найдено помещений/квартир"] = (
                                self.metrics.get("Найдено помещений/квартир", 0) + 1
                            )
                        got_actual = True
                        return

                    if self.is_full_info_mode() and got_actual:
                        return

                    # Если по этому варианту нашли точные строки, но все они погашены/не открылись,
                    # всё равно пробуем следующие варианты: иногда один формат адреса выдаёт другой актуальный КН.

                if got_compound and not got_any_exact_candidate:
                    self.log(f"  Номер {flat_no} входит в подтверждённое составное помещение; отдельный объект не заявлен.")
                    return
                if got_redeemed and not got_actual:
                    if got_compound:
                        self.log(f"  Номер {flat_no}: отдельный объект погашен, актуальное составное помещение сохранено.")
                        return
                    self.excel.append_error(flat_no, primary_address, "Пропущено", "Найден только погашенный объект")
                    key = "Номеров пропущено (только погашенные объекты)"
                    self.metrics[key] = self.metrics.get(key, 0) + 1
                    return

                if got_any_exact_candidate:
                    if got_aux_object:
                        self.excel.append_error(flat_no, primary_address, "Не найдено", "В выдаче были только здание/земельный участок или неподходящие объекты; подходящее помещение не найдено")
                        self.metrics["Не найдено"] = self.metrics.get("Не найдено", 0) + 1
                    else:
                        self.excel.append_error(flat_no, primary_address, "Ошибка", "Не удалось открыть подходящую актуальную карточку")
                        self.metrics["Ошибок"] = self.metrics.get("Ошибок", 0) + 1
                    return

                self.log("  Нет точного совпадения адреса по всем вариантам.")
                self.excel.append_error(flat_no, primary_address, "Не найдено", "Нет точного совпадения адреса по всем вариантам")
                self.metrics["Не найдено"] = self.metrics.get("Не найдено", 0) + 1
                return

            except QuietApiError:
                raise
            except RateLimitError as e:
                rate_limit_hits += 1
                if rate_limit_hits > rate_limit_retry_count:
                    self.metrics["Лимитов Росреестра"] = self.metrics.get("Лимитов Росреестра", 0) + 1
                    self.excel.append_error(flat_no, primary_address, "Лимит", f"Лимит обращений после {rate_limit_retry_count} ожиданий: {e}")
                    return
                pause = float(self.cfg.get("rate_limit_pause_seconds") or 300)
                self.log(f"  Росреестр сообщил о лимите обращений. Жду {int(pause)} сек. и повторяю эту же квартиру ({rate_limit_hits}/{rate_limit_retry_count}).")
                if not self.controlled_sleep(pause, reason="Ожидание лимита Росреестра"):
                    return
                # Попытку не увеличиваем: это не ошибка объекта, а временный лимит сайта.
                continue
            except StopRequested:
                raise
            except Exception as e:
                if getattr(self, "_quiet_numbered_active", False):
                    raise QuietApiError("Не удалось обработать сведения API. Требуется ручная проверка.") from None
                self.log(f"  Попытка {attempt}/{retry_count} не удалась: {e}")
                if attempt < retry_count:
                    self.log(f"  Повтор через {self.cfg.get('retry_delay_seconds')} сек.")
                    self.controlled_sleep(float(self.cfg.get("retry_delay_seconds") or 10))
                else:
                    self.metrics["Ошибок"] = self.metrics.get("Ошибок", 0) + 1
                    self.excel.append_error(flat_no, primary_address, "Ошибка", f"Ошибка после {retry_count} попыток: {e}")
                    return
                attempt += 1

    def fill_search_address(self, search_address: str) -> None:
        assert self.page is not None
        # На странице может быть несколько input. Ищем поле по placeholder/aria/окружению.
        idx = self.page.evaluate(
            """
            () => {
                const nodes = Array.from(document.querySelectorAll('input, textarea'));
                const good = nodes.findIndex(el => {
                    const s = ((el.placeholder || '') + ' ' + (el.getAttribute('aria-label') || '') + ' ' + (el.name || '') + ' ' + (el.id || '')).toLowerCase();
                    return s.includes('адрес') || s.includes('кадастр') || s.includes('address');
                });
                if (good >= 0) return good;
                // fallback: берём видимое текстовое поле с наибольшей шириной
                let best = -1, bestW = 0;
                nodes.forEach((el, i) => {
                    const r = el.getBoundingClientRect();
                    const st = window.getComputedStyle(el);
                    if (r.width > bestW && r.height > 0 && st.visibility !== 'hidden' && st.display !== 'none' && !el.disabled && !el.readOnly) {
                        best = i; bestW = r.width;
                    }
                });
                return best;
            }
            """
        )
        if idx is None or int(idx) < 0:
            raise RuntimeError("Не найдено поле ввода адреса/кадастрового номера")
        loc = self.page.locator("input, textarea").nth(int(idx))
        loc.click(timeout=10000)
        try:
            loc.press("Control+A")
            loc.fill(search_address)
        except Exception:
            self.page.evaluate(
                """
                ([idx, value]) => {
                    const el = Array.from(document.querySelectorAll('input, textarea'))[idx];
                    el.focus();
                    el.value = value;
                    el.dispatchEvent(new Event('input', {bubbles: true}));
                    el.dispatchEvent(new Event('change', {bubbles: true}));
                }
                """,
                [int(idx), search_address],
            )

    def click_find(self) -> None:
        assert self.page is not None
        for selector in [
            "button:has-text('Найти')",
            "input[type=submit][value*='Найти']",
            "button:has-text('НАЙТИ')",
        ]:
            try:
                self.page.locator(selector).first.click(timeout=7000)
                return
            except Exception:
                pass
        clicked = self.page.evaluate(
            """
            () => {
                const nodes = Array.from(document.querySelectorAll('button, input[type=button], input[type=submit], a'));
                const el = nodes.find(n => ((n.innerText || n.value || '')).trim().toLowerCase().includes('найти'));
                if (el) { el.click(); return true; }
                return false;
            }
            """
        )
        if not clicked:
            raise RuntimeError("Не найдена кнопка Найти")

    def wait_results(self) -> None:
        assert self.page is not None
        # Небольшая пауза нужна, чтобы не принять старую таблицу результатов за ответ нового поиска.
        self.page.wait_for_timeout(1200)
        if self.detect_rate_limit():
            raise RateLimitError("Превышен лимит обращений Росреестра")

        try:
            self.page.wait_for_function(
                """
                () => {
                    const t = document.body.innerText.toLowerCase();
                    return t.includes('превышен лимит обращений')
                        || t.includes('не удалось получить список объектов недвижимости')
                        || t.includes('найдено результатов')
                        || t.includes('не найдено')
                        || t.includes('сведения об объекте')
                        || t.includes('идет загрузка списка объектов')
                        || t.includes('идёт загрузка списка объектов')
                        || t.includes('подождите, идет загрузка')
                        || t.includes('подождите, идёт загрузка');
                }
                """,
                timeout=45000,
            )
        except Exception:
            # Некоторые версии сайта не пишут явный статус, ждём таблицу.
            self.page.wait_for_timeout(3000)

        def visible_cadastral_rows_count() -> int:
            try:
                return int(self.page.evaluate(
                    r"""
                    () => {
                        const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                        const seen = new Set();
                        let count = 0;
                        for (const sel of selectors) {
                            for (const row of Array.from(document.querySelectorAll(sel))) {
                                const text = (row.innerText || '').trim();
                                if (!text || seen.has(text)) continue;
                                seen.add(text);
                                const rect = row.getBoundingClientRect();
                                if (rect.height <= 0 || rect.width <= 0) continue;
                                if (/\b\d{2}:\d{2}:\d{3,}:\d+\b/.test(text)) count += 1;
                            }
                        }
                        return count;
                    }
                    """
                ) or 0)
            except Exception:
                return 0

        loading_markers = [
            "идет загрузка списка объектов",
            "идёт загрузка списка объектов",
            "подождите идет загрузка",
            "подождите идёт загрузка",
            "загрузка списка объектов недвижимости",
        ]
        zero_markers = [
            "найдено результатов: 0",
            "найдено результатов 0",
            "по заданным критериям поиска объекты не найдены",
            "объекты не найдены",
        ]

        # Важная защита: сайт может сначала показать "0 результатов",
        # а потом только догрузить таблицу. Ноль принимаем только если он
        # стабильно держится несколько секунд и нет признака загрузки.
        deadline = time.time() + 45
        zero_seen_at: float | None = None
        ready_seen = 0

        while time.time() < deadline:
            if self.detect_rate_limit():
                raise RateLimitError("Превышен лимит обращений Росреестра")

            try:
                body_text = self.page.inner_text("body", timeout=3000)
            except Exception:
                body_text = ""
            body_norm = normalize_text(body_text)
            rows_count = visible_cadastral_rows_count()
            loading = any(marker in body_norm for marker in loading_markers)

            if loading:
                zero_seen_at = None
                ready_seen = 0
                self.page.wait_for_timeout(500)
                continue

            if rows_count > 0 or "сведения об объекте" in body_norm or "общая информация" in body_norm or "статус объекта" in body_norm:
                ready_seen += 1
                if ready_seen >= 2:
                    return
                self.page.wait_for_timeout(500)
                continue

            if any(marker in body_norm for marker in zero_markers):
                if zero_seen_at is None:
                    zero_seen_at = time.time()
                # Не верим мгновенному "0": ждём, вдруг таблица ещё догружается.
                if time.time() - zero_seen_at >= 8:
                    return
                self.page.wait_for_timeout(500)
                continue

            zero_seen_at = None
            ready_seen = 0
            self.page.wait_for_timeout(500)

        # Не падаем: если сайт не дал явного состояния, дальше collect_candidates
        # сам увидит пустую выдачу или найденные строки.
        if self.detect_rate_limit():
            raise RateLimitError("Превышен лимит обращений Росреестра")

    def collect_candidates(self, search_address: str, flat_no: str | None = None) -> list[dict[str, Any]]:
        assert self.page is not None
        rows = self.page.evaluate(
            r"""
            () => {
                const selectors = ['table tbody tr', 'tr', '[role=row]', '.table-row', '.results-row'];
                const found = [];
                const seen = new Set();
                for (const sel of selectors) {
                    for (const row of Array.from(document.querySelectorAll(sel))) {
                        const text = (row.innerText || '').trim();
                        if (!text || seen.has(text)) continue;
                        seen.add(text);
                        const rect = row.getBoundingClientRect();
                        if (rect.height <= 0 || rect.width <= 0) continue;
                        const cad = text.match(/\b\d{2}:\d{2}:\d{3,}:\d+\b/);
                        if (!cad) continue;
                        found.push({text, cad: cad[0]});
                    }
                }
                return found;
            }
            """
        )

        return self.filter_numbered_candidates(rows, search_address, flat_no)

    def filter_numbered_candidates(self, rows: list[dict[str, Any]], search_address: str, flat_no: str | None = None) -> list[dict[str, Any]]:
        candidates: list[dict[str, Any]] = []
        q_house = extract_house_no(search_address)
        self.log(f"  Строк в выдаче с кадастровыми номерами: {len(rows)}")
        for row in rows:
            text = row.get("text") or ""
            cad = row.get("cad") or ""
            try:
                if self.is_full_info_mode():
                    ok = full_numbered_address_matches(search_address, text, flat_no or "", strict_street=bool(self.cfg.get("strict_street_match", False)), strict_house=bool(self.cfg.get("strict_house_match", True)))
                else:
                    ok = address_matches(search_address, text, flat_no, strict_street=bool(self.cfg.get("strict_street_match", False)), strict_house=bool(self.cfg.get("strict_house_match", True)), allow_unit_without_marker=False)
            except TypeError:
                ok = address_matches(search_address, text, flat_no, strict_street=bool(self.cfg.get("strict_street_match", False)), strict_house=bool(self.cfg.get("strict_house_match", True)))
            compound = extract_compound_unit(text)
            house = house_for_numbered_query(search_address, flat_no or "")
            compound_ok = bool(compound and compound_unit_contains(compound, flat_no or "")
                               and compound_house_matches(house, text, strict_street=bool(self.cfg.get("strict_street_match", False)))
                               and row.get("api_type", "FLAT") == "FLAT")
            if compound:
                ok = compound_ok
            if ok:
                reason = "адрес и номер помещения совпали"
                if compound_ok:
                    row["compound_unit"] = compound
                    reason = "составной номер включает искомый номер; отдельная проверка КН"
                row["priority"] = numbered_candidate_priority(text, flat_no or "", q_house)
                row["row_no"] = len(candidates)
                candidates.append(row)
                if self.excel:
                    self.excel.append_search_result(search_address, flat_no or "", cad, text, "Принят к открытию", reason)
                self.log(f"    [кандидат] {cad} | {text[:180]}")
            else:
                reason = "не совпал адрес/дом/номер помещения"
                if self.excel:
                    self.excel.append_search_result(search_address, flat_no or "", cad, text, "Отклонён", reason)
                    self.excel.append_rejected(search_address, flat_no or "", cad, text, "Отклонён в выдаче", reason)
                self.metrics["Отклонённых строк поиска"] = self.metrics.get("Отклонённых строк поиска", 0) + 1
                self.log(f"    [отклонено] {cad} | {reason}")

        candidates.sort(key=lambda r: (int(r.get("priority", 9)), len(str(r.get("text") or ""))))
        for idx, row in enumerate(candidates):
            row["row_no"] = idx

        self.log(f"  Найдено точных строк в выдаче: {len(candidates)}")
        if candidates:
            preview = " | ".join(f"{c.get('cad')} p={c.get('priority')}" for c in candidates[:5])
            self.log(f"  Очередь открытия результатов: {preview}")
        return candidates

    def card_details_visible(self, cad: str = "") -> bool:
        assert self.page is not None
        try:
            text = self.page.inner_text("body", timeout=2500)
        except Exception:
            return False
        return bool(confirmed_card_section(text, cad))

    def wait_candidate_card_opened(self, cad: str, timeout_ms: int = 7000) -> bool:
        assert self.page is not None
        deadline = time.time() + max(1.0, float(timeout_ms) / 1000.0)
        while time.time() < deadline:
            try:
                self.close_rosreestr_notifications()
            except Exception:
                pass
            if self.detect_captcha():
                if not self.wait_manual_continue("Появилась капча при открытии объекта. Введите её вручную."):
                    return False
            try:
                if self.context is not None:
                    for p in list(self.context.pages):
                        try:
                            txt = p.inner_text("body", timeout=1000)
                        except Exception:
                            continue
                        if confirmed_card_section(txt, cad):
                            self.page = p
                            return True
            except Exception:
                pass
            if self.card_details_visible(cad):
                return True
            try:
                self.page.wait_for_timeout(300)
            except Exception:
                time.sleep(0.3)
        return False

    def open_candidate_and_parse(self, candidate: dict[str, Any], flat_no: str, search_address: str = "") -> ObjectInfo | None:
        assert self.page is not None
        cad = candidate.get("cad") or ""
        retry_total = int(self.cfg.get("retry_count") or 3)

        for attempt in range(1, retry_total + 1):
            try:
                try:
                    body_now = self.page.inner_text("body", timeout=4000) or ""
                except Exception:
                    body_now = ""

                if cad and cad not in body_now:
                    self.open_service_page()
                    if search_address:
                        self.fill_search_address(search_address)
                        self.click_find()
                        self.wait_results()
                        if hasattr(self, "wait_cadastral_queue_search_settled"):
                            try:
                                self.wait_cadastral_queue_search_settled(cad, timeout_seconds=20)
                            except TypeError:
                                self.wait_cadastral_queue_search_settled(cad)

                opened = False
                click_errors: list[str] = []
                for click_try in range(1, 4):
                    try:
                        self.close_rosreestr_notifications()
                    except Exception:
                        pass
                    try:
                        self.click_candidate(cad)
                    except Exception as click_error:
                        click_errors.append(str(click_error))

                    if self.wait_candidate_card_opened(cad, timeout_ms=7000):
                        opened = True
                        break

                    self.log(f"  Карточка {cad}: клик {click_try}/3 не открыл карточку за 7 сек., пробую ещё раз.")

                    try:
                        body_after = self.page.inner_text("body", timeout=3000) or ""
                    except Exception:
                        body_after = ""
                    if cad not in body_after and not self.card_details_visible(cad):
                        try:
                            self.back_to_results()
                        except Exception:
                            pass
                        try:
                            body_after = self.page.inner_text("body", timeout=3000) or ""
                        except Exception:
                            body_after = ""
                        if cad not in body_after:
                            self.open_service_page()
                            if search_address:
                                self.fill_search_address(search_address)
                                self.click_find()
                                self.wait_results()
                                if hasattr(self, "wait_cadastral_queue_search_settled"):
                                    try:
                                        self.wait_cadastral_queue_search_settled(cad, timeout_seconds=20)
                                    except TypeError:
                                        self.wait_cadastral_queue_search_settled(cad)

                if not opened:
                    details = "; ".join(click_errors[-3:]) if click_errors else "клик выполнен, но карточка не открылась"
                    raise RuntimeError(f"Не удалось открыть карточку {cad}: {details}")

                if self.detect_captcha():
                    if not self.wait_manual_continue("Появилась капча при открытии объекта. Введите её вручную."):
                        return None

                text = self.page.inner_text("body", timeout=10000)
                card_section = confirmed_card_section(text, cad)
                if not card_section:
                    raise RuntimeError(f"Открытая карточка не подтвердила КН {cad}")
                info = parse_card_text(card_section, flat_no)
                if info.cadastral_number != cad:
                    raise RuntimeError(
                        f"Ожидался КН {cad}, в карточке указан {info.cadastral_number}"
                    )
                self.log(f"  Карточка {cad}: кадастровый номер подтверждён.")
                return info

            except Exception as e:
                self.log(f"  Карточка {cad}: попытка {attempt}/{retry_total} не удалась: {e}")
                if attempt < retry_total:
                    self.controlled_sleep(min(float(self.cfg.get("retry_delay_seconds") or 10), 5.0))
                    try:
                        self.back_to_results()
                    except Exception:
                        pass
                else:
                    return None
        return None

    def click_candidate(self, cad: str) -> None:
        assert self.page is not None
        if not cad:
            raise RuntimeError("Пустой кадастровый номер результата")
        errors: list[str] = []
        try:
            self.close_rosreestr_notifications()
        except Exception:
            pass

        for selector in ["a", "button", "[role=button]", "[onclick]"]:
            try:
                loc = self.page.locator(selector).filter(has_text=cad).first
                loc.scroll_into_view_if_needed(timeout=3000)
                loc.click(timeout=5000)
                return
            except Exception as e:
                errors.append(f"{selector}: {e}")

        try:
            clicked = self.page.evaluate(
                r"""
                (cad) => {
                    function visible(el) {
                        const r = el.getBoundingClientRect();
                        const st = window.getComputedStyle(el);
                        return r.width > 0 && r.height > 0 && st.visibility !== 'hidden' && st.display !== 'none';
                    }
                    const nodes = Array.from(document.querySelectorAll('a, button, [role=button], [onclick], span, div, td'))
                        .filter(n => visible(n) && (n.innerText || '').includes(cad));
                    for (const n of nodes) {
                        const clickable = n.closest('a, button, [role=button], [onclick]');
                        if (!clickable || !visible(clickable)) continue;
                        clickable.scrollIntoView({block: 'center', inline: 'center'});
                        clickable.click();
                        return true;
                    }
                    return false;
                }
                """,
                cad,
            )
            if clicked:
                return
        except Exception as e:
            errors.append(f"DOM: {e}")

        try:
            self.page.get_by_text(cad, exact=False).first.click(timeout=5000)
            return
        except Exception as e:
            errors.append(f"text: {e}")

        raise RuntimeError(f"Не удалось кликнуть результат {cad}: " + " | ".join(errors[-3:]))

    def back_to_results(self) -> None:
        if getattr(self, "_quiet_numbered_active", False):
            return
        assert self.page is not None
        try:
            self.page.go_back(wait_until="domcontentloaded", timeout=30000)
            try:
                self.page.wait_for_load_state("networkidle", timeout=10000)
            except Exception:
                pass
        except Exception:
            self.open_service_page()

    def write_object_rows(self, info: ObjectInfo) -> None:
        assert self.excel is not None
        if info.from_quiet_api:
            rows, api_warning = quiet_oss_share_rows(info.rights)
        else:
            if not info.rights:
                # Объект есть, прав нет: создаём строку с долей 1/1.
                # По ТЗ: номер регистрации = '.', дата регистрации пустая, признак совместной пустой, ФИО точками.
                rows = [RightInfo(right_type=".", reg_number=".", reg_date="", api_share=None, share_source="")]
            else:
                rows = list(info.rights)
                # Важный случай старой приватизации:
                # в Росреестре "общая долевая собственность", но найден только один номер права.
                # Это не считаем 1/1: создаём дополнительную строку с точкой под незарегистрированную долю/договор.
                if len(rows) == 1 and "общ" in normalize_text(rows[0].right_type) and "долев" in normalize_text(rows[0].right_type):
                    rows.append(RightInfo(right_type="Общая долевая собственность (договор/незарегистрированная доля)", reg_number=".", reg_date="", api_share=None, share_source=""))
                    try:
                        self.excel.append_disputed(
                            "",
                            info.flat_no or ".",
                            info.cadastral_number or ".",
                            info.address or ".",
                            "Создана строка с точкой",
                            "Общая долевая собственность, но в Росреестре только один номер права; добавлена строка под старый договор/незарегистрированную долю",
                            info.cadastral_number or "",
                        )
                        self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
                    except Exception:
                        pass

            api_warning = ""
        if api_warning:
            self.excel.append_disputed("", info.flat_no, info.cadastral_number, info.address, "Требуется ручная проверка", api_warning, info.cadastral_number)
            self.metrics["Спорных результатов"] = self.metrics.get("Спорных результатов", 0) + 1
        for right in rows:
            if right.api_share is not None:
                joint, share = share_for_right(right, rows)
            elif right.reg_number == "." and not right.reg_date and "долев" not in normalize_text(right.right_type):
                joint, share = "", "1/1"
            else:
                joint, share = share_for_right(right, rows)

            data = {
                "Номер помещения (обяз.)": info.flat_no or ".",
                "Площадь помещения, м2 (обяз.)": info.area or ".",
                "Кадастровый номер": info.cadastral_number or ".",
                "Признак совместной собс. (\"да\" для сов. собс.)": joint,
                "Доля (1/1, 1/2, 1/3 и т.д.) (обяз., сумма в помещении должна быть 1/1)": share,
                "Муницип. собс. (\"да\" для муниц. собс.)": municipal_value(right.api_ownership_form if right.api_ownership_form is not None else info.ownership_form),
                "Номер регистрации (обяз.)": right.reg_number or ".",
                "Дата регистрации": right.reg_date if right.reg_date else "",
                "Фамилия / Наименование организации (обяз.)": ".",
                "Имя (обяз. для физ лиц)": ".",
                "Отчество": ".",
                "Адрес (местоположение)": info.address or ".",
                "Тип помещения": info.object_type or info.purpose or "Помещение",
                "Вид права": right.right_type or "Собственность",
            }
            if info.from_quiet_api:
                data["_api_share_source"] = right.share_source or "unknown"
                data["_api_share_warning"] = api_warning
                data["_api_part_text"] = right.api_part_text
            self.excel.append_data(data)
        if re.fullmatch(r"\d{2}:\d{2}:\d{3,}:\d+", info.cadastral_number or ""):
            try:
                self.processed_cadastrals.add(info.cadastral_number)
            except Exception:
                pass
        self.log(f"  Добавлено строк: {len(rows)}; КН: {info.cadastral_number}; статус: {info.status or 'не указан'}")


# ----------------------------- GUI -----------------------------



def snt_update_system_headers(sheet_name: str) -> list[str]:
    if normalize_text(sheet_name) == normalize_text("Здания"):
        return list(SNT_BUILDING_HEADERS)
    return list(SNT_LAND_HEADERS)


def snt_update_key_header(sheet_name: str) -> str:
    return "Номер участка/дома" if normalize_text(sheet_name) == normalize_text("Здания") else "Номер участка"


def find_probable_header_row(ws, aliases: list[str] | None = None, max_scan: int = 15) -> int:
    aliases = aliases or ["кадастровый", "номер участка", "номер участка/дома", "адрес", "статус", "площадь"]
    best_row = 1
    best_score = -1
    for r in range(1, min(ws.max_row, max_scan) + 1):
        score = 0
        for c in range(1, ws.max_column + 1):
            n = normalize_text(ws.cell(r, c).value)
            if not n:
                continue
            if any(a in n for a in aliases):
                score += 1
        if score > best_score:
            best_score = score
            best_row = r
    return best_row


def header_map_for_row(ws, header_row: int = 1) -> dict[str, int]:
    result: dict[str, int] = {}
    for c in range(1, ws.max_column + 1):
        value = ws.cell(header_row, c).value
        if value not in (None, ""):
            result[normalize_text(value)] = c
    return result


def find_col_by_alias(headers: dict[str, int], *aliases: str) -> int | None:
    # exact first
    for alias in aliases:
        n = normalize_text(alias)
        if n in headers:
            return headers[n]
    # contains second
    for key, col in headers.items():
        for alias in aliases:
            n = normalize_text(alias)
            if n and n in key:
                return col
    return None


def ensure_header_column(ws, header: str, header_row: int = 1) -> int:
    headers = header_map_for_row(ws, header_row)
    col = find_col_by_alias(headers, header)
    if col:
        return col
    col = ws.max_column + 1
    ws.cell(header_row, col).value = header
    try:
        ws.column_dimensions[ws.cell(header_row, col).column_letter].width = 24
    except Exception:
        pass
    return col


def ensure_snt_update_columns(ws, system_headers: list[str], header_row: int = 1) -> dict[str, int]:
    # Add system columns that are missing, but do not remove user columns.
    cols: dict[str, int] = {}
    for header in system_headers:
        cols[header] = ensure_header_column(ws, header, header_row)
    cols[SNT_UPDATE_STATUS_HEADER] = ensure_header_column(ws, SNT_UPDATE_STATUS_HEADER, header_row)
    cols[SNT_UPDATE_COMMENT_HEADER] = ensure_header_column(ws, SNT_UPDATE_COMMENT_HEADER, header_row)
    return cols


def normalized_cell_value(value: Any) -> str:
    s = str(value or "").strip()
    if s == "None":
        return ""
    return s


def snt_update_row_record(ws, row_idx: int, header_row: int, sheet_name: str) -> dict[str, Any]:
    headers = header_map_for_row(ws, header_row)
    plot_col = find_col_by_alias(headers, "Номер участка/дома", "Номер участка", "№ участка", "участок", "номер")
    cad_col = find_col_by_alias(headers, "Кадастровый номер", "КН")
    reg_col = find_col_by_alias(headers, "Номер регистрации", "Номер права", "Регистрация")
    address_col = find_col_by_alias(headers, "Адрес", "Адрес (местоположение)")
    status_col = find_col_by_alias(headers, "Статус объекта", "Статус")

    def get(col: int | None) -> str:
        return normalized_cell_value(ws.cell(row_idx, col).value) if col else ""

    plot = normalize_plot_number(get(plot_col))
    if not plot:
        address_text = get(address_col)
        plot = extract_snt_plot_number(address_text) or normalize_plot_number(extract_flat_no(address_text))
    cad = extract_cadastral(get(cad_col)) or get(cad_col)
    reg = get(reg_col)
    reg_key = normalize_reg_key(reg)
    values: dict[str, Any] = {}
    all_headers = header_map_for_row(ws, header_row)
    reverse = {v: k for k, v in all_headers.items()}
    for c in range(1, ws.max_column + 1):
        header = ws.cell(header_row, c).value
        if header not in (None, ""):
            values[str(header)] = ws.cell(row_idx, c).value
    return {
        "row": row_idx,
        "plot": plot,
        "cad": str(cad or "").strip(),
        "reg": reg,
        "reg_key": reg_key,
        "status": get(status_col),
        "values": values,
        "sheet": sheet_name,
    }


def read_snt_update_records(ws, sheet_name: str, header_row: int | None = None) -> list[dict[str, Any]]:
    header_row = header_row or find_probable_header_row(ws)
    records: list[dict[str, Any]] = []
    for r in range(header_row + 1, ws.max_row + 1):
        if not any(normalized_cell_value(ws.cell(r, c).value) for c in range(1, ws.max_column + 1)):
            continue
        rec = snt_update_row_record(ws, r, header_row, sheet_name)
        if not rec.get("plot") and not rec.get("cad"):
            continue
        records.append(rec)
    return records


def build_snt_new_indexes(records: list[dict[str, Any]]) -> dict[str, dict[Any, list[dict[str, Any]]]]:
    by_cad_reg: dict[tuple[str, str], list[dict[str, Any]]] = {}
    by_plot_reg: dict[tuple[str, str], list[dict[str, Any]]] = {}
    by_cad: dict[str, list[dict[str, Any]]] = {}
    by_plot: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        cad = str(rec.get("cad") or "").strip()
        plot = str(rec.get("plot") or "").strip().upper()
        reg_key = str(rec.get("reg_key") or "").strip().upper()
        if cad:
            by_cad.setdefault(cad, []).append(rec)
            if reg_key:
                by_cad_reg.setdefault((cad, reg_key), []).append(rec)
        if plot:
            by_plot.setdefault(plot, []).append(rec)
            if reg_key:
                by_plot_reg.setdefault((plot, reg_key), []).append(rec)
    return {"by_cad_reg": by_cad_reg, "by_plot_reg": by_plot_reg, "by_cad": by_cad, "by_plot": by_plot}


def choose_snt_update_match(old_rec: dict[str, Any], indexes: dict[str, dict[Any, list[dict[str, Any]]]]) -> tuple[dict[str, Any] | None, str, list[dict[str, Any]]]:
    cad = str(old_rec.get("cad") or "").strip()
    plot = str(old_rec.get("plot") or "").strip().upper()
    reg_key = str(old_rec.get("reg_key") or "").strip().upper()
    if cad and reg_key:
        items = indexes["by_cad_reg"].get((cad, reg_key), [])
        if len(items) == 1:
            return items[0], "Совпадение по кадастровому номеру и номеру права", items
        if len(items) > 1:
            return None, "Неоднозначно: несколько строк с тем же КН и номером права", items
    if plot and reg_key:
        items = indexes["by_plot_reg"].get((plot, reg_key), [])
        if len(items) == 1:
            return items[0], "Совпадение по номеру участка и номеру права", items
        if len(items) > 1:
            return None, "Неоднозначно: несколько строк с тем же участком и номером права", items
    if cad:
        items = indexes["by_cad"].get(cad, [])
        if len(items) == 1:
            return items[0], "Совпадение по кадастровому номеру", items
        if len(items) > 1:
            # Same cadastral can have several rights. Use first row but mark possible owner check.
            return items[0], "Совпадение по КН, в новом файле несколько прав", items
    if plot:
        items = indexes["by_plot"].get(plot, [])
        if len(items) == 1:
            return items[0], "Совпадение по номеру участка", items
        if len(items) > 1:
            cads = {str(x.get("cad") or "") for x in items if str(x.get("cad") or "")}
            if len(cads) == 1:
                return items[0], "Совпадение по участку, в новом файле несколько прав", items
            return None, "Неоднозначно: один номер участка найден у разных кадастровых объектов", items
    return None, "Совпадение не найдено", []


def append_update_change(ws, row: list[Any]) -> None:
    idx = ws.max_row + 1
    for c, val in enumerate(row, start=1):
        ws.cell(idx, c).value = val


def ensure_named_sheet(wb, name: str, headers: list[str]):
    if name in wb.sheetnames:
        ws = wb[name]
        ws.delete_rows(1, ws.max_row)
    else:
        ws = wb.create_sheet(name)
    for c, h in enumerate(headers, start=1):
        ws.cell(1, c).value = h
        try:
            ws.column_dimensions[ws.cell(1, c).column_letter].width = 24 if c not in {7, 8, 10} else 50
        except Exception:
            pass
    try:
        ws.freeze_panes = "A2"
    except Exception:
        pass
    return ws


def unique_new_record_id(rec: dict[str, Any]) -> tuple[str, str, str, int]:
    return (str(rec.get("sheet") or ""), str(rec.get("cad") or ""), str(rec.get("reg_key") or ""), int(rec.get("row") or 0))


def apply_snt_update_to_sheet(
    wb_old,
    ws_old,
    ws_new,
    *,
    sheet_name: str,
    options: dict[str, bool],
    changes_ws,
    ambiguous_ws,
) -> dict[str, int]:
    header_row_old = find_probable_header_row(ws_old)
    header_row_new = find_probable_header_row(ws_new)
    system_headers = snt_update_system_headers(sheet_name)
    key_header = snt_update_key_header(sheet_name)
    cols = ensure_snt_update_columns(ws_old, system_headers, header_row_old)
    headers_old = header_map_for_row(ws_old, header_row_old)
    headers_new = header_map_for_row(ws_new, header_row_new)
    old_records = read_snt_update_records(ws_old, sheet_name, header_row_old)
    new_records = read_snt_update_records(ws_new, sheet_name, header_row_new)
    indexes = build_snt_new_indexes(new_records)
    used_new: set[tuple[str, str, str, int]] = set()
    stats = {"matched": 0, "unchanged": 0, "changed": 0, "owner_change": 0, "missing": 0, "new": 0, "ambiguous": 0}

    # helper mapping for new values by exact system header aliases
    def new_value(rec: dict[str, Any], header: str) -> Any:
        vals = rec.get("values") or {}
        if header in vals:
            return vals.get(header)
        # fallback by normalized name
        norm = normalize_text(header)
        for k, v in vals.items():
            if normalize_text(k) == norm:
                return v
        return ""

    def old_cell_value(row: int, header: str) -> Any:
        col = cols.get(header) or find_col_by_alias(headers_old, header)
        return ws_old.cell(row, col).value if col else ""

    for old_rec in old_records:
        row_idx = int(old_rec["row"])
        match, reason, variants = choose_snt_update_match(old_rec, indexes)
        status_col = cols[SNT_UPDATE_STATUS_HEADER]
        comment_col = cols[SNT_UPDATE_COMMENT_HEADER]
        plot = old_rec.get("plot") or normalized_cell_value(ws_old.cell(row_idx, cols.get(key_header, 0)).value if cols.get(key_header) else "")
        cad = old_rec.get("cad") or ""

        if match is None:
            if variants:
                stats["ambiguous"] += 1
                ws_old.cell(row_idx, status_col).value = "Неоднозначное совпадение"
                ws_old.cell(row_idx, comment_col).value = reason
                append_update_change(ambiguous_ws, [
                    datetime.now().strftime("%d.%m.%Y %H:%M:%S"), sheet_name, row_idx, plot, cad, reason,
                    "; ".join(f"{v.get('plot') or ''} / {v.get('cad') or ''} / {v.get('reg') or ''}" for v in variants[:10]),
                    "Строка не обновлена автоматически",
                ])
            else:
                stats["missing"] += 1
                if options.get("keep_missing", True):
                    ws_old.cell(row_idx, status_col).value = "Объект не найден в новом парсинге"
                    ws_old.cell(row_idx, comment_col).value = "Строка оставлена без изменений"
                    append_update_change(changes_ws, [
                        datetime.now().strftime("%d.%m.%Y %H:%M:%S"), sheet_name, row_idx, plot, cad, "Объект", "есть в старом", "нет в новом", "Объект не найден", "Строка не удалена",
                    ])
            continue

        stats["matched"] += 1
        used_new.add(unique_new_record_id(match))
        row_changed = False
        owner_change = False
        changes_count = 0

        if options.get("update_rosreestr_fields", True):
            for header in system_headers:
                col = cols.get(header)
                if not col:
                    continue
                before = ws_old.cell(row_idx, col).value
                after = new_value(match, header)
                # Do not overwrite user-like empty cells with nothing.
                if after is None:
                    after = ""
                if normalized_cell_value(before) != normalized_cell_value(after):
                    ws_old.cell(row_idx, col).value = after
                    row_changed = True
                    changes_count += 1
                    append_update_change(changes_ws, [
                        datetime.now().strftime("%d.%m.%Y %H:%M:%S"), sheet_name, row_idx, plot, cad, header, before, after, "Изменено", reason,
                    ])

        old_reg_key = str(old_rec.get("reg_key") or "").strip().upper()
        new_reg_key = str(match.get("reg_key") or "").strip().upper()
        if options.get("mark_owner_change", True):
            if old_reg_key and new_reg_key and old_reg_key != new_reg_key:
                owner_change = True
            # If old had a right number and the same cad exists but no exact right match, this is a possible ownership change.
            if old_reg_key and reason in {"Совпадение по кадастровому номеру", "Совпадение по КН, в новом файле несколько прав", "Совпадение по номеру участка"}:
                if old_reg_key != new_reg_key:
                    owner_change = True

        if owner_change:
            stats["owner_change"] += 1
            ws_old.cell(row_idx, status_col).value = "Возможная смена собственника"
            ws_old.cell(row_idx, comment_col).value = "Номер права изменился или не найден в новом парсинге. Пользовательские поля сохранены."
        elif row_changed:
            stats["changed"] += 1
            ws_old.cell(row_idx, status_col).value = "Обновлены сведения Росреестра"
            ws_old.cell(row_idx, comment_col).value = f"Изменено полей: {changes_count}. Пользовательские поля сохранены."
        else:
            stats["unchanged"] += 1
            ws_old.cell(row_idx, status_col).value = "Без изменений"
            ws_old.cell(row_idx, comment_col).value = ""

    if options.get("add_new_objects", True):
        existing_new_ids = set(used_new)
        # Anything not matched is appended as a new object/row.
        for rec in new_records:
            rid = unique_new_record_id(rec)
            if rid in existing_new_ids:
                continue
            # Avoid adding another right row when same cad+reg already existed indirectly.
            new_row = ws_old.max_row + 1
            try:
                if new_row > header_row_old + 1:
                    copy_row_style(ws_old, new_row - 1, new_row)
            except Exception:
                pass
            for header in system_headers:
                col = cols.get(header)
                if col:
                    ws_old.cell(new_row, col).value = new_value(rec, header)
            ws_old.cell(new_row, cols[SNT_UPDATE_STATUS_HEADER]).value = "Новый объект"
            ws_old.cell(new_row, cols[SNT_UPDATE_COMMENT_HEADER]).value = "Добавлен из нового парсинга. Пользовательские поля пустые."
            stats["new"] += 1
            append_update_change(changes_ws, [
                datetime.now().strftime("%d.%m.%Y %H:%M:%S"), sheet_name, new_row, rec.get("plot") or "", rec.get("cad") or "", "Объект", "", "добавлен", "Новый объект", "Добавлен из нового парсинга",
            ])

    return stats


def update_snt_registry_files(
    old_registry_path: Path,
    new_result_path: Path,
    output_path: Path,
    *,
    transfer_custom_columns: bool = True,
    update_rosreestr_fields: bool = True,
    mark_owner_change: bool = True,
    keep_missing: bool = True,
    add_new_objects: bool = True,
) -> dict[str, Any]:
    from openpyxl import load_workbook

    if not old_registry_path.exists():
        raise RuntimeError(f"Старый рабочий реестр не найден: {old_registry_path}")
    if not new_result_path.exists():
        raise RuntimeError(f"Новый итоговый файл не найден: {new_result_path}")

    wb_old = load_workbook(old_registry_path)
    wb_new = load_workbook(new_result_path, data_only=True)
    changes_ws = ensure_named_sheet(wb_old, "Изменения СНТ", SNT_UPDATE_CHANGE_HEADERS)
    ambiguous_ws = ensure_named_sheet(wb_old, "Неоднозначные СНТ", SNT_UPDATE_AMBIGUOUS_HEADERS)

    options = {
        "transfer_custom_columns": transfer_custom_columns,
        "update_rosreestr_fields": update_rosreestr_fields,
        "mark_owner_change": mark_owner_change,
        "keep_missing": keep_missing,
        "add_new_objects": add_new_objects,
    }

    sheet_pairs: list[tuple[str, Any, Any]] = []
    if "Земельные участки" in wb_new.sheetnames:
        if "Земельные участки" in wb_old.sheetnames:
            old_land = wb_old["Земельные участки"]
        else:
            # If old workbook has only a custom sheet, use active sheet as a working land registry and keep its name.
            old_land = wb_old.active
        sheet_pairs.append((old_land.title, old_land, wb_new["Земельные участки"]))
    else:
        raise RuntimeError("В новом итоговый файле нет листа «Земельные участки»")

    if "Здания" in wb_new.sheetnames:
        if "Здания" not in wb_old.sheetnames:
            ws = wb_old.create_sheet("Здания")
            for c, h in enumerate(SNT_BUILDING_HEADERS, start=1):
                ws.cell(1, c).value = h
        sheet_pairs.append(("Здания", wb_old["Здания"], wb_new["Здания"]))

    total_stats: dict[str, Any] = {
        "sheets": {},
        "old": str(old_registry_path),
        "new": str(new_result_path),
        "output": str(output_path),
    }
    for name, old_ws, new_ws in sheet_pairs:
        stats = apply_snt_update_to_sheet(
            wb_old,
            old_ws,
            new_ws,
            sheet_name=name,
            options=options,
            changes_ws=changes_ws,
            ambiguous_ws=ambiguous_ws,
        )
        total_stats["sheets"][name] = stats

    # If logs are empty except headers, keep them anyway: user needs audit sheets for update mode.
    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb_old.save(output_path)
    return total_stats

def valid_new_stable_release(manifest: Any, current_version_code: int) -> dict[str, Any] | None:
    """Only prompt for a newer, downloadable stable release."""
    if not isinstance(manifest, dict):
        return None
    if str(manifest.get("channel") or "stable").strip().lower() != "stable":
        return None
    try:
        latest_code = int(manifest.get("version_code") or 0)
    except (ValueError, TypeError):
        return None
    if latest_code <= current_version_code:
        return None
    download_url = str(manifest.get("download_url") or "").strip()
    checksum = str(manifest.get("sha256") or "").strip().lower()
    if not download_url.startswith("https://") or not re.fullmatch(r"[0-9a-f]{64}", checksum):
        return None
    return dict(manifest)


class App(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title(APP_TITLE)
        self.geometry("1400x900")
        self.minsize(1050, 680)

        self.base_dir = app_dir()
        self.config_path = self.base_dir / "config.json"
        self.cfg = sanitize_loaded_config(load_config(self.config_path))

        self.log_queue: queue.Queue[str] = queue.Queue()
        self.ready_event = threading.Event()
        self.pause_event = threading.Event()
        self.pause_event.set()
        self.stop_event = threading.Event()
        self.worker: ParserWorker | None = None
        self._prompted_close_task_id = 0

        self.vars: dict[str, tk.StringVar] = {}
        self.snt_vars: dict[str, tk.StringVar] = {}
        self.edit_menu: tk.Menu | None = None
        self._build_ui()
        self.protocol("WM_DELETE_WINDOW", self.on_close)
        self.refresh_action_buttons()
        self.after(200, self._drain_log_queue)
        # Automatic stable update check never blocks the main window.
        self.after(1000, self._check_update_after_launch)

    def _configure_ui_styles(self) -> None:
        """Local light theme, without additional dependencies."""
        style = ttk.Style(self)
        style.theme_use("clam")
        surface, ink, border = "#FFFFFF", "#1E293B", "#DCE3ED"
        page, muted, accent, soft = "#F4F6FA", "#64748B", "#2563EB", "#EAF1FF"
        self.configure(background=page)
        style.configure(".", font=("Segoe UI", 9), foreground=ink)
        style.configure("TFrame", background=surface)
        style.configure("TLabel", background=surface, foreground=ink)
        style.configure("Page.TFrame", background=page)
        style.configure("Page.TLabel", background=page, foreground=ink)
        style.configure("PageMuted.TLabel", background=page, foreground=muted)
        style.configure("Card.TFrame", background=surface, borderwidth=1, relief="solid",
                        bordercolor=border, lightcolor=border, darkcolor=border)
        style.configure("CardTitle.TLabel", background=surface, foreground=ink,
                        font=("Segoe UI", 11, "bold"))
        style.configure("CardMuted.TLabel", background=surface, foreground="#475569")
        style.configure("TSeparator", background=border)
        style.configure("TLabelframe", background=surface, bordercolor=border,
                        lightcolor=surface, darkcolor=surface, relief="solid", borderwidth=1)
        style.configure("TLabelframe.Label", background=surface, foreground="#334155",
                        font=("Segoe UI", 10, "bold"), padding=(5, 1))
        # Keep secondary buttons distinguishable on both white cards and the page background.
        button_border = "#A8B6C9"
        style.configure("TButton", background="#F8FAFC", foreground=ink, bordercolor=button_border,
                        lightcolor=button_border, darkcolor=button_border,
                        padding=(8, 3), relief="raised", borderwidth=1)
        button_edges = [("disabled", "#DCE3ED"), ("focus", accent), ("pressed", "#849BB9"),
                        ("active", "#91ACD1")]
        style.map("TButton", background=[("disabled", "#EDF0F5"), ("pressed", "#DCE7F4"), ("active", "#F3F7FF")],
                  foreground=[("disabled", "#8793A3")], bordercolor=button_edges,
                  lightcolor=button_edges, darkcolor=button_edges)
        style.configure("CardAction.TButton", background=soft, foreground="#1746A2",
                        bordercolor="#C5D7F8", lightcolor="#C5D7F8", darkcolor="#C5D7F8",
                        font=("Segoe UI", 9, "bold"), padding=(10, 5))
        style.map("CardAction.TButton", background=[("pressed", "#C6DAFA"), ("active", "#DCE9FF")])
        style.configure("Primary.TButton", background=accent, foreground=surface,
                        bordercolor=accent, lightcolor=accent, darkcolor=accent,
                        font=("Segoe UI", 9, "bold"))
        primary_edges = [("disabled", border), ("focus", "#173E99"), ("pressed", "#1E40AF"),
                         ("active", "#1D4ED8"), ("!disabled", accent)]
        style.map("Primary.TButton", background=[("disabled", "#EDF0F5"), ("pressed", "#1E40AF"), ("active", "#1D4ED8")],
                  foreground=[("disabled", "#8491A2"), ("!disabled", surface)],
                  bordercolor=primary_edges, lightcolor=primary_edges, darkcolor=primary_edges)
        style.configure("Section.TButton", anchor="w", padding=(8, 3))
        style.configure("Open.Section.TButton", background="#DCE9FF", foreground="#1746A2",
                        bordercolor="#DCE9FF", lightcolor="#DCE9FF", darkcolor="#DCE9FF",
                        font=("Segoe UI", 9, "bold"))
        style.map("Open.Section.TButton",
                  background=[("pressed", "#C6DAFA"), ("active", "#CFE1FF")])
        style.configure("Stop.TButton", foreground="#B93845")
        style.map("Stop.TButton", foreground=[("disabled", "#8793A3"), ("!disabled", "#B93845")])
        style.configure("TEntry", fieldbackground=surface, bordercolor=border, padding=(5, 2))
        style.configure("TCombobox", fieldbackground=surface, background="#F8FAFC",
                        bordercolor=border, padding=(5, 2), arrowsize=13)
        style.map("TCombobox", fieldbackground=[("disabled", "#F1F5F9"), ("readonly", surface)],
                  selectbackground=[("readonly", surface)], selectforeground=[("readonly", ink)])
        style.map("TEntry", fieldbackground=[("readonly", "#F1F5F9"), ("disabled", "#F1F5F9")],
                  bordercolor=[("focus", "#2563EB")])
        for kind in ("TCheckbutton", "TRadiobutton"):
            style.configure(kind, background=surface, foreground=ink, padding=(0, 3))
            style.map(kind, background=[("active", surface)], foreground=[("disabled", "#8793A3")])
        for orientation in ("Vertical", "Horizontal"):
            scrollbar_style = f"{orientation}.TScrollbar"
            style.configure(scrollbar_style, background=accent, troughcolor="#F1F5F9",
                            bordercolor="#F1F5F9", lightcolor=accent, darkcolor=accent,
                            arrowcolor=surface, arrowsize=12, gripcount=0)
            scrollbar_colors = [("disabled", "#CBD5E1"), ("pressed", "#1E40AF"),
                                ("active", "#1D4ED8")]
            style.map(scrollbar_style, background=scrollbar_colors,
                      lightcolor=scrollbar_colors, darkcolor=scrollbar_colors,
                      arrowcolor=[("disabled", "#64748B"), ("!disabled", surface)])
        style.configure("Sidebar.TFrame", background=surface)
        style.configure("Sidebar.TLabel", background=surface, foreground=muted,
                        font=("Segoe UI", 9, "bold"))
        style.configure("Brand.TLabel", background=surface, foreground=ink,
                        font=("Segoe UI", 12, "bold"))
        style.configure("Nav.TButton", background=surface, foreground="#475569", bordercolor=surface,
                        lightcolor=surface, darkcolor=surface, anchor="w", padding=(10, 7), relief="flat")
        style.map("Nav.TButton", background=[("active", "#F3F7FF"), ("pressed", soft)])
        style.configure("Selected.Nav.TButton", background=soft, foreground=accent,
                        bordercolor=soft, lightcolor=soft, darkcolor=soft,
                        font=("Segoe UI", 9, "bold"), relief="flat")
        style.map("Selected.Nav.TButton", background=[("active", "#CFE1FF"), ("pressed", "#C6DAFA")])
        # Replace clam's dotted focus ring on navigation and section controls
        # with a solid blue focus border; keyboard navigation stays available.
        def without_dotted_focus(elements):
            result = []
            for name, options in elements:
                options = dict(options)
                children = without_dotted_focus(options.get("children", []))
                if name.endswith(".focus"):
                    result.extend(children)
                else:
                    if "children" in options:
                        options["children"] = children
                    result.append((name, options))
            return result

        for name in ("Section.TButton", "Open.Section.TButton", "Nav.TButton", "Selected.Nav.TButton"):
            style.layout(name, without_dotted_focus(style.layout(name)))
            for option in ("bordercolor", "lightcolor", "darkcolor"):
                style.map(name, **{option: [("focus", "#2563EB")]})
            style.map(name, relief=[("focus", "solid")])

        self.option_add("*Text.background", surface)
        self.option_add("*Text.foreground", ink)
        self.option_add("*Text.selectBackground", soft)
        self.option_add("*Text.selectForeground", ink)
        self.option_add("*Text.highlightBackground", border)
        self.option_add("*Text.highlightColor", "#2563EB")
        self.option_add("*Text.highlightThickness", 1)
        self.option_add("*Text.relief", "flat")

    def _build_navigation(self) -> ttk.Frame:
        shell = ttk.Frame(self, style="Sidebar.TFrame")
        shell.pack(fill=tk.BOTH, expand=True)
        sidebar = ttk.Frame(shell, style="Sidebar.TFrame", padding=(10, 14, 10, 10), width=184)
        sidebar.pack(side=tk.LEFT, fill=tk.Y)
        sidebar.pack_propagate(False)
        ttk.Label(sidebar, text="Парсер\nРосреестра", style="Brand.TLabel").pack(anchor="w", padx=8, pady=(0, 14))
        self._nav_buttons = {}
        self._pages = []
        self._page_footers = {}
        self._parser_layouts = {}
        self._parser_logs = {}
        self._limit_rows = {}

        # Native Tk icons keep the sidebar compact without adding a GUI dependency.
        icon_patterns = {
            0: (".....##.....", "....#..#....", "...#....#...", "..#......#..", ".#........#.", "##........##", "..#......#..", "..#..##..#..", "..#..##..#..", "..#..##..#..", "..########..", "............"),
            1: ("..#######...", "..#.....##..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..########..", "............", "............"),
            2: ("............", "..#######...", ".......#....", "......#.....", ".....#......", "............", "......#.....", ".....#......", "....#.......", "...#######..", "............", "............"),
            3: ("............", ".#####.####.", ".#...#.#..#.", ".#...###..#.", ".#...#.#..#.", ".#...#.#..#.", ".#...#.#..#.", ".#####.####.", "............", "............", "............", "............"),
            4: ("..#######...", "..#.....##..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..########..", "............", "............"),
            5: ("....####....", "...#....#...", "..#......#..", ".........#..", ".......###..", "............", "..###.......", "..#.........", "..#......#..", "...#....#...", "....####....", "............"),
            6: ("............", ".#####.####.", ".#...#.#..#.", ".#...###..#.", ".#...#.#..#.", ".#...#.#..#.", ".#...#.#..#.", ".#####.####.", "............", "............", "............", "............"),
            7: ("....####....", "..##....##..", ".#........#.", ".#...##...#.", ".#........#.", ".#...##...#.", ".#....#...#.", ".#...##...#.", "..##....##..", "....####....", "............", "............"),
            8: ("..#######...", "..#.....##..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..#.####.#..", "..#......#..", "..########..", "............", "............"),
        }
        self._nav_icons = {}
        for index, pattern in icon_patterns.items():
            image = tk.PhotoImage(master=self, width=16, height=12)
            for y, line in enumerate(pattern):
                for x, pixel in enumerate(line):
                    if pixel == "#":
                        image.put("#64748B", (x, y))
            self._nav_icons[index] = image

        def nav(index: int, title: str, *, inset: bool = False) -> None:
            button = ttk.Button(sidebar, text=title, style="Nav.TButton",
                                image=self._nav_icons[index], compound=tk.LEFT,
                                command=lambda: self._select_tab(index))
            button.pack(fill=tk.X, padx=(10 if inset else 0, 0), pady=1)
            self._nav_buttons[index] = button

        def heading(title: str) -> None:
            ttk.Label(sidebar, text=title, style="Sidebar.TLabel").pack(anchor="w", padx=8, pady=(12, 3))

        nav(0, "Главная")
        heading("ОСС / МКД")
        nav(1, "Парсинг", inset=True)
        nav(2, "Сопоставление", inset=True)
        nav(3, "WIKI", inset=True)
        heading("СНТ / земли")
        nav(4, "Парсинг", inset=True)
        nav(5, "Актуализация", inset=True)
        nav(6, "WIKI", inset=True)
        heading("ГСК")
        nav(8, "Парсинг", inset=True)
        ttk.Separator(sidebar).pack(fill=tk.X, pady=(10, 6))
        nav(7, "О программе")
        ttk.Separator(shell, orient=tk.VERTICAL).pack(side=tk.LEFT, fill=tk.Y)
        workspace = ttk.Frame(shell, style="Page.TFrame")
        workspace.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        workspace.rowconfigure(0, weight=1)
        workspace.columnconfigure(0, weight=1)
        return workspace

    def _make_scrollable_tab(self, workspace: ttk.Frame, title: str, *, pinned: bool = False) -> ttk.Frame:
        """Independent scroll state per page, with optional fixed parser footer."""
        outer = ttk.Frame(workspace, style="Page.TFrame")
        self._pages.append(outer)
        if pinned:
            footer = ttk.Frame(outer, style="Page.TFrame", padding=(12, 3, 12, 5))
            footer.pack(side=tk.BOTTOM, fill=tk.BOTH, expand=True)
            ttk.Separator(outer).pack(side=tk.BOTTOM, fill=tk.X)

        viewport = ttk.Frame(outer, style="Page.TFrame")
        if pinned:
            viewport.configure(height=300)
            viewport.grid_propagate(False)
            viewport.pack(side=tk.TOP, fill=tk.X)
        else:
            viewport.pack(fill=tk.BOTH, expand=True)
        viewport.rowconfigure(0, weight=1)
        viewport.columnconfigure(0, weight=1)
        canvas = tk.Canvas(viewport, highlightthickness=0, background="#F4F6FA")
        scrollbar = ttk.Scrollbar(viewport, orient=tk.VERTICAL, command=canvas.yview)
        horizontal = ttk.Scrollbar(viewport, orient=tk.HORIZONTAL, command=canvas.xview)
        canvas.configure(yscrollcommand=scrollbar.set, xscrollcommand=horizontal.set)
        canvas.grid(row=0, column=0, sticky="nsew")
        scrollbar.grid(row=0, column=1, sticky="ns")
        content = ttk.Frame(canvas, style="Page.TFrame", padding=(14, 8, 14, 8))
        if pinned:
            self._page_footers[content] = footer
            self._parser_layouts[content] = (outer, canvas, footer, horizontal)
            outer.bind("<Configure>", self.adjust_log_heights, add="+")
        window_id = canvas.create_window((0, 0), window=content, anchor="nw")

        resize_pending = False

        def apply_content_size() -> None:
            nonlocal resize_pending
            resize_pending = False
            if not canvas.winfo_ismapped() or canvas.winfo_width() <= 1:
                return
            available = canvas.winfo_width()
            width = max(available, content.winfo_reqwidth())
            if int(float(canvas.itemcget(window_id, "width"))) != width:
                canvas.itemconfigure(window_id, width=width)
            region = (0, 0, width, max(content.winfo_reqheight(), canvas.winfo_height()))
            if tuple(map(int, canvas.cget("scrollregion").split())) != region:
                canvas.configure(scrollregion=region)
            if width > available and not horizontal.winfo_manager():
                horizontal.grid(row=1, column=0, sticky="ew")
            elif width <= available and horizontal.winfo_manager():
                horizontal.grid_remove()
                canvas.xview_moveto(0)
            if pinned:
                self.adjust_log_heights()

        def resize_content(_event=None) -> None:
            nonlocal resize_pending
            if not resize_pending:
                resize_pending = True
                self.after(20, apply_content_size)

        content.bind("<Configure>", resize_content)
        canvas.bind("<Configure>", resize_content)
        canvas.bind("<Map>", resize_content, add="+")
        if not hasattr(self, "_scrollable_canvases"):
            self._scrollable_canvases = []
        self._scrollable_canvases.append(canvas)
        self._install_global_mousewheel_scroll()
        canvas.bind("<Prior>", lambda _e: canvas.yview_scroll(-1, "pages"))
        canvas.bind("<Next>", lambda _e: canvas.yview_scroll(1, "pages"))
        return content

    def _make_settings_group(self, parent):
        group = ttk.Frame(parent)
        header = ttk.Frame(group)
        header.pack(fill=tk.X)
        header.columnconfigure(0, weight=1, uniform="section")
        header.columnconfigure(1, weight=1, uniform="section")
        body = ttk.Frame(group)
        return group, header, body

    def _make_titled_card(self, parent, title: str, *, padding=(8, 6)):
        """A continuous card border, with the heading above the existing form contents."""
        px, py = padding if isinstance(padding, tuple) else (padding, padding)
        card = ttk.Frame(parent, style="Card.TFrame", padding=(max(8, px), max(5, py)))
        ttk.Label(card, text=title, style="CardTitle.TLabel").pack(anchor="w", pady=(0, 5))
        content = ttk.Frame(card)
        content.pack(fill=tk.BOTH, expand=True)
        return card, content

    def _make_collapsible_section(self, group, title: str, *, visible: bool = False):
        """Keep all section buttons together; expand contents at full width below."""
        _, header, container = group
        idx = len(header.winfo_children())
        state = {"visible": bool(visible)}
        body, content = self._make_titled_card(container, title, padding=(8, 6))

        def refresh():
            toggle_btn.configure(text=("▾ " if state["visible"] else "▸ ") + title,
                                 style="Open.Section.TButton" if state["visible"] else "Section.TButton")
            if state["visible"]:
                if not container.winfo_manager():
                    container.pack(fill=tk.X)
                body.pack(fill=tk.X, pady=(4, 0))
            else:
                body.pack_forget()
                if not container.pack_slaves():
                    container.pack_forget()

        def toggle():
            state["visible"] = not state["visible"]
            refresh()
            self.adjust_log_heights()
            if state["visible"]:
                self.after(200, lambda: self._reveal_settings_section(body))

        toggle_btn = ttk.Button(header, text="", command=toggle, style="Section.TButton")
        toggle_btn.grid(row=idx // 2, column=idx % 2, sticky="ew", padx=(0, 3) if idx % 2 == 0 else (3, 0), pady=(2, 0))
        if not hasattr(self, "_section_buttons"):
            self._section_buttons = {}
        self._section_buttons[(header, title)] = toggle_btn
        toggle_btn._section_body = body
        refresh()
        return content, toggle

    def _select_tab(self, tab_index: int) -> None:
        if not 0 <= tab_index < len(self._pages):
            return
        previous = getattr(self, "_selected_page", None)
        if previous is not None:
            self._pages[previous].grid_remove()
            self._nav_buttons[previous].configure(style="Nav.TButton")
        self._pages[tab_index].grid(row=0, column=0, sticky="nsew")
        self._nav_buttons[tab_index].configure(style="Selected.Nav.TButton")
        self._selected_page = tab_index
        self.adjust_log_heights()

    def _find_scroll_canvas_under_pointer(self):
        """Возвращает прокручиваемый canvas той вкладки/области, над которой сейчас курсор."""
        canvases = list(getattr(self, "_scrollable_canvases", []))
        px = self.winfo_pointerx()
        py = self.winfo_pointery()
        for canvas in reversed(canvases):
            try:
                if not canvas.winfo_exists() or not canvas.winfo_ismapped():
                    continue
                x1 = canvas.winfo_rootx()
                y1 = canvas.winfo_rooty()
                x2 = x1 + canvas.winfo_width()
                y2 = y1 + canvas.winfo_height()
                if x1 <= px <= x2 and y1 <= py <= y2:
                    return canvas
            except Exception:
                continue
        return None

    def _install_global_mousewheel_scroll(self) -> None:
        """Колесо мыши прокручивает ту прокручиваемую вкладку, над которой находится курсор."""
        if getattr(self, "_global_mousewheel_scroll_installed", False):
            return
        self._global_mousewheel_scroll_installed = True

        def on_mousewheel(event):
            # Если курсор находится над многострочным логом/Wiki-текстом, даём ему прокручиваться самому.
            try:
                widget_class = str(event.widget.winfo_class()).lower()
                if widget_class == "text":
                    return None
            except Exception:
                pass
            canvas = self._find_scroll_canvas_under_pointer()
            if canvas is None:
                return None
            delta = getattr(event, "delta", 0)
            if not delta:
                return None
            units = int(-1 * (delta / 120))
            if units == 0:
                units = -1 if delta > 0 else 1
            canvas.yview_scroll(units, "units")
            return "break"

        def on_linux_scroll_up(event):
            try:
                widget_class = str(event.widget.winfo_class()).lower()
                if widget_class == "text":
                    return None
            except Exception:
                pass
            canvas = self._find_scroll_canvas_under_pointer()
            if canvas is None:
                return None
            canvas.yview_scroll(-3, "units")
            return "break"

        def on_linux_scroll_down(event):
            try:
                widget_class = str(event.widget.winfo_class()).lower()
                if widget_class == "text":
                    return None
            except Exception:
                pass
            canvas = self._find_scroll_canvas_under_pointer()
            if canvas is None:
                return None
            canvas.yview_scroll(3, "units")
            return "break"

        self.bind_all("<MouseWheel>", on_mousewheel, add="+")
        self.bind_all("<Button-4>", on_linux_scroll_up, add="+")
        self.bind_all("<Button-5>", on_linux_scroll_down, add="+")

    def _build_home_ui(self, frm: ttk.Frame) -> None:
        title = ttk.Label(frm, text="Что нужно сделать?", font=("Segoe UI", 16, "bold"))
        title.pack(anchor="w", pady=(0, 8))
        subtitle = ttk.Label(
            frm,
            text="Выберите задачу. Программа откроет нужную вкладку, а подробные настройки можно менять только при необходимости.",
            wraplength=760,
            foreground="#555555",
        )
        subtitle.pack(anchor="w", pady=(0, 14))

        cards = ttk.Frame(frm, style="Page.TFrame")
        cards.pack(fill=tk.X)
        cards.columnconfigure(0, weight=1, uniform="home_card")
        cards.columnconfigure(1, weight=1, uniform="home_card")

        def card(row: int, col: int, title_text: str, body_text: str, open_text: str, tab_index: int, wiki_index: int | None = None) -> None:
            box = ttk.Frame(cards, style="Card.TFrame", padding=(16, 13))
            box.grid(row=row, column=col, sticky="nsew", padx=(0 if col == 0 else 8, 8 if col == 0 else 0), pady=(0, 12))
            ttk.Label(box, text=title_text, style="CardTitle.TLabel", wraplength=350, justify="left").pack(anchor="w", pady=(0, 7))
            ttk.Label(box, text=body_text, style="CardMuted.TLabel", wraplength=350, justify="left").pack(anchor="w", pady=(0, 13))
            btns = ttk.Frame(box)
            btns.pack(side=tk.BOTTOM, fill=tk.X)
            ttk.Button(btns, text=open_text, style="CardAction.TButton", command=lambda: self._select_tab(tab_index)).pack(side=tk.LEFT, padx=(0, 8))
            if wiki_index is not None:
                ttk.Button(btns, text="Открыть WIKI", command=lambda: self._select_tab(wiki_index)).pack(side=tk.LEFT)

        card(0, 0, "ОСС / МКД — собрать реестр",
             "Для квартир, помещений и машино-мест. Укажите адрес до номера, диапазон или ручную очередь и запустите сбор.",
             "Открыть парсинг ОСС", 1, 3)
        card(0, 1, "ОСС / МКД — сопоставить реестры",
             "Переносит данные из старого Excel/Word-реестра в новый результат парсинга, только при безопасных совпадениях.",
             "Открыть сопоставление", 2, 3)
        card(1, 0, "СНТ / земли — собрать участки",
             "Для земельных участков СНТ/ДНТ/СТ/ДСК. По умолчанию используется быстрый поиск, сложные случаи можно перепроверить отдельно.",
             "Открыть парсинг СНТ", 4, 6)
        card(1, 1, "СНТ — актуализировать рабочий реестр",
             "Обновляет старый рабочий реестр по свежему итоговому файлу и сохраняет пользовательские колонки.",
             "Открыть актуализацию СНТ", 5, 6)
        card(2, 0, "ГСК — собрать гаражи и землю",
             "Экспериментальный тихий режим для гаражных кооперативов.",
             "Открыть парсинг ГСК", 8)

    def _normalize_pause_preset_value(self, value: Any) -> str:
        value = str(value or "Обычно")
        if value in {"Очень медленно", "Вручную"}:
            return "Пользовательский"
        if value not in SPEED_PRESET_VALUES:
            return "Обычно"
        return value

    def _initial_pause_preset_from_cfg(self, *, snt: bool = False) -> str:
        """Начальный пресет для UI: если значения совпадают с пресетом, показываем понятное имя."""
        prefix = "snt_" if snt else ""
        preset = self._normalize_pause_preset_value(self.cfg.get(prefix + "pause_preset", "Обычно"))
        if self.cfg.get(prefix + "quiet_api_mode") and preset == "Пользовательский":
            return preset
        try:
            lo = float(self.cfg.get(prefix + "pause_min_seconds", 3))
            hi = float(self.cfg.get(prefix + "pause_max_seconds", 7))
        except Exception:
            lo, hi = 3.0, 7.0
        for name, (preset_lo, preset_hi) in SPEED_PRESETS.items():
            if abs(lo - float(preset_lo)) < 0.001 and abs(hi - float(preset_hi)) < 0.001:
                return name
        return preset

    def _apply_speed_preset_to_vars(self, preset_var: tk.StringVar, var_map: dict[str, tk.StringVar]) -> None:
        preset = self._normalize_pause_preset_value(preset_var.get())
        if preset_var.get() != preset:
            preset_var.set(preset)
        if preset not in SPEED_PRESETS:
            return
        lo, hi = SPEED_PRESETS[preset]
        self._updating_speed_fields = True
        try:
            if "pause_min_seconds" in var_map:
                var_map["pause_min_seconds"].set(str(lo))
            if "pause_max_seconds" in var_map:
                var_map["pause_max_seconds"].set(str(hi))
        finally:
            self._updating_speed_fields = False

    def _preset_name_from_var_values(self, var_map: dict[str, tk.StringVar]) -> str:
        try:
            lo = float(var_map.get("pause_min_seconds", tk.StringVar(value="3")).get())
            hi = float(var_map.get("pause_max_seconds", tk.StringVar(value="7")).get())
        except Exception:
            return ""
        for name, (preset_lo, preset_hi) in SPEED_PRESETS.items():
            if abs(lo - float(preset_lo)) < 0.001 and abs(hi - float(preset_hi)) < 0.001:
                return name
        return ""

    def _refresh_speed_preset_from_values(self, preset_var: tk.StringVar, var_map: dict[str, tk.StringVar]) -> None:
        if preset_var.get() == "Пользовательский" and (("quiet_api_interval_seconds" in var_map and getattr(self, "quiet_api_var", None) and self.quiet_api_var.get()) or ("snt_quiet_api_interval_seconds" in var_map and getattr(self, "snt_quiet_api_var", None) and self.snt_quiet_api_var.get())):
            return
        name = self._preset_name_from_var_values(var_map)
        if name:
            self._updating_speed_fields = True
            try:
                preset_var.set(name)
            finally:
                self._updating_speed_fields = False

    def _mark_custom_speed_preset(self, preset_var: tk.StringVar, var_map: dict[str, tk.StringVar]) -> None:
        if getattr(self, "_updating_speed_fields", False) or getattr(self, "_speed_controls_initializing", False):
            return
        if preset_var.get() == "Пользовательский" and (("quiet_api_interval_seconds" in var_map and getattr(self, "quiet_api_var", None) and self.quiet_api_var.get()) or ("snt_quiet_api_interval_seconds" in var_map and getattr(self, "snt_quiet_api_var", None) and self.snt_quiet_api_var.get())):
            return
        name = self._preset_name_from_var_values(var_map)
        if name:
            if preset_var.get() != name:
                self._updating_speed_fields = True
                try:
                    preset_var.set(name)
                finally:
                    self._updating_speed_fields = False
            return
        if preset_var.get() in SPEED_PRESETS:
            preset_var.set("Пользовательский")

    def _bind_speed_controls(self, preset_var: tk.StringVar, var_map: dict[str, tk.StringVar]) -> None:
        self._speed_controls_initializing = True
        try:
            preset_var.set(self._initial_pause_preset_from_cfg(snt="snt_quiet_api_interval_seconds" in var_map))
            def on_preset_change(*_args) -> None:
                self._apply_speed_preset_to_vars(preset_var, var_map)
            preset_var.trace_add("write", on_preset_change)
            for key in ["pause_min_seconds", "pause_max_seconds", "retry_count", "retry_delay_seconds", "rate_limit_pause_seconds", "rate_limit_retry_count"]:
                if key in var_map:
                    var_map[key].trace_add("write", lambda *_args, pv=preset_var, vm=var_map: self._mark_custom_speed_preset(pv, vm))
            self._apply_speed_preset_to_vars(preset_var, var_map)
        finally:
            def finish_init() -> None:
                self._speed_controls_initializing = False
                self._refresh_speed_preset_from_values(preset_var, var_map)
            try:
                self.after_idle(finish_init)
            except Exception:
                finish_init()

    def _build_transport_switch(self, parent, *, snt: bool = False) -> None:
        """Shared compact selector; preserve separate configuration and validation."""
        prefix = "_snt_transport" if snt else "_transport"
        cfg_key = "snt_quiet_api_mode" if snt else "quiet_api_mode"
        selected = tk.BooleanVar(value=self.cfg.get(cfg_key) is True)
        setattr(self, "snt_quiet_api_var" if snt else "quiet_api_var", selected)
        buttons = {}
        setattr(self, prefix + "_buttons", buttons)
        select = self._select_snt_transport if snt else self._select_oss_transport
        row = ttk.Frame(parent, style="Card.TFrame", padding=(10, 7))
        row.pack(fill=tk.X, pady=(0, 6))
        ttk.Label(row, text="Способ работы",
                  style="CardTitle.TLabel").pack(anchor="w", pady=(0, 6))
        segment = tk.Frame(row, background="#FFFFFF")
        segment.pack(fill=tk.X)
        for col in (0, 1):
            segment.grid_columnconfigure(col, weight=1, uniform="transport_choice")
        for col, quiet in enumerate((True, False)):
            btn = tk.Button(segment, command=lambda q=quiet: select(q),
                            relief="flat", borderwidth=0, highlightthickness=1,
                            highlightcolor="#1D4ED8", padx=12, pady=6,
                            anchor="w", justify="left", font=("Segoe UI", 9), takefocus=True, cursor="hand2")
            btn.grid(row=0, column=col, sticky="nsew", padx=(0, 4) if col == 0 else (4, 0))
            btn.bind("<Return>", lambda _event, q=quiet: (select(q), "break")[1])
            btn.bind("<Left>", lambda _event: (select(True), buttons[True].focus_set(), "break")[-1])
            btn.bind("<Right>", lambda _event: (select(False), buttons[False].focus_set(), "break")[-1])
            buttons[quiet] = btn
        hint_var = tk.StringVar(value="")
        hint_label = ttk.Label(row, textvariable=hint_var, foreground="#555555", wraplength=680)
        hint_label.pack(anchor="w", fill=tk.X, pady=(6, 0))
        # A fixed text wrap avoids circular requested-width changes during resizing.
        setattr(self, prefix + "_hint_var", hint_var)
        setattr(self, prefix + "_hint_label", hint_label)
        (self._refresh_snt_transport_ui if snt else self._refresh_oss_transport_ui)()

    def _build_oss_transport_switch(self, parent) -> None:
        self._build_transport_switch(parent)

    def _transport_task_running(self) -> bool:
        worker = getattr(self, "worker", None)
        return bool(worker and worker.is_alive() and not getattr(worker, "idle", False))

    def _select_oss_transport(self, quiet: bool) -> None:
        if self._transport_task_running() or self.quiet_api_var.get() == quiet:
            return
        try:
            persist_oss_transport(self.config_path, quiet)
        except Exception as exc:
            messagebox.showerror(APP_TITLE, f"Не удалось сохранить режим парсинга: {exc}")
            return
        self.cfg = dict(self.cfg, quiet_api_mode=quiet)
        self.quiet_api_var.set(quiet)
        self._refresh_oss_transport_ui()
        self.update_progress_label()
        self.log("Выбран и сохранён режим: " + ("Тихий (API)" if quiet else "Визуальный (ручной)"))

    def _refresh_oss_transport_ui(self, *_args) -> None:
        if not hasattr(self, "_transport_buttons"):
            return
        selected = self.quiet_api_var.get()
        for quiet, btn in self._transport_buttons.items():
            active = quiet == selected
            heading = "Тихий (API)" if quiet else "Визуальный (ручной)"
            detail = "Запросы через API в авторизованной сессии" if quiet else "Поиск через видимый браузер"
            bg, fg = ("#EAF1FF", "#1746A2") if active else ("#FFFFFF", "#334155")
            btn.configure(text=("✓  " if active else "○  ") + heading + "\n     " + detail,
                          font=("Segoe UI", 9, "bold" if active else "normal"),
                          background=bg, foreground=fg, disabledforeground=fg,
                          activebackground="#DCE9FF" if active else "#F4F6FA",
                          activeforeground=fg, highlightbackground="#2563EB" if active else "#CBD5E1")
        if hasattr(self, "_visual_speed_frame"):
            frame = self._visual_speed_frame
            if selected and frame.winfo_manager():
                frame.pack_forget()
            elif not selected and not frame.winfo_manager():
                frame.pack(fill=tk.X)
        if hasattr(self, "_api_speed_frame"):
            frame = self._api_speed_frame
            if selected and not frame.winfo_manager():
                frame.pack(fill=tk.X, pady=(6, 0))
            elif not selected and frame.winfo_manager():
                frame.pack_forget()
        if selected:
            cfg = dict(self.cfg, quiet_api_mode=True)
            if hasattr(self, "parser_mode_var"):
                cfg["parser_mode"] = PARSER_MODES.get(self.parser_mode_var.get(), "oss")
            if hasattr(self, "oss_export_format_var"):
                cfg["oss_export_format"] = OSS_EXPORT_FORMATS.get(self.oss_export_format_var.get(), "burmistr")
            if hasattr(self, "include_unnumbered_var"):
                cfg["include_unnumbered_house_objects"] = self.include_unnumbered_var.get()
            if not quiet_api_enabled(cfg):
                hint = "Для выбранного формата или задачи тихий режим недоступен. Выберите визуальный режим."
                color = "#B45309"
            else:
                hint = ("Получение фактических долей в праве собственности.\n"
                        "При ограничении запросов возможны паузы, обычно до 10 минут.")
                color = "#555555"
        else:
            hint = ""
            color = "#555555"
        self._transport_hint_var.set(hint)
        self._transport_hint_label.configure(foreground=color)
        if hint:
            if not self._transport_hint_label.winfo_manager():
                self._transport_hint_label.pack(anchor="w", fill=tk.X, pady=(6, 0))
        else:
            self._transport_hint_label.pack_forget()

    def _build_snt_transport_switch(self, parent) -> None:
        self._build_transport_switch(parent, snt=True)

    def _select_snt_transport(self, quiet: bool) -> None:
        if self._transport_task_running() or self.snt_quiet_api_var.get() == quiet:
            return
        try:
            persist_oss_transport(self.config_path, quiet, snt=True)
        except Exception as exc:
            messagebox.showerror(APP_TITLE, f"Не удалось сохранить режим парсинга: {exc}")
            return
        self.cfg = dict(self.cfg, snt_quiet_api_mode=quiet)
        self.snt_quiet_api_var.set(quiet)
        self._refresh_snt_transport_ui()
        self.update_snt_progress_label()
        self.log("Выбран и сохранён режим СНТ: " + ("Тихий (API)" if quiet else "Визуальный (ручной)"))

    def _refresh_snt_transport_ui(self, *_args) -> None:
        if not hasattr(self, "_snt_transport_buttons"):
            return
        selected = self.snt_quiet_api_var.get()
        for quiet, btn in self._snt_transport_buttons.items():
            active = quiet == selected
            heading = "Тихий (API)" if quiet else "Визуальный (ручной)"
            detail = "Запросы через API в авторизованной сессии" if quiet else "Поиск через видимый браузер"
            bg, fg = ("#EAF1FF", "#1746A2") if active else ("#FFFFFF", "#334155")
            btn.configure(text=("✓  " if active else "○  ") + heading + "\n     " + detail,
                          font=("Segoe UI", 9, "bold" if active else "normal"),
                          background=bg, foreground=fg, disabledforeground=fg,
                          activebackground="#DCE9FF" if active else "#F4F6FA",
                          activeforeground=fg, highlightbackground="#2563EB" if active else "#CBD5E1")
        if hasattr(self, "_snt_visual_speed_frame"):
            frame = self._snt_visual_speed_frame
            if selected and frame.winfo_manager():
                frame.pack_forget()
            elif not selected and not frame.winfo_manager():
                frame.pack(fill=tk.X)
        if hasattr(self, "_snt_api_speed_frame"):
            frame = self._snt_api_speed_frame
            if selected and not frame.winfo_manager():
                frame.pack(fill=tk.X, pady=(6, 0))
            elif not selected and frame.winfo_manager():
                frame.pack_forget()
        if selected:
            hint = "При ограничении запросов возможны паузы, обычно до 10 минут."
            color = "#555555"
        else:
            hint = ""
            color = "#555555"
        self._snt_transport_hint_var.set(hint)
        self._snt_transport_hint_label.configure(foreground=color)
        if hint:
            if not self._snt_transport_hint_label.winfo_manager():
                self._snt_transport_hint_label.pack(anchor="w", fill=tk.X, pady=(6, 0))
        else:
            self._snt_transport_hint_label.pack_forget()

    def _refresh_oss_mode_ui(self, *_args) -> None:
        mode_label = getattr(self, "parser_mode_var", tk.StringVar(value="Реестр для ОСС")).get()
        show_format = mode_label in {"Реестр для ОСС", "Реестр по списку кадастровых номеров"}
        if hasattr(self, "oss_format_label") and hasattr(self, "oss_format_combo"):
            if show_format:
                self.oss_format_label.grid()
                self.oss_format_combo.grid()
            else:
                self.oss_format_label.grid_remove()
                self.oss_format_combo.grid_remove()
        hint = ""
        if mode_label == "Реестр для ОСС":
            hint = "Реестр собственников для ОСС."
        elif mode_label == "Реестр по списку кадастровых номеров":
            hint = "Для домов, где Росреестр плохо ищет по адресу: Excel с колонками квартира/помещение и кадастровый номер. Формат выгрузки можно выбрать Burmistr или Roskvartal."
        elif mode_label == "Полные сведения по объектам":
            hint = "Подробный рабочий Excel по карточкам Росреестра. Не привязан к Burmistr/Roskvartal."
        elif mode_label == "Реестр кадастровых номеров":
            hint = "Быстрый сбор кадастровых номеров и основных сведений."
        is_cad_queue = mode_label == "Реестр по списку кадастровых номеров"
        disabled_in_cad_queue = [
            "start_flat_entry",
            "end_flat_entry",
            "extra_unit_numbers_entry",
            "manual_unit_numbers_entry",
            "manual_unit_file_path_entry",
            "search_numbered_check",
            "try_variants_check",
            "include_unnumbered_check",
        ]
        for attr in disabled_in_cad_queue:
            widget = getattr(self, attr, None)
            if widget is not None:
                try:
                    widget.configure(state="disabled" if is_cad_queue else "normal")
                except Exception:
                    pass

        browse_buttons = getattr(self, "_browse_buttons", {})
        for key in ["manual_unit_file_path"]:
            btn = browse_buttons.get(key) if isinstance(browse_buttons, dict) else None
            if btn is not None:
                try:
                    btn.configure(state="disabled" if is_cad_queue else "normal")
                except Exception:
                    pass

        if hasattr(self, "cad_queue_mode_button"):
            try:
                self.cad_queue_mode_button.configure(state="disabled" if is_cad_queue else "normal")
            except Exception:
                pass
        if hasattr(self, "cad_queue_disable_button"):
            try:
                self.cad_queue_disable_button.configure(state="normal" if is_cad_queue else "disabled")
            except Exception:
                pass

        if hasattr(self, "cad_queue_status_var"):
            if is_cad_queue:
                self.cad_queue_status_var.set(
                    "Активен режим списка КН: обычный диапазон квартир, ручная очередь и поиск без номеров не используются. "
                    "Проверьте файл списка КН, выберите итоговый Excel и нажмите «Старт». "
                    "Адрес до номера не ограничивает поиск по КН и может отличаться от адреса карточки."
                )
            else:
                self.cad_queue_status_var.set(
                    "Для домов с кривой выдачей по адресу: выберите Excel/TXT со списком КН, нажмите «Проверить файл списка КН» "
                    "или «Включить режим списка КН», затем нажмите «Старт»."
                )

        if hasattr(self, "parser_mode_hint_var"):
            self.parser_mode_hint_var.set(hint)
        self._refresh_oss_transport_ui()

    def _add_labeled_entry(self, parent, row: int, label: str, key: str, *, var_map: dict[str, tk.StringVar], width: int = 60, browse: str | None = None, browse_func: Callable[[str, str], None] | None = None, readonly: bool = False) -> ttk.Entry:
        ttk.Label(parent, text=label).grid(row=row, column=0, sticky="w", padx=(0, 8), pady=2)
        var = var_map.get(key)
        if var is None:
            var = tk.StringVar(value=str(self.cfg.get(key, "")))
            var_map[key] = var
        entry = ttk.Entry(parent, textvariable=var, width=width, state="readonly" if readonly else "normal")
        entry.grid(row=row, column=1, sticky="nsew" if browse else "ew", pady=2)
        self.bind_editable_widget(entry)
        if browse:
            func = browse_func or self._browse
            btn = ttk.Button(parent, text="Выбрать…", command=lambda: func(key, browse))
            btn.grid(row=row, column=2, sticky="nsw", padx=6, pady=2)
            if not hasattr(self, "_browse_buttons"):
                self._browse_buttons = {}
            self._browse_buttons[key] = btn
        return entry

    def _add_number_range(self, parent, row: int, label: str, start_key: str, end_key: str,
                          *, var_map: dict[str, tk.StringVar], defaults: tuple[str, str] = ("1", "100")):
        """Two numeric entries on one line; preserve original config keys."""
        ttk.Label(parent, text=label).grid(row=row, column=0, sticky="w", padx=(0, 8), pady=2)
        fields = ttk.Frame(parent)
        fields.grid(row=row, column=1, sticky="w", pady=2)
        entries = []
        for caption, key, default in zip(("С", "По"), (start_key, end_key), defaults):
            if key not in var_map:
                var_map[key] = tk.StringVar(value=str(self.cfg.get(key, default)))
            ttk.Label(fields, text=caption).pack(side=tk.LEFT, padx=(0, 4))
            entry = ttk.Entry(fields, textvariable=var_map[key], width=10)
            entry.pack(side=tk.LEFT, padx=(0, 14))
            self.bind_editable_widget(entry)
            entries.append(entry)
        return tuple(entries)

    def _add_inline_preset(self, range_entry, variable, values) -> None:
        row = range_entry.master
        ttk.Label(row, text="Скорость:").pack(side=tk.LEFT, padx=(8, 4))
        ttk.Combobox(row, textvariable=variable, values=values, width=15,
                     state="readonly").pack(side=tk.LEFT)

    def _build_ui(self) -> None:
        self._configure_ui_styles()
        workspace = self._build_navigation()
        # Stable page indices preserve all existing home-card navigation.
        home_tab = self._make_scrollable_tab(workspace, "Главная")
        parser_tab = self._make_scrollable_tab(workspace, "ОСС / МКД — парсинг", pinned=True)
        match_tab = self._make_scrollable_tab(workspace, "ОСС / МКД — сопоставление")
        wiki_oss_tab = self._make_scrollable_tab(workspace, "WIKI ОСС")
        snt_tab = self._make_scrollable_tab(workspace, "СНТ / земли — парсинг", pinned=True)
        snt_update_tab = self._make_scrollable_tab(workspace, "СНТ — актуализация")
        wiki_snt_tab = self._make_scrollable_tab(workspace, "WIKI СНТ")
        about_tab = self._make_scrollable_tab(workspace, "О программе")
        gsk_tab = self._make_scrollable_tab(workspace, "ГСК — парсинг", pinned=True)
        self.bind("<Configure>", self.adjust_log_heights, add="+")
        self._build_home_ui(home_tab)

        frm = parser_tab
        title = ttk.Label(frm, text="ОСС / МКД — парсинг", font=("Segoe UI", 18, "bold"))
        title.pack(anchor="w", pady=(0, 4))
        self._build_oss_transport_switch(frm)
        profile_card, profile_bar = self._make_titled_card(frm, "Профиль", padding=(6, 3))
        profile_card.pack(fill=tk.X, pady=(0, 4))

        profile_row = ttk.Frame(profile_bar)
        profile_row.pack(fill=tk.X)
        self.profile_var = tk.StringVar(value="")
        self.profile_combo = ttk.Combobox(profile_row, textvariable=self.profile_var, width=22, state="readonly")
        self.profile_combo.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=(0, 6))
        profile_actions = ttk.Frame(profile_row)
        profile_actions.pack(side=tk.RIGHT, fill=tk.Y)
        for caption, command in (
            ("Загрузить", self.load_profile), ("Сохранить как…", self.save_profile),
            ("Обновить", self.refresh_profiles), ("Удалить", self.delete_profile),
            ("Папка профилей", self.open_profiles_folder), ("Папка прогресса", self.open_state_folder),
        ):
            ttk.Button(profile_actions, text=caption, command=command).pack(side=tk.LEFT, fill=tk.Y, padx=(4, 0))
        self.refresh_profiles()

        main_card, main_box = self._make_titled_card(frm, "Основные поля", padding=(6, 3))
        main_card.pack(fill=tk.X, pady=(0, 4))
        main_grid = ttk.Frame(main_box)
        main_grid.pack(fill=tk.X)
        main_grid.columnconfigure(1, weight=1)

        self.address_prefix_entry = self._add_labeled_entry(main_grid, 0, "Адрес до номера", "address_prefix", var_map=self.vars)
        self.start_flat_entry, self.end_flat_entry = self._add_number_range(main_grid, 1, "Диапазон квартир/объектов", "start_flat", "end_flat", var_map=self.vars)
        self.extra_unit_numbers_entry = self._add_labeled_entry(main_grid, 3, "Доп. номера к диапазону: 9А, 15Б, 27/1", "extra_unit_numbers", var_map=self.vars)
        self.manual_unit_numbers_entry = self._add_labeled_entry(main_grid, 4, "Ручная очередь помещений: 1, 2, 3А", "manual_unit_numbers", var_map=self.vars)
        self.manual_unit_file_path_entry = self._add_labeled_entry(main_grid, 5, "Файл ручной очереди: txt / Excel / Word", "manual_unit_file_path", var_map=self.vars, browse="file")
        self._add_labeled_entry(main_grid, 6, "Итоговый Excel", "output_path", var_map=self.vars, browse="save")

        mode_row = ttk.Frame(main_grid)
        mode_row.grid(row=7, column=1, columnspan=2, sticky="w", pady=2)
        ttk.Label(main_grid, text="Режим парсинга").grid(row=7, column=0, sticky="w", padx=(0, 8), pady=2)
        parser_mode_value = str(self.cfg.get("parser_mode") or ("cadastral" if self.cfg.get("collect_cadastral_only") else "oss"))
        if parser_mode_value in {"snt", "cad_queue"}:
            parser_mode_value = "oss"
        self.parser_mode_var = tk.StringVar(value=PARSER_MODE_LABELS.get(parser_mode_value, "Реестр для ОСС"))
        parser_mode_combo = ttk.Combobox(
            mode_row,
            textvariable=self.parser_mode_var,
            values=["Реестр для ОСС", "Реестр по списку кадастровых номеров", "Полные сведения по объектам", "Реестр кадастровых номеров"],
            state="readonly",
            width=32,
        )
        parser_mode_combo.grid(row=0, column=0, sticky="w")

        self.oss_format_label = ttk.Label(mode_row, text="Формат ОСС")
        self.oss_format_label.grid(row=0, column=1, sticky="w", padx=(12, 5))
        oss_format_value = str(self.cfg.get("oss_export_format") or "burmistr")
        self.oss_export_format_var = tk.StringVar(value=OSS_EXPORT_FORMAT_LABELS.get(oss_format_value, "Burmistr"))
        self.oss_format_combo = ttk.Combobox(
            mode_row,
            textvariable=self.oss_export_format_var,
            values=["Burmistr", "Roskvartal"],
            state="readonly",
            width=16,
        )
        self.oss_format_combo.grid(row=0, column=2, sticky="w")

        self.parser_mode_hint_var = tk.StringVar(value="")
        ttk.Label(main_grid, textvariable=self.parser_mode_hint_var, foreground="#555555", wraplength=580).grid(row=8, column=1, columnspan=3, sticky="w", pady=(0, 4))
        self.parser_mode_var.trace_add("write", self._refresh_oss_mode_ui)


        settings_group = self._make_settings_group(frm)
        cad_queue_section, _toggle_cad_queue = self._make_collapsible_section(settings_group, "Парсинг по готовому списку кадастровых номеров", visible=False)
        cad_queue_card, cad_queue_box = self._make_titled_card(cad_queue_section, "Excel/TXT со списком КН", padding=(8, 6))
        cad_queue_card.pack(fill=tk.X, pady=(0, 8))
        cad_queue_grid = ttk.Frame(cad_queue_box)
        cad_queue_grid.pack(fill=tk.X)
        cad_queue_grid.columnconfigure(1, weight=1)

        ttk.Label(cad_queue_grid, text="Файл списка КН").grid(row=0, column=0, sticky="w", padx=(0, 8), pady=4)
        cad_queue_var = self.vars.get("cadastral_queue_file_path")
        if cad_queue_var is None:
            cad_queue_var = tk.StringVar(value=str(self.cfg.get("cadastral_queue_file_path", "")))
            self.vars["cadastral_queue_file_path"] = cad_queue_var
        self.cadastral_queue_file_entry = ttk.Entry(cad_queue_grid, textvariable=cad_queue_var, width=56)
        self.cadastral_queue_file_entry.grid(row=0, column=1, sticky="nsew", pady=4)
        self.bind_editable_widget(self.cadastral_queue_file_entry)
        ttk.Button(cad_queue_grid, text="Выбрать…", command=lambda: self._browse("cadastral_queue_file_path", "file")).grid(row=0, column=2, sticky="nsw", padx=(6, 6), pady=4)
        cad_queue_actions = ttk.Frame(cad_queue_grid)
        cad_queue_actions.grid(row=1, column=0, columnspan=4, sticky="w", pady=(0, 3))
        ttk.Button(cad_queue_actions, text="Проверить файл списка КН", command=self.preview_cadastral_queue_file).pack(side=tk.LEFT, padx=(0, 6))
        self.cad_queue_mode_button = ttk.Button(cad_queue_actions, text="Включить режим списка КН", command=self.enable_cadastral_queue_mode_from_ui)
        self.cad_queue_mode_button.pack(side=tk.LEFT, padx=(0, 6))
        self.cad_queue_disable_button = ttk.Button(cad_queue_actions, text="Выключить режим КН", command=self.disable_cadastral_queue_mode_from_ui)
        self.cad_queue_disable_button.pack(side=tk.LEFT)

        self.cad_queue_status_var = tk.StringVar(value="")
        ttk.Label(
            cad_queue_grid,
            textvariable=self.cad_queue_status_var,
            foreground="#555555",
            wraplength=740,
        ).grid(row=2, column=0, columnspan=4, sticky="w", pady=(0, 4))

        advanced, _toggle_advanced = self._make_collapsible_section(settings_group, "Расширенные настройки парсинга ОСС", visible=False)
        advanced_grid = ttk.Frame(advanced)
        advanced_grid.pack(fill=tk.X)
        advanced_grid.columnconfigure(0, weight=1)
        advanced_grid.columnconfigure(1, weight=1)

        self.search_numbered_var = tk.BooleanVar(value=bool(self.cfg.get("search_numbered_units", True)))
        self.search_numbered_check = ttk.Checkbutton(advanced_grid, text="Искать квартиры/помещения по диапазону номеров", variable=self.search_numbered_var)
        self.search_numbered_check.grid(row=0, column=0, sticky="w", pady=2)
        self.try_variants_var = tk.BooleanVar(value=bool(self.cfg.get("try_address_variants", False)))
        self.try_variants_check = ttk.Checkbutton(advanced_grid, text="Пробовать варианты номера (кв / квартира / пом. / помещение / №)", variable=self.try_variants_var)
        self.try_variants_check.grid(row=1, column=0, sticky="w", pady=2)
        self.strict_street_var = tk.BooleanVar(value=bool(self.cfg.get("strict_street_match", False)))
        ttk.Checkbutton(advanced_grid, text="Точное совпадение названия улицы", variable=self.strict_street_var).grid(row=2, column=0, sticky="w", pady=2)
        self.strict_house_var = tk.BooleanVar(value=bool(self.cfg.get("strict_house_match", True)))
        ttk.Checkbutton(advanced_grid, text="Точное совпадение номера дома", variable=self.strict_house_var).grid(row=3, column=0, sticky="w", pady=2)
        self.include_unnumbered_var = tk.BooleanVar(value=bool(self.cfg.get("include_unnumbered_house_objects", False)))
        self.include_unnumbered_check = ttk.Checkbutton(advanced_grid, text="Искать помещения без номеров", variable=self.include_unnumbered_var)
        self.include_unnumbered_check.grid(row=4, column=0, sticky="w", pady=2)

        self.auto_output_filename_var = tk.BooleanVar(value=bool(self.cfg.get("auto_output_filename", True)))
        ttk.Checkbutton(advanced_grid, text="Автоимя итогового файла по адресу дома", variable=self.auto_output_filename_var).grid(row=0, column=1, sticky="w", padx=(30, 0), pady=2)
        self.resume_enabled_var = tk.BooleanVar(value=bool(self.cfg.get("resume_enabled", True)))
        ttk.Checkbutton(advanced_grid, text="Продолжение с места", variable=self.resume_enabled_var).grid(row=1, column=1, sticky="w", padx=(30, 0), pady=2)
        self.skip_done_units_var = tk.BooleanVar(value=bool(self.cfg.get("skip_done_units", True)))
        ttk.Checkbutton(advanced_grid, text="Пропускать уже обработанные номера помещений", variable=self.skip_done_units_var).grid(row=2, column=1, sticky="w", padx=(30, 0), pady=2)
        self.skip_done_cadastrals_var = tk.BooleanVar(value=bool(self.cfg.get("skip_done_cadastrals", True)))
        ttk.Checkbutton(advanced_grid, text="Пропускать уже найденные кадастровые номера", variable=self.skip_done_cadastrals_var).grid(row=3, column=1, sticky="w", padx=(30, 0), pady=2)

        service, _toggle_service = self._make_collapsible_section(settings_group, "Служебные настройки ОСС", visible=False)
        service_grid = ttk.Frame(service)
        service_grid.pack(fill=tk.X)
        service_grid.columnconfigure(1, weight=1)
        self._add_labeled_entry(service_grid, 0, "Шаблон Excel", "template_path", var_map=self.vars, browse="file")
        self._add_labeled_entry(service_grid, 1, "Папка браузерного профиля", "browser_profile_dir", var_map=self.vars, browse="dir")
        self._add_labeled_entry(service_grid, 2, "Браузер", "browser_channel", var_map=self.vars, width=20)
        self._add_labeled_entry(service_grid, 3, "Адрес сервиса Росреестра", "service_url", var_map=self.vars)
        ttk.Label(service_grid, text="Служебный файл прогресса").grid(row=4, column=0, sticky="w", padx=(0, 8), pady=4)
        self.progress_path_var = tk.StringVar(value="")
        progress_entry = ttk.Entry(service_grid, textvariable=self.progress_path_var, state="readonly")
        progress_entry.grid(row=4, column=1, sticky="ew", pady=4)

        self.pause_preset_var = tk.StringVar(value=self._initial_pause_preset_from_cfg())
        self._add_inline_preset(self.start_flat_entry, self.pause_preset_var, SPEED_PRESET_VALUES)

        settings_group[0].pack(fill=tk.X, pady=(3, 0))
        manual_speed, _toggle_speed = self._make_collapsible_section(settings_group, "Ручные настройки скорости", visible=False)
        speed_grid = self._visual_speed_frame = ttk.Frame(manual_speed)
        speed_grid.pack(fill=tk.X)
        option_fields = [
            ("Мин. задержка, сек", "pause_min_seconds"),
            ("Макс. задержка, сек", "pause_max_seconds"),
            ("Повторов при ошибке", "retry_count"),
            ("Пауза перед повтором, сек", "retry_delay_seconds"),
            ("Пауза при ограничении, сек", "rate_limit_pause_seconds"),
            ("Повторов после ограничения", "rate_limit_retry_count"),
            ("Техническое замедление браузера, мс", "slow_mo_ms"),
            ("Страниц при поиске без номера", "unnumbered_max_pages"),
        ]
        for idx, (label, key) in enumerate(option_fields):
            row = idx // 2
            col = (idx % 2) * 2
            ttk.Label(speed_grid, text=label).grid(row=row, column=col, padx=(0, 4), pady=3, sticky="w")
            var = tk.StringVar(value=str(self.cfg.get(key, "")))
            self.vars[key] = var
            opt_entry = ttk.Entry(speed_grid, textvariable=var, width=8)
            opt_entry.grid(row=row, column=col + 1, padx=(0, 14), pady=3, sticky="w")
            self.bind_editable_widget(opt_entry)
        self._api_speed_frame, api_speed = self._make_titled_card(manual_speed, "Только тихий режим API", padding=(8, 4))
        ttk.Label(api_speed, text="Интервал после ответа: Быстро 2 / Обычно 3 / Медленно 5 сек.").grid(row=0, column=0, columnspan=2, sticky="w")
        for idx, (label, key) in enumerate([
            ("Интервал API, сек (только Пользовательский; от 2)", "quiet_api_interval_seconds"),
            ("Первое ожидание лимита, сек (от 600)", "quiet_limit_initial_seconds"),
            ("Последующие ожидания лимита, сек (от 120)", "quiet_limit_repeat_seconds"),
        ], start=1):
            ttk.Label(api_speed, text=label).grid(row=idx, column=0, sticky="w", padx=(0, 8), pady=2)
            var = tk.StringVar(value=str(self.cfg.get(key, DEFAULT_CONFIG[key])))
            self.vars[key] = var
            entry = ttk.Entry(api_speed, textvariable=var, width=8)
            entry.grid(row=idx, column=1, sticky="w", pady=2)
            self.bind_editable_widget(entry)
        ttk.Label(api_speed, text="При ограничении запросов парсинг автоматически возобновляется после ожидания.").grid(row=4, column=0, columnspan=2, sticky="w")
        self._bind_speed_controls(self.pause_preset_var, self.vars)
        for var in (self.pause_preset_var, self.oss_export_format_var, self.include_unnumbered_var,
                    self.vars["quiet_api_interval_seconds"], self.vars["quiet_limit_initial_seconds"],
                    self.vars["quiet_limit_repeat_seconds"]):
            var.trace_add("write", self._refresh_oss_transport_ui)
        self._refresh_oss_mode_ui()

        buttons = ttk.Frame(frm)
        buttons.pack(fill=tk.X, pady=(6, 2))

        row2 = ttk.Frame(buttons)
        row2.pack(fill=tk.X, pady=(0, 5))
        ttk.Button(row2, text="Сохранить настройки", command=self.save_settings).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(row2, text="Предпросмотр", command=self.show_preview).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(row2, text="Проверить Excel", command=self.validate_excel_from_ui).pack(side=tk.LEFT, padx=(0, 8))

        ttk.Button(row2, text="Сбросить прогресс", command=self.reset_progress_from_ui).pack(side=tk.LEFT, padx=(0, 6))
        ttk.Button(row2, text="Обновить путь прогресса", command=self.update_progress_label).pack(side=tk.LEFT, padx=(0, 6))
        ttk.Button(row2, text="Папка результата", command=self.open_output_folder).pack(side=tk.LEFT)

        note = ttk.Label(
            frm,
            text=(
                "Логин, пароль, SMS и капча — только в браузере. После входа/капчи нажмите «Продолжить»."
            ),
            foreground="#555555",
        )
        note.pack(anchor="w", pady=(0, 3))

        footer = self._page_footers[frm]
        self._build_parser_action_bar(footer, "", "Старт", self.start_worker)
        self.log_text = self._build_parser_log_panel(footer, "Лог ОСС", "oss")

        self._build_snt_ui(snt_tab)
        self._build_gsk_ui(gsk_tab)
        self._build_snt_update_ui(snt_update_tab)
        self._build_match_ui(match_tab)
        self._build_about_ui(about_tab)
        self._build_wiki_ui(wiki_oss_tab, title_text="WIKI ОСС / МКД", wiki_filename="wiki_oss.md", prefix="wiki_oss")
        self._build_wiki_ui(wiki_snt_tab, title_text="WIKI СНТ / земли", wiki_filename="wiki_snt.md", prefix="wiki_snt")
        # Only direct page labels use the workspace background; form labels stay on white cards.
        for page_content in (home_tab, parser_tab, match_tab, wiki_oss_tab, snt_tab,
                             snt_update_tab, wiki_snt_tab, about_tab, gsk_tab):
            for child in page_content.winfo_children():
                if isinstance(child, ttk.Label):
                    child.configure(style="Page.TLabel")
        self.update_progress_label()
        self.update_snt_progress_label()

        self._select_tab(0)
        self.log("Готово. Проверьте настройки и нажмите «Старт».")

    def adjust_log_heights(self, _event=None) -> None:
        """Coalesce resize events; allocate spare height to the parser log."""
        if _event is not None and _event.widget is not self and not any(
            _event.widget is layout[0] for layout in self._parser_layouts.values()
        ):
            return
        if getattr(self, "_log_layout_pending", False):
            return
        self._log_layout_pending = True
        # Wait until Tk has propagated requested sizes; an idle callback can
        # see stale geometry and oscillate while the text widget is resizing.
        self.after(40, self._fit_parser_logs)

    def _fit_parser_logs(self) -> None:
        self._log_layout_pending = False
        for content, (outer, canvas, footer, horizontal) in self._parser_layouts.items():
            widget = self._parser_logs.get(footer)
            if widget is None or not outer.winfo_ismapped() or outer.winfo_height() <= 1:
                continue
            minimum = 3 if outer.winfo_height() < 740 else 5
            if int(widget.cget("height")) != minimum:
                widget.configure(height=minimum)
                # Recalculate after the footer's requested size has propagated.
                self.adjust_log_heights()
                continue
            hbar = horizontal.winfo_reqheight() if horizontal.winfo_manager() else 0
            # The footer expands into all unused space. Its requested height is only
            # the minimum; do not derive it from its actual expanded geometry.
            viewport = canvas.master
            reserve = footer.winfo_reqheight() + 2
            limit = max(1, outer.winfo_height() - reserve)
            target = min(content.winfo_reqheight() + hbar, limit)
            if widget._expanded_log:
                # Explicit expansion must increase the log relative to its
                # automatic size, even if the form already fits comfortably.
                target = min(target, max(80, target // 2))
            target = max(1, target)
            if int(viewport.cget("height")) != target:
                viewport.configure(height=target)
        if hasattr(self, "match_log"):
            height = max(6, min(14, (self.winfo_height() - 480) // 45))
            if int(self.match_log.cget("height")) != height:
                self.match_log.configure(height=height)

    def _reveal_settings_section(self, body) -> None:
        """Reveal a newly opened block, scrolling only when it would be cut off."""
        content = body
        while content is not None and content not in self._parser_layouts:
            content = getattr(content, "master", None)
        if content is None or not body.winfo_ismapped():
            return
        _, canvas, _, _ = self._parser_layouts[content]
        view_top = canvas.canvasy(0)
        top = view_top + body.winfo_rooty() - canvas.winfo_rooty()
        bottom = top + max(body.winfo_height(), body.winfo_reqheight())
        height = canvas.winfo_height()
        if top < view_top or bottom > view_top + height - 4:
            target = max(0, min(top - 6, bottom - height + 6))
            extent = max(content.winfo_reqheight(), height)
            canvas.yview_moveto(target / max(1, extent))

    def _build_about_ui(self, frm: ttk.Frame) -> None:
        title = ttk.Label(frm, text="Парсер Росреестра", font=("Segoe UI", 18, "bold"))
        title.pack(anchor="w", pady=(0, 8))

        version = ttk.Label(frm, text=f"Версия: {APP_TITLE}", font=("Segoe UI", 11))
        version.pack(anchor="w", pady=(0, 16))

        intro = (
            "Парсер Росреестра — инструмент для автоматизации сбора и обработки общедоступных сведений о недвижимости.",
            "Программа предназначена для подготовки реестров помещений многоквартирных домов, сбора сведений об объектах недвижимости в СНТ и ГСК, а также сопоставления и актуализации ранее сформированных реестров.",
            "Поддерживает визуальный и тихий режимы работы, гибкую настройку поиска, сохранение прогресса и выгрузку результатов в Excel.",
        )
        privacy_title = "Конфиденциальность и безопасность"
        privacy = (
            "Авторизация выполняется пользователем непосредственно в браузере. Программа не запрашивает и не хранит логины, пароли и SMS-коды. Обработка и сохранение результатов выполняются локально на компьютере пользователя.",
            "Программа работает с бесплатными справочными сведениями, не заказывает платные выписки и не выполняет юридически значимых действий.",
        )

        info_card, info_frame = self._make_titled_card(frm, "О программе", padding=(10, 8))
        info_card.pack(fill=tk.X, pady=(0, 12))
        for paragraph in intro:
            ttk.Label(info_frame, text=paragraph, wraplength=740, justify="left").pack(
                anchor="w", fill=tk.X, pady=(0, 6)
            )
        ttk.Label(info_frame, text=privacy_title, font=("Segoe UI", 10, "bold")).pack(
            anchor="w", pady=(5, 6)
        )
        for paragraph in privacy:
            ttk.Label(info_frame, text=paragraph, wraplength=740, justify="left").pack(
                anchor="w", fill=tk.X, pady=(0, 6)
            )

        self.about_text_content = "\n\n".join((*intro, privacy_title, *privacy))
        self.about_text = None

        self.about_menu = tk.Menu(self, tearoff=0)
        self.about_menu.add_command(label="Копировать всё", command=self.copy_about_text)

        update_card, update_frame = self._make_titled_card(frm, "Обновления и репозиторий", padding=(10, 8))
        update_card.pack(fill=tk.X, pady=(0, 10))

        self.update_status_var = tk.StringVar(value=f"Текущая версия: {APP_TITLE}")
        ttk.Label(update_frame, textvariable=self.update_status_var, wraplength=760, justify="left").grid(row=0, column=0, columnspan=5, sticky="ew", pady=(0, 8))

        ttk.Button(update_frame, text="Проверить обновление", command=self.check_update).grid(row=1, column=0, sticky="w", padx=(0, 8), pady=2)
        ttk.Button(update_frame, text="Скачать и установить обновление", command=self.download_and_install_update).grid(row=1, column=1, sticky="w", padx=(0, 8), pady=2)
        ttk.Button(update_frame, text="Открыть репозиторий", command=self.open_repository_url).grid(row=1, column=2, sticky="w", padx=(0, 8), pady=2)
        ttk.Button(update_frame, text="Открыть страницу релиза", command=self.open_release_url).grid(row=1, column=3, sticky="w", padx=(0, 8), pady=2)
        ttk.Button(update_frame, text="Открыть файл настроек", command=self.open_config_file).grid(row=2, column=0, sticky="w", pady=2)

        update_frame.columnconfigure(3, weight=1)

        self.last_update_info: dict[str, Any] = {}

    def _download_update_archive(self, info: dict[str, Any]) -> tuple[Path, str]:
        download_url = str(info.get("download_url") or "").strip()
        if not download_url:
            raise RuntimeError("В manifest нет download_url. Сначала нажмите «Проверить обновление».")
        file_name = str(info.get("file_name") or "rosreestr_parser.zip").strip() or "rosreestr_parser.zip"
        expected_sha = str(info.get("sha256") or "").strip().lower()

        updates_dir = self.base_dir / "updates"
        updates_dir.mkdir(parents=True, exist_ok=True)
        dst = updates_dir / file_name

        self.update_status_var.set("Скачиваю обновление...")
        self.update_idletasks()
        with urllib.request.urlopen(download_url, timeout=90) as resp:
            data = resp.read()

        actual_sha = hashlib.sha256(data).hexdigest().lower()
        if expected_sha and actual_sha != expected_sha:
            raise RuntimeError(
                "SHA256 скачанного архива не совпал. Файл не сохранён.\n"
                f"Ожидалось: {expected_sha}\nПолучено: {actual_sha}"
            )

        dst.write_bytes(data)
        return dst, actual_sha

    def download_update_zip(self) -> None:
        """Ручное скачивание ZIP без установки. Оставлено как безопасный fallback."""
        info = getattr(self, "last_update_info", {}) or {}
        try:
            dst, actual_sha = self._download_update_archive(info)
            self.update_status_var.set(
                f"ZIP обновления скачан:\n{dst}\n\n"
                f"SHA256: {actual_sha}\n\n"
                "Можно распаковать архив вручную или использовать кнопку «Скачать и установить обновление»."
            )
        except Exception as e:
            self.update_status_var.set(f"Не удалось скачать обновление: {e}")

    def _safe_extract_zip(self, zip_path: Path, target_dir: Path) -> None:
        """Распаковка ZIP с защитой от путей вида ../."""
        target_dir.mkdir(parents=True, exist_ok=True)
        base = target_dir.resolve()
        with zipfile.ZipFile(zip_path, "r") as zf:
            for member in zf.infolist():
                name = member.filename.replace("\\", "/")
                if not name or name.startswith("/") or ".." in Path(name).parts:
                    raise RuntimeError(f"Небезопасный путь в архиве обновления: {member.filename}")
                dest = (target_dir / name).resolve()
                if base not in dest.parents and dest != base:
                    raise RuntimeError(f"Небезопасный путь в архиве обновления: {member.filename}")
            zf.extractall(target_dir)

    def _find_update_root(self, extract_dir: Path) -> Path:
        """Поддерживает ZIP как с файлами в корне, так и с одной вложенной папкой."""
        if (extract_dir / "RosreestrParser.exe").exists():
            return extract_dir
        for child in extract_dir.iterdir():
            if child.is_dir() and (child / "RosreestrParser.exe").exists():
                return child
        raise RuntimeError("В архиве обновления не найден RosreestrParser.exe")

    def _validate_update_root(self, root: Path) -> None:
        required = [
            "RosreestrParser.exe",
            "docs/wiki_oss.md",
            "docs/wiki_snt.md",
            "template_burmistr.xlsx",
            "template_roskvartal.xlsx",
            "template_snt.xlsx",
            "template_full_info.xlsx",
        ]
        missing = [x for x in required if not (root / x).exists()]
        if missing:
            raise RuntimeError("Архив обновления неполный. Не найдены файлы:\n" + "\n".join(missing))

    def _write_update_apply_bat(self, source_dir: Path, latest_version: str) -> Path:
        """Создаёт BAT, который применит обновление после закрытия EXE."""
        safe_version = re.sub(r"[^0-9A-Za-zА-Яа-я_.-]+", "_", str(latest_version or "update")).strip("_.-") or "update"
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        updates_dir = self.base_dir / "updates"
        backups_dir = updates_dir / "backups"
        backup_dir = backups_dir / f"backup_before_{safe_version}_{stamp}"
        bat_path = updates_dir / "update_apply.bat"
        app_dir = self.base_dir.resolve()
        src_dir = source_dir.resolve()
        exe_path = app_dir / "RosreestrParser.exe"

        bat_lines = [
            '@echo off',
            'setlocal EnableExtensions',
            'chcp 65001 >nul',
            f'set "APP_DIR={app_dir}"',
            f'set "SRC_DIR={src_dir}"',
            f'set "BACKUP_DIR={backup_dir}"',
            f'set "EXE_PATH={exe_path}"',
            '',
            'echo Rosreestr Parser update',
            'echo.',
            'echo Waiting for the program to close...',
            'timeout /t 3 /nobreak >nul',
            '',
            r'if not exist "%SRC_DIR%\RosreestrParser.exe" goto FAIL',
            r'if not exist "%BACKUP_DIR%" mkdir "%BACKUP_DIR%" >nul 2>nul',
            '',
            'echo Creating backup...',
            r'robocopy "%APP_DIR%" "%BACKUP_DIR%" /E /XD "%APP_DIR%\output" "%APP_DIR%\state" "%APP_DIR%\profiles" "%APP_DIR%\profile_rosreestr" "%APP_DIR%\updates" /XF "config.json" /R:2 /W:1 >nul',
            'if %ERRORLEVEL% GEQ 8 goto FAIL',
            '',
            'echo Installing update...',
            r'robocopy "%SRC_DIR%" "%APP_DIR%" /E /XD "%SRC_DIR%\output" "%SRC_DIR%\state" "%SRC_DIR%\profiles" "%SRC_DIR%\profile_rosreestr" "%SRC_DIR%\updates" /XF "config.json" /R:5 /W:2',
            'if %ERRORLEVEL% GEQ 8 goto FAIL',
            '',
            r'if not exist "%EXE_PATH%" goto FAIL',
            '',
            'echo Starting updated program...',
            r'start "" "%EXE_PATH%"',
            'exit /b 0',
            '',
            ':FAIL',
            'echo.',
            'echo Update failed.',
            'echo Backup folder:',
            'echo %BACKUP_DIR%',
            'echo.',
            'echo User files were not intentionally modified: config.json, results, progress, profiles, browser profile, updates.',
            'pause',
            'exit /b 1',
        ]
        bat_path.write_text("\n".join(bat_lines) + "\n", encoding="utf-8")
        return bat_path

    def download_and_install_update(self, *, confirmed: bool = False) -> None:
        info = getattr(self, "last_update_info", {}) or {}
        if not info:
            self.update_status_var.set("Сначала нажмите «Проверить обновление».")
            return

        latest_version = str(info.get("latest_version") or info.get("version") or "обновление").strip()
        try:
            latest_code = int(info.get("version_code") or self._version_code_from_text(latest_version))
            current_code = int(globals().get("APP_VERSION_CODE", self._version_code_from_text(APP_TITLE)))
        except Exception:
            latest_code = 0
            current_code = 0
        if latest_code and current_code and latest_code <= current_code:
            self.update_status_var.set(f"Обновлений нет. Установлена актуальная версия: {APP_TITLE}.")
            return

        worker = getattr(self, "worker", None)
        if worker and worker.is_alive():
            messagebox.showwarning(APP_TITLE, "Перед установкой обновления остановите текущую задачу парсинга.")
            return

        if not getattr(sys, "frozen", False):
            messagebox.showinfo(
                APP_TITLE,
                "Автоустановка предназначена для portable EXE-версии.\n\n"
                "При запуске из исходников можно скачать ZIP вручную или собрать новую версию через 02_BUILD_EXE.bat.",
            )
            self.download_update_zip()
            return

        if not confirmed:
            ok = messagebox.askyesno(
                APP_TITLE,
                "Скачать и установить обновление?\n\n"
                f"Текущая версия: {APP_TITLE}\n"
                f"Новая версия: {latest_version or latest_code}\n\n"
                "Программа будет закрыта, файлы программы будут обновлены, затем новая версия запустится автоматически.\n\n"
                "Не будут перезаписаны: config.json, результаты, прогресс, профили, профиль браузера и скачанные обновления.",
            )
            if not ok:
                return

        try:
            zip_path, actual_sha = self._download_update_archive(info)

            install_base = self.base_dir / "updates" / "install_tmp"
            if install_base.exists():
                shutil.rmtree(install_base, ignore_errors=True)
            install_base.mkdir(parents=True, exist_ok=True)

            self.update_status_var.set("Распаковываю обновление...")
            self.update_idletasks()
            extract_dir = install_base / "extracted"
            self._safe_extract_zip(zip_path, extract_dir)
            update_root = self._find_update_root(extract_dir)
            self._validate_update_root(update_root)

            bat_path = self._write_update_apply_bat(update_root, latest_version)
            self.update_status_var.set(
                "Обновление успешно скачано и проверено.\n\n"
                "Сейчас программа закроется, применит обновление и запустится снова."
            )
            self.update_idletasks()

            if sys.platform.startswith("win"):
                subprocess.Popen(["cmd", "/c", "start", "", str(bat_path)], cwd=str(self.base_dir), close_fds=True)
            else:
                subprocess.Popen([str(bat_path)], cwd=str(self.base_dir), close_fds=True)
            self.after(500, self.destroy)
        except Exception as e:
            self.update_status_var.set(f"Не удалось установить обновление: {e}")
            messagebox.showerror(APP_TITLE, f"Не удалось установить обновление:\n\n{e}")

    def open_url_safe(self, url: str, empty_message: str = "Ссылка не задана.") -> None:
        url = str(url or "").strip()
        if not url:
            messagebox.showinfo(APP_TITLE, empty_message)
            return
        try:
            webbrowser.open(url)
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть ссылку:\n{url}\n\n{e}")

    def open_repository_url(self) -> None:
        self.open_url_safe(str(self.cfg.get("repository_url") or ""), "Ссылка на репозиторий пока не задана в config.json.")

    def open_release_url(self) -> None:
        info = getattr(self, "last_update_info", {}) or {}
        url = str(info.get("release_url") or info.get("html_url") or info.get("download_url") or "").strip()
        if not url:
            repo = str(self.cfg.get("repository_url") or "").rstrip("/")
            if repo:
                url = repo + "/releases"
        self.open_url_safe(url, "Страница релиза пока не известна. Сначала нажмите «Проверить обновление» или задайте repository_url.")

    def open_config_file(self) -> None:
        try:
            path = self.config_path
            if sys.platform.startswith("win"):
                os.startfile(str(path))
            else:
                webbrowser.open(path.as_uri())
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть config.json:\n{e}")

    def _check_update_after_launch(self) -> None:
        """Check once per EXE launch. No UI change when offline or up to date."""
        url = str(self.cfg.get("update_manifest_url") or "").strip()
        channel = str(self.cfg.get("update_channel") or "stable").strip().lower()
        if (not getattr(sys, "frozen", False) or channel != "stable"
                or " DEV " in APP_TITLE or not url):
            return

        self._startup_update_results: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=1)

        def fetch() -> None:
            newer: dict[str, Any] | None = None
            try:
                request = urllib.request.Request(url, headers={"Cache-Control": "no-cache"})
                with urllib.request.urlopen(request, timeout=7) as response:
                    payload = response.read(65537)
                if len(payload) <= 65536:
                    manifest = json.loads(payload.decode("utf-8-sig"))
                    newer = valid_new_stable_release(manifest, APP_VERSION_CODE)
            except Exception:
                pass  # Silent failure: no notification for network errors.
            self._startup_update_results.put(newer)

        threading.Thread(target=fetch, name="startup-update-check", daemon=True).start()
        self.after(250, self._poll_startup_update_result)

    def _poll_startup_update_result(self) -> None:
        try:
            newer = self._startup_update_results.get_nowait()
        except queue.Empty:
            self.after(250, self._poll_startup_update_result)
            return
        if newer is None:
            return

        # Tk widgets and messageboxes only from the main UI thread.
        self.last_update_info = newer
        version = str(newer.get("latest_version") or newer.get("version") or newer["version_code"])
        self.update_status_var.set(
            f"Доступна новая версия: {version}. Можно скачать и установить обновление."
        )
        if messagebox.askyesno(
            APP_TITLE,
            f"Доступна новая версия: {version}.\n"
            f"Установленная версия: {APP_TITLE}.\n\n"
            "Скачать и установить обновление сейчас?\n\n"
            "Результаты, настройки и профили будут сохранены.",
        ):
            self.download_and_install_update(confirmed=True)

    def _version_code_from_text(self, value: Any) -> int:
        if value is None:
            return 0
        m = re.search(r"(\d+)", str(value))
        return int(m.group(1)) if m else 0

    def check_update(self) -> None:
        manifest_url = str(self.cfg.get("update_manifest_url") or "").strip()
        if not manifest_url:
            self.update_status_var.set(
                "Источник обновлений не настроен."
            )
            return
        self.update_status_var.set("Проверяю обновление...")
        self.update_idletasks()
        try:
            with urllib.request.urlopen(manifest_url, timeout=15) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError("manifest должен быть JSON-объектом")
            self.last_update_info = data
            latest_version = str(data.get("latest_version") or data.get("version") or "").strip()
            latest_code = int(data.get("version_code") or self._version_code_from_text(latest_version))
            current_code = int(globals().get("APP_VERSION_CODE", self._version_code_from_text(APP_TITLE)))
            notes = data.get("notes") or data.get("changes") or []
            if isinstance(notes, list):
                notes_text = "\n".join(f"• {x}" for x in notes[:12])
            else:
                notes_text = str(notes or "").strip()
            if latest_code > current_code:
                msg = f"Доступна новая версия: {latest_version or latest_code}. Текущая версия: {APP_TITLE}."
                if notes_text:
                    msg += "\n\nЧто изменилось:\n" + notes_text
                download_url = str(data.get("download_url") or "").strip()
                if download_url:
                    msg += "\n\nМожно нажать «Скачать и установить обновление» или открыть страницу релиза вручную."
                self.update_status_var.set(msg)
            else:
                self.update_status_var.set(f"Обновлений нет. Установлена актуальная версия: {APP_TITLE}.")
        except Exception as e:
            self.last_update_info = {}
            self.update_status_var.set(f"Не удалось проверить обновление: {e}")

    def copy_about_text(self) -> None:
        parts: list[str] = []
        try:
            content = str(getattr(self, "about_text_content", "") or "").strip()
            if content:
                parts.append(content)
            elif getattr(self, "about_text", None) is not None:
                parts.append(self.about_text.get("1.0", "end-1c"))
        except Exception:
            pass
        status = getattr(self, "update_status_var", None)
        if status is not None:
            try:
                parts.append(status.get())
            except Exception:
                pass
        text = "\n\n".join(parts)
        if text:
            self.clipboard_clear()
            self.clipboard_append(text)

    def show_about_menu(self, event: tk.Event) -> str:
        try:
            self.about_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.about_menu.grab_release()
        return "break"

    def wiki_path(self, filename: str = "wiki.md") -> Path:
        # Wiki-файлы лежат рядом с программой, чтобы их можно было править без пересборки.
        p = self.base_dir / "docs" / filename
        if p.exists():
            return p
        return resource_path(f"docs/{filename}")

    def read_wiki_text(self, filename: str = "wiki.md") -> str:
        path = self.wiki_path(filename)
        try:
            return path.read_text(encoding="utf-8")
        except Exception as e:
            return f"Не удалось открыть {filename}:\n{path}\n\nОшибка: {e}"

    def wiki_sections_from_text(self, text: str) -> list[tuple[str, int]]:
        """В меню навигации показываем только заголовки разделов, а не шаги внутри текста."""
        sections: list[tuple[str, int]] = []
        lines = text.splitlines()
        for idx, line in enumerate(lines):
            s = line.strip()
            if not re.match(r"^\d+(?:\.\d+)*\.\s+\S+", s):
                continue
            prev_blank = idx == 0 or not lines[idx - 1].strip()
            next_blank = idx + 1 >= len(lines) or not lines[idx + 1].strip()
            if prev_blank and next_blank:
                sections.append((s, idx + 1))
        return sections

    def _wiki_widget(self, prefix: str, suffix: str):
        return getattr(self, f"{prefix}_{suffix}", None)

    def _build_wiki_ui(self, frm: ttk.Frame, *, title_text: str = "Mini Wiki", wiki_filename: str = "wiki.md", prefix: str = "wiki") -> None:
        title = ttk.Label(frm, text=title_text, font=("Segoe UI", 18, "bold"))
        title.pack(anchor="w", pady=(0, 8))

        nav_card, nav = self._make_titled_card(frm, "Навигация", padding=(8, 6))
        nav_card.pack(fill=tk.X, pady=(0, 8))

        ttk.Label(nav, text="Раздел").grid(row=0, column=0, sticky="w", padx=(0, 6), pady=3)
        section_var = tk.StringVar(value="")
        setattr(self, f"{prefix}_section_var", section_var)
        section_combo = ttk.Combobox(nav, textvariable=section_var, state="readonly", width=58)
        setattr(self, f"{prefix}_section_combo", section_combo)
        section_combo.grid(row=0, column=1, sticky="nsew", padx=(0, 8), pady=3)
        section_combo.bind("<<ComboboxSelected>>", lambda _e, p=prefix: self.goto_wiki_section(p))
        ttk.Button(nav, text="Перейти", command=lambda p=prefix: self.goto_wiki_section(p)).grid(row=0, column=2, sticky="nsw", pady=3)

        ttk.Label(nav, text="Поиск").grid(row=1, column=0, sticky="w", padx=(0, 6), pady=3)
        search_var = tk.StringVar(value="")
        setattr(self, f"{prefix}_search_var", search_var)
        search_entry = ttk.Entry(nav, textvariable=search_var)
        search_entry.grid(row=1, column=1, sticky="nsew", padx=(0, 8), pady=3)
        search_entry.bind("<Return>", lambda _e, p=prefix: (self.search_wiki_text(p), "break"))
        ttk.Button(nav, text="Найти", command=lambda p=prefix: self.search_wiki_text(p)).grid(row=1, column=2, sticky="nsw", pady=3)
        ttk.Button(nav, text="Сбросить поиск", command=lambda p=prefix: self.clear_wiki_search(p)).grid(row=1, column=3, sticky="nsw", padx=(8, 0), pady=3)
        nav.columnconfigure(1, weight=1)

        wiki_frame = ttk.Frame(frm)
        wiki_frame.pack(fill=tk.BOTH, expand=True)
        wiki_text = tk.Text(wiki_frame, height=36, wrap="word", font=("Segoe UI", 10), padx=12, pady=12)
        setattr(self, f"{prefix}_text", wiki_text)
        wiki_scroll = ttk.Scrollbar(wiki_frame, orient=tk.VERTICAL, command=wiki_text.yview)
        wiki_text.configure(yscrollcommand=wiki_scroll.set)
        wiki_text.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        wiki_scroll.pack(side=tk.RIGHT, fill=tk.Y)

        wiki_text.tag_configure("wiki_match", background="#fff2cc")
        wiki_text.tag_configure("wiki_current", background="#ffd966")
        wiki_text.insert("1.0", self.read_wiki_text(wiki_filename))
        wiki_text.configure(state="disabled")
        wiki_text.bind("<Control-f>", lambda _e: (search_entry.focus_set(), "break"))
        wiki_text.bind("<Control-F>", lambda _e: (search_entry.focus_set(), "break"))

        self.refresh_wiki_sections(prefix)

    def refresh_wiki_sections(self, prefix: str = "wiki") -> None:
        wiki_text = self._wiki_widget(prefix, "text")
        section_combo = self._wiki_widget(prefix, "section_combo")
        section_var = self._wiki_widget(prefix, "section_var")
        if wiki_text is None or section_combo is None or section_var is None:
            return
        text = wiki_text.get("1.0", "end-1c")
        sections = self.wiki_sections_from_text(text)
        setattr(self, f"{prefix}_sections", sections)
        values = [title for title, _line in sections]
        section_combo.configure(values=values)
        if values and not section_var.get():
            section_var.set(values[0])

    def goto_wiki_section(self, prefix: str = "wiki") -> None:
        wiki_text = self._wiki_widget(prefix, "text")
        section_var = self._wiki_widget(prefix, "section_var")
        if wiki_text is None or section_var is None:
            return
        selected = section_var.get()
        for title, line_no in getattr(self, f"{prefix}_sections", []):
            if title == selected:
                wiki_text.see(f"{line_no}.0")
                wiki_text.configure(state="normal")
                wiki_text.tag_remove("wiki_current", "1.0", "end")
                wiki_text.tag_add("wiki_current", f"{line_no}.0", f"{line_no}.end")
                wiki_text.configure(state="disabled")
                break

    def search_wiki_text(self, prefix: str = "wiki") -> None:
        wiki_text = self._wiki_widget(prefix, "text")
        search_var = self._wiki_widget(prefix, "search_var")
        if wiki_text is None or search_var is None:
            return
        query = search_var.get().strip()
        wiki_text.configure(state="normal")
        wiki_text.tag_remove("wiki_match", "1.0", "end")
        wiki_text.tag_remove("wiki_current", "1.0", "end")
        if not query:
            wiki_text.configure(state="disabled")
            return

        start = wiki_text.index("insert +1c")
        pos = wiki_text.search(query, start, nocase=True, stopindex="end")
        if not pos:
            pos = wiki_text.search(query, "1.0", nocase=True, stopindex="end")
        if pos:
            end_pos = f"{pos}+{len(query)}c"
            wiki_text.tag_add("wiki_match", pos, end_pos)
            wiki_text.mark_set("insert", end_pos)
            wiki_text.see(pos)
        wiki_text.configure(state="disabled")

    def clear_wiki_search(self, prefix: str = "wiki") -> None:
        search_var = self._wiki_widget(prefix, "search_var")
        wiki_text = self._wiki_widget(prefix, "text")
        if search_var is not None:
            search_var.set("")
        if wiki_text is not None:
            wiki_text.configure(state="normal")
            wiki_text.tag_remove("wiki_match", "1.0", "end")
            wiki_text.tag_remove("wiki_current", "1.0", "end")
            wiki_text.configure(state="disabled")

    def _build_snt_ui(self, frm: ttk.Frame) -> None:
        title = ttk.Label(frm, text="СНТ / земли — парсинг", font=("Segoe UI", 18, "bold"))
        title.pack(anchor="w", pady=(0, 4))
        self._build_snt_transport_switch(frm)

        info = ttk.Label(
            frm,
            text="Сбор сведений о земельных участках и зданиях СНТ, ДНТ, СТ и ДСК.",
            wraplength=1040,
            foreground="#555555",
        )
        info.pack(anchor="w", pady=(0, 4))

        main_card, main_box = self._make_titled_card(frm, "Основные поля", padding=(6, 3))
        main_card.pack(fill=tk.X, pady=(0, 4))
        grid = ttk.Frame(main_box)
        grid.pack(fill=tk.X)
        grid.columnconfigure(1, weight=1)

        self._add_labeled_entry(grid, 0, "Город / населённый пункт", "snt_city", var_map=self.snt_vars, width=35, browse_func=self._browse_snt)
        self._add_labeled_entry(grid, 1, "Название товарищества", "snt_name", var_map=self.snt_vars, width=35, browse_func=self._browse_snt)
        self._add_labeled_entry(grid, 2, "Кадастровые кварталы: 00:00:000000; 00:00:000001", "snt_cadastral_quarters", var_map=self.snt_vars, browse_func=self._browse_snt)
        snt_range_entry, _ = self._add_number_range(grid, 3, "Диапазон участков", "snt_start_plot", "snt_end_plot", var_map=self.snt_vars)
        self._add_labeled_entry(grid, 5, "Доп. участки: 860А, 1309/1", "snt_extra_unit_numbers", var_map=self.snt_vars, browse_func=self._browse_snt)
        self._add_labeled_entry(grid, 6, "Ручная очередь участков", "snt_manual_unit_numbers", var_map=self.snt_vars, browse_func=self._browse_snt)
        self._add_labeled_entry(grid, 7, "Файл ручной очереди: txt / Excel / Word", "snt_manual_unit_file_path", var_map=self.snt_vars, browse="file", browse_func=self._browse_snt)
        self._add_labeled_entry(grid, 8, "Итоговый Excel", "snt_output_path", var_map=self.snt_vars, browse="save", browse_func=self._browse_snt)

        settings_group = self._make_settings_group(frm)
        advanced, _toggle_snt_advanced = self._make_collapsible_section(settings_group, "Расширенные настройки парсинга СНТ", visible=False)
        checks = ttk.Frame(advanced)
        checks.pack(fill=tk.X)
        checks.columnconfigure(0, weight=1)
        checks.columnconfigure(1, weight=1)

        self.snt_search_numbered_var = tk.BooleanVar(value=bool(self.cfg.get("snt_search_numbered_units", True)))
        ttk.Checkbutton(checks, text="Перебирать участки по диапазону", variable=self.snt_search_numbered_var).grid(row=0, column=0, sticky="w", pady=2)
        self.snt_include_actual_var = tk.BooleanVar(value=bool(self.cfg.get("snt_include_actual", True)))
        ttk.Checkbutton(checks, text="Записывать актуальные участки", variable=self.snt_include_actual_var).grid(row=1, column=0, sticky="w", pady=2)
        self.snt_include_redeemed_var = tk.BooleanVar(value=bool(self.cfg.get("snt_include_redeemed", True)))
        ttk.Checkbutton(checks, text="Записывать погашенные участки", variable=self.snt_include_redeemed_var).grid(row=2, column=0, sticky="w", pady=2)
        self.snt_write_buildings_var = tk.BooleanVar(value=bool(self.cfg.get("snt_write_buildings", True)))
        ttk.Checkbutton(checks, text="Найденные здания писать в отдельный лист результата", variable=self.snt_write_buildings_var).grid(row=3, column=0, sticky="w", pady=2)
        self.snt_write_not_found_var = tk.BooleanVar(value=bool(self.cfg.get("snt_write_not_found", True)))
        ttk.Checkbutton(checks, text="Добавлять не найденные участки в основной файл", variable=self.snt_write_not_found_var).grid(row=4, column=0, sticky="w", pady=2)
        self.snt_try_address_variants_var = tk.BooleanVar(value=bool(self.cfg.get("snt_try_address_variants", False)))
        ttk.Checkbutton(checks, text="Расширенный поиск СНТ: варианты адреса (медленно)", variable=self.snt_try_address_variants_var).grid(row=5, column=0, sticky="w", pady=2)

        self.snt_auto_output_filename_var = tk.BooleanVar(value=bool(self.cfg.get("snt_auto_output_filename", True)))
        ttk.Checkbutton(checks, text="Автоимя итогового файла по городу и названию СНТ", variable=self.snt_auto_output_filename_var).grid(row=0, column=1, sticky="w", padx=(30, 0), pady=2)
        self.snt_append_existing_var = tk.BooleanVar(value=bool(self.cfg.get("snt_append_existing", True)))
        ttk.Checkbutton(checks, text="Дозаписывать в существующий итоговый файл", variable=self.snt_append_existing_var).grid(row=1, column=1, sticky="w", padx=(30, 0), pady=2)
        self.snt_resume_enabled_var = tk.BooleanVar(value=bool(self.cfg.get("snt_resume_enabled", True)))
        ttk.Checkbutton(checks, text="Продолжение с места", variable=self.snt_resume_enabled_var).grid(row=2, column=1, sticky="w", padx=(30, 0), pady=2)
        self.snt_skip_done_units_var = tk.BooleanVar(value=bool(self.cfg.get("snt_skip_done_units", True)))
        ttk.Checkbutton(checks, text="Пропускать уже обработанные участки", variable=self.snt_skip_done_units_var).grid(row=3, column=1, sticky="w", padx=(30, 0), pady=2)
        self.snt_skip_done_cadastrals_var = tk.BooleanVar(value=bool(self.cfg.get("snt_skip_done_cadastrals", True)))
        ttk.Checkbutton(checks, text="Пропускать уже найденные кадастровые номера", variable=self.snt_skip_done_cadastrals_var).grid(row=4, column=1, sticky="w", padx=(30, 0), pady=2)

        service, _toggle_snt_service = self._make_collapsible_section(settings_group, "Служебные настройки СНТ", visible=False)
        service_grid = ttk.Frame(service)
        service_grid.pack(fill=tk.X)
        service_grid.columnconfigure(1, weight=1)
        self._add_labeled_entry(service_grid, 0, "Шаблон Excel СНТ", "snt_template_path", var_map=self.snt_vars, browse="file", browse_func=self._browse_snt)
        self._add_labeled_entry(service_grid, 1, "Папка браузерного профиля", "browser_profile_dir", var_map=self.snt_vars, browse="dir", browse_func=self._browse_snt)
        self._add_labeled_entry(service_grid, 2, "Браузер", "browser_channel", var_map=self.snt_vars, width=20, browse_func=self._browse_snt)
        self._add_labeled_entry(service_grid, 3, "Адрес сервиса Росреестра", "service_url", var_map=self.snt_vars, browse_func=self._browse_snt)
        ttk.Label(service_grid, text="Служебный файл прогресса").grid(row=4, column=0, sticky="w", padx=(0, 8), pady=4)
        self.snt_progress_path_var = tk.StringVar(value="")
        snt_progress_entry = ttk.Entry(service_grid, textvariable=self.snt_progress_path_var, state="readonly")
        snt_progress_entry.grid(row=4, column=1, sticky="ew", pady=4)

        self.snt_pause_preset_var = tk.StringVar(value=self._initial_pause_preset_from_cfg(snt=True))
        self._add_inline_preset(snt_range_entry, self.snt_pause_preset_var, SPEED_PRESET_VALUES)

        settings_group[0].pack(fill=tk.X, pady=(3, 0))
        manual_speed, _toggle_snt_speed = self._make_collapsible_section(settings_group, "Ручные настройки скорости", visible=False)
        speed_grid = self._snt_visual_speed_frame = ttk.Frame(manual_speed)
        speed_grid.pack(fill=tk.X)
        snt_speed_fields = [
            ("Мин. задержка, сек", "pause_min_seconds"),
            ("Макс. задержка, сек", "pause_max_seconds"),
            ("Повторов при ошибке", "retry_count"),
            ("Пауза перед повтором, сек", "retry_delay_seconds"),
            ("Пауза при ограничении, сек", "rate_limit_pause_seconds"),
            ("Повторов после ограничения", "rate_limit_retry_count"),
        ]
        for idx, (label, key) in enumerate(snt_speed_fields):
            row = idx // 2
            col = (idx % 2) * 2
            ttk.Label(speed_grid, text=label).grid(row=row, column=col, padx=(0, 4), pady=3, sticky="w")
            var = tk.StringVar(value=str(self.cfg.get("snt_" + key, self.cfg.get(key, ""))))
            self.snt_vars[key] = var
            opt_entry = ttk.Entry(speed_grid, textvariable=var, width=8)
            opt_entry.grid(row=row, column=col + 1, padx=(0, 14), pady=3, sticky="w")
            self.bind_editable_widget(opt_entry)
        self._snt_api_speed_frame, api_speed = self._make_titled_card(manual_speed, "Только тихий режим API", padding=(8, 4))
        ttk.Label(api_speed, text="Интервал после ответа: Быстро 2 / Обычно 3 / Медленно 5 сек.").grid(row=0, column=0, columnspan=2, sticky="w")
        for idx, (label, key) in enumerate([
            ("Интервал API, сек (только Пользовательский; от 2)", "snt_quiet_api_interval_seconds"),
            ("Первое ожидание лимита, сек (от 600)", "snt_quiet_limit_initial_seconds"),
            ("Последующие ожидания лимита, сек (от 120)", "snt_quiet_limit_repeat_seconds"),
        ], start=1):
            ttk.Label(api_speed, text=label).grid(row=idx, column=0, sticky="w", padx=(0, 8), pady=2)
            var = tk.StringVar(value=str(self.cfg.get(key, DEFAULT_CONFIG[key])))
            self.snt_vars[key] = var
            entry = ttk.Entry(api_speed, textvariable=var, width=8)
            entry.grid(row=idx, column=1, sticky="w", pady=2)
            self.bind_editable_widget(entry)
        self._bind_speed_controls(self.snt_pause_preset_var, self.snt_vars)
        for var in (self.snt_pause_preset_var, self.snt_vars["snt_quiet_api_interval_seconds"],
                    self.snt_vars["snt_quiet_limit_initial_seconds"], self.snt_vars["snt_quiet_limit_repeat_seconds"]):
            var.trace_add("write", self._refresh_snt_transport_ui)
        self._refresh_snt_transport_ui()

        buttons = ttk.Frame(frm)
        buttons.pack(fill=tk.X, pady=(6, 2))
        row2 = ttk.Frame(buttons)
        row2.pack(fill=tk.X, pady=(0, 5))
        ttk.Button(row2, text="Сохранить настройки СНТ", command=self.save_snt_settings).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(row2, text="Перепроверить не найденные", command=self.start_snt_recheck_not_found).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(row2, text="Открыть папку результата", command=self.open_snt_output_folder).pack(side=tk.LEFT, padx=(0, 8))

        ttk.Button(row2, text="Сбросить прогресс СНТ", command=self.reset_snt_progress_from_ui).pack(side=tk.LEFT)

        footer = self._page_footers[frm]
        self._build_parser_action_bar(footer, "snt_", "Старт СНТ", self.start_snt_worker)
        self.snt_log_text = self._build_parser_log_panel(footer, "Лог СНТ", "snt")
        self.update_snt_progress_label()

    def _build_gsk_ui(self, frm: ttk.Frame) -> None:
        ttk.Label(frm, text="ГСК — парсинг", font=("Segoe UI", 18, "bold")).pack(anchor="w", pady=(0, 8))
        ttk.Label(frm, text="Сбор сведений о земельных участках и гаражах в тихом режиме. Гаражи, зарегистрированные как помещения, включаются в спорные результаты.",
                  wraplength=740, foreground="#555555").pack(anchor="w", pady=(0, 4))
        saved = self.cfg.get("gsk_settings")
        saved = saved if isinstance(saved, dict) else {}
        self.gsk_vars = {}
        main_card, box = self._make_titled_card(frm, "Основные поля", padding=(6, 3))
        main_card.pack(fill=tk.X, pady=(0, 4))
        box.columnconfigure(1, weight=1)
        fields = (
            ("city", "Город / населённый пункт", ""),
            ("name", "Название гаражного кооператива", ""),
            ("quarters", "Кадастровые кварталы", ""),
            ("extra", "Дополнительные номера (например, 12А, 15/1)", ""),
            ("manual", "Ручная очередь номеров", ""),
            ("output", "Итоговый Excel", "output/gsk/result.xlsx"),
        )
        for key, default in (("start", "1"), ("end", "100")):
            self.gsk_vars[key] = tk.StringVar(value=str(saved.get(key, default)))
        gsk_range_entry, _ = self._add_number_range(box, 3, "Диапазон гаражей", "start", "end", var_map=self.gsk_vars)
        for idx, (key, label, default) in enumerate(fields):
            row = idx if idx < 3 else idx + 1
            self.gsk_vars[key] = tk.StringVar(value=str(saved.get(key, default)))
            entry = self._add_labeled_entry(box, row, label, key, var_map=self.gsk_vars)
            if key == "output":
                entry.grid_configure(sticky="nsew")
        ttk.Button(box, text="Выбрать…", command=self._browse_gsk_output).grid(row=6, column=2, sticky="nsw", padx=6, pady=2)
        opts_card, opts = self._make_titled_card(frm, "Настройки поиска", padding=(6, 4))
        opts_card.pack(fill=tk.X, pady=(0, 6))
        self.gsk_checks = {}
        for idx, (key, label, default) in enumerate((
            ("range", "Перебирать номера по диапазону", True),
            ("actual", "Актуальные объекты", True),
            ("inactive", "Погашенные объекты", True),
            ("variants", "Расширенный поиск ГСК", False),
            ("resume", "Продолжение с места", True),
            ("auto", "Автоматическое имя Excel", True),
        )):
            var = tk.BooleanVar(value=bool(saved.get(key, default)))
            self.gsk_checks[key] = var
            ttk.Checkbutton(opts, text=label, variable=var).grid(row=idx//2, column=idx%2, sticky="w", padx=(0, 20), pady=3)
        self.gsk_preset = tk.StringVar(value=saved.get("preset") if saved.get("preset") in SPEED_PRESETS else "Обычно")
        self._add_inline_preset(gsk_range_entry, self.gsk_preset, tuple(SPEED_PRESETS))
        buttons2 = ttk.Frame(frm)
        buttons2.pack(fill=tk.X, pady=(0, 4))
        ttk.Button(buttons2, text="Сохранить настройки ГСК", command=self.save_gsk_settings).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(buttons2, text="Открыть папку результата", command=self.open_gsk_output_folder).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(buttons2, text="Сбросить прогресс ГСК", command=self.reset_gsk_progress).pack(side=tk.LEFT, padx=(0, 8))
        footer = self._page_footers[frm]
        self._build_parser_action_bar(footer, "gsk_", "Старт ГСК", self.start_gsk_worker)
        self.gsk_log_text = self._build_parser_log_panel(footer, "Лог ГСК", "gsk")

    def _browse_gsk_output(self) -> None:
        path = filedialog.asksaveasfilename(title="Итоговый Excel ГСК", defaultextension=".xlsx", filetypes=[("Excel", "*.xlsx")])
        if path:
            self.gsk_vars["output"].set(path)

    def collect_gsk_settings(self) -> dict[str, Any]:
        settings = {key: var.get().strip() for key, var in self.gsk_vars.items()}
        settings.update({key: var.get() for key, var in self.gsk_checks.items()})
        settings["preset"] = self.gsk_preset.get()
        return settings

    def save_gsk_settings(self) -> dict[str, Any] | None:
        settings = self.collect_gsk_settings()
        try:
            cfg = gsk_worker_config(self.cfg, settings)
            if not cfg["snt_city"] or not gsk_name_key(cfg["snt_name"]):
                raise ValueError("Заполните населённый пункт и название кооператива.")
            if cfg["start_flat"] < 1 or cfg["end_flat"] < cfg["start_flat"]:
                raise ValueError("Проверьте диапазон номеров.")
            if settings["quarters"] and not parse_cadastral_quarters(settings["quarters"]):
                raise ValueError("Не распознаны кадастровые кварталы.")
            if not settings["actual"] and not settings["inactive"]:
                raise ValueError("Выберите хотя бы один статус объектов.")
            if not settings["range"] and not settings["extra"] and not settings["manual"]:
                raise ValueError("Очередь номеров пуста.")
            if Path(cfg["output_path"]).suffix.lower() != ".xlsx":
                raise ValueError("Укажите файл Excel (.xlsx).")
            self.cfg["gsk_settings"] = settings
            save_config(self.config_path, sanitize_loaded_config(self.cfg))
        except (ValueError, OSError) as exc:
            messagebox.showerror(APP_TITLE, str(exc))
            return None
        return cfg

    def start_gsk_worker(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Парсер уже запущен.")
            return
        cfg = self.save_gsk_settings()
        if cfg is None:
            return
        if self.worker and self.worker.is_alive():
            if not self.worker.idle:
                return
            self.pause_event.set()
            self.ready_event.clear()
            self.worker.request_next_task(cfg)
        else:
            self.stop_event.clear()
            self.pause_event.set()
            self.ready_event.clear()
            self._prompted_close_task_id = 0
            self.worker = ParserWorker(cfg, self.log_queue, self.ready_event, self.pause_event, self.stop_event)
            self.worker.start()
        self.gsk_log_text.insert(tk.END, "Старт ГСК (тихий API).\n")
        self.refresh_action_buttons()

    def open_gsk_output_folder(self) -> None:
        path = Path(self.gsk_vars["output"].get() or "output/gsk/result.xlsx")
        folder = (path if path.is_absolute() else self.base_dir / path).parent
        try:
            folder.mkdir(parents=True, exist_ok=True)
            os.startfile(folder)
        except OSError as exc:
            messagebox.showerror(APP_TITLE, str(exc))

    def reset_gsk_progress(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Остановите текущую задачу.")
            return
        try:
            cfg = gsk_worker_config(self.cfg, self.collect_gsk_settings())
            path = snt_progress_path(self.base_dir, cfg, cfg["start_flat"], cfg["end_flat"])
            if messagebox.askyesno(APP_TITLE, "Сбросить прогресс только этого диапазона ГСК? Excel останется без изменений."):
                path.unlink(missing_ok=True)
        except (OSError, ValueError) as exc:
            messagebox.showerror(APP_TITLE, str(exc))

    def _browse_snt(self, key: str, mode: str) -> None:
        initial = self.snt_vars.get(key).get() if hasattr(self, "snt_vars") and key in self.snt_vars else ""
        initial_dir = self._initial_dir_for_key(key, initial)
        if mode == "file":
            path = filedialog.askopenfilename(
                title="Выберите файл",
                initialdir=initial_dir,
                initialfile=Path(initial).name if initial else "",
                filetypes=[("Файлы", "*.xlsx *.xlsm *.xls *.docx *.txt *.csv"), ("Все файлы", "*.*")]
            )
        elif mode == "dir":
            path = filedialog.askdirectory(title="Выберите папку", initialdir=initial_dir)
        elif mode == "save":
            path = filedialog.asksaveasfilename(
                title="Сохранить Excel",
                initialdir=initial_dir,
                initialfile=Path(initial).name or "result.xlsx",
                defaultextension=".xlsx",
                filetypes=[("Excel", "*.xlsx"), ("Все файлы", "*.*")]
            )
        else:
            path = ""
        if path:
            self.snt_vars[key].set(path)
            self._remember_dir_for_key(key, path)
            self.update_snt_progress_label()

    def collect_snt_cfg(self) -> dict[str, Any]:
        cfg = self.cfg.copy()
        for key, var in getattr(self, "snt_vars", {}).items():
            value: Any = var.get().strip()
            if key in {"snt_start_plot", "snt_end_plot", "retry_count", "rate_limit_retry_count"}:
                try:
                    value = int(value)
                except Exception:
                    value = DEFAULT_CONFIG.get(key)
            if key in {"pause_min_seconds", "pause_max_seconds", "retry_delay_seconds", "rate_limit_pause_seconds", "snt_quiet_api_interval_seconds", "snt_quiet_limit_initial_seconds", "snt_quiet_limit_repeat_seconds"}:
                try:
                    value = float(value)
                except Exception:
                    value = DEFAULT_CONFIG.get(key)
            cfg[key] = value

        # СНТ хранит свои поля отдельно, а worker всё ещё использует общие
        # start_flat/end_flat/extra/manual/output/template. Маппинг делаем только
        # во временном cfg для запуска, не загрязняя вкладку ОСС.
        cfg["parser_mode"] = "snt"
        cfg["snt_quiet_api_mode"] = bool(getattr(self, "snt_quiet_api_var", tk.BooleanVar(value=False)).get())
        cfg["collect_cadastral_only"] = False
        cfg["start_flat"] = int(cfg.get("snt_start_plot") or 1)
        cfg["end_flat"] = int(cfg.get("snt_end_plot") or cfg.get("start_flat") or 1)
        cfg["extra_unit_numbers"] = str(cfg.get("snt_extra_unit_numbers") or "")
        cfg["manual_unit_numbers"] = str(cfg.get("snt_manual_unit_numbers") or "")
        cfg["manual_unit_file_path"] = str(cfg.get("snt_manual_unit_file_path") or "")
        cfg["snt_output_path"] = normalize_snt_output_setting(cfg.get("snt_output_path"))
        cfg["output_path"] = cfg["snt_output_path"]
        cfg["template_path"] = str(cfg.get("snt_template_path") or "template_snt.xlsx")

        cfg["search_numbered_units"] = bool(getattr(self, "snt_search_numbered_var", tk.BooleanVar(value=True)).get())
        cfg["auto_output_filename"] = bool(getattr(self, "snt_auto_output_filename_var", tk.BooleanVar(value=True)).get())
        cfg["snt_append_existing"] = bool(getattr(self, "snt_append_existing_var", tk.BooleanVar(value=True)).get())
        cfg["resume_enabled"] = bool(getattr(self, "snt_resume_enabled_var", tk.BooleanVar(value=True)).get())
        cfg["skip_done_units"] = bool(getattr(self, "snt_skip_done_units_var", tk.BooleanVar(value=True)).get())
        cfg["skip_done_cadastrals"] = bool(getattr(self, "snt_skip_done_cadastrals_var", tk.BooleanVar(value=True)).get())
        cfg["snt_include_actual"] = bool(getattr(self, "snt_include_actual_var", tk.BooleanVar(value=True)).get())
        cfg["snt_include_redeemed"] = bool(getattr(self, "snt_include_redeemed_var", tk.BooleanVar(value=True)).get())
        cfg["snt_write_buildings"] = bool(getattr(self, "snt_write_buildings_var", tk.BooleanVar(value=True)).get())
        cfg["snt_only_land"] = False
        cfg["snt_write_not_found"] = bool(getattr(self, "snt_write_not_found_var", tk.BooleanVar(value=True)).get())
        cfg["snt_try_address_variants"] = bool(getattr(self, "snt_try_address_variants_var", tk.BooleanVar(value=False)).get())
        cfg["pause_preset"] = getattr(self, "snt_pause_preset_var", tk.StringVar(value="Обычно")).get()

        preset = self._normalize_pause_preset_value(cfg.get("pause_preset") or "Обычно")
        cfg["pause_preset"] = preset
        if preset in SPEED_PRESETS:
            cfg["pause_min_seconds"], cfg["pause_max_seconds"] = SPEED_PRESETS[preset]
        for key, default, minimum in (
            ("snt_quiet_api_interval_seconds", 3.0, QUIET_MIN_INTERVAL_SECONDS),
            ("snt_quiet_limit_initial_seconds", 600.0, QUIET_LIMIT_INITIAL_MIN),
            ("snt_quiet_limit_repeat_seconds", 120.0, QUIET_LIMIT_REPEAT_MIN),
        ):
            cfg[key] = quiet_seconds(cfg.get(key), default, minimum)
        return cfg

    def save_snt_settings(self) -> dict[str, Any]:
        cfg = self.collect_snt_cfg()

        # Сохраняем только СНТ-поля и общие безопасные настройки. Не сохраняем
        # parser_mode=snt, address_prefix и общие диапазоны, чтобы вкладка ОСС
        # после перезапуска не превращалась в СНТ.
        persist_keys = {
            "snt_city", "snt_name", "snt_cadastral_quarters",
            "snt_start_plot", "snt_end_plot", "snt_extra_unit_numbers",
            "snt_manual_unit_numbers", "snt_manual_unit_file_path",
            "snt_output_path", "snt_template_path",
            "snt_include_actual", "snt_include_redeemed", "snt_write_buildings",
            "snt_only_land", "snt_write_not_found", "snt_try_address_variants",
            "snt_append_existing", "snt_quiet_api_mode",
            "snt_quiet_api_interval_seconds", "snt_quiet_limit_initial_seconds", "snt_quiet_limit_repeat_seconds",
            "browser_profile_dir", "browser_channel", "service_url", "login_url",
        }
        for key in persist_keys:
            if key in cfg:
                self.cfg[key] = cfg[key]
        for key in SNT_SHARED_SETTINGS:
            self.cfg["snt_" + key] = cfg[key]
        if str(self.cfg.get("parser_mode") or "").strip() == "snt":
            self.cfg["parser_mode"] = "oss"
        save_config(self.config_path, sanitize_loaded_config(self.cfg))
        self.cfg = sanitize_loaded_config(self.cfg)
        self.update_snt_progress_label()
        self.log(f"Настройки СНТ сохранены: {self.config_path}")
        if self.worker and self.worker.is_alive() and self.worker.cfg.get("parser_mode") == "snt":
            self.apply_live_settings_to_worker(log_message=False)
        return cfg

    def current_snt_progress_path(self) -> Path:
        cfg = self.collect_snt_cfg()
        return snt_progress_path(self.base_dir, cfg, int(cfg["start_flat"]), int(cfg["end_flat"]))

    def update_snt_progress_label(self) -> None:
        try:
            if hasattr(self, "snt_progress_path_var"):
                self.snt_progress_path_var.set(str(self.current_snt_progress_path()))
        except Exception:
            pass

    def reset_snt_progress_from_ui(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Завершите текущую задачу перед сбросом прогресса СНТ.")
            return
        path = self.current_snt_progress_path()
        if not path.exists():
            messagebox.showinfo(APP_TITLE, f"Служебный файл прогресса СНТ не найден:\n{path}")
            return
        if messagebox.askyesno(APP_TITLE, f"Сбросить прогресс СНТ?\n\n{path}"):
            try:
                path.unlink()
                self.log(f"Прогресс СНТ сброшен: {path}")
            except Exception as e:
                messagebox.showerror(APP_TITLE, f"Не удалось удалить прогресс СНТ: {e}")

    def resolve_snt_result_path_for_recheck(self) -> Path | None:
        """Определяет итоговый файл СНТ для перепроверки не найденных."""
        # В первую очередь берём файл из progress, потому что при автоимени именно там лежит настоящий путь.
        try:
            progress_path = self.current_snt_progress_path()
            if progress_path.exists():
                data = json.loads(progress_path.read_text(encoding="utf-8"))
                out = Path(str(data.get("output_path") or ""))
                if out.is_file() and snt_workbook_matches_transport(out, self.snt_quiet_api_var.get()):
                    return out
        except Exception:
            pass
        raw = ""
        try:
            raw = self.snt_vars.get("snt_output_path").get().strip()
        except Exception:
            raw = ""
        if raw:
            out = Path(raw)
            if not out.is_absolute():
                out = self.base_dir / out
            try:
                if out.is_file() and snt_workbook_matches_transport(out, self.snt_quiet_api_var.get()):
                    return out
            except Exception:
                pass
        return None

    def start_snt_recheck_not_found(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Завершите текущую задачу перед перепроверкой.")
            return
        result_path = self.resolve_snt_result_path_for_recheck()
        if not result_path:
            messagebox.showwarning(APP_TITLE, "Не найден итоговый файл СНТ выбранного способа парсинга для перепроверки.")
            return
        plots = collect_snt_not_found_plots_from_workbook(result_path)
        if not plots:
            messagebox.showinfo(APP_TITLE, "В выбранном итоговый файле не найдено строк «не найдено».")
            return
        cfg = self.collect_snt_cfg()
        cfg["parser_mode"] = "snt"
        cfg["search_numbered_units"] = False
        cfg["manual_unit_numbers"] = ", ".join(plots)
        cfg["extra_unit_numbers"] = ""
        cfg["manual_unit_file_path"] = ""
        cfg["output_path"] = str(result_path)
        cfg["auto_output_filename"] = False
        cfg["snt_append_existing"] = True
        cfg["skip_done_units"] = False
        cfg["snt_recheck_not_found"] = True
        # Интерфейс тоже обновим, чтобы пользователь видел очередь.
        try:
            self.snt_vars["snt_manual_unit_numbers"].set(cfg["manual_unit_numbers"])
            self.snt_vars["snt_output_path"].set(str(result_path))
        except Exception:
            pass
        self.log(f"СНТ: перепроверка не найденных участков: {len(plots)} шт. ({', '.join(plots[:20])}{'...' if len(plots) > 20 else ''})")
        if self.worker and self.worker.is_alive():
            if getattr(self.worker, "idle", False):
                self.pause_event.set()
                self.ready_event.clear()
                self.worker.request_next_task(cfg)
                self.refresh_action_buttons()
                self.log("Перепроверка СНТ запущена в уже открытом браузере.")
                return
            messagebox.showinfo(APP_TITLE, "Парсер уже запущен. Остановите или дождитесь завершения текущей задачи.")
            return
        self.stop_event.clear()
        self.pause_event.set()
        self.ready_event.clear()
        self._prompted_close_task_id = 0
        self.worker = ParserWorker(cfg, self.log_queue, self.ready_event, self.pause_event, self.stop_event)
        self.worker.start()
        self.refresh_action_buttons()
        self.log("Старт перепроверки не найденных участков СНТ.")

    def start_snt_worker(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Парсер уже запущен.")
            return
        cfg = self.save_snt_settings()
        choices = quiet_snt_extension_candidates(self.base_dir, cfg, int(cfg["start_flat"]), int(cfg["end_flat"]))
        if len(choices) == 1:
            previous, state = choices[0]
            answer = messagebox.askyesnocancel(
                APP_TITLE,
                f"Найден результат прежнего диапазона {state['start_flat']}–{state['end_flat']}.\n"
                f"{state['output_path']}\n\n"
                "Продолжить в том же Excel с прежним прогрессом?\n"
                "Выбирайте «Да», только если фильтры и настройки отбора не изменились.\n"
                "«Нет» — новый результат; «Отмена» — не запускать.")
            if answer is None:
                return
            if answer:
                cfg["_snt_extend_from"] = str(previous)
        elif len(choices) > 1:
            messagebox.showwarning(APP_TITLE, "Найдено несколько прежних результатов СНТ. "
                                   "Для дозаписи выберите нужный Excel вручную и выключите автоимя. "
                                   "Автоматическое объединение не выполняется.")
            return
        if self.worker and self.worker.is_alive():
            if getattr(self.worker, "idle", False):
                self.pause_event.set()
                self.ready_event.clear()
                self.worker.request_next_task(cfg)
                self.refresh_action_buttons()
                self.log("Старт СНТ в уже открытом браузере.")
                return
            messagebox.showinfo(APP_TITLE, "Парсер уже запущен.")
            return
        self.stop_event.clear()
        self.pause_event.set()
        self.ready_event.clear()
        self._prompted_close_task_id = 0
        self.worker = ParserWorker(cfg, self.log_queue, self.ready_event, self.pause_event, self.stop_event)
        self.worker.start()
        self.refresh_action_buttons()
        self.log(f"Старт СНТ. Браузер откроется автоматически. Версия: {APP_TITLE}")

    def _build_snt_update_ui(self, frm: ttk.Frame) -> None:
        title = ttk.Label(frm, text="Актуализация реестра СНТ", font=("Segoe UI", 14, "bold"))
        title.pack(anchor="w", pady=(0, 10))

        info = ttk.Label(
            frm,
            text="Обновление рабочего реестра СНТ по результатам парсинга с сохранением пользовательских данных.",
            wraplength=760,
        )
        info.pack(anchor="w", pady=(0, 10))

        self.snt_update_vars: dict[str, tk.StringVar] = {}
        grid = ttk.Frame(frm)
        grid.pack(fill=tk.X)

        def add_row(row: int, label: str, key: str, browse: str | None = None) -> None:
            ttk.Label(grid, text=label).grid(row=row, column=0, sticky="w", padx=(0, 8), pady=5)
            var = tk.StringVar(value=str(self.cfg.get(key, "")))
            self.snt_update_vars[key] = var
            entry = ttk.Entry(grid, textvariable=var, width=32)
            entry.grid(row=row, column=1, sticky="nsew" if browse else "ew", pady=5)
            self.bind_editable_widget(entry)
            if browse:
                ttk.Button(grid, text="Выбрать…", command=lambda: self._browse_snt_update(key, browse)).grid(row=row, column=2, sticky="nsw", padx=6, pady=5)

        grid.columnconfigure(1, weight=1)
        add_row(0, "Старый рабочий реестр СНТ", "snt_update_old_registry_path", browse="file")
        add_row(1, "Новый реестр после парсинга СНТ", "snt_update_new_result_path", browse="file")
        add_row(2, "Итоговый актуализированный файл", "snt_update_output_path", browse="save")

        opts_card, opts = self._make_titled_card(frm, "Правила актуализации", padding=(8, 6))
        opts_card.pack(fill=tk.X, pady=(12, 8))
        self.snt_update_transfer_custom_var = tk.BooleanVar(value=bool(self.cfg.get("snt_update_transfer_custom_columns", True)))
        ttk.Checkbutton(opts, text="Переносить все пользовательские колонки", variable=self.snt_update_transfer_custom_var).pack(anchor="w")
        self.snt_update_rosreestr_fields_var = tk.BooleanVar(value=bool(self.cfg.get("snt_update_rosreestr_fields", True)))
        ttk.Checkbutton(opts, text="Обновлять поля Росреестра", variable=self.snt_update_rosreestr_fields_var).pack(anchor="w")
        self.snt_update_mark_owner_change_var = tk.BooleanVar(value=bool(self.cfg.get("snt_update_mark_owner_change", True)))
        ttk.Checkbutton(opts, text="Помечать возможную смену собственника по изменению номера права", variable=self.snt_update_mark_owner_change_var).pack(anchor="w")
        self.snt_update_keep_missing_var = tk.BooleanVar(value=bool(self.cfg.get("snt_update_keep_missing", True)))
        ttk.Checkbutton(opts, text="Не удалять старые строки, если объект не найден в новом парсинге", variable=self.snt_update_keep_missing_var).pack(anchor="w")
        self.snt_update_add_new_objects_var = tk.BooleanVar(value=bool(self.cfg.get("snt_update_add_new_objects", True)))
        ttk.Checkbutton(opts, text="Добавлять новые объекты из нового парсинга", variable=self.snt_update_add_new_objects_var).pack(anchor="w")

        btns = ttk.Frame(frm)
        btns.pack(fill=tk.X, pady=(8, 8))
        ttk.Button(btns, text="Сохранить настройки", command=self.save_snt_update_settings).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(btns, text="Выполнить актуализацию", command=self.run_snt_update, style="Primary.TButton").pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(btns, text="Открыть папку результата", command=self.open_snt_update_output_folder).pack(side=tk.LEFT)

        log_card, log_frame = self._make_titled_card(frm, "Лог актуализации СНТ", padding=6)
        log_card.pack(fill=tk.BOTH, expand=True, pady=(8, 0))
        self.snt_update_log = tk.Text(log_frame, height=12, wrap="word", font=("Consolas", 10), undo=False)
        scroll = ttk.Scrollbar(log_frame, orient=tk.VERTICAL, command=self.snt_update_log.yview)
        self.snt_update_log.configure(yscrollcommand=scroll.set)
        self.snt_update_log.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scroll.pack(side=tk.RIGHT, fill=tk.Y)
        self.bind_editable_widget(self.snt_update_log)

    def _browse_snt_update(self, key: str, mode: str) -> None:
        initial = self.snt_update_vars.get(key).get() if hasattr(self, "snt_update_vars") and key in self.snt_update_vars else ""
        initial_dir = self._initial_dir_for_key(key, initial)
        if mode == "file":
            path = filedialog.askopenfilename(
                title="Выберите Excel-файл",
                initialdir=initial_dir,
                initialfile=Path(initial).name if initial else "",
                filetypes=[("Excel", "*.xlsx *.xlsm"), ("Все файлы", "*.*")],
            )
        elif mode == "save":
            path = filedialog.asksaveasfilename(
                title="Сохранить актуализированный реестр",
                initialdir=initial_dir,
                initialfile=Path(initial).name or "updated_snt_registry.xlsx",
                defaultextension=".xlsx",
                filetypes=[("Excel", "*.xlsx"), ("Все файлы", "*.*")],
            )
        else:
            path = ""
        if path:
            self.snt_update_vars[key].set(path)
            self._remember_dir_for_key(key, path)

    def collect_snt_update_cfg(self) -> dict[str, Any]:
        cfg = self.cfg.copy()
        for key, var in getattr(self, "snt_update_vars", {}).items():
            cfg[key] = var.get().strip()
        cfg["snt_update_transfer_custom_columns"] = bool(getattr(self, "snt_update_transfer_custom_var", tk.BooleanVar(value=True)).get())
        cfg["snt_update_rosreestr_fields"] = bool(getattr(self, "snt_update_rosreestr_fields_var", tk.BooleanVar(value=True)).get())
        cfg["snt_update_mark_owner_change"] = bool(getattr(self, "snt_update_mark_owner_change_var", tk.BooleanVar(value=True)).get())
        cfg["snt_update_keep_missing"] = bool(getattr(self, "snt_update_keep_missing_var", tk.BooleanVar(value=True)).get())
        cfg["snt_update_add_new_objects"] = bool(getattr(self, "snt_update_add_new_objects_var", tk.BooleanVar(value=True)).get())
        return cfg

    def save_snt_update_settings(self) -> dict[str, Any]:
        cfg = self.collect_snt_update_cfg()
        self.cfg.update(cfg)
        save_config(self.config_path, self.cfg)
        self.log_snt_update(f"Настройки актуализации СНТ сохранены: {self.config_path}")
        return cfg

    def log_snt_update(self, msg: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}\n"
        if hasattr(self, "snt_update_log"):
            self.snt_update_log.insert(tk.END, line)
            self.snt_update_log.see(tk.END)
        else:
            self.log(msg)

    def open_snt_update_output_folder(self) -> None:
        cfg = self.collect_snt_update_cfg()
        raw = cfg.get("snt_update_output_path") or cfg.get("snt_update_old_registry_path") or "."
        path = Path(str(raw))
        folder = path.parent if path.suffix else path
        if not folder.is_absolute():
            folder = self.base_dir / folder
        open_folder(folder)

    def run_snt_update(self) -> None:
        cfg = self.save_snt_update_settings()
        old_path = Path(str(cfg.get("snt_update_old_registry_path") or "").strip())
        new_path = Path(str(cfg.get("snt_update_new_result_path") or "").strip())
        out_path = Path(str(cfg.get("snt_update_output_path") or "").strip())
        if not old_path:
            messagebox.showwarning(APP_TITLE, "Выберите старый рабочий реестр СНТ.")
            return
        if not new_path:
            messagebox.showwarning(APP_TITLE, "Выберите новый итоговый файл после парсинга СНТ.")
            return
        if not out_path:
            out_path = old_path.with_name("updated_" + old_path.name)
        if not old_path.is_absolute():
            old_path = self.base_dir / old_path
        if not new_path.is_absolute():
            new_path = self.base_dir / new_path
        if not out_path.is_absolute():
            out_path = self.base_dir / out_path

        def worker() -> None:
            try:
                self.log_snt_update("Начинаю актуализацию СНТ…")
                result = update_snt_registry_files(
                    old_path,
                    new_path,
                    out_path,
                    transfer_custom_columns=bool(cfg.get("snt_update_transfer_custom_columns", True)),
                    update_rosreestr_fields=bool(cfg.get("snt_update_rosreestr_fields", True)),
                    mark_owner_change=bool(cfg.get("snt_update_mark_owner_change", True)),
                    keep_missing=bool(cfg.get("snt_update_keep_missing", True)),
                    add_new_objects=bool(cfg.get("snt_update_add_new_objects", True)),
                )
                self.log_snt_update(f"Готово: {out_path}")
                for sheet, stats in (result.get("sheets") or {}).items():
                    self.log_snt_update(f"{sheet}: совпало {stats.get('matched', 0)}, изменено {stats.get('changed', 0)}, возможная смена собственника {stats.get('owner_change', 0)}, новых {stats.get('new', 0)}, не найдено {stats.get('missing', 0)}, неоднозначно {stats.get('ambiguous', 0)}")
            except Exception as e:
                self.log_snt_update("Ошибка актуализации СНТ:\n" + traceback.format_exc())
                try:
                    messagebox.showerror(APP_TITLE, f"Ошибка актуализации СНТ: {e}")
                except Exception:
                    pass

        threading.Thread(target=worker, daemon=True).start()

    def _build_match_ui(self, frm: ttk.Frame) -> None:
        title = ttk.Label(frm, text="Сопоставление нового реестра со старым", font=("Segoe UI", 14, "bold"))
        title.pack(anchor="w", pady=(0, 10))

        self.match_vars: dict[str, tk.StringVar] = {}

        grid = ttk.Frame(frm)
        grid.pack(fill=tk.X)

        def add_match_row(row: int, label: str, key: str, browse: str | None = None) -> None:
            ttk.Label(grid, text=label).grid(row=row, column=0, sticky="w", padx=(0, 8), pady=5)
            var = tk.StringVar(value=str(self.cfg.get(key, "")))
            self.match_vars[key] = var
            entry = ttk.Entry(grid, textvariable=var, width=32)
            entry.grid(row=row, column=1, sticky="nsew" if browse else "ew", pady=5)
            self.bind_editable_widget(entry)
            if browse:
                ttk.Button(grid, text="Выбрать…", command=lambda: self._browse_match(key, browse)).grid(row=row, column=2, padx=6, sticky="nsw", pady=5)

        grid.columnconfigure(1, weight=1)
        add_match_row(0, "Новый реестр после парсинга", "match_new_registry_path", browse="file")
        add_match_row(1, "Старые реестры собственников (; несколько файлов)", "match_old_registry_path", browse="file")
        add_match_row(2, "Итоговый файл сопоставления", "match_output_path", browse="save")

        opts_card, opts = self._make_titled_card(frm, "Правила сопоставления", padding=(8, 6))
        opts_card.pack(fill=tk.X, pady=(12, 8))

        self.match_transfer_shares_var = tk.BooleanVar(value=bool(self.cfg.get("match_transfer_shares", True)))
        ttk.Checkbutton(
            opts,
            text="Переносить доли из старого реестра при строгом совпадении права",
            variable=self.match_transfer_shares_var,
        ).pack(anchor="w")

        self.match_allow_contracts_var = tk.BooleanVar(value=bool(self.cfg.get("match_allow_contracts_for_empty_right", True)))
        ttk.Checkbutton(
            opts,
            text="При отсутствии номера права сопоставлять договоры приватизации, дарения и мены по номеру помещения",
            variable=self.match_allow_contracts_var,
        ).pack(anchor="w")

        self.match_expand_empty_var = tk.BooleanVar(value=bool(self.cfg.get("match_expand_empty_right_rows", True)))
        ttk.Checkbutton(
            opts,
            text="При отсутствии номера права добавлять отдельные строки для нескольких договоров или собственников",
            variable=self.match_expand_empty_var,
        ).pack(anchor="w")

        self.match_preserve_existing_var = tk.BooleanVar(value=bool(self.cfg.get("match_preserve_existing_fio", True)))
        ttk.Checkbutton(
            opts,
            text="Не перезаписывать уже заполненные ФИО, только дозаполнять пустые строки",
            variable=self.match_preserve_existing_var,
        ).pack(anchor="w")

        self.match_allow_address_surname_var = tk.BooleanVar(value=bool(self.cfg.get("match_allow_address_surname", False)))
        ttk.Checkbutton(
            opts,
            text="Разрешать нестрогое сопоставление по адресу/номеру помещения и фамилии",
            variable=self.match_allow_address_surname_var,
        ).pack(anchor="w")

        match_format_row = ttk.Frame(opts)
        match_format_row.pack(anchor="w", fill=tk.X, pady=(6, 0))
        ttk.Label(match_format_row, text="Формат итогового файла:").pack(side=tk.LEFT, padx=(0, 8))
        match_format_value = str(self.cfg.get("match_oss_export_format") or self.cfg.get("oss_export_format") or "burmistr")
        self.match_oss_export_format_var = tk.StringVar(value=OSS_EXPORT_FORMAT_LABELS.get(match_format_value, "Burmistr"))
        ttk.Combobox(
            match_format_row,
            textvariable=self.match_oss_export_format_var,
            values=["Burmistr", "Roskvartal"],
            state="readonly",
            width=16,
        ).pack(side=tk.LEFT)

        btns = ttk.Frame(frm)
        btns.pack(fill=tk.X, pady=10)
        ttk.Button(btns, text="Предпросмотр распознавания", command=self.preview_reconcile).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(btns, text="Сопоставить", command=self.run_reconcile, style="Primary.TButton").pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(btns, text="Открыть папку результата", command=self.open_match_output_folder).pack(side=tk.LEFT)

        help_text = (
            "Сведения о собственниках переносятся при совпадении номера регистрации права. "
            "При отсутствии номера права возможно сопоставление договоров по номеру помещения. "
            "Спорные случаи сохраняются на отдельных листах."
        )
        ttk.Label(frm, text=help_text, foreground="#555555", wraplength=760).pack(anchor="w", pady=(8, 10))

        self.match_log = tk.Text(frm, height=10, wrap="word", font=("Consolas", 10))
        self.match_log.pack(fill=tk.BOTH, expand=True)
        self.match_log.bind("<Control-a>", lambda e: (self.match_log.tag_add("sel", "1.0", "end-1c"), "break"))
        self.match_log.bind("<Control-c>", lambda e: (self._copy_match_log_selection(), "break"))
        self.match_log.bind("<Button-3>", self.show_match_log_menu)
        self.match_log_menu = tk.Menu(self, tearoff=0)
        self.match_log_menu.add_command(label="Копировать", command=self._copy_match_log_selection)
        self.match_log_menu.add_command(label="Копировать всё", command=self._copy_match_log_all)
        self.match_log_menu.add_command(label="Выделить всё", command=lambda: self.match_log.tag_add("sel", "1.0", "end-1c"))

    def match_log_write(self, msg: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        if hasattr(self, "match_log"):
            self.match_log.insert(tk.END, f"[{ts}] {msg}\n")
            self.match_log.see(tk.END)
        self.log(msg)

    def _copy_match_log_selection(self) -> None:
        try:
            text = self.match_log.get("sel.first", "sel.last")
        except Exception:
            text = ""
        if text:
            self.clipboard_clear()
            self.clipboard_append(text)

    def _copy_match_log_all(self) -> None:
        text = self.match_log.get("1.0", "end-1c")
        self.clipboard_clear()
        self.clipboard_append(text)

    def show_match_log_menu(self, event: tk.Event) -> str:
        try:
            self.match_log_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.match_log_menu.grab_release()
        return "break"

    def _browse_match(self, key: str, mode: str) -> None:
        initial = self.match_vars.get(key).get() if hasattr(self, "match_vars") and key in self.match_vars else ""
        initial_dir = self._initial_dir_for_key(key, initial)
        if mode == "file":
            if key == "match_old_registry_path":
                paths = filedialog.askopenfilenames(
                    title="Выберите один или несколько старых реестров",
                    initialdir=initial_dir,
                    filetypes=[("Реестры", "*.xlsx *.xlsm *.xls *.docx"), ("Excel", "*.xlsx *.xlsm *.xls"), ("Word", "*.docx"), ("Все файлы", "*.*")]
                )
                path = "; ".join(paths)
            else:
                path = filedialog.askopenfilename(
                    title="Выберите новый реестр после парсинга",
                    initialdir=initial_dir,
                    initialfile=Path(initial).name if initial else "",
                    filetypes=[("Реестры Excel", "*.xlsx *.xlsm"), ("Excel", "*.xlsx *.xlsm"), ("Все файлы", "*.*")]
                )
        elif mode == "save":
            path = filedialog.asksaveasfilename(
                title="Сохранить результат сопоставления",
                initialdir=initial_dir,
                initialfile=Path(initial).name or "matched.xlsx",
                defaultextension=".xlsx",
                filetypes=[("Excel", "*.xlsx"), ("Все файлы", "*.*")]
            )
        else:
            path = ""
        if path:
            self.match_vars[key].set(path)
            self._remember_dir_for_key(key, path)
            if key == "match_new_registry_path" and hasattr(self, "match_vars") and "match_output_path" in self.match_vars:
                current_out = self.match_vars["match_output_path"].get().strip()
                if not current_out or Path(current_out).name.lower() == "matched_registry.xlsx":
                    self.match_vars["match_output_path"].set(str(build_matched_output_path(Path(path), self.base_dir / "output")))

    def collect_match_cfg(self) -> dict[str, Any]:
        cfg = self.cfg.copy()
        if hasattr(self, "match_vars"):
            for key, var in self.match_vars.items():
                cfg[key] = var.get().strip()
        cfg["match_transfer_shares"] = bool(getattr(self, "match_transfer_shares_var", tk.BooleanVar(value=True)).get())
        cfg["match_allow_contracts_for_empty_right"] = bool(getattr(self, "match_allow_contracts_var", tk.BooleanVar(value=True)).get())
        cfg["match_expand_empty_right_rows"] = bool(getattr(self, "match_expand_empty_var", tk.BooleanVar(value=True)).get())
        cfg["match_preserve_existing_fio"] = bool(getattr(self, "match_preserve_existing_var", tk.BooleanVar(value=True)).get())
        cfg["match_allow_address_surname"] = bool(getattr(self, "match_allow_address_surname_var", tk.BooleanVar(value=False)).get())
        format_label = getattr(self, "match_oss_export_format_var", tk.StringVar(value="Burmistr")).get()
        cfg["match_oss_export_format"] = OSS_EXPORT_FORMATS.get(format_label, "burmistr")
        return cfg

    def save_match_settings(self) -> dict[str, Any]:
        cfg = self.collect_match_cfg()
        self.cfg.update(cfg)
        save_config(self.config_path, self.cfg)
        return cfg

    def preview_reconcile(self) -> None:
        cfg = self.save_match_settings()
        old_paths = resolve_old_registry_paths(cfg.get("match_old_registry_path") or "")
        new_path = Path(cfg.get("match_new_registry_path") or "")
        if not old_paths or any(not p.exists() for p in old_paths):
            messagebox.showerror(APP_TITLE, "Укажите существующий старый реестр или несколько реестров через ';'.")
            return
        if not new_path.exists():
            messagebox.showerror(APP_TITLE, "Укажите существующий новый реестр.")
            return
        try:
            records = []
            for old_path in old_paths:
                records.extend(extract_old_registry_records(old_path))
            records = dedupe_old_records(records)
            reg_count = sum(1 for r in records if r.right_key and not r.is_contract)
            contract_count = sum(1 for r in records if r.right_key and r.is_contract)
            fio_count = sum(1 for r in records if r.fio_original and r.fio_original != ".")
            self.match_log_write(f"Старый реестр распознан: записей {len(records)}, с номерами регистрации {reg_count}, договоров {contract_count}, с ФИО {fio_count}.")
            for rec in records[:20]:
                self.match_log_write(f"  {rec.flat_no or '-'} | {rec.reg_number or rec.contract_text or rec.raw_right[:60]} | {rec.fio_original} | доля {rec.share or '-'}")
            if len(records) > 20:
                self.match_log_write(f"  ... показаны первые 20 записей из {len(records)}")
        except Exception as e:
            self.match_log_write("Ошибка предпросмотра:\n" + traceback.format_exc())
            messagebox.showerror(APP_TITLE, f"Ошибка предпросмотра: {e}")

    def run_reconcile(self) -> None:
        cfg = self.save_match_settings()
        new_path = Path(cfg.get("match_new_registry_path") or "")
        old_paths = resolve_old_registry_paths(cfg.get("match_old_registry_path") or "")
        output_raw = str(cfg.get("match_output_path") or "").strip()
        default_names = {"matched_registry.xlsx", "output/matched_registry.xlsx"}
        if not output_raw or output_raw.replace("\\", "/") in default_names:
            output_path = build_matched_output_path(new_path, self.base_dir / "output")
        else:
            output_path = Path(output_raw)
            if not output_path.is_absolute():
                output_path = self.base_dir / output_path
        if not new_path.exists():
            messagebox.showerror(APP_TITLE, "Укажите существующий новый реестр.")
            return
        if not old_paths or any(not p.exists() for p in old_paths):
            messagebox.showerror(APP_TITLE, "Укажите существующий старый реестр или несколько реестров через ';'.")
            return
        try:
            self.match_log_write("Начинаю сопоставление…")
            self.match_log_write("Старые реестры: " + "; ".join(str(p) for p in old_paths))
            result = reconcile_registries(
                new_path,
                old_paths,
                output_path,
                transfer_shares=bool(cfg.get("match_transfer_shares", True)),
                allow_contracts_for_empty_right=bool(cfg.get("match_allow_contracts_for_empty_right", True)),
                expand_empty_right_rows=bool(cfg.get("match_expand_empty_right_rows", True)),
                preserve_existing_fio=bool(cfg.get("match_preserve_existing_fio", True)),
                allow_address_surname_match=bool(cfg.get("match_allow_address_surname", False)),
                export_format=str(cfg.get("match_oss_export_format") or "burmistr"),
            )
            self.match_vars["match_output_path"].set(str(output_path))
            self.match_log_write(
                "Сопоставление завершено: "
                f"старых записей {result.get('old_records')}, "
                f"по номеру права {result.get('matched_by_reg')}, "
                f"по договорам {result.get('matched_by_contract')}, "
                f"адрес+фамилия {result.get('matched_by_address_surname')}, "
                f"ФИО/наименование перенесено {result.get('matched_fio')}, "
                f"совпадений без ФИО {result.get('matched_without_fio')}, "
                f"добавлено строк {result.get('expanded_rows')}, "
                f"неоднозначных {result.get('ambiguous')}, "
                f"не найдено {result.get('not_found')}."
            )
            self.match_log_write(f"Итоговый файл: {output_path}")
            if result.get("log_output"):
                self.match_log_write(f"Лог-файл: {result.get('log_output')}")
            messagebox.showinfo(APP_TITLE, f"Сопоставление завершено.\n\nФайл:\n{output_path}\n\nЛог:\n{result.get('log_output', '')}")
        except Exception as e:
            self.match_log_write("Ошибка сопоставления:\n" + traceback.format_exc())
            messagebox.showerror(APP_TITLE, f"Ошибка сопоставления: {e}")

    def open_match_output_folder(self) -> None:
        cfg = self.collect_match_cfg()
        out = Path(str(cfg.get("match_output_path") or "output/matched_registry.xlsx"))
        if not out.is_absolute():
            out = self.base_dir / out
        folder = out.parent
        folder.mkdir(parents=True, exist_ok=True)
        try:
            os.startfile(folder)  # type: ignore[attr-defined]
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть папку: {e}")

    def bind_editable_widget(self, widget: tk.Widget) -> None:
        """Добавляет нормальную вставку/копирование для полей ввода: Ctrl+V и ПКМ.

        На Windows при русской раскладке Tkinter иногда не обрабатывает Ctrl+V
        стандартно, поэтому дополнительно ловим keycode клавиш A/C/V/X.
        """
        widget.bind("<Control-v>", self._edit_paste)
        widget.bind("<Control-V>", self._edit_paste)
        widget.bind("<Control-c>", self._edit_copy)
        widget.bind("<Control-C>", self._edit_copy)
        widget.bind("<Control-x>", self._edit_cut)
        widget.bind("<Control-X>", self._edit_cut)
        widget.bind("<Control-a>", self._edit_select_all)
        widget.bind("<Control-A>", self._edit_select_all)
        widget.bind("<Control-KeyPress>", self._edit_ctrl_keypress)
        widget.bind("<Shift-Insert>", self._edit_paste)
        widget.bind("<Button-3>", self.show_edit_menu)
        widget.bind("<Button-2>", self.show_edit_menu)

    def _edit_ctrl_keypress(self, event: tk.Event) -> str | None:
        # Windows virtual-key codes: A=65, C=67, V=86, X=88.
        keycode = getattr(event, "keycode", None)
        if keycode == 86:
            return self._edit_paste(event)
        if keycode == 67:
            return self._edit_copy(event)
        if keycode == 88:
            return self._edit_cut(event)
        if keycode == 65:
            return self._edit_select_all(event)
        return None

    def _edit_select_all(self, event: tk.Event) -> str:
        widget = event.widget
        try:
            if isinstance(widget, tk.Text):
                widget.tag_add("sel", "1.0", "end-1c")
            else:
                widget.selection_range(0, "end")
            widget.focus_set()
        except Exception:
            pass
        return "break"

    def _edit_copy(self, event: tk.Event) -> str:
        widget = event.widget
        try:
            text = widget.selection_get()
            self.clipboard_clear()
            self.clipboard_append(text)
        except Exception:
            try:
                widget.event_generate("<<Copy>>")
            except Exception:
                pass
        return "break"

    def _edit_cut(self, event: tk.Event) -> str:
        widget = event.widget
        try:
            widget.event_generate("<<Cut>>")
        except Exception:
            pass
        return "break"

    def _edit_paste(self, event: tk.Event) -> str:
        widget = event.widget
        try:
            text = self.clipboard_get()
        except Exception:
            text = ""
        if text:
            try:
                if isinstance(widget, tk.Text):
                    try:
                        widget.delete("sel.first", "sel.last")
                    except Exception:
                        pass
                    widget.insert("insert", text)
                else:
                    try:
                        widget.delete("sel.first", "sel.last")
                    except Exception:
                        pass
                    widget.insert("insert", text)
            except Exception:
                try:
                    widget.event_generate("<<Paste>>")
                except Exception:
                    pass
        else:
            try:
                widget.event_generate("<<Paste>>")
            except Exception:
                pass
        return "break"

    def show_edit_menu(self, event: tk.Event) -> str:
        widget = event.widget
        try:
            widget.focus_set()
        except Exception:
            pass
        if self.edit_menu is None:
            self.edit_menu = tk.Menu(self, tearoff=0)
            self.edit_menu.add_command(label="Вырезать", command=lambda: self._edit_cut_from_focus())
            self.edit_menu.add_command(label="Копировать", command=lambda: self._edit_copy_from_focus())
            self.edit_menu.add_command(label="Вставить", command=lambda: self._edit_paste_from_focus())
            self.edit_menu.add_separator()
            self.edit_menu.add_command(label="Выделить всё", command=lambda: self._edit_select_all_from_focus())
        try:
            self.edit_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self.edit_menu.grab_release()
        return "break"

    def _focus_event(self) -> tk.Event:
        ev = tk.Event()
        ev.widget = self.focus_get()
        return ev

    def _edit_cut_from_focus(self) -> None:
        self._edit_cut(self._focus_event())

    def _edit_copy_from_focus(self) -> None:
        self._edit_copy(self._focus_event())

    def _edit_paste_from_focus(self) -> None:
        self._edit_paste(self._focus_event())

    def _edit_select_all_from_focus(self) -> None:
        self._edit_select_all(self._focus_event())

    def _initial_dir_for_key(self, key: str, current_value: str = "") -> str:
        dir_key_map = {
            "template_path": "last_dir_template",
            "output_path": "last_dir_output",
            "manual_unit_file_path": "last_dir_manual_queue",
            "cadastral_queue_file_path": "last_dir_cadastral_queue",
            "browser_profile_dir": "last_dir_browser_profile",
            "match_new_registry_path": "last_dir_new_registry",
            "match_old_registry_path": "last_dir_old_registry",
            "match_output_path": "last_dir_match_output",
        }
        cfg_key = dir_key_map.get(key)
        saved = str(self.cfg.get(cfg_key, "") or "").strip() if cfg_key else ""
        if saved and Path(saved).exists():
            return saved

        if current_value:
            first = str(current_value).split(";")[0].strip().strip('"')
            p = Path(first)
            if p.exists():
                return str(p if p.is_dir() else p.parent)
            if p.parent and str(p.parent) != "." and p.parent.exists():
                return str(p.parent)

        return str(self.base_dir)

    def _remember_dir_for_key(self, key: str, selected_path: str) -> None:
        if not selected_path:
            return
        dir_key_map = {
            "template_path": "last_dir_template",
            "output_path": "last_dir_output",
            "manual_unit_file_path": "last_dir_manual_queue",
            "cadastral_queue_file_path": "last_dir_cadastral_queue",
            "browser_profile_dir": "last_dir_browser_profile",
            "match_new_registry_path": "last_dir_new_registry",
            "match_old_registry_path": "last_dir_old_registry",
            "match_output_path": "last_dir_match_output",
        }
        cfg_key = dir_key_map.get(key)
        if not cfg_key:
            return
        first = str(selected_path).split(";")[0].strip().strip('"')
        p = Path(first)
        folder = p if p.is_dir() else p.parent
        if folder and str(folder) != ".":
            self.cfg[cfg_key] = str(folder)
            try:
                save_config(self.config_path, self.cfg)
            except Exception:
                pass

    def _browse(self, key: str, mode: str) -> None:
        initial = self.vars.get(key).get() if key in self.vars else ""
        initial_dir = self._initial_dir_for_key(key, initial)
        if mode == "file":
            if key == "manual_unit_file_path":
                path = filedialog.askopenfilename(
                    title="Выберите файл ручной очереди",
                    initialdir=initial_dir,
                    initialfile=Path(initial).name if initial else "",
                    filetypes=[
                        ("Списки номеров", "*.txt *.csv *.xlsx *.xlsm *.docx"),
                        ("Текст", "*.txt *.csv"),
                        ("Excel", "*.xlsx *.xlsm"),
                        ("Word", "*.docx"),
                        ("Все файлы", "*.*"),
                    ],
                )
            else:
                path = filedialog.askopenfilename(
                    title="Выберите файл",
                    initialdir=initial_dir,
                    initialfile=Path(initial).name if initial else "",
                    filetypes=[("Excel", "*.xlsx *.xlsm"), ("Все файлы", "*.*")]
                )
        elif mode == "save":
            path = filedialog.asksaveasfilename(
                title="Сохранить как",
                initialdir=initial_dir,
                initialfile=Path(initial).name or "result.xlsx",
                defaultextension=".xlsx",
                filetypes=[("Excel", "*.xlsx"), ("Все файлы", "*.*")]
            )
        else:
            path = filedialog.askdirectory(title="Выберите папку", initialdir=initial_dir)
        if path:
            self.vars[key].set(path)
            self._remember_dir_for_key(key, path)

    def _build_parser_action_bar(self, parent, prefix: str, start_title: str, start_command) -> None:
        """Same fixed controls and original callbacks in ОСС, СНТ and ГСК."""
        bar = ttk.Frame(parent, style="Page.TFrame")
        bar.pack(fill=tk.X, pady=(0, 4))
        for suffix, title, command, style in (
            ("start_btn", start_title, start_command, "Primary.TButton"),
            ("continue_btn", "Продолжить после входа/капчи", self.continue_manual, "Primary.TButton"),
            ("pause_btn", "Пауза", self.toggle_pause, "TButton"),
            ("stop_btn", "Стоп", self.stop_worker, "Stop.TButton"),
        ):
            button = ttk.Button(bar, text=title, command=command, style=style)
            button.pack(side=tk.LEFT, padx=(0, 6))
            setattr(self, prefix + suffix, button)

    def _build_parser_log_panel(self, parent, title: str, mode: str):
        panel, panel_content = self._make_titled_card(parent, title, padding=4)
        panel.pack(fill=tk.BOTH, expand=True, pady=(3, 0))
        toolbar = ttk.Frame(panel_content)
        toolbar.pack(fill=tk.X, pady=(0, 4))
        body = ttk.Frame(panel_content)
        body.pack(fill=tk.BOTH, expand=True)
        widget = tk.Text(body, height=4, wrap="word", font=("Consolas", 10), undo=False,
                         background="#F8FAFC", foreground="#334155", padx=8, pady=3)
        scroll = ttk.Scrollbar(body, orient=tk.VERTICAL, command=widget.yview)
        widget.configure(yscrollcommand=scroll.set)
        widget.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        scroll.pack(side=tk.RIGHT, fill=tk.Y)

        actions = (
            ("Копировать выделенное", lambda: self.copy_selected_log(widget)),
            ("Копировать весь лог", lambda: self.copy_all_log(widget)),
            ("Выделить весь лог", lambda: self.select_all_log(widget)),
            ("Сохранить в TXT", lambda: self.save_log_txt(widget, mode)),
            ("Очистить лог", lambda: self.clear_log(widget)),
        )
        widget._expanded_log = False
        self._parser_logs[parent] = widget

        limit_row = ttk.Frame(parent, style="Page.TFrame")
        limit_text = tk.StringVar(value="")
        ttk.Label(limit_row, textvariable=limit_text, style="Page.TLabel").pack(side=tk.LEFT)
        limit_button = ttk.Button(limit_row, text="Проверить сейчас", command=self._check_limit_now)
        limit_button.pack(side=tk.RIGHT)
        self._limit_rows[mode] = (limit_row, limit_text, limit_button, panel)

        def toggle_log_height():
            widget._expanded_log = not widget._expanded_log
            expand_button.configure(text="Авторазмер лога" if widget._expanded_log else "Развернуть лог")
            self.adjust_log_heights()

        expand_button = ttk.Button(toolbar, text="Развернуть лог", command=toggle_log_height)
        expand_button.pack(side=tk.RIGHT)
        widget._expand_button = expand_button
        menu = tk.Menu(widget, tearoff=0)
        for label, command in actions:
            if label != "Выделить весь лог":
                ttk.Button(toolbar, text=label, command=command).pack(side=tk.LEFT, padx=(0, 4))
            menu.add_command(label=label, command=command)

        def select_all(_event):
            self.select_all_log(widget)
            return "break"

        def copy_selected(_event):
            self.copy_selected_log(widget)
            return "break"

        for sequence in ("<Control-a>", "<Control-A>"):
            widget.bind(sequence, select_all)
        for sequence in ("<Control-c>", "<Control-C>"):
            widget.bind(sequence, copy_selected)
        widget.bind("<Control-KeyPress>", self._log_ctrl_keypress)
        widget.bind("<Button-3>", lambda event: self.show_log_menu(event, menu))
        return widget

    def select_all_log(self, widget=None) -> None:
        widget = self.log_text if widget is None else widget
        widget.tag_add("sel", "1.0", "end-1c")
        widget.focus_set()

    def copy_selected_log(self, widget=None) -> None:
        widget = self.log_text if widget is None else widget
        try:
            text = widget.get("sel.first", "sel.last")
        except tk.TclError:
            text = ""
        if text:
            self.clipboard_clear()
            self.clipboard_append(text)

    def copy_all_log(self, widget=None) -> None:
        widget = self.log_text if widget is None else widget
        text = widget.get("1.0", "end-1c")
        self.clipboard_clear()
        self.clipboard_append(text)

    def clear_log(self, widget) -> None:
        if not widget.get("1.0", "end-1c"):
            return
        if messagebox.askyesno(APP_TITLE, "Очистить текст лога в этой вкладке?\n\nExcel, файлы и прогресс парсинга не изменятся."):
            widget.delete("1.0", tk.END)

    def save_log_txt(self, widget, mode: str) -> None:
        text = widget.get("1.0", "end-1c")
        if not text:
            messagebox.showinfo(APP_TITLE, "Лог пуст.")
            return
        key = "output" if mode == "gsk" else "snt_output_path" if mode == "snt" else "output_path"
        variables = self.gsk_vars if mode == "gsk" else self.snt_vars if mode == "snt" else self.vars
        default_output = {"gsk": "output/gsk/result.xlsx", "snt": SNT_DEFAULT_OUTPUT_PATH}.get(mode, "output/result.xlsx")
        value = variables[key].get() if key in variables else self.cfg.get(key, default_output)
        output = Path(normalize_snt_output_setting(value) if mode == "snt" else str(value or default_output))
        if not output.is_absolute():
            output = self.base_dir / output
        initial_dir = output.parent if output.parent.is_dir() else self.base_dir
        path = filedialog.asksaveasfilename(
            title="Сохранить лог в TXT",
            initialdir=str(initial_dir),
            initialfile=f"log_{mode}_{datetime.now():%Y%m%d_%H%M%S}.txt",
            defaultextension=".txt",
            filetypes=[("Текстовые файлы", "*.txt"), ("Все файлы", "*.*")],
        )
        if not path:
            return
        try:
            Path(path).write_text(text, encoding="utf-8-sig")
        except (OSError, UnicodeError) as exc:
            messagebox.showerror(APP_TITLE, f"Не удалось сохранить лог: {exc}")
            return
        messagebox.showinfo(APP_TITLE, f"Лог сохранён:\n{path}")

    def show_log_menu(self, event: tk.Event, menu) -> str:
        try:
            menu.tk_popup(event.x_root, event.y_root)
        finally:
            menu.grab_release()
        return "break"

    def _log_ctrl_keypress(self, event: tk.Event) -> str | None:
        # Windows virtual-key codes work in the Russian keyboard layout too.
        keycode = getattr(event, "keycode", None)
        if keycode == 65:
            self.select_all_log(event.widget)
            return "break"
        if keycode == 67:
            self.copy_selected_log(event.widget)
            return "break"
        return None

    def profiles_dir(self) -> Path:
        d = self.base_dir / "profiles"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def safe_profile_name(self, name: str) -> str:
        name = re.sub(r"[<>:\"/\\|?*.,;№]+", " ", name or "").strip()
        name = re.sub(r"\s+", "_", name)
        return name or "profile"

    def refresh_profiles(self) -> None:
        try:
            names = sorted(p.stem for p in self.profiles_dir().glob("*.json"))
            if hasattr(self, "profile_combo"):
                self.profile_combo.configure(values=names)
                current = self.profile_var.get().strip() if hasattr(self, "profile_var") else ""
                if current and current not in names:
                    self.profile_var.set("")
        except Exception as e:
            self.log(f"Не удалось обновить список профилей: {e}")

    def profile_path_by_name(self, name: str) -> Path:
        return self.profiles_dir() / f"{self.safe_profile_name(name)}.json"

    def ask_profile_name(self, initial: str = "") -> str | None:
        win = tk.Toplevel(self)
        win.title("Сохранить профиль")
        win.transient(self)
        win.grab_set()
        win.geometry("560x150")
        win.minsize(480, 140)

        frm = ttk.Frame(win, padding=12)
        frm.pack(fill=tk.BOTH, expand=True)

        ttk.Label(frm, text="Название профиля:").pack(anchor="w")
        var = tk.StringVar(value=initial)
        entry = ttk.Entry(frm, textvariable=var, width=70)
        entry.pack(fill=tk.X, pady=(6, 12))
        self.bind_editable_widget(entry)

        result: dict[str, str | None] = {"value": None}

        def ok() -> None:
            value = var.get().strip()
            if not value:
                messagebox.showwarning(APP_TITLE, "Введите название профиля.", parent=win)
                return
            result["value"] = value
            win.destroy()

        def cancel() -> None:
            result["value"] = None
            win.destroy()

        btns = ttk.Frame(frm)
        btns.pack(fill=tk.X)
        ttk.Button(btns, text="OK", command=ok).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(btns, text="Отмена", command=cancel).pack(side=tk.LEFT)

        entry.focus_set()
        entry.selection_range(0, "end")
        win.bind("<Return>", lambda _e: ok())
        win.bind("<Escape>", lambda _e: cancel())
        self.wait_window(win)
        return result["value"]

    def save_profile(self) -> None:
        cfg = self.collect_cfg()
        selected = self.profile_var.get().strip() if hasattr(self, "profile_var") else ""
        default_name = selected or filename_slug(house_address_from_prefix(str(cfg.get("address_prefix", ""))) or "profile")
        name = self.ask_profile_name(default_name)
        if not name:
            return
        path = self.profile_path_by_name(name)
        if path.exists() and not messagebox.askyesno(APP_TITLE, f"Профиль уже существует. Перезаписать?\n\n{path}"):
            return
        with path.open("w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
        self.refresh_profiles()
        self.profile_var.set(path.stem)
        self.log(f"Профиль сохранён: {path}")

    def load_profile(self) -> None:
        if self._transport_task_running():
            messagebox.showinfo(APP_TITLE, "Завершите текущую задачу перед загрузкой профиля.")
            return
        selected = self.profile_var.get().strip() if hasattr(self, "profile_var") else ""
        path: Path | None = None
        if selected:
            path = self.profile_path_by_name(selected)
            if not path.exists():
                path = None
        if path is None:
            chosen = filedialog.askopenfilename(title="Выберите профиль", initialdir=str(self.profiles_dir()), filetypes=[("JSON", "*.json"), ("Все файлы", "*.*")])
            if not chosen:
                return
            path = Path(chosen)
        try:
            with path.open("r", encoding="utf-8") as f:
                cfg = json.load(f)
            if not isinstance(cfg, dict):
                raise ValueError("Профиль не является JSON-объектом")
            # Legacy profiles stored the former on-by-default value.
            # A profile saved after the migration retains the user's explicit choice.
            choices = {"quiet_api_mode": cfg.get("quiet_api_mode") is True}
            if "snt_quiet_api_mode" in cfg:
                choices["snt_quiet_api_mode"] = cfg["snt_quiet_api_mode"] is True
            persist_transport_preferences(self.config_path, choices)
            self.cfg = dict(self.cfg, **migrate_legacy_address_variants(cfg))
            self.cfg["snt_output_path"] = normalize_snt_output_setting(self.cfg.get("snt_output_path"))
            for key in ("quiet_api_interval_seconds", "quiet_limit_initial_seconds", "quiet_limit_repeat_seconds"):
                self.cfg[key] = cfg.get(key, DEFAULT_CONFIG[key])
            for key, var in self.vars.items():
                if key in self.cfg:
                    var.set(str(self.cfg.get(key, "")))
            for key, var in getattr(self, "snt_vars", {}).items():
                stored_key = "snt_" + key if key in SNT_SHARED_SETTINGS else key
                if stored_key in self.cfg:
                    var.set(str(self.cfg.get(stored_key, "")))
            for key, var in getattr(self, "snt_update_vars", {}).items():
                if key in self.cfg:
                    var.set(str(self.cfg.get(key, "")))
            self.search_numbered_var.set(bool(self.cfg.get("search_numbered_units", True)))
            self.try_variants_var.set(bool(self.cfg.get("try_address_variants", False)))
            self.quiet_api_var.set(cfg.get("quiet_api_mode") is True)
            self.cfg["quiet_api_mode"] = self.quiet_api_var.get()
            if hasattr(self, "snt_quiet_api_var"):
                self.snt_quiet_api_var.set(self.cfg.get("snt_quiet_api_mode") is True)
            self.strict_street_var.set(bool(self.cfg.get("strict_street_match", False)))
            self.strict_house_var.set(bool(self.cfg.get("strict_house_match", True)))
            self.include_unnumbered_var.set(bool(self.cfg.get("include_unnumbered_house_objects", False)))
            self.auto_output_filename_var.set(bool(self.cfg.get("auto_output_filename", True)))
            if hasattr(self, "snt_auto_output_filename_var"):
                self.snt_auto_output_filename_var.set(bool(self.cfg.get("snt_auto_output_filename", True)))
            for key, attr in (("search_numbered_units", "snt_search_numbered_var"), ("resume_enabled", "snt_resume_enabled_var"),
                              ("skip_done_units", "snt_skip_done_units_var"), ("skip_done_cadastrals", "snt_skip_done_cadastrals_var")):
                if hasattr(self, attr):
                    getattr(self, attr).set(bool(self.cfg.get("snt_" + key, True)))
            if hasattr(self, "snt_append_existing_var"):
                self.snt_append_existing_var.set(bool(self.cfg.get("snt_append_existing", True)))
            if hasattr(self, "snt_include_actual_var"):
                self.snt_include_actual_var.set(bool(self.cfg.get("snt_include_actual", True)))
            if hasattr(self, "snt_include_redeemed_var"):
                self.snt_include_redeemed_var.set(bool(self.cfg.get("snt_include_redeemed", True)))
            if hasattr(self, "snt_write_buildings_var"):
                self.snt_write_buildings_var.set(bool(self.cfg.get("snt_write_buildings", True)))
            if hasattr(self, "snt_write_not_found_var"):
                self.snt_write_not_found_var.set(bool(self.cfg.get("snt_write_not_found", True)))
            if hasattr(self, "snt_try_address_variants_var"):
                self.snt_try_address_variants_var.set(bool(self.cfg.get("snt_try_address_variants", False)))
            mode_value = str(self.cfg.get("parser_mode") or ("cadastral" if self.cfg.get("collect_cadastral_only") else "oss"))
            if hasattr(self, "parser_mode_var"):
                self.parser_mode_var.set(PARSER_MODE_LABELS.get(mode_value, "Реестр для ОСС") if mode_value in {"oss", "full", "cadastral"} else "Реестр для ОСС")
            if hasattr(self, "oss_export_format_var"):
                self.oss_export_format_var.set(OSS_EXPORT_FORMAT_LABELS.get(str(self.cfg.get("oss_export_format") or "burmistr"), "Burmistr"))
            self.pause_preset_var.set(self._normalize_pause_preset_value(self.cfg.get("pause_preset", "Обычно")))
            if hasattr(self, "snt_pause_preset_var"):
                self.snt_pause_preset_var.set(self._normalize_pause_preset_value(self.cfg.get("snt_pause_preset", "Обычно")))
            self._refresh_oss_transport_ui()
            self._refresh_snt_transport_ui()
            self.update_progress_label()
            self.update_snt_progress_label()
            self.refresh_profiles()
            self.profile_var.set(path.stem)
            self.log(f"Профиль загружен: {path}")
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось загрузить профиль: {e}")

    def delete_profile(self) -> None:
        selected = self.profile_var.get().strip() if hasattr(self, "profile_var") else ""
        path: Path | None = None
        if selected:
            path = self.profile_path_by_name(selected)
        if path is None or not path.exists():
            chosen = filedialog.askopenfilename(title="Выберите профиль для удаления", initialdir=str(self.profiles_dir()), filetypes=[("JSON", "*.json"), ("Все файлы", "*.*")])
            if not chosen:
                return
            path = Path(chosen)
        if messagebox.askyesno(APP_TITLE, f"Удалить профиль?\n\n{path}"):
            try:
                path.unlink()
                self.log(f"Профиль удалён: {path}")
                self.refresh_profiles()
                if hasattr(self, "profile_var"):
                    self.profile_var.set("")
            except Exception as e:
                messagebox.showerror(APP_TITLE, f"Не удалось удалить профиль: {e}")

    def show_preview(self) -> None:
        cfg = self.collect_cfg()
        lines: list[str] = []
        address_prefix = str(cfg.get("address_prefix") or "")
        start_flat = int(cfg.get("start_flat") or 1)
        end_flat = int(cfg.get("end_flat") or start_flat)
        try_variants = bool(cfg.get("try_address_variants", False))

        lines.append("ПРЕДПРОСМОТР ПОИСКОВЫХ ЗАПРОСОВ")
        lines.append("")
        try:
            unit_queue = build_full_unit_queue(
                start_flat,
                end_flat,
                cfg.get("extra_unit_numbers", ""),
                cfg.get("manual_unit_numbers", ""),
                cfg.get("manual_unit_file_path", ""),
                include_range=bool(cfg.get("search_numbered_units", True)),
            )
        except Exception as e:
            unit_queue = build_full_unit_queue(
                start_flat,
                end_flat,
                cfg.get("extra_unit_numbers", ""),
                cfg.get("manual_unit_numbers", ""),
                "",
                include_range=bool(cfg.get("search_numbered_units", True)),
            )
            lines.append(f"Файл ручной очереди не прочитан: {e}")
            lines.append("")
        lines.append("Очередь номеров:")
        lines.append(", ".join(unit_queue) if unit_queue else "(пусто)")
        lines.append("")
        for flat in unit_queue[:31]:
            variants = build_search_addresses(address_prefix, str(flat), enabled=try_variants)
            lines.append(f"№ {flat}:")
            for v in variants:
                lines.append(f"  - {v}")
            lines.append("")
        if len(unit_queue) > 31:
            lines.append(f"... показан 31 номер из очереди {len(unit_queue)}")
        if not cfg.get("search_numbered_units", True):
            lines.append("")
            lines.append("Диапазон квартир/помещений выключен; используется только ручная очередь, если она заполнена.")

        if cfg.get("include_unnumbered_house_objects", False):
            lines.append("")
            lines.append("Поиск помещений без номеров / голый адрес дома:")
            lines.append(f"  - {house_address_from_prefix(address_prefix)}")
        if cfg.get("collect_cadastral_only", False):
            lines.append("")
            lines.append("Режим: только собрать кадастровые номера, карточки не открывать.")

        win = tk.Toplevel(self)
        win.title("Предпросмотр поиска")
        win.geometry("900x650")
        txt = tk.Text(win, wrap="word", font=("Consolas", 10))
        txt.pack(fill=tk.BOTH, expand=True)
        txt.insert("1.0", "\n".join(lines))
        txt.configure(state="normal")
        self.bind_editable_widget(txt)


    def enable_cadastral_queue_mode_from_ui(self, log_message: bool = True) -> None:
        if hasattr(self, "parser_mode_var"):
            self.parser_mode_var.set("Реестр по списку кадастровых номеров")
        try:
            self._refresh_oss_mode_ui()
            self.update_progress_label()
        except Exception:
            pass
        if log_message:
            self.log("Включён режим: Реестр по списку кадастровых номеров. Для запуска нажмите «Старт».")

    def disable_cadastral_queue_mode_from_ui(self, log_message: bool = True) -> None:
        if hasattr(self, "parser_mode_var"):
            self.parser_mode_var.set("Реестр для ОСС")
        try:
            self._refresh_oss_mode_ui()
            self.update_progress_label()
        except Exception:
            pass
        if log_message:
            self.log("Режим списка КН выключен. Активен обычный режим: Реестр для ОСС.")

    def prepare_start_from_ui(self) -> bool:
        cfg = self.collect_cfg()
        mode = str(cfg.get("parser_mode") or "oss")
        cad_path = str(cfg.get("cadastral_queue_file_path") or "").strip()

        if cfg.get("quiet_api_mode") and not quiet_api_enabled(cfg):
            messagebox.showwarning(APP_TITLE, "Тихий режим доступен для ОСС (Burmistr и Roskvartal), полных сведений и режима «Кадастровые номера» без поиска помещений без номеров. Для остальных задач выберите визуальный режим в верхней части вкладки.")
            return False
        if mode == "cad_queue":
            if not cad_path:
                messagebox.showwarning(APP_TITLE, "Для режима «Реестр по списку кадастровых номеров» сначала выберите Excel/TXT со списком КН.")
                return False
            return True

        # Выбранный ранее файл списка КН сам по себе больше не переключает режим.
        return True

    def preview_cadastral_queue_file(self) -> None:
        path = ""
        try:
            path = str(self.vars.get("cadastral_queue_file_path").get() if "cadastral_queue_file_path" in self.vars else "").strip()
        except Exception:
            path = ""

        if not path:
            messagebox.showwarning(APP_TITLE, "Сначала выберите Excel/TXT со списком кадастровых номеров.")
            return

        try:
            text = cadastral_queue_preview_text(path, max_items=80)
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось проверить файл списка КН:\n{e}")
            return

        win = tk.Toplevel(self)
        win.title("Проверка списка кадастровых номеров")
        win.geometry("980x640")
        win.minsize(760, 420)

        frame = ttk.Frame(win, padding=6)
        frame.pack(fill=tk.BOTH, expand=True)

        txt = tk.Text(frame, wrap="none", font=("Consolas", 10), undo=False)
        yscroll = ttk.Scrollbar(frame, orient=tk.VERTICAL, command=txt.yview)
        xscroll = ttk.Scrollbar(frame, orient=tk.HORIZONTAL, command=txt.xview)
        txt.configure(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)

        txt.grid(row=0, column=0, sticky="nsew")
        yscroll.grid(row=0, column=1, sticky="ns")
        xscroll.grid(row=1, column=0, sticky="ew")

        frame.rowconfigure(0, weight=1)
        frame.columnconfigure(0, weight=1)

        txt.insert("1.0", text)
        txt.configure(state="normal")
        self.bind_editable_widget(txt)

        buttons = ttk.Frame(win, padding=(6, 0, 6, 6))
        buttons.pack(fill=tk.X)
        ttk.Button(buttons, text="Включить режим списка КН", command=self.enable_cadastral_queue_mode_from_ui).pack(side=tk.LEFT, padx=(0, 8))
        ttk.Button(buttons, text="Закрыть", command=win.destroy).pack(side=tk.LEFT)

    def collect_cfg(self) -> dict[str, Any]:
        cfg = self.cfg.copy()
        cfg["search_numbered_units"] = bool(getattr(self, "search_numbered_var", tk.BooleanVar(value=True)).get())
        cfg["try_address_variants"] = bool(getattr(self, "try_variants_var", tk.BooleanVar(value=False)).get())
        cfg["quiet_api_mode"] = bool(getattr(self, "quiet_api_var", tk.BooleanVar(value=False)).get())
        cfg["address_variants_default_off_applied"] = True
        cfg["strict_street_match"] = bool(getattr(self, "strict_street_var", tk.BooleanVar(value=False)).get())
        cfg["strict_house_match"] = bool(getattr(self, "strict_house_var", tk.BooleanVar(value=True)).get())
        cfg["include_unnumbered_house_objects"] = bool(getattr(self, "include_unnumbered_var", tk.BooleanVar(value=False)).get())
        cfg["auto_output_filename"] = bool(getattr(self, "auto_output_filename_var", tk.BooleanVar(value=True)).get())
        mode_label = getattr(self, "parser_mode_var", tk.StringVar(value="Реестр для ОСС")).get()
        cfg["parser_mode"] = PARSER_MODES.get(mode_label, "oss")
        if cfg["parser_mode"] == "snt":
            cfg["parser_mode"] = "oss"
        format_label = getattr(self, "oss_export_format_var", tk.StringVar(value="Burmistr")).get()
        cfg["oss_export_format"] = OSS_EXPORT_FORMATS.get(format_label, "burmistr")
        cfg["collect_cadastral_only"] = cfg["parser_mode"] == "cadastral"
        cfg["resume_enabled"] = bool(getattr(self, "resume_enabled_var", tk.BooleanVar(value=True)).get())
        cfg["skip_done_units"] = bool(getattr(self, "skip_done_units_var", tk.BooleanVar(value=True)).get())
        cfg["skip_done_cadastrals"] = bool(getattr(self, "skip_done_cadastrals_var", tk.BooleanVar(value=True)).get())
        cfg["cadastral_queue_validate_address"] = bool(getattr(self, "cadastral_queue_validate_address_var", tk.BooleanVar(value=True)).get())
        cfg["pause_preset"] = getattr(self, "pause_preset_var", tk.StringVar(value="Обычно")).get()
        for key, var in self.vars.items():
            value: Any = var.get().strip()
            if key in {"start_flat", "end_flat", "retry_count", "slow_mo_ms", "rate_limit_retry_count", "unnumbered_max_pages"}:
                try:
                    value = int(value)
                except Exception:
                    value = DEFAULT_CONFIG.get(key)
            if key in {"pause_min_seconds", "pause_max_seconds", "retry_delay_seconds", "rate_limit_pause_seconds", "quiet_api_interval_seconds", "quiet_limit_initial_seconds", "quiet_limit_repeat_seconds"}:
                try:
                    value = float(value)
                except Exception:
                    value = DEFAULT_CONFIG.get(key)
            cfg[key] = value
        preset = self._normalize_pause_preset_value(cfg.get("pause_preset") or "Обычно")
        cfg["pause_preset"] = preset
        if preset in SPEED_PRESETS:
            cfg["pause_min_seconds"], cfg["pause_max_seconds"] = SPEED_PRESETS[preset]
            if "pause_min_seconds" in self.vars:
                self.vars["pause_min_seconds"].set(str(cfg["pause_min_seconds"]))
            if "pause_max_seconds" in self.vars:
                self.vars["pause_max_seconds"].set(str(cfg["pause_max_seconds"]))
        if cfg.get("quiet_api_mode"):
            for key, default, minimum in (
                ("quiet_api_interval_seconds", 3.0, QUIET_MIN_INTERVAL_SECONDS),
                ("quiet_limit_initial_seconds", 600.0, QUIET_LIMIT_INITIAL_MIN),
                ("quiet_limit_repeat_seconds", 120.0, QUIET_LIMIT_REPEAT_MIN),
            ):
                cfg[key] = quiet_seconds(cfg.get(key), default, minimum)
        return cfg

    def current_progress_path(self) -> Path:
        cfg = self.collect_cfg()
        start_flat = int(cfg.get("start_flat") or 1)
        end_flat = int(cfg.get("end_flat") or start_flat)
        address_prefix = str(cfg.get("address_prefix") or "").strip()
        house = house_address_from_prefix(address_prefix) or address_prefix or "house"
        mode = str(cfg.get("parser_mode") or "oss").strip()
        if mode == "cad_queue":
            queue_path = str(cfg.get("cadastral_queue_file_path") or "").strip()
            source = Path(queue_path).stem if queue_path else house
            slug = filename_slug(f"cad_queue_{source}") or "cad_queue"
            return self.base_dir / "state" / f"progress_{slug}.json"
        mode_prefix = mode if mode in {"oss", "full", "cadastral"} else "oss"
        if mode == "oss" and str(cfg.get("oss_export_format") or "burmistr") == "roskvartal":
            mode_prefix += "_roskvartal"
        if quiet_api_enabled(cfg):
            mode_prefix += "_quiet"
        slug = filename_slug(f"{mode_prefix}_{house}_kv_{start_flat}-{end_flat}") or f"progress_{mode_prefix}"
        return self.base_dir / "state" / f"progress_{slug}.json"

    def reset_progress_from_ui(self) -> None:
        path = self.current_progress_path()
        if not path.exists():
            messagebox.showinfo(APP_TITLE, f"Служебный файл прогресса не найден:\n{path}")
            return
        if messagebox.askyesno(APP_TITLE, f"Сбросить прогресс для текущего дома?\n\n{path}"):
            try:
                path.unlink()
                self.log(f"Прогресс сброшен: {path}")
            except Exception as e:
                messagebox.showerror(APP_TITLE, f"Не удалось удалить прогресс: {e}")

    def update_progress_label(self) -> None:
        try:
            if hasattr(self, "progress_path_var"):
                self.progress_path_var.set(str(self.current_progress_path()))
        except Exception:
            pass

    def open_profiles_folder(self) -> None:
        folder = self.profiles_dir()
        folder.mkdir(parents=True, exist_ok=True)
        try:
            os.startfile(folder)  # type: ignore[attr-defined]
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть папку профилей: {e}")

    def open_state_folder(self) -> None:
        folder = self.base_dir / "state"
        folder.mkdir(parents=True, exist_ok=True)
        try:
            os.startfile(folder)  # type: ignore[attr-defined]
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть папку прогресса: {e}")

    def validate_excel_from_ui(self) -> None:
        input_path = filedialog.askopenfilename(
            title="Выберите Excel для проверки",
            filetypes=[("Excel", "*.xlsx *.xlsm"), ("Все файлы", "*.*")]
        )
        if not input_path:
            return
        src = Path(input_path)
        default_name = f"{src.stem}_checked.xlsx"
        output_path = filedialog.asksaveasfilename(
            title="Сохранить проверенный Excel",
            initialdir=str(src.parent),
            initialfile=default_name,
            defaultextension=".xlsx",
            filetypes=[("Excel", "*.xlsx"), ("Все файлы", "*.*")]
        )
        if not output_path:
            return
        try:
            result = validate_existing_registry_excel(src, Path(output_path))
            self.log(f"Проверка Excel завершена: {output_path}; замечаний: {result.get('checks')}, дублей: {result.get('duplicates')}")
            messagebox.showinfo(APP_TITLE, f"Проверка завершена.\n\nФайл:\n{output_path}\n\nЗамечаний: {result.get('checks')}\nДублей: {result.get('duplicates')}")
        except Exception as e:
            self.log("Ошибка проверки Excel:\n" + traceback.format_exc())
            messagebox.showerror(APP_TITLE, f"Ошибка проверки Excel: {e}")

    def save_settings(self) -> None:
        self.cfg = self.collect_cfg()

        # Режим списка КН — рабочий сценарий на один запуск, а не режим по умолчанию.
        # Не сохраняем cad_queue в config.json, чтобы после перезапуска программа
        # открывалась в безопасном обычном режиме ОСС.
        cfg_to_save = dict(self.cfg)
        if str(cfg_to_save.get("parser_mode") or "").strip() == "cad_queue":
            cfg_to_save["parser_mode"] = "oss"
            cfg_to_save["collect_cadastral_only"] = False

        save_config(self.config_path, cfg_to_save)
        self.update_progress_label()
        self.log(f"Настройки сохранены: {self.config_path}")

    def collect_live_cfg_for_worker(self) -> dict[str, Any]:
        """Считывает безопасные настройки, которые можно менять во время паузы."""
        worker_mode = ""
        try:
            worker_mode = str((self.worker.cfg if self.worker else {}).get("parser_mode") or "")
        except Exception:
            worker_mode = ""
        if worker_mode == "snt":
            if self.worker and self.worker.cfg.get("_gsk_mode"):
                return dict(self.worker.cfg)  # ГСК changes take effect on the next task.
            return self.collect_snt_cfg()
        return self.collect_cfg()

    def apply_live_settings_to_worker(self, *, log_message: bool = True) -> None:
        """Применяет к работающему парсеру только безопасные настройки без смены задачи."""
        worker = self.worker
        if not worker or not worker.is_alive():
            return
        if worker.cfg.get("_gsk_mode"):
            return  # Do not persist transient mapped GSK values into СНТ settings.
        try:
            new_cfg = self.collect_live_cfg_for_worker()
            safe_keys = {
                "pause_preset", "pause_min_seconds", "pause_max_seconds",
                "retry_count", "retry_delay_seconds", "rate_limit_pause_seconds", "rate_limit_retry_count",
                "quiet_api_interval_seconds", "quiet_limit_initial_seconds", "quiet_limit_repeat_seconds",
                "snt_quiet_api_interval_seconds", "snt_quiet_limit_initial_seconds", "snt_quiet_limit_repeat_seconds",
                "try_address_variants", "strict_street_match", "strict_house_match",
                "snt_try_address_variants", "snt_include_actual", "snt_include_redeemed", "snt_write_buildings", "snt_write_not_found",
                "skip_done_cadastrals",
            }
            for key in safe_keys:
                if key in new_cfg:
                    worker.cfg[key] = new_cfg[key]
                    stored_key = "snt_" + key if worker.cfg.get("parser_mode") == "snt" and key in SNT_SHARED_SETTINGS else key
                    self.cfg[stored_key] = new_cfg[key]
            if log_message:
                self.log("Настройки скорости/поиска применены к текущей задаче.")
        except Exception as e:
            self.log(f"Не удалось применить настройки к текущей задаче: {e}")

    def _check_limit_now(self) -> None:
        worker = self.worker
        if not worker or worker.stop_event.is_set() or not worker.pause_event.is_set():
            return
        state = getattr(worker, "_quiet_limit_wait", None)
        if state is not None and state.request():
            self._refresh_limit_rows()

    def _refresh_limit_rows(self) -> None:
        worker = self.worker
        state = None
        mode = ""
        if worker and worker.is_alive() and not worker.stop_event.is_set():
            state = getattr(worker, "_quiet_limit_wait", None)
            mode = "gsk" if worker.cfg.get("_gsk_mode") else ("snt" if worker.is_snt_mode() else "oss")
        for key, (row, label, button, panel) in self._limit_rows.items():
            visible = state is not None and key == mode
            if visible:
                left, allowed = state.snapshot()
                minutes, seconds = divmod(left, 60)
                value = f"До повторного запроса: {minutes:02d}:{seconds:02d}"
                if label.get() != value:
                    label.set(value)
                button.configure(state="normal" if allowed and worker.pause_event.is_set() else "disabled")
                if not row.winfo_manager():
                    row.pack(side=tk.BOTTOM, fill=tk.X, pady=(4, 0), before=panel)
                    self.adjust_log_heights()
            elif row.winfo_manager():
                row.pack_forget()
                self.adjust_log_heights()

    def refresh_action_buttons(self) -> None:
        """Обновляет подписи и доступность кнопок Старт/Пауза/Стоп."""
        worker_active = bool(self.worker and self.worker.is_alive())
        paused = worker_active and not self.pause_event.is_set()
        idle = worker_active and bool(getattr(self.worker, "idle", False))
        for btn in [*getattr(self, "_transport_buttons", {}).values(), *getattr(self, "_snt_transport_buttons", {}).values()]:
            state = "disabled" if worker_active and not idle else "normal"
            if str(btn.cget("state")) != state:
                btn.configure(state=state)

        pause_text = "Продолжить" if paused else "Пауза"
        for name in ("pause_btn", "snt_pause_btn", "gsk_pause_btn"):
            btn = getattr(self, name, None)
            if btn:
                try:
                    btn.configure(text=pause_text, state=("normal" if worker_active and not idle else "disabled"))
                except Exception:
                    pass

        for name in ("stop_btn", "snt_stop_btn", "gsk_stop_btn"):
            btn = getattr(self, name, None)
            if btn:
                try:
                    btn.configure(state=("normal" if worker_active else "disabled"))
                except Exception:
                    pass

        # Старт активен, если парсер не работает, или если браузер оставлен открытым и поток idle.
        start_state = "normal" if (not worker_active or idle) else "disabled"
        for name in ("start_btn", "snt_start_btn", "gsk_start_btn"):
            btn = getattr(self, name, None)
            if btn:
                try:
                    btn.configure(state=start_state)
                except Exception:
                    pass

        # Enable only while the current task explicitly awaits confirmation.
        manual_mode = ""
        if worker_active and not idle and not paused and self.worker.manual_continue_available():
            manual_mode = "gsk" if self.worker.cfg.get("_gsk_mode") else ("snt" if self.worker.is_snt_mode() else "oss")
        for mode, name in (("oss", "continue_btn"), ("snt", "snt_continue_btn"), ("gsk", "gsk_continue_btn")):
            btn = getattr(self, name, None)
            if btn:
                state = "normal" if mode == manual_mode else "disabled"
                if str(btn.cget("state")) != state:
                    btn.configure(state=state)

    def start_worker(self) -> None:
        if not self.prepare_start_from_ui():
            return
        if self.worker and self.worker.is_alive():
            if getattr(self.worker, "idle", False):
                self.save_settings()
                self.pause_event.set()
                self.ready_event.clear()
                self.worker.request_next_task(self.cfg)
                self.refresh_action_buttons()
                self.log("Старт новой задачи в уже открытом браузере.")
                return
            messagebox.showinfo(APP_TITLE, "Парсер уже запущен.")
            return
        self.save_settings()
        self.stop_event.clear()
        self.pause_event.set()
        self.ready_event.clear()
        self._prompted_close_task_id = 0
        self.worker = ParserWorker(self.cfg, self.log_queue, self.ready_event, self.pause_event, self.stop_event)
        self.worker.start()
        self.refresh_action_buttons()
        self.log(f"Старт. Браузер откроется автоматически. Версия: {APP_TITLE}")

    def continue_manual(self) -> None:
        worker = self.worker
        if worker and worker.is_alive() and worker.request_manual_continue():
            self.log("Продолжение подтверждено пользователем.")
        self.refresh_action_buttons()

    def toggle_pause(self) -> None:
        if self.pause_event.is_set():
            self.pause_event.clear()
            self.log("Пауза включена. Текущий шаг завершится, затем парсер остановится на паузе.")
        else:
            self.apply_live_settings_to_worker(log_message=True)
            self.pause_event.set()
            self.log("Парсер продолжает работу.")
        self.refresh_action_buttons()

    def stop_worker(self) -> None:
        worker = self.worker
        if not worker or not worker.is_alive() or worker.shutdown_event.is_set():
            return
        if worker.idle:
            self._prompted_close_task_id = worker.completed_task_id
            self._ask_close_browser(worker)
            self.refresh_action_buttons()
            return
        if not self.stop_event.is_set():
            worker.request_stop()
            self.refresh_action_buttons()
            self.log("Получена команда Стоп. Ожидаю остановки текущего шага.")

    def _ask_close_browser(self, worker: ParserWorker, task_status: str = "") -> None:
        close_it = messagebox.askyesno(
            APP_TITLE,
            (task_status + "\n\n" if task_status else "")
            + "Закрыть временный браузер?\n\n"
            "Да — закрыть браузер.\n"
            "Нет — оставить открытым, чтобы запустить следующую задачу без новой авторизации.",
        )
        if close_it:
            worker.request_shutdown()
        else:
            self.log("Браузер оставлен открытым. Измените настройки и нажмите «Старт» для следующей задачи.")

    def open_output_folder(self) -> None:
        cfg = self.collect_cfg()
        out = Path(str(cfg.get("output_path") or "output/result.xlsx"))
        if not out.is_absolute():
            out = self.base_dir / out
        folder = out.parent
        folder.mkdir(parents=True, exist_ok=True)
        try:
            os.startfile(folder)  # type: ignore[attr-defined]
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть папку: {e}")

    def open_snt_output_folder(self) -> None:
        cfg = self.collect_snt_cfg()
        out = Path(str(cfg.get("output_path") or cfg.get("snt_output_path") or SNT_DEFAULT_OUTPUT_PATH))
        if not out.is_absolute():
            out = self.base_dir / out
        folder = out.parent
        folder.mkdir(parents=True, exist_ok=True)
        try:
            os.startfile(folder)  # type: ignore[attr-defined]
        except Exception as e:
            messagebox.showerror(APP_TITLE, f"Не удалось открыть папку: {e}")

    def log(self, msg: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}\n"
        if getattr(getattr(self, "worker", None), "cfg", {}).get("_gsk_mode") and hasattr(self, "gsk_log_text"):
            self.gsk_log_text.insert(tk.END, line)
            self.gsk_log_text.see(tk.END)
            return
        if hasattr(self, "log_text"):
            self.log_text.insert(tk.END, line)
            self.log_text.see(tk.END)
        if hasattr(self, "snt_log_text"):
            self.snt_log_text.insert(tk.END, line)
            self.snt_log_text.see(tk.END)

    def on_close(self) -> None:
        worker = self.worker
        if worker and worker.is_alive():
            close_it = messagebox.askyesno(
                APP_TITLE,
                "Закрыть программу и временный браузер?\n\n"
                "Да — закрыть браузер и выйти.\n"
                "Нет — не закрывать программу.",
            )
            if not close_it:
                return
            worker.request_shutdown()
            try:
                worker.join(timeout=5)
            except Exception:
                pass
        self.destroy()

    def _drain_log_queue(self) -> None:
        try:
            while True:
                msg = self.log_queue.get_nowait()
                self.log(msg)
        except queue.Empty:
            pass

        # После завершения задачи спрашиваем, закрывать ли временный браузер.
        # Если оставить браузер, следующая задача сможет стартовать в этой же сессии.
        try:
            worker = self.worker
            if (
                worker
                and worker.is_alive()
                and getattr(worker, "idle", False)
                and not worker.shutdown_event.is_set()
                and getattr(worker, "completed_task_id", 0) > self._prompted_close_task_id
            ):
                task_id = getattr(worker, "completed_task_id", 0)
                self._prompted_close_task_id = task_id
                if worker._task_stopped:
                    task_status = "Текущая задача остановлена."
                elif getattr(worker, "_quiet_task_interrupted", False):
                    task_status = "Очередь прервана, сохранён частичный результат."
                else:
                    task_status = "Задача завершена."
                self._ask_close_browser(worker, task_status)
        except Exception as e:
            self.log(f"Не удалось показать вопрос о закрытии браузера: {e}")

        self.refresh_action_buttons()
        self._refresh_limit_rows()
        self.after(200, self._drain_log_queue)


if __name__ == "__main__":
    App().mainloop()
