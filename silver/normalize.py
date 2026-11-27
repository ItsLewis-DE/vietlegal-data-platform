"""Versioned metadata normalization rules independent of Spark and storage."""
from datetime import date
import re
import unicodedata

from silver.jobs.profile import REQUIRED

STAGE = 'NORMALIZE_METADATA'
REQUEST_STAGE = 'P2-03_NORMALIZE_METADATA'
VERSION = 'metadata-normalizer-v1'
METADATA_COLUMNS = tuple(REQUIRED['metadata'])
DATE_COLUMNS = ('ngay_ban_hanh', 'ngay_co_hieu_luc', 'ngay_het_hieu_luc', 'ngay_dang_cong_bao')
TEXT_COLUMNS = tuple(name for name in METADATA_COLUMNS if name != 'id' and name not in DATE_COLUMNS)
DATE_STATUSES = ('PARSED', 'MISSING', 'EMPTY', 'INVALID_DATE', 'UNSUPPORTED_FORMAT')
ID_STATUSES = ('PRESENT', 'MISSING', 'EMPTY', 'WHITESPACE_ONLY')

_YEAR_FIRST = re.compile(r'([0-9]{4})([/.-])([0-9]{1,2})\2([0-9]{1,2})')
_DAY_FIRST = re.compile(r'([0-9]{1,2})([/.-])([0-9]{1,2})\2([0-9]{4})')


class NormalizeFailure(RuntimeError):
    def __init__(self, error_code: str):
        super().__init__(error_code)
        self.error_code = error_code


def settings() -> dict:
    return {
        'stage': REQUEST_STAGE, 'version': VERSION, 'date_columns': list(DATE_COLUMNS),
        'date_formats': ['d/M/yyyy', 'd-M-yyyy', 'd.M.yyyy', 'yyyy/M/d', 'yyyy-M-d', 'yyyy.M.d',
                         'M/d/yyyy (only when the second component exceeds 12)'],
        'ambiguous_numeric_date_order': 'DMY', 'date_display_format': 'dd/MM/yyyy',
        'text': {'unicode': 'NFC', 'trim_outer_whitespace': True},
    }


def id_status(value: str | None) -> str:
    if value is None:
        return 'MISSING'
    if value == '':
        return 'EMPTY'
    return 'PRESENT' if value.strip() else 'WHITESPACE_ONLY'


def normalize_text(value: str | None) -> str | None:
    return None if value is None else unicodedata.normalize('NFC', value).strip()


def parse_date(raw: str | None) -> tuple[str | None, date | None, str]:
    if raw is None:
        return raw, None, 'MISSING'
    value = raw.strip()
    if not value:
        return raw, None, 'EMPTY'
    match = _YEAR_FIRST.fullmatch(value)
    if match is not None:
        year, _, month, day = match.groups()
    else:
        match = _DAY_FIRST.fullmatch(value)
        if match is None:
            return raw, None, 'UNSUPPORTED_FORMAT'
        day, delimiter, month, year = match.groups()
        if delimiter == '/' and 1 <= int(day) <= 12 < int(month) <= 31:
            day, month = month, day
    try:
        return raw, date(int(year), int(month), int(day)), 'PARSED'
    except ValueError:
        return raw, None, 'INVALID_DATE'
