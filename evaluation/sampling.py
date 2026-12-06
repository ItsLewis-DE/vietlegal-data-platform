"""Deterministic document sampling and group-aware evaluation splits."""
from __future__ import annotations

from collections import Counter, defaultdict
import hashlib
from html.parser import HTMLParser
import re
import unicodedata
from typing import Iterable

from silver.identity import canonical_bytes
from silver.normalize import id_status

VERSION = 'document-sampling-v1'
COLUMNS = ('id', 'title', 'so_ky_hieu', 'loai_van_ban', 'co_quan_ban_hanh', 'content_status',
           'content_html', 'metadata_locator', 'content_locator')
FLAGS = ('ordinary', 'long', 'table', 'complex_table', 'appendix', 'multiple_components', 'html_difficult',
         'html_empty', 'missing_content_in_snapshot', 'content_conflict')
_BLOCKS = {'p', 'div', 'br', 'li', 'tr', 'td', 'th', 'section', 'article', *(f'h{i}' for i in range(1, 7))}
_HEADINGS = {'quyết định', 'quy định', 'quy chế', 'hướng dẫn', 'điều lệ'}
_APPENDIX = re.compile(r'^phụ lục(?:$|[\s.:-]+(?:[ivxlcdm]+|\d+|[a-z])(?:$|[\s.:-]))', re.I)
_ARTICLE_ONE = re.compile(r'^điều\s+1(?:[.:]\s*|$)', re.I)


class HtmlSignals(HTMLParser):
    """Collect sampling hints and visible lines for one document at a time."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.flags: set[str] = set()
        self.lines: list[str] = []
        self.pending: list[str] = []
        self.table_depth = 0
        self.article_ones = 0
        self.headings: set[str] = set()
        self.ignored: str | None = None

    def finish_line(self) -> None:
        value = normalized(''.join(self.pending))
        self.pending.clear()
        if value:
            self.lines.append(value)
            if _APPENDIX.match(value):
                self.flags.add('appendix')
            if value in _HEADINGS:
                self.headings.add(value)
            if _ARTICLE_ONE.match(value):
                self.article_ones += 1

    def handle_starttag(self, tag, attrs):
        if self.ignored:
            return
        if tag in {'script', 'style'}:
            self.ignored = tag
        if tag in _BLOCKS:
            self.finish_line()
        if tag == 'table':
            self.flags.add('table')
            if self.table_depth:
                self.flags.add('complex_table')
            self.table_depth += 1
        if tag in {'td', 'th'} and any(
                key in {'rowspan', 'colspan'} and value and value.strip() not in {'', '1'}
                for key, value in attrs):
            self.flags.add('complex_table')

    def handle_endtag(self, tag):
        if self.ignored:
            if tag == self.ignored:
                self.ignored = None
            return
        if tag in _BLOCKS:
            self.finish_line()
        if tag == 'table':
            if self.table_depth:
                self.table_depth -= 1
            else:
                self.flags.add('html_difficult')

    def handle_data(self, data):
        if not self.ignored:
            self.pending.append(data)


def normalized(value: str | None) -> str:
    return ' '.join(unicodedata.normalize('NFC', value or '').casefold().split())


def digest(value: object) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def inspect_document(row: dict) -> dict:
    ident = row['id']
    if not isinstance(ident, str) or id_status(ident) != 'PRESENT':
        raise ValueError('Danh mục P2-04 có ID không hợp lệ')
    status = row['content_status']
    if status not in {'matched', 'missing_content_in_snapshot', 'content_conflict'}:
        raise ValueError(f'Trạng thái content không hợp lệ cho ID {ident}')
    flags, duplicate_fingerprint = set(), None
    visible_chars = 0
    html = row['content_html']
    if status != 'matched':
        flags.add(status)
    elif not html or not html.strip():
        flags.add('html_empty')
    else:
        signals = HtmlSignals()
        try:
            signals.feed(html)
            signals.close()
            signals.finish_line()
        except AssertionError:
            # HTMLParser can reject malformed declarations from exported HTML.
            flags.add('html_difficult')
            duplicate_fingerprint = 'html:' + hashlib.sha256(html.encode('utf-8')).hexdigest()
        text = ' '.join(signals.lines)
        visible_chars = len(text)
        flags.update(signals.flags)
        if signals.table_depth or signals.ignored or not text:
            flags.add('html_difficult')
        if len(signals.headings) >= 2 or signals.article_ones >= 2:
            flags.add('multiple_components')
        if text and duplicate_fingerprint is None:
            duplicate_fingerprint = 'text:' + hashlib.sha256(text.encode('utf-8')).hexdigest()
    return {**{key: row[key] for key in COLUMNS if key != 'content_html'}, 'flags': sorted(flags),
            'visible_chars': visible_chars, 'duplicate_fingerprint': duplicate_fingerprint}


def read_settings(raw: dict) -> dict:
    if not isinstance(raw, dict) or set(raw) != {'target_size', 'seed', 'holdout_percent', 'minimum_by_flag'}:
        raise ValueError('Cấu hình chọn mẫu không đúng cấu trúc')
    if (type(raw['target_size']) is not int or raw['target_size'] < 1 or type(raw['seed']) is not int
            or type(raw['holdout_percent']) is not int or not 0 < raw['holdout_percent'] < 100):
        raise ValueError('target_size, seed hoặc holdout_percent không hợp lệ')
    minimums = raw['minimum_by_flag']
    if (not isinstance(minimums, dict) or set(minimums) - set(FLAGS)
            or any(type(n) is not int or n < 0 for n in minimums.values())
            or sum(minimums.values()) > raw['target_size']):
        raise ValueError('Số mẫu tối thiểu theo nhóm không hợp lệ')
    return raw


def _families(documents: list[dict]) -> dict[str, str]:
    """Group identical visible text, document numbers and substantive shared titles."""
    parents = {row['id']: row['id'] for row in documents}
    representatives = {}

    def root(ident: str) -> str:
        while parents[ident] != ident:
            parents[ident] = parents[parents[ident]]
            ident = parents[ident]
        return ident

    for row in documents:
        keys = []
        if row['duplicate_fingerprint']:
            keys.append(('content', row['duplicate_fingerprint']))
        agency = normalized(row['co_quan_ban_hanh'])
        number = normalized(row['so_ky_hieu'])
        title = normalized(row['title'])
        if agency and number:
            keys.append(('number', agency, number))
        if agency and len(title.split()) >= 6:
            keys.append(('title', agency, normalized(row['loai_van_ban']), title))
        for key in keys:
            left, right = sorted((root(row['id']), root(representatives.setdefault(key, row['id']))))
            parents[right] = left
    return {ident: root(ident) for ident in parents}


def _select(documents: list[dict], settings: dict) -> list[dict]:
    goal = min(settings['target_size'], len(documents))
    ranked = sorted(documents, key=lambda row: digest([settings['seed'], 'select', row['id']]))
    by_flag = defaultdict(list)
    for row in ranked:
        for flag in row['flags']:
            by_flag[flag].append(row)
    selected = {} #document được chọn
    for flag, minimum in sorted(settings['minimum_by_flag'].items(), key=lambda pair: (len(by_flag[pair[0]]), pair[0])):
        needed = minimum - sum(row['id'] in selected for row in by_flag[flag])
        for row in by_flag[flag]:
            if needed <= 0 or len(selected) == goal:
                break
            if row['id'] not in selected:
                selected[row['id']] = row
                needed -= 1

    strata = defaultdict(list)
    for row in ranked:
        if row['id'] not in selected:
            key = (row['doc_type'], row['length_band'])
            strata[key].append(row)
    remaining = goal - len(selected) #Còn bao nhiêu slot để chọn
    pool = len(documents) - len(selected) #Còn bao nhiêu document để chọn
    if remaining:
        quotas = {key: divmod(remaining * len(rows), pool) for key, rows in strata.items()}
        extra = remaining - sum(count for count, _ in quotas.values())
        order = sorted(quotas, key=lambda key: (-quotas[key][1], key))
        rounded_up = set(order[:extra])
        for key, rows in strata.items():
            for row in rows[:quotas[key][0] + (key in rounded_up)]:
                selected[row['id']] = row
    return sorted(selected.values(), key=lambda row: row['id'])


def select_sample(candidates: Iterable[dict], settings: dict) -> tuple[list[dict], dict]:
    settings = read_settings(settings)
    documents = sorted((dict(row) for row in candidates), key=lambda row: row['id'])
    if not documents:
        raise ValueError('Danh mục P2-04 không có văn bản để lấy mẫu')
    if len({row['id'] for row in documents}) != len(documents):
        raise ValueError('Danh mục P2-04 có ID trùng')

    lengths = sorted(row['visible_chars'] for row in documents if row['visible_chars'])
    median = lengths[(len(lengths) - 1) // 2] if lengths else 0
    p90 = lengths[(len(lengths) - 1) * 9 // 10] if lengths else 0
    for row in documents:
        length = row['visible_chars']
        row['doc_type'] = normalized(row['loai_van_ban']) or 'unknown'
        row['length_band'] = ('no_text' if not length else 'long' if length > p90
                              else 'medium' if length > median else 'short')
        if length > p90:
            row['flags'] = sorted([*row['flags'], 'long'])
        if not row['flags']:
            row['flags'] = ['ordinary']

    families = _families(documents)
    selected = _select(documents, settings)
    groups = Counter(families[row['id']] for row in selected)
    goal = (len(selected) * settings['holdout_percent'] + 50) // 100
    if len(groups) > 1:
        goal = min(max(goal, 1), len(selected) - 1)
    #goal này là số document mục tiêu muốn đưa vào tập holdout
    #Đảm bảo có ít nhất 1 docuemnt và it nhất một document cho dev
    holdout = set()
    count = 0
    for group in sorted(groups, key=lambda ident: digest([settings['seed'], 'split', ident])):
        candidate_count = count + groups[group]
        if candidate_count < len(selected) and abs(candidate_count - goal) < abs(count - goal):
            holdout.add(group) #row_id
            count = candidate_count
    if not holdout and len(groups) > 1:
        holdout.add(min(groups, key=lambda group: (groups[group], digest([settings['seed'], 'split', group]))))
    result = []
    for row in selected:
        group = families[row['id']]
        result.append({**{key: value for key, value in row.items() if key != 'duplicate_fingerprint'},
                       'group_id': group, 'split': 'holdout' if group in holdout else 'dev'})

    available = Counter(flag for row in documents for flag in row['flags']) #Đếm số document của toàn bộ ứng viên theo từng flag
    chosen = Counter(flag for row in result for flag in row['flags']) #Đếm số document đc chọn theo từng flag
    report = {
        'candidate_count': len(documents), 'selected_count': len(result),
        'target_shortfall': max(settings['target_size'] - len(result), 0),
        'candidate_by_flag': dict(available), 'selected_by_flag': dict(chosen),
        'selected_by_type': dict(Counter(row['doc_type'] for row in result)),
        'selected_by_agency': dict(Counter(row['co_quan_ban_hanh'] or 'unknown' for row in result)),
        'selected_by_length_band': dict(Counter(row['length_band'] for row in result)),
        'split_counts': {name: sum(row['split'] == name for row in result) for name in ('dev', 'holdout')},
        'selected_by_split_and_flag': {
            name: dict(Counter(flag for row in result if row['split'] == name for flag in row['flags']))
            for name in ('dev', 'holdout')
        },
        'holdout_target_count': goal, 'length_thresholds': {'median': median, 'p90': p90},
        'flag_shortfalls': {flag: minimum - chosen[flag] for flag, minimum in settings['minimum_by_flag'].items()
                            if chosen[flag] < minimum},
    }
    return result, report
