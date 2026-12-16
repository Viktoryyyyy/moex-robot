"""Compact synthetic examples of Rosstat's dated index and first-page text."""
from datetime import datetime, timezone
from email.message import Message
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from moex_research.external_data import rosstat_cpi_factual as weekly
from moex_research.external_data import rosstat_monthly_cpi as monthly
from moex_research.external_data import rosstat_https as transport

NOW = datetime(2026, 9, 8, 7, tzinfo=timezone.utc)
BASE = 'https://rosstat.gov.ru/storage/mediabank/'
WEEK = 'Об оценке индекса потребительских цен с 25 по 31 августа 2026 года'
MONTH = 'Об индексе потребительских цен в июле 2026 года'
W_URL = BASE + '134_02-09-2026.pdf'
M_URL = BASE + '120_12-08-2026.pdf'
W_PAGE = f"""Срочная информация 2 сентября 2026 года № 134
{WEEK.upper()}1
За период с 25 по 31 августа 2026 г. индекс потребительских цен 2, по оценке
Росстата, составил 100,11%, с начала месяца – 100,32%, с начала года – 105,21%.
К предыдущей дате регистрации С начала августа 2026 г. Среднесуточный прирост цен
Индекс потребительских цен (оценка) 100,11 100,32 0,010 0,032 0,011"""
M_PAGE = f"""Срочная информация 12 августа 2026 года №
{MONTH.upper()}1
Индекс потребительских цен в июле 2026 г. к июню 2026 г. составил 100,40%,
к декабрю 2025 г. – 103,46% (в июле 2025 г. – 100,20%).
Индексы потребительских цен в процентах
Июль 2026 г. к Январь-июль 2026 г. Справочно
июню 2026 г. декабрю 2025 г. июлю 2025 г.
Индекс потребительских цен 100,40 103,46 105,19 104,03 100,20 104,71 105,43 106,34
в том числе на:"""


def row(label=WEEK, url=W_URL, day='02.09.2026'):
    return (f'<div class="document-list__item--row"><a href="{url}">PDF</a>'
            f'<div class="document-list__item-title">{label}</div>'
            f'<div class="document-list__item-info">322 Кб, {day}</div></div>')


def index(extra=''):
    return ('<div class="toggle-card"><div class="toggle-card__title">Срочная информация (по датам)</div>'
            + row() + row(MONTH, M_URL, '12.08.2026') + row('О потребительских ценах на нефтепродукты')
            + extra + '</div>' + row()).encode()


def fake_page(monkeypatch, text):
    page = SimpleNamespace(extract_text=lambda: text)
    monkeypatch.setattr('pypdf.PdfReader', lambda *a, **kw: SimpleNamespace(is_encrypted=False, pages=[page]))


@pytest.mark.parametrize('source,url,page', [(weekly, W_URL, W_PAGE), (monthly, M_URL, M_PAGE)])
def test_capture_replay_and_revocation(monkeypatch, tmp_path, source, url, page):
    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    class Opener:
        def open(self, request, timeout):
            pdf = request.full_url == url
            assert pdf or request.full_url == weekly.INDEX_URL
            mime = 'application/pdf' if pdf else 'text/html'
            assert request.get_header('Accept') == mime
            response = MagicMock(status=200, headers=Message())
            response.__enter__.return_value = response
            response.headers['Content-Type'] = mime
            response.geturl.return_value = request.full_url
            response.read.return_value = b'%PDF-test' if pdf else index() + schedule
            return response

    schedule = """<div class="toggle-card"><div class="toggle-card__title">ГРАФИК размещения срочных информаций и справок на сайте Росстата во II полугодии 2026 года</div>
    <table><tr><td>1</td><td>Об оценке индекса потребительских цен с 25 по 31 августа 2026 года</td><td>2 сентября</td></tr>
    <tr><td>2</td><td>Об оценке индекса потребительских цен с 1 по 7 сентября 2026 года</td><td>9 сентября</td></tr></table></div>""".encode()
    fake_page(monkeypatch, page)
    for module in [transport, weekly, monthly]:
        monkeypatch.setattr(module, 'datetime', Fixed)
    monkeypatch.setattr(transport, 'build_opener', lambda *a: Opener())
    data = source.load(root=tmp_path)
    assert data['source_url'] == url and data['source_publication_time'] is None
    assert data['raw_sha256'] == sha256(b'%PDF-test').hexdigest()
    assert data['indices']['previous_registration' if source is weekly else 'previous_month'] == (
        '100.11' if source is weekly else '100.40')
    component = dict(status='READY', data=data)
    assert source.reconcile(component, now=NOW)['status'] == 'READY'
    (tmp_path / source.EVIDENCE_RELATIVE_DIR / (data['raw_sha256'] + '.pdf')).write_bytes(b'%PDF-changed')
    assert source.reconcile(component, now=NOW)['status'] == 'UNAVAILABLE'


@pytest.mark.parametrize('extra', [
    row(), row(WEEK.replace('25 по 31 августа', '1 по 7 сентября'), W_URL, '08.09.2026'),
    row(WEEK.replace('25 по 31 августа', '1 по 7 сентября'), 'https://example.org/135_08-09-2026.pdf', '08.09.2026'),
    row(WEEK.replace('25 по 31 августа', '1 по 7 сентября'), BASE + '135_09-09-2026.pdf', '09.09.2026'),
    row(WEEK.replace('25 по 31 августа', '1 по 7 сентября'), BASE + '135_08-09-2026.zip', '08.09.2026'),
])
def test_reject_ambiguous_or_invalid_latest_without_fallback(extra):
    with pytest.raises(ValueError):
        weekly.select(index(extra), now=NOW)


def test_reject_duplicate_month_and_archive():
    with pytest.raises(ValueError):
        monthly.select(index(row(MONTH, M_URL, '12.08.2026')), now=NOW)
    with pytest.raises(ValueError):
        monthly.select(index() + index(), now=NOW)


@pytest.mark.parametrize('source,url,page', [
    (weekly.document, W_URL, W_PAGE.replace('2 сентября', '3 сентября')),
    (weekly.document, W_URL, W_PAGE.replace('100,11%', '100,12%')),
    (weekly.document, W_URL, W_PAGE.replace('С начала августа', 'С начала июля')),
    (monthly, M_URL, M_PAGE.replace('100,40%', '100,41%')),
    (monthly, M_URL, M_PAGE.replace('июлю 2025', 'маю 2025')),
    (monthly, M_URL, M_PAGE.replace('№', '№ 119')),
    (monthly, M_URL, W_PAGE),
    (weekly.document, W_URL, W_PAGE + W_PAGE),
])
def test_conflicting_pdf_rejected(monkeypatch, source, url, page):
    fake_page(monkeypatch, page)
    with pytest.raises(ValueError):
        source.parse(b'%PDF-test', source_url=url, received_at=NOW)


@pytest.mark.parametrize('mime,body', [
    ('text/html', b'%PDF-candidate'), ('application/pdf', b'<html>'), ('application/pdf', b''),
])
def test_capture_rejects_wrong_type_and_invalid_signature(monkeypatch, tmp_path, mime, body):
    response = MagicMock(status=200, headers=Message())
    response.__enter__.return_value = response
    response.headers['Content-Type'] = mime
    response.geturl.return_value = W_URL
    response.read.return_value = body
    monkeypatch.setattr(transport, 'build_opener', lambda *args: SimpleNamespace(open=lambda *a, **kw: response))
    with pytest.raises(ValueError):
        transport.capture(W_URL, output=tmp_path)
    assert not list(tmp_path.iterdir())


def test_unreadable_pdf_rejected():
    with pytest.raises(ValueError, match='unreadable'):
        weekly.document.parse(b'%PDF-invalid', received_at=NOW, source_url=W_URL)
