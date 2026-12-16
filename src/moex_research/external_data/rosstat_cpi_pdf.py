"""Bounded extraction of the first-page CPI summary and total row."""
from datetime import date, datetime
from io import BytesIO
from zoneinfo import ZoneInfo
import re

from . import rosstat_https as transport


def first_page(raw, source_url, received_at, months):
    """Require a dated official PDF and a matching printed date, without OCR."""
    from pypdf import PdfReader

    route = transport.DATED_PDF.fullmatch(source_url)
    if not route or not raw.startswith(b'%PDF-') or len(raw) > transport.MAX_BYTES:
        raise ValueError('dated CPI PDF required')
    try:
        reader = PdfReader(BytesIO(raw), strict=True)
        if reader.is_encrypted or not 1 <= len(reader.pages) <= 32:
            raise ValueError('unsupported page count or encryption')
        text = reader.pages[0].extract_text()
    except Exception as exc:
        raise ValueError('unreadable CPI PDF') from exc
    if not isinstance(text, str) or not text or len(text) > 100_000:
        raise ValueError('missing or oversized CPI text layer')
    text = ' '.join(text.split())
    stamp = re.match(r'Срочная информация (\d{1,2}) ([а-я]+) (\d{4}) года №\s*(\d*)\s*', text)
    if not stamp or stamp[2] not in months:
        raise ValueError('CPI publication stamp missing')
    printed = date(int(stamp[3]), months[stamp[2]], int(stamp[1]))
    if (printed != datetime.strptime(route[1], '%d-%m-%Y').date() or printed > received_at.astimezone(ZoneInfo('Europe/Moscow')).date()
            or (stamp[4] and stamp[4] != source_url.rsplit('/', 1)[1].split('_')[0])):
        raise ValueError('CPI publication stamp disagrees with source')
    body = text[stamp.end():]
    if body.count('ОБ ОЦЕНКЕ ИНДЕКСА') + body.count('ОБ ИНДЕКСЕ ПОТРЕБИТЕЛЬСКИХ') != 1:
        raise ValueError('one PDF CPI title required')
    return body, printed


def weekly_fields(text, period):
    """Extract printed fields for the same semantic checks used by HTML."""
    title = re.match(r'ОБ ОЦЕНКЕ ИНДЕКСА ПОТРЕБИТЕЛЬСКИХ ЦЕН (' + period + r') ГОДА1? ', text, re.I)
    if not title:
        raise ValueError('weekly PDF title or period missing')
    prefix = 'К предыдущей дате регистрации С начала '
    summary, marker, table = text[title.end():].partition(prefix)
    if not marker or not summary.startswith('За период ') or summary.count('За период ') != 1:
        raise ValueError('ambiguous weekly PDF summary or columns')
    header = re.match(r'([а-я]+ \d{4} г\.) Среднесуточный прирост цен ', table)
    rows = re.findall(r'Индекс потребительских цен \(оценка\) ((?:\d{1,3},\d{2} ){2}'
                      r'(?:[−-]?\d+,\d{3} ){2}[−-]?\d+,\d{3})(?= [А-Я]|$)', table)
    if not header or len(rows) != 1 or table.count('Индекс потребительских цен (оценка)') != 1:
        raise ValueError('ambiguous weekly PDF total or header')
    summary = re.sub(r'цен (\d+), по оценке', r'цен\1, по оценке', summary)
    return title[1].lower(), summary, header[1], rows[0].split()


def monthly_fields(text):
    title = re.match(r'ОБ ИНДЕКСЕ ПОТРЕБИТЕЛЬСКИХ ЦЕН (В [А-Я]+ \d{4} ГОДА)1? ', text)
    if not title:
        raise ValueError('monthly PDF title or month missing')
    summary, marker, table = text[title.end():].partition(' Индексы потребительских цен в процентах ')
    if not marker or summary.lower().count('индекс потребительских цен') != 1:
        raise ValueError('ambiguous monthly PDF summary')
    header, total, rest = table.partition(' Индекс потребительских цен ')
    if not total or ' Индекс потребительских цен ' in rest:
        raise ValueError('ambiguous monthly PDF total')
    numbers, marker, _ = rest.partition(' в том числе на:')
    if not marker or not re.fullmatch(r'\d{1,3},\d{2}(?: \d{1,3},\d{2})+', numbers):
        raise ValueError('monthly PDF total precision or boundary invalid')
    return title[1].lower(), summary, header, numbers.split()
