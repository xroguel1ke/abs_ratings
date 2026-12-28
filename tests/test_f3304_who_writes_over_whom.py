"""F3304: one order for the publisher: the book's own page, then the number, then the row. No two rules write over each other in turns, not after a spelling pass or a file read anew either."""
import json, os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, main_fields as MF
from test_f1010_publishers import lib  # noqa: F401
from test_f1160_reader_cases import tor  # noqa: F401

I = '9780765391162'   # a number of Tor's
PAGE = {'v': 'right', 'nv': 1, 'np': [['p', 'Hodder & Stoughton']], 'ni': [['9781444700008', 'e']]}
ED = [{'isbn_13': I, 'publisher': {'name': 'Tor Books'}, 'book_id': 5, 'book': {'title': 'The Lantern'}, 'reading_format_id': 1}]


def line(src, new, old='', key='eb_u', field='publisher'): return {'key': key, 'item': key[3:], 'field': field, 'source': src, 'old': old, 'new': new, 'ts': '2026-01-01T00:00:00+00:00'}


# ---- whose word it is
@pytest.fixture
def journal(monkeypatch, tmp_path):
    def put(*rows):
        p = tmp_path / 'changes.jsonl'; p.write_text(''.join(json.dumps({**r, 'ts': f'2026-01-01T00:00:{n:02d}+00:00'}) + '\n' for n, r in enumerate(rows))); monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); monkeypatch.setattr(A, '_undone_ids', lambda: set()); A._JOURNAL_LAST.clear()
    yield put
    A._JOURNAL_LAST.clear()


@pytest.mark.parametrize('rows, cur, want', [
    ([('page_house3271', 'Viking Adult')], 'Viking Adult', 'page_house3271'),
    ([('page_house3271', 'Viking Adult'), ('spelling790', 'Viking', 'Viking Adult')], 'Viking', 'page_house3271'),                 # another spelling is nobody's word
    ([('page_house3271', 'Viking'), ('ebook_moved803', 'Viking', 'Penguin')], 'Viking', 'page_house3271'),                        # the file read anew, our value put back
    ([('page_house3271', 'Viking'), ('ebook_moved803', 'Orbit', 'Viking')], 'Orbit', 'ebook_moved803'),
    ([('copyright_page2530', 'The Lantern Press'), ('ebook_isbn_pub755', 'Lantern Press', 'The Lantern Press')], 'Lantern Press', 'copyright_page2530'),   # tidied
    ([('page_house3271', 'Viking'), ('publisher_house1164', 'Orbit', 'Viking')], 'Orbit', 'publisher_house1164'),
    ([('publisher_house1164', 'Orbit'), ('page_house3271', 'Viking', 'Orbit')], 'Viking', 'page_house3271'),
    ([('page_house3271', 'Viking')], 'Orbit', ''), ([('page_house3271', 'Viking'), ('undo', 'Orbit', 'Viking')], 'Orbit', ''), ([], 'Orbit', '')])
def test_whose_word(journal, rows, cur, want): journal(*(line(r[0], r[1], r[2] if len(r) > 2 else '') for r in rows)); assert A.publisher_by3304('eb_u', cur) == want


@pytest.mark.parametrize('src, page, want', [
    ('page_house3271', PAGE, True), ('page_proof3294', PAGE, True), ('imprint3070', PAGE, True), ('copyright_page2530', PAGE, True), ('page_author3279', {'v': 'right'}, True),
    ('page_house3271', {**PAGE, 'v': 'unclear'}, False), ('page_house3271', {'v': 'right'}, False), ('page_house3271', {**PAGE, 'many': 1}, False), ('page_house3271', None, False),
    ('publisher_house1164', PAGE, False), ('row_house3292', PAGE, False)])
def test_the_page_stands(monkeypatch, src, page, want):
    monkeypatch.setattr(A, 'publisher_by3304', lambda k, w: src); assert MF.page_stands3304(A, 'eb_u', 'Hodder & Stoughton', {'eb_u': page} if page else {}) is want


# ---- three rounds of the whole step
def rounds(lib, monkeypatch, tmp_path, src, page, pub='Hodder & Stoughton', n=3):  # noqa: F811
    mk, out, asked, ans = lib; A.HC_CACHE['eb_u'] = {'id': 5}; ans['editions'] = ED; eb = [mk('eb', f'o{i}', f'Other {i}', isbn=x, publisher='Tor Books') for i, (x, _, _) in enumerate(tor())] + [mk('eb', 'u', 'The Lantern', isbn=I, publisher=pub)]
    eb += [mk('eb', f'h{i}', f'Hodder {i}', publisher='Hodder & Stoughton') for i in range(3)]
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); (tmp_path / 'ebook_content.json').write_text(json.dumps({'books': {'eb_u': page} if page else {}})); mk.was['eb_u', 'publisher'] = {'source': src, 'old': 'Somebody', 'new': pub}; said = []
    for _ in range(n):
        out.clear(); asked.clear(); MF.publishers(A, E, eb, [], False, {}); said.append(([(u['publisher'], s) for k, u, s in out if k == 'eb_u' and 'publisher' in u], len(asked)))
        for k, u, s in out:
            if 'publisher' in u: mk.was[k, 'publisher'] = {'source': s, 'old': (mk.was.get((k, 'publisher')) or {}).get('new'), 'new': u['publisher']}
    return said, eb


@pytest.mark.parametrize('src', sorted(A.PUB_PAGE3304))
def test_the_number_does_not_write_over_the_page(lib, monkeypatch, tmp_path, src):  # noqa: F811
    said, eb = rounds(lib, monkeypatch, tmp_path, src, PAGE); assert said == [([], 0)] * 3


def test_without_the_page_the_number_decides(lib, monkeypatch, tmp_path):  # noqa: F811
    said, eb = rounds(lib, monkeypatch, tmp_path, 'ebook_opf731', None); assert said[0][0] == [('Tor Books', MF.SRC_WRONG)] and [x[0] for x in said[1:]] == [[], []]


def test_a_number_wins_over_the_row_and_stays(lib, monkeypatch, tmp_path):  # noqa: F811
    said, eb = rounds(lib, monkeypatch, tmp_path, MF.SRC_ROW3292, {'v': 'right', 'nv': 1}); assert said[0][0] == [('Tor Books', MF.SRC_WRONG)] and [x[0] for x in said[1:]] == [[], []]


# ---- within one run: the journal is read once, the word of a write of this run counts at once
class Sess:
    def patch(self, url, json=None, **k): return type('R', (), {'status_code': 200, 'text': ''})()
    def get(self, *a, **k): raise A.requests.exceptions.ConnectionError()


@pytest.mark.parametrize('src, new, want', [('manual', 'Orbit', False), ('undo', 'Tor Books', False), ('publisher_house1164', 'Orbit', False), ('spelling790', 'Hodder and Stoughton', True)])
def test_the_page_stands_in_the_same_run(journal, monkeypatch, tmp_path, src, new, want):
    import brake as B
    journal(line('publisher_house1164', 'Tor Books')); A._JOURNAL_LAST.clear()
    for n, v in (('PLANNED_FILE', str(tmp_path / 'planned.jsonl')), ('SCRIPT_DIR', str(tmp_path)), ('LIBRARY_IDS', ['other']), ('spell_map790', lambda: {}), ('abs_session', Sess()), ('DRY_RUN', False), ('ONLY_ITEMS', [])): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(B, 'ON', False); stands = lambda cur: MF.page_stands3304(A, 'eb_u', cur, {'eb_u': PAGE})
    go = lambda s, old, p: A.abs_update('u', 'eb_u', 'The Lantern', {'publisher': p}, {'title': 'The Lantern', 'publisher': old}, s)
    assert A.publisher_by3304('eb_u', 'Tor Books') == 'publisher_house1164' and not stands('Tor Books')   # the journal is read here, once
    assert go('page_house3271', 'Tor Books', 'Hodder & Stoughton') and stands('Hodder & Stoughton')
    assert go(src, 'Hodder & Stoughton', new) and stands(new) is want


def test_a_dry_run_notes_nothing(journal, monkeypatch, tmp_path):
    journal(line('page_house3271', 'Viking')); A.publisher_by3304('eb_u', 'Viking')
    for n, v in (('PLANNED_FILE', str(tmp_path / 'planned.jsonl')), ('SCRIPT_DIR', str(tmp_path)), ('LIBRARY_IDS', ['other']), ('DRY_RUN', True)): monkeypatch.setattr(A, n, v)
    A.abs_update('u', 'eb_u', 'The Lantern', {'publisher': 'Orbit'}, {'title': 'The Lantern', 'publisher': 'Viking'}, 'publisher_house1164'); assert A.publisher_by3304('eb_u', 'Viking') == 'page_house3271'
