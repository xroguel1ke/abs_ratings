"""F2770: the missing volumes of a series come only from a list that is proven to be this series ('Homecoming' of R. A. Salvatore got volumes of Orson Scott Card's). The books are made up."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, ebook_meta as E, missing_series as MS

V = lambda n, t, a, author='Bo Card', **k: {'asin': a, 'num': str(n), 'title': t, 'release': '2015-01-01', 'language': 'English', 'sort': str(n), 'author': author, **k}
CARD = [V(i, t, f'C{i}') for i, t in enumerate(('The Memory', 'The Call', 'The Ships', 'Earthfall', 'Earthborn'), 1)]
B = lambda n, t, a=None, author='Ada Vale', name='Homeward': {'name': name, 'lang': 'English', 'num': str(n), 'title': t, 'asin': a, 'author': A._first_author(author), 'author_name': author.split(',')[0], 'authors': author}
OURS = [B(1, 'Archon', 'A1'), B(2, 'Maestra', 'A2'), B(3, 'Heron', 'A3')]


@pytest.fixture
def task(monkeypatch, tmp_path):
    for k, v in dict(SERIES_ALIASES={}, SERIES_MEMBERS_FILE=str(tmp_path / 'm.json'), REPORT_DIR=str(tmp_path), SCRIPT_DIR=str(tmp_path), LISTING_FAILED=set(), EBOOK_LIBRARY_IDS=[], BOOK_LANGUAGES=[], NEW_VOLUMES=[], ASIN_OWNERS={}, TITLE_OWNERS={}, prefetch_series_relationships=lambda *a: None).items(): monkeypatch.setattr(A, k, v)
    def run(books, lists):
        monkeypatch.setattr(A, 'SERIES_BOOKS', {('AU', books[0]['name'].lower()): books}); monkeypatch.setattr(A, 'SERIES_ASINS', {books[0]['name']: set(lists)})
        monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: lists[sa]); A.missing_in_series_task()
        r = json.loads((tmp_path / 'missing_in_series.json').read_text()); return [m['title'] for x in r['series'] for m in x['missing']], r['checked'], [(x['series'], x['author'], x['list_author']) for x in r['unchecked'] if x['why'] == 'other_author']
    run.file = tmp_path / 'missing_in_series.json'; return run


def test_the_list_of_another_author(task):
    no = ([], [], [('Homeward', 'Ada Vale', 'Bo Card')])
    assert task(OURS, {'S1': CARD}) == no and task(OURS[:1], {'S1': CARD}) == no   # the only list of this name; one volume here
    assert task(OURS, {'S1': CARD, 'S2': CARD}) == no                              # two lists, both his (the fallback of F336)
    right = [V(1, 'Archon', 'X1', 'Ada Vale'), V(4, 'Return', 'X4', 'Ada Vale')]
    assert task(OURS, {'S1': CARD, 'S2': right}) == (['Return'], ['Homeward'], []) == task(OURS, {'S1': right, 'S2': CARD})


def test_what_proves_a_list(task):
    more = V(4, 'Return', 'X4', 'Someone Else')
    assert task(OURS, {'S1': [V(1, 'Archon (Unabridged)', 'A1', ''), {**more, 'author': ''}]})[0] == ['Return']      # our very ASIN
    assert task(OURS[:1], {'S1': [V(4, 'Return', 'X4', 'A. Vale, Ada Vale')]})[0] == ['Return']                      # one volume here, its author
    assert task([B(1, 'Archon', None, 'Cy Low, Ada Vale')], {'S1': [V(4, 'Return', 'X4', 'Ada Vale')]})[0] == ['Return']   # the second of two authors
    assert task([B(1, 'The Memory')], {'S1': CARD}) == ([], [], [('Homeward', 'Ada Vale', 'Bo Card')])                 # the same title by another author is no proof
    assert task([B(1, 'Archon', None, 'Various')], {'S1': [V(4, 'Return', 'X4', 'Various')]})[0] == []              # 'Various' is nobody
    assert task(OURS, {'S1': [V(1, 'Archon', 'X1', ''), V(4, 'Return', 'X4', '')]}) == ([], [], [('Homeward', 'Ada Vale', '')])   # nothing known about the list


def test_a_wrong_entry_leaves_the_report(task):
    old = {'lib': 'AU', 'series': 'Homeward', 'author': 'Ada Vale', 'missing': [{'asin': 'C4', 'num': '4', 'title': 'Earthfall', 'upcoming': False}]}
    put = lambda: task.file.write_text(json.dumps({'generated': '2026-12-26 10:00', 'series': [old], 'checked': ['Homeward']}))
    put(); assert task(OURS, {'S1': CARD})[0] == []
    put(); assert task(OURS, {'S1': CARD, 'S2': None}) == ([], [], [('Homeward', 'Ada Vale', 'Bo Card')])   # a dead second list says 'unknown' in every run: no reason to keep it
    old['missing'][0].update(asin='X4', title='Return'); put(); assert task(OURS, {'S1': CARD, 'S2': None}) == (['Return'], ['Homeward'], [])   # a gap of the real list stays while that one gives no answer (F165)
    put(); assert task(OURS, {'S1': None}) == (['Return'], ['Homeward'], [])


def test_authors_of_the_volumes_are_kept_with_the_list(monkeypatch):
    asked = []
    class R:
        status_code = 200
        def __init__(s, j): s.j = j
        def json(s): return s.j
    def get(url, params=None, **k):
        asked.append(params['response_groups']); return R({'product': {'relationships': [{'asin': 'C1', 'sequence': '1', 'relationship_to_product': 'child'}]}} if 'asins' not in params else {'products': [{'asin': 'C1', 'title': 'The Memory', 'authors': [{'name': 'Bo Card'}, {'name': 'Jo Roe - translator'}], 'language': 'english'}]})
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a, **k: None)
    c = {}; m = A.series_members_full('api.audible.com', 'S1', c); assert m[0]['author'] == 'Bo Card' and 'contributors' in asked[1] and A.series_members_full('api.audible.com', 'S1', c) == m and len(asked) == 2
    del next(iter(c.values()))['members'][0]['author']; A.series_members_full('api.audible.com', 'S1', c); A.series_members_full('api.audible.com', 'S1', c); assert len(asked) == 4   # a list kept before F2770: once more
    assert MS.compare([], [V(1, 'The Memory', 'C1')])[0]['author'] == 'Bo Card'


def test_the_e_books(monkeypatch, tmp_path):
    it = lambda i, t, q, a: {'id': i, 'media': {'metadata': {'title': t, 'seriesName': f'Homeward #{q}', 'authorName': a, 'language': 'English'}}}
    eb = [it('e1', 'Archon', 1, 'Ada Vale')]; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); A.rw_json(str(tmp_path / 'ebook_only_series.json'), ['Homeward'])
    monkeypatch.setattr(E, 'items', lambda lid: eb if lid == 'EB' else []); monkeypatch.setattr(E, 'find_series_asin730', lambda n, b, h: 'S1'); monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: CARD)
    out, st = E.ebook_series_gaps730(A, ['EB'], ['AU'], {}); assert out == [] and [(x['author'], x['list_author']) for x in st['unchecked']] == [('Ada Vale', 'Bo Card')]
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: [{**m, 'author': ''} for m in CARD]); out, st = E.ebook_series_gaps730(A, ['EB'], ['AU'], {}); assert out == [] and st['unchecked'][0]['list_author'] == ''   # nobody known
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: CARD); eb.append(it('e2', 'The Memory', 1, 'Bo Card')); out, st = E.ebook_series_gaps730(A, ['EB'], ['AU'], {}); assert out[0]['author'] == 'Bo Card' and len(out[0]['missing']) == 5 and 'unchecked' not in st


def test_the_series_page(monkeypatch, tmp_path):
    from webui import core
    (tmp_path / 'missing_in_series.json').write_text(json.dumps({'generated': 'x', 'series': [], 'checked': ['Homeward'], 'unchecked': [{'lib': 'AU', 'series': 'Homeward', 'author': 'Ada Vale', 'list': 'S1', 'list_author': 'Bo Card'}]}))
    class R:
        def json(s): return {'results': [{'name': n, 'books': []} for n in ('Homeward', 'Hill')]}
    monkeypatch.setattr(core, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(core, 'load_settings', lambda: {'LIBRARY_IDS': 'AU'}); monkeypatch.setattr(core, 'abs_get', lambda *a, **k: R()); monkeypatch.setattr(core, 'missing_hidden', lambda: {})
    by = {x['name']: x for x in core.library_series(force=True)}; core._SERIES_CACHE['data'] = None
    assert by['Homeward']['known'] is False and by['Homeward']['other_list'] == 'Bo Card' and by['Hill']['other_list'] is None
    t = open(os.path.join(os.path.dirname(core.__file__), 'templates', 'series.html'), encoding='utf-8').read(); assert 's.other_list is not none' in t
