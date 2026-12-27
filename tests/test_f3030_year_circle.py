"""F3030 ('Rocket Raccoon and Groot Steal the Galaxy!'): a drama's year keeps its proof when its own e-book was given the year from it."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, graphic_audio as G
from test_f1970_graphic_audio import AU, GA, item, prod, w  # noqa: F401
from test_f3010_single_run import main_  # noqa: F401

BOOK = {'tags': {'tagYear': '2014', 'tagTitle': 'Hill Fox (Graphic Audio)', 'tagAlbum': ''}, 'title': 'Hill Fox', 'authors': ['Ada Quill']}
HIT = {'kind': 'ga', 'pages': [], 'part': None, 'label': {}, 'aud': [{'publisher_name': 'Marvel', 'title': 'Hill Fox', 'release_date': '2019-10-29', 'copyright': '\u00a92019 Marvel (P)2019 Marvel'}]}


@pytest.mark.parametrize('first', ['drama', 'e-book'])
@pytest.mark.parametrize('ebook, before', [('2016', '2014'), ('2016', '2019'), ('2014', '2019'), ('2014', '2014')])
def test_both_keep_their_year(monkeypatch, first, ebook, before):
    """Also from the state in which the circle had already taken the drama's year away. Three passes, in either order."""
    s = {'e': ebook, 'd': {'years': {'audio': {'y': before, 'proof': 'x'}}}}
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'hc_facts', lambda k: {}); monkeypatch.setattr(E, 'page_years3016', lambda k: {2014}); monkeypatch.setattr(E, 'drama_of3015', lambda i: [s['d']])
    def drama(): s['d'] = {'years': G.years(BOOK, HIT, {'year': s['e']})}
    def book():
        if r := E.own_first3016('e_1', {}, s['e'], {'wd': [], 'ol': None}): s['e'] = str(r[0])
    seen = []
    for _ in range(3):
        for f in ((drama, book) if first == 'drama' else (book, drama)): f()
        seen.append((s['e'], s['d']['years']['audio']['y']))
    assert seen[1:] == [('2014', '2014')] * 2 and s['d']['years']['audio']['proof'].startswith('the file'), seen


def test_what_still_speaks_against_the_tag():
    y = lambda c='', wiki='', w=None, **t: G.years({**BOOK, 'tags': {**BOOK['tags'], **t}}, {**HIT, 'aud': [{**HIT['aud'][0], 'copyright': c}]}, w, wiki)['audio']['y']
    assert y(w={'year': '2014'}) == '2014' and y(c='\u00a92014 Marvel (P)2019 Marvel') == '2019' and y(wiki='2014') == '2019' and y(tagTitle='Hill Fox', w={'year': '2014'}) == '2019' and y(tagYear='2009', w={'year': '2009'}) == '2019'


def test_the_next_ordinary_run_puts_it_right_without_a_new_search(w, monkeypatch):  # noqa: F811
    """The drama stands at 2019 in ABS and in the state, its answers are a few hours old: it is not due, no source is asked, and still it gets its year back; then quiet."""
    ab = 'Ada Quill'; w.its['a'] = item('a', 'Hill Fox', 400, (ab,), path=f'{ab}/Hill Fox (Graphic Audio)', meta={'publishedYear': '2014'}, tagDate='2014', tagTitle='Hill Fox (Graphic Audio)', tagAlbum='Hill Fox (Graphic Audio)')
    w.prods = [{**prod('B1', 'Hill Fox', 400, (ab,), narrators=('Full Cast',)), 'publisher_name': 'Marvel', 'release_date': '2019-10-29', 'copyright': '\u00a92019 Marvel (P)2019 Marvel', 'publisher_summary': 'A fox. GraphicAudio\u00ae Production.'}]
    w.other = [item('o', 'Hill Fox', 500, (ab,), meta={'publishedYear': '2014'})]; w.run(); k = f'{GA}_a'; st = w.state(); e = st['books'][k]; assert e['kind'] == 'ga' and e['work'] and w.m('a')['publishedYear'] == '2014', e
    e['years']['audio'] = {'y': '2019', 'proof': 'Audible: released 2019'}; e['w']['publishedYear'] = '2019'; w.its['a']['media']['metadata']['publishedYear'] = '2019'; A.rw_json(os.path.join(A.SCRIPT_DIR, G.FILE), st)
    asked = []; monkeypatch.setattr(G, 'find', lambda *a, **q: asked.append(1)); w.run(); assert w.m('a')['publishedYear'] == '2014' and not asked; w.wrote.clear(); w.run(); w.run(); assert not w.wrote and not asked


# ---------------------------------------------------------------- F3031
def test_the_summary_counts_e_books_and_dramas(main_, monkeypatch, caplog):  # noqa: F811
    monkeypatch.setattr(A, 'stats', {**A.stats, 'processed': 0}); caplog.set_level('INFO'); f = lambda **q: A.looked3031({'processed': 0, **q})
    assert f() == (0, '') and f(processed=5) == (5, '') and f(ebooks3031=2, dramas3031=1) == (3, ' = 2 e-books, 1 dramatized audiobook') and f(processed=1, ebooks3031=1) == (2, ' = 1 audiobook, 1 e-book')
    monkeypatch.setattr(E, 'run_task', lambda *a, **q: {'done': 2}); monkeypatch.setattr(G, 'run', lambda *a, **q: {'books': 3, 'left': 1, 'later': 1}); main_.set('e_1', 'e_2', 'g_1', 'g_2', 'g_3'); A.single_other3010()
    A.log_run_summary(__import__('datetime').datetime.now(), {}); assert 'Books processed: 3 = 2 e-books, 1 dramatized audiobook (skipped' in caplog.text


def test_a_drama_on_ignore_is_not_counted(w, monkeypatch):  # noqa: F811
    w.its['a'] = item('a', 'Hill Fox', 400); k = f'{GA}_a'; monkeypatch.setattr(A, 'OVERRIDES', {k: {'ignore': True}}); n = w.run(only={k}); assert n['books'] == n['left'] == 1
