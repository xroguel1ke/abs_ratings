"""F3275 - F3280: a placeholder asks everybody and takes the last resort, second authors of the title page, a question asked under the old title, the author as publisher, Wikidata for one year. Made-up books."""
import json, os, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, abs_series as S, ebook_meta as E, first_credits as FC, main_fields as MF, recording_isbns as RI
from test_f1180_cover_text import CT, clean, book  # noqa: F401
from test_f896_side_bars import LIB, EB, art, jpg, world  # noqa: F401
from test_f853_audiobook_cover import ebook, old_calibre  # noqa: F401
from test_f1107_year_imprint import lib  # noqa: F401

EM = {'title': 'Lantern Street', 'authors': [{'name': 'Ada Quill'}], 'language': 'English'}
same = E.same_person889


# ---- F3275
def test_the_cover_with_amazons_line_is_the_last_but_one(monkeypatch):
    monkeypatch.setattr(CT, 'shows', lambda d, m: d != b'no title'); monkeypatch.setattr(CT, 'signed1696', lambda d, m: True); monkeypatch.setattr(E, 'cover_good765', lambda d: True); monkeypatch.setattr(E, 'image_size742', lambda d: (100, len(d)))
    monkeypatch.setattr(E, 'editions3275', lambda *a: None); monkeypatch.setitem(CT._S, 'tech3275', [b'small', b'much larger', b'no title', b'the drawn page itself'])
    f = lambda **k: E.last3275(EM, 7, lambda d: d == b'the drawn page itself', **k); assert f()[0] == b'much larger' and f(ask=False)[0] == b'much larger'
    monkeypatch.setattr(E, 'editions3275', lambda *a: b'clean'); assert f()[0] == b'clean' and f(ask=False)[0] == b'much larger'; monkeypatch.setitem(CT._S, 'tech3275', []); assert f(ask=False) == (None, '')


def test_the_gate_keeps_it_aside(monkeypatch):
    say = {'v': ('TECH', "Amazon's 'Copyrighted Material' on it")}; monkeypatch.setattr(CT, 'verdict', lambda d, b: say['v']); monkeypatch.setattr(CT, '_bind', lambda: None); monkeypatch.setattr(CT, 'book_of', lambda *a: {'t': 'Lantern Street'}); monkeypatch.setitem(CT._S, 'tech3275', [])
    assert CT.gate(EM, 7, lambda d: False)(b'x') and CT._S['tech3275'] == [b'x']; say['v'] = ('TECH', "stranger: Cy Orr"); assert CT.gate(EM, 7, lambda d: False)(b'z') and CT._S['tech3275'] == [b'x']; say['v'] = ('TECH', CT.LISTED); assert CT.gate(EM, 7, lambda d: False)(b'y') and CT._S['tech3275'] == [b'x']  # a picture somebody refused stays refused


def test_other_editions_of_the_work(monkeypatch):
    class R:
        def __init__(s, j=None, c=None): s.j, s.content = j, c
        def json(s): return s.j
    ed = lambda c, t='Lantern Street', la='eng', **k: {'covers': [c], 'title': t, 'languages': [{'key': f'/languages/{la}'}], **k}; asked = []
    rows = [ed(1, la='ger'), ed(2, physical_format='Audio CD'), ed(3, t='The Other Book'), {'title': 'Lantern Street', 'languages': [{'key': '/languages/eng'}]}, ed(4), ed(5)]
    def ask(url, params, *a):
        asked.append(url); return True, R({'docs': [{'key': '/works/OL9W', 'title': 'Lantern Street', 'author_name': ['Ada Quill']}]}) if 'search' in url else R({'entries': rows}) if 'editions' in url else R(c=url.split('/id/')[1][:1].encode())
    monkeypatch.setattr(E, '_ask853', ask); monkeypatch.setattr(CT, 'able', lambda: True); monkeypatch.setattr(CT, 'gate', lambda em, hid, bad, **k: bad); monkeypatch.setattr(CT, 'shows', lambda d, m: True); monkeypatch.setattr(E, 'cover_good765', lambda d: d != b'4')
    assert E.editions3275(EM, 7, lambda d: False) == b'5' and len(asked) == 4; assert E.editions3275({**EM, 'authors': []}, 7, lambda d: False) is None and E.editions3275({**EM, 'title': 'Unknown Thing'}, 7, lambda d: False) is None


def test_a_drawn_page_asks_the_further_sources(ebook, monkeypatch):
    W = ebook; k_ = {}; new = jpg(art(1000, 1500, 5)); monkeypatch.setattr(CT, 'able', lambda: True); monkeypatch.setattr(CT, 'further', lambda k, count=True: True); monkeypatch.setattr(E, 'better1697', lambda em, h, bad, c, s, **k: k_.update(k) or (new, 'print edition (Amazon)'))
    assert E.cover_step742(EB, W['it'], False, {}) is True and W['cov']['e'] == new and k_['worse'] and k_['poor']


@pytest.mark.parametrize('says, last, taken', [('fullcast', True, True), ('fullcast', False, False), (None, True, False), ('', False, True)])
def test_the_audiobooks_picture_with_a_label_only_for_a_placeholder(monkeypatch, says, last, taken):
    monkeypatch.setattr(E, '_abs_cover763', lambda i: b'sq'); monkeypatch.setattr(E, 'is_squared3020', lambda *a: False); monkeypatch.setattr(E, 'image_size742', lambda d: (900, 900)); monkeypatch.setattr(E, 'portrait_from_square750', lambda d: b'pt'); monkeypatch.setattr(CT, 'sound2279', lambda *a: says)
    assert (E.artwork2279({'id': 'a', 'media': {'metadata': {}}}, EM, **({'last': True} if last else {}))[1] == b'pt') is taken  # None: the lettering could not be read just now


def test_the_drawn_page_in_the_file_does_not_come_back(ebook, monkeypatch, tmp_path):
    """somebody complained about the drawn page (PLAIN); it is the file's own cover, too; the audiobook's picture names its reader: three passes, the stopgap stays"""
    W = ebook; page_ = jpg(art(600, 800, 3)); W['cov']['e'] = page_; key = f"{EB}_e"; W['add']('a', 'I, Claudius', jpg(art(900, 900, 9)), author='Robert Graves', path='/data/audiobooks/Robert Graves/I, Claudius'); E._AUDIO_BY750[('__folder__', E.folder_key739(W['it']['path']))] = (LIB, W['items'][0])
    monkeypatch.setattr(E, '_file_cover763', lambda i: page_); monkeypatch.setattr(E, 'better1697', lambda *a, **k: (None, '')); monkeypatch.setattr(CT, 'sound2279', lambda *a: 'readby'); monkeypatch.setattr(CT, 'able', lambda *a: True); monkeypatch.setattr(CT, 'gate', lambda em, hid, bad, **k: bad); monkeypatch.setattr(CT, 'shows', lambda *a: True)
    monkeypatch.setattr(E, 'editions3275', lambda *a: None); monkeypatch.setattr(E, 'unsigned2560', lambda *a: False); monkeypatch.setattr(CT, 'at_book', lambda k, it, em, cur, d, new, st: d.get(k)); E._COVERLIST763.update(d={key: {'code': 'PLAIN', 'why': 'a drawn page', 'ts': '2026-12-01T00:00:00+00:00'}}, changed=False)
    monkeypatch.setattr(A, 'journal_last', lambda k, f: None); assert E.cover_check763(EB, W['it'], False, {}) is True and (stop := W['cov']['e']) != page_ and E.complained3275(key, page_) and not E.complained3275(key, stop)
    for _ in range(3): E._COVERLIST763['d'] = {key: {'code': 'AUDIO', 'why': 'audio: readby', 'by': 'F1180', 'h': CT.md5(stop), 'ts': '2026-12-02T00:00:00+00:00'}}; assert E.cover_check763(EB, W['it'], False, {}) is False and W['cov']['e'] == stop


# ---- F3276, F3277
def test_two_names_in_the_description():
    f = FC.joined2131; two = "bestselling authors W. Marten Hale and Kathryn O'Dell HaleAt the publisher's request, this title is sold without"
    assert f(two, ['W. Marten Hale'], "Kathryn O'Dell Hale") and f('by Ada Quill and Bo Marsh.', ['Ada Quill'], 'Bo Marsh') and not f('by Ada Quill and Bo Marshall', ['Ada Quill'], 'Bo Marsh') and not f('translated by Ada Quill and Bo Marsh', ['Ada Quill'], 'Bo Marsh')
    assert not f('Wendy Marten Hale and Kathryn Hale', ['W. Marten Hale'], 'Kathryn Hale')


page = lambda *l: ''.join(f'<p>{x}</p>' for x in l)
@pytest.mark.parametrize('lines, new', [
    (('LANTERN STREET', 'ADA QUILL', 'WITH B. A. MCMARSH', 'HARBOUR BOOKS', 'Copyright © 2008 Ada Quill'), ['B. A. McMarsh']), (('Lantern Street', 'By Ada Quill &amp; Bo Marsh', 'A Harbour Novella'), ['Bo Marsh']), (('Lantern Street', 'Ada Quill', 'and Bo Marsh'), ['Bo Marsh']),
    (('Lantern Street', 'Ada Quill', 'Bo Marsh'), []), (('Lantern Street', 'Ada Quill', 'Illustrated by Bo Marsh'), []), (('Lantern Street', 'Edited by Ada Quill and Bo Marsh'), []), (('Also by Ada Quill', 'Salt', 'Ada Quill and Bo Marsh'), []),
    (('Lantern Street', 'Copyright © 2008', 'Ada Quill and Bo Marsh'), []), (('Lantern Street', 'Ada Quill', 'with Harbour Press'), []), (('Lantern Street', 'Ada Quill', 'with a new foreword'), []), (('Lantern Street', 'Ada Quill', 'with Bo Marsh', 'Illustrator'), []), (('Lantern Street', 'Cy Orr and Bo Marsh'), []),
    *(((('Lantern Street', 'Ada Quill', x)), []) for x in ('WITH BONUS MATERIAL', 'With Bonus Chapters', 'With New Material', 'WITH READERS GUIDE', 'WITH COLOR PLATES', 'WITH DEEPEST GRATITUDE')), (('Lantern Street', 'Ada Quill and Lantern Street'), []),
    (('Lantern Street', 'Ada Quill', 'and Bo Marsh', 'Pictures'), []), (('Lantern Street', 'Ada Quill and Bo Marsh', 'Pictures by Bo Marsh'), [])])
def test_who_stands_beside_ours_on_the_title_page(lines, new): assert FC.beside3277('Lantern Street', ['Ada Quill'], page(*lines), same) == new


@pytest.mark.parametrize('name, lines, named, ok', [('Bonus Quill', (), (), True), ('Bo Marsh', (), (), False), ('Bo Marsh', ('Copyright © 2008 by Ada Quill and Bo Marsh',), (), True), ('Bo Marsh', ('About the Authors', 'Ada Quill lives in Leeds.', 'Bo Marsh is a baker.'), (), True),
                                                    ('Bo Marsh', ('About the Author', 'Ada Quill lives in Leeds.'), (), False), ('Bo Marsh', (), ('Bo Marsh',), True), ('Velvet Curtains', ('Cover © 2008 Someone Else',), ('Bo Marsh',), False)])
def test_a_second_witness_for_the_person(name, lines, named, ok): assert FC.witness3277(name, ['Ada Quill'], page('Lantern Street', *lines), named, same) is ok


def test_a_co_author_of_hardcover_is_a_candidate(monkeypatch):
    monkeypatch.setattr(A, 'HC_CACHE', {'e_1': {'id': 5}}); monkeypatch.setattr(E, 'kept_roles1351', lambda i: (['Ada Quill'], [['Ada Quill', 'author'], ['Bo Marsh', 'co-author'], ['Cy Orr', 'illustrator']])); assert E.co_roles3276('e_1', ['Ada Quill']) == ['Bo Marsh'] and E.co_roles3276('e_1', []) == [] and E.co_roles3276('e_2', ['Ada Quill']) == []


@pytest.mark.parametrize('new_, got', [(True, ['Ada Quill, Bo Marsh', 'Ada Quill, Bo Marsh']), (False, ['Ada Quill', 'Ada Quill']), ('alone', ['Ada Quill', 'Ada Quill'])])
def test_a_new_ebook_gets_the_second_author_of_its_title_page(monkeypatch, tmp_path, new_, got):
    from test_f889_co_authors import _stock
    run, by, log = _stock(monkeypatch, tmp_path, ['Ada Quill'], ['Ada Quill'], [], page('Rama Revealed', 'ADA QUILL', 'WITH BO MARSH', 'Copyright © 2008 Ada Quill and Bo Marsh' if new_ != 'alone' else 'Copyright © 2008 Ada Quill')); monkeypatch.setattr(E, 'fresh1190', lambda it: new_); E._OPF871['d']['1']['s'] = [None, None]; assert run() == got
    if new_: run(); assert not [x for x in log if x[0] == 'page']


# ---- F3278
def test_a_question_under_the_old_title_is_asked_again(monkeypatch):
    j = {}; monkeypatch.setattr(A, 'journal_last', lambda k, f: j.get(f)); t = int(time.time() * 1000); at = lambda ms: {'ts': time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(ms / 1000))}
    assert not E.renamed3278('e_1', t); j['subtitle'] = at(t + 120000); assert E.renamed3278('e_1', t) and not E.renamed3278('e_1', t + 240000) and not E.renamed3278('e_1', None)


# ---- F3279
P1, P2 = '9780983196', '9781939366'
def num(p, n): d = f'{p}{n:02}'; return d + str(-sum(int(c) * (1 + 2 * (i % 2)) for i, c in enumerate(d)) % 10)
def eb(i, pub, isbn='', title='', author='Ada Quill'): return {'id': i, 'path': f'/x/{i}', 'media': {'tags': [], 'metadata': {'title': title or i, 'authorName': author, 'publisher': pub, 'seriesName': 'Lantern League #1', 'isbn': isbn, 'language': 'English'}}}


@pytest.mark.parametrize('np, isbn, block, got', [([['u', 'Dark Harbour Media']], num(P2, 1), P2, 'Dark Harbour Media'), ([['a', 'Dragon Moor Press']], num(P2, 1), P2, None), ([['p', 'Ada Quill']], num(P2, 1), P2, None), ([], num(P2, 1), P1, 'Dark Harbour Media'), ([], '', P1, None), ([], num(P2, 1), P2, None),
                                                   ([['p', 'Quill House Books']], num(P2, 1), P2, None)])
def test_the_house_instead_of_the_author(monkeypatch, tmp_path, np, isbn, block, got):
    bs = [eb('x', 'Ada Quill', isbn), eb('b', 'Dark Harbour Media', num(P1, 2)), eb('c', 'Dark Harbour Media', num(P1, 3))]; c = {'e_x': {'v': 'right', 'np': np, 'ni': [[num(block, 9), 'r']]}, 'e_b': {'v': 'right', 'ni': [[num(P1, 2), 'r']]}, 'e_c': {'v': 'right', 'ni': [[num(P1, 3), 'r']]}}
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); json.dump({'books': c}, open(tmp_path / 'ebook_content.json', 'w')); monkeypatch.setattr(A, 'yours981', lambda *a: False); monkeypatch.setattr(MF, 'held_', lambda *a, **k: False); monkeypatch.setattr(A, 'undone_before', lambda *a: False)
    monkeypatch.setattr(A, '_UNDONE_VAL', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set()); monkeypatch.setattr(E, 'full', lambda i: next(b for b in bs if b['id'] == i)); w = []; monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, m, s: w.append((i, up['publisher'], s)) or True); monkeypatch.setattr(A, 'DRY_RUN', False)
    MF.page_author3279(A, E, [('e', b) for b in bs], False, {}); assert w == ([('x', got, 'page_author3279')] if got else [])


def test_one_house_one_spelling():
    assert [S.house980(x) for x in ('One Peace Ebooks', 'Dark Overlord', 'Dark Øverlord Media', 'Disney • Hyperion Books')] == ['One Peace Books', 'Dark Øverlord Media', 'Dark Øverlord Media', 'Disney Hyperion'] and S.house980('Empty Set Entertainment') == 'Empty Set Entertainment'


# ---- F3280
@pytest.mark.parametrize('wd, year', [({'wd': []}, '2005'), ({'wd': [{'q': 'Q1', 'l': True, 'y': [2004], 's': []}]}, '2025'), ({}, '2025')])
def test_wikidata_is_asked_for_the_only_later_edition(lib, monkeypatch, wd, year):
    import year_imprint as Y
    lib.add('e_b', '2025', False, 'year_hc767'); A.HC_CACHE['e_b'] = {'id': 7, 'y': 2025, 'ey': [2025]}; lib.yr['e_b'] = {'v': 'right', 'yv': Y.VERSION, 'yr': {'p': [2005], 'r': [2005], 's': [2005], 'b': [2013]}}
    asked = []; monkeypatch.setattr(A.YS, 'budget_left', lambda: 5); monkeypatch.setattr(A.YS, 'lookup', lambda k, *a, **q: asked.append(k) or (wd, True)); lib.go(1); assert lib.year('e_b') == year and asked


def test_the_counts_of_the_whole_site_are_no_votes():
    """F3281: every way into HC_CACHE leaves them out, the small number in such a list, too; honest votes and everything else stay."""
    import abs_ratings as A, graphic_audio as G
    big = {'id': 1, 'y': 2001, 'gva': [['Fantasy', 67744], ['Novella', 30]], 'gv': {'Fantasy': 67744}}; only = {'id': 2, 'gv': {'Fantasy': 95236, 'Science Fiction': 0}}; ok = {'id': 3, 'gva': [['Fantasy', 74], ['Magic', 2]], 'gv': {'Fantasy': 74}}
    c = A.HcCache3281({'a': big}); c['b'] = only; c.update({'c': ok}); c.setdefault('d', big); c.update(e=big)
    assert c['a'] == c['d'] == c['e'] == {'id': 1, 'y': 2001} and c['b'] == {'id': 2} and c['c'] == ok and big['gva']
    assert '\nHC_CACHE, HC_PREFETCH = HcCache3281(), {}' in open(A.__file__, encoding='utf-8').read()  # the tests put an empty dict there
    assert not A.site_totals3281(None) and not A.site_totals3281([['x'], 'y', ['z', None]]) and A.site_totals3281([('Classics', 1000)]) and not A.site_totals3281([('Classics', 999)])
    b = lambda n: {'id': 1, 'slug': 's', 'title': 'T', 'cached_tags': {'Genre': [{'tag': 'Fantasy', 'count': n}, {'tag': 'Comics', 'count': 3}]}}
    assert A.hc_result(b(9), 'x')['genre_votes'] == [('Fantasy', 9), ('Comics', 3)] and A.hc_result(b(94972), 'x')['genre_votes'] is None
    assert G.votes2739(b(9))['fantasy'] == 9 and not G.votes2739(b(94972))


def test_votes_of_an_earlier_answer_stay(monkeypatch):
    import abs_ratings as A
    monkeypatch.setattr(A, 'HC_CACHE', A.HcCache3281({'k': {'id': 1, 'gva': [['Fantasy', 4]]}})); r = lambda i, n: A.hc_cache_entry('k', A.hc_result({'id': i, 'slug': 's', 'title': 'T', 'cached_tags': {'Genre': [{'tag': 'Horror', 'count': n}]}}, 'x'))
    assert r(1, 50000)['gva'] == [['Fantasy', 4]] and 'gva' not in r(2, 50000) and r(1, 5)['gva'] == [['Horror', 5]]
