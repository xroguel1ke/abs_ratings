"""F2650 - F2653: 'The Sundering:: World of Warcraft: War of the Ancients, Book 3' (imported 2026-12-26 20:43) stayed so after its first run, as 'World of Warcraft' #3."""
import json, time

import pytest
import requests

import abs_ratings as A
import abs_series as Q
import ebook_match as M
import ebook_meta as E
import franchise_place as F
import test_behaviour_r101 as R
from test_f924_main_fields import AU, EB, lib  # noqa: F401 (the small library)
from test_f1095_ebook_match import hcb, world  # noqa: F401
from test_f1105_new_ebook_complete import task  # noqa: F401

W, S, B = 'World of Warcraft', 'World of Warcraft: War of the Ancients', 'Blizzard Entertainment'
RAW = 'The Sundering:: World of Warcraft: War of the Ancients, Book 3'
AU3 = (f'{S} - Book Three', 'The Sundering', [])


@pytest.mark.parametrize('a,b', [(RAW, 'The Sundering: World of Warcraft: War of the Ancients, Book 3'), ('Title: - Rest', 'Title: Rest'), ('Title - : Rest', 'Title: Rest'), ('Title: : Rest', 'Title: Rest'), ('Title - - Rest', 'Title - Rest'), ('Title :: Rest', 'Title: Rest'),
                                 ('Title:', 'Title'), ('Title -', 'Title'), (': Title', 'Title'), ('- Title', 'Title'), ('Title ()', 'Title'), ('Title [] (Unabridged)', 'Title (Unabridged)'), ('Title,, Rest', 'Title, Rest'), ('Title,: Rest', 'Title: Rest')])
def test_f2650_doubled(a, b): assert F.seps2650(a) == b and F.seps2650(b) == b


@pytest.mark.parametrize('t', ['Dune: House Atreides', 'Die drei ??? - und der Super-Papagei', 'std::vector in Practice', '1984', 'Re:Zero -Starting Life in Another World-, Vol. 1', 'Catch-22', '...And Justice for All', 'What If?: Serious Answers', 'Spider-Man - Venom: Part 1', '::', '-', 'Volume 10-', '.hack//G.U.', 'Mr. & Mrs. Smith (Again)', ''])
def test_f2650_left_alone(t): assert F.seps2650(t) == t


def test_f2651_the_label():
    f = F.tail2651; assert f(RAW, [(W, '3')]) == ('The Sundering', S, '3', W) and f(RAW, [(S, '3')])[:2] == ('The Sundering', S) and f(RAW, [('War of the Ancients', '3')], '', lambda n: n == W)[0] == 'The Sundering'
    assert f('The Well of Eternity: Blizzard Legends: World of Warcraft: War of the Ancients, Book One', [(W, '1')], B) == ('The Well of Eternity', S, '1', W) and f('Nemesis - Alex Cross, Book 2', [('Alex Cross', '2')])[0] == 'Nemesis'
    assert f('Rexus: Side Quest: The Completionist Chronicles, Book 3', [('The Completionist Chronicles', '3')])[:3] == ('Rexus: Side Quest', 'The Completionist Chronicles', '3')
    assert f("Guns of Tanith: Warhammer 40,000: Gaunt's Ghosts, Book 5", [("Gaunt's Ghosts", '5')])[0] == 'Guns of Tanith'
    assert f(RAW, []) is None and f(RAW, [], '', lambda n: n == S)[0] == 'The Sundering'
    for t, ser in ((f'{S}, Book 3', [(W, '3')]), ('Churchill: The Life, Volume 2', []), ('Churchill: The Life, Volume 2', [('Great Lives', '2')]), ('Book 3: World of Warcraft, Book 3', [(W, '3')]), ('Dune: House Atreides', [('Dune', '1')]), ('World of Warcraft: Traveler, Book 1', [(W, '1')]), ('Titan', [('The Titan', '1')]), ("Warhammer 40,000: Gaunt's Ghosts, Book 5", [("Gaunt's Ghosts", '5')])): assert f(t, ser) is None, t


@pytest.mark.parametrize('t, s, q', [('The Land: Monsters', 'Chaos Seeds', '8'), ('Hell Divers X: Fallout', 'Hell Divers', '10'), ('BuyMort: Closing Time: How I Crashed the Multiversal Market', 'Shopocalypse Saga', '6'), ('The Royal Ranger: The Red Fox Clan', "Ranger's Apprentice", '12')])
def test_f2651_a_title_with_a_colon_of_its_own(t, s, q):
    """Second review: 8,364 stock titles with their label put behind them; 116 lost the end of their own title ('The Land') before `known(u[1])`."""
    for sep in (':: ', ': ', ' - '): assert F.judge(f'{t}{sep}{s}, Book {q}', '', [(s, q)], '') == {'title': t}, sep


def test_f2652_the_place():
    j = lambda t, ser, au=None, hc=None, known=lambda n: False, sub='', stands=(): F.judge(t, sub, ser, B, au, hc, stands=stands, known=known); lib = lambda n: n == S
    for au in (AU3, None): assert j(RAW, [(W, '3')], au) == {'title': 'The Sundering', 'series': [(S, '3')]}
    assert j(RAW, [(S, '3')]) == {'title': 'The Sundering'} and j(RAW, [(S, '')]) == {'title': 'The Sundering', 'series': [(S, '3')]} and j(RAW, [], known=lib) == {'title': 'The Sundering', 'series': [(S, '3')]}
    assert j(RAW, [(W, '')]) == {'title': 'The Sundering'} and j(RAW, [(W, '')], known=lib) == {'title': 'The Sundering', 'series': [(S, '3')]}   # an umbrella without a number: only to a sub-series that stands here
    assert j(RAW, [(W, '7')]) == {'title': 'The Sundering'}  # its own place in the umbrella
    assert 'title' not in j(RAW, [(S, '4')]) or j(RAW, [(S, '4')])['title'] != 'The Sundering'  # two numbers of one series: nothing is cut
    x = 'Exile: Legend of Drizzt: Dark Elf Trilogy, Book 2'; D = 'Legend of Drizzt'
    assert j(x, [(D, '2')], None, (D, '2')) == {'title': 'Exile'} == j(x, [(D, '2')], ('Exile', '', [D])) and j(x, [(D, '2')])['series'] == [('Legend of Drizzt: Dark Elf Trilogy', '2')]
    two = [(D, '3'), ('The Dark Elf Trilogy', '3')]; y = x.replace('Exile', 'Sojourn').replace('2', '3'); assert j(y, two) == {'title': 'Sojourn'} == j(y, two[:1], None, ('the legend of drizzt', 3.0))
    assert j('Tides of Darkness', [(W, '3')]) == {} and Q.own_title810('Totenmeer:: Die Phileasson-Saga', [{'name': 'Die Phileasson-Saga', 'sequence': '6'}]) == 'Totenmeer'


def book(monkeypatch, title, author, narr, folder, asin, minutes, series, answers, dry, sub=None):
    """A complete first import through process_queue. answers(url, params) -> products of a search or None. -> the book as it stands afterwards"""
    iid = f'f2650-{time.time_ns()}'; md = {'title': title, 'subtitle': sub, 'authors': [{'name': author}], 'narrators': [narr], 'asin': asin, 'genres': ['Audiobook'], 'publisher': None, 'publishedYear': None, 'description': 'x' * 300, 'isbn': None, 'language': None,
                                                  'explicit': False, 'abridged': False, 'series': [{'id': 's', 'name': n, 'sequence': q} for n, q in series]}
    it = {'id': iid, 'libraryId': R.LIB, 'relPath': f'{author}/{folder}', 'path': f'/data/audiobooks/{author}/{folder}', 'mediaType': 'book', 'tags': [], 'addedAt': (time.time() - 240) * 1000,
          'media': {'metadata': md, 'duration': minutes * 60, 'tags': [], 'audioFiles': [], 'chapters': [], 'coverPath': None}}
    seen, orig = {}, A.abs_update

    def up(i, k, t, u, old, src, *a, **kw):
        w = kw.get('written'); w = {} if w is None else w; kw['written'] = w; ok = orig(i, k, t, u, old, src, *a, **kw)
        if ok and isinstance(u, dict): seen.update(w if w else u if dry else {})
        return ok

    def request(self, method, url, **kw):
        r = requests.Response(); r.url = url; p = answers(url, kw.get('params') or {}); r.status_code, r._content = (404, b'{}') if p is None else (200, json.dumps({'products': p}).encode()); return r
    monkeypatch.setattr(A, 'abs_update', up); monkeypatch.setattr(A, 'abs_session', R._FakeABS({iid: it})); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(requests.sessions.Session, 'request', request)
    for n, v in (('DRY_RUN', dry), ('HARDCOVER_ENABLED', False), ('GOODREADS_ENABLED', False), ('aud_prefetch', lambda i: None), ('hc_prefetch', lambda k: None), ('MANUAL_FIELDS', {})): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(A.time, 'sleep', lambda s: None)
    A.process_queue([{'id': iid, '_lib': R.LIB, 'media': it['media']}], {}, {}, {}); return seen


SUND = {'asin': '1950366308', 'title': f'{S} - Book Three', 'subtitle': 'The Sundering', 'authors': [{'name': 'Richard A. Knaak'}], 'narrators': [{'name': 'Ramon de Ocampo'}], 'runtime_length_min': 692, 'language': 'english', 'publisher_name': B, 'release_date': '2020-09-18', 'rating': {}, 'series': []}


@pytest.mark.parametrize('dry', [True, False])
@pytest.mark.parametrize('title', [RAW, RAW.replace('::', ':'), RAW.replace('::', ' - :')])
def test_the_sundering(monkeypatch, title, dry):
    """The folder is called like Audible's label, the file tag says 'World of Warcraft' #3."""
    monkeypatch.setitem(A.AUD_PREFETCH, (R.HOST, SUND['asin']), SUND)
    m = book(monkeypatch, title, 'Richard A. Knaak', 'Narrator: Ramon De Ocampo', 'World of Warcraft - War of the Ancients - Book Three {Ramon de Ocampo}', SUND['asin'], 693, [(W, '3')], lambda u, p: None, dry)
    assert m['title'] == 'The Sundering' and [(x['name'], x['sequence']) for x in m['series']] == [(S, '3')] and not m.get('subtitle') and m['publisher'] == B


@pytest.mark.parametrize('minutes', [560, 700])
def test_tides_of_darkness(monkeypatch, minutes):
    """World of Warcraft #3 by Aaron Rosenberg, read by a fan, no product at Audible: the books of that name by other people give nothing, not even one of the same length."""
    asked = []; p = lambda a, au, n, d, **k: {**SUND, 'asin': a, 'title': 'Tides of Darkness', 'subtitle': '', 'authors': [{'name': au}], 'narrators': [{'name': n}], 'runtime_length_min': d, 'publisher_name': 'Another House', **k}
    other = [p('B0TARR0001', 'Judith Tarr', 'Ann Reader', 700, series=[{'title': 'Avaryan Resplendent', 'sequence': '3', 'asin': 'S1'}]), p('B0OTHER002', 'Someone Else', 'Bob Voice', 560), p('B0OTHER003', 'Aaron Smith', 'Jay Lindner', 560)]
    monkeypatch.setattr(A, 'AUD_PREFETCH', {})
    def answers(url, params):
        if 'catalog/products' not in url: return None
        asked.append(params); return other
    m = book(monkeypatch, 'Tides of Darkness', 'Aaron Rosenberg', 'Jay Linder', '03 - Tides of Darkness {Jay Linder}', None, minutes, [(W, '3')], answers, True)
    assert asked and not {'asin', 'title', 'subtitle', 'authors', 'narrators', 'series', 'publisher', 'publishedYear', 'cover', 'isbn'} & set(m), m


FOLDER = '/data/media/books/ebooks/Richard A. Knaak/World of Warcraft - War of the Ancients - Book Three'


@pytest.mark.parametrize('new_only', [True, False])
@pytest.mark.parametrize('known', [False, True])
def test_the_ebook(task, monkeypatch, new_only, known):   # noqa: F811
    """b29b5296, through the whole e-book task: as a new book and as a finished one that a full run looks at again after a program change; beside it the audiobook with the same wrong title."""
    asked = []; monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'prefetch819', lambda *a, **k: None); monkeypatch.setattr(E, 'hc_step', lambda l_, i_, st: asked.append(task.md(f'{l_}_{i_}')['title'])); monkeypatch.setattr(E, 'program1291', lambda: 'p2')
    k = task.add(EB, 'sund', RAW, ['Richard A. Knaak'], [(W, '3')]); t = task.add(EB, 'tides', 'Tides of Darkness', ['Aaron Rosenberg'], [(W, '3')]); a = task.add(AU, 'au', RAW, ['Richard A. Knaak'], [(W, '3')])
    A.SOURCE_STATE[a] = {'aud': {'asin': None, 'runtime_sec': 36000, 'title_raw': AU3[0], 'subtitle_raw': AU3[1], 'authors_raw': ['Richard A. Knaak'], 'meta_raw': {'language': 'english', 'series': []}}}   # Audible's own record
    for x, p in ((k, FOLDER), (a, FOLDER.replace('ebooks', 'audiobooks') + ' {Ramon de Ocampo}')): task.its[x.split('_', 1)[1]].update(path=p, relPath=p.split('/books/')[1].split('/', 1)[1])
    if known: task.known('sund', 'tides')
    task.go(new_only=new_only); m = task.md(k); assert E.program1291() == 'p2'
    if known and new_only: assert m['title'] == RAW; return   # a finished book is the full run's
    assert (m['title'], m['seriesName']) == ('The Sundering', f'{S} #3') and all(x != RAW for x in asked)
    if not new_only: assert (task.md(a)['title'], task.md(a)['seriesName']) == ('The Sundering', f'{S} #3')   # the stock's audiobook in the same full run
    assert (task.md(t)['title'], task.md(t)['seriesName']) == ('Tides of Darkness', f'{W} #3')
    assert not [x for x in task.go(new_only=False) if x[0] in (k, t)]   # and it stays


def test_label2654(monkeypatch):
    monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(A, 'LIB_SERIES_NAMES', {}); it = {'id': 'x', 'libraryId': 'e'}; f = lambda t, s=None, ser=((W, '3'),): E.label2654(t, s, list(ser), it)
    assert f(RAW) == {'title': 'The Sundering', 'series': [(S, '3')]} and f('The Sundering', None, [(S, '3')]) == {} and f('Dune:: Messiah', None, []) == {'title': 'Dune: Messiah'} and f('Dune', 'A: - B', []) == {'subtitle': 'A: B'} and f('Dune: House Atreides', 'A Novel', [('Dune', '1')]) == {}
    A.HC_CACHE['e_x'] = {'t': 'The Sundering', 'sp': [W, 3.0]}; assert f(RAW) == {'title': 'The Sundering'}   # Hardcover has a place in the umbrella itself
    A.HC_CACHE['e_x'] = {'t': 'The Sundering', 'sp': ['war of the ancients trilogy', 3.0]}; assert f(RAW)['series'] == [(S, '3')]


@pytest.mark.parametrize('e_title', [RAW, 'The Sundering'])
def test_hardcover_book_of_the_ebook(world, monkeypatch, e_title):   # noqa: F811
    """'Hardcover book of its e-book 'The Sundering' not taken: title 0.39, author ?'"""
    aud = {'title_raw': AU3[0], 'subtitle_raw': AU3[1], 'authors_raw': ['Richard A. Knaak'], 'asin': 'B0b0', 'meta_raw': {'language': 'english', 'series': []}}
    b = hcb(594423, 'The Sundering', 'Richard A. Knaak', 'War of the Ancients Trilogy', 3, year=2005); k, ek = world.add(RAW, 'Richard A. Knaak', f'{W} #3', b, e_title=e_title, aud=aud, folder='Richard A. Knaak/World of Warcraft - War of the Ancients - Book Three')
    real = A.hc_target_titles; monkeypatch.setattr(A, 'hc_target_titles', lambda a, s, t, u=None: real(a, s, t, u, [{'name': W, 'sequence': '3'}]))   # as the book step calls it
    h = world.hc(b); d, st = world.look(k); assert (st, d['id'], d.get('rate1095')) == ('found', 594423, None) and 'search' not in h.asked


@pytest.mark.parametrize('title,author,pos,ok', [('The Sundering', 'Richard A. Knaak', 3, True), ('The Sundering', 'Richard A. Knaak', None, True), ('The Sundering', 'Jacqueline Carey', None, False), ('The Sundering', 'Richard A. Knaak', 2, False), ('The Demon Soul', 'Richard A. Knaak', 2, False)])
def test_crosscheck_against_a_label(title, author, pos, ok):
    aud = {'title_raw': AU3[0], 'subtitle_raw': AU3[1], 'authors_raw': ['Richard A. Knaak'], 'meta_raw': {'language': 'english', 'series': []}}
    assert A.hc_audible_crosscheck({'title': title, 'authors': [author], 'source': 'cache', 'series': [('War of the Ancients Trilogy', pos)] if pos else []}, aud)[0] is ok
