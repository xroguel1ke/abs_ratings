"""F2630 - F2645 (live sample 3, 2026-12-26): descriptions, numbers, genres, apostrophes, sub-series, subtitles and ratings that are not the book's."""
import copy
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402
import ebook_meta as E  # noqa: E402
import genre_order as GO  # noqa: E402
import main_fields as MF  # noqa: E402
import recording_isbns as RI  # noqa: E402
import series_places as P  # noqa: E402
import stray_records as SR  # noqa: E402
import text_owner as TO  # noqa: E402

STORY = 'Mara Oakenfell knows the crooked lighthouse at the end of the harbour, and the drowned bell that rings below it. ' * 4 + 'Will she ever leave?'
LX, EX = 'lib-audio', 'lib-ebook'


@pytest.fixture(autouse=True)
def _own(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'LIBRARY_IDS', [LX]); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(RI, '_OWN', {'path': None, 'd': {}}); monkeypatch.setattr(RI, '_NUMBERS', {'n': None, 'd': {}, 't': 0}); monkeypatch.setattr(E, 'kept_editions1011', lambda: []); monkeypatch.setattr(TO, 'STATE', {})
    monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, 'hc_facts', lambda k: {}); monkeypatch.setattr(E, 'hc_kept942', lambda k: '')


def book(i, title, author, text='', lang='English', series='', path=None, **m):
    return {'id': i, 'path': path or f'/x/{i}', 'media': {'tags': m.pop('tags', []), 'metadata': {'title': title, 'authorName': author, 'authors': [{'name': author}], 'narrators': [], 'language': lang, 'seriesName': series, 'description': text, 'genres': m.pop('genres', []), **m}}}


def shelf(monkeypatch, *its):
    by = {i['id']: i for i in its}; out = []
    monkeypatch.setattr(E, 'full', lambda i: copy.deepcopy(by[i]))
    def upd(iid, key, title, up, old, source, **k): out.append((iid, up, source)); by[iid]['media']['metadata'].update(up); return True
    monkeypatch.setattr(A, 'abs_update', upd); return out


# F2630 / F2631 / F2633
def test_copy_of_volume_one_goes_and_does_not_come_back(monkeypatch):
    eb = [(EX, book(f'w{n}', f'The Inn, Vol. {n}', 'pirateaba', f'<p>{STORY}</p>', series=f'The Inn (Web) #{n}')) for n in range(1, 5)]; out = shelf(monkeypatch, *(i for _, i in eb)); st = {}
    assert TO.run(A, E, eb, [], False, st) == 3 and {x[0] for x in out} == {'w2', 'w3', 'w4'} and all(not A.strip_rating_block(x[1]['description']) for x in out)
    k = f'{EX}_w2'; assert TO.refused(A, k, f'<p>{STORY}</p>') and TO.guard(A, k, {'description': f'<p>{STORY}</p>'}, {'description': ''}) == {}
    assert TO.guard(A, k, {'description': f'<p>{STORY}</p>'}, {}, 'manual:you') and TO.guard(A, k, {'description': '<p>Another text.</p>'}, {})
    out.clear(); assert not TO.run(A, E, eb, [], False, {}) and not out


def test_a_publishers_text_for_a_whole_series_stays(monkeypatch):
    eb = [(EX, book(f'w{n}', f'Weir {n}', 'Will Wight', f'<p>{STORY}</p>', series=f'Weir #{n}')) for n in range(1, 5)]; out = shelf(monkeypatch, *(i for _, i in eb)); assert not TO.run(A, E, eb, [], False, {}) and not out


def test_another_books_text_gets_the_audiobooks(monkeypatch):
    other = 'The starship crew met aliens beyond the galaxy, where cyborgs guard an android and the human race is hunted by them. ' * 3
    fill = [(EX, book(f'f{n}', f'Book {n}', f'Writer {n}', f'<p>A plain tale about number {n}, told without anything else to say, for all who like plain tales of plain people.</p>')) for n in range(300)]
    e, a = book('e', 'Gods of War', 'Conn Iggulden', f'<p>{other}</p>', genres=['Historical Fiction'], path='/e/C/Gods/01 - Gods of War'), book('a', 'Gods of War', 'Conn Iggulden', f'<p>{STORY}</p>', genres=['Historical Fiction'], path='/a/C/Gods/01 - Gods of War {R}')
    out = shelf(monkeypatch, e, a); assert TO.run(A, E, [(EX, e), *fill], [(LX, a)], False, {}) == 1 and 'lighthouse' in out[0][1]['description']


# F2632
@pytest.mark.parametrize('last', ["Don't miss Jane Doe's new book, The Second House!"])
def test_adverts_at_the_end(last): t = A.desc_tidy940(f'<p>{STORY}</p><p>{last}</p>'); assert last[:12] not in t and A.desc_tidy940(t) == t and t.startswith('<p>Mara')


# F2634 - F2636
def test_numbers_of_other_editions():
    m = {'title': 'Atonement', 'authors': [{'name': 'Ian McEwan'}], 'language': 'English', 'publisher': 'Anchor'}; now = int(time.time())
    assert all(RI.why(A, E, i, m['publisher'], {}, m).startswith('strong') for i in ('9787532744572', '9781410422545', '9780739467350', '9789024557332')) and not RI.edition(A, '9780385721790', m)
    assert not RI.edition(A, '9788076190832', {**m, 'publisher': 'Magic Dome Books'}) and not RI.edition(A, '9782253000000', {**m, 'language': 'French'})
    RI.owners(A)['9781402736964'] = ['Classic Starts: The Wind in the Willows', ['Kenneth Grahame'], now, 'Sterling']; assert 'retelling' in RI.why(A, E, '9781402736964', '', {}, {'title': 'The Wind in the Willows', 'language': 'English'})


def test_wrong_cards_of_open_library(monkeypatch):
    now = int(time.time()); m = {'title': 'Inquisitor', 'authors': [{'name': 'Mitchell Hogan'}], 'publisher': 'Random House Worlds', 'language': 'English'}; i = '9780593500000'; ed = lambda p, f=1, t='Inquisitor': {'title': t, 'isbn_13': i, 'reading_format_id': f, 'publisher': p and {'name': p}}
    def says(card, *eds): RI.owners(A)[i] = [*card[:2], now, *card[2:]]; monkeypatch.setattr(RI, 'numbers', lambda *a: {i: [(1, e) for e in eds]}); return bool(RI.stranger(A, E, i, m))
    assert says(('Deathblade', ['Clint Werner'], 'Games Workshop'), ed('Games Workshop')) and says(('Deathblade', ['Clint Werner']))
    assert not says(('Treadle', ['Random House'])) and not says(('Deathblade', ['Clint Werner'], 'LSU Press'), ed('Gollancz')) and not says(('Deathblade', ['Clint Werner'], 'Games Workshop'), ed('Games Workshop', 4))
    assert not says(('Deathblade', ['MitchellHogan'])) and says(('Deathblade', ['Mitchell Werner'])) and not says(('Deathblade', ['丸山くがね']))


def test_audiobook_loses_a_strangers_number(monkeypatch):
    b = book('a', 'The Capital', 'Writer One', isbn='9798891733213'); out = shelf(monkeypatch, b); monkeypatch.setattr(A, 'hc_facts', lambda k: {'id': 5}); st = {}
    monkeypatch.setattr(RI, 'numbers', lambda *a: {'9798891733213': [(5, {'title': 'The Duchy'})]}); RI.audio_strangers(A, E, [(LX, b)], False, st); assert not out  # its own Hardcover book has it
    monkeypatch.setattr(RI, 'numbers', lambda *a: {'9798891733213': [(9, {'title': 'The Duchy'})]}); monkeypatch.setattr(RI, 'ask_owners', lambda *a: True); RI.audio_strangers(A, E, [(LX, b)], False, st); assert out == [('a', {'isbn': ''}, 'isbn_owner2634')] and st == {'isbn_owner': 1}
    RI.audio_strangers(A, E, [(LX, b)], False, st); assert len(out) == 1


# F2637 - F2640
def test_genre_order():
    assert GO.tidy(['Fantasy', 'Science Fiction', 'Space Opera'])[0] == 'Science Fiction' and GO.tidy(['Fantasy', 'Science Fiction', 'Epic Fantasy'])[0] == 'Fantasy'
    assert GO.tidy(['Adventure', 'Fantasy', 'Science Fiction'], ['Star Wars: Thrawn'])[0] == 'Science Fiction'
    assert 'Historical Fiction' not in GO.tidy(['Mystery', 'Traditional Detectives', 'Historical Fiction']) and 'Historical Fiction' in GO.tidy(['Mystery', 'Traditional Detectives', 'Historical Fiction', 'Historical Mystery'])
    v = [['Horror', 9], ['Fantasy', 2]]; assert GO.kind(['Fantasy', 'Horror'], v)[0] == 'Horror' and GO.kind(['Fantasy', 'Horror'], [['Horror', 3]])[0] == 'Fantasy' and GO.kind(['Fantasy', 'Epic Fantasy'], v)[0] == 'Fantasy' and GO.kind(['Mystery', 'Thriller'], [['Thriller', 90]])[0] == 'Mystery'
    for g in (['Fantasy', 'Science Fiction', 'Space Opera'], ['Fantasy', 'Horror']): assert GO.tidy(GO.tidy(g, (), v), (), v) == GO.tidy(g, (), v)


def test_a_series_is_one_kind():
    r = lambda n, g=(), p='', s='s': (f'{s}{n}', s, n, set(g), p)
    assert GO.series_marks([r(1, ['litrpg']), r(2, ['litrpg']), r(3, ['litrpg']), r(4)])['litrpg'] == {'s4'} and not GO.series_marks([r(1, ['litrpg']), r(2, ['litrpg']), r(3)])['litrpg']
    assert GO.series_marks([r(1, p='J-Novel Club'), r(2, p='J-Novel Club')])['lightnovel'] == {'s1', 's2'} and not GO.series_marks([r(1, p='Yen On')])['lightnovel']


# F2641
def test_one_apostrophe():
    f = S.apostrophe2641; assert f('’Salem’s Lot') == "'Salem's Lot" and f('Travelers’ Guide') == "Travelers' Guide" and f('‘Hello’ She Lied') == '‘Hello’ She Lied' and f('Hawaiʼi') == 'Hawaiʼi' and f(None) is None
    assert E.fold('Howl’s') == E.fold("Howl's") and A.normalize_title_text('Howl’s') == A.normalize_title_text("Howl's")


def test_every_write_brings_the_straight_one(monkeypatch):
    sent = []; old = {'title': "Howl's Moving Castle", 'series': [{'name': "Howl's Castle", 'sequence': '1'}], 'authors': [{'name': 'D W'}], 'description': ''}
    class R: status_code = 200; ok = True; text = ''; json = staticmethod(lambda: {})
    class Sess: patch = staticmethod(lambda u, json=None, **k: sent.append(json) or R); get = staticmethod(lambda *a, **k: R)
    monkeypatch.setattr(A, 'abs_session', Sess); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(A, 'brake922', lambda *a: False)
    assert A.abs_update('i', f'{EX}_i', old['title'], {'title': 'Howl’s Moving Castle', 'series': [{'name': 'Howl’s Castle', 'sequence': '1'}]}, old, 'audible_meta') and not sent
    assert A.abs_update('i', f'{EX}_i', old['title'], {'subtitle': 'The Wizard’s Door'}, old, 'audible_meta') and sent[-1]['metadata']['subtitle'] == "The Wizard's Door"


def test_apostrophes_of_the_stock(monkeypatch):
    b, c = book('a', 'Jo’s Boys', 'L M'), book('b', 'Jo’s Men', 'L M', tags=['lock_all']); out = shelf(monkeypatch, b, c)
    assert E.apostrophes2641([(LX, b), (LX, c)], {}) == 1 and out == [('a', {'title': "Jo's Boys"}, 'apostrophe2641')] and not E.apostrophes2641([(LX, b)], {})


# F2643
def works(own='', sub=True, **k):
    r = lambda i, t, q, s, n, a='A': {'k': f'{a}_{i}', 'w': (t,), 't': t, 'sub': s if sub and a == 'A' else '', 'ser': [('Sword of Truth', q)], 'hc': {('Sword of Truth', q)}, 'l': [], 'au': ['goodkind'], 'd': '', 'named': None, 'own': bool(own), 'lock': False, 'ht': '',
                                     'a': {'said': f'{t} / {s}, Sword of Truth, Book {q}', 'ser': [('Sword of Truth', q), *([('Chainfire Trilogy', n)] if n else [])], 'co': []} if a == 'A' else None}
    return [r(i, t, q, f'Chainfire Trilogy, Part {n}', n, a) for i, t, q, n in (('1', 'Chainfire', '9', '1'), ('2', 'Phantom', '10', '2'), ('3', 'Confessor', '11', '3')) for a in 'AE']


def plan(rows): return P.plan2410(rows, E.same_series859, E.fold, lambda n: False)[0]


def test_sub_series_of_the_subtitle():
    o = plan(works()); assert len(o) == 6 and o['A_1']['ser'] == o['E_1']['ser'] == [('Sword of Truth', '9'), ('Chainfire Trilogy', '1')] and o['A_1']['sub'] == ['Chainfire Trilogy']
    assert plan(works(own='x'))['A_2']['ser'][0] == ('Sword of Truth', '10') and not plan(works()[:2])  # one volume alone is no series here
    assert P.label_of('Chainfire Trilogy, Part 1', ('Chainfire Trilogy', '1')) and not P.label_of('The Men of the Kingdom Part II', ('Overlord', '6')) and not P.label_of('Dum Spiro, Spero: Part 1', ('Tanya', '1'))
    assert P.label_of('Light of Terra, Book 4', ('Light of Terra', '1'), '4') and not P.label_of('Light of Terra, Book 4', ('Light of Terra', '1')) and not P.label_of('Light of Terra, Book 4', ('Shadow of Terra', '1'), '4')


def test_a_novel_of_the_series_is_no_sub_series():
    rows = works()
    for r in rows:
        r['sub'] = ''
        if r['a']: r['a'] = {**r['a'], 'said': f"{r['t']} / A Sword Novel, Book {r['ser'][0][1]}", 'ser': r['a']['ser'][:1]}
    assert not plan(rows)


# F2644
def test_subtitle_behind_our_title():
    f = lambda t, h, **k: E.tail_sub2644(t, h, 'English', **k)
    assert f("At Canaan's Edge", "At Canaan's Edge: America in the King Years 1965-68") == 'America in the King Years 1965-68' and f('Merlin', 'Merlin, Revised and Updated for the Twenty-First Century: A Guide to Blue Moons') == 'A Guide to Blue Moons'
    assert not f('Edge', "At Canaan's Edge: America in the King Years") and not f('D-Day', 'D-Day: The Illustrated Edition') and not f('D-Day', 'D-Day') and not E.tail_sub2644('D-Day', 'D-Day: Die Schlacht um die Normandie', 'German')


def test_the_edition_read_out_is_not_the_files():
    ab = {'title': 'QualityLand', 'subtitle': 'Dunkle Edition', 'authors': [], 'series': [], 'genres': []}; eb = {'title': 'QualityLand', 'subtitle': '', 'authors': [], 'series': [], 'genres': []}
    assert 'subtitle' not in E.ebook_updates(eb, ab, 'x', {})[0]


# F2645
def test_line_of_a_stray_record():
    blk = lambda g, h: {'Goodreads': f'Goodreads ({g}):<br>x', 'Hardcover': f'Hardcover ({h}):<br>x'}
    assert SR.thin2645(blk(34375, 1), 'English') and SR.thin2645(blk(251659, 6)) and not SR.thin2645(blk(34375, 40)) and not SR.thin2645(blk(1500, 1)) and not SR.thin2645(blk(24842, 1), 'German') and not SR.thin2645({}, '')
    d = A.build_description(f'<p>{STORY}</p>', {}, {'Goodreads': 'Goodreads (34375):<br><a href="https://www.goodreads.com/book/show/1" target="_blank">🏆</a> ⭐⭐⭐⭐ 4.0 / 5 - Rating', 'Hardcover': 'Hardcover (1):<br><a href="https://hardcover.app/books/x" target="_blank">🏆</a> ⭐⭐⭐⭐ 4.0 / 5 - Rating'}, tidy=False)
    n = E.without_thin2645(d, 'English'); assert 'hardcover.app' in d and 'hardcover.app' not in n and 'goodreads.com' in n and STORY[:40] in n and E.without_thin2645(n, 'English') == n


def test_series_with_both_apostrophes_become_one(monkeypatch):
    """The series object is renamed (or its books go to the one that has the straight name): no second series."""
    done = []; have = [{'id': 'x', 'name': 'Old Man’s War'}]
    class R:
        status_code = 200; ok = True
        def __init__(s, d=None): s.d = d or {}
        def json(s): return s.d
    class Ses:
        def get(s, u, **k): return R({'filterdata': {'series': copy.deepcopy(have)}})
        def patch(s, u, json=None, **k): done.append((u.rsplit('/', 1)[-1], json)); return R(json)
    monkeypatch.setattr(A, 'abs_session', Ses()); monkeypatch.setattr(A, 'SERIES_ALIASES', {}); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(A, 'brake922', lambda *a: False)
    b = [book(f'o{n}', f'War {n}', 'John Scalzi', series=f'Old Man’s War #{n}') for n in (1, 2)]; shelf(monkeypatch, *b); st = {}
    E.series_spelling788([(LX, x) for x in b], st); assert st.get('series_spelling') == 1 and [x[1].get('name') for x in done] == ["Old Man's War"] and done[0][0] == 'x'


def test_number_of_the_publishers_own_e_book():
    ed = lambda i, p, f=4, t='Empire of the Vampire', l='English', u=1: {'isbn_13': i, 'publisher': {'name': p}, 'reading_format_id': f, 'title': t, 'language': {'language': l}, 'users_count': u}
    m = {'title': 'Empire of the Vampire', 'publisher': 'HarperCollins', 'language': 'English'}; a, b = ed('9781250245298', "St. Martin's Press"), ed('9780008350468', 'HarperCollins UK'); f = lambda eds, m=m, **k: RI.pair_edition(E, MF, m, eds, '9781250245298', **k)
    assert f([a, b]) == '9780008350468' and f([a, ed('9780008350451', 'HarperCollins UK', u=9), b]) == '9780008350451'
    assert not f([a]) and not f([a, {**b, 'reading_format_id': 1}]) and not f([a, {**b, 'title': 'Arrival'}]) and not f([a, {**b, 'language': {'language': 'German'}}]) and not f([a, b], {**m, 'publisher': 'Tor Books'}) and not f([a, b], taken=lambda i: True) and not f([a, b], {**m, 'publisher': 'Some House'})


def test_the_musicians_of_the_recording():
    import text_ends as TE
    t = 'A story of ' + 'work and love and the trees of the north ' * 8 + 'you were meant to be.'
    assert TE.tail(t + '<br /><br /><b>Music for the Audio Edition:</b><br />Composed by A B<br /> C D, Cellist<br /> E F, Audio Engineer')[0] == t and TE.tail(t + '<br />Music for the audio edition was never meant to be played. It was.')[1] == []


# review of the package: F2646 - F2649
def files(monkeypatch, *rows):
    """rows: (book, [(number, how the page calls it)], [houses])"""
    monkeypatch.setattr(RI, '_PAGES', {'own': {}, 'read': {}, 'kinds': {}, 'np': {}})
    RI.pages(A, E, [(EX, b) for b, _, _ in rows], {f"{EX}_{b['id']}": {'v': 'right', 'nv': 1, 'ni': n, 'np': [('p', h) for h in p]} for b, n, p in rows})


def test_the_files_own_page_is_the_first_witness(monkeypatch):
    i = '9780593500002'; b = book('a', 'Inquisitor', 'Mitchell Hogan', isbn=i); m = b['media']['metadata']; RI.owners(A)[i] = ['Deathblade', ['Clint Werner'], int(time.time())]
    assert RI.why(A, E, i, '', {}, m).startswith('strong'); files(monkeypatch, (b, [(i, 'e')], [])); assert not RI.why(A, E, i, '', {}, m)
    files(monkeypatch, (b, [(i, 'r')], [])); assert RI.why(A, E, i, '', {}, m)  # only the record a loader wrote
    files(monkeypatch, (book('c', 'Other', 'X Y'), [(i, 'e')], [])); assert RI.why(A, E, i, '', {}, m)


def test_the_number_the_file_prints(monkeypatch):
    old, new = '9780593500002', '9780593500019'; b = book('a', 'Michigan', 'T H', isbn=old, publisher=''); files(monkeypatch, (b, [(new, 'e')], [])); out = shelf(monkeypatch, b); now = int(time.time())
    RI.owners(A).update({old: ['', [], now], new: ['', [], now]}); st = {}
    go = lambda dry=True: RI.own_numbers(A, E, [(EX, b)], dry, st)
    go(); assert out == [] or out[-1][1] == {'isbn': new}
    b['media']['metadata']['isbn'] = old; out.clear(); monkeypatch.setattr(RI, 'ask_owners', lambda *a: True); monkeypatch.setattr(RI, 'owner_known', lambda *a: True)
    go(False); assert out == [('a', {'isbn': new}, 'page_isbn2646')]; go(False); assert len(out) == 1
    def again(card=None, **k): b['media']['metadata'].update(isbn=old, **k); out.clear(); RI.owners(A)[old] = [card or '', [], now]; go(False); return out
    assert not again('Michigan') and again('Ohio') and not (monkeypatch.setattr(A, 'yours981', lambda *a: True) or again())  # known as this book's, as another's; your own value


def test_a_number_the_page_names_is_not_exchanged(monkeypatch):
    old, new = '9781250245298', '9780008350468'; b = book('a', 'Empire', 'J K', isbn=old, publisher='HarperCollins'); m = b['media']['metadata']; f = lambda: RI.by_page(A, E, MF, m, old, new, '7')
    assert f() == ''; files(monkeypatch, (b, [(old, 'r'), (new, 'p')], [])); assert f() == ''; files(monkeypatch, (b, [(old, 'p')], [])); assert f() == ''
    files(monkeypatch, (b, [(new, 'e')], [])); assert f() == new; files(monkeypatch, (b, [], [])); assert f() == new
    files(monkeypatch, (b, [('9781101002353', 'e')], ['Penguin'])); assert f() == ''  # the file is of another house: the publisher is wrong


def test_one_kind_for_a_whole_series():
    dt = [('Fantasy', 'Dark Fantasy', 'Thriller', 'Horror'), ('Thriller', 'Fantasy', 'Science Fiction', 'Supernatural'), ('Fantasy', 'Epic Fantasy'), ('Horror', 'Fantasy', 'Epic Fantasy')]; v = [None, [['Science Fiction', 4], ['Dark Fantasy', 3]], None, [['Horror', 9]]]
    rows = [('dt', str(n), list(g), [], v[n]) for n, g in enumerate(dt)]; h = GO.heads(rows); assert h == {'dt': ('fantasy', True)}
    new = [GO.tidy(g, n, w, 6, h['dt']) for _, _, g, n, w in rows]; assert all(x[0] == 'Fantasy' and sorted(x) == sorted(r[2]) for x, r in zip(new, rows))
    assert GO.heads([(s, q, x, n, w) for (s, q, _, n, w), x in zip(rows, new)]) == h and [GO.tidy(x, (), w, 6, h['dt']) for x, w in zip(new, v)] == new
    r = ['Romance', 'Fantasy']; w = [['Fantasy', 9]]; assert GO.tidy(r, (), w)[0] == 'Fantasy' and GO.tidy(r, (), w, 6, ('', False)) == r and GO.tidy(r, (), w, 6, ('romance', False)) == r  # no majority, or against it: as it was
    assert GO.heads([('s', '1', ['Fantasy'], (), None)]) == {} and GO.tidy(['Horror'], (), None, 6, ('fantasy', True)) == ['Horror']  # one volume is no series, a genre is never added


def test_a_thriller_with_ghosts_is_fantasy():
    assert GO.order(['Thriller', 'Romance', 'Fantasy', 'Supernatural']) == ['Fantasy', 'Thriller', 'Romance', 'Supernatural'] and GO.order(['Thriller', 'Fantasy', 'Espionage'])[0] == 'Thriller'
    v = [['Horror', 7], ['Science Fiction', 5], ['Dark Fantasy', 3]]; assert GO.sums({'Fantasy': 0, 'Science Fiction': 5}, v) == {'Fantasy': 3, 'Science Fiction': 5} and GO.sums({'Fantasy': 1, 'Science Fiction': 5}, v)['Fantasy'] == 1 and GO.sums(None, v) is None
    lad = [['Mystery, Thriller & Suspense', 'Thriller & Suspense', 'Supernatural'], ['Science Fiction & Fantasy', 'Fantasy'], ['Science Fiction & Fantasy', 'Science Fiction', 'Dystopian']]; f = lambda hc: S.genres_from_audible(lad, ['Thriller'], hc)[2]
    assert f({'Fantasy': 0, 'Science Fiction': 5}) == {'fantasy'} and not f(GO.sums({'Fantasy': 0, 'Science Fiction': 5}, v))


def test_both_editions_get_the_series_kind(monkeypatch):
    monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', [EX]); monkeypatch.setattr(A, 'library_fiction756', lambda l: True); monkeypatch.setattr(A, 'votes1167', lambda: {f'{LX}_a3': [['Horror', 9]]}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {'The Dark Tower'})
    its = {l: [book(f'{p}{n}', f'T{n}', 'S K', series=f'The Dark Tower #{n}', genres=['Fantasy', 'Horror']) for n in (1, 2, 3)] for l, p in ((LX, 'a'), (EX, 'e'))}; monkeypatch.setattr(E, 'items', lambda l: its.get(l, []))
    assert A.genre_heads2647() == {E.series_key732('The Dark Tower'): ('fantasy', True)}
    monkeypatch.setattr(E, 'items', lambda l: 1 / 0); h = A.genre_heads2647(); assert h.get('x') == ('', False) and h.get('') is None  # not read: nothing changes


def test_the_second_look_at_a_new_book_knows_votes_and_series(monkeypatch):
    seen = []; monkeypatch.setattr(A, 'GENRES_LATE', {f'{LX}_a'}); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', []); monkeypatch.setattr(A, 'GENRE_CLEANUP', True); monkeypatch.setattr(E, 'items', lambda l: []); monkeypatch.setattr(S, 'genres_again1332', lambda ctx, *a: seen.append(ctx) or 0)
    f = next(v for k, v in vars(A).items() if callable(v) and 'genres_again1332' in getattr(getattr(v, '__code__', None), 'co_names', ())); f(); assert seen and seen[0]['genre_votes1167'] == A.votes1167() and callable(seen[0]['genre_heads2647'])


def test_the_label_goes_also_when_the_series_stands_already(monkeypatch):
    sent = []; monkeypatch.setattr(A, 'brake922', lambda *a: sent.append(a[2]) or True); L = {'title': 'T', 'subtitle': 'Light of Terra, Book 4'}; s = lambda *x: [{'name': n, 'sequence': q} for n, q in x]
    f = lambda ser: A.abs_update('i', 'l_i', 'T', {'subtitle': ''}, {**L, 'series': ser}, 'series_proofs1610') and None
    f(s(('The Duchy of Terra', '4'))); assert not sent; f(s(('The Duchy of Terra', '4'), ('Light of Terra', '1'))); assert sent and list(sent[0]) == ['subtitle']


def test_an_emptied_text_is_asked_for_at_once(monkeypatch):
    b = book('a', 'Volume 3', 'P B'); st = {'a': {'sv': E.SERIES_VERSION732, 'iv': E.ISBN_VERSION755, 'at': 1000, 'atv': E.TEXT_WAYS829}}; due = lambda: E.text_due829(EX, b, st, set(), 2000)
    assert not due(); TO.STATE[f'{EX}_a'] = {'t': 'Volume 3', 'no': ['x'], 'ask': True}; assert due(); TO.asked(A, f'{EX}_a'); assert not due() and TO.STATE[f'{EX}_a']['no'] == ['x']
