"""F3363, F3364, F3366 - F3368: 'X Volume 1', spellings of one house, the number of another writer's or a comic's edition, and the one check in front of every step that writes an ISBN. No network."""
import os, re, sys, time
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import abs_series as S
import ebook_meta as E
import graphic_audio as GA
import recording_isbns as RI

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
W, L, D, G, F, B2 = '9780871358523', '9780752224411', '9781401287849', '9781882670963', '9781399636759', '9780141439846'
CARDS = {W: ['Weave World Book Barker', ['Eric Saltzgaber'], 0, 'Marvel Books'], L: ['The Lost World', ['Gail Herman'], 0, 'Boxtree Ltd'], D: ["Neil Gaiman's Stardust", ['Neil Gaiman'], 0, 'DC Comics'],
         G: ['Portrait of the Blue Lady', ['Lyn Cowan'], 0, 'Spring Journal'], F: ['My Odyssey', ['Althea De Parham'], 0, 'LOUISIANA STATE UP'], B2: ['Dracula', ['Elizabeth Miller'], 0, 'Penguin Classics']}
B = lambda t, a, p='Some Press', **k: {'title': t, 'authors': [{'name': x} for x in a], 'publisher': p, **k}


@pytest.fixture(autouse=True)
def cards(monkeypatch, tmp_path):
    monkeypatch.setattr(E, 'A', A)
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(RI, '_OWN', {'path': str(tmp_path / RI.OWNERS), 'd': {k: [v[0], v[1], int(time.time()), v[3]] for k, v in CARDS.items()}})
    monkeypatch.setattr(RI, '_PAGES', {'own': {}, 'read': {}, 'seen': set(), 'kinds': {}, 'np': {}, 'npk': {}}); monkeypatch.setattr(RI, 'BOOKS3366', {}); monkeypatch.setattr(RI, 'REFUSED3368', {}); monkeypatch.setattr(RI, 'numbers', lambda *a: {})
    monkeypatch.setattr(RI, 'block3366', lambda A_, E_, i: 'Hachette' if i == F else ''); monkeypatch.setattr(A, 'journal_last', lambda *a, **k: None)
    monkeypatch.setattr(RI, '_BLOCKS3366', {'n': None, 'b': {i: {'a': 'Hachette', 'b': 'Hachette', 'c': 'Hachette'} for i in (F[:7], F[:8], L[:7])}})


def test_the_word_in_front_of_the_number():
    f = lambda t: (GA.label(t)['series'], str(GA.label(t)['no']))
    assert f('X Volume 1: Big Bad') == ('X', '1') and f('Ghost Volume 1: In the Smoke and Din') == ('Ghost', '1') and f('Red Rising 2: Golden Son') == ('Red Rising', '2') and f('The Jungle Book 2: X') == ('The Jungle Book', '2') and f('Body Part 2: X') == ('Body Part', '2')


@pytest.mark.parametrize('a, b', [('Severn House Publishers Ltd', 'Severn House'), ('Hijinks Ink Publishing', 'HiJinks Ink'), ('JABberwocky Literary Agency, Inc.', 'Jabberwocky Literary Agency'), ('Kensington Publishing Corp.', 'Kensington'), ('Vintage Books', 'Vintage'),
                                  ('Piper ebooks', 'Piper'), ('Knaur eBook', 'Knaur'), ('Ullstein Verlag', 'Ullstein'), ('Arrow Books Ltd', 'Arrow'), ('Marvel Worldwide', 'Marvel'), ('Night Shade', 'Night Shade Books'), ('Hachette Childrens', "Hachette Children's Books")])
def test_one_house(a, b): assert S.house980(a) == b == S.house980(b)


@pytest.mark.parametrize('p', ['Marvel Books', 'Droemer Knaur', 'Ullstein Buchverlage', 'Egmont UK Ltd', 'Little, Brown and Company', 'Headline Publishing Group', 'Orion Publishing Group', 'Crown Publishing Group', 'Vintage Publishing'])
def test_a_group_is_no_spelling(p): assert S.house980(p) not in {'Marvel', 'Knaur', 'Ullstein', 'Egmont', 'Little, Brown', 'Headline', 'Orion', 'Crown', 'Vintage'}


def test_another_writer_under_the_same_title():
    f = lambda i, m, d=False, r=(): RI.other_writer3366(A, E, i, m, d, r)
    assert f(W, B('Weaveworld', ['Clive Barker'], 'Crossroad Press')) and f(W, B('Weaveworld', ['Clive Barker'], 'Marvel Books'), True) and not f(W, B('Weaveworld', ['Clive Barker'], 'Marvel Books'))
    assert f(L, B('The Lost World', ['Michael Crichton'], 'Random House Audio')) and f(G, B('The Antventure Begins', ['RinoZ'], 'Aethon Audio'))
    assert not f(F, B('How to Defeat a Demon King in Ten Easy Steps', ['Andrew Rowe'], 'Audible Originals'))  # the card is of another house than the number


def test_what_is_no_other_writer(monkeypatch):
    m = B('The Lost World', ['Michael Crichton']); f = lambda m, **k: RI.other_writer3366(A, E, L, m, **k)
    assert not f({**m, 'authors': [{'name': 'Gail Hermann'}]}) and not f({**m, 'authors': [{'name': 'Crichton'}, {'name': 'Gail Herman'}]}) and not f(m, readers=['Gail Herman']) and not f({**m, 'narrators': ['Gail Herman']})
    assert not f({**m, 'description': 'Translated by Gail Herman.'}) and not f({**m, 'publisher': 'Gail Herman'}) and not f({**m, 'authors': []}) and not f({**m, 'authors': [{'name': '新海誠'}]}) and not f({**m, 'title': ''})
    RI._OWN['d'][L][1] = []; assert not f(m)
    RI._OWN['d'][L][1] = ['Gail Herman']; RI._PAGES['read'][RI.book2532(E, m)] = {L}; assert not f(m)


def test_two_names_of_one_person():
    f = lambda: RI.other_writer3366(A, E, L, B('The Lost World', ['Michael Crichton']))
    RI.note3366(A, 'a_1', {'title': 'The Lost World', 'authorName': 'Michael Crichton', 'isbn': L}); RI.note3366(A, 'b_1', {'title': 'The Lost World', 'authorName': 'Michael Crichton', 'isbn': L}); assert f()  # e-book and audiobook are one title
    RI._OWN['d'][W][1] = ['Gail Herman']; RI.note3366(A, 'a_2', {'title': 'Sphere', 'authorName': 'Michael Crichton', 'isbn': W}); assert not f()
    RI.BOOKS3366.clear(); RI._OWN['d'][B2][1] = ['Gail Herman', 'Michael Crichton']; assert not f()


def test_the_comic_of_the_same_writer():
    f = lambda m, d=False, i=D: RI.comic3367(A, E, i, m, d); m = B('Stardust', ['Neil Gaiman'], 'William Morrow')
    assert f(m) and not f({**m, 'publisher': 'DC Comics'}) and f({**m, 'publisher': 'DC Comics'}, True) and not f({**m, 'genres': ['Comics & Graphic Novels']})
    RI._OWN['d'][D][0] = 'Stardust Prose Novel'; assert not f(m)
    RI._OWN['d']['9781849702034'] = ['Salvations Reach', ['Dan Abnett'], 0, 'DC Comics 2012']; assert not f(B("Salvation's Reach", ['Dan Abnett'], 'Games Workshop'), i='9781849702034')  # the card says DC, the number is Black Library's
    RI._OWN['d']['9781506715117'] = ['Will Destroy the Galaxy for Cash', ['Yahtzee Croshaw'], 0, 'Dark Horse Comics']; assert not f(B('Will Destroy the Galaxy for Cash', ['Yahtzee Croshaw'], 'Audible Originals'), i='9781506715117')


# ---- F3368
KEY = 'lib_1'
g = lambda i, src='isbn_fill_print', old=None, title='Weaveworld', key=KEY: RI.guard3368(A, key, title, {'isbn': i, 'publishedYear': '1987'}, old if old is not None else B(title, ['Clive Barker'], 'Crossroad Press'), src)


def test_the_check_in_front_of_a_write():
    assert g(W) == {'publishedYear': '1987'} and g(B2, old=B('Dracula', ['Elizabeth Miller']))['isbn'] == B2
    assert g(W, src='manual')['isbn'] == W and g(W, src='applied:book-1')['isbn'] == W and g(W, src='undo')['isbn'] == W and g(W, old=B('Weaveworld', ['Clive Barker'], isbn=W))['isbn'] == W
    assert 'isbn' not in g('9780871358524') and 'isbn' not in g('123') and g('123', src='manual')['isbn'] == '123' and g('')['isbn'] == ''


def test_dramas_and_manga_have_their_own_source(monkeypatch):
    monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ['ga']); monkeypatch.setattr(A, 'MANGA_LIBRARY_IDS', ['mg']); assert g(W, key='ga_1')['isbn'] == W and g(W, key='mg_1')['isbn'] == W


def test_without_an_answer_the_number_waits(monkeypatch):
    n = '9780061020711'; asked = []; monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(RI, 'ask_owners', lambda A_, E_, x, most=8: asked.append(list(x)) or False); assert g(n) == {'publishedYear': '1987'} and asked == [[n]] and A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368))[KEY][:2] == [n, 'isbn_fill_print']
    wrote = []; em = B('Weaveworld', ['Clive Barker']); monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': dict(em), 'tags': []}}); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: wrote.append(a[3]) or True); monkeypatch.setattr(A, 'undone_before', lambda *a: False)
    import main_fields as MF; monkeypatch.setattr(MF, 'held_', lambda *a: False); rows = [('lib', {'id': '1', 'media': {'metadata': em}})]
    RI.waiting3368(A, E, rows, False, {}); assert not wrote and A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368))   # still no answer: it goes on waiting
    monkeypatch.setattr(RI, 'ask_owners', lambda A_, E_, x, most=8: RI._OWN['d'].update({i: ['', [], int(time.time()), ''] for i in x}) or True)
    RI.waiting3368(A, E, rows, False, {}); assert wrote == [{'isbn': n}] and not A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368)); assert g(n)['isbn'] == n   # 'not known' is an answer: written as today


def test_the_check_stands_in_the_only_way_to_write(monkeypatch):
    seen = []; monkeypatch.setattr(RI, 'guard3368', lambda A_, k, t, u, o, s: seen.append(s) or {}); monkeypatch.setattr(A, 'DRY_RUN', True)
    assert A.abs_update('1', KEY, 'Weaveworld', {'isbn': W}, B('Weaveworld', ['Clive Barker']), 'isbn_fill_print') is False and seen == ['isbn_fill_print']


# every place that hands a number to abs_update; a new one belongs here once it is clear that it goes through abs_update and not around it
def test_nobody_writes_a_number_around_it():
    direct = []
    for f in sorted(os.listdir(ROOT)):
        if f.endswith('.py'):
            t = open(os.path.join(ROOT, f), encoding='utf-8').read()
            direct += [f"{f}: {m[0][:120]}" for m in re.finditer(r"\.patch\([^\n]{0,300}", t) if 'isbn' in m[0]]
    assert direct == []
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read(); names = set(re.findall(r"abs_update\([^\n]*'isbn'[^\n]*?meta(?:\.get\('isbn'\)\})?, '(\w+)'", src))
    assert {'isbn_fix_audible', 'isbn_was_asin', 'goodreads_isbn', 'isbn_fill_audible'} <= names


# ---- F3369, F3370
def test_writers_and_artists_of_one_sentence():
    f = GA.join3370; t = 'Join writer Frank Tieri (Wolverine) and artists Michael Walsh (Secret Avengers) and Pat & Tim Kennedy (Death of Archie) for this.'
    assert f(t) == ['Frank Tieri'] and f('From writers Ann Lee and Bo Dee, with artist Cy Fox.') == ['Ann Lee', 'Bo Dee'] and f(t + ' Of writer Ann Lee and artist Bo Dee.') == []
    assert f('Eisner winning writer Mark Waid teams up with the best and brightest artists in comics') == [] and f('') == []


def test_the_writer_goes_in_and_the_artist_out(monkeypatch):
    monkeypatch.setattr(GA, 'artist', lambda *a: (_ for _ in ()).throw(AssertionError('no question is needed')))
    b = {'authors': ['Michael Walsh'], 'tags': {}, 'path': 'Michael Walsh/Jughead the Hunger/01 - Volume 1'}; hit = {'pages': [{'text': 'Join writer Frank Tieri (Wolverine) and artists Michael Walsh (Secret Avengers).'}], 'aud': []}
    assert GA.comic_writers(A, {'people': {}}, b, hit, ['Frank Tieri', 'Michael Walsh']) == ['Frank Tieri'] == GA.comic_writers(A, {'people': {}}, {**b, 'authors': ['Frank Tieri']}, hit, ['Michael Walsh', 'Frank Tieri'])


def test_the_houses_full_name_on_the_page(monkeypatch):
    import main_fields as MF
    row = lambda i, p: ('lib', {'id': i, 'media': {'metadata': {'title': i, 'publisher': p}}}); rows = lambda p, c=3: [row('x', p), *(row(f'o{n}', h) for h in ('Ballantine Books', 'John Murray', 'Macmillan') for n in range(c))]
    def run(p, np, v='right', c=3):
        wrote = []; monkeypatch.setattr(A, 'rw_json', lambda *a, **k: {'books': {'lib_x': {'v': v, 'np': np}}}); monkeypatch.setattr(MF, 'held_', lambda *a: False); monkeypatch.setattr(A, 'yours981', lambda *a: False); monkeypatch.setattr(A, 'undone_before', lambda *a: False)
        monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {'title': 'x', 'publisher': p}, 'tags': []}}); monkeypatch.setattr(A, 'abs_update', lambda *a, **k: wrote.append(a[3]['publisher']) or True); MF.full_name3369(A, E, rows(p, c), False, {}); return wrote
    assert run('Ballantine Pub. Group', [['p', 'Ballantine Books']]) == ['Ballantine Books'] and run('John Murray Press', [['f', 'John Murray'], ['a', 'John Murray']]) == ['John Murray']
    assert run('Ballantine Pub. Group', [['a', 'Ballantine Books']]) == [] and run('Ballantine Pub. Group', [['p', 'Del Rey']]) == [] and run('Ballantine Pub. Group', [['p', 'Ballantine Books'], ['p', 'Del Rey']]) == [] and run('Ballantine Pub. Group', [['p', 'Ballantine Books']], 'unclear') == []
    two = [['f', 'John Murray'], ['a', 'John Murray'], ['a', 'Carmelite House']]; assert run('John Murray Press', two, c=1) == ['John Murray'] and run('John Murray Press', two[:1], c=1) == [] and run('John Murray Press', two, c=0) == []  # two places of the page and one other book


def test_a_run_over_audiobooks_alone_checks_too(monkeypatch): monkeypatch.setattr(E, 'A', None); assert g(W) == {'publishedYear': '1987'} and E.A is A

def test_the_article_only_the_shop_gives_the_row():
    f = lambda title, page='Ghost', row='Ghost', s='The Ghost': GA.bare_row3363(s, {'title': title}, {'series': row}, [{'series': page}] if page else [])
    assert f('Ghost, Volume 1: In the Smoke and Din (Dramatized Adaptation)') and f('Ghost 2: Another') and not f('The Ghost, Volume 1: In the Smoke') and not f('In the Smoke and Din') and not f('Ghost Story 1: X')
    assert not f('Ghost, Volume 1: X', page='The Ghost') and not f('Ghost, Volume 1: X', row='The Ghost') and not f('Ghost, Volume 1: X', page='') and not f('Ghost, Volume 1: X', s='Ghost')


def test_one_first_name_and_one_title_is_a_pen_name():
    """'The Lost Bookshop' by Evie Woods; Open Library's card names Evie Gaughan: the same woman. The first name alone, under another title, is no proof."""
    assert RI.other_writer3366(A, E, L, B('The Lost World', ['G. Woods'])) and RI._OWN['d'][L][1].__setitem__(0, 'G. Herman') is None and RI.other_writer3366(A, E, L, B('The Lost World', ['G. Woods'])); RI._OWN['d'][L][1][0] = 'Gail Herman'  # one letter is no name
    m = B('The Lost World', ['Gail Woods'], 'One More Chapter'); assert not RI.other_writer3366(A, E, L, m) and RI.other_writer3366(A, E, L, {**m, 'title': 'The Lost Farm'}) and RI.other_writer3366(A, E, L, {**m, 'authors': [{'name': 'Hugh Woods'}]})


def test_a_number_block_speaks_only_with_the_whole_publisher_part():
    """978-0-752 is shared by Orion (0-7528) and Boxtree (0-7522), 978-1-3996 is Hachette's alone."""
    assert [RI.publisher_part3366(x) for x in (L, F, '9781602399846', W, '9780141439846', '9780008609214', '9781882670963')] == [8, 8, 9, 9, 6, 6, 10]
    assert [RI.publisher_part3366(x) for x in ('9780639912345', '9780648123456', '9781733012345', '9781650012345', '9783404123456', '', None)] == [None] * 7  # divided anew later, or not English: no evidence
    assert not RI.contradicts3366(A, E, L) and RI.contradicts3366(A, E, F) and not RI.contradicts3366(A, E, '') and RI.other_writer3366(A, E, L, B('The Lost World', ['Michael Crichton']))


def test_the_artist_of_another_volume_goes_too():
    """Volume 2 of 'Jughead: The Hunger' names other artists; Michael Walsh came with the importer's folder, only the text of volume 1 says that he drew."""
    one = 'Join writer Frank Tieri (Wolverine) and artists Michael Walsh (Secret Avengers) and Pat & Tim Kennedy (Death of Archie) for this series with Nora Moss.'; two = 'Join writer Frank Tieri (Wolverine) and artists Pat & Tim Kennedy (Death of Archie) and Joe Eisma (Archie) for this series.'
    b = lambda *a: {'authors': list(a), 'tags': {}, 'path': 'Frank Tieri/Jughead the Hunger/02 - Volume 2'}; hit = {'pages': [{'text': two}], 'aud': []}; st = lambda t: {'people': {}, 'books': {'k': {'hit': {'kind': 'ga', 'pages': [{'text': t}], 'aud': []}}}}
    f = lambda t, *a: GA.comic_writers(A, st(t), b(*a), hit, ['Frank Tieri', 'Pat Kennedy', 'Tim Kennedy', 'Joe Eisma']); assert f(one, 'Frank Tieri', 'Michael Walsh') == ['Frank Tieri']
    assert f(one, 'Frank Tieri', 'Nora Moss') == ['Frank Tieri', 'Nora Moss'] and f(one.replace('Frank Tieri', 'Ann Lee'), 'Frank Tieri', 'Michael Walsh') == ['Frank Tieri', 'Michael Walsh'] and f('', 'Frank Tieri', 'Michael Walsh') == ['Frank Tieri', 'Michael Walsh']


# ---- F3368, the review: books are worked on side by side
def test_open_library_is_asked_by_one_at_a_time(monkeypatch):
    import threading
    now, most, asked = [0], [0], []; monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A.recorder, 'REPLAY_DIR', None); monkeypatch.setattr(A.recorder, 'RECORD_DIR', None)
    class R:
        def json(s): return {}
    def ask(url, params, *a):
        now[0] += 1; most[0] = max(most[0], now[0]); asked.append(params['bibkeys']); time.sleep(0.02); now[0] -= 1; return True, R()
    monkeypatch.setattr(E, '_ask853', ask); old = len(RI.owners(A)); bad = []
    def go(i):
        try: RI.guard3368(A, f'lib_{i}', 'A Book', {'isbn': '9780061020711' if i % 2 else '9780061020728'}, B('A Book', ['Ann Lee']), 'isbn_fill_print')
        except Exception as x: bad.append(x)
    ts = [threading.Thread(target=go, args=(i,)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
    assert not bad and most[0] == 1 and sorted(asked) == ['ISBN:9780061020711', 'ISBN:9780061020728']  # each number once: the second thread sees the first one's answer
    assert len(RI.owners(A)) == old + 2 and not re.search(r'in owners\(A\)\.(?:values|items)', open(os.path.join(ROOT, 'recording_isbns.py'), encoding='utf-8').read())  # nobody walks through the cards while another thread adds some


def test_a_weaker_number_never_takes_the_place_of_the_waiting_one(monkeypatch):
    P_, G_, A_ = '9780061020711', '9780061020728', '9780061020735'; monkeypatch.setattr(A, 'DRY_RUN', False); w = lambda: A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368))[KEY][:2]
    monkeypatch.setattr(RI, 'ask_owners', lambda *a, **k: False)
    assert 'isbn' not in g(A_, 'isbn_fill_audible') and w() == [A_, 'isbn_fill_audible'] and 'isbn' not in g(G_, 'goodreads_isbn') and w() == [G_, 'goodreads_isbn'] and 'isbn' not in g(P_) and w() == [P_, 'isbn_fill_print']  # the better one moves in
    assert 'isbn' not in g(G_, 'goodreads_isbn') and 'isbn' not in g(A_, 'isbn_fill_audible') and w() == [P_, 'isbn_fill_print']
    RI._OWN['d'][A_] = ['', [], int(time.time()), '']; assert 'isbn' not in g(A_, 'isbn_fill_audible') and w() == [P_, 'isbn_fill_print']  # Open Library is back in between: still not before the better one
    RI._OWN['d'][P_] = ['', [], int(time.time()), '']; assert g(P_)['isbn'] == P_
    p = os.path.join(A.SCRIPT_DIR, RI.WAIT3368); A.rw_json(p, {KEY: [P_, 'isbn_fill_print', int(time.time()) - 31 * 86400]}); assert g(A_, 'isbn_fill_audible')['isbn'] == A_  # nobody waits for ever


def test_after_a_refusal_the_next_source_is_asked():
    n = '9780061020711'; RI._OWN['d'][n] = ['', [], int(time.time()), '']; assert 'isbn' not in g(W) and RI.REFUSED3368 == {KEY: {W}} and g(n, 'goodreads_isbn')['isbn'] == n and g(n, 'isbn_fill_audible')['isbn'] == n
    s = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read(); i = s.index("elif fix and fix[0] in __import__('recording_isbns').REFUSED3368.get(key, ()): fix = None")
    assert s.rindex("'isbn_fix' if bad_isbn else 'isbn_fill_print'", 0, i) < i < s.index("'isbn_fix_audible'", i) < s.index('isbn_written = bool(fix)', i) < s.index("'goodreads_isbn'", i) < s.index("'isbn_fill_audible'", i)


# ---- F3376
def test_a_refused_number_no_longer_waits_and_an_invalid_one_is_refused(monkeypatch):
    P_, A_ = '9780061020711', '9780061020735'; monkeypatch.setattr(A, 'DRY_RUN', False); w = lambda: A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368)) or {}
    monkeypatch.setattr(RI, 'ask_owners', lambda *a, **k: False)
    A.rw_json(os.path.join(A.SCRIPT_DIR, RI.WAIT3368), {KEY: [W, 'isbn_fill_print', int(time.time())], 'other': [P_, 'x', int(time.time())]})
    assert 'isbn' not in g(W) and set(w()) == {'other'}                                                      # the print number is a foreign one: nothing waits for it
    RI._OWN['d'][A_] = ['', [], int(time.time()), '']; assert g(A_, 'isbn_fill_audible')['isbn'] == A_       # and the audio edition's number is free to come
    assert 'isbn' not in g('9780061020712') and '9780061020712' in RI.REFUSED3368[KEY]


def test_the_strangers_step_says_what_went_and_the_run_looks_for_the_own_number_at_once(monkeypatch):
    import main_fields as MF
    m = {**B('The Lost World', ['Michael Crichton']), 'authorName': 'Michael Crichton', 'isbn': L}; it = {'id': 'i1', 'media': {'metadata': dict(m)}}; wrote = []
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': dict(m), 'tags': []}}); monkeypatch.setattr(MF, 'held_', lambda *a, **k: False); monkeypatch.setattr(A, 'yours981', lambda *a, **k: False)
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, em, src, **kw: wrote.append(up) or True); monkeypatch.setattr(A, 'undone_before', lambda *a: False)
    got = RI.ebook_strangers3366(A, E, [('e', it)], False, {}); assert set(got) == {'i1'} and got['i1']['isbn'] == '' and wrote == [got['i1']] and it['media']['metadata']['isbn'] == ''
    assert RI.ebook_strangers3366(A, E, [('e', it)], False, {}) == {}
    s = open(os.path.join(ROOT, 'ebook_meta.py'), encoding='utf-8').read(); i = s.index('gone_ = RI.ebook_strangers3366(')  # `items` hands out copies: the run's own list gets the empty field, then the kept answers are asked
    assert i < s.index("update(gone_.get(it_['id']) or {})", i) < s.index('KA.book(sys.modules[__name__], l_, it_, dry, st)', i)


def test_a_row_kept_with_the_answers_is_read_anew():
    """F3363 was right in the replay, which looks at every book anew, and did nothing live: the parsed title is kept with the book for 90 days ('Ghost Volume', 'X Volume' three times)."""
    e = lambda s, v: {'kind': 'ga', 'vals': v, 'w': {'title': 't', 'series': 's'}, 'hit': {'label': {'series': s, 'no': '1'}, 'pages': [{'series': 'X'}], 'aud': []}}
    assert all(GA.old_values(e(s, v)) for s in ('X Volume', 'Ghost Volume', 'Hexed, Vol.') for v in (1, 4)) and not GA.old_values(e('X Volume', GA.VALUES2545)) and not GA.old_values(e('X', 4)) and not GA.old_values(e('Volume', 4))
