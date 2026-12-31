"""F3430 (owner 2026-12-30): 'Shōgun, Part One' is #1.1 and 'Part Two' #1.2 in audiobooks and e-books; parts the publisher counts as volumes of their own stay as they are."""
import os
import pytest
import abs_ratings as A
import ebook_meta as E
import missing_series as M
import series_proofs as SP
from test_f924_main_fields import AU, EB, lib as _lib
from test_f1610_series_proofs import hc

lib = _lib
AS, JC = 'The Asian Saga', 'James Clavell'
ROW = (('Tai-Pan', '2'), ('Gai-Jin', '3'), ('King Rat', '4'))
KNOWN = [('Shōgun, Part One', ''), ('Shōgun, Part Two', ''), *ROW]


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.setattr(A, '_LIB_NF756', {'_loaded': True, AU: False, EB: False}); monkeypatch.setitem(A._MEMBERS_CACHE, 'd', {}); monkeypatch.setattr(A, 'SERIES_ASINS', {}); getattr(SP, 'COUNT30', {}).clear(); SP.STATE.clear(); yield; SP.STATE.clear()


def at_audible(author, *lists):
    A._MEMBERS_CACHE['d'] = {f'v2|api.audible.com|S{i}': {'ts': '2026-12-30T00:00:00+00:00', 'members': [{'asin': f'B{i}{j}', 'num': q, 'title': t, 'author': author, 'language': 'English'} for j, (t, q) in enumerate(ms)]} for i, ms in enumerate(lists)}


def run(lib, only=None):
    lib.out.clear(); SP.run(A, E, lib.list(EB), lib.list(AU), False, {}, only=only); return {k: v for k, f, v in lib.out if f == 'series'}


def ser(lib, k): return [(s['name'], s.get('sequence')) for s in lib.md(k)['series']]


def row(lib, l_=AU, books=ROW): [lib.add(l_, f'v{l_[0]}{q}', t, [JC], [(AS, q)]) for t, q in books]


def one(lib, l_=AU, i='p1', t='Shōgun, Part One', q='1', **m): return lib.add(l_, i, t, [JC], [(AS, q)], **m)


def says(sub, *s): return {'title_raw': 'Shōgun, Part One', 'subtitle_raw': sub, 'meta_raw': {'series': [{'name': n, 'part': q} for n, q in s]}}


@pytest.mark.parametrize('l_', (AU, EB))
def test_both_parts(lib, l_):
    row(lib, l_); a, b = one(lib, l_), one(lib, l_, 'p2', 'Shōgun, Part Two'); run(lib)
    assert ser(lib, a) == [(AS, '1.1')] and ser(lib, b) == [(AS, '1.2')] and not run(lib) and not run(lib)


def test_one_part_when_audible_knows_the_second(lib):
    row(lib); a = one(lib); assert not run(lib)  # nobody knows another part
    at_audible(JC, KNOWN); run(lib); assert ser(lib, a) == [(AS, '1.1')] and not run(lib)
    b = one(lib, i='p2', t='Shōgun, Part Two'); run(lib, only={'p2'}); assert ser(lib, a) == [(AS, '1.1')] and ser(lib, b) == [(AS, '1.2')] and not run(lib)


def test_the_number_in_audibles_subtitle_and_the_e_books(lib):
    row(lib); a = one(lib, q='1.1', asin='B0X', aud=says('The Asian Saga, Book 1.1', (AS, ''))); x, y = one(lib, EB, 'e1'), one(lib, EB, 'e2', 'Shōgun, Part Two'); run(lib)
    assert [ser(lib, k) for k in (a, x, y)] == [[(AS, '1.1')], [(AS, '1.1')], [(AS, '1.2')]] and not run(lib)


def test_a_new_part_moves_the_one_that_was_here_alone(lib):
    row(lib); a = one(lib); assert not run(lib); b = one(lib, i='p2', t='Shōgun, Part Two'); run(lib, only={'p2'}); assert ser(lib, a) == [(AS, '1.1')] and ser(lib, b) == [(AS, '1.2')]


COUNTED = (
    ('The Ten Realms', 'Michael Chatfield', (('The Sixth Realm, Part 1', '6'), ('The Sixth Realm, Part 2', '7'), ('The Seventh Realm, Part 1', '8'), ('The Seventh Realm, Part 2', '9'))),
    ('Painting the Mists', 'Patrick G. Laplante', (('Pendulum of Fate, Part 1', '14'), ('Pendulum of Fate, Part 2', '15'))),
    ('Outcast in Another World', 'KamikazePotato', (('The End of Insanity: Part 1', '6'), ('The End of Insanity: Part 2', '7'))),
    ('Attack on Titan: The Harsh Mistress of the City', 'Ryo Kawakami', (('Attack on Titan: The Harsh Mistress of the City, Part 1', '1'), ('Attack on Titan: The Harsh Mistress of the City, Part 2', '2'))),
    ('Ascendance of a Bookworm', 'Miya Kazuki', (('Ascendance of a Bookworm: Part 1, Volume 1', '1'), ('Ascendance of a Bookworm: Part 1, Volume 2', '2'), ('Ascendance of a Bookworm: Part 1, Volume 3', '3'))),
    ('The Saga of Tanya the Evil', 'Carlo Zen', (('The Saga of Tanya the Evil, Vol. 13', '13'), ('The Saga of Tanya the Evil, Vol. 14', '14'))))


@pytest.mark.parametrize('name,au,books', COUNTED, ids=[c[0] for c in COUNTED])
@pytest.mark.parametrize('l_', (AU, EB))
def test_parts_with_volume_numbers_of_their_own_stay(lib, name, au, books, l_):
    at_audible(au, list(books)); ks = [lib.add(l_, f'c{q}', t, [au], [(name, q)], **({'subtitle': f"{'Dum Spiro, Spero'} - Part {'I' * (i + 1)}"} if 'Tanya' in name else {})) for i, (t, q) in enumerate(books)]
    assert not run(lib) and [ser(lib, k) for k in ks] == [[(name, q)] for _, q in books]
    for k in ks[1:]: lib.its.pop(k.split('_')[1])
    assert not run(lib) and ser(lib, ks[0]) == [(name, books[0][1])]  # one of them alone, too


def test_not_proven_stays(lib):
    lib.add(AU, 'l', 'Rust, Part 1', ['Ada Quill'], [('Iron', '6')]); at_audible('Ada Quill', [('Rust, Part 1', '6'), ('Rust, Part 2', '')])
    assert not run(lib)  # 6 and 7, or 6.1 and 6.2: nobody says so


def test_other_books_do_not_count(lib):
    row(lib); a = one(lib); lib.add(AU, 'o', 'Shōgun, Part Two', ['Somebody Else'], [(AS, '1')]); lib.add(AU, 'w', 'Shōgun', [JC], [(AS, '1')]); assert not run(lib) and ser(lib, a) == [(AS, '1')]
    b = one(lib, i='p2', t='Shōgun, Part Two'); run(lib); assert ser(lib, f'{AU}_w') == [(AS, '1')] and ser(lib, b) == [(AS, '1.2')]  # the whole book keeps the volume's number


def test_ten_parts_and_a_novella_in_between(lib):
    at_audible(JC, [(f'Shōgun, Part {i} of 11', '') for i in range(1, 12)]); ks = [one(lib, i=f'p{i}', t=f'Shōgun, Part {i} of 11') for i in (1, 2, 10, 11)]; run(lib); assert [ser(lib, k)[0][1] for k in ks] == ['1.01', '1.02', '1.1', '1.11'] and not run(lib)


def test_a_novella_with_the_same_number(lib):
    row(lib); lib.add(AU, 'n', 'The Tale Between', [JC], [(AS, '1.2')]); a, b = one(lib), one(lib, i='p2', t='Shōgun, Part Two'); run(lib)
    assert ser(lib, a) == [(AS, '1.01')] and ser(lib, b) == [(AS, '1.02')] and ser(lib, f'{AU}_n') == [(AS, '1.2')] and not run(lib)


TR, MC = 'The Ten Realms', 'Michael Chatfield'
SIX = [('The Sixth Realm, Part 1', '6'), ('The Sixth Realm, Part 2', '7'), ('The Seventh Realm, Part 1', '8')]
STEPS = ('audible_meta', 'number880', 'folder_number', 'hardcover_meta')


def realm(lib, q1, q2, l_=AU, **m): return [lib.add(l_, f'r{i}', f'The Sixth Realm, Part {i}', [MC], [(TR, q)], **m) for i, q in ((1, q1), (2, q2))]


@pytest.mark.parametrize('l_', (AU, EB))
def test_two_folder_numbers_prove_nothing_until_audible_was_asked(lib, l_):
    lib.add(l_, 'five', 'The Fifth Realm', [MC], [(TR, '5')]); a, b = realm(lib, '6', '6', l_); assert not run(lib) and not run(lib)  # both #6 from the folder; #5 is another book
    at_audible(MC, SIX); assert not run(lib)  # day 2: the publisher counts them
    if l_ == EB: return
    A._MEMBERS_CACHE['d'] = {}; [A.RESULTS.__setitem__(k, {'status': 'not_found', 'compare': {}}) for k in (a, b)]; run(lib); assert [ser(lib, k) for k in (a, b)] == [[(TR, '6.1')], [(TR, '6.2')]]  # asked, nothing found


def test_the_list_comes_on_day_two(lib):
    a, b = realm(lib, '6', '6'); [A.RESULTS.__setitem__(k, {'status': 'not_found', 'compare': {}}) for k in (a, b)]; run(lib); assert ser(lib, a) == [(TR, '6.1')]
    at_audible(MC, SIX); run(lib); assert ser(lib, a) == [(TR, '6')] and ser(lib, b) == [(TR, '7')] and not run(lib) and not run(lib) and ser(lib, b) == [(TR, '7')]


@pytest.mark.parametrize('source', STEPS)
@pytest.mark.parametrize('known', (True, False))
def test_the_right_number_comes_from_every_step(lib, source, known):
    at_audible(MC, SIX); a, b = realm(lib, '6.1', '7'); e = lib.its['r1']['media']['metadata']
    if known: SP.STATE[a] = {'t': E.fold(e['title']), 'by': [], 'was': [[TR, '6']], 'now': [[TR, '6.1']]}  # this rule wrote it
    A.abs_update('r1', a, e['title'], {'series': [{'name': TR, 'sequence': '6'}]}, e, source); assert ser(lib, a) == [(TR, '6')]


@pytest.mark.parametrize('l_', (AU, EB))
def test_the_list_is_there_from_the_start(lib, l_):
    at_audible(MC, SIX); a, b = realm(lib, '6.1', '7', l_); run(lib); assert ser(lib, a) == [(TR, '6')] and ser(lib, b) == [(TR, '7')] and not run(lib)


def test_hardcover_says_6_1_and_audible_6(lib):
    O, K = 'Outcast in Another World', 'KamikazePotato'; ks = [lib.add(AU, f'o{i}', f'The End of Insanity: Part {i}', [K], [(O, q)]) for i, q in ((1, '6'), (2, '7'))]; hc(ks[0], (O, '6.1')); hc(ks[1], (O, '7')); assert not run(lib)
    at_audible(K, [('The End of Insanity: Part 1', '6'), ('The End of Insanity: Part 2', '7')]); assert not run(lib)
    lib.its['o1']['media']['metadata']['series'][0]['sequence'] = '6.1'; lib.sync('o1'); run(lib); assert ser(lib, ks[0]) == [(O, '6')] and not run(lib)


def test_only_hardcover_counts_them(lib):
    a, b = realm(lib, '6.1', '6.2'); hc(a, (TR, '6')); hc(b, (TR, '7')); run(lib); assert ser(lib, a) == [(TR, '6')] and ser(lib, b) == [(TR, '7')] and not run(lib)
    e = lib.its['r2']['media']['metadata']; e['series'][0]['sequence'] = '6.2'; lib.sync('r2'); A.abs_update('r2', b, e['title'], {'series': [{'name': TR, 'sequence': '7'}]}, e, 'hardcover_meta'); assert ser(lib, b) == [(TR, '7')]


def test_audibles_own_records_count_them(lib):  # new books, no list yet
    for i, q in ((1, '6'), (2, '7')): lib.add(AU, f'r{i}', f'The Sixth Realm, Part {i}', [MC], [(TR, '6')], asin=f'B0{i}', aud={'title_raw': f'The Sixth Realm, Part {i}', 'subtitle_raw': '', 'meta_raw': {'series': [{'name': TR, 'part': q}]}})
    assert not run(lib)


def test_a_list_of_another_name_writes_nothing(lib, monkeypatch):  # Audible has the two parts as a series of their own, too
    row(lib); a, b = one(lib, q='1.1'), one(lib, i='p2', t='Shōgun, Part Two', q='1.2'); at_audible(JC, [('Shōgun, Part One', '1'), ('Shōgun, Part Two', '2')]); monkeypatch.setattr(A, 'SERIES_ASINS', {'Shōgun': {'S0'}}); assert not run(lib)
    e = lib.its['p1']['media']['metadata']; A.abs_update('p1', a, e['title'], {'series': [{'name': AS, 'sequence': '1'}]}, e, 'audible_meta'); assert ser(lib, a) == [(AS, '1.1')]


def test_the_missing_part_is_named():
    b = [{'num': '1.1', 'title': 'Shōgun, Part One', 'authors': [JC], 'name': AS}, *({'num': q, 'title': t, 'authors': [JC], 'name': AS} for t, q in ROW)]; rest = [{'asin': q, 'num': q, 'title': t, 'release': '2020-01-01', 'language': 'English'} for t, q in ROW]
    mem = lambda n1, n2, t2='Shōgun, Part Two': [{'asin': 'X1', 'num': n1, 'title': 'Shōgun, Part One', 'release': '2020-01-01', 'language': 'English'}, {'asin': 'X2', 'num': n2, 'title': t2, 'release': '2020-01-01', 'language': 'English'}, {'asin': 'X3', 'num': n2, 'title': t2, 'release': '2021-01-01', 'language': 'English'}, *rest]
    miss = lambda bs, ms: [(x['num'], x['title'], x['asin']) for x in M.compare(bs, ms, frozenset(), 'English')]
    for n in (('', ''), ('1', '1'), ('1.1', '1.2')): assert miss(b, mem(*n)) == [('1.2', 'Shōgun, Part Two', 'X2')], n
    assert miss([{**b[0], 'num': '1'}, *b[1:]], mem('', '')) == [('1.2', 'Shōgun, Part Two', 'X2')]  # before the number was split
    assert miss([*b, {'num': '1', 'title': 'Shōgun', 'authors': [JC], 'name': AS}], mem('', '')) == []  # the whole book is here
    assert miss([*b, {'num': '1.2', 'title': 'Shōgun, Part Two', 'authors': [JC], 'name': AS}], mem('', '')) == []
    assert miss(b, [*mem('', '')[:1], *rest]) == []
    six = [{'num': '6', 'title': SIX[0][0], 'authors': [MC], 'name': TR}]; assert [x[0] for x in miss(six, [{'asin': f'T{q}', 'num': q, 'title': t, 'release': '2020-01-01', 'language': 'English'} for t, q in SIX])] == ['7', '8']


@pytest.mark.parametrize('title,at,ok', (('The Bone Hill', '', False), ('The Bone Hill', '1', False), ('The Bone Hill, Part Two', '1', False), ('The Bone Hill, Part One', '1', True), ('The Bone Hill (Part 1)', '', True)))
def test_the_whole_e_book_is_no_twin_of_a_part(lib, monkeypatch, title, at, ok):
    monkeypatch.setattr(E, 'A', A); f = 'Ada Quill/Hill Row/01 - The Bone Hill'; a = lib.add(AU, 'a', 'The Bone Hill, Part One', ['Ada Quill'], [('Hill Row', '1.1')], folder=f); e = lib.add(EB, 'e', title, ['Ada Quill'], [('Hill Row', at)] if at else [], folder=f)
    audio = {x['path']: (l, x) for l, x in lib.list(AU)}; by = E.audio_index1092(audio); it = lib.its['e']; assert E._same_twin(it['media']['metadata'], audio, by, {}, it['path'])[0]
    assert bool(E.twin_of1092(EB, it, audio, by, {})[0]) is ok
    if not ok: assert not E.twin_step(EB, it, audio, by, {}, {}, False, {}) and ser(lib, e) == ([('Hill Row', at)] if at else []) and lib.md(e)['title'] == title


def test_your_values_stay(lib, monkeypatch):
    row(lib); a, b = one(lib), one(lib, i='p2', t='Shōgun, Part Two', tags=('lock_series',)); lib.its['p1']['media']['tags'] = ['lock_series']; assert not run(lib)
    lib.its['p1']['media']['tags'] = []; monkeypatch.setattr(E, 'left_alone915', lambda k: k == a); assert not run(lib) and ser(lib, a) == [(AS, '1')]


@pytest.mark.parametrize('source', ('folder_number', 'audible_meta', 'number880', 'ebook_twin725', 'final_check2660', 'place2380'))
@pytest.mark.parametrize('q', ('1', None))
def test_no_step_puts_the_volume_number_back(lib, source, q):
    k = one(lib, q='1.1'); e = lib.its['p1']['media']['metadata']
    for st in ({}, {k: {'t': E.fold('Shōgun, Part One'), 'by': [], 'was': [[AS, '1']], 'now': [[AS, '1.1']]}}):  # also when the audiobook came with it and this rule never wrote
        SP.STATE.clear(); SP.STATE.update(st); A.abs_update('p1', k, e['title'], {'series': [{'name': AS, 'sequence': q}]}, e, source); assert ser(lib, k) == [(AS, '1.1')]


def test_what_may_change_it(lib):
    k = one(lib, q='1.1'); e = {**lib.its['p1']['media']['metadata']}; up = lambda q, src='audible_meta', **m: SP.guard(A, k, {'series': [{'name': AS, 'sequence': q}], **m}, e, src).get('series')
    assert up('3')[0]['sequence'] == '3' and up('1.2')[0]['sequence'] == '1.2' and up('1', 'manual')[0]['sequence'] == '1' and up('1', 'undo')[0]['sequence'] == '1' and up('1', title='Shōgun')[0]['sequence'] == '1'
    assert SP.guard(A, k, {'series': [{'name': 'Other', 'sequence': '1'}]}, e, 'x')['series'] == [{'name': 'Other', 'sequence': '1'}]


def test_number880_and_the_report_of_the_shelf_are_quiet(lib):
    import series_watch as W
    row(lib); at_audible(JC, KNOWN); a, b, x = one(lib, folder='James Clavell/The Asian Saga/01 - Shōgun, Part One'), one(lib, i='p2', t='Shōgun, Part Two', folder='James Clavell/The Asian Saga/01 - Shōgun, Part Two'), one(lib, EB, 'e1', folder='James Clavell/The Asian Saga/01 - Shōgun'); run(lib)
    want = [[(AS, '1.1')], [(AS, '1.2')], [(AS, '1.1')]]; assert [ser(lib, k) for k in (a, b, x)] == want
    for _ in range(2):
        lib.out.clear(); E.number_pass880([*lib.list(AU), *lib.list(EB)], False, {}); assert not [o for o in lib.out if o[1] == 'series'] and not run(lib) and [ser(lib, k) for k in (a, b, x)] == want


def test_volume_one_is_not_missing():
    books = [{'num': '1.1', 'title': 'Shōgun, Part One', 'authors': [JC], 'name': AS}, *({'num': q, 'title': t, 'authors': [JC], 'name': AS} for t, q in ROW)]; mem = [{'asin': f'B{q}', 'num': q, 'title': t, 'release': '2020-01-01', 'language': 'English'} for t, q in (('Shogun: The Novel', '1'), *ROW)]
    assert M.compare(books, mem, frozenset(), 'English') == [] and M.own_gaps3415(books, []) == []
    five = [{**books[0], 'num': '1.05', 'title': 'Shōgun, Part 5'}, *books[1:]]; assert M.compare(five, mem, frozenset(), 'English') == [] and M.own_gaps3415(five, []) == []
    novella = [{**books[0], 'num': '1.5', 'title': 'The Tale Between'}, *books[1:]]; assert [v['num'] for v in M.compare(novella, mem, frozenset(), 'English')] == ['1'] and M.own_gaps3415(novella, []) == [1]


def test_titles():
    from volume_parts import part_of
    assert part_of('Shōgun, Part One') == ('Shōgun', 1, None) and part_of('Die Zwerge, Teil 2') == ('Die Zwerge', 2, None) and part_of('The Bone Hill (Part 2 of 3)') == ('The Bone Hill', 2, 3) and part_of('Seventh Realm Part 1') == ('Seventh Realm', 1, None) and part_of('Burning Skies, Part II') == ('Burning Skies', 2, None)
    for t in ('Ascendance of a Bookworm: Part 1, Volume 3', 'The Best Part', 'Part One', 'Counterpart 2', 'Part of Your World', 'X, Part 3 of 2', 'Stephen King: Part Time', ''): assert part_of(t) is None, t


def test_the_module_is_in_the_image():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for f in ('Dockerfile', '.github/workflows/docker.yml'):
        if os.path.exists(p := os.path.join(root, f)): assert ' volume_parts.py' in open(p).read()
