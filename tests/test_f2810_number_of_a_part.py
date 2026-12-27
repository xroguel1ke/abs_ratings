"""F2810 / F2811 (owner, 2026-12-27: 'The Dragonbone Chair' stood as part 2, 3, 1, all '#1'): the parts of one volume carry their own number. All books are made up."""
import pytest
import abs_ratings as A, ebook_meta as E, graphic_audio as G
from test_f1970_graphic_audio import GA, html_, item, prod, w  # noqa: F401

AU = 'Ada Quill'


def quiet(w): w.wrote.clear(); w.run(); return not w.wrote


def set_(w, of=3, no='1', series='Hill Row', title='The Bone Hill', extra=()):
    """The publisher's set of `of` parts, each 300 + 10 * i minutes; `extra`: more rows of its catalogue."""
    w.map = [(f'b{i}.html', f'{series} {no}: {title} {i} of {of}') for i in range(1, of + 1)] + list(extra); c = 'Bea Row as Narrator and Cy Low as Tom'
    for i in range(1, of + 1): w.pages[f'b{i}.html'] = html_(series, f'{title} ({i} of {of})', AU, 'Mar 8, 2022', 5, c, isbn=f'97816850854{i:02d}')
    w.prods = [prod(f'B{i:02d}', f'{title} ({i} of {of}) [Dramatized Adaptation]', 300 + 10 * i, (AU,), narrators=('Bea Row',), series=[{'title': series, 'sequence': no}]) for i in range(1, of + 1)]


def part(w, i, of=3, no='1', series='Hill Row', title='The Bone Hill', iid=None, **k):
    iid = iid or f'p{i}'; w.its[iid] = item(iid, f'{title} ({i} of {of})', 300 + 10 * i, (AU,), path=f'{AU}/{series}/{no.zfill(2)} - {title} (Part {i} of {of}) (Dramatized Adaptation) {{Full Cast}}', series=[(series, no)], **k); return iid


num = lambda w, i: [(s['name'], s['sequence']) for s in w.m(i)['series']]


def test_the_parts_stand_in_their_order(w):
    set_(w); [part(w, i) for i in (2, 3, 1)]; w.run()
    assert [num(w, f'p{i}') for i in (1, 2, 3)] == [[('Hill Row', f'1.{i}')] for i in (1, 2, 3)] and w.m('p2')['title'] == 'The Bone Hill, Part 2 of 3' and quiet(w) and quiet(w)
    st = A.rw_json(G.os.path.join(A.SCRIPT_DIR, G.FILE), track=False)
    for e in st['books'].values(): e['t'] = 0  # the answers are old: looked at anew with '1.2' in ABS
    A.rw_json(G.os.path.join(A.SCRIPT_DIR, G.FILE), st); assert quiet(w) and num(w, 'p2') == [('Hill Row', '1.2')]


def test_one_part_alone_and_after_the_state_is_lost(w):
    set_(w); part(w, 2); w.run(); assert num(w, 'p2') == [('Hill Row', '1.2')]
    G.os.remove(G.os.path.join(A.SCRIPT_DIR, G.FILE)); assert quiet(w) and num(w, 'p2') == [('Hill Row', '1.2')]


def test_the_whole_book_and_a_replaced_file(w):
    set_(w); part(w, 2); w.run(); x = w.its['p2']; x['media']['duration'] = 960 * 60; x['relPath'] = f'{AU}/Hill Row/01 - The Bone Hill (Dramatized Adaptation) {{Full Cast}}'; w.run()
    assert num(w, 'p2') == [('Hill Row', '1')] and w.m('p2')['title'] == 'The Bone Hill' and quiet(w) and quiet(w)


def test_the_ordinary_edition_gives_the_volume(w):
    set_(w); part(w, 2); w.other = [item('o', 'The Bone Hill', 900, (AU,), series=[('The Hill Row Saga', '1'), ('Hill World', None)], meta={'genres': ['Fantasy']})]
    w.run(); assert num(w, 'p2') == [('The Hill Row Saga', '1.2'), ('Hill World', None)] and quiet(w) and w.other[0]['media']['metadata']['series'][0]['sequence'] == '1'


@pytest.mark.parametrize('no, want', [('2', '2.1'), ('12', '12.1'), ('1.2', '1.2'), ('0.5', '0.5')])
def test_which_numbers(w, no, want): set_(w, no=no); part(w, 1, no=no); w.run(); assert num(w, 'p1') == [('Hill Row', want)] and quiet(w)


def split(of, no='1', here=(), shop=(), who=AU, name_='Hill Row'):
    st = {'books': {}, 'catalog': {'rows': [[f'{i}.html', t] for i, t in enumerate(shop)]}}; G.note2810(st, [('k', 'X', [who], [(name_, q) for q in here])]); b = {'authors': [AU]}
    return [G.split2810(st, {}, b, ('Hill Row',), no, i, of) for i in range(1, of + 1)]


def test_ten_parts_and_more_and_a_number_that_is_taken():
    import re; nat = lambda q: [int(x) for x in re.findall(r'\d+', q)]
    ten = split(12); assert ten[0] == '1.01' and ten[9] == '1.10' and ten == sorted(ten, key=float) == sorted(ten, key=nat)
    for k in (dict(here=['1.5']), dict(shop=['Hill Row 1.5: The Small Hill'])):
        five = split(5, **k); assert five == ['1.01', '1.02', '1.03', '1.04', '1.05'] and all(1 < float(x) < 1.5 for x in five)   # the novella keeps 1.5
        assert split(4, **k) == ['1.1', '1.2', '1.3', '1.4']
    assert split(10, here=['1.1'])[-1] == '1.010' and split(5, here=['1.5'], who='Ada B. Quill')[4] == '1.05' and split(5, here=['1.5'], who='Bo Else')[4] == '1.5' and split(5, here=['1.5'], name_='Other Row')[4] == '1.5' and split(5, here=['2.5'])[4] == '1.5'
    for no in ('1-3', '', None, '0.5'): assert split(2, no) == [no, no]


def test_the_novella_beside_five_parts(w):
    set_(w, 5); part(w, 5, 5); w.its['n'] = item('n', 'The Small Hill', 90, (AU,), path=f'{AU}/Hill Row/01.5 - The Small Hill', series=[('Hill Row', '1.5')]); w.run()
    assert num(w, 'p5') == [('Hill Row', '1.05')] and num(w, 'n') == [('Hill Row', '1.5')] and quiet(w) and quiet(w)


def test_our_own_numbers_are_not_taken(w): set_(w, 5); [part(w, i, 5) for i in (5, 1)]; w.run(); assert quiet(w) and num(w, 'p5') == [('Hill Row', '1.5')]


def test_an_entry_without_proof(w):
    w.its['a'] = item('a', 'Nobody Knows Me (2 of 3)', 77, (AU,), series=[('Hill Row', '1')]); w.run(); assert num(w, 'a') == [('Hill Row', '1.2')] and w.m('a')['title'] == 'Nobody Knows Me (2 of 3)' and quiet(w) and quiet(w)
    w.its['a']['media']['duration'] = 9000; w.its['a']['relPath'] = 'Nobody Knows Me'; w.m('a')['title'] = 'Nobody Knows Me'; w.run(); assert num(w, 'a') == [('Hill Row', '1')] and quiet(w)


def test_what_stays(w):
    set_(w); part(w, 1, tags=['lock_series']); part(w, 2); w.m('p2')['series'] = [{'name': 'Hill World', 'sequence': None}]; w.prods = [{**p, 'series': []} for p in w.prods]; w.map = [(u, t.replace('Hill Row 1: ', '')) for u, t in w.map]; w.pages = {k: v.replace('>Hill Row<', '><') for k, v in w.pages.items()}
    w.run(); assert num(w, 'p1') == [('Hill Row', '1')] and w.m('p2')['series'][0]['sequence'] is None
    b = G.facts(item('v', 'Vampire Hill: Pale Angel Parts One and Two', 500, series=[('Vampire Hill', '11')])); assert b['part'] == (None, None) and b['series'] == [('Vampire Hill', '11')]


def test_your_own_number_stays(w): set_(w); part(w, 2); w.run(); w.m('p2')['series'] = [{'name': 'Hill Row', 'sequence': '7'}]; assert quiet(w) and num(w, 'p2') == [('Hill Row', '7')]


def test_the_name_of_the_row_keeps_the_number(w):
    set_(w); part(w, 2); w.run(); st = A.rw_json(G.os.path.join(A.SCRIPT_DIR, G.FILE), track=False); k, e = next(iter(st['books'].items())); e['row'] = 'Hills'; w.wrote.clear()
    G.rows_follow(A, E, __import__('abs_series'), st, [GA]); assert num(w, 'p2') == [('Hills', '1.2')]


def test_reading_it_back():
    f = G.whole2810; assert [f('1.2', 2), f('1.02', 2), f('1.10', 10), f('12.1', 1)] == ['1', '1', '1', '12'] and [f('1.2', 1), f('1.2', None), f('1', 1), f('1.25', 5), f('1-3', 1), f(None, 1)] == ['1.2', '1.2', '1', '1.25', '1-3', None]


@pytest.mark.parametrize('raw', ['The Bone Hill (2 of 2) [Dramatized Adaptation]', 'The Bone Hill (Part 2 of 2) (Dramatized Adaptation)'])
def test_a_raw_import(w, raw):
    """'Charm (2 of 2) [Dramatized Adaptation]' in 'Crave (Wolff) 5' without a number: the importer's own values. The title keeps 'Part 2 of 2', the chain's gap search counts the parts by it."""
    set_(w, of=2, no='5'); part(w, 2, of=2, no='5'); m = w.its['p2']['media']['metadata']; m['title'] = raw; m['series'] = [{'name': 'Hill Row (Quill) 5', 'sequence': None}]
    w.run(); assert num(w, 'p2') == [('Hill Row', '5.2')] and w.m('p2')['title'] == 'The Bone Hill, Part 2 of 2' and quiet(w)


# ------------------------------------------------------------------------------------------------ F2812: a second row where the series has no number
WORLD, OWN = ('Hill World', None), 'The Bone Hill'


def bare_set(w, of=2, series=WORLD[0]):
    """The publisher and Audible name the series without a number ('Warbreaker' in 'The Cosmere')."""
    set_(w, of); w.map = [(u, t.replace('Hill Row 1: ', '')) for u, t in w.map]; w.pages = {k: v.replace('>Hill Row<', '><') for k, v in w.pages.items()}
    w.prods = [{**p, 'series': [{'title': series, 'sequence': ''}]} for p in w.prods]


def bare_part(w, i, of=2, **k): part(w, i, of, series=WORLD[0], **k); w.m(f'p{i}')['series'] = [{'name': WORLD[0], 'sequence': None}]


def test_a_second_row_for_parts_in_a_series_without_numbers(w):
    bare_set(w); [bare_part(w, i) for i in (2, 1)]; w.its['x'] = item('x', OWN, 1045, (AU,), path=f'{AU}/Hill World/{OWN}', series=[(WORLD[0], '')]); w.run()
    assert [num(w, f'p{i}') for i in (1, 2)] == [[WORLD, (OWN, '1.1')], [WORLD, (OWN, '1.2')]] and [s for s, _ in num(w, 'x')] == [WORLD[0]] and quiet(w) and quiet(w)
    p = G.os.path.join(A.SCRIPT_DIR, G.FILE); st = A.rw_json(p, track=False)
    for e in st['books'].values(): e['t'] = 0
    A.rw_json(p, st); assert quiet(w) and quiet(w)
    G.rows_follow(A, E, __import__('abs_series'), A.rw_json(p, track=False), [GA]); assert not w.wrote
    G.os.remove(p); assert quiet(w) and num(w, 'p2') == [WORLD, (OWN, '1.2')]


@pytest.mark.parametrize('title', [None, OWN])
def test_the_second_row_goes_with_the_whole_book(w, title):
    bare_set(w); bare_part(w, 2); w.run(); assert num(w, 'p2') == [WORLD, (OWN, '1.2')]
    x = w.its['p2']; x['media']['duration'] = 630 * 60; x['relPath'] = f'{AU}/Hill World/{OWN} (Dramatized Adaptation) {{Full Cast}}'; w.m('p2')['title'] = title or w.m('p2')['title']
    w.run(); assert num(w, 'p2') == [WORLD] and w.m('p2')['title'] == OWN and quiet(w) and quiet(w)


def test_no_second_row(w):
    bare_set(w); bare_part(w, 1, tags=['lock_series']); bare_part(w, 2); w.other = [item('o', 'Quite Another', 900, ('Bo Else',), series=[(OWN, '3')])]; w.run()
    assert num(w, 'p1') == [WORLD] == num(w, 'p2') and quiet(w)                       # locked; a series of this name is another writer's
    w.its.clear(); w.other = []; w.its['a'] = item('a', 'Nobody Knows Me (2 of 3)', 77, (AU,), series=[('Hill World', '')]); w.run(); assert [s for s, _ in num(w, 'a')] == ['Hill World']  # no proof


def test_your_own_rows_stay(w):
    bare_set(w); bare_part(w, 2); w.run(); w.m('p2')['series'] = [{'name': 'Hill World', 'sequence': None}]; assert quiet(w) and num(w, 'p2') == [WORLD]


def test_a_number_ends_the_second_row(w):
    bare_set(w); bare_part(w, 2); w.run(); assert (OWN, '1.2') in num(w, 'p2')
    w.other = [item('o', OWN, 900, (AU,), series=[('The Hill Row Saga', '3')], meta={'genres': ['Fantasy']})]; w.run(); assert num(w, 'p2') == [('The Hill Row Saga', '3.2')] and quiet(w)


# ------------------------------------------------------------------------------------------------ F2814: no proof takes no row away
def test_a_row_of_its_own_name_without_proof_stays(w):
    w.its['a'] = item('a', 'Nobody Knows Me (1 of 3)', 77, (AU,), series=[('Hill World', None), ('Nobody Knows Me', '1.1')]); w.run(); assert num(w, 'a') == [('Hill World', None), ('Nobody Knows Me', '1.1')] and quiet(w)


def test_our_row_stays_when_state_and_proof_are_lost(w):
    bare_set(w); bare_part(w, 2); w.run(); G.os.remove(G.os.path.join(A.SCRIPT_DIR, G.FILE)); w.map, w.pages, w.prods = [], {}, []; w.wrote.clear(); w.run(); assert num(w, 'p2') == [WORLD, (OWN, '1.2')] and not any('series' in v for _, v in w.wrote) and quiet(w)


def test_two_entries_of_the_same_part_and_your_number(w):
    set_(w); part(w, 2); part(w, 2, iid='z'); w.run(); assert num(w, 'p2') == num(w, 'z') == [('Hill Row', '1.2')] and quiet(w)
    w.m('p2')['series'] = [{'name': 'Hill Row', 'sequence': '1'}]; assert quiet(w) and num(w, 'p2') == [('Hill Row', '1')]
