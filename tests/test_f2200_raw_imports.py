"""F2200 - F2207: raw imports of dramas (series, author, title of the file) and series numbers of a file that nobody names."""
import json, os, sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, abs_series as S, brake as BR, ebook_meta as E, graphic_audio as G  # noqa: E402
from test_f1970_graphic_audio import w, html_, item, prod, GA  # noqa: E402,F401

T = 'The Hidden Queen'; NS = 'The Nightfall Saga'; PV = ('Peter V. Brett',)
ser = lambda w, i: [(s['name'], s['sequence']) for s in w.m(i)['series']]


def queen(w, part=2, raw=(('Nightfall Saga 2', None),), aud=((NS, '2'),), folder=f'Peter V. Brett/{NS}/02 - {T} (Part 2 of 2) (Dramatized Adaptation) {{Full Cast}}'):
    w.prods = [prod('B0QUEEN2', f'{T} (Part 2 of 2) (Dramatized Adaptation)', 555, PV, series=[{'title': t, 'sequence': q} for t, q in aud])]
    w.its['q'] = item('q', f'{T} (2 of 2) [Dramatized Adaptation]', 556, PV, path=folder, series=raw, readers=('Full Cast',), meta={'asin': 'B0QUEEN2'})


# ---- F2200 / F2201: the series
def test_the_files_series_counts_for_nothing(w): queen(w); w.run(); assert ser(w, 'q') == [(NS, '2.2')] and w.m('q')['title'] == f'{T}, Part 2 of 2'; w.wrote.clear(); w.run(); assert not w.wrote


@pytest.mark.parametrize('aud, want', [
    ((('The Cosmere', ''), (NS, '2')), (NS, '2')), (((NS + ' [Dramatized Adaptation]', '2, Dramatized Adaptation'),), (NS, '2')), ((('Other Order', '7'), (NS, '2')), (NS, '2')), (((NS, '1.6, Dramatized Adaptation'),), (NS, '1.6')),
    ((), (NS, '2')), ((('The Cosmere', ''),), (NS, '2')), (((NS, '1-3'),), (NS, '2'))])  # Audible has none: the folder and the file's glued form say the same
def test_which_series(w, aud, want): queen(w, aud=aud); w.run(); assert ser(w, 'q') == [(want[0], '2.2' if want[1] == '2' else want[1])]  # F2810: part 2 of volume 2


def test_nothing_is_made_of_a_folder_alone(w): queen(w, raw=(('Something Else 2', None),), aud=()); w.run(); assert ser(w, 'q') == [('Something Else 2', None)]


def test_parts_that_disagree(): assert G.series_of({'kind': 'ga', 'aud': [{'series': [{'title': 'X', 'sequence': '1'}]}, {'series': [{'title': 'X', 'sequence': '2'}]}]}) == ('', '', '') == G.series_of({'kind': 'other', 'aud': [{'series': [{'title': 'X', 'sequence': '1'}]}]})


def test_yours_and_locks_stay(w): queen(w); w.its['q']['media']['tags'] = ['lock_series']; w.run(); assert ser(w, 'q') == [('Nightfall Saga 2', None)]


# ---- F2202 / F2203: author and title
def druden(w, author='Graphic Audio LLC.', page=True, folder='Scott Sigler/Druden (Dramatized Adaptation) {Full Cast}', aud=True):
    w.map = [('druden.html', 'DRUDEN')]
    if page: w.pages['druden.html'] = html_('', 'DRUDEN', 'Scott Sigler', 'Dec 12, 2023', 3, 'Colleen Delany as X, Kimberly Gilbert as Narrator')
    w.prods = [prod('B0DRUDEN', 'DRUDEN (Dramatized Adaptation)', 167, ('Scott Sigler', 'Graphic Audio LLC.'))] if aud else []
    w.its['d'] = item('d', 'DRUDEN', 167, (author,), path=folder, readers=('Full Cast',), meta={'asin': 'B0DRUDEN'})


@pytest.mark.parametrize('author', ['Graphic Audio LLC.', 'GraphicAudio', 'Full Cast', 'Unknown', 'Various'])
@pytest.mark.parametrize('page, aud', [(True, True), (True, False), (False, True)])
def test_a_publisher_is_no_author(w, author, page, aud):
    druden(w, author, page, aud=aud); w.run(); m = w.m('d'); assert [a['name'] for a in m['authors']] == ['Scott Sigler'] and m['title'] == 'Druden'; w.wrote.clear(); w.run(); assert not w.wrote


def test_the_folder_of_another_writer(w): druden(w, folder='Somebody Else/Druden (Dramatized Adaptation) {Full Cast}'); w.run(); assert w.state()['books'][f'{GA}_d']['kind'] == 'none' and not w.wrote


def test_who_the_authors_are():
    f = lambda au, path, rd=(): G.facts({'relPath': path, 'media': {'metadata': {'authors': [{'name': a} for a in au], 'narrators': list(rd)}}})['authors']
    assert f(['Sarah J. Maas'], 'Sarah J. Mass/X/01 - Y') == ['Sarah J. Maas', 'Sarah J. Mass'] and f(['A B', 'C D', 'E F', 'G H', 'Full Cast'], 'Dakota Krout/X') == ['Dakota Krout', 'A B', 'C D', 'E F', 'G H']
    assert f(['A B', 'Dakota Krout'], 'Dakota Krout/X') == ['Dakota Krout', 'A B'] and f(['A B'], 'Dakota Krout/X', ['A B']) == ['Dakota Krout', 'A B'] and f(['Full Cast'], 'Title only') == [] == f(['GraphicAudio'], 'GraphicAudio/Title')


def test_capitals():
    s = G.small; assert s('DRUDEN', 'DRUDEN', 'Druden (Dramatized Adaptation) {Full Cast}') == 'Druden' and s('THE BEAR', '04 - The Bear [Dramatized Adaptation]') == 'The Bear'
    assert s('DRUDEN', 'DRUDEN', None) == 'DRUDEN' and s('XOXO', 'Xoxo') == 'XOXO' and s('Druden', 'druden') == 'Druden' and s('DRUDEN', 'Another') == 'DRUDEN'


# ---- F2204 / F2207: the ordinary edition in the first run; no ASIN
def scrivener(w, asin='B0SCRIV', series=(('Alcatraz Versus the Evil Librarians 2', None),)):
    w.map = [('alc2.html', "Alcatraz Versus the Evil Librarians 2: Alcatraz Versus The Scrivener's Bones")]
    w.pages['alc2.html'] = html_('Alcatraz Versus the Evil Librarians', "Alcatraz Versus The Scrivener's Bones", 'Brandon Sanderson', 'Dec 12, 2023', 6, 'Colleen Delany as X, Kimberly Gilbert as Narrator')
    w.prods = [prod('B0SCRIV', "Alcatraz Versus The Scrivener's Bones (Dramatized Adaptation)", 344, series=[{'title': 'Alcatraz Versus the Evil Librarians', 'sequence': '2'}])]
    w.its['s'] = item('s', "The Scrivener's Bones [Dramatized Adaptation]", 345, path="Brandon Sanderson/Alcatraz Versus the Evil Librarians/02 - The Scrivener's Bones", series=series, readers=('Full Cast',), meta={'asin': asin})


@pytest.mark.parametrize('asin, series', [('B0SCRIV', (('Alcatraz Versus the Evil Librarians 2', None),)), (None, (('Alcatraz Versus the Evil Librarians 2', None),)), (None, ())])
def test_the_end_of_the_title_and_the_folders_number(w, asin, series):
    scrivener(w, asin, series); w.run(); assert w.state()['books'][f'{GA}_s']['kind'] == 'ga' and ser(w, 's') == [('Alcatraz Versus the Evil Librarians', '2')]; w.wrote.clear(); w.run(); assert not w.wrote


def test_the_ordinary_edition_by_audibles_number():
    b = {'title': "The Scrivener's Bones", 'authors': ['B S'], 'series': [], 'path': 'x'}; x = {'id': '1', 'asin': 'A', 'title': "The Scrivener's Bones", 'key': G.key("The Scrivener's Bones"), 'authors': ['B S'], 'series': [('Alcatraz', '2')], 'audio': True, 'genres': [], 'year': ''}
    E_ = type('E', (), {'full': staticmethod(lambda i: None)}); h = lambda q: {'kind': 'ga', 'pages': [], 'aud': [{'asin': 'B', 'series': [{'title': 'Alcatraz', 'sequence': q}]}], 'label': {'title': "Alcatraz Versus The Scrivener's Bones"}}
    assert G.work(E_, b, h('2'), [x])['title'] == x['title'] and G.work(E_, b, h('3'), [x]) is None
    f = lambda p: G.work(E_, {**b, "path": p}, h(""), [x]); assert f("B S/Alcatraz/02 - Y")["title"] == x["title"] and f("B S/Alcatraz/03 - Y") is None and f("B S/Other/02 - Y") is None


def test_one_part_of_a_set_without_a_page_and_an_asin(w):
    queen(w); w.prods.append(prod('B0QUEEN1', f'{T} (Part 1 of 2) (Dramatized Adaptation)', 500, PV, series=[{'title': NS, 'sequence': '2'}])); w.its['q']['media']['metadata']['asin'] = None
    w.run(); assert w.m('q')['title'] == f'{T}, Part 2 of 2' and ser(w, 'q') == [(NS, '2.2')] and w.m('q')['asin'] == 'B0QUEEN2'


def test_a_part_of_another_length_stays_open(w):
    queen(w); w.its['q']['media']['metadata']['asin'] = None; w.its['q']['media']['duration'] = 500 * 60; w.run(); assert w.state()['books'][f'{GA}_q']['kind'] == 'none' and not w.wrote


# ---- F2205 / F2206: 'World of Warcraft'
W = 'World of Warcraft'; aud0 = [(W, '')]
row = lambda i, q, hc, au=aud0, fo=None, ser=None: (i, ser or [(W, q)], au, hc, fo)
ROW = [row('ill', '12', [(W, '14')]), row('last', '5', [('WarCraft', '3')]), row('art', '6', [(W, '6')]), *(row(f'v{q}', '', [(W, q)]) for q in ('2', '4', '8', '11', '12', '13', '15', '18'))]


def test_a_number_nobody_names():
    r = E.raw_numbers2205; assert r(ROW) == {'ill': {W: '12'}, 'last': {W: '5'}} and r(ROW, lambda i, n, q: i == 'ill') == {'last': {W: '5'}}
    for x in (row('a', '12', []), row('a', '12', [(W, '')]), row('a', '12', [(W, '14')], []), row('a', '12', [(W, '14')], [(W, '12')]), row('a', '12', [(W, '14')], fo=('12', 'X')), row('a', '12', [('WarCraft', '')]), row('a', '', [(W, '14')])): assert r([x]) == {}, x


def test_the_row_hardcover_counts():
    clean = [(i, [(W, '') if i in ('ill', 'last') else s for s in ser], *r) for i, ser, *r in ROW]
    assert E.number_plan859(ROW) == {} and {i: v[0][1] for i, v in E.number_plan859(clean).items()} == {'ill': '14', **{f'v{q}': q for q in ('2', '4', '8', '11', '12', '13', '15', '18')}}
    k = E.series_key732(W); assert E.counted2206(k, clean) and not E.counted2206(k, clean[:4]) and not E.counted2206(k, clean + [row('dup', '', [(W, '2')])]) and not E.counted2206(k, clean + [row(f'n{i}', '', []) for i in range(3)])
    assert not E.counted2206(k, [(i, [*ser, ('Era 2', '1')], *r) for i, ser, *r in clean])  # 'The Cosmere': its books have a counted series of their own


def test_the_pass_writes_the_row_at_once(monkeypatch, tmp_path):
    its = {}; wrote = []; log = tmp_path / 'c.jsonl'; log.write_text('')
    def add(i, t, q, hc): its[i] = {'id': i, 'path': f'/b/Writer {i}/{t}', 'media': {'tags': [], 'metadata': {'title': t, 'authorName': 'W', 'series': [{'name': W, 'sequence': q}], 'seriesName': f'{W} #{q}' if q else W}}}; A.RESULTS[f'a-lib_{i}'] = {'compare': {'Titel': [t, t, t], 'Reihe': ['', W, hc]}}
    def upd(i, k, t, up, md, src, **x): wrote.append((i, up['series'][0]['sequence'], src)); m = its[i]['media']['metadata']; m['series'] = up['series']; q = up['series'][0]['sequence']; m['seriesName'] = f'{W} #{q}' if q else W; return True
    for n, v in dict(LIBRARY_IDS=['a-lib'], EBOOK_LIBRARY_IDS=['e-lib'], RESULTS={}, MANUAL_FIELDS={}, CHANGES_FILE=str(log), DRY_RUN=False, abs_update=upd).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {W.lower()}); monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(its[i]))); monkeypatch.setattr(E, 'left1900', lambda k, s, m, src: s); monkeypatch.setattr(E, 'left_alone915', lambda k: False)
    add('ill', 'Illidan', '12', f'{W} #14'); add('last', 'The Last Guardian', '5', 'WarCraft #3'); add('art', 'Arthas', '6', f'{W} #6'); [add(f'v{q}', t, None, f'{W} #{q}') for q, t in (('2', 'Rise of the Horde'), ('4', 'Beyond the Dark Portal'), ('8', 'The Shattering'), ('13', 'War Crimes'), ('18', 'Sylvanas'), ('15', 'Before the Storm'))]
    go = lambda l='a-lib': (wrote.clear(), E.number_pass859(l, list(its.values()), False, {}))[0] or sorted(wrote)
    log.write_text(json.dumps({'key': 'a-lib_ill', 'field': 'series', 'new': [{'name': W, 'sequence': '12'}], 'source': 'manual'}) + '\n'); assert ('ill', '14', 'raw_number2205') not in go() and wrote == [('last', None, 'raw_number2205')]
    its['last']['media']['metadata'].update(series=[{'name': W, 'sequence': '5'}], seriesName=f'{W} #5'); log.write_text('')
    assert go() == sorted([('ill', '14', 'raw_number2205'), ('last', None, 'raw_number2205'), *((f'v{q}', q, 'series_number859') for q in ('2', '4', '8', '13', '15', '18'))]) and go() == []
    assert 'raw_number2205' in BR.EVERY_RUN


# ---- second review
def test_audibles_other_series_does_not_displace_the_folders(w):
    queen(w, raw=((NS, '2'),), aud=(('The Cosmere', '12'),)); w.run(); assert ser(w, 'q') == [(NS, '2.2')]; w.wrote.clear(); w.run(); assert not w.wrote


def test_the_row_reads_the_same_number_as_the_book():
    hit = {'kind': 'ga', 'pages': [], 'aud': [{'authors': [{'name': 'B'}], 'series': [{'title': 'Other Order', 'sequence': '7'}, {'title': NS, 'sequence': '2'}]}]}
    assert G.series_kept({'hit': hit, 'size': [1, 1, f'B/{NS}/02 - X']}) == G.series_of(hit, {'path': f'B/{NS}/02 - X'}) == (NS, '2', 'Audible') and G.series_kept({'hit': hit})[1] == '7'


def test_a_series_of_another_name_takes_no_number_away():
    r = lambda n, hc: E.raw_numbers2205([('a', [(n, '12')], [(n, '')], hc, None)]); assert r('Discworld', [('Witches', '3')]) == {} == r('Discworld', [('Discworld - Witches', '3')]) and r(W, [('WarCraft', '3')]) == {'a': {W: '12'}}


def test_the_files_number_stays_when_hardcovers_cannot_come(monkeypatch, tmp_path):
    its = {}; wrote = []; log = tmp_path / 'c.jsonl'; log.write_text('')
    def add(i, q, hc): its[i] = {'id': i, 'path': f'/b/Writer/{i}', 'media': {'tags': [], 'metadata': {'title': i, 'authorName': 'W', 'series': [{'name': W, 'sequence': q}], 'seriesName': f'{W} #{q}' if q else W}}}; A.RESULTS[f'a-lib_{i}'] = {'compare': {'Titel': [i, i, i], 'Reihe': ['', W, hc]}}
    for n, v in dict(LIBRARY_IDS=['a-lib'], EBOOK_LIBRARY_IDS=['e-lib'], RESULTS={}, MANUAL_FIELDS={}, CHANGES_FILE=str(log), DRY_RUN=False, abs_update=lambda i, k, t, up, *a, **x: wrote.append((i, up['series'][0]['sequence'])) or True).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(E, 'A', A, raising=False); monkeypatch.setattr(E, 'lib_series_names732', lambda l: {W.lower()}); monkeypatch.setattr(E, 'full', lambda i: json.loads(json.dumps(its[i]))); monkeypatch.setattr(E, 'left1900', lambda k, s, m, src: s); monkeypatch.setattr(E, 'left_alone915', lambda k: False)
    add('Illidan', '12', f'{W} #14'); add('Sylvanas', '14', f'{W} #14'); add('Arthas', '6', f'{W} #6'); add('Stormrage', None, f'{W} #12'); E.number_pass859('a-lib', list(its.values()), False, {}); assert wrote == []  # 14 is taken: nothing vanishes, 12 is not given twice


def test_star_wars_stays_without_a_number():
    for n in ('Star Wars', 'Star Wars Legends'): assert E.number_plan859([row(f'v{q}', '', [(n, str(q))], [(n, '')], ser=[(n, '')]) for q in range(1, 9)]) == {}


def test_prequels_and_catalogue_numbers():
    r = lambda q: E.raw_numbers2205([('a', [('The Hunger Games', q)], [('The Hunger Games', '')], [('The Hunger Games', '4')], None)]); assert r('0') == {} == r('0.5') and r('7')
    n = 'Star Trek'; st = [row(f'v{q}', '', [(n, str(q))], [(n, '')], ser=[(n, '')]) for q in (3, 12, 47, 60, 87)]; assert not E.counted2206(E.series_key732(n), st)
