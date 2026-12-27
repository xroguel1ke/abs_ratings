"""F2830 - F2841 (coordinator, 2026-12-27: five points about dramas, control set 15): a number belongs to one row, a kind of book is no title. The dramas are made up."""
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F, graphic_audio as G
from test_f1970_graphic_audio import GA, html_, item, prod, w  # noqa: F401
from test_f2660_final_check import ask, src

AU = 'Ada Quill'; CAST = 'Bea Row as Narrator and Cy Low as Tom'


def quiet(w): w.wrote.clear(); w.run(); return not w.wrote
def names(w, i): return [a['name'] for a in w.m(i)['authors']]


# ---- dramas
def test_f2830_a_letter_wrong_at_audible(w):
    w.map = [('n.html', 'Hill Row 2: The Necropolis Empire')]; w.pages['n.html'] = html_('Hill Row', 'The Necropolis Empire', AU, 'Mar 8, 2022', 5, CAST)
    w.prods = [prod('B1', 'The Nekropolis Empire [Dramatized Adaptation]', 509, (AU,), narrators=('Bea Row',), series=[{'title': 'Hill Row'}])]
    w.its['a'] = item('a', 'The Necropolis Empire', 509, (AU,), path=f'{AU}/Hill Row/02 - The Necropolis Empire (Dramatized Adaptation)', meta={'asin': 'B1'}); w.run()
    assert w.m('a')['title'] == 'The Necropolis Empire' and [(s['name'], s['sequence']) for s in w.m('a')['series']] == [('Hill Row', '2')] and quiet(w) and quiet(w)


def test_f2830_which_names():
    f = G.misspelt2830; assert f('nekropolis empire', {'necropolis empire'}) and not f('necropolis empire', {'necropolis empire'})
    assert not f('american craftsmen 1', {'american craftsmen 2'}) and not f('earth blood 1', {'earth blood'}) and not f('elantra', {'elantri'})


def three(w, forms, extra=()):
    w.map = [(f'v{i}.html', f'Hill Row {i}: Book {x}') for i, x in enumerate(('Ash', 'Birch', 'Cedar'), 1)]; w.prods = []
    for i, (x, a) in enumerate(zip(('Ash', 'Birch', 'Cedar'), forms), 1):
        w.pages[f'v{i}.html'] = html_('Hill Row', f'Book {x}', a, 'Mar 8, 2022', 5, CAST, isbn=f'978168508540{i}'); w.prods.append(prod(f'B{i}', f'Book {x} [Dramatized Adaptation]', 300 + 20 * i, (a,), narrators=('Bea Row',), series=[{'title': 'Hill Row', 'sequence': str(i)}]))
        w.its[f'v{i}'] = item(f'v{i}', f'Book {x}', 300 + 20 * i, (a,), path=f'{a}/Hill Row/0{i} - Book {x} (Dramatized Adaptation)', series=[('Hill Row', str(i))])


def test_f2831_one_spelling_of_a_person(w):
    three(w, ('R. S. Quill', 'R.S. Quill', 'R.S. Quill')); w.run(); assert [names(w, f'v{i}') for i in (1, 2, 3)] == [['R.S. Quill']] * 3 and quiet(w) and quiet(w)


def test_f2831_who_decides():
    f = lambda here, there, x: (G.note2831(here, there), G.one_spelling2831([x])[0])[1]
    assert f([['R.S. Q'], ['R. S. Q']], [], 'R.S. Q') == f([['R.S. Q'], ['R. S. Q']], [], 'R. S. Q')  # a tie: the same answer for both
    assert f([['R.S. Q'], ['R.S. Q'], ['R. S. Q']], [['R. S. Q']], 'R.S. Q') == 'R. S. Q'              # the other libraries first
    assert f([['R. S. Q']], [], 'R.S. Q') == 'R.S. Q' and f([['Bo Q'], ['Bo Q']], [], 'Al Q') == 'Al Q'; G.note2831([], [])


def lad(*g): return [{'ladder': [{'id': str(i), 'name': x} for i, x in enumerate(g)]}]


def test_f2832_one_volume_with_other_genres(w):
    three(w, (AU,) * 3); [w.pages.update({k: v.replace('Genre: Fantasy', 'Genre: Comics')}) for k, v in list(w.pages.items())]
    for p, g in zip(w.prods, (('Fantasy',), ('Literature & Fiction', 'Literary Fiction'), ('Fantasy',))): p['category_ladders'] = lad(*g)
    w.map.append(('v4.html', 'Hill Row 4: Book Dogwood')); w.pages['v4.html'] = w.pages['v1.html'].replace('Book Ash', 'Book Dogwood').replace('9781685085401', '9781685085409'); w.prods.append(prod('B4', 'Book Dogwood [Dramatized Adaptation]', 400, (AU,), narrators=('Bea Row',), series=[{'title': 'Hill Row', 'sequence': '4'}], category_ladders=lad('Fantasy')))
    w.its['v4'] = item('v4', 'Book Dogwood', 400, (AU,), path=f'{AU}/Hill Row/04 - Book Dogwood (Dramatized Adaptation)', series=[('Hill Row', '4')]); w.run()
    assert all(w.m(f'v{i}')['genres'][0] == 'Fantasy' for i in (1, 2, 3, 4)) and 'Literary Fiction' not in w.m('v2')['genres'] and quiet(w) and quiet(w)


def level(*own, **k):
    st = {'books': {f'k{i}': {'kind': 'ga', 'own_g': g, 'row': 'Hill Row', 'hit': {'key': f't{i}', 'pages': [{'authors': [AU]}]}, **k} for i, g in enumerate(own)}}; return G.level2832(st)


def test_f2832_the_rule():
    FA, DR, LI = 'Fantasy', 'Drama', 'Literary Fiction'
    assert level([FA], [LI], [FA], [DR, FA], [FA], [FA]) == {'k1': [FA], 'k3': [FA, DR]}
    assert level([FA], [LI], [FA]) == {} and level([FA], [FA], [DR], [LI], [LI]) == {} and level([FA], [FA], [FA]) == {} and level([FA], [LI], [FA], [FA], work={'title': 'x'}) == {}
    assert level(['Romance', FA], ['Romance', FA], [FA, 'Epic Fantasy'], [FA]) == {'k0': [FA, 'Romance'], 'k1': [FA, 'Romance']}  # the genre all have, none is added
    assert level([FA, DR], [FA, DR], [FA], [LI]) == {'k3': [FA]}


def test_f2833_its_own_text_names_the_company():
    p = {'asin': 'M', 'title': 'The Heroes: Against All', 'publisher_name': 'Marvel', 'publisher_summary': '<p>Text.</p><p>A GraphicAudio® Production.</p>', 'narrators': [{'name': 'Bea Row'}, {'name': 'full cast'}], 'authors': [{'name': AU}]}
    hit = {'kind': 'other', 'part': None, 'of': 1, 'pages': [], 'aud': [p], 'why': 'x'}; f = lambda **k: G.licensed2740({**hit, 'aud': [{**p, **k}]}, 'Ada/The Heroes {Full Cast}', {'pages': {}})
    assert f()['kind'] == 'ga' and f()['label']['title'] == 'Against All' and f(publisher_summary='A BBC drama')['kind'] == 'other' and f(title='The Heroes (1 of 2)')['kind'] == 'other'


# ---- rows
def fix(name, seq, best, title='X', au='Ann Author', **k): return E.series_fix732(title, [au], [(name, seq)] if isinstance(name, str) else name, {'author': {best: 5}}, {}, None, lang='english', **k)[0]


def test_f2834_another_cut_has_its_own_count():
    for n in ('The Long Wheel (Two Volume Edition)', 'The Long Wheel (2-Volume Editions)', 'The Long Wheel (Split Edition)', 'The Long Wheel (Omnibus)', 'The Long Wheel (in zwei Bänden)', 'The Long Wheel (geteilte Ausgabe)'): assert fix(n, '2.0', 'The Long Wheel') == [('The Long Wheel', '')], n
    assert fix('The Long Wheel (Full-Cast Editions)', '1', 'The Long Wheel') == [('The Long Wheel', '1')] and fix('The Long Wheel (5 Book Series)', '2', 'The Long Wheel') == [('The Long Wheel', '2')]
    assert fix('The Long Wheel (Two Volume Edition)', '2', 'The Long Wheel', folder='The Long Wheel', folder_no='2') == [('The Long Wheel', '2')]  # the folder of the row itself says so


def test_f2835_a_row_inside_the_other():
    M, S = 'The Memoirs of Sherwood Combs', 'Sherwood Combs'
    assert fix(M, '12.0', S, folder=M, folder_no='12') == [(S, ''), (M, '12')] and fix(M, '12', S) == [(S, '')] and fix([(S, ''), (M, '12')], None, S) is None
    assert fix(M, '12', S, folder=S, folder_no='12') == [(S, '12')] and fix(M, '', S) == [(S, '')]
    for n in ('Sherwood Combs 01 + 02', 'The Sherwood Combs Series', 'Adventures: Sherwood Combs'): assert fix(n, '1', S) == [(S, '1')], n


def test_f2836_file_and_audible_say_series():
    T = 'Die Unnahbaren und ich'; k = dict(t=T, lang='german', raw={'series': [(T, '')]}, ebook=True, folder={'t': T, 'no': '01', 'ser': T}); aud = src('audible', T, [(T, '1')])
    assert ask(out=[aud], **k)[0] == {'series': [(T, '1')]}
    assert not ask(out=[aud], **{**k, 'raw': {}})[0] and not ask(out=[], **k)[0] and not ask(out=[src('audible', T, [(T, '1')], au=('Bo Else',))], **k)[0] and not ask(out=[src('audible', T, [(T, '2')])], **k)[0] and not ask(out=[aud], **{**k, 'ebook': False})[0]


# ---- a kind of book is no title
def hc(t, sub=''): return {'id': 1, 'title': t, 'subtitle': sub, 'author_names': ['SuperNotes'], 'contributions': [{'author': {'name': 'SuperNotes'}}], 'ratings_count': 3}


def test_f2837_study_guide():
    f = lambda ours, h, pure=True: A.hc_acceptable([ours], ['SuperNotes'], h, 0.8, pure=pure)[0]
    assert not f('Study Guide', hc('Study Guide: Dungeon Carl by Matt Else', 'Dungeon Carl by Matt Else')) and not f('Study Guide', hc('Study Guide')) and not f('Zusammenfassung', hc('Zusammenfassung')) and f('Study Guide', hc('Study Guide'), pure=False)
    assert f('Study Guide: Dungeon Carl', hc('Study Guide: Dungeon Carl')) and f('Poems', hc('Poems')) and not f('Poems', hc('Poems: Second Series')) and f('The Companion Wolf', hc('The Companion Wolf'))


CASES = [
    (dict(t='Dirty uncle the chronicles of a family man turned comedian', out=[src('hardcover', 'Dirty uncle the chronicles of a family man turned comedian', sub='The Chronicles of a Family Man Turned Comedian')]), {'title': 'Dirty Uncle', 'subtitle': 'The Chronicles of a Family Man Turned Comedian'}),
    (dict(t='School of greatness A Real-World Guide to Living Bigger', out=[src('hardcover', 'School of greatness A Real-World Guide to Living Bigger', sub='A Real-World Guide to Living Bigger')]), {'title': 'School of greatness', 'subtitle': 'A Real-World Guide to Living Bigger'}),
    (dict(t='The Tiger Queens', sub='the Women of Genghis Khan'), {'subtitle': 'The Women of Genghis Khan'}), (dict(t='Zeit', lang='german', sub='eine Reise durch das Land'), {'subtitle': 'Eine Reise durch das Land'}),
    (dict(t='Cakes and Ale', sub='or The Skeleton in the Cupboard'), {}), (dict(t='X Y', sub='iPhone and I'), {}),
    (dict(t='Much Ado about Nothing', sub='Arden Performance Editions'), {'subtitle': ''}), (dict(t='Qualityland', sub='Dunkle Edition', lang='german'), {}), (dict(t='The Books of Earthsea', sub='The Complete Illustrated Edition'), {}),
]


@pytest.mark.parametrize('k, want', CASES)
def test_f2838_f2839_lines(k, want): assert ask(**k)[0] == want


def test_f2841_three_works_are_not_volume_one():
    t = 'The First Tale / The Lion Tale / The Horse Tale'; N = 'Chronicles of Nowhere (Chronological Order)'; k = dict(t=t, ser=[(N, '1')], out=[src('hardcover', t, [(N, '1.0')])], folder={'t': t, 'no': '01', 'ser': N})
    assert ask(**k)[0] == {'series': [(N, '')]} and not ask(**{**k, 'ser': [(N, '')], 'raw': {'series': [(N, '1')]}})[0]
    at = {'The First Tale': {'1'}, 'The Lion Tale': {'2'}, 'The Horse Tale': {'3'}}; assert ask(**k, places=lambda n, y: at.get(y, set()))[0] == {'series': [(N, '1-3')]}
    assert not ask(t='One / Two', ser=[(N, '1')])[0] and not ask(**{**k, 'ser': [(N, '1-3')]})[0]


def test_f2835_no_step_gives_the_number_back():
    M, S = 'The Memoirs of Sherwood Combs', 'Sherwood Combs'; f = lambda fo, hc, ser=S: E.number_plan859([('i', [(ser, '')], [], [(hc, '12')], ('12', fo))])
    assert f(M, M) == {} and f('The Night World', 'The Night World') == {'i': [(S, '12')]} and f(S, S) == {'i': [(S, '12')]}


def test_f2835_the_folders_row_that_hardcover_has_too():
    import time, types, abs_series as Q
    M, S = 'The Memoirs of Sherwood Combs', 'Sherwood Combs'
    def left(sp):
        r = {'id': 'i', 'lib': 'l', 'title': 'The Last Tale', 'tags': set(), 'added': time.time() * 1000, 'path': f'Ann/{M}/12 - The Last Tale', 'series': [{'name': S, 'sequence': None}, {'name': M, 'sequence': '12'}]}
        Q.drop_folder_only_series({'abs_update': lambda *a, **k: True, 'dry_run': False, 'audible_series_names': [S], 'new_book_days': 30, 'mod': types.SimpleNamespace(hc_facts=lambda k: {'sp': sp})}, [r]); return [x['name'] for x in r['series']]
    assert left([M, 12.0]) == [S, M] and left([M, 11.0]) == left(None) == [S]


def test_f2837_the_e_books_own_search():
    f = lambda t, sub='', ht="Study Guide: Carl's Day by Matt Else", **k: E.fit762({'title': t, 'subtitle': sub, 'language': 'English', 'series': []}, {'id': 1, 'title': ht, 'subtitle': '', 'authors': ['SuperNotes'], 'series': [], **k}, ['SuperNotes'])[0]
    assert not f('Study Guide') and f('Study Guide', "Carl's Day by Matt Else") and f("Study Guide: Carl's Day by Matt Else") and f('The Long Way', ht='The Long Way') and f('Poems', ht='Poems') and not f('Poems', ht='Poems: Second Series')


# ------------------------------------------------------------------------------------------------ F2842: an article the book's own sources do not have
def _wolf(monkeypatch, title='The Way of the Hill', own='Way of the Hill', took=2, main=26, ser='Hill Earth', no='1', main_ser=('Hill Earth', '1'), by='E.E. Quill', twin=False, mine=False):
    it = {'id': 'i', 'libraryId': 'eb', 'path': '/e/E.E. Quill/Hill Earth/01 - ' + title, 'media': {'tags': [], 'metadata': {'title': title, 'authors': [{'name': 'E.E. Quill'}], 'series': [{'name': ser, 'sequence': no}], 'language': 'English'}}}
    rec = lambda i, t, n, s=('Hill Earth', '1'), a='E.E. Quill': {'id': i, 'title': t, 'count': n, 'series': [s], 'authors': [a], 'subtitle': ''}
    wrote, asked = {}, []
    class Stop(Exception): pass
    monkeypatch.setattr(E, 'full', lambda i: it); monkeypatch.setattr(E, 'hc_match762', lambda *a: (rec(1, title, took), True, 'x')); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {'eb_i': {'title': title}} if mine else {})
    monkeypatch.setattr(A, 'yours981', lambda *a: False); monkeypatch.setitem(E._HCF760, 'failed', False); monkeypatch.setattr(E, 'hc_twin834', lambda *a: ('l', {}) if twin else None); monkeypatch.setattr(E, '_same_twin', lambda *a: (None, ''))
    monkeypatch.setattr(E, 'file_opf871', lambda it_, more=0: {'t': own}); monkeypatch.setattr(E, 'shelf762', lambda k, v: asked.append(v) or [rec(2, own.split(':')[0], main, main_ser, by), rec(3, 'Another Hill', 900)]); monkeypatch.setattr(E, 'hc_book759', lambda i: rec(i, own.split(':')[0], main))
    def stop(*a, **k): raise Stop
    monkeypatch.setattr(E, 'review758', stop); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, em, src, **kw: wrote.update(up) or True)
    with pytest.raises(Stop): E.hc_step('eb', 'i', {})
    return wrote.get('title'), len(asked)


def test_f2842_the_article_of_the_file_and_of_the_main_record(monkeypatch):
    f = lambda **k: _wolf(monkeypatch, **k)
    assert f() == ('Way of the Hill', 1) and f(own='Way of the Hill: Book One')[0] == 'Way of the Hill' and f(title='Way of the Hill', own='The Way of the Hill')[0] == 'The Way of the Hill'
    assert f(main=9)[0] is None and f(took=6)[0] is None and f(main_ser=('Hill Earth', '2'))[0] is None and f(by='Tom Else')[0] is None  # the file alone sorts by the title without its article
    assert f(own='The Way of the Hill') == (None, 0) and f(took=40) == (None, 0) and f(twin=True) == (None, 0) and f(mine=True) == (None, 0) and f(no='') == (None, 0) and f(own='') == (None, 0) and f(title='The Hill', own='Hill') == (None, 0)


# ------------------------------------------------------------------------------------------------ F2843: neither Hardcover nor Audible has the novel, Open Library does
OL = {'title': 'Inferno', 'author_name': ['Ada Quill'], 'publisher': ['Del Rey'], 'editions': {'docs': [{'title': 'Hill-Man', 'subtitle': 'Inferno'}]}}


def test_f2843_open_library_has_the_novel(w, monkeypatch):
    import test_f2739_licence_over as L
    monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setitem(A.HC_STATE, 'disabled', ''); known = {}; monkeypatch.setattr(E, '_SHELF762', known); monkeypatch.setattr(E, 'shelf762', lambda k, v: known.setdefault((k, tuple(v)), [])); monkeypatch.setattr(E, 'hc_ask760', lambda *a, **k: {'books': []})
    def run(*docs, title='Hill-Man: Inferno', down=()):
        w.discs = list(docs); w.down = list(down); L.fresh(w); L.drama(w, title, 'Hill-Man - Inferno [Dramatized Adaptation] {Full Cast}', genres=()); w.asked.clear(); w.run(); return w.m('a').get('publisher') or ''
    asked = lambda: len([a for a in w.asked if 'openlibrary' in a])
    assert run(OL) == 'GraphicAudio' and w.m('a')['title'] == 'Hill-Man: Inferno' and w.m('a')['subtitle'] == G.SUB and w.m('a')['publishedYear'] == '2005' and asked() == 1 and quiet(w) and quiet(w) and asked() == 1
    for bad in (dict(author_name=['Tom Else']), dict(publisher=['Del Rey', 'DC Comics']), dict(publisher=[]), dict(editions={'docs': [{'title': 'Hill-Man', 'subtitle': 'Inferno Returns'}]}), dict(editions={})): assert run({**OL, **bad}) == '', bad
    assert run() == '' and quiet(w) and asked() == 1  # 'nothing' is kept as well
    assert run(OL, down=['openlibrary']) == ''; w.down = []; G._RATE_AWAY.clear(); w.run(); assert w.m('a')['publisher'] == 'GraphicAudio'  # no answer: the next run asks again
