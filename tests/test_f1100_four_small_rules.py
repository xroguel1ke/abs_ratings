"""F1100-F1103: a digit is no missing letter, the author order of both editions, Hardcover's book for translations and story volumes, the genres of recordings Audible does not sell."""
import json
import abs_ratings as A
import abs_series as S
import ebook_meta as E
import main_fields as MF
from test_f924_main_fields import AU, EB, lib  # noqa: F401 (the small library)


# ------------------------------------------------------------------------------------------------ F1100
def test_f1100_a_digit_is_no_missing_letter():
    r = A.title_word_repair
    assert r('Leviathan', 'Leviathan1') == 'Leviathan' and r('Jobless Reincarnatio, Vol. 18', 'Jobless Reincarnation, Vol. 18') == 'Jobless Reincarnation, Vol. 18'
    assert all(r(t, t) == t for t in ('Mickey7', 'Catch-22', 'Fahrenheit 451', '1Q84', 'NOS4A2'))


def hc(lib, key, i, t): A.HC_CACHE[key] = {'id': i, 't': t}


def test_f1100_spelling_in_the_import_run(lib):
    a = lib.add(AU, 'a', 'CATCH-22', ['Joseph Heller']); hc(lib, a, 1, 'Catch-22')
    b = lib.add(AU, 'b', 'Infernal Battalion', ['Django Wexler']); lib.add(EB, 'e', 'The Infernal Battalion', ['Django Wexler']); hc(lib, b, 2, 'The Infernal Battalion')
    c = lib.add(AU, 'c', 'First King of Shannara', ['Terry Brooks']); d = lib.add(EB, 'd', 'First King of Shannara', ['Terry Brooks']); hc(lib, c, 3, 'The First King of Shannara'); hc(lib, d, 3, 'The First King of Shannara')  # Hardcover alone
    n = lib.add(AU, 'n', 'NOS4A2', ['Joe Hill']); hc(lib, n, 4, 'NOS4A2')
    assert lib.run(only={'a', 'b', 'c', 'n'}) == [(a, 'title', 'Catch-22'), (b, 'title', 'The Infernal Battalion')] and lib.run() == []


# ------------------------------------------------------------------------------------------------ F1101
TWO = ['Mark Greaney', 'Tom Clancy']


def test_f1101_the_order_of_the_other_volumes(lib):
    a = lib.add(AU, 'a', 'Threat Vector', TWO, [('Jack Ryan', '13')], asin='B0A', aud={'authors_raw': TWO}); A.RESULTS[a]['compare']['Autor'] = [', '.join(TWO)] * 3
    lib.add(EB, 'e', 'Threat Vector', TWO[::-1], [('Jack Ryan', '13')]); lib.add(AU, 'l', 'Locked On', TWO[::-1], [('Jack Ryan', '12')])
    assert lib.run() == []  # one other volume proves nothing yet, but it speaks against Hardcover and Audible
    lib.add(EB, 'c', 'Command Authority', TWO[::-1], [('Jack Ryan', '14')]); assert lib.run() == [(a, 'authors', TWO[::-1])] and lib.run() == []
    d = json.loads(json.dumps(MF.STATE)); MF.STATE.clear(); MF.STATE.update(d); lib.out.clear()
    assert MF.order_kept1101(A, a, 'Threat Vector', TWO[::-1]) and not MF.order_kept1101(A, a, 'Another', TWO[::-1]) and not MF.order_kept1101(A, a, 'Threat Vector', TWO)
    assert not A.abs_author_order('a', a, 'Threat Vector', TWO[::-1], TWO, 'author_order') and lib.out == []  # the book step: Audible's first author first
    A.abs_update('a', a, 'Threat Vector', {'authors': [{'name': x} for x in TWO]}, lib.md(a), 'audible_meta'); assert lib.out == []
    assert A.abs_author_order('a', a, 'Threat Vector', TWO[::-1], TWO, 'applied:x')  # your own order


def test_f1101_volumes_that_do_not_agree(lib):
    s = lambda q: [('Jack Ryan', q)]; lib.add(AU, 'a', 'Threat Vector', TWO, s('13')); lib.add(EB, 'e', 'Threat Vector', TWO[::-1], s('13'))
    lib.add(AU, 'l', 'Locked On', TWO[::-1], s('12')); lib.add(AU, 'c', 'Command Authority', TWO, s('14')); lib.add(AU, 'f', 'Full Force', [*TWO[::-1], 'A Third'], s('15'))
    assert lib.run() == []


def test_f1101_hardcover_and_a_second_source(lib):
    g = ['Annie Barrows', 'Mary Ann Shaffer']; a = lib.add(AU, 'a', 'Guernsey', g, asin='B0A', aud={'authors_raw': g}); e = lib.add(EB, 'e', 'Guernsey', g[::-1]); A.RESULTS[a]['compare']['Autor'] = [g[0], ', '.join(g), ', '.join(g[::-1])]
    assert lib.run() == []  # Hardcover alone
    open(A.os.path.join(A.SCRIPT_DIR, E.OPF_FILE871), 'w').write(json.dumps({'e': {'t': 'Guernsey', 'a': ['Mary Ann Shaffer; Annie Barrows']}}))
    assert lib.run() == [(a, 'authors', g[::-1])] and lib.run() == []
    A.RESULTS[a]['compare']['Autor'][2] = ', '.join(g); lib.md(a)['authors'] = [{'name': x} for x in g]; lib.sync('a'); MF.STATE.clear()
    os_ = A.os.path.join(A.SCRIPT_DIR, E.OPF_FILE871); open(os_, 'w').write('{}'); assert lib.run() == []  # review: Hardcover and Audible are one source ('Threat Vector': both have the wrong one first)


def test_f1101_review_volumes_not_titles(lib):
    s = lambda q: [('Jack Ryan', q)]; lib.add(AU, 'a', 'Threat Vector', TWO, s('13')); lib.add(EB, 'e', 'Threat Vector', TWO[::-1], s('13'))
    lib.add(AU, 'l', 'Locked On', TWO[::-1], s('12')); lib.add(EB, 'g', 'Ziel erfasst', TWO[::-1], s('12')); lib.add(EB, 'h', 'Gefahrenzone', TWO[::-1], s('13'))
    assert lib.run() == []  # one other volume, twice, and this one in German


def test_f1101_review_no_third_order(lib):
    x, y, z = 'Ann Ash', 'Bob Birch', 'Cyd Cedar'; s = lambda q: [('Trees', q)]
    lib.add(AU, 'a', 'Three', [x, y, z], s('3')); lib.add(EB, 'e', 'Three', [y, x, z], s('3')); lib.add(AU, 'b', 'One', [z, y, x], s('1')); lib.add(AU, 'c', 'Two', [z, y, x], s('2'))
    assert lib.run() == []


def test_f1101_both_editions_alike_are_left(lib):
    k = ['Peter Straub', 'Stephen King']
    for l, i in ((AU, 'a'), (EB, 'e')): A.RESULTS.setdefault(lib.add(l, i, 'The Talisman', k), {}).setdefault('compare', {})['Autor'] = ['', '', 'Stephen King, Peter Straub']
    assert lib.run() == []


# ------------------------------------------------------------------------------------------------ F1102
def test_f1102_stories_of_the_own_series():
    f = lambda t, h, s='Fae & Alchemy': A.stories_title1102([t], {'title': h}, [(s, None)]); T = 'Missives from the Deep'
    assert f(f'{T}: Stories from Fae & Alchemy', T) and f(f'{T}: A Collection of Stories from the World of Fae & Alchemy', T)
    assert not f(f'{T}: Stories from Elsewhere', T) and not f(f'{T}: Fae & Alchemy, Book 2', T) and not f(f'{T}: Stories from Fae & Alchemy', 'Missives') and not f('Fae & Alchemy: Stories from Fae & Alchemy', 'Fae & Alchemy')
    assert f(f'{T}: Stories from Fae & Alchemy', T, 'The Fae & Alchemy Series')
    b = lambda a: {'id': 1, 'title': T, 'subtitle': None, 'alternative_titles': [], 'contributions': [{'author': {'name': a}}], 'cached_contributors': [{'author': {'name': a}}]}
    old = {k: A.HC_CTX.get(k) for k in ('lang', 'title', 'ebook')}; A.HC_CTX.update(lang='English', title=f'{T}: Stories from Fae & Alchemy', ebook=None)
    try: assert [A.hc_acceptable([f'{T}: Stories from Fae & Alchemy'], ['Callie Hart'], b(a), 0.85, [('Fae & Alchemy', None)], pure=True)[0] for a in ('Callie Hart', 'Bo Ray')] == [True, False]
    finally: A.HC_CTX.update(old)


def test_f1102_a_translation_is_searched_again_when_its_neighbours_change(lib, monkeypatch):
    s = 'Die Henkerstochter-Saga'
    def vol(i, t, q, h=None, lang='German'):
        k = lib.add(EB, i, t, ['Oliver Pötzsch'], [(s, q)]); lib.md(k)['language'] = lang
        if h: A.HC_CACHE[k] = {'id': h}
    vol('b', 'Der schwarze Mönch', '2', 20); vol('e', 'Der Teufel von Bamberg', '5'); vol('i', 'Die Schwarze Madonna', '9', 20); vol('x', 'Das Vermächtnis', '10'); vol('y', 'The Play of Death', '6', lang='English')
    st = {i: {'t': 1} for i in 'beixy'}
    def due(): monkeypatch.setitem(E._CTX759, 'sib', E.sib_index762(lib.list(EB))); return [(it['id'], n) for _, it, n in E.series_due1102(lib.list(EB), st)]
    assert due() == [('e', 'F2507|2:20|9:20')]  # 10 has nothing behind it
    st['e']['nb'] = ['F2507|2:20|9:20']; assert due() == []
    A.HC_CACHE.pop(f'{EB}_i'); assert due() == []  # nothing after it now
    vol('g', 'Der Rat der Zwölf', '7', 70); assert due() == [('e', 'F2507|2:20|7:70')]
    st['e']['nb'] = ['F2507|2:20|9:20', 'F2507|2:20|7:70']; assert due() == []; vol('i', 'Die Schwarze Madonna', '9', 20); lib.md(f'{EB}_g')['seriesName'] = ''; assert due() == []  # review: back to an earlier answer - not asked again
    A.HC_CACHE[f'{EB}_e'] = {'id': 50}; st['e'].pop('nb'); assert due() == []


# ------------------------------------------------------------------------------------------------ F1103
def norm(monkeypatch, genres, nf, ladders=None, series=()):
    out = []; r = [{'id': 'a', 'lib': 'l', 'title': 'T', 'genres': genres, 'tags': set(), 'language': 'English', 'series': [{'name': n} for n in series]}]
    S.normalize_genres({'abs_update': lambda i, k, t, u, o, s: out.append(u['genres']) or True, 'dry_run': False, 'genre_max': 6, 'audible_genres': [], 'genre_ladders': {'l_a': ladders} if ladders else {}, 'library_nf': lambda l: nf}, r)
    return out[0] if out else genres


def test_f1103_history_without_audible(monkeypatch):
    assert norm(monkeypatch, ['History', 'War'], True) == ['History', 'War'] and norm(monkeypatch, ['History', 'War'], False) == ['War']
    assert norm(monkeypatch, ['History', 'War'], True, [['Computers & Technology', 'History & Culture', 'History']]) == ['War']  # F646 where Audible has categories


def test_f1103_review_unknown_library_keeps_history(monkeypatch):
    src = open(A.__file__, encoding='utf-8').read(); assert "'library_nf': lambda l_: not library_fiction756(l_)" in src
    monkeypatch.setattr(A, '_LIB_NF756', {'nf': True, 'fic': False, '_loaded': True}); assert [not A.library_fiction756(x) for x in ('nf', 'fic', 'unknown')] == [True, False, True]
    assert [A.library_nonfiction1103(x) for x in ('nf', 'fic', 'unknown')] == [True, False, False]  # nothing is ADDED where the kind is unknown


def test_f1103_the_series_name_is_no_genre(monkeypatch):
    assert norm(monkeypatch, ['Star Wars Canon', 'Space Opera'], False, series=['Star Wars']) == ['Science Fiction', 'Space Opera'] == norm(monkeypatch, ['Star Wars Legends Series', 'Space Opera'], False, series=['Star Wars Legends'])  # F2639: Star Wars is Science Fiction first
    f = S.series_as_genre1103
    assert not f('Fantasy', ['Fantasy']) and not f('Space Opera', ['Space Opera']) and not f('Star Wars Canon', ['Dune']) and not f('Series', ['Series']) and not f("Children's Books", ["Children's"]) and not f('Fantasy Books', ['Fantasy'])


def test_f1103_what_the_ebook_still_has(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'GENRE_LADDERS', {'nf_l': [['History', 'Europe']]}); monkeypatch.setattr(A, '_LIB_NF756', {'nf': True, 'fic': False, '_loaded': True})
    f = lambda eb, au, key='nf_a', drop=(): E.lost_genres1103({'genres': eb}, {'genres': au}, key, {}, set(drop)); K = "Children's Audiobooks"
    assert f(['History', 'War'], ['War']) == ['History', 'War'] and f(['History', 'War'], ['War'], 'fic_a') is None and f(['History'], ['War'], 'nf_l') is None and f(['History'], ['War'], drop=['history']) is None
    assert f(['Classics', "Children's Books", 'Animal Fiction'], ['Classics', 'Animal Fiction'], 'fic_a') == ['Classics', K, 'Animal Fiction'] and f(["Children's Books"], [K], 'fic_a') is None and f(["Children's Books"], ['LitRPG'], 'fic_a') is None
    assert f(['Politics', 'War'], ['War']) is None  # only these two
    monkeypatch.setattr(A, 'GENRE_SERIES_DROPS', {'fic_b': ['childrensaudiobooks']}); assert 'genres' not in E.plan812({'title': 'T', 'genres': ["Children's Books", 'Classics']}, {'title': 'T', 'genres': ['Classics'], 'language': 'English', 'description': 'x' * 120}, [], 'fic_b')  # review: taken off by the series check
    md = lambda g, d: {'title': 'T', 'genres': g, 'language': 'English', 'description': d}; monkeypatch.setattr(A, 'known_genre_keys', lambda: {'classics'}); monkeypatch.setattr(A, 'USER_DROPS', {})
    assert E.plan812(md(['Classics', "Children's Books"], ''), md(['Audiobook'], 'x' * 120), [], 'fic_a')['genres'] == ['Classics', K]


def test_no_biographical_fiction_in_a_non_fiction_library(monkeypatch):
    """F1108: 'My Bondage and My Freedom'; a novel keeps it, an unknown library too."""
    import abs_ratings as A
    monkeypatch.setattr(A, '_LIB_NF756', {'nf': True, 'f': False, '_loaded': True})
    assert [A.genre_blocked756('Biographical Fiction', l) for l in ('nf', 'f', 'other')] == [True, False, False]
    assert not A.genre_blocked756('Literary Fiction', 'nf') and not A.genre_blocked756('Biographies & Memoirs', 'nf')
