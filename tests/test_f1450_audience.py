"""F1450 - F1454: "Children's Audiobooks" / Young Adult on books that are not for them ('Iron Fist' and 'Solo Command', 2026-12-24)."""
import abs_ratings as A
import abs_series as S
import ebook_meta as E
import pytest

E.A = A
KID, TEEN = "Children's Audiobooks", 'Teen & Young Adult'
SF = [['Science Fiction & Fantasy', 'Science Fiction', 'Adventure'], ['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera']]
SOLO = [[KID, 'Action & Adventure']] + SF
K = [[KID, 'Science Fiction & Fantasy', 'Fantasy & Magic']]
Y = [[TEEN, 'Science Fiction & Fantasy', 'Fantasy']]
BARE = [[KID, 'Literature & Fiction'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']]
OLD = [[KID, 'Literature & Fiction', 'Classics'], ['Literature & Fiction', 'Classics'], ['Literature & Fiction', 'Genre Fiction', 'Literary Fiction'], ['Literature & Fiction', 'Genre Fiction', 'Sea Stories']]
kid, teen = {'childrensaudiobooks'}, {'youngadult'}
off = S.audience_off1450
SHIPPED = S.AUDIBLE_NAMED1451


@pytest.fixture
def named_stays(monkeypatch): monkeypatch.setattr(S, 'AUDIBLE_NAMED1451', False)   # the answer of 2026-12-08: what Audible names stays


@pytest.mark.parametrize('own, others, votes, wide, want', [
    # F1451 teens AND children: (a) three teen shelves for each children's one
    (Y * 3 + K, [], [['Young Adult', 2]], (), kid), (Y * 3 + K, [], None, (), set()), (Y * 3 + K, [], [['Young Adult', 1], ['Teen', 1]], (), set()), (Y * 4 + K, [K, Y], [['Young Adult', 2], ['Juvenile Fiction', 2]], (), kid),   # Seraphina, Brisingr
    (Y * 3 + K, [K, K, Y], None, (), set()), (Y * 3 + K, [], [['Young Adult', 2], ['Children', 3]], (), set()),    # a series for children; the readers say children
    (Y * 2 + K, [], [['Young Adult', 2], ['Teen & Young Adult', 1]], (), set()),       # The Rithmatist: 2 : 1 is no proof, nor are three votes
    (Y * 4 + K * 2, [Y * 3] * 2, [['Fantasy', 3], ['Young Adult', 2]], (), set()),     # Akata Witch: 4 : 2, two volumes, two readers
    (Y + K, [], None, (), set()), (Y * 2 + K * 2, [Y], [['Young Adult', 1]], (), set()),    # one against one; Shadow Scale
    # (b) three or more other volumes are for teens
    (Y * 3 + K * 4, [Y * 2, Y * 4 + K, Y * 5 + K * 2, Y * 3], None, (), kid),          # The Hunger Games
    (Y + K * 3, [Y] * 6 + [Y * 3 + K], [['Juvenile Fiction', 1], ['Young Adult', 1]], (), kid),
    (Y * 4 + K * 3, [Y * 3, Y * 3 + K * 3, Y * 4 + K * 2], [['Young Adult', 3]], (), set()),      # Unwholly: one of three is filed under both alike
    (Y * 2 + K * 2, [Y] * 2, None, (), set()), (Y + K * 3, [K, Y, Y, Y][:3], None, (), set()), (Y * 2 + K * 2, [Y] * 3 + [[]] * 2, None, (), kid),   # volumes without shelves are no witnesses
    # (c) four readers with one word
    (Y * 3 + K * 2, [], [['Historical Fiction', 13], ['Young Adult', 7]], (), kid),    # The Book Thief
    (Y * 2 + K * 2, [Y * 2 + K, Y + K], [['Young Adult', 4], ['Juvenile Fiction', 1]], (), kid), (Y * 2 + K * 2, [], [['Young Adult', 4], ['Children', 2]], (), set()),   # Winter
    (Y + K * 3, [], [['Young Adult', 6]], (), set()),                                  # Gathering Blue: more shelves for children
    (Y * 2 + K + SF, [K] * 6, [['Young Adult', 19], ['Middle Grade', 5], ["Children's audiobooks", 6]], (), set()),   # Harry Potter 3 in German
    # F1452 one children's shelf beside adult ones
    (SOLO, [SF] * 4, None, (), kid), (SOLO, [SF] * 3, None, [SF] * 4, kid),    # Solo Command: three by Allston, four by Stackpole
    (SOLO, [SF] * 3, None, (), set()), (SOLO, [SF] * 3 + [[]] * 5, None, (), set()), (SOLO, [SF] * 9 + [K], None, (), set()), (SOLO, [SF] * 9, None, [K], set()), (SOLO, [SF] * 9, [['Juvenile Fiction', 1]], (), set()),
    (SOLO, [SF] * 2 + [Y] * 2, None, (), set()),            # half of the witnesses are for teens
    (BARE, [BARE] * 3 + [Y + SF] * 9, None, (), kid),      # Mushoku Tensei: the bare shelf of the others says nothing (F316)
    (K, [SF] * 9, None, (), set()), (K * 2 + SF, [SF] * 9, None, (), set()),   # The Zero Blessing, 'A Test of Courage': only / mostly for children
    ([[KID, 'Growing Up & Facts of Life']] + SF, [SF] * 9, None, (), set()),
    # the readers' silence alone is no proof (F1453 was taken out)
    (OLD, [], [['Classics', 11], ['Fiction', 9]], (), set()), (OLD, [], [['Classics', 90]], (), set()),
    # Young Adult Audible names for this very product stays (F626: 'The Vexed Generation')
    (Y + SF, [SF] * 9, None, (), set()), (SF, [SF] * 9, None, (), set()),
    # F1454 no ladders of its own
    ([], [SF] * 3, None, (), kid | teen), (None, [SF] * 2, None, [SF] * 9, set()), ([], [SF] * 3 + [Y], None, (), kid), ([], [SF] * 3 + [K], None, (), teen),
    ([], [SF] * 19, [['Fantasy', 4], ['Young Adult', 1]], (), kid), ([], [[], None, SF, SF], None, (), set()),   # volumes without ladders (an outage) are no proof
])
def test_audience_off(own, others, votes, wide, want):
    assert off(own, others, votes, wide) == want


def rec(i, title, seq, genres, author='Aaron Allston', tags=(), series='Star Wars Legends: X-Wing'):
    return {'id': str(i), 'lib': 'L', 'title': title, 'authors': [author], 'genres': list(genres), 'tags': set(tags), 'series': [{'name': series, 'sequence': seq}, {'name': 'Star Wars Legends', 'sequence': None}], 'added': 0, 'year': '1998'}


def xwing(solo=(), iron=("Children's Audiobooks",), **kw):
    r = [rec(i, f'V{i}', str(i), ['Science Fiction', 'Space Opera'], 'Aaron Allston' if i > 4 else 'Michael A. Stackpole') for i in (1, 2, 3, 4, 5, 8, 9)]
    r += [rec(7, 'Solo Command', '7', ['Science Fiction', "Children's Audiobooks", 'Space Opera'], tags=solo, **kw), rec(6, 'Iron Fist', '6', ['Science Fiction', 'Space Opera', *iron])]
    return r, {f'L_{i}': SF for i in (1, 2, 3, 4, 5, 8, 9)} | {'L_7': SOLO}


def fill(r, lads, drops=None, **ctx):
    out = []; c = {'abs_update': lambda i, k, t, up, old, src: out.append((t, up['genres'])) or True, 'dry_run': False, 'genre_max': 6, 'genre_ladders': lads, 'genre_series_drops': {} if drops is None else drops, **ctx}
    S.series_genre_fill(c, r); return out


def test_stock_and_second_run():
    r, L = xwing(); d = {}
    assert sorted(fill(r, L, d)) == [('Iron Fist', ['Science Fiction', 'Space Opera']), ('Solo Command', ['Science Fiction', 'Space Opera'])]
    assert d['aud1450|L_7'] == ['childrensaudiobooks'] and 'childrensaudiobooks' in d['L_7'] and 'childrensaudiobooks' in d['aud1450|L_6']
    assert fill(r, L, d) == []


def test_locks_decisions_and_your_own_values_win():
    r, L = xwing(solo=['lock_genres']); assert 'Solo Command' not in dict(fill(r, L))
    r, L = xwing(); d = {}; assert 'Solo Command' not in dict(fill(r, L, d, decisions={'outlier|L|7|childrensaudiobooks': {'action': 'keep'}})) and 'aud1450|L_7' not in d
    mod = type('M', (), {'MANUAL_FIELDS': {'L_7': {'genres': {'value': 'x'}}}, 'yours981': staticmethod(lambda k, f, v: k == 'L_6')})
    r, L = xwing(); assert fill(r, L, mod=mod) == []


def test_never_the_only_genre():
    r, L = xwing(); r[-1]['genres'] = ["Children's Audiobooks"]; r[-1]['tags'] = set(); d = {}
    fill(r, L, d); assert r[-1]['genres']


def test_an_audience_is_not_lent_by_one_volume():
    """'Iron Fist' had only 'Star Wars Audiobook': everything came from one volume."""
    r = [rec(1, 'A', '1', ['Science Fiction', 'Young Adult']), rec(2, 'B', '2', ['Science Fiction']), rec(3, 'C', '3', ['Science Fiction']), rec(4, 'D', '4', ['Audiobook'])]
    fill(r, {}); assert r[3]['genres'] == ['Science Fiction']
    r = [rec(i, 'A', str(i), ['Science Fiction', 'Young Adult']) for i in (1, 2, 3)] + [rec(4, 'D', '4', ['Audiobook'])]
    fill(r, {}); assert r[3]['genres'] == ['Science Fiction', 'Young Adult']


@pytest.fixture
def lib(monkeypatch):
    out, its = [], {}
    def mk(i, title, genres, series='', path='', tags=(), l_='eb'):
        its[i] = {'id': i, 'path': path, 'media': {'tags': list(tags), 'metadata': {'title': title, 'authorName': 'Aaron Allston', 'seriesName': series, 'genres': list(genres), 'language': 'English'}}}; return (l_, its[i])
    monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['eb']); monkeypatch.setattr(A, 'LIBRARY_IDS', ['au']); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'genre_blocked756', lambda g, l: False)
    for n in ('MANUAL_FIELDS', 'USER_DROPS', 'HC_CACHE', 'GENRE_SERIES_DROPS', 'GENRE_LADDERS'): monkeypatch.setattr(A, n, {})
    monkeypatch.setattr(E, 'full', lambda i: its[i]); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None); monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(E, '_SER_GENRES761', {}); monkeypatch.setattr(E, '_AUD1450', {})
    au = [mk(f'a{i}', f'V{i}', ['Science Fiction'], f'Star Wars Legends: X-Wing #{i}', l_='au')[1] for i in (5, 8, 9, 10)]; A.GENRE_LADDERS.update({f'au_a{i}': SF for i in (5, 8, 9, 10)})
    monkeypatch.setattr(E, 'items', lambda l: au if l == 'au' else [])
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **kw: out.append((i, up['genres'], src)) or its[i]['media']['metadata'].update(genres=up['genres']) or True)
    return mk, out


def test_ebook_follows_its_audiobook(lib):
    mk, out = lib; P = '/data/media/books/ebooks/Aaron Allston/X/07 - Solo Command'
    E._AUDIO_BY750[('__folder__', E.folder_key739(P))] = ('au', {'id': 's', 'path': P, 'media': {'metadata': {'title': 'Solo Command', 'language': 'English', 'genres': ['Science Fiction']}}})
    A.GENRE_SERIES_DROPS['aud1450|au_s'] = ['childrensaudiobooks']; g = ['Science Fiction', "Children's Books", 'Space Opera']
    b = [mk('1', 'Solo Command', g, path=P), mk('2', 'Solo Command', g, path=P, tags=['lock_genres'])]
    E.genre_pass985(b, False, {}); assert out == [('1', ['Science Fiction', 'Space Opera'], 'ebook_genres985')]
    out.clear(); E.genre_pass985(b, False, {}); assert out == []


def test_ebook_without_an_audiobook(lib):
    """Volume 20 of 'How a Realist Hero Rebuilt the Kingdom' was Young Adult, none of the 16 audiobooks is; a vote of the readers keeps it."""
    mk, out = lib; s = 'Star Wars Legends: X-Wing #'; g = ['Science Fiction', 'Young Adult']
    A.HC_CACHE['eb_2'] = {'id': 5, 'gva': [['Young Adult', 1]]}
    E.genre_pass985([mk('1', 'N', g, s + '20'), mk('2', 'M', g, s + '21'), mk('3', 'O', g, 'Other #3'), mk('4', 'P', ['Young Adult'], s + '22')], False, {})
    assert out == [('1', ['Science Fiction'], 'ebook_genres985')]


def test_a_new_audiobook_is_judged_before_the_write(lib, monkeypatch):
    now = lambda own, s='7': E.audience_now1450('au_new', own, [('Star Wars Legends: X-Wing', s)], ['Aaron Allston'])
    assert now(SOLO) == kid and now(SOLO, None) == set() and now(K) == now(SF) == set()
    assert "Children's Audiobooks" not in S.rebuild_genres([], SOLO, 6, now(SOLO)) and "Children's Audiobooks" in S.rebuild_genres([], SOLO, 6, set())
    monkeypatch.setattr(E, '_AUD1450', {}); monkeypatch.setattr(E, 'items', lambda l: 1 / 0); assert now(SOLO) == set()   # ABS did not answer: no proof


def test_the_book_step_itself(monkeypatch):
    """The real book step (process_queue, DRY_RUN, as in r116): 'Solo Command' at its first run, with and without the other volumes in the library; the mark of a time without Audible's shelves (F1454) does not hold back what Audible says now."""
    import test_behaviour_r116 as R
    monkeypatch.setattr(A, 'LIBRARY_IDS', [R.LIB]); monkeypatch.setattr(E, '_AUD1450', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None); monkeypatch.setattr(A, 'GENRE_SERIES_DROPS', {}); monkeypatch.setattr(A, 'GENRE_LADDERS', {})
    au = [{'id': f'x{i}', 'media': {'metadata': {'title': f'V{i}', 'authorName': 'Aaron Allston', 'seriesName': f'X-Wing #{i}'}}} for i in (5, 8, 9, 10)]; monkeypatch.setattr(E, 'items', lambda l: au)
    def run(lads, asin, title):
        p = dict(R._product(asin, title, ['Marc Thompson'], author='Aaron Allston'), series=[{'title': 'X-Wing', 'sequence': '7', 'asin': 'B0SERIES01'}], category_ladders=[{'root': 'Genres', 'ladder': [{'name': n} for n in l_]} for l_ in lads])
        return [u['genres'] for _, u in R.run_book(title, ['Marc Thompson'], p, author='Aaron Allston') if 'genres' in u]
    g = run(SOLO, 'B0SOLO0001', 'Solo Command'); assert g and "Children's Audiobooks" in g[-1]      # nothing known about the others: no proof
    A.GENRE_LADDERS.update({f'{R.LIB}_x{i}': SF for i in (5, 8, 9, 10)})
    g = run(SOLO, 'B0SOLO0002', 'Solo Command'); assert g and not any("Children's Audiobooks" in x for x in g) and 'Science Fiction' in g[-1]
    A.GENRE_SERIES_DROPS.update({f'{R.LIB}_r116-{R._N[0] + 1}': ['youngadult'], f'aud1450|{R.LIB}_r116-{R._N[0] + 1}': ['youngadult']})
    g = run(Y + SF, 'B0SOLO0003', 'Solo Command'); assert g and 'Young Adult' in g[-1]


# ---------------------------------------------------------------- review 2026-12-24: with the switch off (F626 as before: what Audible names for this product stays), and what holds with both
def test_the_switch_is_on(): assert SHIPPED is True   # user 2026-12-24: only where the script proves it alone


def test_switch_off_nothing_audible_names_goes(named_stays, lib):
    for own, others, votes in ((Y * 3 + K, [], None), (Y * 3 + K * 4, [Y] * 4, None), (SOLO, [SF] * 9, None)): assert off(own, others, votes) == set()
    assert E.audience_now1450('au_new', SOLO, [('Star Wars Legends: X-Wing', '7')], ['Aaron Allston'], lambda: 1 / 0) == set() and not E._AUD1450   # neither the votes nor the listing are read


def test_iron_fist_loses_it_and_solo_command_keeps_it(named_stays):
    """One children's shelf beside two for adults on 'Solo Command' is no word about 'Iron Fist'; three silent volumes for each such one."""
    r, L = xwing(); d = {}
    assert fill(r, L, d) == [('Iron Fist', ['Science Fiction', 'Space Opera'])] and "Children's Audiobooks" in next(x for x in r if x['title'] == 'Solo Command')['genres']
    assert 'aud1450|L_6' in d and 'aud1450|L_7' not in d and fill(r, L, d) == []
    assert off([], [SF] * 3 + [SOLO]) == kid | teen and off([], [SF] * 2 + [SOLO]) == teen and off([], [SF] * 4 + [SOLO] * 2) == teen and off([], [SF] * 9 + [K]) == teen
    assert off([], [SF] * 9 + [[[KID, 'Action & Adventure'], SF[0]]]) == teen   # one for children, one for adults: it speaks


def test_most_volumes_unknown_or_a_series_for_the_young(named_stays):
    assert off([], [SF] * 3 + [[]] * 3) == kid | teen and off([], [SF] * 3 + [[]] * 4) == set()
    assert off([], [K] * 15 + [SF]) == set() and off([], [K] * 2 + [SF] * 3) == set()          # 'High Rhulain' (Young Adult) in 'Redwall'
    assert off([], [SF] * 4, None, [SF, K]) == teen                                             # another writer's volume of the same series is for children


def test_a_volume_in_two_series(named_stays):
    """'The Wee Free Men' is Discworld 30 and Tiffany Aching 1: the novels for adults say nothing about the small series, whose volumes have no shelves here."""
    r = [rec(i, f'D{i}', str(i), ['Fantasy'], 'Terry Pratchett', series='Discworld') for i in range(1, 6)] + [rec(i, f'T{i}', str(i), ['Fantasy', 'Young Adult'], 'Terry Pratchett', series='Discworld') for i in (30, 32)]
    for x, q in zip(r[5:], '12'): x['series'][1] = {'name': 'Tiffany Aching', 'sequence': q}
    L = {f'L_{i}': SF for i in range(1, 6)}; fill(r, L); assert all('Young Adult' in x['genres'] for x in r[5:])
    r[5]['series'].pop(); r[6]['series'].pop(); fill(r, L); assert not any('Young Adult' in x['genres'] for x in r[5:])


def test_another_edition_of_the_volume_speaks(named_stays, lib):
    r, L = xwing(); r.append(rec(66, 'Iron Fist', '6', ['Science Fiction'], tags=['lock_all'])); L['L_66'] = K
    assert 'Iron Fist' not in dict(fill(r, L)) or "Children's Audiobooks" in dict(fill(r, L))['Iron Fist']
    A.GENRE_LADDERS['au_a5'] = K; assert E.audience_now1450('eb_1', [], [('Star Wars Legends: X-Wing', '5')], ['Aaron Allston']) == teen


def test_a_mark_never_holds_back_what_audible_names(named_stays):
    """The mark is made by the series task; the shelves of the book may come (ASIN added, book replaced) in a run without it, and marks of a run with the switch on may be left."""
    d = {'k': ['childrensaudiobooks', 'youngadult', 'classics'], 'aud1450|k': ['childrensaudiobooks', 'youngadult']}
    assert S.audience_marks1450(d, 'k', None) == S.audience_marks1450(d, 'k', []) == S.audience_marks1450(d, 'k', SF) == kid | teen
    assert S.audience_marks1450(d, 'k', K) == teen and S.audience_marks1450(d, 'k', {'ladders': Y}) == kid and S.audience_marks1450({}, 'k', K) == set()
    assert S.series_drops1450(d, 'k', K) == {'youngadult', 'classics'} and S.series_drops1450(dict(d, **{'hcfix|k': ['childrensaudiobooks']}), 'k', K) == {'childrensaudiobooks', 'youngadult', 'classics'}
    assert "Children's Audiobooks" in S.rebuild_genres([], SOLO, 6, S.series_drops1450(d, 'k', SOLO))
    S.AUDIBLE_NAMED1451 = True   # the fixture puts it back
    assert S.audience_marks1450(d, 'k', SOLO + Y) == kid and S.audience_marks1450(d, 'k', SOLO, True) == teen


def test_marks_of_a_run_with_the_switch_go_and_the_file_does_not_grow(named_stays):
    r, L = xwing(); d = {'L_7': ['childrensaudiobooks'], 'aud1450|L_7': ['childrensaudiobooks'], 'aud1450|L_gone': ['youngadult'], 'L_gone': ['youngadult']}
    next(x for x in r if x['title'] == 'Solo Command')['genres'].remove("Children's Audiobooks")
    assert "Children's Audiobooks" in dict(fill(r, L, d))['Solo Command'] and [k for k in d if k.startswith('aud')] == ['aud1450|L_6'] and 'L_gone' not in d and 'childrensaudiobooks' not in d['L_7']   # Audible names it: it is back
    L['L_6'] = SOLO; assert "Children's Audiobooks" in dict(fill(r, L, d))['Iron Fist'] and not any(k.startswith('aud') for k in d)                  # shelves of its own later


def test_ebook_does_not_flip_with_its_audiobook(named_stays, lib):
    """You undid the removal: the audiobook keeps the genre, the mark stays. The twin step gave it to the e-book and genre_pass985 took it off again."""
    mk, out = lib; P = '/data/media/books/ebooks/Aaron Allston/X/06 - Iron Fist'; g = ['Science Fiction', "Children's Books"]
    au = {'id': 's', 'path': P, 'media': {'metadata': {'title': 'Iron Fist', 'authorName': 'Aaron Allston', 'language': 'English', 'genres': ['Science Fiction', "Children's Audiobooks"]}}}
    E._AUDIO_BY750[('__folder__', E.folder_key739(P))] = ('au', au); A.GENRE_SERIES_DROPS['aud1450|au_s'] = ['childrensaudiobooks', 'youngadult']
    b = [mk('1', 'Iron Fist', g, path=P)]; E.genre_pass985(b, False, {}); assert out == []
    au['media']['metadata']['genres'] = ['Science Fiction']; A.GENRE_LADDERS['au_s'] = K; E.genre_pass985(b, False, {}); assert out == []   # Audible names it by now
    A.GENRE_LADDERS.pop('au_s'); E.genre_pass985(b, False, {}); assert out == [('1', ['Science Fiction'], 'ebook_genres985')]


def test_ebook_with_its_audiobook_in_another_folder(named_stays, lib):
    mk, out = lib; s = 'Star Wars Legends: X-Wing #20'; b = mk('1', 'Lone', ['Science Fiction', 'Young Adult'], s, path='/data/media/books/ebooks/A/B/20 - Lone')
    E._AUDIO_BY750[(E.core_title('Lone'), 'allston')] = [('au', {'id': 't', 'path': '/x', 'media': {'metadata': {'title': 'Lone', 'authorName': 'Aaron Allston'}}})]
    E.genre_pass985([b], False, {}); assert out == []          # the twin step gives it that one's genres
    E._AUDIO_BY750.clear(); E.genre_pass985([b], False, {}); assert out == [('1', ['Science Fiction'], 'ebook_genres985')]


def test_an_empty_ebook_is_not_lent_what_goes_in_the_next_run(named_stays, lib, monkeypatch):
    mk, out = lib; E._SER_GENRES761[E.series_key732('Star Wars Legends: X-Wing')] = [['Science Fiction', 'Young Adult']] * 3; monkeypatch.setattr(E, '_AUDIO_GENRES752', {'sciencefiction', 'youngadult'})
    b = [mk('1', 'N', [], 'Star Wars Legends: X-Wing #20')]; E.genre_pass985(b, False, {}); assert out == [('1', ['Science Fiction'], 'ebook_genres985')]
    out.clear(); E.genre_pass985(b, False, {}); assert out == []


def test_an_unreadable_listing_is_asked_once(named_stays, lib, monkeypatch):
    mk, out = lib; n = []; monkeypatch.setattr(E, 'items', lambda l: n.append(l) or 1 / 0)
    E.genre_pass985([mk(str(i), f'N{i}', ['Science Fiction', 'Young Adult'], f'Star Wars Legends: X-Wing #{i}') for i in range(20, 25)], False, {}); assert out == [] and n == ['au']


def test_the_book_step_with_the_switch_off(named_stays, monkeypatch):
    import test_behaviour_r116 as R
    monkeypatch.setattr(A, 'LIBRARY_IDS', [R.LIB]); monkeypatch.setattr(E, '_AUD1450', {}); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None); monkeypatch.setattr(A, 'GENRE_LADDERS', {f'{R.LIB}_x{i}': SF for i in (5, 8, 9, 10)})
    au = [{'id': f'x{i}', 'media': {'metadata': {'title': f'V{i}', 'authorName': 'Aaron Allston', 'seriesName': f'X-Wing #{i}'}}} for i in (5, 8, 9, 10)]; monkeypatch.setattr(E, 'items', lambda l: au)
    k = f'{R.LIB}_r116-{R._N[0] + 1}'; monkeypatch.setattr(A, 'GENRE_SERIES_DROPS', {k: ['childrensaudiobooks'], 'aud1450|' + k: ['childrensaudiobooks']}); A.GENRE_LADDERS[k] = SOLO   # a left mark and the same shelves
    p = dict(R._product('B0SOLO0004', 'Solo Command', ['Marc Thompson'], author='Aaron Allston'), series=[{'title': 'X-Wing', 'sequence': '7', 'asin': 'B0SERIES01'}], category_ladders=[{'root': 'Genres', 'ladder': [{'name': n} for n in l_]} for l_ in SOLO])
    g = [u['genres'] for _, u in R.run_book('Solo Command', ['Marc Thompson'], p, author='Aaron Allston') if 'genres' in u]; assert g and "Children's Audiobooks" in g[-1]


# ---------------------------------------------------------------- the children's genre Audible names goes by proof only (user 2026-12-24)
def test_every_series_of_the_book_has_to_say_it():
    j = lambda *g, own=SOLO, same=(): S.audience_judge1450(own, [{i: (L, True) for i, L in enumerate(x)} for x in g], None, same)
    assert j([SF] * 5) == kid and j([SF] * 5, []) == kid and j([SF] * 5, [K]) == set() and j([SF] * 5, [[]]) == set() and j() == set()   # a small series of its own nobody knows anything about
    assert j([SF] * 5, same=[K]) == set() and j([SF] * 5, same=[SF]) == kid and j(own=Y * 3 + K) == set() and S.audience_judge1450(Y * 3 + K, [], [['Young Adult', 2]], ()) == kid   # F3298: its own shelves alone need two readers


def test_the_book_step_judges_like_the_series_step(lib, monkeypatch):
    """'Unwholly' (3 : 4): 'Unsouled' (3 : 3) lost the genre itself; its mark is no further proof for the next volume, else the book step went further than the series step."""
    A.GENRE_LADDERS.update(au_a5=Y * 3, au_a8=Y * 3 + K * 3, au_a9=Y * 4 + K * 2, au_a10=[]); A.GENRE_SERIES_DROPS['aud1450|au_a8'] = ['childrensaudiobooks']; s = [('Star Wars Legends: X-Wing', '7')]
    assert E.audience_now1450('au_n', Y * 4 + K * 3, s, ['Aaron Allston']) == set()
    r = [rec(i, f'V{i}', str(i), ['Fantasy']) for i in (5, 7, 8, 9)]; L = {'L_5': Y * 3, 'L_7': Y * 4 + K * 3, 'L_8': Y * 3 + K * 3, 'L_9': Y * 4 + K * 2}
    assert 'L_7' not in S.audience_wrong1450(r, L, {}, lambda x: 'L_' + x['id'])


def test_the_mark_holds_while_abs_does_not_answer(lib, monkeypatch):
    monkeypatch.setattr(E, 'items', lambda l: 1 / 0); A.GENRE_SERIES_DROPS['aud1450|au_n'] = ['childrensaudiobooks']; A.GENRE_LADDERS['au_n'] = SOLO
    now = lambda own: E.audience_now1450('au_n', own, [('Star Wars Legends: X-Wing', '7')], ['Aaron Allston'])
    assert now(SOLO) == kid and now(SOLO + SF) == set()          # other shelves than the ones it was made for: nothing is known


def test_young_adult_audible_names_never_goes():
    for own in (Y, Y + SF, Y + K, Y * 3 + K, SOLO + Y):
        for oth in ([], [SF] * 9, [K] * 9): assert not teen & off(own, oth, [['Juvenile Fiction', 9]]) and not teen & off(own, oth, [['Classics', 30]], [SF] * 9)
