"""F901: a new book never renames the library's series; one rule for capitals; a moved e-book and an old alias follow the renamed series."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, abs_series as S, ebook_meta as E

B, W = 'The Bound and the Broken', 'The Bound and The Broken'
M, N = 'Mistress of the Art of Death', 'A Mistress of the Art of Death Novel'


def rec(i, series, seq, tags=(), lang='English'):
    return {'id': i, 'lib': 'l', 'title': f't{i}', 'authors': ['X'], 'narrators': ['N'], 'language': lang, 'series': [{'name': series, 'sequence': str(seq)}], 'tags': set(tags)}


def target(r, dec=None, aud=None, aliases=None, known=None):
    m, _ = S.find_merges(r, dec or {}, aud, {'l': aliases or {}}, {'l': set(known or ())}); assert len(m) == 1, m
    assert all(getattr(s, 'relation', None) for s in m[0]['members'])
    return m[0]['target'].name


def test_one_new_book_renames_nothing():
    r = [rec(i, B, i) for i in range(1, 8)] + [rec(9, W, 0.5)]
    for known in ([B], None): assert target(r, aud={W}, known=known) == B
    r = [rec(1, M, 2), rec(2, M, 3), rec(3, N, 1), rec(4, N, 4)]
    for known in ([M], None): assert target(r, aud={N}, known=known) == M
    r += [rec(5, N, 5)]; assert target(r, aud={N}, known=[M]) == M  # more new volumes than old ones


def test_established_name_and_alias_win():
    r = [rec(1, 'Realms of Fire', 1), rec(2, 'Realm of Fire', 2), rec(3, 'Realm of Fire', 3)]
    assert target(r, aud={'Realm of Fire'}, known=['Realms of Fire']) == 'Realms of Fire'
    assert target(r, aud={'Realm of Fire'}) == 'Realm of Fire'                                     # no index yet: Audible's own name
    assert target(r[1:] + r[:1], aliases={'Realm of Fire': 'Realms of Fire'}) == 'Realms of Fire'  # the alias of an earlier merge
    assert target([rec(1, B, 1), rec(2, W, 2), rec(3, W, 3)], aliases={B: W}, known=[W]) == B         # an alias to wrong capitals does not count
    assert target([rec(1, 'Realms of Fire', 1), rec(2, 'Realm of Fire', 2)], aud={'Realms of Fire'}, known=['Realms of Fire', 'Realm of Fire']) == 'Realms of Fire'  # tie


def test_your_decisions_and_locks_stay_above():
    r = [rec(1, M, 2), rec(2, M, 3), rec(3, N, 1)]; mid = S.merge_id('series', 'l', M, N)
    assert target(r, dec={mid: {'action': 'merge', 'target': N}}, known=[M]) == N
    assert target([rec(1, M, 2), rec(2, M, 3), rec(3, N, 1, ('lock_series',))], known=[M]) == N
    assert S.find_merges(r, {mid: {'action': 'undone'}}, {N}, {}, {'l': {M}})[0] == []


def test_german_capitals_are_no_mistake():
    r = [rec(i, 'Das Haus An Der See', i, lang='German') for i in (1, 2, 3)] + [rec(4, 'Das Haus an der See', 4, lang='German')]
    assert target(r, known=['Das Haus An Der See']) == 'Das Haus An Der See'


def test_held_spelling(monkeypatch):
    monkeypatch.setattr(A, 'LIB_SERIES_CASE', {'l': {B.lower(): {B}, 'x of y': {'X of Y', 'X Of Y'}, 'my of thing': {'My Of Thing'}}})
    H = lambda n, lang='English': A.held_series901('l', [{'name': n, 'sequence': '1'}], lang)[0]
    assert H(W) == {'name': B, 'sequence': '1'} and H(W, None)['name'] == B
    assert H('My of Thing')['name'] == 'My Of Thing'      # ABS keeps its object's name; series_spelling788 renames that
    assert H('X Of Y')['name'] == 'X Of Y'                # two objects: the merge decides
    assert H('Heroes Of Olympus')['name'] == 'Heroes of Olympus' and H('Rank A Hunters')['name'] == 'Rank A Hunters'
    assert H('Haus An Der See', 'German')['name'] == 'Haus An Der See'
    assert A.held_series901('other', [{'name': W}], 'English') == [{'name': W}]


def test_write_uses_the_held_name(monkeypatch, tmp_path):
    sent = []; monkeypatch.setattr(A, 'LIB_SERIES_CASE', {'l': {B.lower(): {B}}}); monkeypatch.setattr(A, 'DRY_RUN', True)
    monkeypatch.setattr(A, 'journal_change', lambda iid, key, title, f, old, new, *a, **k: sent.append((f, new)))
    A.abs_update('i', 'l_i', 'The Fall', {'series': [{'name': W, 'sequence': '0.5'}]}, {'series': [{'name': B, 'sequence': '0.5'}], 'language': 'English'}, 'ebook_twin725')
    assert not sent
    A.abs_update('i', 'l_i', 'The Fall', {'series': [{'name': W, 'sequence': '1'}]}, {'series': [], 'language': 'English'}, 'ebook_twin725')
    assert sent == [('series', [{'name': B, 'sequence': '1'}])]
    A.abs_update('i', 'l_i', 'The Fall', {'series': [{'name': W, 'sequence': '1'}]}, {'series': []}, 'series_merge')  # a rename on purpose
    assert sent[1][1][0]['name'] == W and A.LIB_SERIES_CASE['l'][B.lower()] == {W}


def _moved(monkeypatch, tmp_path, kept, now, held, aliases):
    monkeypatch.setattr(E, 'folder_record3546', lambda it, f_: [it['media']['metadata']])
    got = []; E.A = A
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'c.jsonl')); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A, 'SERIES_ALIASES', {'l': aliases}); monkeypatch.setattr(A, 'LIB_SERIES_NAMES', {'l': {h.lower() for h in held}})
    monkeypatch.setattr(A, 'abs_update', lambda *a, **k: got.append(a[3]) or True); monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {}}})
    it = lambda s, c, lang='English': {'id': 'i', 'path': 'p', 'size': 1, 'ctimeMs': c, 'media': {'tags': [], 'metadata': {'title': 'The Fall', 'seriesName': s, 'language': lang}}}
    E.snapshot803('l', [it(kept, 1)], {}, False, {}); E.snapshot803('l', [it(now, 2, 'eng')], {}, False, {}); return got


def test_moved_file_keeps_the_renamed_series(monkeypatch, tmp_path):
    (tmp_path / 'a').mkdir(); (tmp_path / 'b').mkdir(); (tmp_path / 'c').mkdir()
    assert _moved(monkeypatch, tmp_path / 'a', W + ' #0.5', B + ' #0.5', [B], {}) == [{'language': 'English'}]
    assert _moved(monkeypatch, tmp_path / 'b', 'Animus Series #3', 'Animus #3', ['Animus'], {'Animus Series': 'Animus'}) == [{'language': 'English'}]
    assert _moved(monkeypatch, tmp_path / 'c', 'Animus Series #3', '', ['Animus'], {'Animus Series': 'Animus'}) == [{'language': 'English', 'series': [{'name': 'Animus', 'sequence': '3'}]}]


def test_alias_heals(monkeypatch, tmp_path):
    E.A = A; f = tmp_path / 'al.json'; t = {'l': {B: W, 'Bound Saga': W, 'Emily': 'Emily Wilde', 'midnight library': 'the midnight world'}}
    monkeypatch.setattr(A, 'SERIES_ALIASES_FILE', str(f)); monkeypatch.setattr(A, 'SERIES_ALIASES', json.loads(json.dumps(t))); monkeypatch.setattr(A, 'DRY_RUN', False)
    held = {'l': {B, 'Emily Wilde', 'The Midnight World'}}
    assert len(E.heal_aliases901(held, dry=True)) == 2 and A.SERIES_ALIASES == t
    E.heal_aliases901(held)
    want = {W: B, 'Bound Saga': B, 'Emily': 'Emily Wilde', 'midnight library': 'the midnight world'}
    assert A.SERIES_ALIASES['l'] == want == json.load(open(f))['l'] and E.heal_aliases901(held) == []


def test_your_name_for_the_series_wins(monkeypatch):
    r = [rec(1, M, 2), rec(2, M, 3), rec(3, N, 1)]  # you renamed N to M in the web page, the index of the last run still knows N only
    assert S.find_merges(r, {}, {N}, {}, {'l': {N}}, {'l': {M}})[0][0]['target'].name == M
    B2 = 'GreenTown'; j = {('l_1', 'series'): {'source': 'applied:series_page', 'old': [{'name': 'Green Town'}, {'name': 'Q'}], 'new': [{'name': B2}, {'name': 'Q'}]},
                           ('l_2', 'series'): {'source': 'audible_meta', 'old': [], 'new': [{'name': 'Z'}]}, ('l_3', 'title'): {'source': 'manual', 'new': 'T'}, '_': True}
    monkeypatch.setattr(A, '_JOURNAL_LAST', j); assert A.user_series_names901() == {'l': {B2}} and A.user_series901('l_2') == set()
