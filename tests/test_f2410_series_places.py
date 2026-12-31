"""F2410 - F2414: the place of a book in its series (series_places.plan2410), pure, on rows as series_proofs.rows_of() builds them."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, ebook_meta as E, series_places as P, series_proofs as SP
E.A = A
FIX = lambda n: n.startswith('Star Wars')


def row(t, ser, aud=None, sub=None, hc=(), au='R.A. Salvatore', ed='a', raw=None, d='', **x):
    a = None if aud is None else {'ser': aud, 'said': f'{raw or t} / {sub or ""}'}
    return {'k': f'{ed}_{t}', 'w': (E.fold(t), A.name_key(au), 'english'), 't': t, 'sub': sub or '', 'd': d, 'ht': '', 'au': [A.name_key(au)], 'ser': ser, 'hc': set(), 'l': list(hc), 'a': a, 'isa': ed == 'a', **x}


def plan(rows, **k): return P.plan2410(rows, E.same_series859, E.fold, FIX, **k)


D = 'Legend of Drizzt'
def drizzt(t, q, sub, p, hp=None, label=None, **x):
    return row(t, [(D, q)], [(D, q)], label or f'{D}: {sub}, Book {p}', [('The ' + D, q), *([(sub, hp or p)] if hp != '' else [])], **x)


NEVER = [drizzt('Gauntlgrym', '23', 'Neverwinter', '1', label=f'{D}: Neverwinter Saga, Book 1'), drizzt('Neverwinter', '24', 'Neverwinter', '2', label=f'{D}: Neverwinter Saga, Book 2')]


def test_2410_sub_series_behind_the_main_one_on_both_editions():
    e = row('Gauntlgrym', [(D, '23')], hc=[('The ' + D, '23'), ('Neverwinter', '1')], ed='e')
    out, _ = plan([*NEVER, e])
    assert out['a_Gauntlgrym']['ser'] == out['e_Gauntlgrym']['ser'] == [(D, '23'), ('Neverwinter', '1')] and out['a_Gauntlgrym']['sub'] == ['Neverwinter']


def test_2410_one_edition_has_it_already():
    e = row('Gauntlgrym', [('Neverwinter', '1'), (D, '23')], hc=NEVER[0]['l'], ed='e'); out = plan([*NEVER, e])[0]
    assert out['a_Gauntlgrym']['ser'] == [(D, '23'), ('Neverwinter', '1')] and 'e_Gauntlgrym' not in out


def test_2410_one_spelling_whatever_the_order():
    low = [{**r, 'hc': {(n.lower(), q) for n, q in r['l']}} for r in NEVER]
    assert {tuple(x['ser'][1])[0] for x in plan(low)[0].values()} == {'Neverwinter'}
    assert {x['ser'][1][0] for x in plan([{**low[0], 'named': ['Neverwinter Saga']}, low[1]])[0].values()} == {'Neverwinter Saga'}  # a name once given stays


def test_2410_a_name_of_another_author():
    out, _ = plan([*NEVER, row('X', [('Neverwinter', '1')], au='Some One')]); assert out['a_Gauntlgrym']['ser'][1] == ('Legend of Drizzt: Neverwinter', '1')


def test_2410_audible_alone_needs_the_same_distance():
    home = [drizzt('Archmage', '31', 'Homecoming', '1', hp='', label=f'{D}: Homecoming, Book I'), drizzt('Maestro', '32', 'Homecoming', '2'), drizzt('Hero', '33', 'Homecoming', '3')]
    assert plan(home)[0]['a_Archmage']['ser'] == [(D, '31'), ('Homecoming', '1')]
    assert 'a_Archmage' not in plan(home[:2])[0]  # one proven volume is no line
    home[0] = drizzt('Archmage', '30', 'Homecoming', '1', hp='')
    assert 'a_Archmage' not in plan(home)[0]


def test_2410_e_book_alone_follows_two_proven_volumes():
    e = lambda p: row('Charon\'s Claw', [(D, '25')], hc=[('The ' + D, '25'), ('Neverwinter', p)], ed='e')
    assert plan([*NEVER, e('3')])[0]["e_Charon's Claw"]['ser'] == [(D, '25'), ('Neverwinter', '3')]
    assert "e_Charon's Claw" not in plan([*NEVER, e('4')])[0] and "e_Charon's Claw" not in plan([NEVER[0], e('3')])[0]


def test_2410_hardcover_counts_a_volume_that_left_the_sub_series():
    path = [drizzt('The Silent Blade', '11', 'Paths of Darkness', '1'), drizzt('The Spine of the World', '12', 'Paths of Darkness', '2'), drizzt('Sea of Swords', '13', 'Paths of Darkness', '3', hp='4')]
    assert plan(path)[0]['a_Sea of Swords']['ser'][1] == ('Paths of Darkness', '3')


def test_2410_another_name_of_the_series_is_no_sub_series():
    x = [row(t, [('Eisenhorn', q)], [('Eisenhorn', q)], f'Eisenhorn: Warhammer 40,000, Book {q}', [('Eisenhorn', q), ('Warhammer 40,000', q)], 'Dan Abnett') for t, q in (('Xenos', '1'), ('Malleus', '2'))]
    assert not plan(x)[0]


def test_2410_no_proof_no_franchise_no_lock_no_dropped_series(monkeypatch):
    assert not plan([{**r, 'l': [('The ' + D, r['ser'][0][1])]} for r in NEVER])[0]
    assert not plan(NEVER[:1])[0]  # a sub-series of one book here is none
    assert not plan(NEVER, dropped=lambda k, n: n == 'Neverwinter')[0]
    out, _ = plan([{**NEVER[0], 'lock': True}, row('Gauntlgrym', [(D, '23')], hc=NEVER[0]['l'], ed='e'), NEVER[1]])
    assert set(out) == {'a_Neverwinter'}  # both editions or none
    monkeypatch.setattr(P, 'OWN_SERIES2410', True)
    assert set(plan([{**r, 'own': True} for r in NEVER])[0]) == {'a_Gauntlgrym', 'a_Neverwinter'}  # by hand: nothing of yours is changed


def lattes(**x):
    L = 'Legends & Lattes'
    return [row(L, [(L, '1')], [(L, '1')], hc=[(L, '1')], au='Travis Baldree'), row('Bookshops & Bonedust', [(L, '0')], [(L, '2')], f'{L}, Book 2', [(L, '2')], 'Travis Baldree', **x),
            row('Brigands & Breadknives', [(L, '2')], [(L, '0')], None, [(L, '3')], 'Travis Baldree', raw=f'Brigands & Breadknives: {L} Book 3')]


def test_2411_both_books_or_neither():
    out, _ = plan(lattes()); assert [out[k]['ser'][0][1] for k in ('a_Bookshops & Bonedust', 'a_Brigands & Breadknives')] == ['2', '3']
    r = lattes(); r[2] = {**r[2], 't': 'Brigands & Breadknives: Legends & Lattes Book 3'}; assert len(plan(r)[0]) == 2  # the first run: Audible's whole title stands there
    r = lattes(); r[2] = {**r[2], 'l': []}; assert not plan(r)[0]  # part 0 against 'Book 3': the third book is not proven, #2 stays taken
    assert not plan(lattes(own=True))[0]


def test_2411_one_source_alone_changes_nothing():
    K = 'The Kingsbridge Novels'
    assert not plan([row('The Evening and the Morning', [(K, '0')], [(K, '0')], 'Kingsbridge, Book 4', au='Ken Follett')])[0]


def test_2412_volume_in_the_title():
    x = [row('White Sand', [('The Cosmere', '')], au='B S', ed='e'), row('White Sand, Volume 2', [('The Cosmere', '')], hc=[('White Sand', '2')], au='B S', ed='e'), row('White Sand Volume 3', [('The Cosmere', '')], hc=[('White Sand', '3')], au='B S', ed='e')]
    out, _ = plan(x); assert [out['e_' + r['t']]['ser'] for r in x] == [[('White Sand', q), ('The Cosmere', '')] for q in '123']
    assert not plan([{**r, 'l': []} for r in x])[0]  # no source knows the series


def test_2413_omnibus_numbers():
    S = 'Elric Saga'; mem = {E.fold(S): {E.fold('The Vanishing Tower'): '4'}}; au = 'Michael Moorcock'
    om = row('Elric of Melniboné', [(S, '1')], [(S, '1-3, 8')], 'Volume 1: Elric of Melnibone, The Fortress of the Pearl, The Sailor on the Seas of Fate, and The Weird of the White Wolf', [(S, '1')], au, mem=mem)
    st, ww = row('Stormbringer', [(S, '2')], [(S, '6')], au=au, d='the second volume of the author’s definitive editions'), row('The White Wolf', [(S, '3')], [(S, '3')], au=au, d='the third omnibus volume of his series')
    e = [row(t, [(S, '')], hc=[('The ' + S, q)] if q else [], au=au, ed='e') for t, q in (('The Sailor on the Seas of Fate', '2'), ('The Weird of the White Wolf', ''), ('The Fortress of the Pearl', '8'), ('The Vanishing Tower', '4'), ('The Revenge of the Rose', '9'))]
    out, _ = plan([om, st, ww, *e])
    assert {r['t']: out[r['k']]['ser'][0][1] for r in e if r['k'] in out} == {'The Sailor on the Seas of Fate': '2', 'The Weird of the White Wolf': '3', 'The Fortress of the Pearl': '8', 'The Vanishing Tower': '4'}  # #9: Hardcover alone
    assert P.span('1-3, 8') == {'1', '2', '3', '8'} and not P.span('6') and not P.span('Teil 1')


def test_2413_a_kept_list_that_is_out_keeps_the_number():
    G = 'Elric Saga'; mem = {E.fold(G): {E.fold('The Bane of the Black Sword'): '5'}}; r = [row('Elric', [(G, '1')], [(G, '1-3, 8')], 'Volume 1: Elric', au='M M', mem=mem), row('The Bane of the Black Sword', [(G, '')], au='M M', ed='e')]; r[1]['ht'] = f'The Bane of the Black Sword ({G}, Book 5)'
    o = plan(r)[0]['e_The Bane of the Black Sword']; assert o['ser'] == [(G, '5')] and {'t:e_The Bane of the Black Sword', 'm:a_Elric', 'a:a_Elric'} <= set(o['by'])


def test_2414_is_only_a_line():
    g = [row(t, [('Solar Cycle', ''), (s, q)], au='Gene Wolfe') for t, s, q in (('A', 'Book of the Long Sun', '1'), ('B', 'Book of the Long Sun', '2'), ('C', 'Book of the Short Sun', '1'))]
    out, lines = plan([*g, row('Torturer', [('The Book of the New Sun', '1')], au='Gene Wolfe')]); assert not out and len(lines) == 1 and 'Solar Cycle' in lines[0] and 'Torturer' in lines[0]


def test_guard_keeps_the_sub_series_behind_the_main_one(monkeypatch):
    monkeypatch.setitem(SP.STATE, 'l_1', {'t': 'homeland', 'by': [], 'was': [[D, '1']], 'now': [[D, '1'], ['The Dark Elf Trilogy', '1']], 'sub': ['The Dark Elf Trilogy']}); s = lambda *x: [{'name': n, 'sequence': q} for n, q in x]
    old = {'title': 'Homeland', 'series': s((D, '1'))}
    assert SP.guard(A, 'l_1', {'series': s((D, '1'), ('Forgotten Realms', None))}, old, 'audible_meta')['series'] == s((D, '1'), ('Forgotten Realms', None), ('The Dark Elf Trilogy', '1'))
    assert 'series' not in SP.guard(A, 'l_1', {'series': s((D, '1'))}, {'title': 'Homeland', 'series': s((D, '1'), ('The Dark Elf Trilogy', '1'))}, 'folder_series')


@pytest.mark.parametrize('sub,yes', [('Forgotten Realms: The Sellswords, Book 1', True), ('The Sellswords, Book 2', False), ('Forgotten Realms: The Sundering, Book 1', False), ('A Novel', False)])
def test_label_of(sub, yes): assert P.label_of(sub, ('The Sellswords', '1')) is yes


# ---- review
def test_2411_the_books_that_swap_numbers_belong_together():
    r = lattes(); r[1]['hc'] = {('Legends & Lattes', '2')}; out, _ = plan(r); two = ['a_Bookshops & Bonedust', 'a_Brigands & Breadknives']
    assert all(out[k]['with'] == two and {x[2:] for x in out[k]['by']} == set(two) for k in two)  # written together, also when only one of them is new; the answer of one that is missing keeps both


def test_a_new_book_moves_the_one_whose_number_it_takes(monkeypatch, tmp_path):
    L = 'Legends & Lattes'; it = lambda i, t, q: {'id': i, 'libraryId': 'l', 'media': {'tags': [], 'metadata': {'title': t, 'subtitle': None, 'authorName': 'Travis Baldree', 'seriesName': f'{L} #{q}', 'series': [{'name': L, 'sequence': q}]}}}
    its = [('l', it('b', 'Bookshops & Bonedust', '0')), ('l', it('n', 'Brigands & Breadknives', '2')), ('l', it('x', L, '1'))]; r = {f"l_{i['id']}": {**y, 'k': f"l_{i['id']}"} for (_, i), y in zip(its, [lattes()[1], lattes()[2], lattes()[0]])}; done = []
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(SP, 'STATE', {}); monkeypatch.setattr(SP, 'rows_of', lambda *a: list(r.values())); monkeypatch.setattr(SP, 'helpers1783', lambda *a: {}); monkeypatch.setattr(SP, 'plan', lambda *a: {}); monkeypatch.setattr(SP, 'plan1800', lambda *a: {}); monkeypatch.setattr(SP, 'ask2410', lambda *a: None)
    monkeypatch.setattr(E, 'full', lambda i: next(z for _, z in its if z['id'] == i)); monkeypatch.setattr(A, 'file_tag_subtitle', lambda f: ''); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src, **kw: done.append((i, up['series'][0]['sequence'])) or True)
    SP.run(A, E, [], its, False, {}, only={'n'}); assert sorted(done) == [('b', '2'), ('n', '3')]


def test_a_series_of_yours_stays_yours_behind_our_sub_series(monkeypatch):
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': SP.SOURCE}); monkeypatch.setattr(SP, 'STATE', {'k': {'sub': ['X'], 'own': True}, 'o': {'sub': ['X']}}); assert E.left_alone915('k') and not E.left_alone915('o') and not E.left_alone915('none')


def stock(monkeypatch, tmp_path, n, new=(), own=(), pair=False):
    """n Drizzt books, each with its e-book, a sub-series of three for every three -> (run, listing)"""
    names = ['Alpha', 'Beta', 'Gamma', 'Delta', 'Epsilon', 'Zeta', 'Eta', 'Theta', 'Iota', 'Kappa', 'Lambda', 'Omega']; its, r = {}, {}
    for i in range(n, 0, -1):  # the listing is not in the order of the series
        q, sub, p = str(i), names[(i - 1) // 3], str((i - 1) % 3 + 1)
        for ed in 'ae':
            k = f'l_{ed}{i}'; label = f'{D}: {sub}, Book {p}'
            its[k] = {'id': f'{ed}{i}', 'libraryId': 'l', 'media': {'tags': [], 'metadata': {'title': f'T{i}', 'subtitle': label if ed == 'a' else None, 'authorName': 'R.A. Salvatore', 'seriesName': f'{D} #{q}', 'series': [{'name': D, 'sequence': q}]}}}
            r[k] = {**(drizzt(f'T{i}', q, sub, p) if ed == 'a' else row(f'T{i}', [(D, q)], hc=[('The ' + D, q), (sub, p)], ed='e')), 'k': k}
    B = A.BR; monkeypatch.setattr(B, 'ON', True); monkeypatch.setattr(B, 'RUN', B._Run()); B.RUN.loaded = True; B.RUN.added.update({k: B._now().timestamp() for k in new}); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(SP, 'STATE', {}); monkeypatch.setattr(SP, 'helpers1783', lambda *a: {}); monkeypatch.setattr(SP, 'plan', lambda *a: {}); monkeypatch.setattr(SP, 'plan1800', lambda *a: {}); monkeypatch.setattr(SP, 'ask2410', lambda *a: None); monkeypatch.setattr(A, 'file_tag_subtitle', lambda f: '')
    monkeypatch.setattr(SP, 'rows_of', lambda A_, E_, books, *a: [{**r[b[0]], 'ser': SP.back(b[4], SP.STATE.get(b[0]) or {})} for b in books]); monkeypatch.setattr(E, 'full', lambda i: its[f'l_{i}']); monkeypatch.setattr(E, 'left_alone915', lambda k: k in own); monkeypatch.setattr(E, 'lib_series_names732', lambda l: set())
    monkeypatch.setattr(A, 'journal_last', lambda k, f: {}); monkeypatch.setattr(A, 'rw_json', lambda p, d=None, **k: {} if d is None else True); done = []
    def write(i, k, t, up, old, src, **kw):
        if B.hold(A, k, t, {f: (old.get(f), v) for f, v in up.items()}, src): return False
        m = its[k]['media']['metadata']; m.update(up); m['seriesName'] = ', '.join(f"{s['name']} #{s['sequence']}" for s in m['series']); done.append(k); return True
    monkeypatch.setattr(A, 'abs_update', write)
    def go(only=None): done.clear(); L = [('l', x) for k, x in its.items()]; SP.run(A, E, [x for x in L if x[1]['id'][0] == 'e'], [x for x in L if x[1]['id'][0] == 'a'], False, {}, only=only); return list(done)
    go.age = lambda: [v.update({k: t - 90000 for k, t in v.items()}) for v in B.RUN.seen.values()] and [e.update(at='2026-01-01T00:00:00') for e in SP.STATE.values()]; go.its = its; return go


def test_a_days_portion_in_whole_works_and_in_the_order_of_the_series(monkeypatch, tmp_path):
    go = stock(monkeypatch, tmp_path, 36); a = go(); most = P.DAY2410 - P.LATER2410
    assert len(a) == most and set(a) == {f'l_{e}{i}' for i in range(1, most // 2 + 1) for e in 'ae'} and not A.BR.RUN.held
    assert go() == [] and not A.BR.RUN.held  # the same day again: nothing more
    A.BR.RUN.mine.clear(); go.age(); b = go(); assert len(b) == most and not set(a) & set(b) and not A.BR.RUN.held  # the next day
    A.BR.RUN.mine.clear(); go.age(); c = go(); assert len(a + b + c) == 72; A.BR.RUN.mine.clear(); go.age(); assert go() == [] and not A.BR.RUN.held
    assert all(len(x['media']['metadata']['series']) == 2 and not x['media']['metadata']['subtitle'] for x in go.its.values())


def test_numbers_that_are_filled_in_count_for_the_day_too(monkeypatch, tmp_path):
    go = stock(monkeypatch, tmp_path, 36); a = go(); A.BR.RUN.seen.clear()  # another process: nothing of it in the brake's count
    assert all(SP.STATE[k]['at'] for k in a) and go() == [] and all(SP.STATE[k]['at'] for k in a)


def test_new_books_keep_their_room(monkeypatch, tmp_path):
    new = ('l_a36', 'l_e36', 'l_a35'); go = stock(monkeypatch, tmp_path, 36, new); most = P.DAY2410 - P.LATER2410; a = go(); assert set(new) <= set(a) and len(set(a) - set(new)) in (most, most + 1) and not A.BR.RUN.held
    go = stock(monkeypatch, tmp_path, 36, new); A.BR.RUN.seen['series_proofs1610|series'] = {f'x{i}': A.BR._now().timestamp() for i in range(P.DAY2410)}  # the day is used up
    assert go({'a36', 'e36'}) == ['l_a36', 'l_e36'] and not A.BR.RUN.held and go() == ['l_a35']  # the e-book of 35 is old and waits


def test_a_book_that_waits_keeps_its_subtitle(monkeypatch, tmp_path):
    go = stock(monkeypatch, tmp_path, 36); a = go(); assert all(bool(x['media']['metadata']['subtitle']) == (k not in a and k[2] == 'a') and (len(x['media']['metadata']['series']) == 2) == (k in a) for k, x in go.its.items()) and set(SP.STATE) == set(a)


def test_books_with_a_series_of_yours_wait_for_your_answer(monkeypatch, tmp_path):
    monkeypatch.setattr(P, 'OWN_SERIES2410', False)  # the owner's answer of 2026-12-26 is True
    own = {'l_a2', 'l_a4', 'l_a5', 'l_a6'}; go = stock(monkeypatch, tmp_path, 9, own=own); assert set(go()) == {f'l_{e}{i}' for i in (7, 8, 9) for e in 'ae'}  # the e-books, too, and no half sub-series (1 and 3 without 2)
    monkeypatch.setattr(P, 'OWN_SERIES2410', True); assert len(go()) == 12 and all(x['media']['metadata']['series'][0]['name'] == D for x in go.its.values()); assert go() == []
    assert SP.STATE['l_a2']['own']


def test_a_sub_series_given_before_does_not_go_because_you_edit_one_volume(monkeypatch):
    monkeypatch.setattr(P, 'OWN_SERIES2410', False); assert set(plan([{**NEVER[0], 'own': True}, {**NEVER[1], 'named': ['Neverwinter']}])[0]) == {'a_Neverwinter'} and not plan([{**NEVER[0], 'own': True}, NEVER[1]])[0]


def test_the_label_goes_only_together_with_the_series(monkeypatch):
    sent = []; monkeypatch.setattr(A.SW, 'hold', lambda A_, k, t, up, old, src: {f: v for f, v in up.items() if f != 'series'}); monkeypatch.setattr(A, 'brake922', lambda *a: sent.append(a) or True)
    assert A.abs_update('i', 'l_i', 'T', {'series': [{'name': 'X', 'sequence': '1'}], 'subtitle': ''}, {'title': 'T', 'subtitle': 'X, Book 1'}, SP.SOURCE) is False and not sent


def test_prequels_and_a_label_nobody_repeats_stay():
    H = 'The Hunger Games'; x = [row(H, [(H, '1')], [(H, '1')], hc=[(H, '1')], au='S C'), row('Mockingjay', [(H, '3')], [(H, '3')], hc=[(H, '3')], au='S C'), row('The Ballad of Songbirds and Snakes', [(H, '0')], [(H, '0')], f'A {H} Novel', [(H, '4')], 'S C'), row('Sunrise on the Reaping', [(H, '0.5')], [(H, '0.5')], f'A {H} Novel', [(H, '5')], 'S C')]
    K = 'Kingsbridge'; assert not plan(x)[0] and not plan([row('The Evening and the Morning', [(K, '0')], [(K, '0')], f'{K}, Book 4', [(K, '0')], 'K F'), row('A Column of Fire', [(K, '3')], [(K, '3')], hc=[(K, '3')], au='K F')])[0]


def test_the_image_has_the_module():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for f in ('Dockerfile', '.github/workflows/docker.yml'):
        if os.path.exists(p := os.path.join(root, f)): assert ' series_places.py' in open(p).read()


# F3500: one source and the shelf
T = 'The Duchy of Terra'
def terra(t, q, p=None, **x): return row(t, [(T, q)], au='Glynn Stewart', now=[(T, q), *([('Shadow of Terra', p)] if p else [])], **x)


SHELF = [terra('Shield of Terra', '5'), terra('Relics of Eternity', '7', '1'), terra('Eyes of Tomorrow', '9', '3')]
NEW = lambda q='8', sub='Shadow of Terra, Book 2 (The Duchy of Terra, Book 8)', **x: terra('Shadows of the Fall', q, aud=[(T, '8')], raw='Shadows of the Fall', **{'sub': sub, **x})
def terra_added(*rows): return plan([*SHELF, *rows])[0].get('a_Shadows of the Fall', {}).get('ser')


def test_3500_one_source_and_the_other_volumes():
    r = NEW(); assert r['a']['said'].startswith('Shadows of the Fall / Shadow of Terra')
    assert terra_added(r) == [(T, '8'), ('Shadow of Terra', '2')]
    assert terra_added({**r, 'now': [(T, '8'), ('Shadow of Terra', '2')]}) == [(T, '8'), ('Shadow of Terra', '2')]  # the next run says the same


def test_3500_both_editions_get_it():
    out = plan([*SHELF, NEW(), terra('Shadows of the Fall', '8', ed='e')])[0]
    assert out['a_Shadows of the Fall']['ser'] == out['e_Shadows of the Fall']['ser'] == [(T, '8'), ('Shadow of Terra', '2')]


def test_3500_no_proof():
    assert terra_added(NEW(sub='A Novel')) is None  # the distance alone, no source
    assert terra_added(NEW(q='4')) is None  # the main number is another one: the source's 2 is not 4 - 6
    assert terra_added(NEW(sub='Shadow of Terra, Book 3')) is None  # taken, and not the distance
    assert plan([NEW()])[0] == {}  # nobody else stands in it
    assert terra_added(NEW(), terra('Another Shadow', '10', '2')) is None  # two volumes tell two distances and the number is taken
    assert terra_added({**NEW(), 'lock': True}) is None


def test_3500_another_author_or_language_is_no_shelf():
    far = [{**r, 'au': ['someone else'], 'w': (r['w'][0], 'someone else', 'english')} for r in SHELF]; assert plan([*far, NEW()])[0] == {}
    de = [{**r, 'w': (*r['w'][:2], 'german')} for r in SHELF]; assert plan([*de, NEW()])[0] == {}


def test_3500_the_same_number_is_mostly_another_name():
    r = lambda t, q, *now, **x: row(t, [(D, q)], now=[(D, q), *now], **x); E3 = 'The Dark Elf Trilogy'
    new = r('Sojourn', '3', hc=[('The ' + D, '3'), (E3, '3')]); one = [r('Homeland', '1', (E3, '1')), r('Exile', '2', (E3, '2')), r('The Crystal Shard', '4')]
    assert plan([*one, new])[0]['a_Sojourn']['ser'] == [(D, '3'), (E3, '3')]
    alone = [row('Homeland', [(E3, '1')], now=[(E3, '1')]), r('The Crystal Shard', '4')]; assert plan([*alone, new])[0] == {}  # no volume stands in both


def test_3500_a_renamed_row_is_no_second_one():
    a = row('Fireblood', [('Muirwood and Mirrowen', '1')], hc=[('Whispers from Mirrowen', '1')], au='Jeff Wheeler', now=[('Whispers from Mirrowen', '1')])
    b = [row(t, [('Muirwood and Mirrowen', q)], au='Jeff Wheeler', now=[('Whispers from Mirrowen', q)]) for t, q in (('Dryad-Born', '2'), ('Poisonwell', '3'))]
    assert plan([a, *b])[0] == {}


def test_3500_two_rows_at_once_prove_nothing():
    n = lambda t, q, *now, **x: row(t, [('Osten Ard', q)], now=[('Osten Ard', q), *now], au='Tad Williams', **x); M, L = 'Memory, Sorrow & Thorn', 'The Last King of Osten Ard'
    here = [n('The Dragonbone Chair', '1', (M, '1')), n('Stone of Farewell', '2', (M, '2')), n('To Green Angel Tower', '3', (M, '3')), n('Empire of Grass', '5', (L, '2')), n('Into the Narrowdark', '6', (L, '3'))]
    assert plan([*here, n('The Witchwood Crown', '4', aud=[(M, '4')], hc=[(L, '1')])])[0] == {}
    assert plan([*here, n('The Witchwood Crown', '4', hc=[(L, '1')])])[0]['a_The Witchwood Crown']['ser'] == [('Osten Ard', '4'), (L, '1')]


def test_3500_never_the_wider_row():
    n = lambda t, *now, **x: row(t, [now[0]], now=list(now), au='James Dashner', **x); C, M = 'The Maze Cutter', 'The Maze Runner'
    here = [n('The Maze Cutter', (C, '1'), (M, '6')), n('The Godhead Complex', (C, '2'), (M, '7')), n('The Death Cure', (M, '3'))]
    assert plan([*here, n('The Infinite Glade', (C, '3'), aud=[(C, '3'), (M, '8')])])[0] == {}
