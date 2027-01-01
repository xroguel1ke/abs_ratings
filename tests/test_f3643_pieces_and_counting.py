"""F3643 (owner 2027-01-01): equally long pieces are no chapters, Audible's counting demands none, a number stands behind a part, tracks Audible has, too, half the marks at pauses."""
import text_chapters as TC, track_lists as TL, text_merge as TM, chapter_verdict as V, pytest
import test_f3614_f3615_verdict_names as N, test_f3629_track_lists as F
from test_f1150_text_chapters import run   # noqa: F401
from test_f3614_f3615_verdict_names import new   # noqa: F401  (the fixture)


def long(mp, dur): f = N.item; mp.setattr(N, "item", lambda **k: f(**{**k, "dur": dur}))

NUM = lambda n, l, w='Chapter': [(i * l, f'{w} {i + 1}') for i in range(n)]


def L(rows, dur): return [{'id': i, 'start': float(s), 'end': float(rows[i + 1][0] if i + 1 < len(rows) else dur), 'title': t} for i, (s, t) in enumerate(rows)]
def AUD(rows, dur): return [[[float(s), float((rows[i + 1][0] if i + 1 < len(rows) else dur) - s), t] for i, (s, t) in enumerate(rows)], 0, 0]
def quiet(ts, every=0, dur=0): return sorted([(t - 2.5, t - 0.2) for t in ts] + [(x + 131.0, x + 132.2) for x in range(0, int(dur), every or 10 ** 9)])


REAL = [0, 1478, 2079, 5545, 7976, 9743, 11932, 15406, 16937, 20000, 24131, 27284]
TEXT = [(s, f'Chapter {i + 1}') for i, s in enumerate(REAL)]


@pytest.mark.parametrize('n, l, gone', [(6, 3900, True), (10, 4500, True), (8, 290, True), (8, 2400, True), (30, 900, False), (12, 1300, False), (3, 4000, False)])
def test_sides_of_discs(n, l, gone): assert TC.own_sides(L(NUM(n, l), n * l - 100)) is gone and TC.own_sides(L([(s, f'The Gull {"abcdefghijklmnopqrstuvwxyzabcdefgh"[i] * 3}') for i, (s, _) in enumerate(NUM(n, l))], n * l - 100)) is False


@pytest.mark.parametrize('n, l, text, v, ask', [(6, 4000, 0, 'unprovable', True), (10, 2400, 0, 'proven', True), (10, 2400, 24, 'unprovable', True), (10, 2400, 10, 'proven', False), (20, 1200, 0, 'proven', False)])
def test_the_verdict_on_pieces(new, monkeypatch, n, l, text, v, ask):
    """From 60 min on no longer right; 28 to 59 min the text says it; 10 to 27 min as before. Never an order."""
    monkeypatch.setattr(TL, 'text_of', lambda *a: (text or None, False)); dur = n * l - 60.0; long(monkeypatch, dur); c = L(NUM(n, l), dur)
    e, o, _ = new(c, AUD(NUM(n, l), dur), sil=quiet([x['start'] for x in c[1:]], 300, dur)); assert (e['v'], bool(e.get('ask')), o) == (v, ask, None) and (v == 'proven' or V.SIDES3643 in e['why'])


def test_pieces_go_for_the_chapters_even_when_set_by_hand():
    dur = 30000.0; d = {'media': {'audioFiles': [{'metadata': {'size': 5}}], 'metadata': {}}}; own = L(NUM(7, 4400, 'Part'), dur)
    v = {'duration': dur, 'audio_bytes': 5, 'chapters': [{'start': s, 'title': t} for s, t in TEXT]}; sil = quiet(REAL[1:], 400, dur) + quiet([c['start'] for c in own[1:]])
    got, why = TC.judge(v, d, dur, own, sorted(sil)); assert got and [c['start'] for c in got] == REAL, why


@pytest.mark.parametrize('aud, ok', [
    ([(i * 620, f'Chapter {i + 1}') for i in range(48)], True),                                                      # 48 pieces beside 12 chapters
    ([*TEXT, (29100, 'Chapter 13')], False),                                                                         # a chapter 13 of 15 min
    ([*TEXT, (29600, 'Chapter 13')], True),                                                                          # 400 s behind a list that fits mark by mark
    ([(s, t) for s, t in TEXT[:5]] + [(s, f'Chapter {i + 7}') for i, (s, _) in enumerate(TEXT[5:])], False),         # it knows a chapter 13 in between
])
def test_what_audible_may_demand(aud, ok):
    dur = 30000.0; v = {'chapters': [{'start': s, 'title': t} for s, t in TEXT]}; got, why = TC.chapter_list(v, dur, quiet(REAL[1:], 400, dur), AUD(aud, dur)); assert bool(got) is ok, why


def test_the_number_of_an_afterword_and_of_the_prologue():
    dur = 30000.0; rows = [*TEXT[:-1], (27284, "AUTHOR'S NOTE")]; say = lambda r, a: TC.chapter_list({'chapters': [{'start': s, 'title': t} for s, t in r]}, dur, quiet(REAL[1:], 400, dur), AUD(a, dur))[0]
    assert say(rows, TEXT); pro = [(0, 'Prologue'), *((s, f'Chapter {i + 1}') for i, s in enumerate(REAL[1:]))]; assert say(pro, TEXT)                              # 'Grave Goods', 'Confessional'
    assert not say([(s, t) for s, t in TEXT[:-1]], [*TEXT[:-1], (26000, 'Chapter 12')])                                                                               # a real one is missing


@pytest.mark.parametrize('titles, numbers', [
    (['Part 1 - Away - Chapter 1 - Defeat', 'Chapter 2 - Luck', 'Part 2 - Into the Wild - Chapter 3 - Beyond', 'Chapter 4'], [1, 2, 3, 4]),
    (['47', '48', 'VII - 49', '50'], [47, 48, 49, 50]), (["1", "2", "3", "Falling In 1", "2", "3"], [1, 2, 3, 1, 2, 3]),
    (['Chapter Two: No Peace', 'Chapter Three: Blitz - 1. Norway', '2. The Fall', 'Chapter Four: Alone', 'Chapter Five: The Sea - 1. Gambles', '2. Greek', '3. Sand', 'Chapter Six'], [2, 3, 4, 5, 6]),
    (['48', 'Epilogue of Part VII', '50'], [48, 50]), (['Chapter 3', '3. The Fall', 'Chapter 4', '5. Sand', 'Chapter 5'], [3, 3, 4, 5, 5]), (['Chapter 5', 'Part 2', 'Chapter 7'], [5, 7])])
def test_where_the_number_stands(titles, numbers): assert TC.numbers(TC.told(titles)) == numbers


def test_sections_of_a_chapter_are_no_second_one():
    """'Inferno': Audible has '1. Norway' as an entry of its own, the text has it in the name of its chapter."""
    t = ['Chapter One: War', 'Chapter Two: Peace', 'Chapter Three: West - 1. Norway', '2. The Fall', 'Chapter Four: Alone', 'Chapter Five: Sea - 1. Gambles', '2. A Tragedy', 'Chapter Six: Out']; st = [0, 1900, 4100, 7000, 9100, 13500, 16000, 18200]
    a = [(0, t[0]), (1900, t[1]), (4100, 'Chapter Three: West'), (4104, '1. Norway'), (7000, t[3]), (9100, t[4]), (13500, 'Chapter Five: Sea'), (13504, '1. Gambles'), (16000, t[6]), (18200, t[7])]; dur = 22000.0
    got, why = TC.chapter_list({'chapters': [{'start': s, 'title': x} for s, x in zip(st, t)]}, dur, quiet(st[1:], 400, dur), AUD(a, dur)); assert got, why
    assert TL.gaps(['Erster Teil', '1', '2', 'Dritter Teil', '3', '4'])[1].endswith('a whole part is missing')     # the parts are still counted
    long = [f'Chapter {w} - ' + 'the House of the Concubine above the Harbour of Nagasaki ' * 3 for w in "One Two Three Four Five Six Seven Eight".split()]; say = lambda l: TC.chapter_list({'chapters': [{'start': s, 'title': x} for s, x in zip(st, l)]}, dur, quiet(st[1:], 400, dur))
    assert say(long)[0] and 'sentences' in say([f'{chr(97 + i) * 4} ' + x.split(' - ')[1] for i, x in enumerate(long)])[1]


def test_half_the_marks_at_pauses():
    """All announced, 60 % would be needed, 50 % are there: good only where no other distance fits. Shifted by 3 to 15 s: refused."""
    at = [0, *(610 + 700 * i + 37 * (i % 5) for i in range(40))]; dur = at[-1] + 800.0; sil = quiet(at[1::2], 400, dur) + [(t - 0.8, t - 0.1) for t in at[2::2]]
    mk = lambda o: {'chapters': [{'start': t + o if t else 0, 'title': f'Chapter {i + 1}', 'heard': True, 'pause': 2.3 if i % 2 else 0.7} for i, t in enumerate(at)]}
    sil = sorted(sil); got, why = TC.chapter_list(mk(0), dur, sil); assert got and 'heard' in why, why
    for o in (3, 5, 7, 10, 15, -5, -10, -15): assert not TC.chapter_list(mk(o), dur, sil)[0], o
    quiet_ = mk(0); [c.update(heard=False) for c in quiet_['chapters'][5:20]]; assert not TC.half(quiet_, [{'start': float(c['start'])} for c in quiet_['chapters']], dur, sil) or not TC.chapter_list(quiet_, dur, sil)[0]


def test_one_place_has_one_entry():
    c = L([(0, 'Chapter 1'), (4000, 'Chapter 14'), (7000, 'Chapter 15'), (7021, "Author's Notes")], 8000.0); got = TM.one_place(c, [0, 4000, 7021], 8000.0); assert [x['title'] for x in got] == ['Chapter 1', 'Chapter 14', "Author's Notes"] and got[1]['end'] == 7021 and [x['id'] for x in got] == [0, 1, 2]
    c = L([(0, 'Chapter 68'), (4000, 'Chapter 69'), (4003, 'End Credits')], 6700.0); assert len(TM.one_place(c, [0, 4000], 6700.0)) == 2 and len(TM.one_place(c, [0, 4000], 4100.0)) == 3   # credits never last 45 min
    c = L([(0, 'Part One'), (5, 'Chapter 1'), (4000, 'Chapter 2')], 6700.0); assert TM.one_place(c, [5, 4000], 6700.0) is c


def test_tracks_audible_has_too(new, monkeypatch):
    n = 139; dur = n * 395.0; long(monkeypatch, dur); c = L([(i * 395 + 40 * (i % 3), f'Kapitel {i + 1}') for i in range(n)], dur); sil = quiet([x['start'] for x in c[1:]], 900, dur); aud = AUD([(x['start'], x['title']) for x in c], dur)
    def say(k): monkeypatch.setattr(TL, 'text_of', lambda *a: (k, False)); return new(c, aud, sil=sil)
    e, o, _ = say(77); assert e['v'] == 'unprovable' and e['why'].startswith(TL.WHY) and not o
    for k in (139, 128, 115): assert say(k)[0]['v'] == 'proven'      # real short chapters: the e-book has as many
    assert say(None)[0]['v'] == 'proven' and say(None)[0]['ask']     # 6.6 min and no text: nobody knows, the text is asked for
    assert TL.nameless(c) and not TL.fewer(130, c) and TL.fewer(77, c)


def test_a_mixed_list_goes_and_small_things():
    clean = L([(i * 400, f'Kapitel {i + 1}') for i in range(40)], 16000.0); mix = L(sorted([(c['start'], c['title']) for c in clean] + [(i * 400 + 200, 'Arbora') for i in range(40)]), 16000.0)
    assert TL.mixed(clean, mix) and not TL.mixed(clean, clean) and not TL.mixed(clean, mix[:60]) and not TL.mixed(clean, clean + mix[1:9:2])
    assert TL.tidy('- 12 -', 'Kapitel') == 'Kapitel 12' and TL.tidy('12 - The Gull', 'Chapter') == '12 - The Gull'
    assert not TL.own_names(L([(0, 'The End'), (9, 'Chapter 2')], 20.0)) and TL.own_names(L([(0, 'The End of the Line')], 20.0))


@pytest.mark.parametrize('text, writes', [(True, 0), (False, 1)])
def test_a_check_of_everything_keeps_a_proven_text_list(run, monkeypatch, text, writes):
    """CHAPTER_RECHECK took Audible's list for the proven one from the text in 17 books ('Die Känguru-Rebellion' 68 -> 66 entries)."""
    import chapter_audio as CA
    mine = F.L([(0, 'Opening'), *[(t, f'{i} The Gull') for i, t in enumerate(F.AT, 1)]]); monkeypatch.setattr(CA, 'known3614', lambda *a: F.SIL); monkeypatch.setattr(TC, 'kept3624', lambda *a: '16 of 16 starts at a pause' if text else False); monkeypatch.setenv('CHAPTER_RECHECK', 'true')
    fit = [dict(c, start=c['start'] + 9 * bool(c['start']), id=i) for i, c in enumerate(mine[:-1])]; got = run(F.book(chs=mine, marks=mine), aud=F.AUDT(fit), sil=F.SIL, decide=(fit, 'aligned'), last={'source': 'text_chapters', 'new': mine}); assert len(got or {}) == writes
