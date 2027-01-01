"""F3629: CD tracks go for the chapters of the e-book; real short chapters stay. Made-up books shaped like the real ones that are named."""
import json, os
import pytest
import abs_ratings as A, chapter_audio as CA, chapter_verdict as V, text_chapters as TC, track_lists as TL
from test_f1150_text_chapters import run, book, DUR   # noqa: F401
from test_f3614_f3615_verdict_names import new, PAUSES, IRR, at   # noqa: F401
from test_f3625_text_merge import AT, L, NOISE, js, judge, names

T = lambda name='Kapitel {}', n=150, wob=12: L([(i * DUR / n + (i * 7 % (wob or 1)) * bool(i), name.format(i + 1)) for i in range(n)])
ROWS = [(0, 'Opening'), *[(t, f'{i} The {w}') for i, (t, w) in enumerate(zip(AT, 'Boat Gull Storm Lamp Rope Island Letter Cellar Mast Priest Song Anchor Bell Wreck Widow Lighthouse'.split()), 1)]]
SIL = [(t - .6, t + .4) for t in AT] + NOISE
AUDT = lambda c: ([(x['start'], x['end'] - x['start'], x['title']) for x in c], None, None)
def go(had, rows=ROWS, sil=SIL, aud=0, **k): return judge(js(rows, **k), [(c['start'], c['title']) for c in had], aud=AUDT(had) if aud == 0 else aud, sil=sil, last={'source': 'audible_chapters', 'new': had})


@pytest.mark.parametrize('name', ['Kapitel {}', 'Track{:02}', 'Die Henkerstochter - {}', '{:03} Erster Akt', 'Feuersturm ({} von 150)'])
def test_tracks_go(name):
    """'Hawaii', 'Eragon': Audible has the very same tracks."""
    new, why = go(T(name)); assert names(new) == [t for _, t in ROWS] and [c['start'] for c in new[1:]] == AT and new[-1]['end'] == DUR and all(a['end'] == b['start'] for a, b in zip(new, new[1:])) and why.startswith(TL.WHY), why


def test_the_borders_of_the_tracks_are_a_proof_too():
    had = sorted([*[t + 1 for t in AT], *[x for x in range(0, int(DUR), 260) if min(abs(x - t) for t in AT) > 60]]); had = L([(s, f'Kapitel {i}') for i, s in enumerate(had, 1)])
    assert names(go(had, sil=NOISE)[0]) == [t for _, t in ROWS] and go(T(), sil=NOISE)[0] is None and 'pause or at the border' in go(T(), sil=NOISE)[1]


def test_numbers_get_the_word_of_the_language():
    rows = [(s, str(i)) if i else (s, t) for i, (s, t) in enumerate(ROWS)]; had = T(); d = book(chs=had, marks=had)
    for l, w in (('German', 'Kapitel'), ('English', 'Chapter')): d['media']['metadata']['language'] = l; assert names(TC.judge(js(rows), d, DUR, had, SIL, AUDT(had))[0])[1:3] == [f'{w} 1', f'{w} 2']


def test_what_stays(monkeypatch):
    uniq = lambda i: 'Die ' + ''.join(chr(97 + int(c)) for c in f'{i:04}') * 2
    kangaroo = L([(c['start'], f'Kapitel {i}: {uniq(i)}') for i, c in enumerate(T(), 1)]); assert go(kangaroo)[0] is None                       # real names
    assert TL.take(js(ROWS), T(n=31), DUR, SIL) is None and TL.take(js(ROWS), T(n=33), DUR, SIL)                                                    # 'Tschick': 49 chapters, 97 entries; 'Second Chance Swordsman': as many
    for v, why in ((js(ROWS, heard=False), 'not heard'), (js([*ROWS[:5], *ROWS[7:]]), 'in a row are missing'), (js([(s, t.split(' ', 1)[-1]) for s, t in ROWS if not 4000 < s < 16000]), 'may be missing')): new, got = TL.take(v, T(), DUR, SIL); assert new is None and why in got, got
    named = L([(c['start'], 'The Last Gull' if i == 70 else c['title']) for i, c in enumerate(T())]); assert "'The Last Gull' would be lost" in go(named)[1]
    monkeypatch.setenv('TRACK_LISTS', 'off'); assert go(T())[0] is None and TL.verdict('/x', 'l_i', {}, T()) == ('', False)


def test_uneven_entries_need_the_borders():
    """'King of Duels': 'Chapter 1a', 'Chapter 1b' ... beside an e-book whose list has half of them."""
    at_ = [s for i in range(40) for s in ([i * DUR / 40] + ([i * DUR / 40 + 120] if i % 2 else []))]; had = L([(s, f'Chapter {i}a') for i, s in enumerate(at_, 1)]); assert not TL.even(had, TL.WIDE) and go(had)[0] is None


def test_audible_has_more_than_the_ebook():
    """'Das goldene Garn': 408 tracks, 103 numbers at Audible, 73 chapters in the e-book. Real names at Audible win."""
    cut = sorted([0, *AT, *[t + 400 for t in AT[:12]]]); more = [(s, f'Kapitel {i}') for i, s in enumerate(cut, 1)]
    assert names(go(T(), aud=AUDT(L(more)))[0]) == [t for _, t in ROWS]
    real = AUDT(L([(s, 'The ' + 'abcdefghijklmnopqrstuvwxyzABCDE'[i] * 3 + ' Day') for i, s in enumerate(cut)])); assert 'Audible has' in TL.take(js(ROWS), T(), DUR, SIL, real)[1] and len(go(T(), aud=real)[0]) == len(cut)   # the usual way: Audible's entries at the times of the text


def test_no_run_brings_them_back(run, monkeypatch):
    had = T(); monkeypatch.setattr(CA, 'known3614', lambda *a: SIL); run.put(v=js(ROWS)); got = run(book(chs=had, marks=had), aud=AUDT(had), sil=SIL, decide=(None, 'x'))['L_w']; assert len(got) == 17 and run.src == ['text_chapters'] and 'L_w' not in run.orders
    mine = {'source': 'text_chapters', 'new': got}; fit = [dict(c, start=c['start'] + 1) for c in had]
    for force in ('false', 'true'): monkeypatch.setenv('CHAPTER_RECHECK', force); assert not run(book(chs=got, marks=had), aud=AUDT(had), sil=SIL, decide=(fit, 'aligned'), last=mine)


def test_yours_go_too_a_lock_holds(run):
    had = T(); run.put(v=js(ROWS)); assert not run(book(chs=had, tags=['lock_chapters']), aud=AUDT(had), sil=SIL) and len(run(book(chs=had), aud=AUDT(had), sil=SIL)['L_w']) == 17   # no marks of the file, no journal: set by hand


def test_the_verdict_and_the_text_order(new, tmp_path):
    """Never an order for another file; the wish for the text goes when the e-book has been counted."""
    d12 = lambda n: L([(i * 12000 / n, f'Kapitel {i + 1}') for i in range(n)], 12000.0); wish = lambda: json.load(open(tmp_path / 'cache' / TL.WISHES)) if os.path.exists(tmp_path / 'cache' / TL.WISHES) else {}
    aud = AUDT(L([(i * 1200, f'Kapitel {i + 1}') for i in range(10)], 12000.0)); e, o, w = new(d12(60), aud); assert e['v'] == 'unprovable' and e['why'].startswith(TL.WHY) and not o and not w and 'w' not in e and wish() == {'i': 60}
    sil = [(i * 200 - .6, i * 200 + .6) for i in range(1, 60)]; e, o, _ = new(d12(60), AUDT(d12(60)), sil=sil, size=2); assert e['v'] == 'unprovable' and 'all alike' in e['why'] and e['ask'] and not o     # nobody has counted yet; F3643: 60 entries of 200 s are tracks without that
    (tmp_path / 'text_chapters').mkdir(); put = lambda n: (tmp_path / 'text_chapters' / 'a.json').write_text(json.dumps({'asin': 'B1', 'chapters': [{'start': i * 12000 / n, 'title': f'Chapter {i + 1}'} for i in range(n)]}))
    for n, v in ((12, 'unprovable'), (58, 'proven')): put(n); TL._TEXTS['at'] = None; e, o, _ = new(d12(60), AUDT(d12(60)), sil=sil, step='sweep'); assert e['v'] == v and not o and 'ask' not in e and wish() == {}


@pytest.mark.parametrize('a, b, ok', [(0, 0, 1), (15, 15, 0), (-10, -10, 0), (0, 30, 0), (0, -30, 0)])
def test_a_list_beside_the_file_is_no_proof(a, b, ok):
    """Hundreds of borders are met by chance: only the pauses say where the chapters are, or borders met far beyond chance."""
    dense = [(x + .0, x + .7) for x in range(37, int(DUR), 9)]; n = len(ROWS) - 1; rows = [(s + a + (b - a) * i / n if i else s, t) for i, (s, t) in enumerate(ROWS)]
    v = js(rows); v['chapters'] = [{**c, 'pause': 1.0 if i else None} for i, c in enumerate(v['chapters'])]; new, why = TL.take(v, T(n=300), DUR, sorted([(t - .5, t + .5) for t in AT] + dense)); assert bool(new) is bool(ok), why


def test_a_long_chapter_is_whole_when_the_next_number_follows():
    """'Käpt'n Blaubär': chapter 12 lasts 5.3 h and 13 follows; 'Debt of Honor': the last one of the text lasts 18 h."""
    at = [60 + 1500 * i for i in range(6)] + [DUR - 3000, DUR - 1500]; rows = [(0, 'Opening'), *[(t, f'{i} – Mein {w} Leben') for i, (t, w) in enumerate(zip(at, 'erstes zweites altes neues halbes ganzes spätes letztes'.split()), 1)]]; sil = [(t - .6, t + .4) for t in at] + NOISE
    assert at[6] - at[5] > max(5400, 3 * DUR / 9) and len(TL.take(js(rows), T(), DUR, sil)[0]) == 9
    assert 'stops before the end' in TL.take(js(rows[:7]), T(), DUR, sil)[1]


def test_a_part_that_begins_at_its_first_chapter_stands_for_it():
    """'Der Engelsturm': 'Erster Teil: Das Rad dreht sich' | '2 Geistermond'; without the part a chapter is missing."""
    rows = [(s, 'Erster Teil: Das Rad' if i == 1 else 'Zweiter Teil: Der Turm' if i == 9 else t) for i, (s, t) in enumerate(ROWS)]; new, why = TL.take(js(rows), T(), DUR, SIL); assert new and new[1]['title'] == 'Erster Teil: Das Rad', why
    assert 'chapter 9 has no mark' in TL.take(js([(s, 'Der Mond' if i == 9 else t) for i, (s, t) in enumerate(rows)]), T(), DUR, SIL)[1]


def test_a_refused_track_list_is_never_mixed():
    """'King of Duels', 'The Pagan Lord': the usual rules do not lay the text between the tracks either (F3632)."""
    had = T(); had[70]['title'] = 'The Last Gull'; new, why = go(had); assert new is None and 'would be lost' in why


ORD = 'ERSTES ZWEITES DRITTES VIERTES FÜNFTES SECHSTES SIEBENTES ACHTES NEUNTES ZEHNTES ELFTES ZWÖLFTES DREIZEHNTES VIERZEHNTES FÜNFZEHNTES SECHZEHNTES'.split()
def test_written_ordinals_have_no_gap():
    """F3633, 'Momo': 'VIERTES KAPITEL' | 'SECHSTES KAPITEL'."""
    rows = [(s, f'{ORD[i - 1]} KAPITEL: {t[2:].strip()}' if i else t) for i, (s, t) in enumerate(ROWS)]
    assert TC.ordinals([t for _, t in rows]) == {'kapitel': list(range(1, 17))}
    assert TC.ordinals(['Einundzwanzigstes Kapitel', 'Im dreißigsten Jahr', 'Siebtes Kapitel', 'Dreissigstes Kapitel', 'Fünfter Teil: Nacht', 'Chapter the Fifth', 'The Twenty-First Chapter', 'Part the Second', 'Twentieth Chapter', 'Book Club', 'Chapter One', 'Letzter Teil', 'Die achte Kammer']) == {'kapitel': [21, 7, 30], 'teil': [5], 'chapter': [5, 21, 20], 'part': [2]}
    new, why = TL.take(js(rows), T(), DUR, SIL); assert new and len(new) == 17, why
    assert 'one is missing' in TC.holes([t for i, (_, t) in enumerate(rows) if i != 1])
    new, why = TL.take(js([r for i, r in enumerate(rows) if i != 5]), T(), DUR, SIL); assert len(new) == 16 and 'chapter 5 has no mark' in why and new[4]['end'] == new[5]['start'] == AT[5], why
    assert TC.holes(['Erster Teil', 'Kapitel 1', 'Dritter Teil']) and not TC.holes(['Dritter Teil', 'Kapitel 1', 'Vierter Teil']) and not TC.holes(['Erster Teil', 'Erstes Kapitel', 'Zweites Kapitel', 'Zweiter Teil', 'Erstes Kapitel'])


@pytest.mark.parametrize('name', ['–', '...', ' ', '* * *', '_'])
def test_an_entry_without_a_name_is_refused(name):
    """'Transatlantik', 'Olympia': beside tracks it is left out and told, the chain looks for the name; no other book takes the list."""
    rows = [(s, name if i == 9 else t[2:].strip() if i else t) for i, (s, t) in enumerate(ROWS)]; new, why = TL.take(js(rows), T(), DUR, SIL); assert names(new) == [t for i, (_, t) in enumerate(rows) if i != 9] and 'entry 10 has no readable name' in why and new[8]['end'] == AT[9]
    assert judge(js(rows), [(0, 'Opening')], sil=SIL)[0] is None and judge(js(rows), sil=SIL)[0] is None and TC.chapter_list(js(rows), DUR, SIL)[0] is None and not TC.holes(['1984', '7', 'É', '第一章'])


def test_a_list_with_a_hole_stays_a_wish(new, tmp_path):
    c = L([(i * 12000 / 60, f'Kapitel {i + 1}') for i in range(60)], 12000.0); (tmp_path / 'text_chapters').mkdir()
    for t, ask in (('–', True), ('Chapter 4: Der Mast', False)):
        (tmp_path / 'text_chapters' / 'a.json').write_text(json.dumps({'asin': 'B1', 'chapters': [{'start': i * 1000, 'title': t if i == 3 else f'Chapter {i + 1}'} for i in range(12)]})); TL._TEXTS['at'] = None
        e, o, _ = new(c, AUDT(c), step='sweep') if not ask else new(c, AUDT(c)); assert e['why'].startswith(TL.WHY) and bool(e.get('ask')) is ask and not o


hole = lambda *i: [r for j, r in enumerate(ROWS) if j not in i]
def test_nearly_all_chapters_are_better_than_tracks():
    """Owner 2027-01-01: one hole beside CD tracks is allowed and told; not several in a row, not a whole part, not more than a tenth, not one unproven mark."""
    new, why = TL.take(js(hole(6)), T(), DUR, SIL); assert names(new) == [t for _, t in hole(6)] and '1 missing: chapter 6 has no mark' in why
    for gone, no in (((6, 7), '2 in a row'), ((3, 6, 9), 'entries are missing')): assert no in TL.take(js(hole(*gone)), T(), DUR, SIL)[1]
    v = js(hole(6)); v['chapters'][4]['heard'] = False; assert 'marks are proven' in TL.take(v, T(), DUR, SIL)[1] and TL.take({**js(ROWS), 'chapters': [dict(c, heard=i != 4) for i, c in enumerate(js(ROWS)['chapters'])]}, T(), DUR, SIL)[0]
    assert 'marks are proven' in TL.take(js(hole(6)), T(), DUR, [x for x in SIL if abs(x[1] - .4 - AT[9]) > 30])[1]
    assert TL.gaps(['Teil Eins', 'Kapitel 1', 'Teil Drei', 'Kapitel 2'])[1] == 'after teil 1 comes teil 3: a whole part is missing' and TL.gaps(['Erster Teil', 'x', 'Dritter Teil'])[1]
    for t in (['Kapitel 93', 'Kapitel 94'], ['Erster Teil', '2 Mond', '3 Meer', 'Zweiter Teil', '5 Turm'], ['1. Kapitel', '2. Kapitel', '1. Kapitel'], ['12 a', '13 b', '13 1/2 c'][:0] or ['1 a', '2 b', '2 1/2 c'], ['Dritter Teil', 'x', 'Vierter Teil']): assert TL.gaps(t) == ([], ''), t
    assert judge(js(hole(6)), [(0, 'Opening')], sil=SIL)[1].startswith('after') or judge(js([(s, f'Chapter {t}') if i else (s, t) for i, (s, t) in enumerate(hole(6))]), [(0, 'Opening')], sil=SIL)[0] is None   # no tracks: no hole


def test_the_fuller_list_wins_never_the_other_way_round(run, monkeypatch):
    had = T(); monkeypatch.setattr(CA, 'known3614', lambda *a: SIL); ask = lambda rows, last, chs: (run.put(v=js(rows)), run(book(chs=chs, marks=had), aud=AUDT(had), sil=SIL, decide=(None, 'x'), last=last))[1]
    first = ask(hole(6), None, had)['L_w']; assert len(first) == 16
    mine = {'source': 'text_chapters', 'new': first, 'old': had}; full = ask(ROWS, mine, first)['L_w']; assert names(full) == [t for _, t in ROWS]
    done = {'source': 'text_chapters', 'new': full, 'old': first}; tracks = {**done, 'old': had}
    for last in (done, tracks, {'source': 'chapter_names3615', 'of': 'text_chapters', 'new': full, 'old': full}): assert not ask(hole(9), last, full) and run.state()['a.json']['v'] == 'taken'
    assert not ask(hole(9), mine, first)   # as many, others: nothing won


def test_dates_umlauts_and_parts():
    """'Der Schwarm': '4. März'; 'Erebos 2': 'Teil Fünf'; 'Der stumme Tod': 'Kapitel59'; 'Rumo': 'Zweites Buch - UNTENWELT' stands for its first chapter."""
    assert TC.numbers(['4. März', '12. März 1999', '3rd May', '8. Juni', 'Kapitel59', 'Kapitel Fünf', '7. Marodeure der See'][:6]) == [59, 5] and TC.numbers(['7. Sonne', '3: Mars']) == [7, 3]
    for t in (['Erster Teil', '4. März', '12. März', '3. April'], [f'Teil {x} – Nacht' for x in 'Eins Zwei Drei Vier Fünf Sechs'.split()], ['Erstes Buch - OBENWELT', 'II. Wolperting', 'III. Smeik', 'Zweites Buch - UNTENWELT', 'II. Hel', 'III. Tod']): assert TL.gaps(t) == ([], ''), t


def test_what_the_chain_did_not_find(new, tmp_path):
    """The field 'missing': beside tracks it is told and counted once, every other book refuses the list."""
    v = {**js(hole(6)), 'missing': ['6 The Island']}; got, why = TL.take(v, T(), DUR, SIL); assert len(got) == 16 and "1 missing: '6 The Island' has no mark" in why
    plain_ = [(s, t[2:].strip() if i else t) for i, (s, t) in enumerate(ROWS)]; w = js([r for i, r in enumerate(plain_) if i != 6]); whole = judge(w, [(0, 'Opening')], sil=SIL)
    assert whole[0] and 'did not find 1' in judge({**w, 'missing': [{'title': 'The Island'}]}, [(0, 'Opening')], sil=SIL)[1] and "'The Island' has no mark" in TL.take({**w, 'missing': [{'title': 'The Island'}]}, T(), DUR, SIL)[1]
    assert 'entries are missing' in TL.take({**w, 'missing': ['a', 'b', 'c']}, T(), DUR, SIL)[1] and [TL.lacking({'missing': x}) for x in (None, [], 0, 2, 'x', [None])] == [[], [], [], ['?', '?'], [], ['?']]
    c = L([(i * 12000 / 60, f'Kapitel {i + 1}') for i in range(60)], 12000.0); (tmp_path / 'text_chapters').mkdir(); TL._TEXTS['at'] = None
    (tmp_path / 'text_chapters' / 'a.json').write_text(json.dumps({'asin': 'B1', 'missing': ['x'], 'chapters': [{'start': i * 1000, 'title': f'Chapter {i + 1}'} for i in range(12)]})); assert new(c, AUDT(c))[0].get('ask')


def test_two_without_a_number_may_lie_side_by_side():
    """'missing' names them, but not their place: taken only when no piece without a mark stands out."""
    plain_ = [(s, t[2:].strip() if 0 < i < 10 else t[3:] if i else t) for i, (s, t) in enumerate(ROWS)]; go_ = lambda drop, miss: TL.take({**js([r for i, r in enumerate(plain_) if i not in drop]), 'missing': miss}, T(), DUR, SIL)
    ls = sorted((b[0] - a[0] for a, b in zip(ROWS, [*ROWS[1:], (DUR, '')])), reverse=True); i = min(range(3, 13), key=lambda j: ROWS[j + 1][0] - ROWS[j][0]); apart = go_((4, 9), ['Rope', 'Mast']); assert apart[0] and len(apart[0]) == 15 and apart[1].count(TL.BLIND) == 2
    one = [(s, t) for s, t in plain_ if s < AT[5] or s > AT[9]]; assert (TL.take({**js(one), 'missing': ['a', 'b']}, T(), DUR, SIL) or [0])[0] is None
    assert 'in a row' in TL.gaps(['Ovidios', 'Rumo', 'Smeik'], ['Chapter 5', 'Chapter 6'])[1] and TL.gaps([f'Kapitel {n}' for n in range(1, 30) if n not in (7, 28)], ['Chapter 7', 'Chapter 28']) == (["'Chapter 7' has no mark", "'Chapter 28' has no mark"], '')


@pytest.mark.parametrize('after, why', [([4, 8], None), ([4, 4], 'behind entry 4 2 chapters in a row'), ([4, None], 'does not say where'), ([4], 'does not say where'), ([4, 99], 'does not say where'), ([-1, 4], 'does not say where'), ([True, 4], 'does not say where'), (None, 'does not say where'), ('48', 'does not say where')])
def test_the_chain_says_where_they_belong(after, why):
    """'missing_after' (chain, 2027-01-01): one number per heading, counted from 1 with the opening; the same number twice = side by side."""
    rows = [(s, t[2:].strip() if 0 < i < 10 else t[3:] if i else t) for i, (s, t) in enumerate(ROWS) if i not in (4, 9)]; v = {**js(rows), 'missing': ['Rope', 'Mast'], 'missing_after': after}; got, said = TL.take(v, T(), DUR, SIL)
    if why: assert got is None and why in said
    else: assert len(got) == 15 and TL.BLIND not in said and "'Rope' has no mark" in said
    assert judge(v, [(0, 'Opening')], sil=SIL)[0] is None and TL.take({**js(ROWS), 'missing_after': after}, T(), DUR, SIL)[0]   # every other book refuses it; without 'missing' the field means nothing


def test_a_file_that_is_cut_off_is_ordered_tracks_or_not(new, tmp_path):
    """Proven tracks never ask for another file, unless the end of the book is missing: then the file, not the text."""
    d12 = lambda n: L([(i * 200, f'Kapitel {i + 1}') for i in range(n)], n * 200.0); sil = [(i * 200 - .6, i * 200 + .6) for i in range(1, 60)]; c = d12(60)
    (tmp_path / 'text_chapters').mkdir(); (tmp_path / 'text_chapters' / 'a.json').write_text(json.dumps({'asin': 'B1', 'chapters': [{'start': i * 1000, 'title': f'Chapter {i + 1}'} for i in range(12) if i != 4]})); TL._TEXTS['at'] = None
    e, o, _ = new(c, AUDT(c), sil=sil); assert e['why'].startswith(TL.WHY) and e['ask'] and not o and 'w' not in e
    e, o, _ = new(c, AUDT(d12(75)), sil=sil, size=2); assert e['why'].startswith('the end is missing: 15') and o and e['w'] and 'ask' not in e
    e, o, _ = new(d12(75), AUDT([]), sil=sil, size=3); assert e['why'] == V.PAST and o and e['w'] and 'ask' not in e


PIECES = {'Five Little Pigs': ('Chapter', [18.06, 2625.27, 5049.58, 7437.01, 9679.02, 11928.18, 14307.59, 16531.49, 18949.24], 21000.0),
          'The Diamond Age': ('Part', [50, 3128, 6120, 9213, 12542, 15755, 19099, 22310, 25373, 28554, 31705, 34989, 38171, 41425, 44751, 48235, 51542, 54719, 58043, 61484, 64728], 66700.0),
          'The Shawshank Redemption': ('Part', [10, 3521, 6883, 10289, 13746], 16000.0)}


@pytest.mark.parametrize('name', PIECES)
def test_pieces_of_the_ebook_file_are_no_chapters(name):
    """F3636 (review of 359l2, and the chain): only numbers, nobody announces one, all as long as the others."""
    word, at_, dur = PIECES[name]; rows = [(0, 'Opening'), *((t, f'{word} {i}') for i, t in enumerate(at_, 1))]; sil = sorted([(t - 1.2, t) for t in at_] + [(t + 400, t + 401.1) for t in at_])
    mk = lambda rows, **k: {'chapters': [{'start': s, 'title': t, 'heading': False, 'heard': True, 'pause': 1.2, **k} for s, t in rows]}; cl = lambda v: TC.chapter_list(v, dur, sil)
    assert cl(mk(rows))[0] is None and "pieces of the e-book's file" in cl(mk(rows))[1]
    tracks = L([(i * dur / 79, f'Kapitel {i + 1}') for i in range(79)], dur); got = TL.take(mk(rows), tracks, dur, sil); assert got is None or got[0] is None   # beside tracks neither
    fine = lambda v: not TC.file_pieces(v, [b[0] - a[0] for a, b in zip(rows, [*rows[1:], (dur, '')])])
    said = mk(rows); said['chapters'][3]['heading'] = True; assert fine(said)                                        # one is announced
    assert fine(mk([(s, t if i != 3 else 'The Long Road') for i, (s, t) in enumerate(rows)]))                        # one has a name
    other = [(0, 'Opening'), *((t + (700 if i % 2 else 0), f'{word} {i}') for i, t in enumerate(at_, 1))]; assert not TC.file_pieces(mk(other), [b[0] - a[0] for a, b in zip(other, [*other[1:], (dur, '')])])   # of different lengths


def test_names_are_tidied():
    for t, w, want in (('Kapitel59', 'Kapitel', 'Kapitel 59'), ('Chapter 1: Erster Teil', 'Kapitel', 'Kapitel 1: Erster Teil'), ('Chapter 7', 'Kapitel', 'Kapitel 7'), ('Chapter 1: The End', 'Chapter', 'Chapter 1: The End'), ('Chapter One', 'Kapitel', 'Chapter One'), ('Kapitel59er', 'Kapitel', 'Kapitel59er'), ('Kapitel 5', 'Chapter', 'Kapitel 5')): assert TL.tidy(t, w) == want


def test_one_question_or_many_the_same_answer():
    import random
    r = random.Random(3); sil = sorted((a, a + r.choice([.5, 1.0, 1.3, 4, 30])) for a in (r.uniform(0, 9000) for _ in range(300))); ok = CA.pause_test(sil); ts = [r.uniform(0, 9100) for _ in range(800)]
    assert [ok(t) for t in ts] == [CA.on_pause_share([{'start': 0}, {'start': t}], sil) == 1 for t in ts] and 100 < sum(map(ok, ts)) < 800
