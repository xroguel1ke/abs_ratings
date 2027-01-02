"""F3625: the text of the e-book gives the times, entries and names of the book stay; what the chain only heard needs Audible's lengths as a second proof. Times of real books where a book is named, no library is read."""
import random
import pytest
import chapter_audio as CA, chapter_verdict as V, abs_ratings as A, text_chapters as TC, text_merge as TM
import test_behaviour_r74 as R
from test_f1150_text_chapters import run, book, numbers, DUR, P   # noqa: F401

# an invented book like 'Mariel of Redwall': music at every chapter, no mark at a pause; two books, prologue, epilogue, credits
AT = [310, 1500, 3400, 4700, 6900, 8100, 10050, 11900, 13000, 15200, 16400, 18500, 20100, 21950, 24000, 25100]
HAD = [(0, 'Opening Credits'), (25, 'Epigraph'), (60, 'Prologue'), (304, 'Book One: The Shore'), *[(t, f'Chapter {i}') for i, t in enumerate(AT[:8], 1)], (12990, 'Book Two: The Hill'), *[(t, f'Chapter {i}') for i, t in enumerate(AT[8:], 9)], (27300, 'Epilogue'), (29950, 'End Credits')]
L = lambda rows, end=DUR: [{'id': i, 'start': float(s), 'end': float(rows[i + 1][0] if i + 1 < len(rows) else end), 'title': t} for i, (s, t) in enumerate(rows)]
AUD = lambda rows=HAD, end=DUR: ([(c['start'], c['end'] - c['start'], c['title']) for c in L(rows, end)], None, None)
LONGER = AUD(HAD, DUR + 4)   # not the same length: F3639 leaves the marks where the text has them
JIT = lambda i: (i * 7) % 5 - 2   # what the chain finds lies some seconds beside
NEW = [(0, 'Opening'), *[(t + JIT(i), f'Chapter {i}') for i, t in enumerate(AT, 1)]]
NOISE = [(x + 0.0, x + 1.4) for x in range(700, int(DUR), 1700)]


def js(rows=NEW, heard=True, **k): return {'asin': 'B0TEST', 'title': 'x', 'path': P, 'duration': DUR, 'audio_bytes': 1000, 'chapters': [{'title': t, 'start': s, **({'heard': bool(i)} if heard else {})} for i, (s, t) in enumerate(rows)], 'heard_share': 1.0, **k}
def judge(v, had=HAD, aud=AUD(), sil=NOISE, last=None, marks=None): c = L(had) if had else []; return TC.judge(v, book(chs=c, marks=c if marks is None else marks), DUR, c, sil, aud, lambda: last)
def names(chs): return [c['title'] for c in chs]


def test_the_entries_stay_and_the_times_come():
    new, why = judge(js(), aud=LONGER); assert names(new) == [t for _, t in HAD] and '16 of 16 ' + TC.HEARD3625 in why
    at = dict(zip(names(new), (c['start'] for c in new))); assert all(at[f'Chapter {i}'] == t + JIT(i) for i, t in enumerate(AT, 1))
    assert at['Book One: The Shore'] == 304 + JIT(1) and at['Book Two: The Hill'] == 12990 + JIT(9) and at['Epigraph'] == 25 and at['Prologue'] == 60 and new[0]['start'] == 0 and new[-1]['end'] == DUR
    assert all(a['end'] == b['start'] for a, b in zip(new, new[1:]))


@pytest.mark.parametrize('had', [[(s, t if not t.startswith('Ch') else f'{t}: The {t[-1]}ills') for s, t in HAD], [(s, t.upper()) for s, t in HAD]])
def test_good_names_stay(had): assert names(judge(js(), had)[0]) == [t for _, t in had]
def test_the_better_name_comes():
    rows = [(s, {'Chapter 1': 'Chapter 1: The Boat'}.get(t, t)) for s, t in NEW] + [(27301, 'Epilogue: Home')]; got = names(judge(js(rows))[0]); assert 'Chapter 1: The Boat' in got and 'Epilogue: Home' in got and len(got) == len(HAD)


def shift(x): return [(s + x if i else s, t) for i, (s, t) in enumerate(NEW)]
def rnd(): random.seed(1); return sorted((s + random.uniform(0, 400) if i else s, t) for i, (s, t) in enumerate(NEW))
@pytest.mark.parametrize('rows,aud,why', [
    (shift(20), AUD(), 'shifted'), (shift(60), AUD(), 'shifted'), (shift(280), AUD(), 'shifted'), (shift(-20), AUD(), 'shifted'), (rnd(), AUD(), "as long as Audible's"),
    (NEW, None, 'no list of Audible'), (NEW, (AUD()[0][:3], None, None), 'no list of Audible'),
    (NEW[:-3], AUD(), 'has a chapter 14'), (NEW[:-3], None, 'stops before the end'), (NEW[:-1], None, 'no list of Audible')])
def test_what_was_only_heard_must_lie_as_audibles_list(rows, aud, why): new, got = judge(js(rows), aud=aud); assert new is None and why in got


def test_heard_share_alone_is_no_proof():
    for v in (js(heard=False), {**js(), 'chapters': [{k: x for k, x in c.items() if k != 'heard' or i % 2} for i, c in enumerate(js()['chapters'])]}, {**js(), 'chapters': [dict(c, heard=i > 3) for i, c in enumerate(js()['chapters'])]}): assert judge(v)[0] is None
    assert judge(js())[0]


def test_the_second_part_stops_early():
    two = lambda n: [(0, 'Opening'), *[(t, f'Chapter {i % 8 + 1}') for i, t in enumerate(AT[:n])]]
    assert judge(js(two(16)), two(16), AUD(two(16)))[0] and 'once more' in judge(js(two(13)), two(16), AUD(two(16)))[1]


def test_by_hand_stays_unless_plainly_worse():
    """F3628, owner 2027-01-01 (before: always kept). 'Blood of Tyrants', 'Das goldene Garn'."""
    hand = lambda had, v=js(), sil=NOISE, aud=LONGER: judge(v, had, aud=aud, sil=sil, marks=[]); far = [(s - s * 0.006, t) for s, t in HAD]; quiet = js(heard=False)
    for v, sil in ((js(), NOISE), (quiet, PAUSES(NEW))): new, why = hand(far, v, sil); assert names(new) == [t for _, t in HAD] and why.endswith('plainly worse'), why                          # proven against a list that sits nowhere
    good = [(s, t) for s, t in [*HAD[:4], *[(s, t) for s, t in NEW[1:]], *HAD[-2:]]]
    for had, v, sil in ((good, js(), PAUSES(NEW)), (far, js(heard=False), NOISE), (far, js(), [])): assert hand(had, v, sil)[0] is None and 'set in ABS by hand: kept' in hand(had, v, sil)[1]   # at the pauses; the new one unproven; never measured
    mine = [(s + 1.5 * bool(s), f'My {t}') for s, t in HAD]; assert names(hand(mine)[0]) == [t for _, t in mine]   # F3644: nothing proves your marks, the text proves the places - your names stay
    assert not TC.outdone3628(L([*far, (29970, 'The Gull Song')]), L(HAD), DUR, PAUSES(HAD)) and not TC.outdone3628(L([(s + 3 if i % 3 else s, t) for i, (s, t) in enumerate(HAD)]), L(HAD), DUR, PAUSES(HAD)[:0])


@pytest.mark.parametrize('had,why', [
    ([(0, 'Opening Credits'), (200, '"There is a guy"'), (900, '"When Andy came"'), (1700, '"I know this much"'), (9000, '"The D. A. hammered"'), (16000, '"A few words"')], 'without a loss'),   # names the text does not know
    ([(0, 'Opening Credits'), *[(t + (2000 if i % 2 else 150), f'Chapter {i}: Name {i}') for i, t in enumerate(AT, 1)]], 'without a loss')])     # the numbers mean other chapters
def test_no_safe_way_changes_nothing(had, why): new, got = judge(js(), had); assert new is None and why in got


def test_an_opening_takes_no_name(): had = [(0, 'Prologue'), *HAD[4:]]; assert names(judge(js(), had, aud=AUD())[0])[:2] == ['Prologue', 'Chapter 1']
def test_pieces_of_a_download_give_way():
    new, _ = judge(js(), [(i * 1500, f'Glass Harbour {i + 1:02}-20') for i in range(20)]); assert names(new) == [t for _, t in HAD]   # Audible's entries, as the text alone has none


PAUSES = lambda rows: sorted([(s - 1.5, s + 0.5) for s, _ in rows if s] + NOISE)
def test_what_an_earlier_list_lost_comes_back():
    """'Six of Crows' (six parts), 'Wolves of the Calla' (three parts; two marks of the text lay 529 s and 2,803 s beside the neighbours)."""
    far = [(s + 529 if t == 'Chapter 9' else s, t) for s, t in NEW]; now = L(NEW); last = {'source': 'text_chapters', 'old': L(HAD), 'new': now}
    for rows in (NEW, far):
        now = L(rows); last = {'source': 'text_chapters', 'old': L(HAD), 'new': now}
        new, why = TC.judge(js(rows, heard=False), book(chs=now), DUR, now, PAUSES(rows + [(13000, '')]), None, lambda: last); assert names(new) == [t for _, t in HAD], why
        assert abs(next(c['start'] for c in new if c['title'] == 'Chapter 9') - 13000) <= 3
    # 'Malice': the list before had only running numbers of the file's pieces - nothing was lost, nothing changes
    old = L([(i * 900, f'Chapter {i + 1}') for i in range(33)]); now = L(NEW); new, why = TC.judge(js(heard=False), book(chs=now), DUR, now, PAUSES(NEW), None, lambda: {'source': 'text_chapters', 'old': old, 'new': now}); assert new == now and 'nothing was lost' in why


def test_the_check_writes_it_once_and_keeps_it(run, monkeypatch):
    fit = [dict(c, start=c['start'] + 3 * (i > 0)) for i, c in enumerate(R._chs())]; c0 = L(HAD); run.put(v=js())
    got = run(book(chs=c0, marks=c0), sil=NOISE, aud=AUD(), decide=(fit, 'aligned'))['L_w']; s = run.state()['a.json']; assert run.src == ['text_chapters'] and names(got) == [t for _, t in HAD] and s['m'] == TC.mark3625(got) and TC.HEARD3625 in s['why']
    far = AUD([(x + 250 * bool(x), t) for x, t in HAD]); mine = {'source': 'text_chapters', 'new': got, 'old': c0}; b = book(chs=got, marks=c0)
    for last in (mine, None): assert not run(b, sil=NOISE, aud=far, decide=(fit, 'aligned'), last=last)
    run.put(v=js(NEW[:-3])); assert not run(b, sil=NOISE, aud=far, decide=(fit, 'aligned'), last=mine) and run.state()['a.json']['v'] == 'taken'   # the chain's next list is worse: refused, the one taken stays protected
    assert run(book(chs=got, marks=c0, size=2000, mt=1798136800), sil=NOISE, aud=far, decide=(fit, 'aligned'), last=mine)['L_w'] == fit           # another audio file
    monkeypatch.setattr(CA, 'available', lambda: True); monkeypatch.setattr(A, 'CHAPTER_AUDIO', True); monkeypatch.setattr(A, 'MATCH_CHAPTERS', True); monkeypatch.setattr(A, 'journal_last', lambda *a: mine); monkeypatch.setattr(CA, 'known3614', lambda *a: NOISE)
    assert A.audio_chapters('w', 'L_w', 'T', b, got, DUR, far) == (False, 'the chapters are those from the text of the e-book: kept')
    e = V.verdict(A, 'L_w', b, far); assert (e['v'], e['why'], 'w' in e, 'fix' in e) == ('proven', f'16 of 16 {TC.HEARD3625}', False, False)


def test_every_refused_file_is_seen_again(run):
    run.put(v=js(NEW[:-3])); c0 = L(HAD); run(book(chs=c0, marks=c0), sil=NOISE, aud=AUD()); assert run.state()['a.json']['v'] == 'refused'
    st = run.state(); f = st['a.json']['f']; assert f.endswith(f'|{TC.RULES}t') and TC.RULES == 7 and TC.due({'a.json': dict(st['a.json'], f=f[:-1] + '1')}, 'a.json', f, None)
def test_the_first_piece_holds_title_and_chapter_one():
    """'The Mammoth Hunters': pieces of a download beside the marks, the text's first mark was called like the book."""
    rows = [(0, 'Saltmarsh (v5.0)'), (27, '1'), *[(s, str(i)) for i, (s, _) in enumerate(NEW[2:], 2)]]; one = [(0, '1'), *rows[2:]]; got, why = judge(js(rows), [(s, f'Glass Harbour {i + 1:02}-16') for i, (s, _) in enumerate(one)], aud=AUD(one)); assert got, why
    assert names(got) == [str(i) for i in range(1, len(one) + 1)]


def test_an_entry_the_file_does_not_hold():
    """'Childhood's End': the book's list begins with a foreword of 159 s that this file does not have; everything comes 146 s earlier."""
    had = [(0, 'Foreword'), (480, 'Prologue'), *[(t + 250, n) for t, n in NEW[1:]]]; new, why = judge(js(heard=False), had, aud=None, sil=PAUSES(NEW)); assert new is None and "'Foreword' had 480 s" in why


# F3627 (review of 359k)
def chapters(chs): return [c['title'] for c in chs if c['title'].startswith('Chapter')]
def test_a_heard_chapter_the_book_lacks_comes():
    """'Champion of the Titan Games': the file's own 43 pieces, the 44th chapter is heard, at a pause and in Audible's list."""
    for gone in (16, 9, 1):
        had = [(s, t) for s, t in HAD if t != f'Chapter {gone}']; new, why = judge(js(), had); assert new, why
        assert chapters(new) == [f'Chapter {i}' for i in range(1, 17)] and len(new) == len(HAD)
    old = [(s, f'{i:03}') for i, (s, _) in enumerate([(0, ''), *NEW[2:-1]], 1)]; rows = [(0, 'Opening'), *[(s + 0.5, f'The {"abcdefghijklmnop"[i]}lder') for i, (s, _) in enumerate(NEW[1:])]]; rows[1] = (48, rows[1][1])
    new, why = judge(js(rows, heard=False), old, aud=None, sil=PAUSES(rows)); assert [t for t in names(new) if t != 'Opening'] == [t for _, t in rows[1:]], why


def test_a_mark_nobody_says_is_not_put_in():
    v = js([*NEW[:5], (5600, 'Interlude in Blue'), *NEW[5:]]); aud = AUD(); v['chapters'][5]['heard'] = False; new, why = judge(v, aud=aud); assert new is None and "'Interlude in Blue' stands in neither" in why
    v['chapters'][5]['heard'] = True; aud = AUD(sorted([*HAD, (5600, 'Interlude in Blue')])); assert 'Interlude in Blue' in names(judge(v, aud=aud)[0])


def test_never_fewer_chapters_than_audible():
    two = [(0, 'Opening Credits'), *[(t + 9, f'Chapter {i}') for i, t in enumerate(AT, 1)]]; more = AUD([*two[:5], (5500, 'The Letter'), *two[5:]]); new, why = judge(js(heard=False), two, aud=more, sil=PAUSES(NEW)); assert new is None and '16 chapters, Audible has 17' in why
    assert judge(js(heard=False), two, aud=AUD([(0, 'Opening Credits'), (20, 'Dedication'), (40, 'Epigraph'), *two[1:]]), sil=PAUSES(NEW))[0]   # front matter is no chapter


def test_pages_of_the_ebook_stay_out():
    for t in ('Other Titles', 'The Star Wars Legends Novels Timeline', 'Also by Ada Quill'): assert t not in names(judge(js([*NEW, (28000, t)]))[0]) and t not in names(judge(js([(0, t), *NEW[1:], (28000, t)], heard=False), [], aud=None, sil=PAUSES(NEW))[0])
    assert names(judge(js([*NEW, (28000, 'Other Titles')]), [*HAD[:-1], (28000, 'Other Titles'), HAD[-1]], aud=AUD([*HAD[:-1], (28000, 'Other Titles'), HAD[-1]]))[0]).count('Other Titles') == 1   # the book has it already


def test_a_chapter_of_the_book_at_the_wrong_place():
    """One number at two places: Audible decides ('How to Steal a Dragon's Sword': 'Chapter 8' of the book stood 15 minutes late; 'Into the Dark': the text had it ten minutes late)."""
    far = [(s + 700 if t == 'Chapter 8' else s, t) for s, t in NEW]; got, why = TM.merge(L(far), L(HAD), AUD(), NOISE, DUR, {s for s, _ in far}); assert names(got) == [t for _, t in HAD] and next(c['start'] for c in got if c['title'] == 'Chapter 8') <= AT[7] + 3, why   # the text is wrong, Audible and the book agree
    had = [(s + 850 if t == 'Chapter 8' else s, t) for s, t in HAD]; new, why = judge(js(), had); assert names(new) == [t for _, t in HAD] and next(c['start'] for c in new if c['title'] == 'Chapter 8') == AT[7] + JIT(8), why


SHARP = [(s - 1.5, s + 0.5) for s, _ in NEW[1:]] + [(x + 0.0, x + 1.2) for x in range(777, int(DUR), 2900)]
def moved(a, b=None): n = len(NEW) - 1; return [(s + a + ((b - a) * i / n if b is not None else 0) if i else s, t) for i, (s, t) in enumerate(NEW)]
@pytest.mark.parametrize('a, b', [(-8, None), (-15, None), (-20, None), (-5, None), (5, None), (8, None), (12, None), (0, 30), (0, -15), (-15, 0), (15, 0)])
def test_a_list_beside_the_pauses_is_shifted(a, b):
    """'The First Stop' 8 s, 'The Poppy War' and 'Stoner' 15 s early: Audible's list gives no better place, the pauses do."""
    near = AUD([(s + (a if b is None else 0) * (s > 0), t) for s, t in HAD]); assert TM.proven(L(NEW), AUD(), DUR) == '' and judge(js(), sil=SHARP)[0]
    assert judge(js(moved(a, b)), aud=near, sil=SHARP)[0] is None


# --- F3631: music before the chapters, no mark at a pause; the chain names the pause it heard after each announcement
MUSIC = [(s - 1.0 - 1.2 - i % 4 * .6, s - 1.0) for i, (s, _) in enumerate(NEW) if i] + NOISE
def said(rows): return {**js(rows), 'chapters': [{**c, 'pause': 1.2 + i % 4 * .6 if i else None} for i, c in enumerate(js(rows)['chapters'], -1)]}
FAR = [(s + 40, t) for s, t in HAD]   # no list of the book or of Audible says where the marks belong
@pytest.mark.parametrize('a, b, ok', [(0, None, 1), (15, None, 0), (-15, None, 0), (10, None, 0), (0, 30, 0), (0, -30, 0), (-15, 0, 0)])
def test_a_list_stands_where_the_file_says(a, b, ok):
    v = said(moved(a, b)); assert (TM.misplaced(v, L(FAR), None, MUSIC, DUR) == '') is bool(ok)
    assert (judge(v, HAD, aud=AUD([(s + (a if b is None else 0) * (s > 0), t) for s, t in HAD]), sil=MUSIC)[0] is not None) is bool(ok)
def test_music_after_the_pause_is_no_shift():
    """'Lies Sleeping': every announcement the same seconds behind its pause."""
    late = [(s - 9.0, s - 7.5) for s, _ in NEW[1:]] + NOISE; v = js(); assert 'shifted' in TM.misplaced(v, L(HAD), None, late, DUR) and not TM.misplaced(v, L(HAD), None, late, DUR, True)
def test_two_thirds_need_a_proof():
    """'Insomnia', 'Triss': nothing in the file says it; the book's own marks within 3 s do, a shifted list does not get past them."""
    assert 'of its three thirds' in TM.misplaced(js(), L(FAR), None, NOISE, DUR) and not TM.misplaced(js(), L(HAD), None, NOISE, DUR) and not TM.misplaced(js(), [], AUD(), NOISE, DUR) and not TM.misplaced(js(), [], None, SHARP, DUR)
    assert 'of its three thirds' in judge(js(), FAR, aud=AUD([(s + 5, t) for s, t in HAD]))[1] and 'shifted' in TM.misplaced(said(moved(15)), L(FAR), None, MUSIC, DUR) and 'no pauses' in TM.misplaced(js(), L(HAD), None, [], DUR)
def test_marks_alone_change_no_name(): got = names(judge(js([(s, t.replace('Chapter ', '') + ': The Boat of ' + 'abcdefghijklmnopq'[i]) for i, (s, t) in enumerate(NEW)][1:] and [(0, 'Opening'), *[(s, f'{i}: The Boat of {"abcdefghijklmnopq"[i]}') for i, (s, _) in enumerate(NEW) if i]]), [(s, t if not t.startswith('Ch') else f'{t[8:]}. The Boat of {"abcdefghijklmnopq"[int(t[8:])]}') for s, t in HAD])[0]); assert '3. The Boat of d' in got and len(got) == len(HAD)


def test_one_mark_beside_the_others():
    """'Ender in Exile' 23: 15 s late, its neighbours sit at their pauses; 'Mariel of Redwall' has music there, no pause says anything."""
    late = [(s + 12 if t == 'Chapter 7' else s, t) for s, t in NEW]; at = lambda sil: next(c['start'] for c in judge(js(late), aud=LONGER, sil=sil)[0] if c['title'] == 'Chapter 7')
    assert abs(at(SHARP) - 10050) <= 3 and at(NOISE) == late[7][0]


def test_pieces_lose_their_names():
    rows = [(0, 'Opening'), *[(s, f'{i:02}') for i, (s, _) in enumerate(NEW) if i]]; old = [(s, f'Glass Harbour {i + 1:02}-18') for i, (s, _) in enumerate([*NEW, (29000, '')])]; got = names(judge(js(rows), old, aud=AUD(HAD[:-2]))[0])
    assert [t for t in got if t != 'Opening'] == ['Prologue', *(f'Chapter {i}' for i in range(1, 17))]   # '01' as Audible calls it, the last piece goes; F3649: the prologue under 'Opening' is Audible's


# --- F3630: no chapter under two names (the six books the review of 359k2 found)
def near(rows, old, aud=None, sil=NOISE): return TM.merge(L(rows), L(old), aud or AUD(), sil, DUR, {s for s, _ in rows[1:]})
BODY = [(t, f'Chapter {i}') for i, t in enumerate(AT, 1)]
@pytest.mark.parametrize('first,text,want', [
    ([(0, 'Chapter 1')], [(0, 'Opening'), (103, 'Chapter One')], [(0, 'Opening'), (103, 'Chapter 1')]),                                                                                          # 'Master & Apprentice'
    ([(0, 'Into the Void - Chapter 1')], [(0, 'Opening'), (43, 'Epigraph'), (59, 'Chapter One: Dark Matters')], [(0, 'Opening'), (43, 'Epigraph'), (59, 'Into the Void - Chapter 1')]),
    ([(0, 'Opening Credits'), (52, 'One: In the Unknown Regions')], [(0, 'Opening'), (26, 'Chapter One')], [(0, 'Opening Credits'), (26, 'One: In the Unknown Regions')]),                       # 'Phasma'
    ([(0, 'Blood Ties'), (19, 'Dedication'), (47, 'Prologue: Felsoul Hold Ruins'), (310, 'Chapter 1')], [(0, 'Opening'), (18, 'Dedication'), (64, 'Prologue Felsoul Hold Ruins, Suramar'), (312, 'Chapter 1')],
     [(0, 'Blood Ties'), (18, 'Dedication'), (64, 'Prologue: Felsoul Hold Ruins'), (312, 'Chapter 1')]),
    ([(0, 'Opening Credits'), (300, 'Part I'), (303, 'Chapter 1')], [(0, 'Opening'), (290, 'Part 1'), (310, 'Chapter 1')], [(0, 'Opening Credits'), (290, 'Part I'), (310, 'Chapter 1')])])     # 'Insomnia'
def test_one_chapter_under_two_names(first, text, want):
    got, why = near([*text, *BODY[1:]], [*first, *BODY[1:]], AUD([(0, 'Opening Credits'), *BODY])); assert got and [(round(c['start']), c['title']) for c in got][:len(want) + 1] == [*want, (1500, 'Chapter 2')], (why, got and got[:4])


def test_a_piece_is_named_by_its_shifted_place():
    """'Queen's Hope': the file lacks 440 s before its last chapter, so Audible's 'Chapter 28' lay where the file has the piece behind it."""
    aud = AUD([(0, 'Opening Credits'), *[(t + 440 * (i == 16), n) for i, (t, n) in enumerate(BODY, 1)], (AT[15] + 880, 'The Girl'), (AT[15] + 1500, 'Credits')], DUR + 440)
    old = [(s, f"Queen's Hope - {i}") for i, (s, _) in enumerate([(0, ''), *BODY[:15], (AT[15] + 440, ''), (AT[15] + 1060, '')], 1)]; got, why = near([(0, 'Opening'), *BODY[:15], (AT[15], 'Chapter 16')], old, aud)
    assert got and names(got)[-3:] == ['Chapter 16', 'The Girl', 'Credits'] and names(got).count('Chapter 16') == 1, (why, got and got[-4:])


def test_the_last_look_for_twins(monkeypatch):
    for a, b in (('Chapter One', '1'), ('Part I', 'Part One: The Shore'), ('One: Dark', 'Kapitel 1'), ('Prologue: Night', 'PROLOG'), ('Book - Chapter XX', 'Chapter Twenty')): assert TM.ident(a) == TM.ident(b) is not None, (a, b)
    for t in ('One Day', 'The First One', 'Interlude 1', 'Part of the Plan', 'Mixed: A Tale', 'I: Robot'[:0] or 'Opening'): assert TM.ident(t) is None, t
    rows = [{'title': t} for t in ('Part One', 'Chapter 1', 'Chapter 2', 'Part Two', 'Chapter One', 'Chapter Two')]; assert TM.twice(rows) == (1, 4) and TM.twice(rows, rows) is None   # 'Tower Lord': the text itself counts anew
    monkeypatch.setattr(TM, '_lay', lambda old, new, *a: ([*[(c['start'], c['title']) for c in new], (27000, 'Chapter Four')], [])); assert 'would be the same chapter' in near(NEW, [(0, 'Opening'), *BODY], AUD([(0, 'Opening'), *BODY]))[1]


def test_the_title_of_the_book_is_no_name():
    """'Into the Void - Chapter 2' beside 'Chapter Two: The Great Journey'."""
    old = [(0, 'Opening Credits'), *[(t, f'The Shore - Chapter {i}') for i, t in enumerate(AT, 1)]]; rows = [(s, t if not i else f'{t}: The {"abcdefghijklmnopq"[i] * 3} Day') for i, (s, t) in enumerate(NEW)]; aud = AUD([(0, 'Opening Credits'), *BODY])
    assert names(near(rows, old, aud)[0])[1:] == [t for _, t in rows[1:]] and names(near(NEW, old, aud)[0])[1:3] == ['Chapter 1', 'Chapter 2']
    few = L([(0, 'Dawn - Chapter 1'), (9, 'Dusk - Chapter 2'), (20, 'Night - Chapter 3'), (30, 'Dawn')]); assert TM.bare(few) == few


WORDS = 'Boat Gull Storm Lamp Rope Island Letter Cellar Mast Priest Song Anchor Bell Wreck Widow Lighthouse'.split()
def test_never_two_countings():
    """F3632, 'Die Nornenkönigin': 368 tracks 'Kapitel N' and the 30 marks of the text became 'Kapitel 11 | 1 Unter fremdem Himmel | Kapitel 13 | ... | 2 In Ketten | Kapitel 25'."""
    text = [(0, 'Opening'), *[(t, f'{i} Der {w}') for i, (t, w) in enumerate(zip(AT, WORDS), 1)]]; sil = [(t - .6, t + .4) for t in AT] + NOISE
    tracks = L([(s, f'Kapitel {i}') for i, s in enumerate(sorted({0, *AT, *[x for x in range(0, int(DUR), 260) if min(abs(x - t) for t in AT) > 60]}), 1)])
    for aud in (None, AUD([(c['start'], c['title']) for c in tracks])): new, why = TM.merge(L(text), tracks, aud, sil, DUR, {s for s, _ in text}); assert new is None and ('two countings' in why or 'stand against' in why), why
    assert TM.mixed(L([(0, 'Kapitel 11'), (1, '1 Der Mast'), (2, 'Kapitel 13'), (3, '2 In Ketten'), (4, 'Kapitel 25')])) == (13, 2) and not TM.mixed(tracks)


def test_parts_may_count_anew():
    rows = [(0, 'Opening'), *[(t, f'Chapter {i % 8 + 1}: The {w}') for i, (t, w) in enumerate(zip(AT, WORDS))]]; had = [(0, 'Opening Credits'), *[(t + 6, f'Chapter {i % 8 + 1}') for i, t in enumerate(AT)]]; sil = [(t - .6, t + .4) for t in AT] + NOISE
    new, why = TM.merge(L(rows), L(had), AUD(had), sil, DUR, {s for s, _ in rows}); assert new and len(new) == len(rows) and not TM.mixed(new), why
    odd = [(0, 'Chapter 3'), (1, 'Chapter 2'), (2, 'Chapter 4')]; assert TM.mixed(L(odd)) == (3, 2) and not TM.mixed(L(odd), L(odd))   # the book itself is told in this order


def test_the_first_number_at_zero_is_the_opening():
    """'Champion of the Titan Games': 'Chapter 1' at 0, in the text the opening and 'Paradise' at 47 s."""
    at = [47, *AT[1:]]; rows = [(0, 'Opening'), *[(t, w) for t, w in zip(at, WORDS)]]; had = [(0 if i == 0 else t, f'Chapter {i + 1}') for i, t in enumerate(at)]; sil = [(t - .6, t + .4) for t in at] + NOISE
    new, why = TM.merge(L(rows), L(had), AUD(had), sil, DUR, {s for s, _ in rows}); assert names(new) == [t for _, t in rows], why


# --- F3638 / F3639 (pkg359n)
AUD_ = lambda rows, dur: ([(s, (rows[i + 1][0] if i + 1 < len(rows) else dur) - s, t) for i, (s, t) in enumerate(rows)], None, None)


@pytest.mark.parametrize('name, dur, mine, audible, want', [
    ('Dark Lord', 2586.8, [(0, 'Opening Credits'), (45.5, 'The Essential Legends Collection'), (144.7, 'Part I: The Outer Rim Sieges'), (152.6, 'Chapter 1: Murkhana'), (879.8, 'Chapter 2'), (1737.5, 'Chapter 3')],
     [(0, 'Opening Credits'), (45.5, 'The Essential Legends Collection'), (131.8, 'Part I: The Outer Rim Sieges'), (139.7, 'Chapter 1: Murkhana'), (880.5, 'Chapter 2'), (1730.7, 'Chapter 3')], [0, 45.5, 131.8, 139.7, 879.8, 1730.7]),
    ('Mossflower', 6600.0, [(0, 'Opening Credits'), (20.7, 'Prologue'), (163.9, 'Book One: Kotir'), (166.9, 'Chapter 1'), (708.0, 'Chapter 2'), (5891.9, 'Chapter 9')],
     [(0, 'Opening Credits'), (13.7, 'Prologue'), (149.5, 'Book One: Kotir'), (152.5, 'Chapter 1'), (713.0, 'Chapter 2'), (5877.3, 'Chapter 9')], [0, 13.7, 149.5, 152.5, 708.0, 5877.3]),
    ('Blood Ties', 20000.0, [(0, 'Blood Ties'), (18.2, 'Dedication'), (64.4, 'Prologue: Felsoul Hold'), (798.5, 'Chapter One: Light'), (18196.0, 'Chapter Nine: Nagrand')],
     [(0, 'Blood Ties: Intro'), (19.1, 'Dedication'), (47.2, 'Prologue: Felsoul Hold'), (792.4, 'Chapter One: Light'), (18184.3, 'Chapter Nine: Nagrand')], [0, 18.2, 47.2, 792.4, 18184.3]),
    ('Brotherhood', 1832.1, [(0, 'Chapter AA - Opening Credits'), (29.0, 'Chapter BB - Introduction'), (117.2, 'Chapter 01 - Ruug Quarnom'), (794.1, 'Chapter 02 - Anakin Skywalker')],
     [(0, 'Opening Credits'), (46.9, 'Prologue'), (116.1, 'Chapter 1: Ruug Quarnom'), (792.5, 'Chapter 2: Anakin Skywalker')], [0, 46.9, 116.1, 792.5]),
    ("The Traitor's Hand", 9543.0, [(0, 'Opening Credits'), (297.0, 'Chapter One'), (6606.0, 'Chapter Five'), (8639.6, 'Chapter Six')], [(0, 'Opening Credits'), (296.0, 'Chapter One'), (6605.0, 'Chapter Five'), (8095.0, 'Chapter Six')], [0, 296.0, 6605.0, 8639.6])])
def test_the_earlier_of_two_marks(name, dur, mine, audible, want):
    c = L(mine, dur); got, n = TM.beside_audible(c, AUD_(audible, dur), dur); at = [x['start'] for x in got]
    assert at == pytest.approx(want) and [x['title'] for x in got] == [t for _, t in mine] and [x['end'] for x in got[:-1]] == at[1:] and got[-1]['end'] == dur and n
    assert TM.beside_audible(got, AUD_(audible, dur), dur)[1] == 0                                   # a second look changes nothing
    assert TM.beside_audible(c, AUD_(audible, dur + 3), dur) == (c, 0) and TM.beside_audible(c, None, dur) == (c, 0)   # another length: another file


def test_no_two_marks_fall_together():
    c = L([(0, 'Opening'), (100.0, 'Chapter 1'), (110.0, 'The Gull'), (500.0, 'Chapter 2')], 900.0); got, _ = TM.beside_audible(c, AUD_([(0, 'Opening'), (100.0, 'The Gull'), (105.0, 'Chapter 1'), (495.0, 'Chapter 2')], 900.0), 900.0)
    at = [x['start'] for x in got]; assert all(b - a >= 1 for a, b in zip(at, at[1:])) and at[3] == 495.0


def test_the_credits_never_stand_before_a_chapter():
    """F3638 'The Traitor's Hand' (run 191841): chapters 6 to 21 moved by 820 s, the credits stayed at 31940 in the middle of chapter twenty."""
    import re
    st = [296, 1824, 3920, 5659, 6605, 8095, 9543, 11558, 12719, 13993, 15762, 17034, 18388, 20200, 21568, 24254, 25126, 27292, 28918, 30491, 31432]; nt = [297, 1825, 3921, 5660, 6606, 8639, 10087, 12380, 13541, 14815, 16585, 17856, 19211, 21022, 22391, 25076, 25949, 28115, 29742, 31315, 32255]
    w = 'One Two Three Four Five Six Seven Eight Nine Ten Eleven Twelve Thirteen Fourteen Fifteen Sixteen Seventeen Eighteen Nineteen Twenty Twenty-One'.split(); old = [(0, 'Opening Credits'), *((s, f'Chapter {x}') for s, x in zip(st, w)), (31940, 'End Credits')]; new = [(0, 'Opening'), *((s, f'Chapter {x}') for s, x in zip(nt, w))]
    for extra, want in (([], None), ([(31938.0, 31940.4)], None), ([(32761.0, 32763.5)], 32763)):
        sil = sorted([(t - 2.0, t) for t in nt] + extra); got, how = TM.merge(L(new, 33100.0), L(old, 33100.0), AUD_(old, 32270.0), sil, 33100.0); assert got, how
        end = [c for c in got if c['title'] == 'End Credits']; assert [c['title'] for c in got if c not in end][-1] == 'Chapter Twenty-One' and len(got) == 22 + len(end) and (not end if want is None else got[-1] is end[0] and abs(end[0]['start'] - want) < 4)


def test_cleaned_names_do_not_make_the_files_marks_yours():
    """F3640 'Perfect Shadow': the names were cleaned in ABS and, by our embed, in the file."""
    long_ = [{'start': i * 480.0, 'end': (i + 1) * 480.0, 'title': f'Brent Weeks - Perfect Shadow (Unabridged), Chapter {i + 1:02}'} for i in range(16)]; now = [dict(c, title=f'Chapter {i + 1}') for i, c in enumerate(long_)]
    d = lambda marks: {'media': {'audioFiles': [{'index': 1, 'duration': 7680.0, 'chapters': marks}]}}; j = {'source': A.CH_NAMES1251, 'of': '', 'old': long_, 'new': now}
    assert not TC.hand_set(d(now), now, j) and not TC.hand_set(d(long_), now, j) and TC.hand_set(d([dict(c, start=c['start'] * 1.1) for c in now]), now, j) and TC.hand_set(d(now), [dict(c, start=c['start'] * 1.1) for c in now], None)


def test_a_long_list_of_numbers_has_its_earlier_marks_too():
    """F3639 ('Dark Lord', 'Mossflower': 54 and 58 entries, nearly all 'Chapter 12'): only a list of tracks of Audible's is left alone."""
    at = [0.0]
    for i in range(54): at.append(at[-1] + 500 + 137 * (i % 7))
    dur = at[-1] + 900.0; n = lambda d, k=0: [(t + d * (i > 0), f'Chapter {i + 1 + k}') for i, t in enumerate(at)]
    got, k = TM.beside_audible(L(n(0), dur), AUD_(n(-9.5), dur), dur); assert k == 54 and got[5]['start'] == pytest.approx(at[5] - 9.5)
    got, k = TM.beside_audible(L(n(0), dur), AUD_(n(9.5), dur), dur); assert k == 0
    tracks = [(i * 180.0, f'{i + 1}') for i in range(int(dur // 180))]; assert TM.beside_audible(L(n(0), dur), AUD_(tracks, dur), dur)[1] == 0


def test_an_earlier_place_needs_a_proof():
    """F3639 ('Twilight Company' 38, 'The Magician's Apprentice' 4: an announcement was missed, the mark stood 8 to 18 s too early): heard or at a pause, else Audible's place counts."""
    mine = [(0, 'Opening'), (300.0, 'Chapter 1'), (900.0, 'Chapter 2'), (1500.0, 'Chapter 3')]; aud = AUD_([(0, 'Opening'), (312.0, 'Chapter 1'), (912.0, 'Chapter 2'), (1488.0, 'Chapter 3')], 2400.0)
    at = lambda *a: [c['start'] for c in TM.beside_audible(L(mine, 2400.0), aud, 2400.0, *a)[0]][1:]
    assert at([(100.0, 101.0)], ()) == [312.0, 912.0, 1488.0] and at([(298.0, 300.0)], ()) == [300.0, 912.0, 1488.0] and at([], [900.0]) == [312.0, 900.0, 1488.0]
    m = [dict(c) for c in js()['chapters']]; i = next(i for i, c in enumerate(m) if c['title'] == 'Chapter 5'); right = m[i]['start']; m[i].update(start=right - 12, heard=False)
    got = judge({**js(), 'chapters': m}, aud=AUD())[0]; assert abs(next(c['start'] for c in got if c['title'] == 'Chapter 5') - right) <= 3      # through the whole judging step
