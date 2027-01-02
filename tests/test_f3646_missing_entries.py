"""F3646: a list from the text that lacks a few entries of the book gets them, instead of being refused as a whole; where a place is not proven, or the list is shifted, it stays refused."""
import pytest
import text_chapters as TC, text_fill as TF
from test_f3643_pieces_and_counting import L, quiet, long   # noqa: F401
from test_f3644_one_judgement import D, NOISE, go

STARTS = [0, *(40 + 2300 * i + 37 * (i % 3) for i in range(12))]
NAME = lambda i: f'Chapter {i}: The Gull {"abcdefghijklm"[i] * 3}'
ROWS = [(0, 'Opening'), *((s, NAME(i)) for i, s in enumerate(STARTS[1:], 1))]
WIDE = lambda s: s * 1.002 + 5 if s else 0                                 # where the book has its marks: 5 to 65 s beside
BOOK = [(WIDE(s), t) for s, t in ROWS]
LATE = [(28000.0, 'Epilogue'), (29000.0, 'Glossary')]
SIL = sorted(quiet(STARTS[1:], 400, D)) + [(s - 4.0, s) for s, _ in LATE]
own = lambda more: L(sorted(BOOK + [(WIDE(s), t) for s, t in more]), D)
at = lambda got, t: next((round(c['start']) for c in got if t in c['title']), None)


def test_what_the_text_lacks_comes_from_the_book():
    """'The Novice', 'The Rogue', 'Fatal Alliance': epilogue and glossary; they stand at the pause of the file, not where the book had them."""
    got, why = go(ROWS, own(LATE), sorted(SIL)); assert got, why
    assert abs(at(got, 'Epilogue') - 28000) <= 2 and abs(at(got, 'Glossary') - 29000) <= 2 and len(got) == 15
    v, put = TF.fill({'chapters': [{'start': float(s), 'title': t} for s, t in ROWS]}, own(LATE), D, sorted(SIL)); assert put == ['Epilogue', 'Glossary'] and [c['start'] for c in v['chapters'][-2:]] == [28000.0, 29000.0] and not v['chapters'][-1]['heard']


def test_halves_of_chapters():
    """'Evil Under the Sun': 'Chapter 2: I' and 'Chapter 2: II', the text has only chapter 2."""
    rows = [(0, 'Opening'), *((s, f'Chapter {i}') for i, s in enumerate(STARTS[1:], 1))]; half = STARTS[2] + 900.0; sil = sorted([*quiet(STARTS[1:], 400, D), (half - 4, half)])
    book = L(sorted([(WIDE(s), t + ': I' * (t == 'Chapter 2')) for s, t in rows] + [(WIDE(half), 'Chapter 2: II')]), D); got, why = go(rows, book, sil); assert got, why
    assert at(got, 'Chapter 2: II') == round(half) and [c['title'] for c in got][2:4] == ['Chapter 2: I', 'Chapter 2: II']


def test_no_place_no_list():
    """Two pauses of the same length near the place and marks that drift: nothing is guessed."""
    drift = lambda s: s * 1.01 + 5 if s else 0; book = L([*((drift(s), t) for s, t in ROWS), (drift(28000.0), 'Epilogue')], D); sil = sorted([*quiet(STARTS[1:], 400, D), *((x - 2.0, x) for x in (27992.0, 27999.0, 28006.0))])
    got, why = go(ROWS, book, sil); assert got is None and "no safe place for 'Epilogue'" in why


@pytest.mark.parametrize('by', (5, 8, 12, 20, 60, -5, -12, -40))
def test_a_shifted_list_stays_refused(by):
    """'The Last Command', 'False Value': entries of the book prove no place of the text."""
    got, why = go([(s + by if s else 0, t) for s, t in ROWS], own(LATE), sorted(SIL)); assert got is None, why


def test_pairs_and_names():
    """'Wahre Wärme kommt von innen' is not '... von außen'; a part whose title hides the number of its first chapter ('Darth Plagueis'); 'II.' is the book's 'Part II' ('The Goldfinch')."""
    c = lambda s, t: {'start': float(s), 'title': t}
    assert not TF.same(c(0, 'Wahre Wärme kommt von innen'), c(0, 'Wahre Wärme kommt von außen')) and TF.same(c(0, 'Chapter 7 - Riders on the Storm'), c(9, '7: Riders on the Storm')) and not TF.same(c(0, 'Chapter 7'), c(0, 'Chapter 8'))
    text = [(0, 'Opening'), *((s, f'{i}: The Gull {"abcdefghijklm"[i] * 3}' if i != 5 else 'Part Two: The Storm') for i, s in enumerate(STARTS[1:], 1))]
    v, put = TF.fill({'chapters': [c(*r) for r in text]}, own([]), D, sorted(SIL)); assert put == [NAME(5)] and v['chapters'][5]['title'] == NAME(5) and v['chapters'][5]['both'] == f'Part Two: The Storm - {NAME(5)}'
    got, why = go(text, own([]), sorted(SIL)); assert got and got[5]['title'].startswith('Part Two: The Storm - Chapter 5'), why
    rows = [*ROWS, (28000.0, 'II.')]; v, _ = TF.fill({'chapters': [c(*r) for r in rows]}, own([(28000.0, 'Part II')]), D, sorted(SIL)); assert v['chapters'][-1]['title'] == 'Part II'


def test_most_must_be_there():
    few = [r for i, r in enumerate(ROWS) if i in (0, 1, 2, 3)]; v, why = TF.fill({'chapters': [{'start': float(s), 'title': t} for s, t in few]}, own(LATE), D, sorted(SIL)); assert v is None and why


def test_a_count_of_marks_loses_nothing():
    """'Career of Evil': the book only counts its marks, opening and thanks, too."""
    c = lambda ts: [{'start': i * 100.0, 'title': t} for i, t in enumerate(ts)]; text = c(['Opening', *map(str, range(1, 13)), 'Acknowledgments'])
    assert TC.counted(c([f'Chapter {i}' for i in range(1, 16)]), text)
    assert not TC.counted(c([f'Chapter {i}' for i in range(1, 15)] + ['The Lost Glossary']), text) and not TC.counted(c([f'Chapter {i}' for i in range(1, 16)]), text[:5] + text[6:])
    assert not TC.counted(c(['Chapter 1', 'Chapter 2: I', 'Chapter 2: II', *(f'Chapter {i}' for i in range(3, 15))]), text)


# --- F3647 (pkg359p2, findings of the review): the place of a part, no name lost, nothing left for the second run
T = lambda rows: {'chapters': [dict({'start': float(s), 'title': t}, **k) for s, t, k in ((*r, {})[:3] if len(r) == 2 else r for r in rows)]}


def test_a_part_stands_right_before_its_chapter():
    """'The Goldfinch': the chapter moved by a quarter of an hour, its part must move with it, not stay in the middle of the chapter before."""
    late = lambda s: s + 800 if s == STARTS[9] else s; rows = [(late(s), t) for s, t in ROWS]; book = own([(STARTS[9] - 14.0, 'Part IV')]); sil = sorted([*quiet(STARTS[1:], 400, D), (late(STARTS[9]) - 17.0, late(STARTS[9]) - 14.5), (STARTS[9] - 17.0, STARTS[9] - 13.0)])
    v, put = TF.fill(T(rows), book, D, sil); assert put == ['Part IV'] and next(c['start'] for c in v['chapters'] if c['title'] == 'Part IV') == late(STARTS[9]) - 14.5
    v, _ = TF.fill(T(ROWS), own([(STARTS[5] - 2.0, 'Part II')]), D, SIL); assert [c.get('both') for c in v['chapters'] if c['start'] == STARTS[5]] == [f'Part II - {NAME(5)}'] and len(v['chapters']) == len(ROWS)   # one place, both names


def test_an_unheard_first_entry_at_zero_proves_no_place():
    """'The Rogue': the chain put chapter 1 at 0, it begins behind the opening; 'The Goldfinch': the dedication came behind chapter 1."""
    rows = [(0, NAME(1)), *ROWS[2:]]; book = L([(0, 'Opening Credits'), (19.0, 'Dedication'), *BOOK[1:]], D); sil = sorted([*SIL, (17.0, 20.0)])
    v, put = TF.fill(T(rows), book, D, sil); got = [(round(c['start']), c['title']) for c in v['chapters']][:3]; assert [t for _, t in got] == ['Opening Credits', 'Dedication', NAME(1)] and got[0][0] == 0 < got[1][0] < got[2][0] == STARTS[1]


def test_never_behind_what_follows_it():
    """An entry whose place would lie behind the next entry of the book: no list."""
    rows = [(s, t) for s, t in ROWS]; gap = STARTS[6] - 100.0; book = own([(gap, 'The Lost Glossary'), (gap + 30.0, 'The Lost Map')]); sil = sorted([*quiet(STARTS[1:], 400, D), (gap + 4.0, gap + 8.0)])
    v, put = TF.fill(T(rows), book, D, sil); assert v is None or [c['title'] for c in v['chapters'] if 'Lost' in c['title']] == ['The Lost Glossary', 'The Lost Map']


@pytest.mark.parametrize('text, own_, want', [('Interlude', 'Interlude: Devaron', 'Interlude: Devaron'), ('Part Two', 'Part Two: Interlude: The Flotilla', 'Part Two: Interlude: The Flotilla'), ('Chapter Two', 'Chapter Two: The Outer Rim', 'Chapter Two: The Outer Rim'),
                                              ('Part One: The Great Disaster - Chapter One', 'Chapter One: Hyperspace', 'Part One: The Great Disaster - Chapter One: Hyperspace'), ('Chapter 37: The Favorite Son', 'Chapter 37 The Favourite Son', 'Chapter 37: The Favorite Son'),
                                              ('AN ARRIVAL', 'CHAPTER 2: AN ARRIVAL', 'CHAPTER 2: AN ARRIVAL'), ('II.', 'Part II', 'Part II'), ('12: The Storm', 'Chapter 12', '12: The Storm'), ('Chapter 2', 'Chapter 2: I', 'Chapter 2: I')])
def test_the_title_of_one_place_loses_no_name(text, own_, want): assert TF.titled(text, own_) == want == TF.titled(want, own_)


def test_what_would_be_lost():
    c = lambda *ts: [{'start': i * 9.0, 'title': t} for i, t in enumerate(ts)]
    assert TF.lost(c('Epigraph', 'Chapter 1'), c('Opening', 'Chapter 1')) == 'Epigraph' and TF.lost(c('Chapter 1', 'Part II'), c('Chapter 1', 'Chapter 2')) == 'Part II' and TF.lost(c('x', 'Interlude: Devaron'), c('x', 'Interlude: Naboo', 'Interlude')) == 'Interlude: Devaron'
    assert not TF.lost(c('Opening Credits', 'Chapter 1', 'Part II', 'End Credits'), c('1', 'Part Two - Chapter 2')) and not TF.lost(c('x', 'Acknowledgements'), c('x'), ['Acknowledgements'])


def test_the_second_run_changes_nothing():
    """'Light of the Jedi': the text has 'Part One: The Storm - Chapter One' and bare numbers, the book the names; with and without our line in the journal."""
    W = 'One Two Three Four Five Six Seven Eight Nine Ten Eleven Twelve'.split(); text = [(0, 'Opening'), *((s, ('Part One: The Storm - ' if i == 0 else '') + f'Chapter {W[i]}') for i, s in enumerate(STARTS[1:]))]
    book = L(sorted([(0, 'Opening Credits'), (WIDE(28000.0), 'Epilogue'), (WIDE(STARTS[1]) - 6.0, 'Part One: The Storm'), *((WIDE(s), f'Chapter {W[i]}: The Gull {"abcdefghijklm"[i] * 3}') for i, s in enumerate(STARTS[1:]))]), D)
    got, why = go(text, book, sorted(SIL)); assert got, why
    assert got[1]['title'] == 'Part One: The Storm - Chapter One: The Gull aaa' and len(got) == len(text) + 1 and sum('Chapter One' in c['title'] for c in got) == 1 and got[2]['title'] == 'Chapter Two: The Gull bbb'
    for last in (None, {'source': 'text_chapters', 'new': got, 'old': book}):
        x = go(text, got, sorted(SIL), last=last)[0]; assert x is None or [(c['start'], c['title']) for c in x] == [(c['start'], c['title']) for c in got]


# --- F3648 (pkg359q)
@pytest.mark.parametrize('front, at_start', [([], True), ([(1094.0, 'Part One')], True), ([(20.0, 'Foreword')], False), ([(400.0, 'Prologue: The Storm')], False)])
def test_nobody_has_18_minutes_of_credits(front, at_start):
    """'The Rogue': the chain has chapter 1 at the start of the file, the book behind 18 min of "Opening Credits". A foreword or a prologue of its own fills such a time: then the book is followed as before."""
    late = lambda s: s if s > STARTS[1] else 1100.0; rows = [(0, NAME(1)), *ROWS[2:]]; book = L(sorted([(0, 'Opening Credits'), *front, (1100.0, NAME(1)), *BOOK[2:]]), D); ks = TF.TMK(book); i = next(q for q, c in enumerate(book) if c['title'] == NAME(1))
    assert TF.credits3648(book, i, ks) is at_start
    if at_start:
        v, put = TF.fill(T(rows), book, D, sorted(SIL)); got = [(c['start'], c.get('both') or c['title']) for c in v['chapters']]
        assert got[0] == (0.0, f'Part One - {NAME(1)}' if front else NAME(1)) and got[1][0] == STARTS[2] and not any('Opening' in t for _, t in got)


def test_a_short_opening_is_followed():
    book = L([(0, 'Opening Credits'), (90.0, NAME(1)), *BOOK[2:]], D); assert not TF.credits3648(book, 1, TF.TMK(book))
