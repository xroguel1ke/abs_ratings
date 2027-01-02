"""F3649: a numbered chapter of Audible's list that the book lacks is noticed and put in; F3650: very many pauses, only long ones count."""
import pytest
import chapter_audio as CA, chapter_verdict as V, missing_chapters as MC

LIST = [(0, 15, 'Opening Credits'), (15, 1800, 'Chapter One'), (1815, 1300, 'Chapter Two'), (3115, 900, 'Chapter Three'), (4015, 4, 'Part Two'), (4019, 1100, 'Chapter Four'), (5119, 900, 'Chapter Five'), (6019, 700, 'Chapter Six'), (6719, 800, 'Chapter Seven'), (7519, 20, 'End Credits')]
DUR, REST = 7539.0, [(6019, 'Chapter Six'), (6719, 'Chapter Seven')]


def aud(rows=LIST): return ([list(r) for r in rows], 0, 0)
def chs(rows, off=0.0): rows = rows + REST if rows[-1][0] == 5119 and rows[-1][1][:3] != 'Dra' else rows; return [{'id': i, 'start': float(s) + (off if i else 0), 'end': float(rows[i + 1][0]) + off if i + 1 < len(rows) else DUR, 'title': t} for i, (s, t) in enumerate(rows)]
def titles(l): return [c['title'] for c in l]


def test_chapter_one_under_the_opening_credits():
    own = chs([(0, 'Opening Credits'), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4019, 'Chapter Four'), (5119, 'Chapter Five')])
    new, put = MC.look(own, aud(), DUR)
    assert put == ['Chapter One'] and (new[1]['start'], new[0]['end'], new[1]['end']) == (15, 15, 1815) and len(new) == 8
    assert MC.look(new, aud(), DUR) == (None, [])   # the second look finds nothing


def test_a_part_hides_its_first_chapter_and_the_pause_gives_the_place():
    own = chs([(0, 'Opening Credits'), (15, 'Chapter One'), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4015, 'Part Two'), (5119, 'Chapter Five')], 1.0)
    new, put = MC.look(own, aud(), DUR, [(4016.5, 4019.4)])
    assert put == ['Chapter Four'] and new[5]['start'] == 4019.4


def test_part_and_chapter_on_one_pause_share_the_mark():
    rows = [(s if t != 'Chapter Four' else 4016, l, t) for s, l, t in LIST]
    own = chs([(0, 'Opening Credits'), (15, 'Chapter One'), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4015, 'Part Two'), (5119, 'Chapter Five')])
    new, put = MC.look(own, aud(rows), DUR)
    assert put == ['Chapter Four'] and len(new) == 8 and new[4]['title'] == 'Part Two - Chapter Four' and MC.look(new, aud(rows), DUR) == (None, [])


@pytest.mark.parametrize('first', ['Chapter One', 'Part One - Chapter 1', '1. Chapter One'])
def test_a_name_that_holds_the_chapter_is_enough(first):
    assert MC.look(chs([(0, first), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4019, 'Chapter Four'), (5119, 'Chapter Five')]), aud(), DUR) == (None, [])


def test_numbers_of_files_and_other_counts_are_left_alone():
    at = (0, 1815, 3115, 4019, 5119)
    assert MC.look(chs([(s, f'{i + 1:03d}') for i, s in enumerate(at)]), aud(), DUR) == (None, [])
    assert MC.look(chs([(0, 'Opening Credits'), *((s, f'Chapter {i + 9}') for i, s in enumerate(at[1:]))]), aud(), DUR) == (None, [])   # a count of its own


def test_another_edition_and_a_mark_a_moment_later():
    own = chs([(0, 'Opening Credits'), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4019, 'Chapter Four'), (5119, 'Chapter Five')])
    assert MC.look(own, aud(), DUR + 400) == (None, [])
    assert MC.look(own[:1] + [{'start': 40.0, 'end': 1815.0, 'title': "Author's Note"}] + own[1:], aud(), DUR) == (None, [])   # the chapter under another name, 25 s later ('Grave Goods')


def test_audibles_list_on_the_pauses_keeps_every_chapter():
    own = chs([(0, 'Track 1'), (1815, 'Track 2'), (3115, 'Track 3'), (4015, 'Track 4'), (5119, 'Track 5')])
    named = [(s, l, t + (': Name ' + 'abcdefghij'[i] * 6 if t.startswith('Chapter') else '')) for i, (s, l, t) in enumerate(LIST)]
    sil = [(s - 2, s + .2) for s in (1815, 3115, 4015, 5119, 700, 2500)]
    new, why = CA.decide(own, DUR, aud(named), sil)
    assert new is None or any('Chapter Four' in t for t in titles(new)), why


def test_very_many_pauses_only_the_long_ones_count():
    dur = 20000.0; marks = [600.0 * i for i in range(1, 31)]; short = [(x, x + 1.1) for x in (i * 3.3 + .5 for i in range(6000))]
    far = [(a, b) for a, b in short if min(abs(a - m) for m in marks) > 4]; own = [{'start': s, 'end': s + 600, 'title': 'x'} for s in [0.0, *marks]]; own[-1]['end'] = dur
    sil = sorted(far + [(m - 2.5, m) for m in marks[:22]]); moved = [dict(c, start=c['start'] + (5 if c['start'] else 0)) for c in own]
    s, p = V.long_pauses(own, dur, sil); assert s >= .7 and p < 1e-9
    assert V.long_pauses(moved, dur, sil) is None   # 5 s further on: moved back it would fit better
    assert V.long_pauses(own, dur, [(m - 2.5, m) for m in marks]) is None   # an ordinary file
    assert V.judge(own, dur, sil, aligned=True)[0] == 'proven' and 'at a long one' in V.judge(own, dur, sil, aligned=True)[1]
    assert V.judge(moved, dur, sil, aligned=True)[0] != 'proven'


@pytest.mark.parametrize('locked', [False, True])
def test_the_verdict_notices_it_and_the_check_writes_it(tmp_path, monkeypatch, locked):
    """Marks at pauses, chapter one missing: 'proven' before. The check puts it in, once; a locked list stays, and never an order."""
    import json, abs_ratings as A, embed_new as EN
    own = chs([(0, 'Opening Credits'), (1815, 'Chapter Two'), (3115, 'Chapter Three'), (4019, 'Chapter Four'), (5119, 'Chapter Five')]); (tmp_path / 'cache').mkdir()
    (tmp_path / 'cache' / 'audible_chapters.json').write_text(json.dumps({'B1': {'aud': aud()}})); sil = [(s - 2.0, s + 0.2) for s in (15, 1815, 3115, 4019, 5119, 6019, 6719)] + [(s, s + 1.2) for s in (700, 1300, 2500)]
    for n, x in (('SCRIPT_DIR', str(tmp_path)), ('CHANGES_FILE', str(tmp_path / 'changes.jsonl')), ('REDOWNLOAD_FILE', str(tmp_path / 'r.json')), ('DRY_RUN', False), ('MATCH_CHAPTERS', True), ('LIBRARY_IDS', ['l']), ('MANUAL_FIELDS', {}), ('_JOURNAL_LAST', {}), ('CH_WRITTEN1251', set())): monkeypatch.setattr(A, n, x)
    monkeypatch.setattr(CA, 'known3614', lambda *a: sil); monkeypatch.setattr(EN, 'chapters_locked', lambda i: locked); monkeypatch.setattr(V, 'hands_off', lambda *a: locked); monkeypatch.setattr(A, 'redownload_add', lambda *a, **k: pytest.fail('ordered'), raising=False)
    book = {'id': 'i', 'libraryId': 'l', 'path': '/x/T', 'updatedAt': 7, 'media': {'duration': DUR, 'chapters': own, 'size': 1000, 'tags': [], 'metadata': {'title': 'T', 'asin': 'B1', 'language': 'English'}, 'audioFiles': [{'index': 1, 'duration': DUR, 'chapters': own, 'metadata': {'path': '/x/T/a.m4b', 'size': 1000, 'mtimeMs': 1}}]}}
    sent = []; R = lambda **j: type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: j})()
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: R(results=[{'id': 'i', 'path': '/x/T', 'updatedAt': 7, 'media': {'numChapters': len(book['media']['chapters']), 'metadata': {'title': 'T'}}}]), 'post': lambda s, u, json=None, **k: (sent.append(json['chapters']), book['media'].update(chapters=json['chapters']), R())[2]})())
    e = V.verdict(A, 'l_i', book, aud()); assert locked or e['v'] == 'unprovable' and e['gap'] and 'Chapter One' in e['why'] and not V.wanted3640(e)
    for _ in range(2): V.sweep(A, lambda s, u, its: [(x, book, None) for x in its])
    e = V.load(A)['l_i']; assert e['v'] in ('proven', 'computed') and not e.get('gap') and len(sent) == (0 if locked else 1)
    if not locked: assert titles(sent[0])[:3] == ['Opening Credits', 'Chapter One', 'Chapter Two'] and json.loads((tmp_path / 'changes.jsonl').read_text().splitlines()[-1])['source'] == MC.SOURCE
    monkeypatch.setattr(A, 'undone_chapters1251', lambda *a: True); book['media']['chapters'] = own; assert V.verdict(A, 'l_i', book, aud())['v'] in ('proven', 'computed')   # you took it back: it stays so
