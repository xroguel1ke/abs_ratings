"""F3644: one judgement on a book's own chapters, the same verdicts with an empty and an old file of verdicts, when a file counts as shortened, and who waits for the text."""
import json, pytest
import abs_ratings as A, chapter_verdict as V, text_chapters as TC, text_merge as TM, track_lists as TL
import test_f3614_f3615_verdict_names as N
from test_f3614_f3615_verdict_names import new   # noqa: F401
from test_f3643_pieces_and_counting import L, AUD, NUM, TEXT, REAL, quiet, long

D = 30000.0
JS = lambda rows, dur=D, **k: {'duration': dur, 'audio_bytes': 5, 'chapters': [{'start': s, 'title': t, **k} for s, t in rows]}
ITEM = {'media': {'audioFiles': [{'metadata': {'size': 5}}], 'metadata': {}}}
NOISE = quiet([], 400, D)


def go(rows, own, sil, aud=None, last=None): return TC._joined(JS(rows), ITEM, D, own, sil, aud, last or {})


@pytest.mark.parametrize('share, taken', [(7, True), (11, False)])
def test_a_list_is_refused_for_the_own_one_only_when_that_is_proven(share, taken):
    """'False Value', 'Needful Things': 64 % of the own marks at pauses, far from Audible's list - not proven, and no reason to refuse a proven list."""
    own = L([(s + (300 if i > share else 0) * bool(s), f'{i + 1}. The Gull {"abcdefghijkl"[i] * 3}') for i, (s, t) in enumerate(TEXT)], D); sil = sorted(quiet(REAL[1:], 400, D))
    assert V.own_good(own, D, sil) is not taken; got, why = go(TEXT, own, sil); assert bool(got) is taken, why
    assert taken or 'kept' in why


def test_the_verdict_and_the_text_ask_the_same(monkeypatch, new):
    """Whatever own_good says, the verdict says it, too."""
    for off in (0, 3, 4, 5, 6, 8, 11):
        c = L([(i * 1000 + 37 * (i % 3) + (90 if 0 < i <= off else 0), f'{i + 1}. The Gull') for i in range(12)], 12000.0); sil = quiet([i * 1000 + 37 * (i % 3) for i in range(1, 12)], 300, 12000); e, _, _ = new(c, sil=sil, size=off + 1)
        assert (e['v'] in V.GOOD) is V.own_good(c, 12000.0, sil, N.SOME), (off, e['why'])


def test_a_list_that_does_not_fit_gives_way():
    """'Anansi Boys' (the opening hides chapter one), 'The Hobbit': the own marks drift away; the names of the book stay, capitals do not."""
    own = L([(0, 'Opening Credits'), *((s * 1.012 + 20, f'Chapter {i}: The Gull {"abcdefghijklm"[i] * 3}') for i, s in enumerate(REAL[1:], 2))], D); rows = [(0, 'CHAPTER 1'), *((s, f'CHAPTER {i}: THE GULL {"ABCDEFGHIJKLM"[i] * 3}') for i, s in enumerate(REAL[1:], 2))]; sil = quiet(REAL[1:], 400, D)
    got, why = go(rows, own, sil); assert got and len(got) == 12 and [c['start'] for c in got] == REAL and got[3]['title'] == own[3]['title'], why
    assert go(rows, L([(s, f'The Gull {"abcdefghijklm"[i] * 3}') for i, s in enumerate(REAL)], D), sil)[0] is None                              # proven ones stay
    assert not TC.displaced(L([(0, 'Chapter 1'), (400, 'The Lost Glossary'), (1478, 'Chapter 2')], D), got) and TC.displaced(own, got)
    again = go(rows, got, sil, last={'source': 'text_chapters', 'new': got, 'old': own})[0]; assert again and A.same_chapters(again, got)          # the next look does not take it back


@pytest.mark.parametrize('a, b, same', [('Chapter 12: Machine-Gun Jetpack', 'Machine-Gun\u00a0Jetpack', True), ('Chapter 44: Random Sneeze Cell', 'Random Sneeze Call', True), ('Introduction to the 10th Edition', 'Introduction', True), ('Chapter 4', 'Chapter 5', False), ('Glossary', 'Epilogue', False)])
def test_alike(a, b, same): assert TC.alike(a, b) is same


@pytest.mark.parametrize('aud, ok', [
    ([(0, 'Chapter 1'), *((s, f'Chapter {i + 2}') for i, s in enumerate([14, *REAL[1:]]))], True),                     # 'Career of Evil': the opening is counted
    ([(s, f'Chapter {i + 1}') for i, s in enumerate(sorted([*REAL, 18500]))], True),                                   # 'The Hobbit': a cut inside chapter 9
    ([(s, f'Chapter {i + 1}') for i, s in enumerate([*REAL, 28400])], False),                                          # a long one behind the last
    ([(s, t) for (s, _), t in zip(sorted([*[(x, '') for x in REAL], (1000, '')]), ['Chapter 1: I', 'Chapter 1: II', *(f'Chapter {i}' for i in range(2, 13))])], True)])   # 'Evil Under the Sun'
def test_audible_counts_more(aud, ok): got, why = TC.chapter_list(JS([(s or 1, t) for s, t in TEXT]), D, quiet(REAL[1:], 400, D), AUD(aud, D)); assert bool(got) is ok, why


@pytest.mark.parametrize('first, ok', [(1478, True), (40, False)])
def test_a_long_opening_audible_has_too(first, ok):
    rows = [(0, 'Opening'), *((s, f'Chapter {i}') for i, s in enumerate(REAL[1:], 1))]; got, why = TC.chapter_list(JS(rows), D, quiet(REAL[1:], 400, D), AUD([(0, 'Opening Credits'), (first, 'Chapter 1'), *rows[2:]], D)); assert bool(got) is ok, why


def test_credits_are_no_pieces(new, monkeypatch):
    """'Smoke Bitten': 14 chapters of 41 min, as many as in the e-book, and the credits."""
    rows = [(0, 'Opening Credits'), *((15 + i * 2450, f'Chapter {i + 1}') for i in range(14)), (15 + 14 * 2450, 'End Credits')]; dur = 34365.0; c = L(rows, dur); long(monkeypatch, dur); assert TC.bulk(c) == 14 and TC.own_sides(c)
    monkeypatch.setattr(TL, 'text_of', lambda *a: (14, False)); assert new(c, AUD(rows, dur), sil=quiet([x['start'] for x in c[1:]], 300, dur))[0]['v'] == 'proven'


# --- orders
OFF = lambda: L([(i * 1000 + 37 * (i % 3) + 90 * bool(i), f'The Gull {"abcdefghijkl"[i] * 3}') for i in range(12)], 12000.0)
SIL = quiet([i * 1000 + 37 * (i % 3) for i in range(1, 12)], 300, 12000)


def says(tmp_path, why, iid='i'): (tmp_path / 'text_chapters_status.json').write_text(json.dumps({'books': [{'item_id': iid, 'why': why}]})); V._STATUS['at'] = None


def longer(extra, name='End Credits'): a = [list(r) for r in N.SOME[0]]; end = a[-1][0] + a[-1][1]; return [[*a, [end, float(extra), name]], 0, 0]


@pytest.mark.parametrize('why, iid, aud, settled, order, ask', [
    ('no table of contents', 'i', N.SOME, False, True, False), ('no table of contents', 'other', N.SOME, False, False, True),      # 'Genghis Khan': never asked
    ('computing', 'i', longer(2000, 'Chapter 13'), False, False, False),                                                            # 'Path of Destruction': far shorter, the chain is at it
    ('no table of contents', 'other', longer(2000, 'Chapter 13'), False, True, False),                                              # shortened: no waiting
    ('no table of contents', 'other', longer(2000), False, False, True),                                                            # 'Dragonsong': only the credits are missing
    ('no table of contents', 'other', longer(2000, 'Chapter 13'), True, False, True),                                               # the whole text was read in it
])
def test_who_waits(new, tmp_path, monkeypatch, why, iid, aud, settled, order, ask):
    says(tmp_path, why, iid); monkeypatch.setattr(A, 'settled1360', lambda *a, **k: settled); t = V.time.time(); e, o, _ = new(OFF(), aud, sil=SIL); assert (bool(o), bool(e.get('ask'))) == (order, ask) and bool(e.get('txt')) is not order, e['why']
    if not order: monkeypatch.setattr(V.time, 'time', lambda: t + 3 * 86400 + 60); assert new(OFF(), aud, sil=SIL, step='sweep')[1]   # three days, not longer


def test_without_real_chapters_at_audible_no_order(new):
    """'Rapport': opening, one story, the credits and an extra."""
    aud = AUD([(0, 'Opening Credits'), (30, 'The Gull'), (11000, 'End Credits'), (11060, 'About the Author')], 12400.0); e, o, _ = new(OFF(), aud, sil=SIL); assert not o and 'Audible has only' in e['why'] and e['ask']


def test_the_same_with_an_empty_and_an_old_file(new, tmp_path):
    """Main 2027-01-01: books that were right under older rules were never asked again (18 of them): every entry carries the version, a full check judges the others once anew - and only once."""
    pieces = L([(i * 280, f'Part {i + 1}') for i in range(12)], 3360.0 * 12000 / 3360); pieces = L([(i * 280, f'Part {i + 1}') for i in range(43)], 12000.0)
    for n, c in enumerate((pieces, OFF(), L([(i * 1000 + 37 * (i % 3), f'The Gull {i}') for i in range(12)], 12000.0))):
        sil = sorted(SIL + quiet([x['start'] for x in pieces[1:]])) if c is pieces else SIL; p = tmp_path / V.FILE; p.unlink(missing_ok=True); red = A.REDOWNLOAD_FILE; A.rw_json(red, {})
        clean, o1, _ = new(c, sil=sil, step='sweep', size=n + 1); keep = lambda e: {k: x for k, x in e.items() if k not in ('at', 'd', 's', 'ord', 'wt')}
        for old in ({'v': 'proven', 'why': '100% of the chapter starts at a pause', 'w': None}, {'v': 'unprovable', 'why': 'x', 'w': True, 'fix': 'old'}):
            A.rw_json(red, {}); d = json.loads(p.read_text()); d['l_i'] = {**{k: x for k, x in d['l_i'].items() if k not in ('r', 'w', 'ord', 'tl', 'num')}, **{k: x for k, x in old.items() if x}}; p.write_text(json.dumps(d)); e, o2, _ = new(c, sil=sil, step='sweep', size=n + 1)
            assert keep(e) == keep(clean) and bool(o1) == bool(o2) and e['r'] == V.RULES3644, (n, old)


def test_a_new_version_asks_everything_once(new, tmp_path, monkeypatch):
    """V.sweep itself: entries without the version are asked by the full check, not by the one after a single book, and only once."""
    good = L([(i * 1000 + 37 * (i % 3), f'The Gull {i}') for i in range(12)], 12000.0); new(good, sil=SIL, step='sweep')
    its = {k: {**N.item(dur=12000.0), 'id': k, 'updatedAt': 7, 'path': f'/x/{k}'} for k in ('good', 'bad')}
    for k, c in (('good', good), ('bad', OFF())): its[k]['media'] = {**its[k]['media'], 'chapters': c, 'numChapters': 12, 'size': len(k), 'metadata': {'title': k, 'asin': 'B1', 'language': 'English'}, 'tags': []}
    asked = []; monkeypatch.setattr(A, 'LIBRARY_IDS', ['l']); monkeypatch.setattr(A, 'ABS_URL', 'http://x')
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: type('R', (), {'json': lambda s: {'results': list(its.values())}})()})())
    def full(s, u, l): asked.extend(i['id'] for i in l); return [(i, its[i['id']], None) for i in l]
    def run(**k): asked.clear(); V.sweep(A, full, **k); return sorted(asked), {k: (e['v'], e['why'], e.get('w')) for k, e in V.load(A).items()}, sorted(A.rw_json(A.REDOWNLOAD_FILE, track=False) or {})
    (tmp_path / V.FILE).unlink(); A.rw_json(A.REDOWNLOAD_FILE, {}); q, clean, orders = run(); assert q == ['bad', 'good'] and orders == ['l_bad'] and clean['l_good'][0] == 'proven'
    d = V.load(A)
    for k in d: d[k] = {**{x: y for x, y in d[k].items() if x not in ('r', 'w', 'ord')}, 'v': 'proven', 'why': 'by older rules'}
    (tmp_path / V.FILE).write_text(json.dumps(d)); A.rw_json(A.REDOWNLOAD_FILE, {}); assert run(full=False)[0] == [] and run() == (['bad', 'good'], clean, orders) and 'good' not in run()[0]


def test_what_counts_as_lost():
    new_ = L([(0, 'Opening'), (183, 'Chapter 1: The Purge'), (5000, 'Chapter 2 The Debate'), (9000, 'SCHEMES')], D); old = lambda *r: L([(0, 'Opening Credits'), (150, '1. The Purge'), (5200, '2. The Debate'), *r], D)
    assert TC.gone(old((7000, 'Part Two')), new_) == '' and TC.gone(old((7000, 'Glossary')), new_) == 'Glossary' and not TC.alike('PART ONE', 'SCHEMES') and not TC.alike('1. Bataan', 'The Gull')
    assert TC.alike('1. Mussolini Gambles', 'Chapter Five: The Mediterranean - 1. Mussolini Gambles')
