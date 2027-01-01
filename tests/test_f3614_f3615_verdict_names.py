"""F3614 / F3615 (pkg359d): the pauses of a file are measured once, each book has a verdict on its chapters, and numbers give way to better names without moving a time."""
import json, os, types
import pytest
import abs_ratings as A, chapter_audio as CA, chapter_titles as T, chapter_verdict as V, embed_new as EN, ebook_meta as E


# --- the store of pauses
def item(path='/b/x.m4b', size=1000, t=1_700_000_000, dur=100.0, codec='aac', rate=64000): return {'id': 'i', 'libraryId': 'l', 'media': {'duration': dur, 'chapters': [], 'audioFiles': [{'index': 1, 'duration': dur, 'codec': codec, 'bitRate': rate, 'channels': 2, 'metadata': {'path': path, 'size': size, 'mtimeMs': t * 1000}}]}}


@pytest.fixture
def store(tmp_path, monkeypatch):
    d = tmp_path / 'cache' / 'silences'; d.mkdir(parents=True); monkeypatch.setattr(EN, 'load', lambda p: dict(emb)); emb = {}
    (d / CA._old3614('/b/x.m4b', 1000, 1_700_000_000)).write_text('[[10, 12], [50, 52]]'); return str(d), emb


def test_measured_once_and_renamed(store):
    d, _ = store; s = [(10, 12), (50, 52)]
    assert CA.known3614(item(path='/b/other.m4b'), d) is None   # nobody looked at it under its old name
    assert CA.known3614(item(), d) == s and CA.known3614(item(path='/b/renamed/y.m4b'), d) == s


def test_our_embed_keeps_them_a_swap_does_not(store):
    d, emb = store; assert CA.known3614(item(), d); new = dict(size=9000, t=1_700_100_000)
    assert CA.known3614(item(**new), d) is None    # nobody says that we wrote it
    from datetime import datetime
    emb['l_i'] = datetime.fromtimestamp(1_700_100_010).isoformat(timespec='seconds')
    assert CA.known3614(item(**new, codec='mp3'), d) is None and CA.known3614(item(**new, rate=128000), d) is None and CA.known3614(item(**new, dur=101.0), d) is None and CA.known3614(item(size=90_000_000, t=1_700_100_000), d) is None
    assert CA.known3614(item(**new), d) == [(10, 12), (50, 52)] and CA.known3614(item(size=9000, t=1_700_999_000), d) is None    # a later file is another one


def test_book_silences_uses_the_same_names(store, tmp_path, monkeypatch):
    d, _ = store; f = tmp_path / 'a.m4b'; f.write_bytes(b'x' * 10); read = []; monkeypatch.setattr(CA, 'FFMPEG', 'ffmpeg'); monkeypatch.setattr(CA, 'cache_path', lambda p: None); monkeypatch.setattr(CA, 'cache_only', lambda: False)
    monkeypatch.setattr(CA, 'split_silences807', lambda *a: read.append(1) or [(1.0, 2.0), (3.0, 4.0), (5.0, 6.0)]); t = int(os.stat(f).st_mtime); it = item(str(f), 10, t)
    monkeypatch.setattr(CA, 'audio_files', lambda i: [(a['metadata']['path'], a['duration']) for a in i['media']['audioFiles']])
    assert CA.book_silences(it, d) == CA.book_silences(it, d) == CA.known3614(it, d) and len(read) == 1
    g = tmp_path / 'b.m4b'; os.rename(f, g); assert CA.book_silences(item(str(g), 10, t), d) and len(read) == 1


# --- the verdict
def chs(n=20, l=600.0, name='Chapter {}'): return [{'id': i, 'start': i * l, 'end': (i + 1) * l, 'title': name.format(i + 1)} for i in range(n)]
SIL = [(600.0 * i - 1, 600.0 * i + 1) for i in range(1, 20)] + [(137.0 + 611 * i, 138.5 + 611 * i) for i in range(19)]


@pytest.mark.parametrize('c, kw, v, wish', [
    (chs(), {}, 'proven', False), (chs(), {'laid': True}, 'computed', False), ([], {}, 'unprovable', True), (chs(1, 12000.0), {}, 'unprovable', True), (chs(1, 12000.0), {'single': True}, 'proven', False),
    (chs(10), {}, 'unprovable', True), (chs(25), {}, 'unprovable', True), (chs(25, 480.0), {}, 'unprovable', True), (chs(25, 480.0), {'aligned': True}, 'unprovable', True)])
def test_verdict(c, kw, v, wish): r = V.judge(c, 12000.0, SIL, **kw); assert r[0] == v and r[3] is wish


def test_not_measured_is_open(): assert V.judge(chs(), 12000.0, None)[0] == 'open' and V.judge([], 12000.0, None)[0] == 'unprovable' and V.judge(chs(), 12000.0, [(1, 2)])[0] == 'unprovable'
def test_a_file_full_of_pauses_proves_nothing(): assert V.judge(chs(6, 2000.0), 12000.0, [(i * 2.0, i * 2.0 + 1.5) for i in range(6000)])[0] == 'usable'


def test_store_and_open(tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); (tmp_path / 'cache').mkdir(exist_ok=True)
    V.store(A, {'l_a': {'v': 'open'}, 'l_b': {'v': 'proven', 'num': True}, 'l_c': {'v': 'proven'}, 'l_d': {'v': 'unprovable', 'num': True}}); assert V.open_keys(str(tmp_path)) == ['l_a', 'l_b']
    (tmp_path / 'cache' / T.STATE).write_text(json.dumps({'l_b': {'q': 'x|y|1', 'ts': 1}})); assert V.open_keys(str(tmp_path)) == ['l_a']
    V.store(A, {'l_a': {'v': 'proven'}}, {'l_a'}); assert list(V.load(A)) == ['l_a'] and V.open_keys('/none') == []
    monkeypatch.setattr(A, 'DRY_RUN', True); V.store(A, {'l_z': {'v': 'open'}}); assert list(V.load(A)) == ['l_a']


# --- the names
LEN = [610, 840, 300, 1200, 450, 900, 700, 1010, 380, 660]; NAMES = ['The Long Road', 'A Guest', 'Smoke', 'The Third Door', 'Ashes', 'Two Brothers', 'The Ford', 'Night Watch', 'A Letter', 'Home']
def marks(ls=LEN, names=None):
    out, t = [], 0.0
    for i, l in enumerate(ls): out.append({'id': i, 'start': t, 'end': t + l, 'title': (names or [f'Chapter {k + 1}' for k in range(len(ls))])[i]}); t += l
    return out
def toc(names=NAMES, ls=LEN, rate=15, front=3000, depth=0):
    out, p = [[0, 'Cover', 0], [0, 'Copyright', 800]], front
    for n, l in zip(names, ls): out.append([depth, n, p]); p += int(l * rate)
    return {'toc': [*out, [0, 'About the Author', p]], 'len': p + 2000}
titles = lambda c: [x['title'] for x in c or []]
times = lambda c: [(x['start'], x['end']) for x in c]


def test_the_contents_of_the_ebook(): new = T.from_toc(marks(), toc()); assert titles(new) == NAMES and times(new) == times(marks())
def test_with_numbers(): n = [f'{i + 1}. {x}' for i, x in enumerate(NAMES)]; assert titles(T.from_toc(marks([600] * 10), toc(n, [600] * 10))) == n   # all the same length: the numbers say it
def test_same_lengths_without_numbers_prove_nothing(): assert T.from_toc(marks([600] * 10), toc(NAMES, [600] * 10)) is None
def test_other_lengths(): assert T.from_toc(marks(), toc(ls=LEN[::-1])) is None and T.from_toc(marks(), toc(rate=60)) is None
def test_credits_stay(): c = marks([20, *LEN, 30], ['Opening Credits', *[f'Chapter {i + 1}' for i in range(10)], 'End Credits']); assert titles(T.from_toc(c, toc())) == ['Opening Credits', *NAMES, 'End Credits']
def test_parts_above_the_chapters():
    m = toc(depth=1); m['toc'].insert(2, [0, 'Part One', 3000]); m['toc'].insert(8, [0, 'Part Two', m['toc'][8][2] - 50]); assert titles(T.from_toc(marks(), m)) == NAMES
@pytest.mark.parametrize('names', [[f'Part {i:03} of 233' for i in range(10)], [f'Chapter {i + 1}' for i in range(10)], [f'ch_{i}.xhtml' for i in range(10)], ['The Long Road'] * 10])
def test_no_names(names): assert T.from_toc(marks(), toc(names)) is None and T.grade(names) == 0


A_LIST = lambda names, ls=LEN: ([(sum(ls[:i]), l, n) for i, (l, n) in enumerate(zip(ls, names))], 0, 0)
def test_audible(): assert titles(T.from_audible(marks(), A_LIST(NAMES))) == NAMES and T.from_audible(marks(), A_LIST(NAMES, [l * 1.3 for l in LEN])) is None


CAPS, CUT = [n.upper() for n in NAMES], [n[:5] + '...' for n in NAMES]; OWN = [f'Own {n}' for n in NAMES]
@pytest.mark.parametrize('own, aud, eb, who', [(None, None, NAMES, 'ebook'), (None, NAMES, OWN, 'audible'), (OWN, NAMES, NAMES, ''), (None, CAPS, NAMES, 'ebook'), (None, CAPS, None, 'audible'), (CAPS, None, NAMES, 'ebook'), (CUT, NAMES, OWN, 'audible'),
                                               (CAPS, CUT, CAPS, ''), (None, None, None, '')])
def test_the_better_list_wins(own, aud, eb, who):
    f = lambda n: marks(names=n) if n else None; new, w = T.better(marks(names=own), f(aud), f(eb)); assert w == who and (titles(new) == {'audible': aud, 'ebook': eb}[who] if who else new is None)


@pytest.fixture
def lib(tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); (tmp_path / 'cache').mkdir(exist_ok=True); w, eb = [], {'id': 'e', 'path': '/data/media/books/ebooks/K/S/01 - T', 'size': 5, 'media': {'metadata': {'title': 'T', 'language': 'English'}}}
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(T, 'ebooks', lambda a: {E.folder_key739(eb['path']): eb}); monkeypatch.setattr(A, 'abs_set_chapters', lambda *a: w.append((titles(a[3]), a[5])) or True); monkeypatch.setattr(A, 'journal_last', lambda *a: {'source': 'chapter_check', 'new': marks()})
    for k, v in (('MATCH_CHAPTERS', True), ('MANUAL_FIELDS', {}), ('CH_WRITTEN1251', set()), ('DRY_RUN', False)): monkeypatch.setattr(A, k, v)
    d = item(dur=float(sum(LEN))); d['path'] = '/data/media/books/audiobooks/K/S/01 - T {N}'; d['media'].update(chapters=marks(), metadata={'title': 'T', 'language': 'English', 'asin': 'B1'}, tags=[])
    def go(v='proven', aud=None, read=lambda b: {'map': toc()}): w.clear(); T.run(A, [('l', d)], {'B1': {'aud': aud}}, {'l_i': {'v': v}}, read); return list(w)
    return go, d, eb


def test_run(lib):
    go, d, eb = lib; assert go('open') == go('unprovable') == [] and go() == [(NAMES, T.SOURCE)] and go() == []    # asked once
    d['media']['chapters'] = marks(); eb['size'] = 6; assert go() == [(NAMES, T.SOURCE)]    # another e-book file
def test_audible_first(lib): assert lib[0](aud=A_LIST(OWN), read=None) == [(OWN, T.SOURCE)]
@pytest.mark.parametrize('f', [lambda d, eb: eb['media']['metadata'].update(language='German'), lambda d, eb: eb['media']['metadata'].update(title='Other'), lambda d, eb: d['media'].update(tags=['lock_chapters']),
                               lambda d, eb: d['media'].update(chapters=marks(names=OWN)), lambda d, eb: d['media'].update(chapters=marks([600] * 11))])
def test_left_alone(lib, f): f(*lib[1:]); assert lib[0]() == []


def test_bare_numbers_of_yours_get_names(lib):
    """F3628, owner 2027-01-01 (before: left alone): nothing good is lost, no time moves."""
    A.MANUAL_FIELDS.update({'l_i': {'chapters': 1}}); assert [s for _, s in lib[0]()] == ['chapter_names3615']


def test_a_file_without_pauses_is_read_once_a_broken_one_three_times(tmp_path, monkeypatch):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'SILENCE_CACHE_DIR', str(tmp_path / 's')); monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(CA, 'audio_blocked', lambda i: False)
    d = item(dur=12000.0); d['media'].update(chapters=chs(), size=1000); monkeypatch.setattr(CA, 'book_silences', lambda *a: [(1, 2)]); got = V.measure(A, d); e = V.verdict(A, 'l_i', d, before=got)
    assert got['few'] and e['v'] == 'unprovable' and e['few'] and V.verdict(A, 'l_i', item(t=1_800_000_000, dur=12000.0) | {'media': {**item(t=1_800_000_000, dur=12000.0)['media'], 'chapters': chs(), 'size': 2000}}, before=e)['v'] == 'open'   # another file
    monkeypatch.setattr(CA, 'book_silences', lambda *a: None); assert V.measure(A, d) == {'miss': 1} and V.verdict(A, 'l_i', d, before={'miss': 2})['miss'] == 2
    (tmp_path / V.FILE).write_text(json.dumps({'l_i': {'v': 'open', 'miss': 2}, 'l_j': {'v': 'open', 'miss': 3}})); assert V.open_keys(str(tmp_path)) == ['l_i']
    monkeypatch.setattr(CA, 'audio_blocked', lambda i: True); assert V.measure(A, d) == {}


def test_pages_word_numbers_and_names_among_numbers():
    """Found in the count over the stock: 'COPYRIGHT' for the first mark, 'ONE' / 'TWO' as names, 'Prelude' replaced by a line of the contents."""
    assert T.from_toc(marks(), toc(['Copyright', *NAMES[1:]])) is None and not T.named('One Two Three Four Five Six Seven'.split()) and not T.named(['ONE', 'TWENTY-ONE', 'THREE', 'FOUR'])
    own = [f'Chapter {i + 1}' for i in range(10)]; own[0] = 'Prelude'; assert titles(T.from_toc(marks(names=own), toc())) == ['Prelude', *NAMES[1:]]


def test_a_file_listed_twice_is_not_asked_for_every_night(monkeypatch):
    monkeypatch.setattr(A, 'journal_last', lambda *a: None); d = item(dur=12000.0); d['media']['audioFiles'] *= 2; d['media']['chapters'] = chs(); assert CA.duplicate_audio(d) and V.verdict(A, 'l_i', d)['v'] == 'unprovable'


def test_the_file_marks_parts_the_contents_do_not():
    """'Gardens of the Moon': 'Book One' has a mark of its own; the numbers say which chapter is which, the lengths prove it."""
    ls, own = [20, *LEN[:4], 15, *LEN[4:7], 15, *LEN[7:], 15, 15, 15], []; n = iter(range(1, 11)); own = [f'Chapter {next(n)}' if l > 30 else f'Book {k}x' for k, l in enumerate(ls)]
    num = [f'{i + 1}. {x}' for i, x in enumerate(NAMES)]; got = titles(T.from_toc(marks(ls, own), toc(num))); assert [t for t in got if 'Book' not in t] == num and [t for t in got if 'Book' in t] == [t for t in own if 'Book' in t]
    assert T.from_toc(marks(ls, own), toc(num, LEN[::-1])) is None


# --- F3616
def at(ts, dur=12000.0): return [{'id': i, 'start': t, 'end': u, 'title': f'Chapter {i + 1}'} for i, (t, u) in enumerate(zip(ts, [*ts[1:], dur]))]
IRR = [0.0]
for _i in range(15): IRR.append(IRR[-1] + 500 + 37 * (_i * 7 % 11))
PAUSES = [(t - 2, t) for t in IRR[1:]] + [(t + 200, t + 201.2) for t in IRR]


def test_music_behind_every_pause():
    """'Mushoku Tensei 25' / 'Lies Sleeping': every mark the same seconds behind a pause; proven, no order to the chain."""
    r = V.judge(at([0.0, *(t + 7 for t in IRR[1:])]), 12000.0, PAUSES); assert r[0] == 'proven' and r[3] is False and (' s behind the end' in r[1])
    assert V.even(at([0.0, *(t - 20 for t in IRR[1:])]), 12000.0, PAUSES) is None and V.even(at([0.0, *(t + 7 + 9 * (i % 4) for i, t in enumerate(IRR[1:]))]), 12000.0, PAUSES) is None


def test_with_many_pauses_every_distance_fits():
    many = [(x * 3.0, x * 3.0 + 1.1) for x in range(4000)]; assert V.even(at([0.0, *(t + 7 for t in IRR[1:])]), 12000.0, many) is None
    assert V.even(at([0.0, 607.0]), 12000.0, [(598.0, 600.0)]) is None and V.even(at([0.0, 607.0, 1207.0]), 12000.0, [(x * 50.0, x * 50.0 + 2) for x in range(240)]) is None  # one or two marks prove nothing


def test_the_text_of_the_ebook(): r = V.judge(at([0.0, *(t + 90 + 31 * (i % 5) for i, t in enumerate(IRR[1:]))]), 12000.0, PAUSES, text=True); assert r[0] == 'computed' and r[3] is False


def test_a_better_list_is_asked_for_once(tmp_path, monkeypatch):
    """Audible's list as listed, 20 s before the pauses: put on the night list once; a check that leaves the list alone is not asked again. Yours stays."""
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(CA, 'known3614', lambda *a: PAUSES); d = item(dur=12000.0); d['media']['chapters'] = at([0.0, *(t - 20 for t in IRR[1:])])
    good = at(IRR); monkeypatch.setattr(CA, 'decide', lambda *a: (good, 'x')); monkeypatch.setattr(__import__('text_chapters'), 'hand_set', lambda *a: False); aud = [[['c', 1, 'Chapter 1']], 0, 0]
    e = V.verdict(A, 'l_i', d, aud); assert e['v'] == 'unprovable' and e['fix'] and V.NEXT in e['why'] and 'w' not in e
    f = V.verdict(A, 'l_i', d, aud, before=e); assert f['fix'] == e['fix'] and V.NEXT not in f['why'] and V.verdict(A, 'l_i', d, aud, before=f)['fix'] == e['fix']
    d['media']['tags'] = ['lock_chapters']; assert 'fix' not in V.verdict(A, 'l_i', d, aud)
    d['media']['tags'] = []; monkeypatch.setattr(__import__('text_chapters'), 'hand_set', lambda *a: True); assert V.verdict(A, 'l_i', d, aud)['fix']   # F3628: yours is plainly worse
    monkeypatch.setattr(__import__('text_chapters'), 'outdone3628', lambda *a: False); assert 'fix' not in V.verdict(A, 'l_i', d, aud)


# --- F3617: the first run of a new book
OFF = at([0.0, *(t + 90 + 31 * (i % 5) for i, t in enumerate(IRR[1:]))])


@pytest.fixture
def new(tmp_path, monkeypatch):
    """new(chapters, aud, sil=..., better=list) -> (entry, order, written lists); the same book again with again=True."""
    (tmp_path / 'cache').mkdir(exist_ok=True); w, st = [], {'blocked': False, 'known': True}
    for k, v in (('SCRIPT_DIR', str(tmp_path)), ('REDOWNLOAD_FILE', str(tmp_path / 'redownload.json')), ('DRY_RUN', False), ('MANUAL_FIELDS', {}), ('CH_WRITTEN1251', set()), ('CHAPTER_AUDIO', True), ('MATCH_CHAPTERS', True)): monkeypatch.setattr(A, k, v)
    monkeypatch.setattr(A, 'journal_last', lambda *a: {'source': st.get('src', 'chapter_check'), 'new': st['d']['media']['chapters'] if st.get('src') else w[-1]} if w or st.get('src') else None); monkeypatch.setattr(A, 'abs_set_chapters', lambda i, k, t, n, o, s: w.append(n) or True)
    monkeypatch.setattr(__import__('text_chapters'), 'hand_set', lambda *a: st.get('hand', False)); monkeypatch.setattr(T, 'ebooks', lambda a: {}); monkeypatch.setattr(E, 'A', A)
    monkeypatch.setattr(CA, 'audio_blocked', lambda i: st['blocked']); monkeypatch.setattr(CA, 'known3614', lambda *a: st['sil'] if st['known'] else None); monkeypatch.setattr(CA, 'book_silences', lambda *a: None)
    night = []; monkeypatch.setattr(A, 'refine_update712', lambda add=None, drop=(): night.extend(add or {}))
    def go(c, aud=None, sil=PAUSES, better=None, size=1000, t=1_700_000_000, step='import', **s):
        st.update(s, sil=sil); d = item(dur=12000.0, size=size, t=t); d['media'].update(chapters=c, size=size, metadata={'title': 'T', 'asin': 'B1' if aud else None, 'language': 'English'}, tags=[]); st['d'] = d
        monkeypatch.setattr(CA, 'decide', lambda *a: (better, 'x'))
        if step == 'import': V.after_import(A, 'l_i', d, aud)
        else: had = V.load(A).get('l_i'); V.store(A, {'l_i': V.order(A, 'l_i', d, V.verdict(A, 'l_i', d, aud, before=had), had)})
        return V.load(A)['l_i'], (A.rw_json(A.REDOWNLOAD_FILE) or {}).get('l_i'), w
    go.night = night; return go


AU = [[[n * 600.0, 600.0, 'Chapter 1'] for n in range(5)], 0, 0]
def test_new_right(new): e, o, w = new(at(IRR), AU); assert e['v'] == 'proven' and not o and not w and 'new' not in e
def test_new_can_be_set(new): e, o, w = new(at([0.0, *(t - 20 for t in IRR[1:])]), AU, better=at(IRR)); assert w == [at(IRR)] and e['v'] in ('proven', 'computed') and not o and 'fix' not in e
def test_new_cannot_be_set(new): e, o, w = new(OFF, AU); assert e['v'] == 'unprovable' and not w and (o['kind'], o['asin'], o['by'], o['share']) == ('chapters', 'B1', V.BY, e['share']) and 'pause' in o['reason'] and e['ord'] == e['f']
def test_new_music(new): e, o, _ = new(at([0.0, *(t + 7 for t in IRR[1:])]), AU); assert e['v'] == 'proven' and not o
def test_new_without_a_list_at_audible(new): e, o, _ = new(OFF); assert o['asin'] is None and o['kind'] == 'chapters'; e, o, _ = new(at(IRR), size=2, t=1_800_000_000); assert e['v'] == 'proven' and not o
def test_new_no_order(new):
    assert new(at([0.0, *(t if i > 2 else t + 90 for i, t in enumerate(IRR[1:]))]))[0]['v'] in ('proven', 'usable') and new(at([0.0, *(t if i > 3 else t + 90 for i, t in enumerate(IRR[1:8]))]))[1]   # three lie elsewhere of fifteen; four of seven
    assert not new(at([0.0]), size=9, t=1_700_000_001, hand=True)[1] and not new(OFF, size=9, t=1_700_000_001, hand=True)[1] and not new(OFF, hand=False, src='text_chapters')[1]


def test_one_order_per_file_and_taken_back(new):
    _, o, _ = new(OFF, AU); A.redownload_clear('l_i', {'chapters'}); A.redownload_clear('l_i'); assert (A.rw_json(A.REDOWNLOAD_FILE) or {}).get('l_i')                            # the other checks of the same run leave it
    A.rw_json(A.REDOWNLOAD_FILE, {}); e, o, _ = new(OFF, AU, step='sweep'); assert not o and e['ord']                                                                                # the chain is done with it: not again for this file
    e, o, _ = new(OFF, AU, size=5000, t=1_800_000_000, step='sweep'); assert o and e['ord'] == e['f']                                                                                  # another file: the same way again
    e, o, _ = new(OFF, AU, size=5000, t=1_800_000_000, step='sweep', src='text_chapters'); assert e['v'] == 'computed' and not o and 'ord' not in e                                     # the text of the e-book has come
def test_by_night(new):
    e, o, _ = new(OFF, AU, blocked=True, known=False); assert e['v'] == 'open' and e['new'] and not o and new.night == ['l_i']; e, o, _ = new(OFF, AU, known=True, step='sweep'); assert o and 'new' not in e
def test_the_stock_gets_no_order(new):
    e, o, _ = new(OFF, AU, step='sweep'); assert e['w'] and not o and 'new' not in e; A.rw_json(A.REDOWNLOAD_FILE, {'l_i': {'kind': 'incomplete'}}); assert new(OFF, AU)[1] == {'kind': 'incomplete'}   # an order that stands is not doubled


def test_what_counts_as_elsewhere(new):
    """Half of the marks 2.5 s beside a pause or at a short one: usable. In a file full of pauses the same says nothing."""
    c = at([0.0, *(t + 3 * (i % 2) for i, t in enumerate(IRR[1:]))]); assert V.judge(c, 12000.0, PAUSES)[0] == 'usable'
    short = [(t - 0.7, t) if i % 2 else (t - 2, t) for i, t in enumerate(IRR[1:])] + PAUSES[15:]; assert V.judge(at(IRR), 12000.0, short)[0] in ('usable', 'proven') and V.beside(at(IRR), 12000.0, short) == (0, True)
    dense = [(x * 6.0, x * 6.0 + 0.7) for x in range(2000)]; assert V.beside(OFF, 12000.0, dense)[1] is False
def test_hardly_any_pauses_has_its_own_reason(new): e, o, _ = new(at(IRR), AU, sil=[(1, 3)]); assert o['reason'].startswith(V.NOT_MEASURABLE) and e['v'] == 'unprovable'


CUT = [f'{x} went away...' for x in NAMES]
def test_what_says_no_more_does_not_come():
    """F3626: 'Blood over Bright Haven', 'Prism Cloud', 'The Betrayed' (three dots became two), 'The Massacre of Mankind' (Audible calls its prologue 'Opening Credits')."""
    assert T.better(marks(names=CUT), T.from_audible(marks(names=CUT), A_LIST([x[:-1] for x in CUT])), None) == (None, '') and T.grade([x[:-1] for x in CUT]) == 1
    for own, theirs, out in (('Prologue', 'Opening Credits', 'Prologue'), ('Part 1', 'Opening Credits', 'Part 1'), ('Epilogue', 'End Credits', 'Epilogue'), ('Chapter 1', 'Opening Credits', 'Opening Credits'), ('Prologue', 'Prologue: The Boat', 'Prologue: The Boat')):
        got = T.from_audible(marks(names=[own, *[f'Chapter {i}' for i in range(2, 11)]]), A_LIST([theirs, *NAMES[1:]])); assert titles(got) == [out, *NAMES[1:]]
    assert not T.stays('THE LONG ROAD', 'The Long Road') and not T.stays('', '...') and T.stays('The Long Road', 'The Long Road...') and not T.stays('Opening', 'Opening Credits')


@pytest.mark.parametrize('here', [True, False])
def test_what_it_took_before_comes_back(lib, monkeypatch, here):
    go, d, _ = lib; old = marks(names=['Prologue', 'Away it went...', *[f'Chapter {i}' for i in range(3, 11)]]); new = marks(names=['Opening Credits', 'Away it went..', *NAMES[2:]]); want = ['Prologue', 'Away it went...', *NAMES[2:]]; j = {'source': T.SOURCE, 'old': old, 'new': new}
    d['media']['chapters'] = new; d['libraryId'] = 'l'; J = {('l_i', 'chapters'): j, ('l_x', 'title'): {'source': 'x'}, '_': True}; monkeypatch.setattr(A, '_JOURNAL_LAST', J); monkeypatch.setattr(A, 'journal_last', lambda k, f: J.get((k, f))); asked = []; w = []
    monkeypatch.setattr(A, 'abs_set_chapters', lambda *a: w.append((titles(a[3]), times(a[3]) == times(new), a[5])) or True)
    run = lambda: T.run(A, [('l', d)] if here else [], {}, {}, load=lambda s, u, its: asked.append([x['id'] for x in its]) or [(its[0], d, None)])
    for block in (lambda: d['media'].update(tags=['lock_chapters']), lambda: A.MANUAL_FIELDS.update({'l_i': {'chapters': 1}}), lambda: A.CH_WRITTEN1251.add('l_i'), lambda: d['media'].update(chapters=marks(names=OWN))):
        block(); assert run() == 0 and not w; d['media'].update(tags=[], chapters=new); A.MANUAL_FIELDS.clear(); A.CH_WRITTEN1251.clear()
    asked.clear(); assert run() == 1 and w == [(want, True, T.BACK)] and asked == ([] if here else [['i']])
    J[('l_i', 'chapters')] = {'source': T.BACK, 'old': new, 'new': marks(names=want)}; d['media']['chapters'] = marks(names=want); assert run() == 0 and len(w) == 1 and T.back3626({**j, 'source': 'chapter_check'}) is None and T.back3626({**j, 'old': old[1:]}) is None


def test_no_order_where_audible_has_no_more(new):
    """F3626: 'The Guernsey Literary and Potato Peel Pie Society' (two parts in eight hours)."""
    two = [[[0.0, 6000.0, 'Part One'], [6000.0, 6000.0, 'Part Two']], 0, 0]; far = [[[n * 11000.0, 11000.0, f'Part {n}'] for n in range(6)], 0, 0]
    assert CA.few_there3626(two) and CA.few_there3626(far) and not CA.few_there3626(AU) and not CA.few_there3626(None) and not CA.few_there3626([[], 0, 0])
    e, o, _ = new(OFF, two); assert e['v'] == 'unprovable' and not o and 'w' not in e and e['why'].endswith('; Audible has only 2 chapters'); assert new(OFF, AU, size=7, t=1_800_000_000)[1]


@pytest.mark.parametrize('few, why, drama, order', [(False, 'no safe alignment', False, True), (True, 'no safe alignment', False, False), (True, CA.PLAYED3618, True, False), (False, CA.PLAYED3618, True, False)])
def test_the_chapter_check_orders_nothing_either(monkeypatch, caplog, few, why, drama, order):
    import test_behaviour_r74 as R
    had = [{'id': 0, 'start': 0.0, 'end': R.DUR, 'title': 'Saltmarsh'}]; monkeypatch.setattr(R.A, 'short_single698', lambda *a: False)
    if few: monkeypatch.setattr(R, 'AUD', ([(0.0, R.DUR / 2, 'Part One'), (R.DUR / 2, R.DUR / 2, 'Part Two')], *R.AUD[1:]))
    monkeypatch.setattr(CA, 'played3618', lambda d: drama); caplog.set_level('INFO'); R._run(monkeypatch, [R._book('g', had)], decide=(None, why))
    assert ('handed to the audiobook chain' in caplog.text) is order and ('no download order (F3626)' in caplog.text) is not order


def test_an_entry_gives_its_name_only_to_a_mark_of_its_own_length():
    """F3634 'Bloodlands': nine of ten lengths fit, the last mark is 'NUMBERS AND TERMS' and Audible's last entry the afterword this file does not hold."""
    w = ['Hitler and Stalin', 'The Soviet Famines', 'Class Terror', 'National Terror', 'Molotov-Ribbentrop Europe', 'The Economics of Apocalypse', 'Final Solution', 'Holocaust and Revenge', 'The Nazi Death Factories', 'Resistance and Incineration', 'Ethnic Cleansings', 'Stalinist Anti-Semitism', 'Humanity']
    ls = [3000.0 + 700 * (i * 5 % 13) for i in range(13)] + [1222.0]
    def book(names, ls=ls):
        out, t = [], 0.0
        for i, (n, l) in enumerate(zip(names, ls)): out.append({'id': i, 'start': t, 'end': t + l, 'title': n}); t += l
        return out
    aud = lambda last, l: ([[0.0, x, n] for x, n in zip([*ls[:-1], l], [*w, last])],)
    AFTER = 'Afterword to The Second Paperback Edition'; old = [x.upper() for x in w]
    got = [c['title'] for c in T.from_audible(book([*old, 'NUMBERS AND TERMS']), aud(AFTER, 3438.0))]; assert got == [*w, 'NUMBERS AND TERMS']
    for last, a, l, want in (('NUMBERS AND TERMS', 'Numbers and Terms', 1900.0, 'Numbers and Terms'), ('Chapter 14', AFTER, 3438.0, AFTER), ('NUMBERS AND TERMS', AFTER, 1222.0, AFTER), ('NUMBERS AND T...', 'Chapter 14: Numbers and Terms', 1900.0, 'Chapter 14: Numbers and Terms')):
        assert T.from_audible(book([*old, last]), aud(a, l))[-1]['title'] == want, (last, a)
    assert not T.says('Ash', 'The Crash') and not T.says('', 'x') and T.says('The Long Ro...', 'Chapter 4: The Long Road') and T.says('BLOODLANDS', 'Blood Lands')


SET3635, LAST3635 = A.abs_set_chapters, A.journal_last
REASON = 'the chapters cannot be proven on this file: '


def test_chapters_of_the_same_run_are_judged(new, tmp_path, monkeypatch):
    """F3635 'Opal' (run 163206): the journal had been read, then the book step wrote three chapters, and the verdict ordered another file for 'no chapters'."""
    monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); (tmp_path / 'changes.jsonl').write_text(''); monkeypatch.setattr(A, '_JOURNAL_LAST', {}); monkeypatch.setattr(A, 'journal_last', LAST3635)
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'post': lambda s, u, **k: type('R', (), {'status_code': 200, 'text': ''})()})())
    assert LAST3635('l_i', 'chapters') is None and A._JOURNAL_LAST; got = at(IRR); assert SET3635('i', 'l_i', 'Opal', got, [], 'audible_chapters')
    assert A.same_chapters(LAST3635('l_i', 'chapters')['new'], got) and A.chapter_source1251('l_i') == 'audible_chapters'
    e, o, _ = new([]); assert e['n'] == len(got) and e['v'] in V.GOOD and not o
    names_ = [dict(c, title=f'The {c["title"]}') for c in got]; assert SET3635('i', 'l_i', 'Opal', names_, got, 'chapter_names3615') and A.chapter_source1251('l_i') == 'audible_chapters'   # only names: whose list it is stays known
    monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'PLANNED_FILE', str(tmp_path / 'planned.jsonl')); SET3635('i', 'l_i', 'Opal', got, names_, 'audible_chapters'); assert LAST3635('l_i', 'chapters')['new'][0]['title'] == 'The Chapter 1'


def test_an_order_whose_reason_is_gone_is_taken_back(new):
    """F3635: other chapters than the order speaks of - decided anew, whatever the verdict is."""
    off = lambda d: at([0.0, *(t + 90 + d + 41 * (i % 5) for i, t in enumerate(IRR[1:]))]); e, o, _ = new([]); assert o['reason'] == REASON + 'no chapters' and e['ord']
    e, o, _ = new([], step='sweep'); assert o and e['ord']                                                        # nothing has changed: one order per file
    bad = off(0); e, o, _ = new(bad, step='sweep'); assert e['v'] == 'unprovable' and e['ord'] and o['chapters'] == len(bad) and 'no chapters' not in o['reason'] and o['reason'].startswith(REASON)
    first = o['updated'], o['list']; e, o, _ = new(bad, step='sweep'); assert (o['updated'], o['list']) == first
    e, o, _ = new(off(25), step='sweep'); assert o['list'] != first[1]                                            # as many, but elsewhere
    e, o, _ = new(at(IRR), step='sweep'); assert e['v'] in V.GOOD and not o and 'ord' not in e


@pytest.mark.parametrize('v, why, stays', [('unsure', 'may be chance', False), ('open', 'the file was never measured', True), ('unprovable', 'x' + V.NEXT, True)])
def test_no_order_without_a_reason(new, monkeypatch, v, why, stays):
    e, o, _ = new([]); d = item(dur=12000.0); d['media'].update(chapters=at(IRR[:4])); b = dict(V.load(A)['l_i']); assert o
    e = V.order(A, 'l_i', d, {'v': v, 'why': why, 'n': 4, 'f': b['f']}, b); assert 'l_i' not in A.rw_json(A.REDOWNLOAD_FILE) and 'ord' not in e and bool(e.get('new')) is stays   # decided when it is measured / written


def test_an_order_of_another_program_stays(new):
    e, o, _ = new([]); q = A.rw_json(A.REDOWNLOAD_FILE); q['l_i'].update(by='chain', kind='incomplete'); A.rw_json(A.REDOWNLOAD_FILE, q)
    e, o, _ = new(at(IRR), step='sweep'); assert o['by'] == 'chain'


@pytest.mark.parametrize('source', ['text_chapters', 'chapter_check', 'audible_chapters_audio'])
def test_the_sweep_judges_what_the_check_has_written(new, tmp_path, monkeypatch, source):
    """F3637 (run 191841): the check wrote lists from the text, updatedAt stayed the same, and the book was 'unprovable' as before; then the order goes, too. Also a write of an earlier run."""
    monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); (tmp_path / 'changes.jsonl').write_text(''); monkeypatch.setattr(A, '_JOURNAL_LAST', {}); monkeypatch.setattr(A, 'LIBRARY_IDS', ['l'])
    bad = at([0.0, *(t + 90 + 41 * (i % 5) for i, t in enumerate(IRR[1:]))]); new(bad); monkeypatch.setattr(A, 'journal_last', LAST3635); book = item(dur=12000.0); book['updatedAt'] = 7; book['media'].update(chapters=bad, size=1000, metadata={'title': 'T', 'asin': None, 'language': 'English'}, tags=[])
    R = lambda **j: type('R', (), {'status_code': 200, 'text': '', 'json': lambda s: j})(); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: R(results=[{"id": "i", "updatedAt": 7, **({"media": {"numChapters": num[0]}} if num else {})}]), 'post': lambda s, u, **k: R()})())
    num = []; seen = []; full = lambda s, u, its: [(seen.append(x['id']), (x, book, None))[1] for x in its]; go = lambda: (seen.clear(), V.sweep(A, full), V.load(A)['l_i'])[2]
    e = go(); assert e['v'] == 'unprovable' and 'l_i' in A.rw_json(A.REDOWNLOAD_FILE); V.store(A, {'l_i': {k: x for k, x in e.items() if k != 'ord'}}); go(); assert seen == []   # nothing has changed: not asked again
    V.store(A, {'l_i': e}); assert LAST3635('l_i', 'chapters') is None; good = at(IRR); assert SET3635('i', 'l_i', 'T', good, bad, source); book['media']['chapters'] = good
    e = go(); assert seen == ['i'] and e['v'] in V.GOOD and e['n'] == len(good) and 'l_i' not in A.rw_json(A.REDOWNLOAD_FILE); go(); assert seen == []
    A._JOURNAL_LAST.clear(); go(); assert seen == []                                                                         # the next run reads the same time in the journal
    old = {k: x for k, x in e.items() if k != 'j'}; V.store(A, {'l_i': {**old, 'v': 'unprovable'}}); assert go()['v'] in V.GOOD and seen == ['i']      # entries from before: written on the day of the verdict or later
    V.store(A, {'l_i': {**old, 'at': '2099-01-01'}}); go(); assert seen == []
    num[:] = [3]; go(); assert seen == ["i"]; num[:] = [len(good)]; go(); assert seen == []                                     # other chapters that no program of ours wrote
