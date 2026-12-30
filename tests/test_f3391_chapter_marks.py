"""F3391-F3394: the chapter list of the old file stays on a replaced one, or stops before the end; the marks inside the file, Audible's further chapters or the end of the file put it right, only when the pauses prove it. F3395: the first genre of a row."""
import json, os, random, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, chapter_marks as M, chapter_audio as CA, row_front as RF

R = random.Random(3391); LENS = [round(R.uniform(420, 2600), 1) for _ in range(24)]
AT = [round(sum(LENS[:i]), 1) for i in range(25)]; DUR = AT[-1]
SIL = sorted([(t - 1.2, t + 0.2) for t in AT[1:]] + [(t, t + 0.9) for t in (R.uniform(0, DUR) for _ in range(120))])
chs = lambda at, end, names=None: [{'start': s, 'end': (at + [end])[i + 1], 'title': (names or [f'The {i}th Night'] * 99)[i] if names else f'Night of the {"abcdefghijklmnopqrstuvwxyz"[i]}'} for i, s in enumerate(at)]
item = lambda marks, n=1: {'media': {'audioFiles': [{'chapters': marks} for _ in range(n)]}}
aud = lambda lens=LENS, names=None: ([[round(sum(lens[:i]), 1), l, (names or [f'Audible {j}' for j in range(99)])[i]] for i, l in enumerate(lens)], 'us')
GOOD, SHORT = chs(AT[:24], DUR), chs([t * 0.77 for t in AT[:21]], DUR - 4020)


def test_the_marks_inside_the_new_file():
    new, why = M.decide(item(GOOD), SHORT, DUR, None, SIL); assert [c['start'] for c in new] == AT[:24] and new[-1]['end'] == round(DUR, 3) and new[3]['title'] == GOOD[3]['title'] and 'F3391' in why
    assert M.due(item(GOOD), SHORT, DUR) and M.decide(item(new), new, DUR, None, SIL) == (None, '')  # settled


@pytest.mark.parametrize('marks, old, sil', [
    (GOOD, chs(AT[:24], DUR), SIL),  # the same marks
    (GOOD[:20], SHORT, SIL),  # fewer
    (chs([t + 40 for t in AT[:24]][:1] + [t + 40 for t in AT[1:24]], DUR), SHORT, SIL),  # not from the beginning
    (chs([0.0] + [t + 37 for t in AT[1:24]], DUR), SHORT, SIL),  # beside the pauses
    (chs(AT[:24], DUR, [f'Ishura, Part {i}' for i in range(24)]), SHORT, SIL), (chs(AT[:24], DUR, [f'{i + 1:02d}/24' for i in range(24)]), SHORT, SIL),  # the parts of a download
    (chs(AT[:24], DUR, [f'Chapter {i + 1}' for i in range(24)]), SHORT, SIL),  # numbers against names
    (GOOD, chs(AT[:12], DUR), SIL),  # what stands there sits on the pauses and reaches the end
    (GOOD, SHORT, [])])  # nothing heard
def test_no_proof_no_change(marks, old, sil): assert M.decide(item(marks), old, DUR, None, sil) == (None, '')


def test_several_files_and_numbers():
    assert M.decide(item(GOOD, 2), SHORT, DUR, None, SIL)[0] is None  # ABS builds that list from the files
    num = lambda n, at, end: chs(at, end, [f'{i + 1:03d}' for i in range(n)]); old = num(21, [t * 0.77 for t in AT[:21]], DUR - 4020)
    new = M.decide(item(num(24, AT[:24], DUR)), old, DUR, None, SIL)[0]; assert [c['title'] for c in new][:2] == ['Chapter 1', 'Chapter 2'] and M.decide(item(num(24, AT[:24], DUR)), old, DUR, None, SIL, lang='German')[0][1]['title'] == 'Kapitel 2'


def test_audible_goes_on():
    old = chs(AT[:23], AT[23]); new, why = M.decide(item([]), old, DUR, aud(), SIL); assert len(new) == 24 and new[-1] == {'id': 23, 'start': AT[23], 'end': round(DUR, 3), 'title': 'Audible 23'} and new[5]['title'] == old[5]['title'] and 'F3392' in why
    assert M.decide(item([]), new, DUR, aud(), SIL)[0] is None
    other = [*LENS[:9], LENS[9] + 30, *LENS[10:]]; assert M.decide(item([]), old, DUR, aud(other), SIL)[0] is None  # another cut
    assert M.decide(item([]), old, DUR + 300, aud(), SIL)[0] is None  # what follows is longer than Audible's chapter
    assert M.decide(item([]), old, DUR, aud(), [s for s in SIL if abs(s[1] - AT[23]) > 5])[0] is None  # no pause where it would begin


def lost(j, n=1, d=0.0):
    """The list without n chapters from j on, the later marks early by their length."""
    cut = sum(LENS[j:j + n]); at = AT[:j] + [round(t - cut + d, 1) for t in AT[j + n:24]]; return chs(at, DUR - cut)


@pytest.mark.parametrize('j', [3, 12, 21])
def test_one_chapter_is_missing(j):
    old = lost(j); new, why = M.decide(item([]), old, DUR, aud(), SIL); assert len(new) == 24 and new[j]['title'] == f'Audible {j}' and all(abs(c['start'] - t) < 1.3 for c, t in zip(new, AT)) and new[-1]['end'] == round(DUR, 3) and 'F3393' in why
    assert M.decide(item([]), new, DUR, aud(), SIL)[0] is None


@pytest.mark.parametrize('longer, hit', [(6.2, True), (14, True), (16, False)])
def test_the_first_chapter_may_hold_a_longer_opening(longer, hit):
    """'Debt of Honor': 6.2 s more than at Audible in chapter 1 alone; anywhere else 3 s stay the limit."""
    one = lambda i: aud([l - longer if k == i else l for k, l in enumerate(LENS)])
    assert ('F3393' in M.decide(item([]), lost(12), DUR, one(0), SIL)[1]) is hit and 'F3393' not in M.decide(item([]), lost(12), DUR, one(5), SIL)[1]


def test_two_missing_ones_stay():
    assert M.decide(item([]), lost(12, 2), DUR, aud(), SIL)[0] is None


def test_the_last_chapter_ends_with_the_file():
    old = chs(AT[:24], DUR - 200); new, why = M.decide(item([]), old, DUR, None, SIL); assert new[-1]['end'] == DUR and [c['start'] for c in new] == AT[:24] and 'F3394' in why and M.decide(item([]), new, DUR, None, SIL)[0] is None
    assert M.decide(item([]), old, DUR, aud([*LENS[:23], LENS[23] - 200]), SIL)[0] is None  # 'American Gods': what follows Audible's own last chapter stays outside
    old[-1]['title'] = 'End Credits'; assert M.decide(item([]), old, DUR, None, SIL)[0] is None


# F3395
def world(monkeypatch, turns): monkeypatch.setattr(RF, 'turns', lambda A_: turns)


def rows(front, n=5, first='Mystery', extra=()):
    return [(f'k{i}', 'l', f'w{i}', ['row'], [first, 'Fantasy']) for i in range(n - 1)] + [('odd', 'l', 'odd', ['row'], front), *extra]


def test_the_genre_a_row_begins_with(monkeypatch):
    t = {f'k{i}': ('2026-11-01', 'fantasy') for i in range(4)}; world(monkeypatch, {**t, 'odd': ('2026-12-01', 'mystery')}); odd = ['Literary Fiction', 'Mystery', 'Fantasy']
    twin = ('twin', 'e', 'odd', [], ['Literary Fiction', 'Mystery']); assert RF.fronts(A, rows(odd, extra=[twin])) == {'odd': 'mystery', 'twin': 'mystery'} and RF.front(odd, 'mystery') == ['Mystery', 'Literary Fiction', 'Fantasy']
    assert RF.fronts(A, rows(['Literary Fiction', 'Fantasy'])) == {}  # nothing is added
    assert RF.fronts(A, rows(odd, 4)) == {'odd': 'mystery'} and RF.fronts(A, rows(odd, 3)) == {}  # three in four, four volumes
    assert RF.fronts(A, rows(['Young Adult', 'Fantasy'], first='Young Adult')) == {} == RF.fronts(A, rows(['Fantasy', 'Young Adult'], first='Young Adult'))  # an audience is no kind
    world(monkeypatch, {**t, 'odd': ('2026-12-01', 'humorous')}); assert RF.fronts(A, rows(odd)) == {}  # it never began with it
    world(monkeypatch, {**t, 'odd': ('2026-10-01', 'mystery')}); assert RF.fronts(A, rows(odd)) == {}  # the others came later


def test_the_front_in_the_journal(monkeypatch, tmp_path):
    p = tmp_path / 'c.jsonl'; l = lambda k, ts, o, n, **x: json.dumps({'run': 'r', 'ts': ts, 'item': k, 'key': k, 'field': 'genres', 'old': o, 'new': n, 'source': 'x', 'dry_run': False, **x})
    p.write_text('\n'.join([l('a', '1', ['Mystery'], ['Fantasy', 'Mystery']), l('a', '2', ['Fantasy', 'Mystery'], ['Fantasy']), l('b', '3', ['Mystery'], ['Fantasy'], dry_run=True), l('c', '4', [], ['Horror'])]) + '\n')
    monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); RF._TURNS.clear(); assert RF.turns(A) == {'a': ('1', 'mystery'), 'c': ('4', '')}; RF._TURNS.clear()
    p.write_text("\n".join([l("a", "1", ["Mystery"], ["Fantasy"]), l("a", "2", ["Fantasy"], ["Horror"]), l("a", "3", ["Horror"], ["Mystery"])]) + "\n"); assert RF.turns(A) == {"a": ("3", "horror", ("1", "mystery", ""))}; RF._TURNS.clear()  # given back


def test_every_genre_clean_up_gets_the_fronts():
    """The first build gave F3395 to the books written late only: 18 audiobooks of the stock kept their front, just their e-books changed."""
    s = open(A.__file__, encoding='utf-8').read(); assert s.count("'genre_heads2647': genre_heads2647, 'row_fronts3395': row_fronts3395") == s.count("'genre_heads2647': genre_heads2647") == 2


# ---------------------------------------------------------------- the whole way: chapter_check.main, the real abs_set_chapters, what ABS gets
def nightly(monkeypatch, book, sil, audible, prints):
    """One nightly run over one book; ABS holds afterwards what was sent to it. -> (the lists sent, the kept prints)"""
    import test_behaviour_r74 as T
    sent = []; monkeypatch.setattr(T, 'SIL', sil); monkeypatch.setattr(T, 'AUD', audible); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None); monkeypatch.setattr(A, 'undone_before', lambda *a: False); A.CH_WRITTEN1251.clear()
    def post(self, url, json=None, **k): sent.append((url, json['chapters'])); book['media']['chapters'] = [dict(c) for c in json['chapters']]; return type('R', (), {'status_code': 200, 'text': ''})()
    class Keep:  # everything of the runner but its stand-in for the write
        def setattr(self, mod, name, val):
            if name == 'abs_session': val.__class__.post = post
            if name != 'abs_set_chapters': monkeypatch.setattr(mod, name, val)
    kept, _, _ = T._run(Keep(), [book], prints=prints); return sent, kept


def stock(chs_, marks=()): return {'id': 'w', 'tags': [], 'media': {'size': 2000, 'duration': DUR, 'chapters': chs_, 'audioFiles': [{'metadata': {'mtimeMs': 9000000}, 'chapters': list(marks)}], 'metadata': {'title': 'Book w', 'asin': 'B0TEST'}}}


@pytest.mark.parametrize('chs_, marks, lens, want', [
    (SHORT, GOOD, [600.0] * 30, AT[:24]),  # F3391: the marks inside the new file ('Ishura' 5)
    ([dict(c, start=round(c['start'] if i < 7 else c['start'] - LENS[7], 1)) for i, c in enumerate(GOOD) if i != 7], (), LENS, AT[:24])])  # F3393: one is missing, the later ones are early by its length
def test_the_write_path_and_the_second_run(monkeypatch, chs_, marks, lens, want):
    chs_ = [dict(c, id=i, end=(chs_[i + 1]['start'] if i + 1 < len(chs_) else DUR - (4020 if marks else LENS[7]))) for i, c in enumerate(chs_)]
    book = stock(chs_, marks); audible = ([(round(sum(lens[:i]), 1), l, f'Chapter {i + 1}: Of Sea') for i, l in enumerate(lens)], None, None); key = 'L_w'
    sent, kept = nightly(monkeypatch, book, SIL, audible, {key: '1000|100|1'}); assert len(sent) == 1 and sent[0][0].endswith('/api/items/w/chapters')
    assert all(abs(c['start'] - t) <= 1.5 for c, t in zip(sent[0][1], want)) and len(sent[0][1]) == 24 and round(sent[0][1][-1]['end']) == round(DUR)
    again, _ = nightly(monkeypatch, book, SIL, audible, kept); assert again == []
    again, _ = nightly(monkeypatch, book, SIL, audible, {key: '1000|100|1'}); assert again == []  # nor when the file counts as new once more


def test_which_books_without_an_asin_the_night_looks_at(monkeypatch, tmp_path):
    """Once per file: not again after our own embed (F633), not while another folder stands behind the entry (F318)."""
    import webui.core as C
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cache' / 'chapter_files.json')); os.makedirs(tmp_path / 'cache'); put = lambda f, v: C._save_json(str(tmp_path / f), v)
    it = lambda i, size=200, dur=50, asin='': {'id': i, 'path': f'/b/{i}', 'media': {'size': size, 'duration': dur, 'metadata': {'asin': asin}}}
    put('cache/audible_chapters.json', {'B0TEST': {'ts': 9e12, 'aud': [[[0, 1, 'x']], 0, 0]}}); put('embedded.json', {'L_emb': '2026-12-08T10:00:00+00:00', 'L_long': '2026-12-08T10:00:00+00:00'})
    put('cache/chapter_marks3391.json', {'L_seen': '200|50', 'L_swap': '100|40', 'L_emb': '100|50', 'L_long': '100|40'}); put('item_paths.json', {'L_moved': ['/b/elsewhere'], 'L_new': ['/b/new']})
    night = lambda: C.chapter_auto_keys({'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}, listing={'L': [it('new'), it('seen'), it('swap'), it('emb'), it('long'), it('moved'), it('has', asin='B0TEST'), it('nothing', size=0)]})
    assert night() == ['L_new', 'L_swap', 'L_long']; monkeypatch.setenv('CHAPTER_ROLL_MAX', '1'); assert night() == ['L_new']
    put('cache/chapter_marks3391.json', {f'L_{i}': '200|50' for i in ('new', 'seen', 'swap', 'emb', 'long')}); assert night() == []


def test_a_volume_put_right_stays_in_the_answer(monkeypatch):
    t = {f'k{i}': ('2026-11-01', 'fantasy') for i in range(4)}; good = ['Mystery', 'Literary Fiction']; old = ('twin', 'e', 'odd', [], ['Literary Fiction', 'Mystery'])
    world(monkeypatch, {**t, 'odd': ('2026-12-02', 'literaryfiction', ('2026-12-01', 'mystery', ''))}); assert RF.fronts(A, rows(good, extra=[old])) == {'odd': 'mystery', 'twin': 'mystery'}  # its other edition was held back
    world(monkeypatch, {**t, 'odd': ('2026-12-01', 'mystery', ('2026-10-01', 'literaryfiction', ''))}); assert RF.fronts(A, rows(['Literary Fiction', 'Mystery'])) == {'odd': 'mystery'}  # the other genre had been in front before, too ('Dungeon Prime')
    more = [(f'x{i}', 'l', f'y{i}', ['other'], ['Horror', 'Mystery']) for i in range(4)]; both = [('odd', 'l', 'odd', ['row', 'other'], ['Mystery', 'Horror']) if r[0] == 'odd' else r for r in rows(good, extra=more)]
    world(monkeypatch, {**t, **{f'x{i}': ('2026-11-01', 'fantasy') for i in range(4)}, 'odd': ('2026-12-02', 'horror', ('2026-12-01', 'mystery', ''))}); assert RF.fronts(A, both) == {'odd': 'mystery'}  # two rows do not take turns
