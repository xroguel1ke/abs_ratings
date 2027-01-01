"""Second review of F1150 - F1153 (2026-12-23): shifted, half and junk chapter lists, two files for one book, halves at the number of the whole, parts of a novel, false fan signs. All made up."""
import json, os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp()); os.environ.setdefault('DATA_DIR', tempfile.mkdtemp(prefix='f1150r_'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..')); sys.path.insert(0, os.path.dirname(__file__))
import unicodedata
import pytest
import abs_ratings as A, ebook_content as C, text_chapters as TC
from test_f1000_ebook_content import epub, w

N, L = 12, 1800.0; DUR = N * L
# a pause of 3 s before each chapter, one of 1.4 s after its heading (5 s later), others here and there
SIL = sorted([(i * L - 3, i * L) for i in range(1, N)] + [(i * L + 4.6, i * L + 6) for i in range(1, N)] + [(i * L + x, i * L + x + 1.2) for i in range(N) for x in (400 + 7 * i, 1100 - 11 * i)])
def rows(f=lambda t: t, n=N, names=None): return {'chapters': [{'title': names[i] if names else f'The {"abcdefghijkl"[i]} tale', 'start': f(i * L) if i else 0.0, 'pause': 2.5, 'heading': True} for i in range(n)]}
def lst(v): return TC.chapter_list(v, DUR, SIL)


def test_the_good_list(): assert len(lst(rows())[0]) == N
@pytest.mark.parametrize('f', [lambda t: t + 5, lambda t: t + 6, lambda t: t - 5, lambda t: t + 20, lambda t: t + 60, lambda t: t * 1.005 if t * 1.005 < DUR else t])
def test_shifted_or_stretched(f): assert lst(rows(f))[0] is None
def test_the_pause_after_the_heading_is_told_apart(): assert 'shifted' in lst(rows(lambda t: t + 5))[1]


def test_half_a_list(): assert 'stops before the end' in lst(rows(n=7))[1]
@pytest.mark.parametrize('names,why', [(['The Tale'] * N, 'same name'), (['He went down to the harbour in the morning and saw that the boats had gone, that the nets were torn and that nobody was left who would tell him why. ' + str(i) for i in range(N)], 'sentences')])
def test_junk_names(names, why): assert why in lst(rows(names=names))[1]


def test_opening_of_the_chain():
    v = lambda s: {'chapters': [{'title': 'Opening', 'start': 0.0}, {'title': 'The first', 'start': s}, *rows()['chapters'][1:]]}
    sil = sorted(SIL + [(197, 200), (697, 700)]); assert TC.chapter_list(v(200.0), DUR, sil)[0][0]['title'] == 'Opening' and 'no mark' in TC.chapter_list(v(700.0), DUR, sil)[1]


def test_two_files_and_another_unicode_form():
    p = 'audiobooks/Zoë/Über/01 - Brücke'; f = {'a.json': {'f': '10|100|1', 'd': {'path': p}}, 'b.json': {'f': '10|200|1', 'd': {'path': unicodedata.normalize('NFD', p)}}}
    assert TC.assign(f, [('k', '/data/media/books/' + p, None)]) == {'k': 'b.json'}; f['b.json']['f'] = '10|50|1'; assert TC.assign(f, [('k', '/x/' + unicodedata.normalize('NFD', p), None)]) == {'k': 'a.json'}


def test_a_locked_book_starts_no_run(tmp_path, monkeypatch):
    monkeypatch.delenv('TEXT_CHAPTERS_DIR', raising=False); (tmp_path / 'text_chapters').mkdir(); (tmp_path / 'text_chapters' / 'a.json').write_text(json.dumps({'path': 'a/b/c', 'chapters': []}))
    it = {'path': '/x/a/b/c', 'media': {'size': 5, 'duration': 9.0, 'tags': [], 'numChapters': 0}}; assert TC.pending(str(tmp_path), [('k', it)]) == ['k']; it['media']['tags'] = ['lock_chapters']; assert not TC.pending(str(tmp_path), [('k', it)])


P = lambda hc, t, ser=(), place=None, **k: bool(A.part1151({'title': hc, 'place': place or {}}, [t], ser, k.get('sub'), k.get('path'), k.get('lang', 'English')))
KK, SA = [('The Kingkiller Chronicle', '2')], [('The Stormlight Archive', '1')]
@pytest.mark.parametrize('a', [("The Wise Man's Fear, Part 2", "The Wise Man's Fear", KK, {'hc:the kingkiller chronicle': 2.0}), ("The Wise Man's Fear Part 2 of 2", "The Wise Man's Fear", KK, {'hc:the kingkiller chronicle': 2.0}),
                               ('The Way of Kings, Part 1', 'The Way of Kings', SA, {'hc:the stormlight archive': 1.0}), ('The Way of Kings (1 of 5) [Dramatized Adaptation]', 'The Way of Kings', SA, {'hc:the stormlight archive': 1.0}),
                               ('The Way of Kings: Part One (The Stormlight Archive Book One)', 'The Way of Kings', SA), ('The Way of Kings (The Stormlight Archive #1, Part 1)', 'The Way of Kings', SA)])
def test_half_at_the_number_of_the_whole(a): assert P(*a)
def test_half_beside_the_series_in_our_subtitle(): assert P("The Wise Man's Fear, Part 2", "The Wise Man's Fear", KK, sub='The Kingkiller Chronicle, Book 2')
@pytest.mark.parametrize('a', [('Bloodbound the Eynhallow Saga Part 2', 'Bloodbound', [('The Eynhallow Saga', '2')]), ('The Fall, Part 2 of the Mist Saga', 'The Fall', [('Mist Saga', '2')], {'hc:mist saga': 2.0}), ('Henry IV, Part 1', '1 Henry IV'),
                               ('The Way of Kings (1 of 5)', 'The Way of Kings (1 of 5) [Dramatized Adaptation]', SA), ('Sword Art Online, Part 3', 'Sword Art Online 3', [('Sword Art Online', '3')]), ('Smaragd, Part 3', 'Smaragd', [('Edelstein', '3')], {'hc:edelstein': 3.0})])
def test_still_ours(a): assert not P(*a)


def test_parts_of_one_novel():
    b = {'ser': [('Saltmage', 3.0)]}; assert C.inside_numbers({'inside': {1.0: 30, 2.0: 3}}, b) == (None, '') and C.inside_numbers({'inside': {3.0: 30, 4.0: 3}}, b)[0] == 3 and C.inside_numbers({'inside': {1.0: 30, 2.0: 3}}, {'ser': [('Saltmage', 1.0)]})[0] == 1


def test_book_six_under_the_own_title_is_no_doubt():
    from test_f1152_f1153_volume_and_fan import judge, V14, SER
    h = [f'Book Six: Chapter {i + 1}' for i in range(12)]; r = judge(V14, h, front=('Brightsteel', 'Mick Sharrow')); assert r['v'] == 'right'
    assert 'counts itself' not in judge(V14, [], front=('Brightsteel', 'Mick Sharrow', f'{SER} Book Three'))['why']


@pytest.mark.parametrize('x', [['Seven Seas and the Seven Seas logo are trademarks of Seven Seas Entertainment.', 'The translator edited for Baka-Tsuki'], ['Seven Seas press and purchase enquiries can be sent to Marketing', 'once at Baka-Tsuki, translator'],
                               ['Acknowledgements', 'To the fans who read along, and above all to the fan translators and editors of the community, who asked for more every week'], ['Translation: Jan Porter', 'ePub conversion: Harbour Digital']])
def test_no_fan_edition(x): assert C.fan_sign(x) is None


def test_fan_copies_only_end_the_order(w):
    for n in range(1, C.MAX_TRIES + 3):
        w.abs.files['new'] = epub('The Glass Harbour', 'Ada Quill', extra={'z.xhtml': f'<p>Translator - Baka-Tsuki</p><p>copy {n}</p>'}).read(); w.its['new'].update(size=1000 + n, mtimeMs=w.its['new']['mtimeMs'] + 1000)
        w.go(new_only=True); w.go(new_only=True); assert bool(w.json(C.FAN_FILE)) == (n <= C.MAX_TRIES), n


def test_the_scan_leaves_the_list_of_the_text(monkeypatch):
    n = rows()['chapters']; monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'text_chapters', 'new': n})
    assert A.text_list1150('k', n) and not A.text_list1150('k', n[:-1]); monkeypatch.setattr(A, 'journal_last', lambda k, f: {'source': 'chapter_check', 'new': n}); assert not A.text_list1150('k', n)
    assert 'if new_chs and text_list1150(key, abs_chs):' in open(A.__file__, encoding='utf-8').read()


# ---- 'heading' and 'pause' of the chain
MUSIC = sorted([(i * L - 10, i * L - 7.5) for i in range(1, N)] + [(i * L + x, i * L + x + 1.2) for i in range(N) for x in (400 + 7 * i, 1100 - 11 * i)])
def said(f=lambda t: t, pause=0.0, heading=True): v = rows(f); [c.update(pause=pause, heading=heading) for c in v['chapters']]; return v
def test_announcements_after_music():
    ok = lambda v: TC.chapter_list(v, DUR, MUSIC)[0]; assert ok(said())
    for f in (lambda t: t + 5, lambda t: t + 20, lambda t: t + 60, lambda t: t * 1.004): assert not ok(said(f))
    assert not ok(said(heading=False)) and not ok(said(heading='yes')); old = said(); [(c.pop('heading'), c.pop('pause')) for c in old['chapters']]; assert not ok(old)


def test_the_word_of_the_chain_alone_is_not_enough():
    few = [(i * L + 700 + 13 * i, i * L + 702 + 13 * i) for i in range(N)]; assert 'nothing in the file' in TC.chapter_list(said(), DUR, few)[1]
    assert 'silences the chain names' in TC.chapter_list(said(pause=2.0), DUR, few)[1]


def test_short_silences_the_chain_names():
    short = sorted([(i * L - 0.7, i * L) for i in range(1, N)] + [(i * L + 700 + 13 * i, i * L + 702 + 13 * i) for i in range(N)])
    assert TC.chapter_list(said(pause=0.7), DUR, short)[0] and not TC.chapter_list(said(pause=0.7, heading=False), DUR, short)[0]
    for f in (lambda t: t + 5, lambda t: t - 5, lambda t: t + 20, lambda t: t * 1.004): assert not TC.chapter_list(said(f, pause=0.7), DUR, short)[0]


# ---- F1154: nearly every page is headed with another work of the author
WORKS = [{'id': 1, 'title': 'The Cosmos in a Thimble'}, {'id': 2, 'title': 'The Measure of All Tides: Seven Lectures'}]
OW = lambda x, shelf=WORKS, t='The Cosmos in a Thimble': C.other_work({'t': t}, x, shelf)
def test_another_work_of_the_author():
    assert OW('Illustrated Measure of All Tides: Seven Lectures') and OW('The Measure of All Tides')
    assert not OW('Something Else Entirely') and not OW('The Measure of All Tides', WORKS[1:]) and not OW('The Measure of All Tides', [])     # unknown to Hardcover; ours is not there; no shelf
    assert not OW('Measure of All Tides', [{'id': 1, 'title': 'The Cosmos in a Thimble'}, {'id': 1, 'title': 'The Measure of All Tides'}])     # one work under two titles
    assert not OW('Measure of All Tides', [WORKS[0], {'id': 3, 'title': 'The Measure of All Tides / The Cosmos in a Thimble'}]) and not OW('The Tides', [WORKS[0], {'id': 4, 'title': 'The Tides: Box Set'}])


def _nut(w, shelf, n=9, rec='The Cosmos in a Thimble', calls=None):
    import ebook_meta as E
    m = w.its['new']['media']['metadata']; m.update(title='The Cosmos in a Thimble', description='Orlanda Vesk, Tamsin Quoyle, Bertrand Issk and Peregrine Dunmoor explain the supergravity of Hollowmere and of Ashcombe.')
    w.mp.setattr(E, 'shelf762', lambda kind, v: (calls.append(v) if calls is not None else None, shelf)[1])
    front = ['The Measure of All Tides', 'Ada Quill']; body = ' '.join(['the water rises and the water falls and nobody can say for certain why it should'] * 60)
    w.abs.files['new'] = epub('x', 'Ada Quill', front=front, html_title='The Measure of All Tides: Seven Lectures' if n > 5 else '', opf=rec, extra={f'e{i}.xhtml': f'<p>He asked Quoyle. {body}</p>' for i in range(4)}).read()
    w.its['new'].update(size=4000 + n, mtimeMs=w.its['new']['mtimeMs'] + 1000); w.go(new_only=True); return w.json(C.FILE)['books']['L_new']


def test_run_asks_hardcover_once_and_orders(w):
    c = []; e = _nut(w, WORKS, calls=c); assert e['v'] == 'wrong' and 'another work' in e['why'], e.get('why') and len(c) == 1 and 'L_new' in w.json('faults.json')


def test_run_without_an_answer_stays_unclear(w): e = _nut(w, []); assert e['v'] == 'unclear' and e['ht'] == 1 and 'L_new' not in w.json('faults.json')
def test_run_unknown_work_stays_unclear(w): e = _nut(w, WORKS[:1]); assert e['v'] == 'unclear' and 'ht' not in e
def test_run_headers_on_some_pages_only(w): c = []; e = _nut(w, WORKS, n=2, calls=c); assert e['v'] != 'wrong' and not c
