"""F3384: chapters at or behind the end of the file, or from 0 to 0 in front of the first one. Made-up books."""
import json, os, sys
from types import SimpleNamespace as NS
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, chapter_ends as CE, embed_new as EN


def L(*x, end=None): return [{'id': i, 'start': float(s), 'end': float(x[i + 1][0] if i + 1 < len(x) else end), 'title': t} for i, (s, t) in enumerate(x)]
def short(chs): return [(c['start'], c['end'], c['title']) for c in chs]


BOOK = L((0, 'One'), (100, 'Two'), (200, 'Three'), end=300)


def test_nothing_to_do():
    assert CE.tidy(BOOK, 300) == (None, '') and CE.tidy(BOOK, 280) == (None, '')  # 20 s over the end are usual
    assert CE.tidy([], 300) == CE.tidy(BOOK, 0) == CE.tidy(None, None) == (None, '')
    assert CE.tidy(L((0, 'One'), (298.5, 'End Credits'), end=300), 300) == (None, '')  # short, but there is something to hear
    assert CE.tidy(L((500, 'One'), end=600), 300) == (None, '')  # nothing would be left


def test_headings_stay():
    h = L((0, 'Opening'), (100, 'Part Two'), (100, 'Four'), (200, 'Five'), end=300); assert h[1]['start'] == h[1]['end'] and CE.tidy(h, 300) == (None, '')
    h = L((0, 'Part One'), (0.001, 'One'), (100, 'Two'), end=300); assert CE.tidy(h, 300) == (None, '')


def test_at_and_behind_the_end():
    new, why = CE.tidy(L((0, 'One'), (100, 'Two'), (299.9, '034'), end=300), 300); assert short(new) == [(0, 100, 'One'), (100, 300, 'Two')] and '1 that starts' in why
    new, why = CE.tidy(L((0, 'One'), (100, 'Two'), (299, 'T3'), (301, 'T4'), (302, 'T5'), end=303), 300.0); assert short(new)[-1] == (299, 300, 'T3') and '2 that start ' in why and [c['id'] for c in new] == [0, 1, 2]
    new, why = CE.tidy(L((0, 'One'), (100, 'Two'), end=560), 300); assert short(new) == [(0, 100, 'One'), (100, 300, 'Two')] and 'ends with the file' in why
    for n in (new, CE.tidy(L((0, 'One'), (300, 'x'), end=300), 300)[0]): assert CE.tidy(n, 300) == (None, '')  # the next look finds nothing


def test_one_chapter_without_length(): assert short(CE.tidy(L((0, '001'), end=0), 300)[0]) == [(0, 300, '001')]


def test_zero_at_the_start():
    z = L((0, 'Opening Credits'), (0, 'Prologue'), (100, 'One'), end=300); assert short(CE.tidy(z, 300)[0]) == [(0, 100, 'Prologue'), (100, 300, 'One')]
    assert CE.tidy(z, 300, wait=True) == (None, '')  # Audible's list is not known yet


OWN = L((0, 'Opening credit'), (0, 'End credit'), *[(1000 * i, f'x{i}') for i in range(1, 7)], end=7000)
AUD = [[(0.0, 20.0, 'Opening credit'), (20.0, 980.0, 'The Lamp'), *[(1000.0 * i + .4, 1000.0, f'C{i}') for i in range(1, 7)]], 0, 0]


def test_audibles_list():
    new, why = CE.tidy(OWN, 7000, AUD); assert short(new)[:3] == [(0, 20, 'Opening credit'), (20, 1000.4, 'The Lamp'), (1000.4, 2000.4, 'C1')] and new[-1]['end'] == 7000 and 'all other starts agree' in why
    assert CE.tidy(new, 7000, AUD) == (None, '')


@pytest.mark.parametrize('aud', [
    [AUD[0][:-1], 0, 0],                                                     # another number of chapters
    [[*AUD[0][:-1], (6005.0, 1000.0, 'C6')], 0, 0],                          # one start does not agree
    [[*AUD[0][:-1], (6000.0, 1000.0, '')], 0, 0], None])                     # a chapter without a name; no list
def test_audibles_list_without_proof(aud): assert short(CE.tidy(OWN, 7000, aud)[0])[0] == (0, 1000, 'End credit')


def test_audible_has_the_same_heading():
    h = L((0, 'a'), (1000, 'Part Two'), (1000, 'b'), *[(1000 * i, f'x{i}') for i in range(2, 8)], end=9000)
    assert CE.tidy(h, 9000, [[(c['start'], c['end'] - c['start'], c['title']) for c in h], 0, 0]) == (None, '')


@pytest.fixture
def abs_(monkeypatch, tmp_path):
    got = []; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'REVIEW_FILE', str(tmp_path / 'q.json')); monkeypatch.setattr(A, 'CH_WRITTEN1251', set()); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'AUD3384', {})
    monkeypatch.setattr(__import__('ebook_meta'), 'full', lambda i: NOW['it'])
    monkeypatch.setattr(A, 'abs_set_chapters', lambda i, k, t, new, old, s: got.append((k, s, len(new))) or True); monkeypatch.setattr(A, 'undone_chapters1251', lambda k, n: False)
    monkeypatch.setattr(A, 'audible_chapters', lambda a, d: got.append(('asked', a)) or AUD); return NS(got=got, dir=tmp_path)


NOW = {}


def item(*a, **k): NOW['it'] = item_(*a, **k); return NOW['it']  # ABS has what was loaded


def item_(chs, dur=300, tags=(), asin=None, t=1700000000): return {'media': {'duration': dur, 'size': 9, 'chapters': chs, 'tags': list(tags), 'metadata': {'asin': asin}, 'audioFiles': [{'ino': '1', 'metadata': {'mtimeMs': t * 1000}}]}}


BAD = L((0, 'One'), (100, 'Two'), (300, 'x'), end=301)


def test_written_once(abs_):
    assert len(A.chapter_ends3384('i', 'k', 'T', item(BAD))) == 2 and abs_.got == [('k', CE.SOURCE, 2)]
    A.CH_WRITTEN1251.add('k'); assert A.chapter_ends3384('i', 'k', 'T', item(BAD)) is None


def test_changed_since_the_run_began(abs_):
    i = item(L((0, 'One'), (100, 'Two'), (300, 'End'), end=301)); NOW['it'] = item_(L((0, 'Mine'), (100, 'Two'), (300, 'End'), end=301)); assert A.chapter_ends3384('i', 'k', 'T', i) is None
    NOW['it'] = None; assert A.chapter_ends3384('i', 'k', 'T', i) is None; NOW['it'] = i; assert A.chapter_ends3384('i', 'k', 'T', i)


def test_yours_stay(abs_, monkeypatch):
    assert A.chapter_ends3384('i', 'k', 'T', item(BAD, tags=['lock_chapters'])) is None
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {'k': {'chapters': 1}}); assert A.chapter_ends3384('i', 'k', 'T', item(BAD)) is None; monkeypatch.setattr(A, 'MANUAL_FIELDS', {})
    monkeypatch.setattr(A, 'undone_chapters1251', lambda k, n: True); assert A.chapter_ends3384('i', 'k', 'T', item(BAD)) is None and not abs_.got
    assert A.chapter_ends3384('i', 'k', 'T', item(BAD), look=True) is None  # and the embed does not wait for it


def test_far_over_the_end_only_after_the_chapter_check(abs_):
    far = item(L((0, 'One'), (100, 'Two'), (900, 'x'), end=1000)); assert A.chapter_ends3384('i', 'k', 'T', far) is None
    q = [{'key': 'k', 'kind': 'chapters', 'candidate': CE.cand1140(EN.file_print(far)), 'status': 'open'}]; (abs_.dir / 'q.json').write_text(json.dumps(q)); assert len(A.chapter_ends3384('i', 'k', 'T', far)) == 2
    A.CH_WRITTEN1251.clear(); assert A.chapter_ends3384('i', 'k', 'T', item(far['media']['chapters'], t=1700009999)) is None  # the entry names another file
    A.review_sweep('k', {'chapters'}); assert json.loads((abs_.dir / 'q.json').read_text())[0]['status'] == 'open'  # only the chapter check settles it


def test_another_file_waits_for_the_chapter_check(abs_):
    os.makedirs(abs_.dir / 'cache'); it = item(BAD); p = EN.chapter_files_path(str(abs_.dir))
    with open(p, 'w') as f: json.dump({'k': '5|280|1600000000'}, f)
    assert A.chapter_ends3384('i', 'k', 'T', it) is None
    with open(p, 'w') as f: json.dump({'k': EN.file_print(it)}, f)
    assert A.chapter_ends3384('i', 'k', 'T', it)


def test_audible_is_asked_once_and_only_for_two_at_one_second(abs_):
    A.chapter_ends3384('i', 'k', 'T', item(BAD, asin='B0')); assert ('asked', 'B0') not in abs_.got
    new = A.chapter_ends3384('i', 'k', 'T', item(OWN, 7000, asin='B0')); assert new[1]['title'] == 'The Lamp'
    assert A.chapter_ends3384('i', 'k', 'T', item(OWN, 7000, asin='B0'), ask=False, look=True)[1]['title'] == 'The Lamp' and abs_.got.count(('asked', 'B0')) == 1
    A.AUD3384.clear(); assert A.chapter_ends3384('i', 'k', 'T', item(OWN, 7000, asin='B0'), ask=False, look=True) is None  # not known yet: nothing is guessed


def test_the_embed_waits(abs_, monkeypatch):
    monkeypatch.setattr(A.EN, 'why_not', lambda *a, **kw: None); monkeypatch.setattr(A, 'OVERRIDES', {}); monkeypatch.setattr(A, 'OVERRIDES_FILE', str(abs_.dir / 'o.json'))
    assert 'put right first' in A.embed_why_not('k', item(BAD))[0] and A.embed_why_not('k', item(BOOK)) is None
