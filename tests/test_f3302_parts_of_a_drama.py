"""F3302: a drama of another house, longer than Audible's because music stands behind every part: the marks of its file prove the ASIN, never the cast the importer wrote into it."""
import os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, graphic_audio as G

LENS = [1460.0, 93.0, 2.0] + [400.0 + 37 * (i * 7 % 23) for i in range(40)] + [62.0]                      # announcement, 'Part 1' of two seconds, chapters, credits
FILE = [1460.4, 93.5, LENS[2] + LENS[3] + 19] + [x + 12 + i % 25 for i, x in enumerate(LENS[4:-1])] + [62.3]
CAST = ['Ada Quill', 'Benno Lark', 'Cora Finch', 'Full Cast']


def test_the_parts_are_the_chapters(): assert G.parts3302(LENS, FILE) == len(FILE)


@pytest.mark.parametrize('durs', [
    [x * 1.034 for x in LENS[:2]] + [x * 1.034 for x in FILE[2:]],          # another reader, a little slower: his announcement is another one
    FILE[:-1] + [75.0], FILE[:-1], FILE[1:], FILE[:10], [],                 # other credits, a part missing at the end / the start, too few
    FILE[:20] + [3000.0, 3000.0] + FILE[22:], FILE[:2] + FILE[2:-1][::-1] + FILE[-1:]])   # parts that are nothing of it, another order
def test_no_proof(durs): assert G.parts3302(LENS, durs) == 0


def book(durs, minutes=None):
    return {'title': 'The Lantern', 'sub': '', 'album': '', 'folder': 'The Lantern {Full Cast}', 'path': 'Ada Quill/The Lantern {Full Cast}', 'series': [], 'authors': ['Ada Quill'], 'readers': CAST, 'asin': 'B0LANTERN1', 'say': ', '.join(CAST), 'tags': {},
            'min': (sum(durs) if minutes is None else minutes * 60) / 60, 'marks': durs}


@pytest.mark.parametrize('durs, want', [(FILE, 'other'), ([], None), (FILE[:-1] + [80.0], None)])
def test_the_own_asin_of_another_house(monkeypatch, durs, want):
    p = {'asin': 'B0LANTERN1', 'title': 'The Lantern', 'subtitle': '', 'publisher_name': 'Lantern House', 'runtime_length_min': round(sum(LENS) / 60), 'authors': [{'name': 'Ada Quill'}], 'narrators': [{'name': x} for x in CAST], 'series': [], 'host': 'api.audible.com'}
    monkeypatch.setattr(G, 'ask', lambda A_, st, t, a, h='api.audible.com', *r, **k: [p] if not t and h == 'api.audible.com' else []); monkeypatch.setattr(G, 'asked2737', lambda *a: [p]); monkeypatch.setattr(G, 'close', lambda a, b_: abs(a - b_) <= 3)
    monkeypatch.setattr(A, 'audible_chapters', lambda *a: ([(0, x, '') for x in LENS], 2.0, 5.0)); h = G.other(A, book(durs, sum(FILE) / 60), {}); assert (h or {}).get('kind') == want and (not h or 'marks are Audible' in h['why'])


def test_no_question_for_a_file_of_the_right_length_or_far_off(monkeypatch):
    monkeypatch.setattr(A, 'audible_chapters', lambda *a: pytest.fail('asked')); p = {'asin': 'x', 'runtime_length_min': 100, 'host': 'api.audible.com'}
    for m in (100, 90, 106): assert G.same_parts3302(A, {'min': m, 'marks': FILE}, p) == 0


def test_the_marks_are_the_files_own():
    it = {'relPath': 'Ada Quill/The Lantern', 'media': {'duration': 30, 'metadata': {'title': 'The Lantern', 'authors': []}, 'chapters': [{'start': 0, 'end': 30}], 'audioFiles': [{'duration': 30, 'chapters': [{'start': 0, 'end': 10}, {'start': 10, 'end': 30}]}]}}
    assert G.facts(it)['marks'] == [10, 20]; it['media']['audioFiles'] = [{'duration': 12}, {'duration': 18}]; assert G.facts(it)['marks'] == [12, 18]; it['media']['audioFiles'] = []; assert G.facts(it)['marks'] == []
