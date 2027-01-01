"""F3618: a full-cast production with music is not judged by its pauses: no order, no new list."""
import pytest
import abs_ratings as A, chapter_audio as CA, chapter_verdict as V


def item(**m):
    p = m.pop('path', '/d/A/B'); return {'id': 'i', 'path': p, 'media': {'duration': 36000.0, 'metadata': {'title': 'B', **m}, 'chapters': [{'id': n, 'start': n * 3000.0 + 700, 'end': min(36000.0, n * 3000.0 + 3700), 'title': f'Chapter {n}'} if n else {'id': 0, 'start': 0, 'end': 3700.0, 'title': 'Chapter 0'} for n in range(12)], 'audioFiles': []}}


@pytest.mark.parametrize('m,want', [({'path': '/d/J. K. Rowling/Harry Potter (Full Cast)/01 - Stone (Full-Cast Edition) {Full Cast}'}, True), ({'narrators': ['Full Cast']}, True), ({'genres': ['Hörspiel']}, True), ({'title': 'B [Dramatized Adaptation]'}, True),
                                    ({'description': 'A full-cast audio edition of the book.'}, True), ({'description': 'Also there as a full cast drama by others.'}, False), ({'narrators': ['A', 'B', 'C', 'D', 'E', 'F']}, False), ({'series': [{'name': 'Star Wars'}], 'narrators': ['Marc Thompson']}, False), ({}, False)])
def test_told_by_the_book_itself(m, want): assert CA.played3618(item(**m)) is want


def test_a_list_longer_than_the_file():
    c = lambda end: [{'start': n * 600.0, 'end': (n + 1) * 600.0 if n < 9 else end} for n in range(10)]; sil = [(n * 600.0 - 1.5, n * 600.0) for n in range(1, 10)]
    assert V.judge(c(6200.0), 6000.0, sil)[0] == 'proven' and V.judge(c(7000.0), 6000.0, sil)[::3] == ('unprovable', True)
    assert V.judge(c(5410.0), 5350.0, sil)[0] == 'unprovable'   # a mark behind the end


def test_the_end_is_missing():
    """Audible's marks sit at the pauses up to the end of the file, and real chapters follow: only then."""
    names = [f'Chapter {n}' for n in range(14)]; sil = [(n * 601.0 + 13 * (n % 3), n * 601.0 + 13 * (n % 3) + 2) for n in range(1, 10)]; at = [0, *[e for _, e in sil], 6100.0, 6700.0, 7300.0, 7900.0]
    a = [(t, 600.0, n) for t, n in zip(at, names)]; g = lambda a_, s_=sil: V.end_gone3619(a_, [], 6050.0, s_)
    assert g(a) == 4 and g(a[:10]) == 0 and g([*a[:10], (6100.0, 900.0, 'End Credits')]) == 0 and g([*a[:10], (6100.0, 300.0, 'End Credits'), (6400.0, 1500.0, 'Excerpt from Book Two')]) == 0
    assert g([(t * 1.2, 700.0, n) for t, _, n in a]) == 0 and g(a, []) == 0   # another recording; never measured


def test_what_is_no_chapter_behind_the_end():
    """The stock of 2027-01-01: a podcast, a glossary, a note from the author lie behind the end of a complete file."""
    sil = [(n * 601.0 + 13 * (n % 3), n * 601.0 + 13 * (n % 3) + 2) for n in range(1, 10)]; a = [(0.0, 600.0, 'Prologue'), *[(e, 600.0, f'Chapter {n}') for n, (_, e) in enumerate(sil)]]
    for t in ('Book Club Girl Podcast: S. A. Chakraborty', 'Bookclub Girl Podcast Interview', 'Glossary of Key Terms', 'A Note from the Author', 'About the Authors', 'End Credits', 'Nachwort'): assert V.end_gone3619([*a, (6100.0, 900.0, t)], [], 6050.0, sil) == 0, t
    assert V.end_gone3619([*a, (6100.0, 900.0, 'Epilogue')], [], 6050.0, sil) == 1


def test_unsure():
    """Two marks at one distance from a pause may be chance: no order, no proof. With pauses everywhere, or marks that lie anywhere, it stays 'not proven'."""
    sil = [(n * 400.0 + 37 * (n % 5), n * 400.0 + 37 * (n % 5) + 2) for n in range(1, 24)]; c = lambda *t: [{'start': x, 'end': 9999.0} for x in (0, *t)]; e = [b for _, b in sil]
    assert V.judge(c(e[3] + 8, e[11] + 8), 10000.0, sil)[::3] == ('unsure', False)
    assert V.judge(c(e[3] + 8), 10000.0, sil)[0] == 'unprovable' and V.judge(c(e[3] + 8), 10000.0, sil, same=True)[::3] == ('unsure', False)   # two chapters: as many as Audible has, or a poor list
    assert V.judge(c(*[e[n] + 11.0 * n + 31 for n in range(1, 12)]), 10000.0, sil)[::3] == ('unprovable', True)


SOME3642 = [[[i * 3000.0 + 90 * (i % 3), 3000.0, f"The Gull {i + 1}"] for i in range(12)], 0, 0]


@pytest.mark.parametrize("drama", [True, False])
def test_no_new_list_for_a_drama(monkeypatch, tmp_path, drama):
    sil = [(x * 1500.0 + 20, x * 1500.0 + 22) for x in range(24)]; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(CA, 'known3614', lambda i, c: sil); monkeypatch.setattr(CA, 'duplicate_audio', lambda i: False); monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(A, 'chapter_source1251', lambda k: '')
    monkeypatch.setattr(V, 'hands_off', lambda *a: False); monkeypatch.setattr(V, 'better_list', lambda *a: [1]); it = item(**({'narrators': ['Full Cast']} if drama else {})); e = V.verdict(A, 'L_i', it, SOME3642)
    assert e['v'] == 'unprovable' and bool(e.get('fix')) is not drama and bool(e.get("w")) is drama and (CA.PLAYED3618 in e['why']) is drama and V.CA_PLAYED == CA.PLAYED3618
    monkeypatch.setattr(V, 'better_list', lambda *a: None); e = V.verdict(A, 'L_i', it, SOME3642); assert e.get("w")   # F3640: the same question as for any other book
    got = []; monkeypatch.setattr(A, 'redownload_flag', lambda *a, **k: got.append(a)); monkeypatch.setattr(A, 'rw_json', lambda *a, **k: {}); e['new'] = True; V.order(A, 'L_i', it, e, {'new': True}); assert bool(got) is not drama and bool(e.get('txt')) is drama   # the text first
    monkeypatch.setattr(CA, 'available', lambda: True); monkeypatch.setattr(CA, 'book_silences', lambda *a: []); monkeypatch.setattr(CA, 'decide', lambda *a: (None, 'asked'))
    assert A.audio_chapters('i', 'L_i', 'B', it, it['media']['chapters'], 36000.0, ([], None))[1] == (CA.PLAYED3618 if drama else 'asked')


def test_a_drama_is_asked_what_every_book_is_asked(monkeypatch, tmp_path):
    """F3640 (main 2027-01-01): no rule of its own. As long as Audible's edition, or Audible has hardly any chapters ('Four Past Midnight': six in thirty hours): no order, and the reason says so."""
    sil = [(x * 1500.0 + 20, x * 1500.0 + 22) for x in range(24)]; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(CA, 'known3614', lambda i, c: sil); monkeypatch.setattr(CA, 'duplicate_audio', lambda i: False); monkeypatch.setattr(A, 'journal_last', lambda *a: None); monkeypatch.setattr(A, 'chapter_source1251', lambda k: '')
    it = item(narrators=['Full Cast']); dur = float(it['media']['duration']); monkeypatch.setattr(V, 'hands_off', lambda *a: False); aud = lambda n, more: ([(i * (dur + more) / n, (dur + more) / n, f'The Gull {i + 1}') for i in range(n)], None, None)
    e = V.verdict(A, 'L_i', it, aud(20, 30)); assert e['w'] and e['txt'] and CA.PLAYED3618 in e['why']
    e = V.verdict(A, 'L_i', it, aud(20, 1)); assert not e.get('w') and e['why'].startswith(V.SAME3640) and V.reason3640('k', e, {}).startswith('as long')
    e = V.verdict(A, 'L_i', it, aud(2, 30)); assert not e.get('w') and 'Audible has only 2 chapters, hours apart' in e['why'] and V.reason3640('k', e, {}) == 'Audible has hardly any chapters'
