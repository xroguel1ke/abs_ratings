"""F803: files moved by the Unraid mover - ABS reads them again, the kept values come back; a changed file is left alone."""
import os, sys, copy
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A, ebook_meta as E
E.A = A
GOOD = {'title': 'Small Gods', 'subtitle': '', 'authorName': 'Terry Pratchett', 'seriesName': 'Discworld #13', 'genres': ['Fantasy'], 'description': '<p>Om &amp; the tortoise</p>', 'language': 'English', 'isbn': '', 'asin': '', 'publisher': 'Gollancz', 'publishedYear': '1992'}


def _it(m, c, s=100, p='/b/Small Gods'): return {'id': 'i1', 'path': p, 'size': s, 'ctimeMs': c, 'updatedAt': 9, 'media': {'metadata': copy.deepcopy(m)}}


def _setup(monkeypatch, tmp_path):
    got = []; monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None)
    monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': {}}}); monkeypatch.setattr(E, 'folder_record3546', lambda it, f_: [it['media']['metadata']]); monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src: got.append((up, src)) or True); return got


def test_moved_file_gets_its_values_back(monkeypatch, tmp_path):
    got = _setup(monkeypatch, tmp_path); state = {'i1': {'t': 5}}; st = {}
    E.snapshot803('L', [_it(GOOD, 1)], state, False, st); assert not got and state['i1']['t'] == 5
    bad = {**GOOD, 'language': 'eng', 'publishedYear': '2007', 'isbn': '9780552152976', 'genres': ['fiction'], 'description': '<p>Om & the  tortoise</p><br />', 'authorName': 'Pratchett, T.'}
    it = _it(bad, 2); E.snapshot803('L', [it], state, False, st)
    assert got == [({'genres': ['Fantasy'], 'language': 'English', 'isbn': '', 'publishedYear': '1992', 'authors': [{'name': 'Terry Pratchett'}]}, 'ebook_moved803')]
    assert it['media']['metadata']['language'] == 'English' and state['i1']['t'] > 10 ** 12 and st['moved_restored'] == 1
    E.snapshot803('L', [_it(GOOD, 2)], state, False, st); assert len(got) == 1


def test_changed_file_and_changes_by_hand_stay(monkeypatch, tmp_path):
    got = _setup(monkeypatch, tmp_path); E.snapshot803('L', [_it(GOOD, 1)], {}, False, {})
    E.snapshot803('L', [_it({**GOOD, 'title': 'New File'}, 2, s=200)], {}, False, {}); assert not got  # another file
    E.snapshot803('L', [_it({**GOOD, 'title': 'My Title'}, 2, s=200)], {}, False, {}); assert not got  # edited in ABS, the file did not move
    E.snapshot803('L', [_it({**GOOD, 'title': 'File Title'}, 3, s=200)], {}, False, {}); assert got[0][0] == {'title': 'My Title'}


def test_moved_during_the_run_waits_and_a_failed_write_is_tried_again(monkeypatch, tmp_path):
    got = _setup(monkeypatch, tmp_path); E.snapshot803('L', [_it(GOOD, 1)], {}, False, {}); bad = {**GOOD, 'language': 'eng'}
    E.snapshot803('L', [_it(bad, 2)], {}, False, {}, restore=False); assert not got
    monkeypatch.setattr(A, 'abs_update', lambda *a: False); E.snapshot803('L', [_it(bad, 2)], {}, False, {})
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, src: got.append(up) or True); E.snapshot803('L', [_it(bad, 2)], {}, False, {}); assert got == [{'language': 'English'}]
