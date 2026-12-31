"""F3540 (2026-12-31): values lost by a moved or renamed e-book folder come back at the start of every run; what somebody else changed since stays."""
import json, os, sys, copy, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E
from test_f803_moved import GOOD, _it, _setup
E.A = A
FILE = {**GOOD, 'title': 'Small Gods: A Discworld Novel', 'authorName': 'Pratchett, Terry', 'seriesName': ''}
NOW = int(time.time() * 1000)


def renamed(**x): return {**_it({**FILE, **x}, 2, p='/b/New Author/Small Gods')}


def start(monkeypatch, tmp_path, up=30, last=None):
    got = _setup(monkeypatch, tmp_path); monkeypatch.setattr(E, 'full', lambda i: {'updatedAt': NOW + up, 'lastScan': NOW, 'media': {'metadata': {}}}); monkeypatch.setattr(A, 'journal_last', lambda k, f: (last or {}).get(f))
    E.snapshot803('L', [_it(GOOD, 1), {**_it(GOOD, 1), 'id': 'i2'}], {}, False, {}); return got


def test_a_renamed_folder_gets_its_values_back_and_stays_due(monkeypatch, tmp_path):
    got = start(monkeypatch, tmp_path); state = {'i1': {'t': 5}}; E.snapshot803('L', [renamed()], state, False, {})
    assert got == [({'title': 'Small Gods', 'authors': [{'name': 'Terry Pratchett'}], 'series': [{'name': 'Discworld', 'sequence': '13'}]}, 'ebook_moved803')] and state['i1']['t'] == 5
    E.snapshot803('L', [_it(GOOD, 2, p='/b/New Author/Small Gods')], state, False, {}); assert len(got) == 1


def test_another_file_in_a_renamed_folder(monkeypatch, tmp_path):
    got = start(monkeypatch, tmp_path); E.snapshot803('L', [{**renamed(), 'size': 101}], {}, False, {}); assert not got


def test_renamed_while_the_run_works_waits(monkeypatch, tmp_path):
    got = start(monkeypatch, tmp_path); E.snapshot803('L', [renamed()], {}, False, {}, restore=False); assert not got
    E.snapshot803('L', [renamed()], {}, False, {}); assert len(got) == 1


@pytest.mark.parametrize('it', [renamed(title='My Own Title'), _it({**FILE, 'title': 'My Own Title'}, 2)], ids=('renamed', 'moved'))
def test_your_change_after_the_scan_stays(monkeypatch, tmp_path, it):
    got = start(monkeypatch, tmp_path, up=60000); st = {}; E.snapshot803('L', [it], {}, False, st); assert not got and st == {'moved_yours': 1}
    E.snapshot803('L', [it], {}, False, st); assert not got and st == {'moved_yours': 1}  # and the next run asks no more


def test_our_own_write_after_the_scan_is_no_change_of_yours(monkeypatch, tmp_path):
    iso = lambda ms: time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(ms / 1000))
    got = start(monkeypatch, tmp_path, up=60000, last={'cover': {'ts': iso(NOW + 59000)}}); E.snapshot803('L', [renamed()], {}, False, {}); assert len(got) == 1
    got = start(monkeypatch, tmp_path, up=60000, last={'title': {'ts': iso(NOW - 86400000)}}); E.snapshot803('L', [renamed()], {}, False, {}); assert not got
    assert not E.touched3540('L_i1', {'updatedAt': NOW}) and not E.touched3540('L_i1', {'updatedAt': NOW + 2000, 'lastScan': NOW})  # an ABS that does not say: as before


class R:
    status_code = 200
    def __init__(self, its): self.its = its
    def json(self): return {'results': copy.deepcopy(self.its)}


def test_every_run_looks_and_only_at_what_moved(monkeypatch, tmp_path):
    got = start(monkeypatch, tmp_path); its = [_it(GOOD, 1), {**_it(GOOD, 1), 'id': 'i2'}]; asked = []; sf = str(tmp_path / 'state.json'); json.dump({'i1': {'t': 5}, 'i2': {'t': 7}}, open(sf, 'w'))
    monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda u, **k: asked.append(u) or R(its))}))
    monkeypatch.setattr(E, 'items', lambda l: 1 / 0)  # it notes new books: not here
    assert E.moved_now3540(A, ["L"], sf) == 0 and not got and asked == ["/api/tasks", "/api/libraries/L/items"]
    its[0] = _it(FILE, 2); its[1]['media']['metadata']['title'] = 'Edited By You'
    assert E.moved_now3540(A, ['L'], sf) == 1 and len(got) == 1 and got[0][0]['title'] == 'Small Gods'
    snap, state = json.load(open(tmp_path / E.SNAP803)), json.load(open(sf)); assert snap['L_i1']['c'] == 2 and snap['L_i2']['m']['title'] == 'Small Gods' and state['i2'] == {'t': 7} and state['i1']['t'] > 10 ** 12
    monkeypatch.setattr(A, 'DRY_RUN', True); its[0] = _it(FILE, 3); assert E.moved_now3540(A, ['L'], sf) == 0 and len(got) == 1


def test_it_stands_before_every_kind_of_run():
    s = open(A.__file__.replace('.pyc', '.py')).read(); a = s.index('.moved_now3540('); assert a < s.index('    if EBOOK_ONLY:  # F744') and a < s.index('    if ONLY_ITEMS and any(o_ := other_items3010())')
