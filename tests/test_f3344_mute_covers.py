"""F3344 (2026-12-29, 'Ali'): a picture without title and author does not take the place of one that has them."""
import os, sys
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import ebook_meta as E
from test_f1180_cover_text import CT, clean  # noqa: F401
from test_f896_side_bars import EB, art, jpg, world  # noqa: F401

M = {'title': 'Ali', 'authorName': 'Jonathan Eig', 'language': 'English'}
OLD, NEW = jpg(art(1000, 1240, 3)), jpg(art(1400, 2100, 9))


@pytest.fixture
def read(monkeypatch):
    W = {OLD: {'x': [['JONATHAN', 50, 40, 200, 30], ['EIG', 60, 90, 100, 30]]}, NEW: {'x': []}}
    monkeypatch.setattr(CT, 'readable3344', lambda d, m, f=CT.readable3344: W[d] if W.get(d) in (True, False, None) and d in W else f(d, m)); W[OLD], W[NEW] = True, False; return W


def test_only_what_was_really_read_counts(monkeypatch):
    kept = {}; monkeypatch.setattr(CT, 'lettering', lambda d, im=None: kept.get(d)); r = lambda **e: (kept.update(k=e), CT.readable3344('k', M))[1]
    assert CT.readable3344('none', M) is None and r(x=[], c=1) is None                          # not read, broken off
    badge = [['SPORTS', 98, 151, 70, 32], ['2017', 99, 397, 78, 49], ['BOOK', 99, 151, 101, 32], ['YEAR', 99, 154, 129, 39], ['TlinaHLL', 35, 397, 141, 32]]
    assert r(x=badge) is False and CT.readable3344('k', {'title': '', 'authorName': ''}) is None and r(x=badge + [['JONATHAN EIG', 98, 100, 300, 60]]) is True
    assert r(x=[]) is None and r(x=badge[:2]) is None and r(x=badge + [['UUN', 76, 504, 305, 55]]) is None   # drawn letters: nothing, or something doubtful, was read


def test_mute(read):
    assert CT.mute3344(NEW, OLD, M) and not CT.mute3344(OLD, NEW, M) and not CT.mute3344(NEW, None, M)
    read[OLD] = None; assert not CT.mute3344(NEW, OLD, M)
    read[OLD], read[NEW] = True, None; assert not CT.mute3344(NEW, OLD, M)
    big = jpg(art(1000, 1240, 3).resize((500, 620))); read.update({OLD: True, big: False}); assert not CT.mute3344(big, OLD, M)  # the same picture, small


@pytest.fixture
def book(world, monkeypatch, tmp_path):
    W = world; W['add']('e', 'Ali', NEW, author='Jonathan Eig', lib='ebooks', path='/data/ebooks/Jonathan Eig/Ali'); W['it'] = W['ebooks'][0]; W['key'] = f'{EB}_e';
    (tmp_path / 'cover_backup').mkdir(); (tmp_path / 'cover_backup' / 'e_r0.jpg').write_bytes(OLD); W['j'] = {'key': W['key'], 'field': 'cover', 'ts': '2026-12-29T05:19:35+00:00', 'source': 'ebook_cover742', 'old': '/config/cover_backup/e_r0.jpg', 'new': '(file ebook_cover742)'}
    monkeypatch.setattr(A, '_JOURNAL_LAST', {'_': True, (W['key'], 'cover'): W['j']}); monkeypatch.setattr(E, 'chosen2568', lambda *a: False); monkeypatch.setattr(E.HC2620, 'refuses', lambda *a: False); monkeypatch.setattr(A, 'cover_undone', lambda k: False)
    monkeypatch.setattr(A.BR, 'waits', lambda *a: False); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(CT, 'verdict', lambda *a: W.get('verdict')); W['st'] = {}; W['go'] = lambda dry=False: E.mute_back3344([(EB, W['it'])], W['st'], dry, {})
    return W


@pytest.fixture
def ali(book, read):
    pytest.importorskip('numpy'); book['read'] = read; return book  # only where the reader is; without it: test_without_the_reader


def test_the_better_one_comes_back_once(ali):
    assert ali['go'](True) in (0, 1) and ali['cov']['e'] in (NEW, OLD)
    ali['cov']['e'] = NEW; ali['st'].clear(); assert ali['go']() == 1 and ali['cov']['e'] == OLD and ali['st']['e']['cv'][1] == 1
    n = len(ali['posts']); assert ali['go']() == 0 and len(ali['posts']) == n                    # its own line (old = the bare picture) brings nothing back


@pytest.mark.parametrize('how', ['new not read', 'old not read', 'old wrong', 'new has them', 'complained', 'locked', 'yours', 'audio'])
def test_and_when_not(ali, monkeypatch, how):
    if how == 'new not read': ali['read'][NEW] = None
    elif how == 'old not read': ali['read'][OLD] = None
    elif how == 'old wrong': ali['verdict'] = ('WRONG', 'other book')
    elif how == 'new has them': ali['read'][NEW] = True
    elif how == 'complained': ali['j']['bad'] = 'PHOTO'
    elif how == 'locked': ali['it']['media']['tags'].append('lock_cover')
    elif how == 'yours': monkeypatch.setattr(E, 'chosen2568', lambda *a: True)
    else: ali['j']['source'] = 'audio_cover853'
    assert ali['go']() == 0 and ali['cov']['e'] == NEW
    assert ('m3' in ali['st'].get('e', {})) == (how in ('old wrong', 'new has them'))             # judged once; what was not read is asked again
    assert ('m3n' in ali['st'].get('e', {})) == (how in ('new not read', 'old not read'))
    if how == 'new not read':
        ali['read'][NEW] = False; assert ali['go']() == 0; ali['st']['e']['m3n'][1] -= 31 * 86400; assert ali['go']() == 1    # after a month
    if how == 'locked':
        o = A.BR.waits; seen = []; monkeypatch.setattr(E, 'MUTE_RUN3344', 1); free = {**ali['it'], 'media': {**ali['it']['media'], 'tags': []}}
        two = [(EB, {**ali['it'], 'id': f'l{i}'}) for i in range(3)] + [(EB, free)]; j = dict(A._JOURNAL_LAST); [j.__setitem__((f'{EB}_l{i}', 'cover'), {**ali['j'], 'ts': '2026-12-30T00:00:00+00:00'}) for i in range(3)]
        monkeypatch.setattr(A, '_JOURNAL_LAST', j); assert E.mute_back3344(two, ali['st'], False, {}) == 1 and ali['cov']['e'] == OLD  # the locked ones take no place


def search(ali, monkeypatch, offers):
    ali['cov']['e'] = OLD; monkeypatch.setattr(E, 'full', lambda i: {**ali['it'], 'media': {**ali['it']['media'], 'metadata': {**ali['it']['media']['metadata'], 'authors': [{'name': 'Jonathan Eig'}]}}}); monkeypatch.setattr(E, 'cover_list1121', lambda: {}); monkeypatch.setattr(E, 'twin_front1931', lambda *a, **k: None)
    monkeypatch.setattr(E, 'best_cover765', lambda em, hid, bad=None, like=None: next(((o, 'Kindle (Amazon)') for o in offers if not bad(o)), (None, '')))
    E._CVSTATE765.pop('e', None); return E.cover_step742(EB, ali['it'], False, {})


def test_the_search_does_not_take_it(ali, monkeypatch):
    offers = [NEW]; assert E.cover_format765(OLD) == 'cut off (squat format)'; search(ali, monkeypatch, offers); assert ali['cov']['e'] == OLD
    good = jpg(art(1400, 2100, 21)); ali['read'][good] = True; offers.append(good); E._CVSTATE765.pop('e', None); assert E.cover_step742(EB, ali['it'], False, {}) and ali['cov']['e'] == good


def test_without_the_reader(book, monkeypatch):
    """No numpy, no reader: no picture is 'mute', none comes back, none is refused, and nothing is noted as looked at."""
    try: import numpy  # noqa: F401
    except ImportError: pass
    else: monkeypatch.setattr(CT, 'able', lambda: False); monkeypatch.setattr(CT, 'lettering', lambda d, im=None: None)
    assert not CT.able() and CT.readable3344(NEW, M) is None and CT.readable3344(OLD, M) is None and not CT.mute3344(NEW, OLD, M) and not CT.mute3344(OLD, NEW, M)
    n = len(book['posts']); assert book['go']() == 0 and book['cov']['e'] == NEW and len(book['posts']) == n and book['st'] == {}
    assert search(book, monkeypatch, [NEW]) and book['cov']['e'] == NEW                          # the search takes it as before F3344
