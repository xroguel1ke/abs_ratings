"""F3333: a file whose title page and copyright line name one other person alone. F3334: covers searched again for a better picture go in portions. F3335: a number of the recording that only a nameless edition backs. Made-up books."""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_content as C, ebook_meta as E, recording_isbns as RI
from test_f1000_ebook_content import book, epub, w  # noqa: F401
from test_f1180_cover_text import CT, clean  # noqa: F401

OUR, BY = 'Gareth Rook', 'Brandt Ansel'
B = book('p', 'Ashworld: Volume 1', OUR, d='Many humans fell.')
FRONT = ['ASHWORLD', f'by {BY}', f'Copyright © 2011 {BY}', 'All rights reserved.']
D = lambda front=FRONT, **k: C.read(epub('Ashworld', BY, front=front, opf='Ashworld: The Mill', html_title='', **k))
pen = lambda d, b=B: C.judge(d, b, C.Library([b]))['ev'].get('pen', '')


def test_all_conditions_together():
    d = D(); assert pen(d) == BY and pen(C.unpack(C.pack(d))) == BY and C.judge(d, B, C.Library([B]))['v'] != 'wrong'  # the order needs the look for a pen name
    assert pen(D(extra={'z.xhtml': f'<p>{OUR} drew the first of these worlds.</p>'})) == ''                    # our author is in the text


@pytest.mark.parametrize('front', [
    ['ASHWORLD', f'Copyright © 2011 {BY}'],                                            # the copyright line alone
    ['ASHWORLD', f'by {BY}', 'All rights reserved.'],                                  # the title page alone
    ['ASHWORLD', f'by {BY}', 'Copyright © 2011 Celia Dorn'],                           # two different persons
    ['ASHWORLD', f'by {BY}', f'Copyright © 2011 {BY} and Celia Dorn'],
    ['ASHWORLD', f'by {BY}', 'and Celia Dorn', f'Copyright © 2011 {BY}'],
    ['ASHWORLD', f'by {BY}', 'Celia Dorn', f'Copyright © 2011 {BY}'],                  # a second name on the title page
    ['ASHWORLD', f'Edited by {BY}', f'Copyright © 2011 {BY}'],
    ['ASHWORLD', f'Translated by {BY}', f'Copyright © 2011 {BY}'],
    ['ASHWORLD', f'by {BY}', f'Copyright © 2011 {BY}', f'{BY} is a pseudonym.'],
    ['ASHWORLD', 'Copyright © 2011 Belmont Holdings'],
    ['THE OTHER MILL', f'by {BY}', f'Copyright © 2011 {BY}']])                         # not our title
def test_one_condition_missing(front): assert pen(D(front)) == ''


def test_what_speaks_for_ours():
    b = {**B, 'd': 'Calla Brook and Tamsin Reeve leave Harrowgate for Pellucid Quay.'}; assert pen(D(names=['Calla', 'Tamsin', 'Harrowgate']), b) == ''   # the persons of our description
    assert pen(D(), {**B, 'au': ['Brand Ansell']}) == ''                                 # the same name, spelt otherwise


def _go(w, shelf, hid=None, answered=True):
    w.its['new']['media']['metadata'].update(title='Ashworld: Volume 1', authorName=OUR, description=B['d']); w.abs.files['new'] = epub('Ashworld', BY, front=FRONT, opf='Ashworld: The Mill', html_title='').read(); asked = []
    def f(kind, v):
        asked.append(v)
        if answered: E._SHELF762[(kind, tuple(sorted(v)))] = shelf
        return shelf or []
    w.mp.setattr(E, '_SHELF762', {}); w.mp.setattr(E, 'shelf762', f); w.mp.setattr(A, 'HARDCOVER_ENABLED', True)
    if hid: w.mp.setitem(A.HC_CACHE, 'L_new', {'id': hid, 't': 'Ashworld'})
    w.go(new_only=True); return w.json('ebook_content.json')['books']['L_new'], [v for v in asked if BY in v]


def test_a_new_file_is_an_order_at_its_first_reading(w):
    e, asked = _go(w, [{'id': 7, 'title': 'Something Else', 'authors': [BY]}]); assert e['v'] == 'wrong' and BY in e['why'] and len(asked) == 1
    assert w.json('ebook_replaced.json')['orders']['L_new']['wrong'] is True  # the usual order to the chain


@pytest.mark.parametrize('shelf', [[{'id': 5, 'title': 'Ashworld', 'authors': [BY]}], [{'id': 7, 'title': 'Other', 'authors': [BY, OUR]}], [{'id': 7, 'title': 'Ashworld: Volume 1', 'authors': [OUR]}]])
def test_hardcover_joins_the_two(w, shelf): assert _go(w, shelf, 5)[0]['v'] != 'wrong'


def test_an_empty_answer_is_one_and_none_is_not(w):
    e, _ = _go(w, [], answered=False); assert e['v'] != 'wrong' and e['dg'] and e['ht'] == 1   # tomorrow again


def test_nobody_knows_that_person(w):   # a pen name whose record is missing looks the same
    e, _ = _go(w, []); assert e['v'] != 'wrong' and 'L_new' not in (w.json('ebook_replaced.json') or {}).get('orders', {})
    

def test_only_books_of_other_people_come_back(w): assert _go(w, [{'id': 7, 'title': 'Something Else', 'authors': ['Celia Dorn']}])[0]['v'] != 'wrong'


def test_hardcover_is_switched_off(w):
    w.mp.setattr(C.Check, 'joined3333', lambda self, *a, f=C.Check.joined3333: (w.mp.setattr(A, 'HARDCOVER_ENABLED', False), f(self, *a))[1]); assert _go(w, [{'id': 7, 'title': 'Something Else', 'authors': [BY]}])[0]['v'] != 'wrong'


def test_a_name_in_capitals_is_asked_in_normal_ones(monkeypatch):
    T = __import__('types').SimpleNamespace; chk = T(A=A, E=E, items={}, audio=[], library=lambda: T(more={})); asked = []; shelf = []
    monkeypatch.setattr(A, 'rw_json', lambda *a, **k: {}); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setattr(E, 'shelf762', lambda k, v: asked.append(v) or shelf)
    go = lambda: C.Check.joined3333(chk, 'l_x', {'t': 'Deadworld', 'au': ['Gary Reed']}, 'BRYAN SMITH'); assert go() is None and {'BRYAN SMITH', 'Bryan Smith'} <= set(asked[0])
    shelf.append({'id': 1, 'title': 'Slaughterhouse', 'authors': ['Bryan Smith']}); assert go() is False
    shelf.append({'id': 2, 'title': 'Deadworld', 'authors': ['Gary Reed']}); assert go() is True


@pytest.mark.parametrize('file, data', [('author_meta_cache.json', {'hc': {'74': {'t': 1, 'a': [{'id': 3, 'canon': None, 'name': BY, 'alt': [OUR]}]}}}),
    ('author_meta_cache.json', {'hc': {'74': {'a': [{'id': 3, 'canon': 9, 'name': BY, 'alt': []}, {'id': 9, 'canon': None, 'name': OUR, 'alt': []}]}}}), ('author_meta_cache.json', {'wdp': {'Q1': {'lab': [OUR], 'n': [BY]}}}), ('co_authors889.json', {'L_x': [OUR, BY]})])
def test_what_we_keep_joins_the_two(w, file, data): A.rw_json(os.path.join(A.SCRIPT_DIR, file), data); e, asked = _go(w, []); assert e['v'] != 'wrong' and not asked


def test_a_book_of_the_library_by_both(w): w.its['old']['media']['metadata']['authorName'] = f'{OUR}, {BY}'; assert _go(w, [])[0]['v'] != 'wrong'


# ---- F3334
def _it(n, cover=True): return 'l', {'id': f'i{n:03}', 'media': {'coverPath': '/metadata/items/x/cover.jpg' if cover else None, 'metadata': {}}}


@pytest.fixture
def q(monkeypatch):
    monkeypatch.setattr(E, 'stock_waits3103', lambda: False); monkeypatch.setattr(CT, 'save', lambda dry=False: None); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(E, '_QUEUE3334', {'wait': set()}); CT.store().pop('cvq', None)


def test_the_longest_overdue_first_in_portions(clean, q, monkeypatch):
    now = int(time.time()); R = [_it(n) for n in range(300)]; st = {i['id']: {'cv': [now - (10 + n) * 86400, 1]} for n, (_, i) in enumerate(R)}
    x = E.queue3334(R, st); first = {i['id'] for _, i in R} - x; assert len(first) == E.Q_RUN3334 and min(first) > 'i200'
    for k in first: st[k]['cv'] = [now, 2]
    y = E.queue3334(R, st); second = {i['id'] for _, i in R[:240]} - y; assert len(second) == 60 and max(second) < min(first)
    assert len(E.queue3334(R, st)) >= 180 and CT.store()['cvq'][1] == E.Q_DAY3334                                   # the share of the day is used
    CT.store()['cvq'][0] = '2000-01-01'; z = E.queue3334(R, st); assert not second & ({i['id'] for _, i in R} - z - first)   # taken, but not searched: behind the others
    monkeypatch.setattr(E, 'stock_waits3103', lambda: True); CT.store()['cvq'][0] = '2000-01-01'; assert len(E.queue3334(R, st)) == 240  # a new book waits: nothing now


def test_never_in_the_queue(clean, q):
    now = int(time.time()); R = [_it(n) for n in range(100)] + [_it(200, False), _it(201), _it(202), _it(203)]; st = {i['id']: {'cv': [now - 40 * 86400, 1]} for _, i in R}
    st['i201'] = {'cv': [0, 1]}; st['i202'] = {'cv': [now, 1, 'artwork', E.LOOKS1564 - 1]}; st['i203'] = {}
    x = E.queue3334(R, st); assert len(x) == 40 and not x & {'i200', 'i201', 'i202', 'i203'} and all(E.cover_due765(st[k]) for k in ('i200', 'i201', 'i202'))
    E.queue3334(R, st, dry=True); assert CT.store()['cvq'][1] == 60  # a dry run takes no place


def test_a_fixed_spread_for_a_book_with_a_cover():
    d = 86400; S = [E.wait765(1, _it(n)[1]) / d for n in range(300)]; assert min(S) >= 7 and max(S) <= 8.75 and len({int(s * 4) for s in S}) == 7 and S == [E.wait765(1, _it(n)[1]) / d for n in range(300)]
    assert E.wait765(1, _it(1, False)[1]) == 7 * d and E.wait765(9) == 90 * d and 90 * d <= E.wait765(3, _it(1)[1]) <= 112.5 * d


def test_what_waits_is_not_searched_on_another_way(q, monkeypatch):
    l_, it = _it(1); st = {it['id']: {'cv': [int(time.time()) - 60 * 86400, 1]}}; monkeypatch.setattr(E, '_CVSTATE765', st); E._QUEUE3334['wait'] = {it['id']}
    monkeypatch.setattr(A, 'abs_session', None); assert E.cover_step742(l_, it, False, {}) is False


# ---- F3335
def test_a_number_only_a_nameless_edition_backs(monkeypatch):
    n = '9798200342419'; m = {'title': 'The Marsh Horde', 'authors': [{'name': 'Ivo Karr'}], 'publisher': '47North'}; tw = {'publisher': 'Tantor Media'}; ed = {'isbn_13': n, 'title': 'The Marsh Horde', 'reading_format_id': 1, 'publisher': None, 'language': None}
    b = RI.book2532(E, m); own = {n: ['', [], int(time.time())]}; pg = {**RI._PAGES, 'own': {}, 'read': {b: set()}, 'seen': {b}}; monkeypatch.setattr(RI, '_PAGES', pg); monkeypatch.setattr(RI, 'owners', lambda A_: own)
    f = lambda e=ed, m_=m, t=tw: RI.unbacked3335(A, E, e, m_, t); assert f()
    assert not f({**ed, 'publisher': {'name': '47North'}}) and not f({**ed, 'language': {'language': 'English'}}) and not f({**ed, 'reading_format_id': 4}) and not f({**ed, 'isbn_13': '9781503945326'})
    assert not f(m_={**m, 'publisher': 'Blackstone Publishing'}) and not f(m_={**m, 'publisher': ''}) and not f(t={'publisher': '47North'}) and not f(t={})   # Blackstone's own e-book; no recording by an audiobook house
    own[n] = ['The Marsh Horde', ['Ivo Karr'], 1, '47North']; assert not f(); own.clear(); assert not f(); own[n] = ['', [], int(time.time())]   # known; not asked
    pg['read'] = {b: {n}}; assert not f(); pg['read'] = {}; assert not f()                                          # the file prints it; the file was not read
    pg['read'] = {b: set()}; why = RI.why(A, E, n, '47North', tw, m); assert why.startswith('weak')
    g = lambda cur, eds: E.isbn_pub755(cur, '47North', eds, 'English', own=[], hc_id=5, title=m['title'], twin_pub='Tantor Media', rec=why if cur else '')[0]
    assert g(n, [ed]) == {} and g(n, []) == {'isbn': ''} and g('', []) == {}                                       # without that edition it goes, and is not taken again


def test_a_number_looked_at_before_is_looked_at_once_more(monkeypatch):
    k = '9798200342419|The Marsh Horde'; row = ('L', {'id': 'x', 'path': '/b/x', 'media': {'metadata': {'title': 'The Marsh Horde', 'isbn': '9798200342419', 'publisher': '47North', 'language': 'English', 'description': 'A long and whole description of the book, more than a stub. ' * 9}}})
    s = {'x': {'t': 1, 'ib': k, 'ia': k}}; go = lambda: len(E.isbn_due2280([row], s, set(), False)); monkeypatch.setattr(RI, 'ask', lambda *a, **k_: None); monkeypatch.setattr(E, 'owners_due2456', lambda *a: None)
    monkeypatch.setattr(RI, 'why', lambda *a: 'weak: a number of Blackstone'); known, seen = [], set(); monkeypatch.setattr(RI, 'owner_known', lambda A_, n: bool(known)); monkeypatch.setitem(RI._PAGES, 'seen', seen)
    assert (go(), go()) == (0, 0) and s['x']['ia'] == k                                                            # neither has answered: open, and no work in every run
    known.append(1); assert go() == 0; known.clear(); seen.add(RI.book2532(E, row[1]['media']['metadata'])); assert go() == 0 and s['x']['ia'] == k
    known.append(1); assert (go(), go()) == (1, 0) and s['x']['ia'] == k + '|3335'
    # a new import: looked at in its first run, the answers come later
    s['x'] = {'t': 1}; known.clear(); seen.clear(); assert (go(), go()) == (1, 0) and s['x']['ia'] == k; known.append(1); seen.add(RI.book2532(E, row[1]['media']['metadata'])); assert (go(), go()) == (1, 0)
    monkeypatch.setattr(RI, 'why', lambda *a: 'Audible has it on the recording'); s['x'] = {'t': 1, 'ib': k, 'ia': k}; assert go() == 0


def test_the_step_finds_the_recording_under_another_folder_name(monkeypatch):
    n = '9798200342419'; m = {'title': 'The Marsh Horde', 'authorName': 'Ivo Karr', 'authors': [{'name': 'Ivo Karr'}], 'publisher': '47North', 'language': 'English', 'isbn': n, 'description': ''}
    it = {'id': 'x', 'path': '/b/ebooks/Ivo Karr/02 - The Marsh Horde - A Tale', 'media': {'metadata': m, 'tags': []}}; au = {'id': 'a', 'path': '/b/audio/Ivo Karr/02 - The Marsh Horde {R}', 'media': {'metadata': {'title': 'The Marsh Horde', 'authorName': 'Ivo Karr', 'publisher': 'Tantor Media'}}}
    ed = {'isbn_13': n, 'title': 'The Marsh Horde', 'reading_format_id': 1, 'publisher': None, 'language': None}; monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'HARDCOVER_ENABLED', True); monkeypatch.setitem(A.HC_CACHE, 'L_x', {'id': 5})
    monkeypatch.setattr(RI, '_PAGES', {**RI._PAGES, 'own': {}, 'read': {RI.book2532(E, m): set()}, 'seen': {RI.book2532(E, m)}}); monkeypatch.setattr(RI, 'owners', lambda A_: {n: ['', [], int(time.time())]}); monkeypatch.setattr(RI, 'numbers', lambda *a: {})
    go = lambda idx: (monkeypatch.setattr(E, '_AUDIO_BY750', idx), E.isbn_pub_step755('L', it, True, {}, kept={'item': it, 'eds': {'editions': [ed], 'own': []}}))[1].get('isbn')
    by = {(E.core_title(m['title']), 'karr'): [('A', au)]}; assert go(by) == '' and go({}) is None
    ed = None; it2 = lambda eds: (monkeypatch.setattr(E, '_AUDIO_BY750', by), E.isbn_pub_step755('L', it, True, {}, kept={'item': it, 'eds': eds}))[1].get('isbn')
    assert it2({'editions': [], 'own': []}) is None and it2({}) is None and it2(None) is None                      # Hardcover: empty or no answer


def test_no_answer_is_no_does_not_know(monkeypatch):
    n = '9798200342419'; m = {'title': 'The Marsh Horde', 'authorName': 'Ivo Karr', 'publisher': '47North', 'language': 'English', 'isbn': n}; tw = {'publisher': 'Tantor Media'}; ed = {'isbn_13': n, 'reading_format_id': 1}; own = {}
    monkeypatch.setattr(RI, '_PAGES', dict(RI._PAGES)); monkeypatch.setattr(RI, 'owners', lambda A_: own); f = lambda: RI.unbacked3335(A, E, ed, m, tw); now = int(time.time())
    page = lambda **e: RI.pages(A, E, [('L', {'id': 'x', 'media': {'metadata': m}})], {'L_x': {'v': 'right', 'nv': 1, **e}})
    own[n] = ['', [], now]; page(yr={'c': [2019]}); assert f()
    page(); assert not f(); page(yr={'c': [2019]}, ne=1); assert not f(); page(yr={'c': [2019]}, v='unreadable'); assert not f(); page(yr={'c': [2019]}, ni=[[n, 'e']]); assert not f()   # the file: nothing read, not to the end, unreadable, prints it
    page(yr={'c': [2019]}); own[n] = ['', [], now - RI.AGAIN - 5]; assert not f(); own.clear(); assert not f()                                                            # Open Library: too long ago, never asked
    class R:
        def __init__(s, d): s.d = d
        def json(s):
            if s.d is None: raise ValueError
            return s.d
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', ''); monkeypatch.setattr(A.recorder, 'RECORD_DIR', ''); monkeypatch.setattr(A, 'DRY_RUN', True)
    for a in ((False, None), (True, None), (True, R(None)), (True, R({'error': 'too many requests'})), (True, R([]))): monkeypatch.setattr(E, '_ask853', lambda *x, a=a, **k: a); assert RI.ask_owners(A, E, [n]) is False and not own and not f()
    monkeypatch.setattr(E, '_ask853', lambda *x, **k: (True, R({}))); assert RI.ask_owners(A, E, [n]) and f()   # asked and answered: it does not know the number


def test_a_page_not_read_to_the_end_is_marked():
    e = {}; C.Check.imprint(e, {'imp': [], 'imp_off': True}, B); assert e['ne'] == 1; C.Check.imprint(e, {'imp': []}, B); assert 'ne' not in e
