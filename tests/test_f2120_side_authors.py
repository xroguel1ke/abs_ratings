"""F2120 - F2125: photo and biography for the authors of the manga and Graphic Audio libraries (authors_meta.beside)."""
import copy, hashlib, json, os, sys, time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_f773_authors import A, E, M, U, BIO, LIB, EB, Abs, Resp, author, hc, item  # noqa: E402
import author_sources as S  # noqa: E402

GA, MG = 'lib-g', 'lib-m'
BIO2 = 'John Roe is an American novelist and the author of the Red Fox books. He was born in Boston and lives in Maine with his wife.'
PIC = 'http://x/jane.jpg'


class Abs2(Abs):
    def get(self, url, **k):
        p = url.split('/api/')[1].split('/')
        if p[-1] == 'image': a = self.find(p[1]); return Resp({}, 200, (a.get('_pic') or a['imagePath']).encode())
        return super().get(url, **k)


@pytest.fixture
def w(monkeypatch, tmp_path):
    """go(**k) -> stats of one run; the world stays between two runs. Every request outside is in w.asked."""
    class W: pass
    w = W(); w.asked, w.books, w.aud, w.links, w.prod, w.lookups, w.dir, w.dry = [], {}, {}, {}, {}, {}, tmp_path, False
    j = tmp_path / 'changes.jsonl'; j.write_text(''); w.journal = lambda: [json.loads(x) for x in j.read_text().splitlines()]
    def note(item_, key, title, field, old, new, source, extra=None):
        with open(j, 'a') as f: f.write(json.dumps({'run': 'r', 'ts': time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime()), 'item': item_, 'title': title, 'field': field, 'old': old, 'new': new, 'source': source, 'dry_run': A.DRY_RUN, **(extra or {})}) + '\n')
    w.note = note
    for n, v in dict(journal_change=note, scan_gate=lambda: None, _undone_ids=lambda: set(), LIBRARY_IDS=[LIB], EBOOK_LIBRARY_IDS=[EB], GRAPHIC_AUDIO_LIBRARY_IDS=[GA], MANGA_LIBRARY_IDS=[MG], HARDCOVER_ENABLED=True, library_fiction756=lambda l: True, CHANGES_FILE=str(j), SCRIPT_DIR=str(tmp_path)).items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setenv('AUTHOR_META_DIR', str(tmp_path)); monkeypatch.setattr(M, 'own_covers', lambda b: ()); monkeypatch.setattr(M, 'night', lambda: False)
    def audnexus(path, region):
        w.asked.append(path); k, i = path.split('/')
        if k == 'books': return {'authors': [{'name': n, 'asin': a} for n, a in w.prod.get(i, [])]}
        r = w.aud.get(i); return {'name': r[0], 'description': r[1], 'image': r[2]} if r else {}
    monkeypatch.setattr(M, '_audnexus', audnexus)
    def hc_ask(q, v, **k): w.asked.append('hardcover'); return {'books': []}
    monkeypatch.setattr(E, 'hc_ask760', hc_ask, raising=False); monkeypatch.setattr(M, 'HC_GAP', 0)
    def image(u, c, cov=(), side=M.MIN_SIDE):
        if u not in c['img']: w.asked.append(u); c['img'][u] = {'t': int(time.time()), 'why': '', 'sha': hashlib.sha1(u.encode()).hexdigest()}
        return c['img'][u]
    monkeypatch.setattr(M, 'fetch_image', image)
    monkeypatch.setattr(S.YS, 'ENABLED', True); monkeypatch.setattr(S.YS, 'SIMULATED', False); monkeypatch.setattr(S.YS, 'cached', lambda k: {})
    def get(url, params, accept, free=False): w.asked.append(url.split('/')[2]); return w.lookups.get(url.split('/')[2], lambda p: {'query.wikidata.org': {'results': {'bindings': []}}, 'openlibrary.org': {'docs': []}}.get(url.split('/')[2]))(params)   # F2481, F2482: they know nobody
    monkeypatch.setattr(S.YS, '_get', get)
    # the works of the cast: two libraries that know Jane Doe, with text and photo written by this module
    w.abs = Abs2({LIB: [author('a1', 'Jane Doe', asin='B0JANE0001', description=BIO, imagePath='/m/a1.jpg', _pic=PIC)], EB: [], GA: [], MG: []}, {LIB: [item('i1', 'The Red Fox', 'Jane Doe', series='Foxes #1')], EB: [], GA: [], MG: []})
    note('author:a1', '', 'Jane Doe', 'author_description', None, BIO, 'authors773: product'); note('author:a1', '', 'Jane Doe', 'author_image', None, PIC, 'authors773: product')
    json.dump({'aud': {}, 'book': {}, 'hc': {}, 'img': {PIC: {'t': int(time.time()), 'why': '', 'sha': hashlib.sha1(PIC.encode()).hexdigest()}}}, open(tmp_path / M.CACHE, 'w'))
    json.dump({'a1': {'t': int(time.time()), 'v': M.RULES, 'name': 'Jane Doe', 'n': 1, 'books': 1, 'done': 1}}, open(tmp_path / M.STATE, 'w'))
    def go(libs=(LIB, EB, MG, GA), **k):
        w.asked.clear(); w.abs.writes.clear()
        for n, v in dict(abs_session=w.abs, DRY_RUN=w.dry, HC_CACHE={f'{l}_{i}': {'id': b} for (l, i), (b, _) in w.books.items()}, AUTHOR_LINKS=w.links).items(): monkeypatch.setattr(A, n, v)
        c = json.load(open(tmp_path / M.CACHE)); c['hc'].update({str(b): {'t': int(time.time()), 'a': r} for b, r in w.books.values()}); json.dump(c, open(tmp_path / M.CACHE, 'w'))
        return M.run_task(A, list(libs), w.dry, **k)
    w.go = go
    def add(lib, aid, name, *its, **k):
        w.abs.authors[lib].append(author(aid, name, lib, numBooks=len(its) or 1, **k)); w.abs.items_[lib] += its
        return w.abs.authors[lib][-1]
    w.add = add; w.file = lambda n: json.load(open(tmp_path / n))
    return w


def test_the_same_person_brings_text_and_photo_without_a_request(w):
    a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); st = w.go()
    assert a['description'] == BIO and a['imagePath'] and w.asked == [] and (st['bio'], st['photo'], st['complete']) == (1, 1, 1)
    assert ('post', 'g1', {'url': PIC}) in w.abs.writes and w.file(M.STATE)['g1']['done'] and {x[1] for x in w.abs.writes} == {'g1'}
    j = [x for x in w.journal() if x['item'] == 'author:g1']; assert {x['field'] for x in j} >= {'author_description', 'author_image'} and all(x['old'] is None and x['lib'] == GA and x['source'].startswith('authors773') for x in j)  # undo as everywhere
    w.go(); assert not w.abs.writes and not w.asked  # run twice


def genre(it, *g): it['media']['metadata']['genres'] = list(g); return it


def test_without_a_shared_book_the_name_needs_a_second_witness(w, monkeypatch):
    """Review: 'Andy Weir' (the product names his ID), 'Drew Hayes' (GraphicAudio's parts name no ID: the genre), and namesakes."""
    w.links = {'Jane Doe': ['B0JANE0001']}; a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'Another Play', 'Jane Doe', asin='B0PLAY0001'))
    with monkeypatch.context() as m: m.setattr(M, '_audnexus', lambda *x: None); w.go(); assert not a['description'] and not a['imagePath']   # no answer about the product: nothing yet
    w.prod = {'B0PLAY0001': [('Jane Doe', 'B0JANE0001')]}; w.go(); assert a['description'] == BIO and a['imagePath'] and w.asked == ['books/B0PLAY0001']


def test_the_shop_names_another_person_of_that_name(w):
    genre(w.abs.items_[LIB][0], 'Fantasy'); w.links = {'Jane Doe': ['B0JANE0001']}; w.prod = {'B0PLAY0001': [('Jane Doe', 'B0OTHER001')]}; w.aud = {'B0OTHER001': ('Jane Doe', '', '')}
    a = w.add(GA, 'g1', 'Jane Doe', genre(item('d1', 'Another Play', 'Jane Doe', asin='B0PLAY0001'), 'Fantasy')); w.go(); assert not a['description'] and not a['imagePath']
    w.go(); assert not w.asked and not w.abs.writes   # kept, not asked in every run


def test_the_shop_names_no_id_the_genre_speaks(w):
    genre(w.abs.items_[LIB][0], 'Fantasy', 'Fiction'); a = w.add(GA, 'g1', 'Jane Doe', genre(item('d1', 'Another Play', 'Jane Doe'), 'Romance', 'Fiction')); w.go(); assert not a['description'] and not a['imagePath']
    genre(w.abs.items_[GA][0], 'fantasy'); w.go(); assert a['description'] == BIO and a['imagePath'] and not w.asked


def test_an_object_with_the_books_of_two_people_makes_the_name_doubtful(w):
    """Review: such an object was left out, and the other one then passed for 'the only person of that name'."""
    genre(w.abs.items_[LIB][0], 'Fantasy'); w.add(EB, 'e1', 'Jane Doe', item('i2', 'Laughing', 'Jane Doe'), description='x', imagePath='/m/e1.jpg')
    w.books = {(EB, 'i2'): (2, [hc(11, 'Jane Doe', bio=BIO, asins=['B0JANE0001']), hc(22, 'Jane Doe', bio=BIO2, asins=['B0OTHER001'])])}
    a = w.add(GA, 'g1', 'Jane Doe', genre(item('d1', 'Another Play', 'Jane Doe'), 'Fantasy')); w.go(); assert not a['description'] and not a['imagePath']


def test_a_photo_you_replaced_there_does_not_come_here(w):
    w.links = {'Jane Doe': ['B0JANE0001']}; w.aud = {'B0JANE0001': ('Jane Doe', BIO, PIC)}; c = w.file(M.CACHE); c['aud']['B0JANE0001|us'] = {'t': int(time.time()), 'name': 'Jane Doe', 'asin': 'B0JANE0001', 'description': BIO, 'image': PIC}; json.dump(c, open(w.dir / M.CACHE, 'w'))
    w.abs.authors[LIB][0]['_pic'] = 'a photo of yours'; a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); w.go()
    assert a['description'] == BIO and not a['imagePath'] and 'replaced by hand' in w.file(M.OPEN)['g1']['why']; w.go(); assert not w.abs.writes


def test_a_quick_run_without_due_authors_lists_no_books(w, monkeypatch):
    seen = []; real = E.items; monkeypatch.setattr(E, 'items', lambda l: seen.append(l) or real(l)); w.go(libs=(LIB, EB), only={f'{LIB}_i1'}); assert not seen


def test_a_mangaka_of_the_same_name_is_not_the_novelist(w):
    a = w.add(MG, 'm1', 'Jane Doe', item('v1', 'Sword Days, Vol. 01', 'Jane Doe', series='Sword Days #1')); w.go(); assert not a['description'] and not a['imagePath'] and not [x for x in w.abs.writes if x[1] != 'm1']


def test_a_mangaka_with_the_same_series_is(w):
    a = w.add(MG, 'm1', 'Jane Doe', item('v1', 'Foxes, Vol. 01', 'Jane Doe', series='Foxes #1')); w.go(); assert a['description'] == BIO and a['imagePath'] and not w.asked


def test_two_people_of_one_name_need_the_shared_work(w):
    """David Mitchell, novelist and comedian: two objects that lead to two people at Hardcover."""
    w.add(EB, 'e1', 'Jane Doe', item('i2', 'Laughing', 'Jane Doe'), asin='B0OTHER001', description=BIO2.replace('John Roe', 'Jane Doe'), imagePath='/m/e1.jpg')
    w.books = {(LIB, 'i1'): (1, [hc(11, 'Jane Doe', bio=BIO, asins=['B0JANE0001'])]), (EB, 'i2'): (2, [hc(22, 'Jane Doe', bio=BIO2, asins=['B0OTHER001'])])}
    a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'Another Play', 'Jane Doe')); w.go(); assert not a['description'] and not a['imagePath']
    b = w.add(GA, 'g2', 'Jane  Doe', item('d2', 'The Red Fox', 'Jane  Doe')); w.abs.authors[GA].remove(a); w.abs.items_[GA] = w.abs.items_[GA][1:]; w.go(); assert b['description'] == BIO


def test_a_name_of_one_word_needs_the_shared_work(w):
    w.abs.authors[LIB][0]['name'] = 'Roy'; w.abs.items_[LIB][0]['media']['metadata']['authorName'] = 'Roy'; a = w.add(GA, 'g1', 'Roy', item('d1', 'Another Play', 'Roy')); w.go(); assert not a['description']


def test_what_you_took_away_there_does_not_come_here(w):
    w.abs.authors[LIB][0].update(description=None, updatedAt=int(time.time() * 1000) + 9000); a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); w.links = {'Jane Doe': ['B0JANE0001']}; w.aud = {'B0JANE0001': ('Jane Doe', BIO, PIC)}
    w.go(); assert not a['description'] and a['imagePath'] and 'refused by hand' in w.file(M.OPEN)['g1']['why']


def test_what_you_took_away_here_stays_away(w):
    a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); w.go(); a.update(imagePath=None, updatedAt=int(time.time() * 1000) + 9000); w.go(); assert not w.abs.writes and not a['imagePath'] and a['description']


def test_your_own_text_is_never_replaced(w):
    a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe'), description='Mine.'); w.go(); assert a['description'] == 'Mine.' and a['imagePath'] and not [x for x in w.abs.writes if x[0] == 'patch' and 'description' in x[2]]


def test_an_unproven_text_is_not_taken_over(w):
    w.abs.authors[LIB].append(author('a2', 'John Roe', asin='B0WHO00001', description='John Roe is a plumber and lives in Texas, where he was born and raised by his parents.')); w.abs.items_[LIB].append(item('i9', 'Night Sky', 'John Roe')); json.dump({**w.file(M.STATE), 'a2': {'t': int(time.time()), 'v': M.RULES, 'name': 'John Roe', 'n': 1, 'books': 1}}, open(w.dir / M.STATE, 'w'))
    a = w.add(GA, 'g2', 'John Roe', item('d1', 'Night Sky', 'John Roe')); w.go(); assert not a['description']


def test_a_test_run_writes_nothing(w):
    w.dry = True; a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); st = w.go(); assert not w.abs.writes and not a['description'] and st['bio'] == 1 and [x for x in w.journal() if x['item'] == 'author:g1' and x['dry_run']]


def test_only_here_the_product_proves_the_author(w):
    w.prod = {'B0PLAY0001': [('John Roe', 'B0ROE00001')]}; w.aud = {'B0ROE00001': ('John Roe', BIO2, 'http://x/roe.jpg')}
    a = w.add(GA, 'g1', 'John Roe', item('d1', 'Dragon Day', 'John Roe', asin='B0PLAY0001')); w.go(); assert a['description'] == BIO2 and a['imagePath'] and a['asin'] == 'B0ROE00001'
    assert 'hardcover' not in w.asked; w.go(); assert not w.abs.writes and not w.asked


def test_only_here_and_nothing_proven_stays_empty(w):
    """'Koyoharu Gotouge', 'Bill Oakley' (an empty page): empty is right, and it is not asked every run."""
    w.prod = {'B0PLAY0001': [('John Roe', 'B0ROE00001')]}; w.aud = {'B0ROE00001': ('John Roe', '', '')}
    a = w.add(GA, 'g1', 'John Roe', item('d1', 'Space 1969', 'John Roe', asin='B0PLAY0001')); w.lookups = {'query.wikidata.org': lambda p: {'results': {'bindings': []}}}; w.go(); assert not a['description'] and not a['imagePath'] and 'g1' in w.file(M.OPEN) and w.asked.count('query.wikidata.org') == 2
    w.go(); assert not w.asked and not w.abs.writes


def test_the_entry_of_the_series_names_the_author(w):
    """F2123, 'Hideyuki Kikuchi': an empty Audible page, no other library has the book; Wikidata's entry of title and author does."""
    row = {'w': {'value': 'http://www.wikidata.org/entity/Q1'}, 'how': {'value': 'l'}, 'd': {'value': '1983-01-01T00:00:00Z'}, 'prec': {'value': '9'}, 'rk': {'value': 'x#NormalRank'}, 'ans': {'value': 'John Roe'}}
    val = lambda v: [{'mainsnak': {'datavalue': {'value': v}}, 'rank': 'normal'}]
    def wd(p): return {'entities': {'Q1': {'claims': {'P50': val({'id': 'Q2'})}}}} if p['ids'] == 'Q1' else {'entities': {'Q2': {'labels': {'en': {'value': 'John Roe'}}, 'claims': {'P31': val({'id': 'Q5'})}, 'sitelinks': {'enwiki': {'title': 'John Roe'}}}}}
    w.lookups = {'query.wikidata.org': lambda p: {'results': {'bindings': [row]}} if 'Night Hunter' in p['query'] else None, 'www.wikidata.org': wd, 'en.wikipedia.org': lambda p: {'query': {'pages': {'1': {'pageprops': {'wikibase_item': 'Q2'}, 'extract': BIO2}}}}}
    a = w.add(GA, 'g1', 'John Roe', item('d1', 'Raiser of Gales', 'John Roe', series='Night Hunter #2'), item('d2', 'Dark Nocturne', 'John Roe', series='Night Hunter #10')); w.go()
    assert a['description'].startswith('John Roe is an American') and a['description'].endswith(S.WIKI) and w.asked.count('query.wikidata.org') == 1 and not a['imagePath']
    w.go(); assert not w.asked and not w.abs.writes


def test_the_four_libraries_get_what_they_got_before(w):
    """The same world with and without the two libraries: the writes to the four are equal, and a book over there is no witness here."""
    w.links = {'Ann Poe': ['B0ANN00001']}; w.aud = {'B0ANN00001': ('Ann Poe', 'Ann Poe is a doctor of dentistry in Texas; Dragon Day was the best day of life at the clinic there.', 'http://x/ann.jpg')}
    w.add(LIB, 'a2', 'Ann Poe', item('i5', 'Garden Bulbs', 'Ann Poe')); first = copy.deepcopy((w.abs.authors, w.abs.items_)); files = {n: (w.dir / n).read_text() for n in (M.CACHE, M.STATE, 'changes.jsonl')}
    w.go(libs=(LIB, EB)); one = sorted(map(str, w.abs.writes)); w.abs.authors, w.abs.items_ = first
    for n, t in files.items(): (w.dir / n).write_text(t)
    if (w.dir / M.OPEN).exists(): os.remove(w.dir / M.OPEN)
    w.add(GA, 'g1', 'Ann Poe', item('d1', 'Dragon Day', 'Ann Poe')); w.add(MG, 'm1', 'Jane Doe', item('v1', 'Sword Days, Vol. 01', 'Jane Doe')); w.go(); assert sorted(str(x) for x in w.abs.writes if x[1][0] in 'ae') == one


def test_a_quick_run_looks_only_at_its_new_books(w):
    a = w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); b = w.add(GA, 'g2', 'John Roe', item('d2', 'Dragon Day', 'John Roe', asin='B0PLAY0001')); c = w.add(LIB, 'a2', 'Ann Poe', item('i5', 'Garden', 'Ann Poe', asin='B0GARDEN01'))
    w.go(only={f'{GA}_d1'}); assert a['description'] and not w.asked and {x[1] for x in w.abs.writes} == {'g1'}
    w.prod = {'B0PLAY0001': [('John Roe', 'B0ROE00001')]}; w.aud = {'B0ROE00001': ('John Roe', BIO2, 'http://x/roe.jpg')}; w.go(only={f'{GA}_d2'}); assert b['description'] == BIO2 and not c['description']


def test_the_totals_count_all_libraries(w):
    w.add(GA, 'g1', 'Jane Doe', item('d1', 'The Red Fox', 'Jane Doe')); w.go(); t = w.file(M.TOTALS); assert set(t['libs']) == {LIB, EB, GA, MG} and t['libs'][GA]['both'] == 1


def test_the_e_book_reader_never_opens_a_graphic_audio_book(w):
    w.add(GA, 'g1', 'John Roe', item('d1', 'Dragon Day', 'John Roe')); w.go(); assert [b['epub'] for o in M.shelf({GA: w.abs.authors[GA]}, {M.key_of('John Roe')}) for b in o['books']] == [False]


def test_these_libraries_are_on_no_list_of_the_others(w, monkeypatch):
    seen = []; monkeypatch.setattr(__import__('new_books'), 'note', lambda l, i: seen.append(l)); w.go(); [E.items(l) for l in (GA, MG, LIB)]; assert set(seen) <= {LIB, EB} and LIB in seen


# ---------------------------------------------------------------- the runs
def test_switched_off_means_off_here_too(monkeypatch):
    ran = []; monkeypatch.setattr(M, 'run_task', lambda *a, **k: ran.append(k)); monkeypatch.setattr(A, 'AUTHOR_META', False); A.new_authors2124([f'{GA}_d1']); assert not ran
    monkeypatch.setattr(A, 'AUTHOR_META', True); A.new_authors2124([]); assert not ran; A.new_authors2124([f'{GA}_d1']); assert ran == [{'only': [f'{GA}_d1']}]


def test_which_run_does_it():
    a = open(A.__file__, encoding='utf-8').read(); m = a[a.index('def main():'):]
    assert 'new_authors2124(graphic_step1970(True))' in m and m.index('graphic_step1970(bool(ONLY_ITEMS))') < m.index('author_libs2120(), DRY_RUN)  # F2120') and m.count('author_libs2120()') == 2 and 'list(MANGA_LIBRARY_IDS), DRY_RUN' not in m


def test_graphic_audio_and_the_author_task_do_not_stop_each_other(monkeypatch):
    import graphic_audio as G
    def boom(*a, **k): raise RuntimeError('source away')
    monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', [GA]); monkeypatch.setattr(A, 'wait_for_abs_scan', lambda *a, **k: None); monkeypatch.setattr(A, 'TASK_FAILED', set()); monkeypatch.setattr(A, 'AUTHOR_META', True)
    monkeypatch.setattr(G, 'run', boom); monkeypatch.setattr(M, 'run_task', boom); assert A.graphic_step1970() is None and A.new_authors2124(None) is None and A.new_authors2124(['x_1']) is None
    assert A.TASK_FAILED == {'Graphic Audio failed', 'author task failed'}
