"""F3210 - F3214: a file of another author under our title, a file that counts itself as another volume, the name of a row, the shelf 'Contemporary'. Made-up books."""
import io, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, abs_series as S, ebook_content as C, ebook_meta as E, graphic_audio as G
from test_f1000_ebook_content import book, epub, w   # noqa: F401 (w: a library in memory)

AU, BY, ISBN = 'Nora Ellis', 'Vera Ellison', '9780000000002'
B = book('p', 'The Night Swimmers', AU, [('Harbour Girl', '1')], 'Calla sees the dead of the harbour.')
FILE = lambda who=(BY,), **k: epub('Night Swimmers', BY, [], front=['Night Swimmers', 'A Foreword by VERA ELLISON'], opf='Night Swimmers', opf_au=who, isbn=ISBN, extra={'z.xhtml': f'<p>{BY} wrote this.</p><p>ISBN {ISBN}</p>'}, **k)


@pytest.mark.parametrize('a, b, want', [('ellis', 'ellison', False), ('john', 'johnson', False), ('hoff', 'hoffmann', False), ('dostojewski', 'dostoyevsky', True), ('hard', 'harding', False), ('stower', 'stover', True), ('yamashita', 'yameshita', True)])
def test_a_longer_name_is_no_misprint(a, b, want): assert C.alike(a, b) is want and C.alike(b, a) is want


@pytest.mark.parametrize('isbn', [None, ISBN])
def test_the_isbn_of_the_same_file_proves_nothing(isbn):
    d = C.read(FILE()); r = C.judge(d, {**B, 'isbn': isbn}, C.Library([B])); assert (r['v'], r['kind'], r['ev']['by'], r['ev']['isbn']) == ('unclear', 'author', BY, False)
    assert C.judge(C.read(FILE((AU,))), {**B, 'isbn': ISBN}, C.Library([B]))['v'] == 'right'


@pytest.mark.parametrize('who, au, t', [
    (['Admin 1'], AU, ''), (['The Night Swimmers'], AU, 'The Night Swimmers'), (['Harbour Press'], AU, ''), (['user@example.org'], AU, ''), (['jonas'], AU, ''), (['Night Swimmers'], AU, f'(eng) {AU} - Harbour Girl 01'),
    (['Ursula K. Leguin'], 'Ursula K. Le Guin', ''), (['Liu Cixin'], 'Cixin Liu', ''), (['Dagger, Ravens'], 'RavensDagger', ''), (['Ikuto Yameshita'], 'Ikuto Yamashita', ''), ([BY, AU], AU, '')])
def test_records_that_name_nobody_else(who, au, t): assert C.others3210(who, [au], t) == []


def test_two_books_of_one_name():
    assert C.their_book3210(B, BY, '', [{'id': 7, 'title': 'Night Swimmers', 'authors': [BY]}], None) == ''; sh = [{'id': 7, 'title': 'Night Swimmers', 'authors': [BY]}, {'id': 8, 'title': 'Other', 'authors': [BY]}]; f = lambda s, hid=5: C.their_book3210(B, BY, 'Night Swimmers', s, hid)
    assert f(sh, 5) == 'Night Swimmers' and f(sh, 7) == '' and f(sh[1:]) == '' and f([{**sh[0], 'authors': [BY, AU]}]) == ''  # our own book under a pen name, not known, both names


@pytest.mark.parametrize('shelf, want', [([{'id': 7, 'title': 'Night Swimmers', 'authors': [BY]}], 'wrong'), ([{'id': 8, 'title': 'Other', 'authors': [BY]}], 'unclear'), (None, 'unclear')])
def test_the_run_asks_for_the_books_of_the_other_one(w, shelf, want):
    m = w.its['new']; m['media']['metadata'].update(title='The Night Swimmers', authorName=AU, isbn=ISBN, description=B['d']); w.abs.files['new'] = FILE().read()
    w.mp.setattr(A, 'HARDCOVER_ENABLED', True); w.mp.setitem(A.HC_CACHE, 'L_new', {'id': 5, 't': 'The Night Swimmers'}); w.mp.setattr(E, 'shelf762', lambda k, v: shelf if k == 'a' and BY in v else []); w.go(new_only=True)
    e = w.json('ebook_content.json')['books']['L_new']; assert e['v'] == want and e['rv'] == C.RECORD3210 and (want != 'wrong' or BY in e['why'])


def test_our_own_persons_or_several_contributors_prevent_an_order():
    L = C.Library([B]); f = lambda who, names=(), d='Calla Brook and Tamsin Reeve see the dead of Harrowgate.': C.judge(C.read(epub('Night Swimmers', BY, list(names), front=['Night Swimmers', f'by {BY}'], opf='Night Swimmers', opf_au=who)), {**B, 'd': d}, L)
    assert f((BY,))['ev'].get('by') == BY and 'by' not in f((BY,), ('Calla', 'Tamsin', 'Harrowgate'))['ev'] and 'by' not in f((BY, 'Quentin Moore'))['ev']
    assert f((BY,), d=f'A new series by {BY}.')['ev'].get('by') == BY  # the description of the file names its own author


def test_an_old_right_one_is_read_once_more(w):
    w.go(new_only=True); c = lambda: C.Check(A, E, [('L', w.its['old'])], [], False); x = c(); k = 'L_old'; x.books[k] = {'s': x.sig(w.its['old']), 'v': 'right', 'ver': C.VERSION, 'yv': C.YI.VERSION, 'mv': C.SEVERAL, 'bj': C.BRANDS2973, 'nv': C.YI.NAMES, 'nw': 5}
    x.recs = {'old': {'t': 'Tide', 'a': [AU]}}; assert x.due(k) == 'several'
    x.recs = {'old': {'t': 'Tide', 'a': ['Ada Quill']}}; assert x.due(k) == ''
    x.recs = {'old': {'t': 'Tide', 'a': [AU]}}; x.books[k]['rv'] = C.RECORD3210; assert x.due(k) == ''


def vol(t, sub, desc, end): return C.read(epub(t, 'Ada Quill', ['Ilvane', 'Torrick'], front=['Contents'], html_title='', opf=t, opf_au=('Ada Quill',), extra={'z.xhtml': end}))
def test_three_voices_for_another_volume():
    b = book('h', 'Heroes of the Last Pier', 'Ada Quill', [('The Pier Folk', '3')], 'Ilvane and Torrick hold the pier.', folder='03 - Heroes of the Last Pier - 3rd Edition')
    f = lambda t, d: {'opf': t, 'opf_d': d}; T, D = 'Heroes of the Last Pier: 4th Edition', ['Heroes of the Last Pier: 4th Edition is book 4 in the Pier Folk LitRPG series that features heroes.']
    assert C.record_volume3212(f(T, D), b) == 4 and C.record_volume3212(f('The Pier Folk, Book 4', D), b) == 4 and C.record_volume3212(f('Pier Folk: Book 4', ['Rain. The Pier Folk, Book 4.']), b) == 4
    dz = book('z', 'Siege of the Quay', 'Ada Quill', [('Legend of Dorn', '9')]); assert C.record_volume3212(f('Siege of the Quay (Legacy of the Quay, Book 3)', ['Book 3 of Legacy of the Quay, part of The Legend of Dorn.']), dz) is None and C.record_volume3212(f('Legacy, Book 3', ['Book 3 of Legacy of the Quay, part of The Legend of Dorn.']), dz) is None
    for t in ('Siege of the Quay: The Legend of Dorn, Book 2', 'The Legend of Dorn, Book 2: Siege of the Quay'): assert C.record_volume3212(f(t, ['Book 2 of The Legend of Dorn.']), dz) is None  # two counts of one series
    assert C.record_volume3212(f('The Legend of Dorn, Book 2: Rain', ['Book 2 of The Legend of Dorn.']), dz) == 2
    for x, y, z in (('Heroes of the Last Pier, Book 4', D, b), (T, [], b), (T, ['Book 4 of another row'], b), ('Heroes of the Last Pier', D, b), (T.replace('4th', '3rd'), D, b), (T, D, {**b, 'folder': '03 - Heroes'}), (T, D, {**b, 'ser': [('The Pier Folk', '4')]})): assert C.record_volume3212(f(x, y), z) is None
    d = vol(T, '', '', '<p>END OF BOOK FOUR</p><p>by Ada Quill</p>'); d['opf_d'] = D; L = C.Library([b]); assert C.judge(d, b, L)['v'] == 'wrong' and C.judge(C.unpack(C.pack(d)), b, L)['v'] == 'wrong'
    d['opf_d'] = []; assert C.judge(d, b, L)['v'] != 'wrong'


def test_the_description_of_the_record_is_read():
    x = epub('T', 'Ada Quill'); import zipfile; o = io.BytesIO()
    with zipfile.ZipFile(x) as a, zipfile.ZipFile(o, 'w') as z:
        for n in a.namelist(): z.writestr(n, a.read(n).replace(b'</metadata>', b'<dc:description>&lt;p&gt;Rain falls. The Tide is book 4 of Saltmarsh.&lt;/p&gt; More.</dc:description></metadata>'))
    o.seek(0); assert C.read(o)['opf_d'] == ['The Tide is book 4 of Saltmarsh.'] and C.read(epub('T', 'Ada Quill'))['opf_d'] == []


def drama(no, aud=None): return {'kind': 'ga', 'hit': {'kind': 'ga', 'label': {'series': 'Lamp Chronicles', 'no': str(no), 'title': f'T{no}'}, 'pages': [{'authors': ['Ann Quill'], 'series': 'Lamp Chronicles'}], 'aud': [{'asin': f'B{no}', 'title': f'T{no}', 'authors': [{'name': 'Ann Quill'}], 'series': [{'title': aud, 'sequence': str(no)}]}] if aud else []}}


@pytest.mark.parametrize('names, want', [(['The Lamp Chronicles'] * 2, 'The Lamp Chronicles'), (['The Lamp Chronicles'], ''), (['The Lamp Chronicles', 'Lamp Chronicles'], ''), (['Lamp Tales'] * 3, ''), ([], '')])
def test_a_volume_audible_does_not_have_follows_its_row(names, want):
    st = {'books': {'g_5': drama(5), **{f'g_{i}': drama(i, n) for i, n in enumerate(names, 1)}}}; assert G.row_name(st, 'g_5', st['books']['g_5']) == want


def test_the_name_the_row_has_already_wins():
    st = {'books': {'g_5': drama(5), 'g_1': {**drama(1, 'The Lamp Chronicles'), 'row': 'The Coven'}, 'g_2': {**drama(2, 'The Lamp Chronicles'), 'row': 'The Coven'}}}; assert G.row_name(st, 'g_5', st['books']['g_5']) == 'The Coven'


def test_a_genre_you_took_off_stays_off():
    assert S.leaf3214(['Epic Fantasy'], 6, {'fantasy'}) == ['Epic Fantasy'] and S.leaf3214(['Fantasy', 'Contemporary'], 6, {'contemporary fantasy'}) == ['Fantasy', 'Contemporary'] and S.places_last1245(['Epic Fantasy']) == ['Epic Fantasy']
    lad = [['Science Fiction & Fantasy', 'Science Fiction', 'Space Opera']]; assert S.rebuild_genres(['Space Opera'], lad, 6, {'sciencefiction'}) == ['Space Opera'] and S.rebuild_genres(['Space Opera'], lad, 6) == ['Science Fiction', 'Space Opera']
    rec = lambda: [{'lib': 'L', 'id': 'a', 'title': 'T', 'authors': [{'name': 'Ann Quill'}], 'series': [], 'genres': ['Epic Fantasy'], 'tags': [], 'locks': set(), 'narrators': [], 'lang': 'English', 'subtitle': ''}]
    for drops, want in ((set(), ['Fantasy', 'Epic Fantasy']), ({'fantasy'}, ['Epic Fantasy'])):
        out = []; r = rec(); S.normalize_genres({'dry_run': False, 'genre_max': 6, 'abs_update': lambda *a, **k: out.append(a) or True, 'user_genre_drops3214': lambda k: drops}, r); assert (out[0][3]['genres'] if out else r[0]['genres']) == want
    src = open(E.__file__, encoding='utf-8').read(); assert "S.leaf3214(new, A.GENRE_MAX or 6, A.user_dropped(key, 'genres'))" in src


@pytest.mark.parametrize('g, want', [
    (['Contemporary', 'Fantasy'], ['Fantasy', 'Contemporary Fantasy']), (['Fantasy', 'Contemporary', 'Urban Fantasy'], ['Fantasy', 'Contemporary Fantasy', 'Urban Fantasy']), (['Romance', 'Contemporary'], ['Romance', 'Contemporary Romance']),
    (['Contemporary', 'Fantasy', 'Contemporary Fantasy'], ['Fantasy', 'Contemporary Fantasy']), (['Contemporary', 'Fantasy', 'Romance'], None), (['Contemporary'], None), (['Space Opera'], ['Science Fiction', 'Space Opera']),
    (['Epic Fantasy', 'Romance'], ['Fantasy', 'Epic Fantasy', 'Romance']), (['Romance', 'Urban Fantasy'], None), (['Fairy Tales'], None), ([], None)])
def test_the_shelf_below_the_main_genre(g, want): r = S.leaf3214(g); assert r == (want or g) and S.leaf3214(r) == r
