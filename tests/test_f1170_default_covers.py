"""F1170: the default picture of an e-book program (OverDrive ReaderWorks) is no cover; F1171: a small book cover on an audiobook gives way to the clearly larger one of
its e-book when no square one is found; F1172: the photo of a book on an even ground is searched for a better picture. All pictures are drawn."""
import base64, io, json, time
import pytest
from test_f853_audiobook_cover import world, ebook, art, jpg, page, LIB, EB, A, E, Image, ImageDraw


def readerworks(w=510, h=680):
    """Rebuilt from the fingerprint (coarse colour fields, not the picture itself)."""
    return Image.frombytes('RGB', (12, 16), base64.b85decode(E.DEFAULTS1170[0][2])).resize((w, h), 0)


def jpeg(im, q=30):
    o = io.BytesIO(); im.convert('RGB').save(o, 'JPEG', quality=q); return o.getvalue()


def photo(ground=(106, 112, 110), title=False):
    im = Image.new('RGB', (304, 500), ground); d = ImageDraw.Draw(im); d.polygon([(48, 62), (246, 67), (242, 368), (42, 360)], fill=(250, 250, 240))
    d.rectangle([80, 90, 210, 104], fill=(90, 110, 40)); d.rectangle([60, 270, 210, 300], fill=(20, 50, 90))
    if title: d.rectangle([60, 410, 240, 440], fill='white')
    return im


def test_f1170_known_in_every_size():
    for d in (jpg(readerworks()), jpeg(readerworks(255, 340)), jpeg(readerworks(1020, 1360)), jpeg(readerworks(500, 667), 60)):
        assert E.cover_verdict853(d) == E.cover_verdict896(d) == E.cover_bad750(d) == 'default picture'
        assert not E.cover_good765(d) and E.portrait_from_square750(d) is None
    dark = readerworks().point(lambda v: v // 3)
    for im in (art(510, 680), art(510, 680, 3), readerworks().transpose(0), readerworks().transpose(1), readerworks(680, 680), dark, Image.new('RGB', (510, 680), (50, 45, 40))):
        assert not E.default_picture1170(im)
    assert 'default picture' in E.WRONG853 and E.cover_bad750(jpg(art(800, 1200))) == ''


sq = lambda d: E.squared3020(d)  # F3020: a book cover on an audiobook stands between dark, blurred sides


def twin(W, iid='e', title='Stalingrad', cover=None, path='/data/ebooks/Antony Beevor/Stalingrad', **k):
    W['add'](iid, title, cover or jpg(art(1000, 1500)), lib='ebooks', path=path, **k); return W['cov'][iid]


def test_f1170_scarlett_searched_at_once(world):
    W = world; W['add']('a', 'Stalingrad', jpg(readerworks())); good = twin(W); now = int(time.time())
    old = {'a': {'h': E.md5_1032(W['cov']['a']), 'v': 'portrait', 'sig': '1|/metadata/items/a/cover.jpg', 'w': 2, 'cp': 1, 't': now, 'n': 1, 'ts': now, 'lm': None}}
    json.dump(old, open(W['tmp'] / E.STATE853, 'w'))                    # judged a real portrait an hour ago, waiting for a square one
    assert W['run']() == {'set': 1} and W['cov']['a'] == sq(good)
    s = W['state']()['a']; assert s['v'] == 'side bars' and s['n'] == 1    # a square one is still looked for
    assert W['run']() == {} and not W['posts'] and not W['asked']
    W['age']('a', 8); q = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); assert W['run']()['set'] == 1 and W['cov']['a'] == q


def test_f1170_looked_at_before_the_changed_stock(world, monkeypatch):
    W = world; monkeypatch.setattr(E, 'LOOK853', 2); now = int(time.time()); st = {}      # only so many looks per run: 'Scarlett' had the youngest look and stood last
    for k in range(4): W['add'](f'x{k}', f'Berlin {k}', jpg(art(900, 900, k))); st[f'x{k}'] = {'h': 'x', 'v': '', 'sig': 'old', 'w': 2, 'ts': now - 9000, 'lm': None}
    W['add']('a', 'Stalingrad', jpg(readerworks())); good = twin(W)
    st['a'] = {'h': E.md5_1032(W['cov']['a']), 'v': 'portrait', 'sig': '1|/metadata/items/a/cover.jpg', 'w': 2, 'cp': 1, 't': now, 'n': 1, 'ts': now, 'lm': None}
    json.dump(st, open(W['tmp'] / E.STATE853, 'w')); W['run'](); assert W['cov']['a'] == sq(good)


def test_f1170_the_ebook_has_it_too(world):
    W = world; W['add']('a', 'Stalingrad', jpg(readerworks())); twin(W, cover=jpg(readerworks()))
    assert W['run']() == {'not found': 1} and not W['posts'] and W['state']()['a']['v'] == 'default picture'
    assert W['run']() == {} and not W['asked']


def test_f1170_no_candidate_from_the_shops(world):
    W = world; W['add']('a', 'Stalingrad', None); W['shop']('ebook', 'Stalingrad', readerworks()); assert W['run']() == {'not found': 1} and not W['posts']


def test_f1170_waiting_ebook_and_new_ebook(ebook):
    W = ebook; W['cov']['e'] = jpg(readerworks()); st = E._CVSTATE765; now = int(time.time()); st['e'] = {'t': 1, 'cv': [now - 86400, 2], 'cp': 1}
    assert E.again1030([(EB, W['it'])], st) == 1 and E.cover_due765(st['e'])
    W['found'] = [W['cov']['e'], jpg(art(1000, 1500))]                    # the same picture is no candidate
    assert E.cover_step742(EB, W['it'], False, {}) is True and W['cov']['e'] == W['found'][1] and 'cv' not in st['e']


def test_f1170_no_second_read_from_the_array(ebook):
    W = ebook; W['cov']['e'] = jpg(readerworks()); W['it']['media']['coverPath'] = '/data/ebooks/x/cover.jpg'; now = int(time.time()); st = {'e': {'t': 1, 'cv': [now - 86400, 2], 'cp': 1}}
    assert E.again1030([(EB, W['it'])], st) == 0 and st['e']['cp'] == E.CP3190 and st['e']['cv'][1] == 2
    st['e'].pop('cp'); assert E.again1030([(EB, W['it'])], st) == 1 and E.cover_due765(st['e'])      # never looked at: once


def test_f1171_small_cover_takes_the_ebooks(world, monkeypatch):
    W = world; W['add']('a', 'Stalingrad', jpg(art(245, 400))); good = twin(W)
    monkeypatch.setattr(A, 'DRY_RUN', True); assert W['run'](dry=True) == {'set': 1} and not W['posts']; monkeypatch.setattr(A, 'DRY_RUN', False)
    assert W['run']() == {'set': 1} and W['cov']['a'] == sq(good) and W['state']()['a']['n'] == 1
    assert W['run']() == {} and not W['posts'] and not W['asked']
    W['age']('a', 8); assert W['run']() == {'not found': 1} and W['asked'] and W['cov']['a'] == sq(good)
    W['age']('a', 31); q = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); W['run'](); assert W['cov']['a'] == q


def test_f1171_a_small_twin_cover_is_searched_once(world):
    W = world; W['add']('a', 'Stalingrad', jpg(art(245, 400))); good = twin(W, cover=jpg(art(460, 680))); assert W['run']() == {'set': 1} and W['cov']['a'] == sq(good)
    for _ in range(2): assert W['run']() == {} and not W['asked'] and W['state']()['a']['n'] == 1


@pytest.mark.parametrize('same', [True, False])
def test_f3020_the_ebook_comes_later(world, same):
    """The small cover was squared first; the e-book of the next day has the same design far larger: taken at the next search, once. Another design never."""
    W = world; own = jpg(art(245, 400)); W['add']('a', 'Stalingrad', own); assert W['run']() == {'set': 1} and W['cov']['a'] == sq(own) and W['state']()['a']['sw'] == [245, 400]
    good = twin(W, cover=jpg(art(1000, 1500, 0 if same else 7))); W['age']('a', 8); W['run'](); want = sq(good) if same else sq(own); assert W['cov']['a'] == want
    for _ in range(2): W['age']('a', 400); W['run'](); assert W['cov']['a'] == want and not W['posts']


def test_f1171_square_first_and_silence(world):
    W = world; W['add']('a', 'Stalingrad', jpg(art(462, 722))); twin(W); W['silent'].add('apple')
    own = W['cov']['a']; W['run'](); assert W['cov']['a'] == sq(own) and 'n' not in W['state']()['a']      # Apple did not answer: ours in a square meanwhile (F3050), nothing decided
    W['silent'].clear(); E._APPLE750['stopped'] = None; q = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); W['run'](); assert W['cov']['a'] == q


def test_f1171_old_state_is_due_once(world):
    W = world; c = jpg(art(462, 722)); W['add']('a', 'Stalingrad', c); W['add']('b', 'Berlin', jpg(art(462, 722, 2))); good = twin(W); W['add']('c', 'Kreta', jpg(art(462, 722, 3))); twin(W, 'f', 'Kreta', jpg(art(1000, 1500, 5)), '/data/ebooks/Antony Beevor/Kreta'); raw = dict(W['cov']); W['run'](); W['cov'].update(raw); W['posts'].clear()
    now = int(time.time()); st = W['state']()
    for i in 'abc': st[i] = {'h': E.md5_1032(W['cov'][i]), 'v': 'portrait', 'sig': 'x', 'w': 2, 'cp': 1, 't': now - 86400, 'n': 2, 'ts': now, 'lm': None, 'sr': E.SOURCES2276, 'sq': 1}  # sq: looked at for its shape already (F3020)
    json.dump(st, open(W['tmp'] / E.STATE853, 'w')); json.dump({}, open(W['tmp'] / 'changes.jsonl', 'w'))
    W['lm']['a'] = W['items'][0]['addedAt'] / 1000 + 60
    assert W['run']() == {'set': 1} and W['cov']['a'] == sq(good) and W['state']()['b']['n'] == W['state']()['c']['n'] == 2   # without an e-book, or with another design, the wait goes on and nobody is asked
    assert not [x for x in W['asked'] if 'Kreta' in str(x)]


@pytest.mark.parametrize('case', ['not larger', 'another design', 'large already', 'text', 'square', 'language', 'author', 'artwork', 'listed', 'faulty', 'lock'])
def test_f1171_not_taken(world, monkeypatch, case):
    W = world; monkeypatch.setattr(A, 'EBOOK_FAULTS_FILE', str(W['tmp'] / 'ebook_faults.json'))
    W['add']('a', 'Stalingrad', jpg(art(*((510, 680) if case == 'large already' else (400, 600)))), tags=['lock_cover'] if case == 'lock' else ())
    twin(W, cover=jpg({'not larger': art(480, 720), 'another design': art(2870, 4397, 7), 'text': page(1000, 1500), 'square': art(1000, 1000)}.get(case) or art(1000, 1500)),
         author='James Beevor' if case == 'author' else 'Antony Beevor', **({'language': 'German'} if case == 'language' else {}))
    if case == 'artwork': json.dump({'e': {'cv': [1, 1, 'artwork']}}, open(W['tmp'] / 'ebook_state.json', 'w'))
    if case == 'listed': json.dump({f'{EB}_e': {'code': 'WRONG', 'why': 'x'}}, open(W['tmp'] / E.COVER_CHECK763, 'w'))
    if case == 'faulty': json.dump({f'{EB}_e': {'title': 'x'}}, open(W['tmp'] / 'ebook_faults.json', 'w'))
    own = W['cov']['a']; W['run'](); assert W['cov']['a'] == (own if case == 'lock' else sq(own))      # never the e-book's


def test_f1171_ebook_in_another_folder(world, monkeypatch):
    W = world; hc = {f'{LIB}_a': {'id': 7}, f'{EB}_e': {'id': 7}}; monkeypatch.setattr(A, 'HC_CACHE', hc); W['add']('a', 'Stalingrad', jpg(art(400, 600)))
    good = twin(W, path='/data/ebooks/Beevor/Stalingrad'); st = {}
    twin(W, 'f', path='/data/ebooks/Beevor/Stalingrad 2'); hc[f'{EB}_f'] = {'id': 7}; own = W['cov']['a']; W['run'](); assert W['cov']['a'] == sq(own)        # two e-books: which one?
    hc.pop(f'{EB}_f'); W['age']('a', 8); W['run'](); assert W['cov']['a'] == sq(good)


def test_f1171_other_volume_by_hardcover(world, monkeypatch):
    W = world; monkeypatch.setattr(A, 'HC_CACHE', {f'{LIB}_a': {'id': 7}, f'{EB}_e': {'id': 7}}); W['add']('a', 'Stalingrad', jpg(art(400, 600)))
    twin(W, title='Stalingrad (Book 2)', path='/data/ebooks/Beevor/x'); own = W['cov']['a']; W['run'](); assert W['cov']['a'] == sq(own)


def test_f1171_never_back_to_the_ebook(ebook):
    W = ebook; W['add']('a', 'I, Claudius', jpg(art(1000, 1500)), author='Robert Graves', path='/data/audiobooks/Robert Graves/I, Claudius')
    E._AUDIO_BY750[('__folder__', E.folder_key739(W['it']['path']))] = (LIB, W['items'][0])
    assert E.cover_step742(EB, W['it'], False, {}) is False and not W['posts'] and E.portrait_from_square750(jpg(art(900, 900)))


def test_f1172_photo_of_a_book(ebook):
    assert E.photo1172(jpg(photo())) and E.photo1172(jpeg(photo(), 50)) and not E.cover_good765(jpg(photo()))
    frame = Image.new('RGB', (600, 900), (20, 40, 90)); frame.paste(art(560, 860), (20, 20))                                # a narrow frame
    for im in (photo(title=True), frame, art(600, 900), Image.new('RGB', (600, 900), 'white'), page(), photo().resize((500, 500))): assert not E.photo1172(jpg(im))
    assert not E.photo1172(b'<html>')
    W = ebook; W['cov']['e'] = jpg(photo()); st = E._CVSTATE765; now = int(time.time()); st['e'] = {'t': 1, 'cv': [now - 86400, 1], 'cp': 1}
    assert E.again1030([(EB, W['it'])], st) == 1 and E.cover_due765(st['e'])
    assert E.cover_step742(EB, W['it'], False, {}) is False and not W['posts'] and st['e']['cv'][1] == 1      # nothing found: it stays, asked again later
    st['e']['cv'] = [0, 1]; W['found'] = [jpg(art(400, 600))]; assert E.cover_step742(EB, W['it'], False, {}) is True   # also one that is hardly larger
