"""F896: portrait covers and book covers on white side bars get Apple's square cover of the same recording, else dark bars; second run quiet."""
import io, os, sys, json, tempfile, time, email.utils
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
PIL = pytest.importorskip('PIL')
from PIL import Image, ImageDraw
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())
import abs_ratings as A, ebook_meta as E

LIB, EB = 'AUD', 'EBK'


def jpg(im):
    o = io.BytesIO(); im.save(o, 'PNG'); return o.getvalue()


def art(w, h, seed=0):
    """A colourful 'real' cover."""
    im = Image.new('RGB', (w, h)); d = ImageDraw.Draw(im)
    for i in range(12):
        for j in range(12): d.rectangle([i * w // 12, j * h // 12, (i + 1) * w // 12, (j + 1) * h // 12], fill=((i * 37 + seed * 91) % 256, (j * 53 + i * 11) % 256, (i * j * 17 + seed * 40) % 256))
    return im


class R:
    def __init__(self, c=b'', code=200, h=None, j=None): self.content, self.status_code, self.headers, self._j = c, code, h or {}, j
    def json(self): return self._j


ENG = 'This is the story of the man who was in the city and that he had with him all of the things for the war, but not his own life.'


@pytest.fixture(autouse=True)
def own_shape(monkeypatch): monkeypatch.setattr(E, 'squared3020', lambda d: None)  # which picture is chosen is asked here, byte by byte; the square around it (F3020) in test_f3019_pair_titles_square_covers.py


@pytest.fixture
def world(monkeypatch, tmp_path):
    """One library in memory: ABS answers, Apple / Open Library answers, the state files in tmp_path."""
    W = {'items': [], 'ebooks': [], 'cov': {}, 'lm': {}, 'apple': {'audiobook': [], 'ebook': []}, 'ol': [], 'img': {}, 'asked': [], 'posts': [], 'silent': set()}
    now = time.time()
    def add(iid, title, cover, author='Antony Beevor', lib='items', path=None, tags=(), added=now - 600, **md):
        W[lib].append({'id': iid, 'path': path or f'/data/audiobooks/{author}/{title}', 'addedAt': added * 1000, 'updatedAt': 1,
                       'media': {'coverPath': f'/metadata/items/{iid}/cover.jpg' if cover else None, 'tags': list(tags), 'metadata': {'title': title, 'authorName': author, 'seriesName': '', 'language': 'English', **md}}})
        if cover: W['cov'][iid] = cover; W['lm'][iid] = added + 60
    W['add'] = add
    class S:
        def get(self, url, **k):
            iid = url.split('/items/')[1].split('/')[0]
            return R(W['cov'][iid], 200, {'Last-Modified': email.utils.formatdate(W['lm'][iid], usegmt=True)}, next((i for i in [*W['items'], *W.get('ebooks', ())] if i['id'] == iid), None)) if iid in W['cov'] else R(code=404)
        def post(self, url, files=None, **k):
            iid = url.split('/items/')[1].split('/')[0]; data = files['cover'][1]
            W['posts'].append(iid); W['cov'][iid] = data; W['lm'][iid] = time.time()
            for i in W['items']:
                if i['id'] == iid: i['media']['coverPath'] = f'/metadata/items/{iid}/cover.jpg'; i['updatedAt'] += 1
            return R(j={'success': True})
    import requests
    def get(url, params=None, **k):
        W['asked'].append(url)
        if 'itunes' in url:
            if 'apple' in W['silent']: raise requests.ConnectionError('down')
            return R(j={'results': W['apple'][params['entity']]})
        if 'api.audible' in url: return R(j={'products': W['audible'].get(url.split('/')[2], [])}, code=503 if 'audible' in W['silent'] else 200)
        if 'search.json' in url: return R(j={'docs': W['ol']}, code=503 if 'ol' in W['silent'] else 200)
        return R(W['img'][url]) if url in W['img'] else R(code=404)
    monkeypatch.setattr(requests, 'get', get)
    E.A = A
    for n, v in (('abs_session', S()), ('SCRIPT_DIR', str(tmp_path)), ('CHANGES_FILE', str(tmp_path / 'changes.jsonl')), ('DRY_RUN', False), ('COVER_STATE', {}), ('COVER_STATE_FILE', str(tmp_path / 'cover_state.json')),
                 ('COVER_RETRY', {}), ('COVERS_SET', set()), ('LIB_SERIES_NAMES', {LIB: set(), EB: set()}), ('_UNDONE_VAL', {}), ('RUN_ID', 'r1')): monkeypatch.setattr(A, n, v)
    W['audible'] = {}; monkeypatch.setattr(A, 'throttle', lambda *a: None); monkeypatch.setattr(E, '_HEARD1070', {})
    monkeypatch.setattr(A, '_undone_ids', lambda: W.get('undone', set()))
    monkeypatch.setattr(E, 'items', lambda l: W['items'] if l == LIB else W['ebooks'])
    monkeypatch.setattr(E, '_IMG853', {'live': 0, 'last': 0.0, 'stopped': None}); monkeypatch.setattr(E, 'APPLE_GAP', 0); monkeypatch.setattr(E, 'OL_GAP', 0); monkeypatch.setattr(E, '_APPLE853', {})
    monkeypatch.setattr(E, '_APPLE750', {'live': 0, 'last': 0.0, 'stopped': None}); monkeypatch.setattr(E, '_OL734', {'live': 0, 'last': 0.0, 'stopped': None, 'cache': None})
    def shop(kind, title, im, author='Antony Beevor', desc=ENG):
        n = len(W['img']); u = f'https://is1.mzstatic.com/{n}/'
        W['img'][u + '2400x2400bb.jpg'] = jpg(im)
        W['apple'][kind].append({'collectionName' if kind == 'audiobook' else 'trackName': title, 'artistName': author, 'description': desc, 'artworkUrl100': u + '100x100bb.jpg'})
        return W['img'][u + '2400x2400bb.jpg']
    W['shop'] = shop
    def run(again=False, dry=False, only=()):
        W['asked'].clear(); W['posts'].clear(); E._APPLE853.clear(); A._UNDONE_VAL.clear()
        return E.audio_covers853(A, [LIB], [EB], dry, only)
    W['run'] = run
    W['state'] = lambda: json.load(open(tmp_path / E.STATE853))
    W['age'] = lambda iid, days: (lambda s: (s[iid].update(t=s[iid]['t'] - days * 86400), json.dump(s, open(tmp_path / E.STATE853, 'w'))))(W['state']())
    W['tmp'] = tmp_path
    return W



def bars(w=700, h=1060, seed=1, bg='white'):
    im = Image.new('RGB', (h, h), bg); im.paste(art(w, h, seed), ((h - w) // 2, 0)); return im


def light(d):
    im = Image.open(io.BytesIO(d)).convert('L'); w, h = im.size; return max(im.getpixel((x, y)) for x in (3, w - 4) for y in range(0, h, 20))


def aud(W, iid, asin='B1'):
    A.COVER_STATE[iid] = asin; W['items'][-1]['media']['metadata']['asin'] = asin


def test_box():
    b = E.side_bars896(bars()); assert b and abs(b[0] - 180) < 8 and abs(b[2] - 880) < 8 and b[1] == 0 and b[3] == 1060
    assert not E.side_bars896(art(800, 800)) and not E.side_bars896(art(600, 900)) and not E.side_bars896(bars(bg='black'))
    im = bars(); ImageDraw.Draw(im).rectangle([180, 900, 880, 1060], fill='white'); assert not E.side_bars896(im)      # 'Weathering With You': white is part of the design
    im = bars(); ImageDraw.Draw(im).rectangle([40, 500, 90, 540], fill='black'); assert not E.side_bars896(im)         # something printed in the bar
    assert not E.side_bars896(bars(w=960))                                                                             # 'Lonesome Dove': not the shape of a book


def test_white_bars_of_audible_get_dark(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a')
    assert W['run']()['set'] == 1 and light(W['cov']['a']) < 200 and A.COVER_STATE['a'] == 'B1@orig'   # the old token let Audible's white picture come back
    d = W['cov']['a']; assert E.cover_verdict896(d) in ('', 'side bars')  # F913: dark bars are fine, a real square cover is still looked for
    for _ in range(2): assert W['run']() == {} and not W['posts'] and not W['asked'] and W['cov']['a'] == d


def test_square_cover_wins(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); W['add']('p', 'Berlin', jpg(art(600, 900, 4)))
    a = W['shop']('audiobook', 'Stalingrad (Unabridged)', art(1000, 1000, 2)); b = W['shop']('audiobook', 'Berlin', art(1000, 1000, 3))
    assert W['run']()['set'] == 2 and W['cov']['a'] == a and W['cov']['p'] == b
    assert W['run']() == {} and not W['posts']


def test_shop_with_the_same_white_bars(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); W['shop']('audiobook', 'Stalingrad', bars(seed=1)); W['shop']('audiobook', 'Stalingrad', bars(seed=6))
    assert W['run']()['set'] == 1 and light(W['cov']['a']) < 200


@pytest.mark.parametrize('title,desc', [('Stalingrad', 'A BBC Radio full-cast dramatisation. ' + 'X'), ('Stalingrad (Abridged)', ''), ('Stalingrad', 'Read by Someone Else. ')])
def test_another_recording_is_not_taken(world, title, desc):
    W = world; d = jpg(art(600, 900, 4)); W['add']('p', 'Stalingrad', d, narratorName='George Guidall'); W['shop']('audiobook', title, art(1000, 1000, 3), desc=desc + ENG)
    assert W['run']() == {'not found': 1} and W['cov']['p'] == d
    assert W['run']() == {} and not W['asked']


def test_same_narrator(world):
    W = world; W['add']('p', 'Stalingrad', jpg(art(600, 900, 4)), narratorName='George Guidall'); d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 3), desc='Read by George Guidall. ' + ENG)
    assert W['run']()['set'] == 1 and W['cov']['p'] == d


def test_silent_shop_lock_undo_dry(world, monkeypatch):
    W = world; w = jpg(bars()); W['add']('a', 'Stalingrad', w); aud(W, 'a'); W['silent'].add('apple')
    assert W['run']() == {'no answer': 1} and W['cov']['a'] == w
    W['silent'].clear(); monkeypatch.setattr(A, 'DRY_RUN', True); W['run'](dry=True); assert W['cov']['a'] == w and not W['posts']; monkeypatch.setattr(A, 'DRY_RUN', False); os.path.exists(A.CHANGES_FILE) and os.remove(A.CHANGES_FILE)
    W['items'][0]['media']['tags'] = ['lock_cover']; assert W['run']() == {} and W['cov']['a'] == w
    W['items'][0]['media']['tags'] = []; assert W['run']()['set'] == 1
    e = [json.loads(l) for l in open(A.CHANGES_FILE)][-1]; W['undone'] = {f"{e['run']}|{e['item']}|cover|{e['ts']}"}; W['cov']['a'] = w
    assert not W['run']().get('set') and W['cov']['a'] == w


def test_old_state_is_looked_at_again(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); json.dump({'a': {'a': 'B1', 'ts': 1}}, open(W['tmp'] / E.STATE853, 'w'))
    assert W['run']()['set'] == 1


def quiet(W, n=3):
    """n more runs: nothing uploaded, nothing asked."""
    for _ in range(n):
        r = W['run'](); assert not W['posts'] and not W['asked'] and not r.get('set') and not r.get('by hand') and not r.get('not found'), r


def journal(W, iid, source='audible_cover_verified', ts=None):
    from datetime import datetime, timezone
    with open(A.CHANGES_FILE, 'a') as f: f.write(json.dumps({'run': 'r0', 'item': iid, 'key': f'{LIB}_{iid}', 'field': 'cover', 'source': source, 'ts': datetime.fromtimestamp(ts or W['lm'][iid], timezone.utc).isoformat()}) + '\n')


def count_covers(W, monkeypatch):
    got = []; old = A.abs_session.get
    monkeypatch.setattr(A.abs_session, 'get', lambda url, **k: got.append(url) or old(url, **k), raising=False); return got


def test_three_runs_mixed_world(world):
    W = world
    W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); W['add']('s', 'Kursk', jpg(art(800, 800, 7))); aud(W, 's', 'B2')
    W['add']('p', 'Berlin', jpg(art(600, 900, 4))); W['add']('n', 'Crete', None); W['shop']('ebook', 'Crete', art(700, 1050, 5))
    assert W['run']() == {'set': 2, 'not found': 1}; quiet(W)
    st = W['state'](); assert st['n']['v'] == 'portrait' and st['n']['n'] == 1 and st['p']['v'] == 'portrait' and st['a'].get('v', '') in ('', 'side bars') and st['s'] == {'a': 'B2', 'w': 2, 'tb': E.TB2270, 'ts': st['s']['ts']}


def test_portrait_searched_again_after_7_30_90_days(world):
    W = world; W['add']('p', 'Berlin', jpg(art(600, 900, 4)))
    assert W['run']() == {'not found': 1}
    for days in (7, 30, 90, 90):
        quiet(W, 1); W['age']('p', days - 1); quiet(W, 1); W['age']('p', 1); assert W['run']() == {'not found': 1} and W['asked']
    d = W['shop']('audiobook', 'Berlin', art(1000, 1000, 3)); W['age']('p', 91); assert W['run']() == {'set': 1} and W['cov']['p'] == d; quiet(W)


def test_our_own_portrait_becomes_square_later(world):
    W = world; W['add']('n', 'Crete', None); W['shop']('ebook', 'Crete', art(700, 1050, 5)); assert W['run']() == {'set': 1}; quiet(W, 2)
    d = W['shop']('audiobook', 'Crete', art(1000, 1000, 3)); quiet(W, 1); W['age']('n', 8); assert W['run']() == {'set': 1} and W['cov']['n'] == d; quiet(W)


def test_white_bars_set_by_hand_rest(world, monkeypatch):
    W = world; w = jpg(bars()); W['add']('a', 'Stalingrad', w, added=time.time() - 9 * 86400); aud(W, 'a'); W['lm']['a'] = time.time() - 86400
    assert W['run']() == {'by hand': 1}; got = count_covers(W, monkeypatch); quiet(W); assert W['cov']['a'] == w and not got


def test_undone_bars_are_not_opened_in_every_run(world, monkeypatch):
    W = world; w = jpg(bars()); W['add']('a', 'Stalingrad', w); aud(W, 'a'); assert W['run']() == {'set': 1}
    e = [json.loads(l) for l in open(A.CHANGES_FILE)][-1]; W['undone'] = {f"{e['run']}|{e['item']}|cover|{e['ts']}"}; W['cov']['a'] = w; json.dump({}, open(W['tmp'] / E.STATE853, 'w'))
    W['run'](); got = count_covers(W, monkeypatch); quiet(W); assert W['cov']['a'] == w and not got


def test_audible_white_picture_does_not_come_back(world, monkeypatch):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); A.COVER_STATE['a'] = 'B1@small:2026-10-01'; assert A.cover_due('a', 'B1')
    assert W['run']() == {'set': 1} and A.COVER_STATE['a'] == 'B1@orig' and not A.cover_due('a', 'B1') and json.load(open(A.COVER_STATE_FILE)) == {'a': 'B1@orig'}; quiet(W)


def test_new_audible_cover_is_looked_at_again(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); assert W['run']() == {'set': 1}
    aud(W, 'a', 'B9'); W['cov']['a'] = jpg(bars(seed=8)); W['lm']['a'] = time.time() + 200; journal(W, 'a'); W['items'][0]['updatedAt'] += 1
    assert W['run']() == {'set': 1} and light(W['cov']['a']) < 200; quiet(W)


def test_cover_retry_waits_one_day(world, monkeypatch):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); A.COVER_RETRY[f'{LIB}_a'] = {'n': 1, 'replace': True}
    quiet(W, 2); s = W['state'](); s['a']['cr'] -= 86401; json.dump(s, open(W['tmp'] / E.STATE853, 'w')); assert W['run']() == {'set': 1}


def test_own_write_is_no_manual_update(world, monkeypatch):
    W = world; monkeypatch.setattr(A, 'OUR_WRITTEN', set()); W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); monkeypatch.setattr(A, 'DRY_RUN', True); W['run'](dry=True); assert not A.OUR_WRITTEN and not W['posts']; monkeypatch.setattr(A, 'DRY_RUN', False)
    W['run'](); assert A.OUR_WRITTEN == {f'{LIB}_a'}


def test_several_recordings_and_nobody_named(world):
    W = world; d = jpg(art(600, 900, 4)); W['add']('p', 'Stalingrad', d)
    W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2)); W['shop']('audiobook', 'Stalingrad (Unabridged)', art(1000, 1000, 3)); assert W['run']() == {'not found': 1} and W['cov']['p'] == d


def test_same_product_twice(world):
    W = world; W['add']('p', 'Stalingrad', jpg(art(600, 900, 4))); d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2)); W['shop']('audiobook', 'Stalingrad (Unabridged)', art(1000, 1000, 2))
    assert W['run']() == {'set': 1} and W['cov']['p'] == d


def test_our_picture_in_the_shop_names_the_others(world):
    W = world; W['add']('a', 'Stalingrad', jpg(bars())); aud(W, 'a'); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2)); W['shop']('audiobook', 'Stalingrad', bars())
    assert W['run']() == {'set': 1} and light(W['cov']['a']) < 200 and Image.open(io.BytesIO(W['cov']['a'])).size == (1060, 1060)


def test_known_narrator_without_audible_needs_the_name(world):
    W = world; d = jpg(art(600, 900, 4)); W['add']('p', 'Stalingrad', d, narratorName='Geoffrey Howard'); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2))
    assert W['run']() == {'not found': 1} and W['cov']['p'] == d; quiet(W)
    s = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 6), desc='Narrator: Geoffrey Howard. ' + ENG); W['age']('p', 8); assert W['run']() == {'set': 1} and W['cov']['p'] == s


@pytest.mark.parametrize('narr,text,want', [
    (['R. C. Bray'], 'Read by R.C. Bray. A story', True), (['R.C. Bray'], 'narrated by RC Bray', True), (['George Guidall'], 'Performed by George R. Guidall, this is', True),
    (['Kate Reading', 'Michael Kramer'], 'Read by Michael Kramer and Kate Reading', True), (['Simon Vance'], 'Read by Jim Dale. Simon says', False), (['Simon Vance'], 'Read by millions around the World', None),
    (['Simon Vance'], 'Read by Grammy Award winner Jane Doe', None), (['Simon Vance'], 'Read by award-winning narrator Simon Vance', True), (['Christoph Maria Herbst'], 'Gelesen von Christoph Maria Herbst.', True),
    (['Hans Korte'], 'Ungekürzte Lesung mit Gert Westphal', False), (['Hans Korte'], 'Gekürzte Lesung mit Hans Korte', False), (['Antony Beevor'], 'Read by the author.', True), (['Simon Vance'], 'Antony Beevor tells', None),
    (['Antony Beevor'], 'By Antony Beevor, a story', None), (['Ann Lee'], 'Read by Joann Leeson', False), ([], 'Read by Jim Dale', None), (['Simon Vance'], 'A full-cast dramatization with Simon Vance', False),
    (['Simon Vance', 'Full Cast'], 'The story', False), (['Jürgen von der Lippe'], 'Es liest Jürgen von der Lippe', True), (['Simon Vance'], 'READ BY JIM DALE', False), (['Simon Vance'], 'An un-abridged reading by Simon Vance', True)])
def test_recording(narr, text, want):
    E.A = A; assert E.recording896({'title': 'Stalingrad', 'sub': None, 'authors': ['Antony Beevor'], 'narr': narr}, {'collectionName': 'Stalingrad', 'description': text}) is want


def test_kinds_of_pictures(monkeypatch):
    b = bars()
    for m in ('RGBA', 'P', 'L'):
        d = jpg(b.convert(m)); assert E.cover_verdict896(d) == 'white bars'; o = E.dark_bars896(d); assert light(o) < 200 and E.cover_verdict896(o) in ('', 'side bars') and E.dark_bars896(o) is None
    assert E.dark_bars896(b'x') is None and E.cover_verdict896(b'x') == 'broken'
    monkeypatch.setattr(E, 'image_size742', lambda d: (9000, 9000)); monkeypatch.setattr(E, '_img750', lambda d: pytest.fail('a huge picture was unpacked')); assert E.cover_verdict896(b'x') == ''


def test_tiny_with_white_bars(world):
    W = world; W['add']('t', 'Stalingrad', jpg(bars(184, 280))); assert W['run']() == {'set': 1} and light(W['cov']['t']) < 200 and W['state']()['t']['v'] == 'tiny'; quiet(W)
    W['age']('t', 8); assert W['run']() == {'not found': 1}


def test_stock_in_portions_new_books_first(world, monkeypatch):
    W = world; monkeypatch.setattr(E, 'BROKEN853', 2); now = time.time()
    for i in range(5): W['add'](f'o{i}', f'Old {i}', jpg(art(800, 800, i)), added=now - 9 * 86400); aud(W, f'o{i}', f'B{i}')
    json.dump({f'o{i}': {'a': f'B{i}', 'ts': 100 + i} for i in range(5)}, open(W['tmp'] / E.STATE853, 'w'))
    W['add']('new', 'Stalingrad', jpg(bars())); aud(W, 'new', 'B77')
    done = lambda: {k for k, v in W['state']().items() if v.get('w') == 2}
    assert W['run']() == {'set': 1} and done() == {'new', 'o0'}; W['run'](); assert done() == {'new', 'o0', 'o1', 'o2'}; W['run'](); assert len(done()) == 6; quiet(W)


def test_single_book_run(world):
    W = world
    for i in 'ab': W['add'](i, 'Stalingrad', jpg(bars())); aud(W, i)
    old = E.full; E.full = lambda iid: next(i for i in W['items'] if i['id'] == iid)
    try: assert W['run'](only=[f'{LIB}_a']) == {'set': 1} and W['posts'] == ['a'] and set(W['state']()) == {'a'}; assert W['run'](only=[f'{LIB}_a']) == {} and not W['posts']
    finally: E.full = old


# F913: a cover on dark, coloured or blurred bars ('side bars')
def dark(seed=1, bg=(20, 20, 30)): return jpg(bars(seed=seed, bg=bg))


def test_f913_square_cover_replaces_dark_bars_once(world):
    W = world; W['add']('a', 'Stalingrad', dark()); aud(W, 'a'); A.COVER_STATE['a'] = 'B1@small:2026-10-01'; d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2))
    assert E.cover_verdict896(dark()) == 'side bars' and W['run']() == {'set': 1} and W['cov']['a'] == d
    assert A.COVER_STATE['a'] == 'B1@orig' and not A.cover_due('a', 'B1'); quiet(W); assert W['cov']['a'] == d  # Audible's own picture does not come back


@pytest.mark.parametrize('audible', [True, False])
def test_f913_without_a_square_cover_the_bars_stay(world, audible):
    W = world; w = dark(); W['add']('a', 'Stalingrad', w)
    if audible: aud(W, 'a')
    W['shop']('audiobook', 'Stalingrad', bars(seed=6, bg=(60, 20, 20))); W['shop']('ebook', 'Stalingrad', art(700, 1050, 5))  # bars again, a portrait
    assert W['run']() == {'not found': 1} and W['cov']['a'] == w and not any('openlibrary' in u for u in W['asked']); quiet(W)
    W['age']('a', 8); assert W['run']() == {'not found': 1}; quiet(W, 1); assert W['cov']['a'] == w


def test_f913_by_hand_and_undone_stay(world):
    W = world; w = dark(); W['add']('h', 'Stalingrad', w, added=time.time() - 9 * 86400); aud(W, 'h'); W['lm']['h'] = time.time() - 86400
    W['add']('u', 'Berlin', w); aud(W, 'u', 'B2'); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2)); W['shop']('audiobook', 'Berlin', art(1000, 1000, 3))
    assert W['run']() == {'by hand': 1, 'set': 1} and W['cov']['h'] == w
    e = [json.loads(l) for l in open(A.CHANGES_FILE)][-1]; W['undone'] = {f"{e['run']}|{e['item']}|cover|{e['ts']}"}; W['cov']['u'] = w; json.dump({}, open(W['tmp'] / E.STATE853, 'w')); W['run'](); quiet(W); assert W['cov']['u'] == w == W['cov']['h']


def test_f913_new_version_keeps_the_search_counters(world):
    W = world; W['add']('p', 'Berlin', jpg(art(600, 900, 4))); W['add']('w', 'Kursk', jpg(bars(w=880))); W['add']('a', 'Stalingrad', dark()); aud(W, 'a'); W['run']()
    s = W['state'](); assert s['p']['n'] == 1 and s['a']['n'] == 1
    for v in s.values(): v['w'] = 1
    json.dump(s, open(W['tmp'] / E.STATE853, 'w')); quiet(W); t = W['state'](); assert all(t[i].get('n') == s[i].get('n') and t[i].get('t') == s[i].get('t') and t[i]['w'] == 2 for i in 'pwa')


def test_f913_missing_cover_takes_bars_for_now(world):
    W = world; W['add']('n', 'Crete', None); d = W['shop']('audiobook', 'Crete', art(1000, 1000, 3)); u = next(iter(W['img'])); g = art(1000, 1500, 7).crop((0, 250, 1000, 1250)).point(lambda v: v // 4)
    from PIL import ImageFilter
    g = g.filter(ImageFilter.GaussianBlur(40)); g.paste(art(660, 1000, 7).point(lambda v: v // 2 + 120), (170, 0)); W['img'][u] = jpg(g); assert E.cover_verdict896(jpg(g)) == 'side bars'
    assert W['run']() == {'set': 1} and W['state']()['n']['v'] == 'side bars'; quiet(W)
    W['img'][u] = d; W['age']('n', 8); assert W['run']() == {'set': 1} and W['cov']['n'] == d; quiet(W)


def test_f913_kinds_of_pictures():
    for m in ('P', 'RGBA', 'L', 'CMYK'):
        o = io.BytesIO(); bars(bg=(20, 20, 30)).convert(m).save(o, 'JPEG' if m == 'CMYK' else 'PNG'); assert E.cover_verdict896(o.getvalue()) == 'side bars', m


def test_f1070_square_cover_of_another_reader(world):
    """Our edition is on Audible, Apple's one entry names nobody ('Red Rabbit': the picture says Dennis Boutsikaris): the dates tell."""
    W = world; W['add']('a', 'Stalingrad', jpg(bars()), narratorName='Scott Brick'); aud(W, 'a'); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 2)); old = W['cov']['a']
    p = {'title': 'Stalingrad', 'authors': [{'name': 'Antony Beevor'}], 'narrators': [{'name': 'Scott Brick'}], 'publisher_name': 'Random House Audio', 'release_date': '2003-09-25', 'runtime_length_min': 1580, 'language': 'english'}
    W['apple']['audiobook'][0].update(releaseDate='2003-07-21T07:00:00Z'); W['audible'] = {'api.audible.com': [p]}; b = dict(title='Stalingrad', sub=None, authors=['Antony Beevor'], series=[], lang='english', narr=['Scott Brick'], pub='Random House Audio', aud=True)
    assert E.square_cover896(b, old) == (None, True)
    W['apple']['audiobook'][0].update(releaseDate='2003-09-22T07:00:00Z'); E._APPLE853.clear(); d, ok = E.square_cover896(b, old); assert ok and d
    W['silent'].add('audible'); E._HEARD1070.clear(); assert E.square_cover896(b, old) == (None, False)
