"""F853: audiobooks without an Audible edition get a real cover of the work - missing / wrong pictures replaced, poor ones only by better ones;
locks, undone and hand-set covers stay; a second run changes nothing; a silent source is no 'nothing found'."""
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


def page(w=600, h=850):
    im = Image.new('RGB', (w, h), 'white'); d = ImageDraw.Draw(im)
    for y in range(100, 400, 40): d.rectangle([w // 4, y, 3 * w // 4, y + 8], fill='black')
    return im


def calibre():
    im = Image.new('RGB', (590, 750), 'white'); d = ImageDraw.Draw(im)
    for x, c in ((80, (0, 110, 220)), (200, (240, 160, 0)), (320, (30, 200, 20)), (430, (200, 0, 200))): d.rectangle([x, 210, x + 90, 540], fill=c)
    return im


def framed():
    im = Image.new('RGB', (500, 500), 'white'); im.paste(art(300, 480), (100, 10)); return im


def test_verdicts():
    v = lambda im: E.cover_verdict853(jpg(im))
    assert v(art(400, 278)) == 'landscape' and v(page()) == 'page of text' and v(calibre()) == 'calibre placeholder'
    assert v(framed()) == 'white borders' and v(art(245, 400)) == '' and v(art(185, 273)) == 'tiny' and v(art(200, 200)) == 'tiny' and E.cover_verdict853(b'<html>') == 'broken'
    # real covers: square from 300 px, portrait from 400 px high, a white one with a spot of colour, a plain square one
    assert not v(art(300, 300)) and not v(art(333, 500)) and not v(art(589, 640))
    im = page(); ImageDraw.Draw(im).rectangle([200, 500, 400, 700], fill=(200, 30, 30)); assert not v(im)
    assert not v(page(600, 600))


B = lambda t, au='Antony Beevor', sub=None, ser=(), lang='english': {'title': t, 'sub': sub, 'authors': [au], 'series': list(ser), 'lang': lang}


def test_same_work():
    ok = E.same_work853
    assert ok(B('Stalingrad'), 'Stalingrad (Unabridged)', 'Antony Beevor') and ok(B('Stalingrad'), 'Stalingrad: A Novel', 'Antony Beevor & Someone Else')
    assert ok(B('The Demon Spirit', 'R.A. Salvatore', ser=[('DemonWars', '2')]), 'The Demon Spirit: DemonWars, Book 2 (Unabridged)', 'R. A. Salvatore')
    assert ok(B('White Gold Wielder', 'Stephen R. Donaldson'), 'White Gold Wielder', 'Stephen Donaldson')
    assert ok(B('The Bacta War', 'Michael A. Stackpole', ser=[('X-Wing', '4')]), 'The Bacta War: Star Wars Legends (X-Wing)', 'Michael A. Stackpole')
    assert ok(B('Orphans of the Sky', 'Robert A. Heinlein'), 'Orphans of the Sky (The Future History Series)', 'Robert A. Heinlein')
    assert not ok(B('Stalingrad'), 'Stalingrad', 'Vasily Grossman')                                     # another author
    assert not ok(B('Stalingrad'), 'Stalingrad', 'James Beevor')                                        # only the surname
    assert not ok(B('Genghis', 'Conn Iggulden'), 'Genghis: Lords of the Bow', 'Conn Iggulden')          # another volume
    assert not ok(B('Dual Class', ser=[('Dual Class', '1')]), 'Dual Class: Book Two', 'Antony Beevor')
    assert not ok(B('Mortalis'), 'Mortalis (Dramatized Adaptation)', 'Antony Beevor') and not ok(B('Carrie'), 'Carries', 'Antony Beevor')
    assert not ok(B('The Book of Lost Tales, Part I'), 'The Book of Lost Tales, Part II', 'Antony Beevor')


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


def test_missing_and_wrong_replaced_once(world):
    W = world
    W['add']('m', 'Stalingrad', None); W['add']('w', 'Berlin', jpg(art(320, 240)), added=time.time() - 900); W['add']('ok', 'Crete', jpg(art(400, 600, 5)))
    a = W['shop']('audiobook', 'Stalingrad (Unabridged)', art(1000, 1000, 1)); b = W['shop']('audiobook', 'Berlin', art(1000, 1000, 2))
    assert W['run']()['set'] == 2 and W['cov']['m'] == a and W['cov']['w'] == b
    assert [f for f in os.listdir(W['tmp'] / 'cover_backup')] == ['w_r1.jpg'] or os.listdir(W['tmp'] / 'cover_backup')[0].startswith('w_r1')   # the old one is kept for undo
    ch = [json.loads(l) for l in open(A.CHANGES_FILE)]; assert {(c['item'], c['source'], bool(c['old'])) for c in ch} == {('m', 'audio_cover853', False), ('w', 'audio_cover853', True)}
    assert W['run']() == {} and not W['posts'] and not W['asked']       # the second run changes and asks nothing
    assert W['run']() == {} and not W['posts'] and not W['asked']


def test_portrait_when_no_audiobook(world):
    W = world; W['add']('m', 'Stalingrad', None)
    W['shop']('audiobook', 'Stalingrad', art(900, 900), author='Vasily Grossman'); d = W['shop']('ebook', 'Stalingrad', art(1000, 1500, 3))
    assert W['run']()['set'] == 1 and W['cov']['m'] == d


def test_other_language_or_unknown_is_no_match(world):
    W = world; W['add']('m', 'Stalingrad', None)
    W['shop']('audiobook', 'Stalingrad', art(900, 900), desc='Das ist die Geschichte von dem Mann, der in der Stadt war und nicht mit den anderen ging.'); W['shop']('ebook', 'Stalingrad', art(1000, 1500), desc='')
    assert W['run']() == {'not found': 1} and 'm' not in W['cov']


def test_twin_only_when_good(world):
    W = world; p = '/data/{}/Antony Beevor/01 - Stalingrad'
    W['add']('m', 'Stalingrad', None, path=p.format('audiobooks')); W['add']('e', 'Stalingrad', jpg(page()), lib='ebooks', path=p.format('ebooks'))
    assert W['run']() == {'not found': 1}
    W['cov']['e'] = jpg(art(600, 900, 4)); W['age']('m', 8)
    assert W['run']()['set'] == 1 and W['cov']['m'] == W['cov']['e']


def test_open_library(world):
    W = world; W['add']('m', 'Stalingrad', None); im = jpg(art(333, 500, 6)); W['img']['https://covers.openlibrary.org/b/id/7-L.jpg'] = im
    W['ol'] = [{'author_name': ['Antony Beevor'], 'editions': {'docs': [{'title': 'Stalingrado', 'language': ['eng'], 'cover_i': 6}]}}, {'author_name': ['Antony Beevor'], 'editions': {'docs': [{'title': 'Stalingrad', 'language': ['eng'], 'cover_i': 7}]}}]
    assert W['run']()['set'] == 1 and W['cov']['m'] == im


def test_poor_cover_needs_a_better_one(world):
    W = world; W['add']('t', 'Stalingrad', jpg(art(245, 395))); W['shop']('ebook', 'Stalingrad', art(330, 510, 2))
    assert W['run']() == {'not found': 1}                                  # 510 px is no gain over 395
    W['shop']('ebook', 'Stalingrad', art(1000, 1500, 2)); W['age']('t', 8)
    assert W['run']()['set'] == 1


def test_bars_only_as_the_last_resort(world):
    W = world; b = Image.new('RGB', (1000, 1000), 'black'); b.paste(art(560, 1000, 3), (220, 0))
    W['add']('t', 'Stalingrad', jpg(art(245, 395))); W['add']('m', 'Stalingrad', None); d = W['shop']('audiobook', 'Stalingrad', b)
    assert W['run']() == {'set': 1, 'not found': 1} and W['cov']['m'] == d      # better than nothing, no better than a small real one


def test_searched_again_later_and_silence_does_not_count(world):
    W = world; W['add']('m', 'Stalingrad', None); W['silent'].add('apple')
    assert W['run']() == {'no answer': 1} and not W['state']()['m'].get('n')
    W['silent'].clear(); W['silent'].add('ol')
    assert W['run']() == {'no answer': 1}                                  # asked again at once
    W['silent'].clear(); assert W['run']() == {'not found': 1}
    assert W['run']() == {} and not W['asked']                             # 7 days pause
    W['age']('m', 8); assert W['run']() == {'not found': 1} and W['asked']
    W['age']('m', 8); W['run'](); assert not W['asked']                    # then 30 days


def test_locks_undone_and_hand_set_stay(world):
    W = world; bad = jpg(art(320, 240)); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); now = time.time()
    W['add']('l1', 'Stalingrad', bad, tags=['lock_cover']); W['add']('l2', 'Stalingrad', None, tags=['lock_all']); W['add']('u', 'Stalingrad', bad); W['add']('h', 'Stalingrad', bad, added=now - 9 * 86400)
    W['lm']['h'] = now - 86400                                             # a file eight days younger than the import, no write of ours
    e = {'run': 'r0', 'ts': '2026-12-01T10:00:00+00:00', 'item': 'u', 'key': f'{LIB}_u', 'title': 'x', 'field': 'cover', 'old': None, 'new': 'y', 'source': 'audio_cover853', 'dry_run': False}
    open(A.CHANGES_FILE, 'w').write(json.dumps(e) + '\n'); W['undone'] = {'r0|u|cover|2026-12-01T10:00:00+00:00'}
    assert W['run']() == {'by hand': 1} and not W['posts'] and not W['asked']
    assert W['run']() == {} and not W['posts']
    # the same late file written by us (copied out of the book folder) is no hand-set one
    W['add']('c', 'Stalingrad', bad, added=now - 9 * 86400); W['lm']['c'] = now - 86400
    open(A.CHANGES_FILE, 'a').write(json.dumps({**e, 'item': 'c', 'key': f'{LIB}_c', 'source': 'cover_to_metadata', 'ts': time.strftime('%Y-%m-%dT%H:%M:%S+00:00', time.gmtime(now - 86390))}) + '\n')
    assert W['run']()['set'] == 1 and W['posts'] == ['c']


def test_changed_after_our_look_is_yours(world):
    W = world; W['add']('x', 'Stalingrad', jpg(art(400, 600))); W['run'](); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    W['cov']['x'] = jpg(art(320, 240)); W['items'][0]['updatedAt'] = 2
    assert W['run']() == {'by hand': 1} and not W['posts']


def test_audible_cover_stays_unless_broken(world):
    W = world; W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    W['add']('a', 'Stalingrad', jpg(art(320, 240)), asin='B0A'); W['add']('b', 'Stalingrad', b'no picture', asin='B0B'); A.COVER_STATE.update(a='B0A@orig', b='B0B@orig')
    assert W['run']()['set'] == 1 and W['posts'] == ['b'] and A.COVER_STATE == {'a': 'B0A@orig'}
    assert W['run']() == {} and not W['posts']


def test_visual_check_list(world):
    W = world; W['add']('k', 'Stalingrad', jpg(art(510, 765, 9))); d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    json.dump({f'{LIB}_k': {'code': 'WRONG', 'why': 'a magazine page'}, f'{EB}_z': {'code': 'WRONG', 'why': 'e-book'}}, open(W['tmp'] / E.COVER_CHECK763, 'w'))
    assert W['run']()['set'] == 1 and W['cov']['k'] == d
    assert list(json.load(open(W['tmp'] / E.COVER_CHECK763))) == [f'{EB}_z']   # the handled entry goes, the e-book's stays
    assert W['run']() == {}


def test_dry_run_writes_nothing(world, monkeypatch):
    W = world; W['add']('m', 'Stalingrad', None); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); monkeypatch.setattr(A, 'DRY_RUN', True)
    assert W['run'](dry=True)['set'] == 1 and not W['posts'] and not os.path.exists(W['tmp'] / E.STATE853)


def test_portions_new_books_first(world, monkeypatch):
    W = world; monkeypatch.setattr(E, 'LOOK853', 2); monkeypatch.setattr(E, 'SEARCH853', 1); now = time.time()
    for i in range(4): W['add'](f'i{i}', 'Stalingrad', jpg(art(600, 600, i)), added=now - 9 * 86400 + i)
    W['run'](); assert set(W['state']()) == {'i2', 'i3'}
    W['run'](); assert len(W['state']()) == 4
    W['add']('n1', 'Stalingrad', None); W['add']('n2', 'Stalingrad', None); assert W['run']() == {'later': 1, 'not found': 1}


# ---- review of package 22

def test_another_book_behind_the_series_name():
    ok = E.same_work853
    assert not ok(B('Dune', 'Frank Herbert', ser=[('Dune', '1')]), 'Dune: Dune Messiah', 'Frank Herbert')
    assert not ok(B('Foundation', 'Isaac Asimov', ser=[('Foundation', '1')]), 'Foundation: Foundation and Empire', 'Isaac Asimov')
    assert not ok(B('Carrie', ser=[('It', '1')]), 'Carrie: Another Edit of Kit', 'Antony Beevor')          # 'it' inside a word
    assert ok(B('Dune', 'Frank Herbert', ser=[('Dune', '1')]), 'Dune: The Dune Chronicles, Book 1', 'Frank Herbert')


def test_titles_without_latin_letters():
    ok = E.same_work853
    assert not ok(B('進撃の巨人'), '東京喰種', 'Antony Beevor') and not ok(B('進撃の巨人 1'), '東京喰種 1', 'Antony Beevor') and ok(B('進撃の巨人'), '進撃の巨人', 'Antony Beevor')
    assert not ok(B('The'), 'A', 'Antony Beevor') and not ok(B(''), '', 'Antony Beevor')


def test_open_library_comic_is_no_match(world):
    W = world; W['add']('m', 'Stalingrad', None); W['img']['https://covers.openlibrary.org/b/id/7-L.jpg'] = jpg(art(333, 500, 6))
    W['ol'] = [{'author_name': ['Antony Beevor'], 'editions': {'docs': [{'title': 'Stalingrad', 'subtitle': 'The Graphic Novel', 'language': ['eng'], 'cover_i': 7}]}}]
    assert W['run']() == {'not found': 1}


def test_dead_source_is_asked_twice_only(world):
    W = world; W['silent'].add('apple')
    for i in range(5): W['add'](f'm{i}', f'Stalingrad {"abcde"[i]}', None)
    assert W['run']() == {'no answer': 5} and sum('itunes' in u for u in W['asked']) == 2


def test_missing_artwork_is_an_answer(world):
    W = world; W['add']('m', 'Stalingrad', None); W['shop']('audiobook', 'Stalingrad', art(900, 900)); W['img'].clear()
    assert W['run']() == {'not found': 1} and W['run']() == {} and not W['asked']


def test_file_gone_no_error_page_as_backup(world):
    W = world; d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    W['add']('g', 'Stalingrad', jpg(art(400, 600))); del W['cov']['g']
    W['add']('a', 'Stalingrad', jpg(art(400, 600)), asin='B0A'); del W['cov']['a']; A.COVER_STATE.update(a='B0A@orig')
    assert W['run']()['set'] == 2 and W['cov']['g'] == d and not os.path.exists(W['tmp'] / 'cover_backup')
    assert all(json.loads(l)['old'] is None for l in open(A.CHANGES_FILE))


def test_no_backup_no_replacement(world, monkeypatch):
    W = world; W['add']('x', 'Stalingrad', b'x'); s = A.abs_session
    monkeypatch.setattr(s, 'get', lambda url, **k: R(b'oops', 500), raising=False)
    assert E.set_cover_bytes750('x', f'{LIB}_x', 't', jpg(art(400, 600)), 'x', True) is False and not W['posts']


def test_cover_chosen_in_the_web_ui_stays(world):
    W = world; W['add']('x', 'Stalingrad', jpg(art(320, 240))); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))   # set within the first hour after the import
    e = {'run': 'r0', 'ts': '2026-12-01T10:00:00+00:00', 'item': 'x', 'key': f'{LIB}_x', 'title': 'x', 'field': 'cover', 'old': None, 'new': 'y', 'source': 'applied:r9', 'dry_run': False}
    mv = {**e, 'source': 'cover_to_metadata', 'cover_move': True, 'ts': '2026-12-01T10:01:00+00:00'}
    open(A.CHANGES_FILE, 'w').write(json.dumps(e) + '\n' + json.dumps(mv) + '\n')
    assert W['run']() == {'by hand': 1} and not W['posts']


def test_list_entry_is_about_one_picture(world):
    """Listed, nothing found; then you set a cover: the old entry must not replace yours."""
    W = world; W['add']('k', 'Stalingrad', jpg(art(510, 765, 9)))
    json.dump({f'{LIB}_k': {'code': 'WRONG', 'why': 'a magazine page'}}, open(W['tmp'] / E.COVER_CHECK763, 'w'))
    assert W['run']() == {'not found': 1}
    W['cov']['k'] = jpg(art(600, 900, 3)); W['items'][0]['updatedAt'] = 2; W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); W['age']('k', 8)
    assert W['run']() == {'by hand': 1} and not W['posts'] and json.load(open(W['tmp'] / E.COVER_CHECK763)) == {}


def test_changed_while_we_searched(world):
    W = world; W['add']('x', 'Stalingrad', jpg(art(320, 240))); assert W['run']() == {'not found': 1}
    W['cov']['x'] = jpg(art(600, 900, 3)); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); W['age']('x', 8)   # same updatedAt
    assert W['run']() == {} and W['run']() == {'by hand': 1} and W['run']() == {} and not W['posts'] and W['state']()['x']['v'] == 'portrait'


def test_white_borders_not_for_a_much_smaller_one(world):
    W = world; im = Image.new('RGB', (1500, 1500), 'white'); im.paste(art(900, 1440), (300, 30)); W['add']('t', 'Stalingrad', jpg(im)); W['shop']('ebook', 'Stalingrad', art(333, 510, 2))
    W['run'](); sz = Image.open(io.BytesIO(W['cov']['t'])).size; assert sz[0] == sz[1] >= 1400   # F896: its own picture with dark bars, not the small one


@pytest.mark.parametrize('text', ['[1, 2]', '{"m": 5, "x": null}', '{"m": {"v"'])
def test_damaged_state_file(world, text):
    W = world; W['add']('m', 'Stalingrad', None); d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1)); open(W['tmp'] / E.STATE853, 'w').write(text)
    assert W['run']()['set'] == 1 and W['cov']['m'] == d


def test_single_book_run(world, monkeypatch):
    W = world; W['add']('m', 'Stalingrad', None); W['add']('o', 'Stalingrad', None); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    def full(i): return next(x for x in W['items'] if x['id'] == i)      # raises for a deleted book
    monkeypatch.setattr(E, 'full', full)
    assert W['run'](only=[f'{LIB}_gone', f'{EB}_e', f'{LIB}_m'])['set'] == 1 and W['posts'] == ['m']


def test_nothing_in_record_and_replay(world, monkeypatch):
    W = world; W['add']('m', 'Stalingrad', None)
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', '/x'); assert W['run']() == {} and not W['asked']
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', ''); monkeypatch.setattr(A.recorder, 'RECORD_DIR', '/x'); assert W['run']() == {} and not W['asked']


def test_without_pillow_no_cover_is_broken(world, monkeypatch):
    W = world; W['add']('x', 'Stalingrad', jpg(art(400, 600))); monkeypatch.setattr(E, '_img750', lambda d: None)
    assert W['run']() == {} and not W['asked'] and not os.path.exists(W['tmp'] / E.STATE853)


def test_huge_picture_is_not_broken():
    d = bytearray(jpg(art(30, 40))); d[16:24] = (20000).to_bytes(4, 'big') + (30000).to_bytes(4, 'big'); assert E.cover_verdict853(bytes(d)) == ''


def test_cover_file_abs_cannot_show_is_missing(world):
    W = world; W['add']('m', 'Stalingrad', b'<html>'); W['items'][0]['media']['coverPath'] = '/metadata/items/m/cover.xhtml'; d = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    assert W['run']()['set'] == 1 and W['cov']['m'] == d


def old_calibre(title=0):
    """The placeholder of calibre 0.7, rebuilt from its fingerprint; title / version line drawn at other places."""
    import base64
    im = Image.new('RGB', (590, 750), 'white'); g = Image.frombytes('L', (16, 16), base64.b85decode(E.CALIBRE1030))
    im.paste(g.resize((int(590 * .97) - int(590 * .03), int(750 * .85) - int(750 * .22)), 0).convert('RGB'), (int(590 * .03), int(750 * .22)))
    ImageDraw.Draw(im).rectangle([100 + title, 20, 400 + title, 60], fill='black'); return im


def test_f1030_old_calibre_placeholder():
    for t in (0, 60):
        d = jpg(old_calibre(t))
        assert E.cover_verdict853(d) == E.cover_verdict896(d) == E.cover_bad750(d) == 'calibre placeholder' and E.portrait_from_square750(d) is None
    assert E.cover_bad750(jpg(calibre())) == 'calibre placeholder'
    for im in (art(590, 750), art(500, 500), art(590, 750, 3), old_calibre().transpose(0), old_calibre().resize((750, 750))):
        assert not E.calibre_old1030(im.convert('RGB'))
    assert E.cover_bad750(jpg(art(800, 1200))) == '' and E.portrait_from_square750(jpg(art(900, 900)))


def test_f1030_judged_portrait_before_is_searched_again(world):
    world['add']('a1', 'I, Claudius', jpg(old_calibre()), author='Robert Graves')
    world['run']()  # nothing in the shops: remembered, asked again later
    st = world['state'](); assert st['a1']['v'] == 'calibre placeholder' and st['a1']['n'] == 1
    st['a1'].update(v='portrait', t=int(time.time())); st['a1'].pop('cp'); json.dump(st, open(world['tmp'] / E.STATE853, 'w'))  # as older versions judged it
    good = world['shop']('ebook', 'I, Claudius', art(1000, 1500), author='Robert Graves')
    world['run'](); assert world['posts'] == ['a1'] and E.cover_verdict853(world['cov']['a1']) == ''
    world['run'](); assert not world['posts']


def test_f1030_real_portraits_keep_their_wait(world, monkeypatch):
    W = world; W['add']('p', 'Stalingrad', jpg(art(400, 600))); W['add']('q', 'Berlin', jpg(art(400, 600, 5))); W['run']()
    old = W['state'](); assert old['p']['v'] == 'portrait' and old['p']['n'] == 1
    for s in old.values(): s.pop('cp')
    old['q']['m'] = 1; json.dump(old, open(W['tmp'] / E.STATE853, 'w')); monkeypatch.setattr(E, 'LOOK853', 1)
    for _ in range(3): assert W['run']() == {} and not W['asked']           # looked at in portions, not searched again
    new = W['state'](); assert all(new[k].get('cp') == 2 and (new[k]['t'], new[k]['n']) == (old[k]['t'], old[k]['n']) for k in 'pq') and new['q']['m'] == 1
    monkeypatch.setattr(E, 'LOOK853', 80); looks = []; get = A.abs_session.get
    monkeypatch.setattr(A.abs_session, 'get', lambda *a, **k: looks.append(1) or get(*a, **k), raising=False); W['run'](); assert not looks   # no endless look


def test_f1030_hand_set_and_undone_stay(world):
    W = world; now = time.time(); d = jpg(old_calibre()); W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    for i in 'hu': W['add'](i, 'Stalingrad', d, added=now - 9 * 86400)
    W['lm']['h'] = now - 86400
    e = {'run': 'r0', 'ts': '2026-12-01T10:00:00+00:00', 'item': 'u', 'key': f'{LIB}_u', 'title': 'x', 'field': 'cover', 'old': None, 'new': 'y', 'source': 'audio_cover853', 'dry_run': False}
    open(A.CHANGES_FILE, 'w').write(json.dumps(e) + '\n'); W['undone'] = {'r0|u|cover|2026-12-01T10:00:00+00:00'}
    assert W['run']() == {'by hand': 1} and not W['posts'] and W['run']() == {} and not W['posts']


def test_f1030_new_import_first_run(world, monkeypatch):
    W = world; W['add']('n', 'Stalingrad', jpg(old_calibre())); good = W['shop']('audiobook', 'Stalingrad', art(1000, 1000, 1))
    monkeypatch.setattr(E, 'full', lambda i: next(x for x in W['items'] if x['id'] == i))
    assert W['run'](only=(f'{LIB}_n',))['set'] == 1 and W['cov']['n'] == good


@pytest.fixture
def ebook(world, monkeypatch):
    W = world; p = '/data/{}/Robert Graves/I, Claudius'
    W['add']('e', 'I, Claudius', jpg(old_calibre()), author='Robert Graves', lib='ebooks', path=p.format('ebooks')); W['it'] = W['ebooks'][0]
    W['it']['media']['metadata']['authors'] = [{'name': 'Robert Graves'}]
    monkeypatch.setattr(E, 'full', lambda i: W['it']); monkeypatch.setattr(A, 'HC_CACHE', {}); monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(E, '_CVSTATE765', {})
    W['found'] = []
    monkeypatch.setattr(E, 'best_cover765', lambda em, h, bad=None, like=None: next(((d, 'Apple Books') for d in W['found'] if not bad(d)), (None, '')))
    return W


def test_f1030_ebook_first_run_and_the_twins_placeholder(ebook, monkeypatch):
    monkeypatch.setattr(E.CT, 'sound2279', lambda d, m, narr=(): '')  # F2279 has its own tests; without the reader's packages (gate, GitHub) no audiobook picture is used
    W = ebook; W['add']('a', 'I, Claudius', jpg(old_calibre()), author='Robert Graves', path='/data/audiobooks/Robert Graves/I, Claudius')
    E._AUDIO_BY750[('__folder__', E.folder_key739(W['it']['path']))] = (LIB, W['items'][0]); W['found'] = [W['cov']['e']]   # the same drawing is no candidate
    assert E.cover_step742(EB, W['it'], False, {}) is False and not W['posts']
    t, n = E._CVSTATE765['e']['cv']; assert n == 1 and 0 < t + 7 * 86400 - time.time() <= 86400                # once more tomorrow
    E._CVSTATE765.clear(); W['cov']['a'] = jpg(art(900, 900)); assert E.cover_step742(EB, W['it'], False, {}) is True and E.cover_bad750(W['cov']['e']) == ''   # the twin's real artwork


def test_f1030_waiting_ebook_is_looked_at_once(ebook, monkeypatch):
    W = ebook; W['add']('r', 'Real', jpg(art(600, 800)), lib='ebooks'); W['add']('l', 'Locked', jpg(old_calibre()), lib='ebooks', tags=['lock_cover']); now = int(time.time())
    st = E._CVSTATE765; st.update({k: {'t': 1, 'cv': [now - 86400, 2]} for k in 'erl'}); rows = [(EB, i) for i in W['ebooks']]
    assert E.cover_step742(EB, W['it'], False, {}) is False and not W['posts']                                 # it waits for its format
    assert E.again1030(rows, st) == 2 and E.cover_due765(st['e']) and st['r'] == {'t': 1, 'cv': [now - 86400, 2], 'cp': E.CP3190} and 'cp' not in st['l']
    assert E.cover_step742(EB, W['it'], False, {}) is False and st['e']['cv'][1] == 1 and not E.cover_due765(st['e']) and E.again1030(rows, st) == 0
    st['e']['cv'] = [0, 1]; W['found'] = [jpg(art(1000, 1500))]
    assert E.cover_step742(EB, W['it'], False, {}) is True and W['cov']['e'] == W['found'][0] and 'cv' not in st['e']
    st['e']['cv'] = [0, 1]; assert E.cover_step742(EB, W['it'], False, {}) is False and 'cv' not in st['e']    # a good one meanwhile: no longer due


def test_f1030_small_placeholder():
    assert E.cover_bad750(jpg(old_calibre().resize((354, 450)))) == 'calibre placeholder' and E.cover_bad750(jpg(art(300, 450))) == 'tiny'


def test_f1032_no_radio_play_cover_on_a_reading(world):
    b = lambda n: {'title': 'I, Claudius', 'sub': '', 'authors': ['Robert Graves'], 'narr': n}
    x = {'collectionName': 'I, Claudius', 'description': 'A BBC Radio 4 full-cast dramatisation of the novel.'}
    assert E.drama1032(b(['Nelson Runger']), x) and not E.drama1032(b(['Full Cast']), x) and not E.drama1032(b([]), {'collectionName': 'I, Claudius', 'description': 'Read by Derek Jacobi.'})
    world['add']('a1', 'I, Claudius', None, author='Robert Graves', narratorName='Nelson Runger')
    world['shop']('audiobook', 'I, Claudius', art(1000, 1000), author='Robert Graves', desc=ENG + ' A full-cast dramatisation.')
    world['run'](); assert not world['posts']
    world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 2), author='Robert Graves', desc=ENG + ' Read by Derek Jacobi.')
    good = world['shop']('ebook', 'I, Claudius', art(1000, 1500, 3), author='Robert Graves'); world['age']('a1', 200)
    world['run'](); assert world['cov']['a1'] == good  # the book's own cover before another reader's


def test_f1032_another_reader_is_the_last_resort(world):
    world['add']('a1', 'I, Claudius', None, author='Robert Graves', narratorName='Nelson Runger')
    im = world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 2), author='Robert Graves', desc=ENG + ' Read by Derek Jacobi.')
    world['run'](); assert world['cov']['a1'] == im


def listed(world, **e): (world['tmp'] / E.COVER_CHECK763).write_text(json.dumps({f'{LIB}_{k}': {'code': c, 'why': 'other reader'} for k, c in e.items()}))
def on_list(world): return json.loads((world['tmp'] / E.COVER_CHECK763).read_text())


def third_art(): return art(1000, 1000, 5).rotate(90).point(lambda v: 255 - v)   # unlike every art()


CL = dict(author='Robert Graves', narratorName='Nelson Runger')
JA = dict(author='Robert Graves', desc=ENG + ' Read by Derek Jacobi.')


def test_f1032_our_reader_first_and_drama_is_one_way(world):
    b = {'title': 'I, Claudius', 'sub': '', 'authors': ['Robert Graves'], 'narr': ['Nelson Runger']}
    assert not E.drama1032(b, {'collectionName': 'I, Claudius', 'description': 'Read by Nelson Runger. Dramatised by the BBC in 1976.'})
    assert not E.drama1032({**b, 'narr': ['Full Cast']}, {'collectionName': 'I, Claudius', 'description': ENG}) and not E.drama1032({**b, 'narr': None}, {'collectionName': 'I, Claudius', 'description': ENG})
    world['add']('a1', 'I, Claudius', None, **CL)
    for i in range(4): world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 2 + i), **JA)
    world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 8), author='Robert Graves')
    own = world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 9), author='Robert Graves', desc=ENG + ' Read by Nelson Runger.')
    world['run'](); assert world['cov']['a1'] == own and not world['state']()['a1']['v']


def test_f1032_another_reader_is_replaced_later_and_nothing_flips(world):
    world['add']('a1', 'I, Claudius', None, **CL); other = world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 2), **JA)
    world['run'](); assert world['cov']['a1'] == other and world['state']()['a1']['v'] == 'another reader'
    world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 5), **{**JA, 'desc': ENG + ' Read by Frederick Davidson.'})
    world['run'](); assert not world['posts'] and not world['asked']            # waits 7 days
    world['age']('a1', 8); world['run'](); assert world['asked'] and not world['posts'] and world['state']()['a1']['n'] == 2   # no third reader's
    own = world['shop']('audiobook', 'I, Claudius', art(700, 700, 9), author='Robert Graves', desc=ENG + ' Read by Nelson Runger.')   # smaller, but ours
    world['age']('a1', 31); world['run'](); assert world['cov']['a1'] == own and not world['state']()['a1']['v']
    world['run'](); assert not world['posts']


def test_f1032_silent_source_no_other_reader_yet(world):
    world['add']('a1', 'I, Claudius', None, **CL); world['shop']('audiobook', 'I, Claudius', art(1000, 1000, 2), **JA); world['silent'].add('ol')
    world['run'](); assert not world['posts']
    world['silent'].clear(); world['run'](); assert world['posts'] == ['a1']


def test_f1032_listed_reader(world):
    """Nothing better: the picture and the entry stay. The e-book's cover replaces it, and the rejected picture never comes back."""
    now = art(1000, 1000, 2); world['add']('a1', 'I, Claudius', jpg(now), **CL); world['shop']('audiobook', 'I, Claudius', now, author='Robert Graves')   # Apple's entry names no reader
    world['shop']('audiobook', 'I, Claudius', third_art(), **JA)
    world['run'](); s = world['state'](); s['a1'].update(t=int(time.time()), n=1); json.dump(s, open(world['tmp'] / E.STATE853, 'w'))   # searched today
    listed(world, a1='READER'); world['run'](); assert world['asked'] and not world['posts'] and on_list(world)
    world['run'](); assert not world['asked']
    good = world['shop']('ebook', 'I, Claudius', art(1000, 1500, 3), author='Robert Graves'); world['age']('a1', 8)
    world['run'](); assert world['cov']['a1'] == good and not on_list(world)
    for d in (8, 31, 91): world['age']('a1', d); world['run'](); assert world['asked'] and not world['posts']


def test_f1032_listed_wrong_takes_another_reader_once(world):
    world['add']('a1', 'I, Claudius', jpg(art(1000, 1000, 2)), **CL); third = world['shop']('audiobook', 'I, Claudius', third_art(), **JA)
    listed(world, a1='WRONG'); world['run'](); assert world['cov']['a1'] == third and not on_list(world)
    for d in (8, 31): world['age']('a1', d); world['run'](); assert not world['posts']


def test_f1061_several_recordings_without_a_name(world):
    KI = dict(author='R. L. Stevenson'); shop = world['shop']
    world['add']('a1', 'Kidnapped', None, narratorName='Mark Smith', **KI)
    first = shop('audiobook', 'Kidnapped', art(1000, 1000, 2), desc=ENG, **KI); shop('audiobook', 'Kidnapped', third_art(), desc=ENG, **KI)
    world['run'](); assert world['cov']['a1'] == first and world['state']()['a1']['v'] == 'another reader'  # nothing else there: kept for now, searched again
    world['add']('a2', 'Kidnapped', None, narratorName='Mark Smith', **KI)
    good = shop('ebook', 'Kidnapped', art(1000, 1500, 3), **KI)
    world['run'](); assert world['cov']['a2'] == good  # the book's own cover before a guess


def test_f1061_whose_recording():
    b = {'title': 'Kidnapped', 'sub': '', 'authors': ['R. L. Stevenson'], 'narr': ['Mark Smith'], 'pub': 'Naxos Audiobooks'}
    x = lambda d='', c='': {'collectionName': 'Kidnapped', 'description': ENG + d, 'copyright': c}
    def whose(*hits, **k): f = E.ours1061({**b, **k}, list(hits)); return [f(h) for h in hits]
    assert whose(x()) == [True] and whose(x(), x()) == [None, None]
    assert whose(x(), x(' Read by Jim Weiss.')) == [True, False]
    assert whose(x(), x(' Read by Mark Smith.')) == [None, True]
    assert whose(x(c='© 2016 Naxos Audiobooks'), x(c='© 2015 Recorded Books')) == [True, None]
    assert whose(x(c='© 2016 Naxos Audiobooks'), x(c='© 2017 Naxos Audiobooks')) == [None, None]
    assert whose(x(c='© 2016 Naxos Audiobooks'), x(), pub=None) == [None, None]
    assert whose(x(c='© 1950 Naxos Audiobooks ℗ 2010 Recorded Books'), x()) == [None, None]  # only the text is theirs
    assert whose(x(c='℗© 2010 Naxos Audio Books Ltd.'), x()) == [True, None] and whose(x(c='© 1950 Penguin (P)2010 Naxos Audiobooks'), x()) == [True, None]
    for p in ('R. L. Stevenson', 'Audio', 'Public Domain', '', '***'): assert whose(x(c='© 2010 R. L. Stevenson Audio, Public Domain'), x(), pub=p) == [None, None]
    assert whose(x(), narr=[]) == [True] and whose(x(), x(), narr=[]) == [None, None]


def lettering(seed=0):
    im = Image.new('RGB', (1000, 1000), (20, 60, 120)); ImageDraw.Draw(im).rectangle([200, 300 + seed, 800, 360 + seed], fill='white'); return im


KI = dict(author='R. L. Stevenson'); MS = dict(narratorName='Mark Smith', **KI)


def test_f1061_one_recording_listed_twice(world):
    shop = world['shop']; world['add']('a1', 'Kidnapped', None, **MS); world['add']('a2', 'Kidnapped', jpg(art(200, 280, 3).rotate(90, expand=False)), **MS)
    one = shop('audiobook', 'Kidnapped', art(1000, 1000, 2), **KI); shop('audiobook', 'Kidnapped', art(900, 900, 2), **KI); shop('ebook', 'Kidnapped', third_art().resize((1000, 1500)), **KI)
    world['run'](); assert world['cov']['a1'] == one and world['cov']['a2'] == one and not world['state']()['a1']['v']
    world['run'](); assert not world['posts'] and not world['asked']


def test_f1061_no_answer_for_the_second_picture(world, monkeypatch):
    world['add']('a1', 'Kidnapped', jpg(art(200, 280)), **MS); real = E._ask853
    for s in (2, 3): world['shop']('audiobook', 'Kidnapped', art(1000, 1000, s), **KI)
    monkeypatch.setattr(E, '_ask853', lambda u, *a: (False, None) if '/1/' in u else real(u, *a))
    world['run'](); assert not world['posts'] and 'n' not in world['state']()['a1']  # asked again in the next run, not after 7 days


def test_f1061_our_lettering_comes_after_a_book_cover(world):
    shop = world['shop']; world['add']('a1', 'Kidnapped', None, **MS); ours = shop('audiobook', 'Kidnapped', lettering(), desc=ENG + ' Read by Mark Smith.', **KI)
    shop('audiobook', 'Kidnapped', third_art(), desc=ENG + ' Read by Jim Weiss.', **KI); shop('ebook', 'Kidnapped', lettering(300).resize((1000, 1500)), **KI)
    world['run'](); assert world['cov']['a1'] == ours and not world['state']()['a1']['v']  # ours, not the e-book's lettering, never Jim Weiss's
    world['add']('a2', 'Kidnapped', None, **MS); good = shop('ebook', 'Kidnapped', art(1000, 1500, 3), **KI)
    world['run'](); assert world['cov']['a2'] == good and world['state']()['a2']['v'] == 'portrait'
    for d in (8, 31, 91): world['age']('a2', d); world['run'](); assert world['cov']['a2'] == good and not world['posts']  # the later search for a square one does not bring the lettering
    world['add']('a3', 'Kidnapped', jpg(third_art()), **MS); listed(world, a3='READER')
    world['run'](); assert world['cov']['a3'] == good


def test_f1061_guess_prefers_a_picture(world):
    shop = world['shop']; world['add']('a1', 'Kidnapped', None, **MS); shop('audiobook', 'Kidnapped', lettering(), **KI); real = shop('audiobook', 'Kidnapped', art(1000, 1000, 2), **KI)
    shop('audiobook', 'Kidnapped', third_art(), desc=ENG + ' Read by Jim Weiss.', **KI)
    world['run'](); assert world['cov']['a1'] == real and world['state']()['a1']['v'] == 'another reader'
    for d in (8, 31, 91): world['age']('a1', d); world['run'](); assert not world['posts']


# F1070: Apple has one recording and names no reader - Audible knows whose it is. The answers follow the real ones of 2026-12-23.
def P(title, author, readers, pub, date, minutes, lang='english', **k):
    return {'title': title, 'authors': [{'name': author}], 'narrators': [{'name': n} for n in readers], 'publisher_name': pub, 'release_date': date, 'runtime_length_min': minutes, 'language': lang, **k}


def heard(monkeypatch, title, author, narr, entry, com=(), uk=(), pub=None, dur=36000, lang='english', authors=None):
    """-> (answered, verdict, hosts asked). entry: (copyright, release date) of Apple's entry; com / uk None = no answer."""
    asked, shops = [], {'api.audible.com': com, 'api.audible.co.uk': uk, 'api.audible.de': com}
    def search(t, a, host, limit=20): asked.append(host[12:]); return (None, 503) if shops[host] is None else ([P(title, author, *x) if isinstance(x, tuple) else x for x in shops[host]], 200)
    E.A = A; monkeypatch.setattr(E, 'audible_search1070', search); monkeypatch.setattr(E, '_HEARD1070', {}); monkeypatch.setattr(E, '_DEAD853', {})
    b = {'title': title, 'sub': None, 'authors': authors or [author], 'series': [], 'lang': lang, 'narr': narr, 'pub': pub, 'dur': dur}
    x = {'collectionName': title, 'artistName': author, 'copyright': entry[0], 'releaseDate': f'{entry[1]}T07:00:00Z'}
    return (*E.heard1070(b, [x]), asked)


@pytest.mark.parametrize('title, author, narr, pub, dur, entry, com, want', [
    # another reader's picture was taken
    ('Red Rabbit', 'Tom Clancy', 'Scott Brick', 'Random House Audio', 95322, (None, '2003-07-21'), [(['Scott Brick'], 'Random House Audio', '2003-09-25', 1580)], None),
    ('Mostly Harmless', 'Douglas Adams', 'Douglas Adams', None, 20955, (None, '2006-10-03'), [(['Martin Freeman'], 'Random House Audio', '2006-10-03', 393)], False),
    ('Orphans of the Sky', 'Robert A. Heinlein', 'Eric Michael Summerer', None, 16866, ('© 2017 by Blackstone Audio, Inc.', '2017-09-19'), [(['Graham Halstead'], 'Blackstone Publishing', '2017-09-19', 269)], False),
    ('The Naked God', 'Peter F. Hamilton', 'Robbie McNab', None, 182169, ('© 2016 Tantor Media', '2016-07-26'), [(['John Lee'], 'Tantor Audio', '2016-07-21', 2917)], False),
    # ours
    ('Paladin of Souls', 'Lois McMaster Bujold', 'Kate Reading', 'Blackstone Audio, Inc.', 58659, ('© 2005 by Blackstone Audio, Inc.', '2005-06-26'), [(['Kate Reading'], 'Blackstone Audio, Inc.', '2005-03-25', 977)], True),
    ('Jo\u2019s Boys', 'Louisa May Alcott', 'C. M. Hébert', 'Blackstone Publishing', 33449, ('© 1997 by Blackstone Audio, Inc.', '2006-01-01'),
     [(['C. M. Hébert'], 'Blackstone Publishing', '2006-11-06', 557), P("Jo's Boys", 'Louisa May Alcott', ['Barbara Caruso'], 'Recorded Books', '2013-01-04', 600)], True),
    ('The Boy in the Striped Pajamas', 'John Boyne', 'Michael Maloney', None, 16368, (None, '2006-09-26'), [(['Michael Maloney'], 'Listening Library', '2006-09-26', 297)], True),
    ('Das Parfum', 'Patrick Süskind', 'Hans Korte', None, 33815, ('© 1994 Diogenes', '1994-01-01'), [(['Hans Korte'], 'Diogenes Verlag AG', '2007-10-01', 580, 'german')], True),
    ('Taran Wanderer', 'Lloyd Alexander', 'James Langton', None, 23427, (None, '2004-11-23'), [(['James Langton'], 'Listening Library', '2004-12-26', 379)], True),
    ('The Things They Carried', "Tim O'Brien", 'Bryan Cranston', 'Audible Studios', 28035, ('© 2013 Audible Studios', '2013-10-15'), [(['Bryan Cranston'], 'Audible Studios', '2013-10-15', 467)], True),
    ('The Universe in a Nutshell', 'Stephen Hawking', 'Simon Prebble', 'Random House Audio', 12485, (None, '2001-11-06'), [(['Simon Prebble'], 'Random House Audio', '2001-11-09', 207)], True),
    ('The Six Wives of Henry VIII', 'Alison Weir', 'Simon Prebble', 'Recorded Books', 80775, ('© 2002 Recorded Books', '2012-10-26'), [(['Simon Prebble'], 'Recorded Books', '2012-10-12', 1346)], True),
    # the same reader under another name: the one other recording has our length and is this entry's
    ('The Guns of August', 'Barbara W. Tuchman', 'Nadia May', None, 69256, ('© 2008 by Blackstone Publishing', '2008-10-01'), [(['Wanda McCaddon'], 'Blackstone Publishing', '2008-04-28', 1149)], True)])
def test_f1070_the_books_of_the_trial(monkeypatch, title, author, narr, pub, dur, entry, com, want):
    de = title == 'Das Parfum'
    assert heard(monkeypatch, title, author, [narr], entry, com, None, pub, dur, 'german' if de else 'english') == (True, want, ['de' if de else 'com'])  # one request


def test_f1070_whose_recording(monkeypatch):
    E_ = ('© 2010 Tantor Media', '2010-05-04'); T = (['John Lee'], 'Tantor Audio', '2010-05-04', 600); O = (['Our Reader'], 'Naxos AudioBooks', '2015-02-01', 700)
    f = lambda com=(), uk=(), entry=E_, narr=('Our Reader',), **k: heard(monkeypatch, 'Berlin', 'Antony Beevor', list(narr), entry, com, uk, **{'dur': 50000, **k})
    assert f() == (True, True, ['com', 'co.uk'])                                                      # nothing found: as before
    assert f([], [T]) == (True, False, ['com', 'co.uk']) and f([T], None) == (True, False, ['com'])
    assert f(None, [T]) == (False, None, ['com']) and f([], None) == (False, None, ['com', 'co.uk'])  # no answer: not decided
    assert f([T, O])[1] is False and f([T, O], entry=('© 2015 Naxos', '2015-02-03'))[1] is True      # publisher and date say whose it is
    assert f([T, O], entry=(None, '2020-01-01'))[1] is False and f([T, O], entry=(None, '2015-02-20'))[1] is True
    assert f([T, (['Our Reader'], 'Tantor Audio', '2010-05-01', 700)])[1] is False                    # fits both alike: a guess
    assert f([(['Our Reader', 'Another One'], 'X', '2015-02-01', 700)], entry=(None, '2015-02-01'))[1] is True
    # our publisher is known and the others are of other houses
    assert f([T], entry=('© 2015 Naxos Audiobooks', '2015-02-01'), pub='Naxos AudioBooks')[1] is True and f([T], pub='Tantor Audio')[1] is False
    assert f([T], entry=('© 2015 Antony Beevor', '2015-02-01'), pub='Antony Beevor')[1] is False
    # a length alone, or one of several, proves no second name
    assert f([T], dur=36100)[1] is True and f([T], dur=36300)[1] is False and f([T], dur=0)[1] is False and f([T], dur=36100, entry=(None, '2020-01-01'))[1] is False
    assert f([T, (['Third One'], 'Naxos AudioBooks', '2001-01-01', 900)], dur=36100)[1] is False
    # we know no reader: not asked. Another spelling is no other reader, a recording without a reader says nothing
    for n in ([], ['Full Cast'], ['Unknown']): assert f([T], narr=n) == (True, True, [])
    assert f([(['Our B. Reader'], 'Tantor Audio', '2010-05-04', 700)])[1] is True and f([([], 'Tantor Audio', '2010-05-04', 700)])[1:] == (True, ['com', 'co.uk'])
    assert f([P('Berlin', 'Antony Beevor', ['John Lee'], 'Tantor Audio', '2010-05-04', 600, 'german'), P('Berlin', 'Someone Else', ['John Lee'], 'Tantor Audio', '2010-05-04', 600)])[1] is True


BE = dict(author='Antony Beevor'); OUR = dict(narratorName='Our Reader')
def lee(date='2010-05-04', reader='John Lee'): return P('Berlin', 'Antony Beevor', [reader], 'Tantor Audio', date, 600)
def dated(world, date='2010-05-04', c='© 2010 Tantor Media'): world['apple']['audiobook'][-1].update(releaseDate=date + 'T07:00:00Z', copyright=c)
def heard_calls(world): return sum('api.audible' in u for u in world['asked'])


def test_f1070_book_cover_before_another_readers(world):
    world['add']('a1', 'Berlin', None, **OUR); theirs = world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); dated(world); world['audible'] = {'api.audible.com': [lee()]}
    world['run'](); assert world['cov']['a1'] == theirs and world['state']()['a1']['v'] == 'another reader' and heard_calls(world) == 1  # nothing else there: the last resort
    world['add']('a2', 'Berlin', None, **OUR); book = world['shop']('ebook', 'Berlin', art(1000, 1500, 3)); world['run'](); assert world['cov']['a2'] == book and not heard_calls(world)  # the answer is kept
    world['age']('a1', 8); world['run'](); assert world['cov']['a1'] == book and not heard_calls(world)
    world['run'](); assert not world['posts'] and not world['asked']


def test_f1070_our_recording_stays_and_silence_decides_nothing(world):
    world['add']('a1', 'Berlin', None, **OUR); ours = world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); dated(world); world['shop']('ebook', 'Berlin', art(1000, 1500, 3))
    world['audible'] = {'api.audible.com': [lee(reader='Our Reader')]}; world['silent'].add('audible')
    assert world['run']() == {'no answer': 1} and 'a1' not in world['cov'] and 'n' not in world['state']()['a1'] and not (world['tmp'] / E.READERS1070).exists()
    world['silent'].clear(); world['run'](); assert world['cov']['a1'] == ours and not world['state']()['a1']['v']


def test_f1070_silent_audible_is_asked_twice_a_run(world):
    for i in range(5): world['add'](f'a{i}', 'Berlin', None, **OUR)
    world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); world['silent'].add('audible'); world['run'](); assert heard_calls(world) == 2


def test_f1070_one_product_listed_twice(world):
    world['add']('a1', 'Berlin', None, **OUR); book = world['shop']('ebook', 'Berlin', art(1000, 1500, 3))
    for _ in range(2): world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); dated(world)
    world['audible'] = {'api.audible.com': [lee()]}; world['run'](); assert world['cov']['a1'] == book and heard_calls(world) == 1


@pytest.mark.parametrize('text', ['[1]', '{"x": 5}', '{"api.audible.com|Berlin|Antony Beevor": {"t": 1e99, "p": [1]}}', '{"api.audible.com|Berlin|Antony Beevor": {"t": NOW, "p": [7]}}', '{"a'])
def test_f1070_damaged_answers(world, text):
    (world['tmp'] / E.READERS1070).write_text(text.replace('NOW', str(int(time.time()))))
    world['add']('a1', 'Berlin', None, **OUR); ours = world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); world['run'](); assert world['cov']['a1'] == ours


def test_f1070_dry_run_keeps_no_answers(world):
    world['add']('a1', 'Berlin', None, **OUR); world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); world['run'](dry=True); assert not (world['tmp'] / E.READERS1070).exists()


def test_f1070_a_long_silence_ends_the_wait(world):
    """Audible silent for days: a book without a cover gets the book's own cover, never the undecided picture before it; a book that has one waits on."""
    world['add']('a1', 'Berlin', None, **OUR); theirs = world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); book = world['shop']('ebook', 'Berlin', art(1000, 1500, 3)); world['silent'].add('audible')
    def back(days): s = world['state'](); s['a1']['q0'] -= days * 86400; json.dump(s, open(world['tmp'] / E.STATE853, 'w'))
    assert world['run']() == {'no answer': 1}; back(2); assert world['run']() == {'no answer': 1} and 'a1' not in world['cov']
    back(1.1); world['run'](); assert world['cov']['a1'] == book and 'q0' not in world['state']()['a1']
    world['run'](); assert not world['posts']


def test_f1070_a_long_silence_and_nothing_else(world):
    world['add']('a1', 'Berlin', None, **OUR); theirs = world['shop']('audiobook', 'Berlin', art(1000, 1000, 2)); world['silent'].add('audible'); world['run']()
    s = world['state'](); s['a1']['q0'] -= 4 * 86400; json.dump(s, open(world['tmp'] / E.STATE853, 'w')); world['run']()
    assert world['cov']['a1'] == theirs and world['state']()['a1']['v'] == 'another reader'  # searched again after 7 days


def test_f1070_a_refused_question_does_not_silence_the_shop(monkeypatch):
    E.A = A; monkeypatch.setattr(E, '_HEARD1070', {}); dead = {}; monkeypatch.setattr(E, '_DEAD853', dead); code = [400]
    monkeypatch.setattr(E, 'audible_search1070', lambda *a: (None, code[0])); b = {'title': 'Berlin', 'sub': None, 'authors': ['Antony Beevor'], 'series': [], 'lang': 'english'}
    for _ in range(3): assert E.recordings1070(b) == (False, [])
    assert dead['api.audible.com'] == 0
    code[0] = 0; E.recordings1070(b); assert dead['api.audible.com'] == 1
    code[0] = 429; E.recordings1070(b); assert dead['api.audible.com'] == 2


def test_f1070_german_houses(monkeypatch):
    """'Der Audio Verlag' is made of common words only: it is itself all the same, and not 'der Hörverlag'."""
    f = lambda c, pub: heard(monkeypatch, 'Berlin', 'Antony Beevor', ['Our Reader'], (c, '2020-01-01'), [(['John Lee'], 'der Hörverlag', '2010-05-04', 600, 'german')], None, pub, 50000, 'german')[1]
    assert f('© 2020 Der Audio Verlag', 'Der Audio Verlag') is True and f('℗ 2020 der Hörverlag', 'Der Audio Verlag') is False and f('℗ 2020 Random House', 'Der Audio Verlag') is False
