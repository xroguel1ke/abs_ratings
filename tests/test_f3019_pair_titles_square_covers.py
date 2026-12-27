"""F3019: one title for the e-book and the audiobook of one folder; F3020 / F3021: an audiobook's cover is square, a portrait one of another design is no gain."""
import hashlib, json, os, sys, time
from datetime import datetime, timezone
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
pytest.importorskip('PIL')
import abs_ratings as A, ebook_meta as E, final_check as F
from test_f2660_final_check import ask, src
from test_f896_side_bars import LIB, art, aud, jpg, light, quiet, world  # noqa: F401


# ---------------------------------------------------------------- F3019
AUDIBLE = lambda t, n, q: src('audible', t, [(n, q)])
CASES = [('Nine Leagues Down', 'Nine Leagues Down', '1', 'The Buried Court', 'Nine Leagues Down: The Buried Court: (A Progression Fantasy Epic)'), ("A Farmer's War, Book 2", "A Farmer's War", '2', 'Harrow Town', "A Farmer's War: Book 2: Harrow Town"), ('Salzmark, Band 3', 'Salzmark', '3', 'Die Deichwacht', 'Salzmark - Band 3 - Die Deichwacht')]


@pytest.mark.parametrize('t, row, no, name, filed', CASES)
@pytest.mark.parametrize('ebook', [False, True])
def test_f3019_the_volumes_own_name(t, row, no, name, filed, ebook):
    new, _, rules = ask(t, [(row, no)], [AUDIBLE(t, row, no), src('hardcover', name, [(row.lower(), no + '.0')])], filed=filed, ebook=ebook); assert new.get('title') == name and 'F3019' in rules


@pytest.mark.parametrize('kw', [dict(filed=''), dict(filed='Nine Leagues Down'), dict(filed='Nine Leagues Down: Another Name'), dict(filed='The Buried Court'), dict(ser=[('Nine Leagues Down', '2')]), dict(ser=[('Nine Leagues Down', '')]), dict(ser=[('Other Row', '1')]),
                                dict(out=[AUDIBLE('Nine Leagues Down', 'Nine Leagues Down', '1')]), dict(out=[src('hardcover', 'The Buried Court', [('nine leagues down', '3')])]), dict(sub='The Buried Court'), dict(t='Nine Leagues Down: Prologue')])
def test_f3019_one_witness_is_not_enough(kw):
    k = {**dict(t='Nine Leagues Down', ser=[('Nine Leagues Down', '1')], out=[AUDIBLE('Nine Leagues Down', 'Nine Leagues Down', '1'), src('hardcover', 'The Buried Court', [('nine leagues down', '1')])], filed='Nine Leagues Down: The Buried Court'), **kw}
    assert 'F3019' not in ask(k.pop('t'), k.pop('ser'), k.pop('out'), **k)[2]


def test_f3019_the_audiobook_hears_of_the_file_of_its_folder(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'LIBRARY_IDS', ['au']); it = lambda i, p, lang='English': {'id': i, 'path': p, 'media': {'metadata': {'title': 'Nine Leagues Down', 'language': lang}}}
    json.dump({'e1': {'t': 'Nine Leagues Down: The Buried Court'}, 'e2': {'t': 'One'}, 'e3': {'t': 'Two'}, 'e4': {'t': ''}, 'a1': {'t': 'never an audiobook'}}, open(tmp_path / E.OPF_FILE871, 'w'))
    eb = lambda i, d, lang='English': ('eb', it(i, f'/data/ebooks/Ann Bell/{d}', lang)); f = F.files3019(A, E, [eb('e1', 'Row/01 - Nine'), eb('e2', 'Row/02 - Ten'), eb('e3', 'Row/02 - Ten'), eb('e4', 'Row/03 - Elf'), ('au', it('a1', '/data/audiobooks/Ann Bell/Row/01 - Nine {Bea Row}'))])
    p = lambda d: E.folder_key739(f'/data/audiobooks/Ann Bell/{d} {{Bea Row}}'); en = E.lang_of('English')
    assert f['eb_e1'] == f[(p('Row/01 - Nine'), en)] == 'Nine Leagues Down: The Buried Court' and f[(p('Row/02 - Ten'), en)] == '' and (p('Row/03 - Elf'), en) not in f and 'au_a1' not in f and (p('Row/01 - Nine'), E.lang_of('German')) not in f
    (tmp_path / E.OPF_FILE871).write_text('[1]'); assert F.files3019(A, E, [eb('e1', 'Row/01 - Nine')]) == {}


# ---------------------------------------------------------------- F3020
size = lambda d: E.image_size742(d)
h16 = lambda d: hashlib.md5(d).hexdigest()[:16]


def test_f3020_a_portrait_cover_is_squared_once_and_the_search_goes_on(world):  # noqa: F811
    W = world; W['add']('p', 'Berlin', jpg(art(600, 900, 4))); assert W['run']() == {'set': 1} and size(W['cov']['p']) == (900, 900) and light(W['cov']['p']) < 200; quiet(W)
    s = W['state']()['p']; assert s['v'] == 'side bars' and s['n'] == 1; d = W['shop']('audiobook', 'Berlin', art(1000, 1000, 3)); quiet(W, 1); W['age']('p', 8); assert W['run']() == {'set': 1} and W['cov']['p'] == d; quiet(W)


def test_f3020_what_was_searched_in_vain_before_is_due_at_once(world):  # noqa: F811
    W = world; cur = jpg(art(600, 900, 4)); W['add']('p', 'Berlin', cur); json.dump({'p': {'h': h16(cur), 'v': 'portrait', 'w': 2, 'tb': E.TB2270, 'cp': 2, 'n': 2, 't': int(time.time()), 'sr': E.SOURCES2276, 'ts': 1}}, open(W['tmp'] / E.STATE853, 'w')); assert W['run']() == {'set': 1}; quiet(W)


def test_f3020_too_narrow_or_locked_stays(world):  # noqa: F811
    W = world; W['add']('n', 'Berlin', jpg(art(400, 1100, 4))); W['add']('l', 'Crete', jpg(art(600, 900, 5)), tags=['lock_cover']); a, b = W['cov']['n'], W['cov']['l']; assert W['run']() == {'not found': 1} and (W['cov']['n'], W['cov']['l']) == (a, b); quiet(W)


def test_f3020_a_book_cover_that_was_found_is_squared_too(world):  # noqa: F811
    W = world; W['add']('m', 'Crete', None); W['shop']('ebook', 'Crete', art(700, 1050, 5)); assert W['run']() == {'set': 1} and size(W['cov']['m']) == (1050, 1050) and W['state']()['m']['v'] == 'side bars'; quiet(W)


def test_f3020_the_same_picture_in_its_own_shape():
    d = jpg(art(600, 900, 4)); q = E.squared3020(d); assert E.alike3020(d, q) and not E.alike3020(jpg(art(600, 900, 9).rotate(180)), q) and E.squared3020(q) is None and E.squared3020(jpg(art(900, 800))) is None and E.squared3020(None) is None


def test_f3020_a_listed_reader_is_not_written_over_itself(world, monkeypatch):  # noqa: F811
    W = world; d = art(700, 1050, 4); W['add']('p', 'Berlin', jpg(d), added=time.time() - 9 * 86400, narratorName='Bea Row'); W['shop']('ebook', 'Berlin', d); assert W['run']() == {'set': 1}; q = W['cov']['p']; CT = E.CT
    monkeypatch.setattr(CT, 'able', lambda: True); monkeypatch.setattr(CT, 'shows', lambda *a, **k: True); monkeypatch.setattr(CT, 'verdict', lambda x, *a, **k: ('READER', 'read by X') if size(x)[0] == size(x)[1] else None)
    monkeypatch.setattr(E, 'reader_proven1260', lambda *a, **k: True); monkeypatch.setattr(E, 'cover_is_right1260', lambda *a, **k: (True, False))
    for _ in range(3):
        json.dump({f'{LIB}_p': {'why': 'x', 'code': 'READER', 'by': 'F1180'}}, open(W['tmp'] / E.COVER_CHECK763, 'w')); W['age']('p', 400); W['run'](); assert not W['posts'] and W['cov']['p'] == q


@pytest.mark.parametrize('token', [False, True])
def test_f3020_our_square_is_known_again(world, monkeypatch, token):  # noqa: F811
    """No artwork for the e-book, and 'side bars' also where the eye sees no bars, after a new program version, too."""
    W = world; W['add']('p', 'Berlin', jpg(art(600, 900, 4))); token and aud(W, 'p'); assert W['run']() == {'set': 1}; q = W['cov']['p']; h = {'id': 'p', 'media': W['items'][0]['media']}; monkeypatch.setattr(E.CT, 'sound2279', lambda *a: '')
    assert E.artwork2279(h, {'title': 'Berlin'}) == (None, None); E._ACSTATE1174.clear(); assert E.is_squared3020('p', q) and E.artwork2279(h, {'title': 'Berlin'}) == (None, None) and not E.is_squared3020('p', jpg(art(900, 900)))
    monkeypatch.setattr(E, 'cover_verdict896', lambda d: ''); s = W['state'](); s['p']['tb'] = 1; json.dump(s, open(W['tmp'] / E.STATE853, 'w')); quiet(W); t = W['state']()['p']; assert t['v'] == 'side bars' and t['sd'] == t['h'] == h16(q) and t['n'] == 1 and t['tb'] == E.TB2270


# ---------------------------------------------------------------- F3021
def swapped(W, old, new, source=None, **s):
    """'p' shows the portrait picture `new`; the journal says who put it in the place of `old`."""
    A._JOURNAL_LAST.clear(); W['add']('p', 'Berlin', new, added=time.time() - 9 * 86400); os.makedirs(W['tmp'] / 'cover_backup', exist_ok=True); p = W['tmp'] / 'cover_backup' / 'p_r0.jpg'; p.write_bytes(old); W['lm']['p'] = t = time.time() - 60
    json.dump({'p': {'h': h16(new), 'v': 'portrait', 'w': 2, 'tb': E.TB2270, 'cp': 2, 'n': 1, 't': int(time.time()), 'sr': E.SOURCES2276, 'ts': int(t), **s}}, open(W['tmp'] / E.STATE853, 'w'))
    with open(A.CHANGES_FILE, 'a') as f: f.write(json.dumps({'run': 'r0', 'item': 'p', 'key': f'{LIB}_p', 'field': 'cover', 'old': str(p), 'new': '(file)', 'source': source or E.COVER_SOURCE853, 'ts': datetime.fromtimestamp(t, timezone.utc).isoformat()}) + '\n')


@pytest.mark.parametrize('case, back', [({}, True), ({'source': 'cover_to_metadata'}, False), ({'no': 1}, False), ({'small': 1}, False), ({'same': 1}, False)])
def test_f3021_the_former_book_cover_comes_back(world, case, back):  # noqa: F811
    W = world; big = art(1700, 2400, 4).rotate(180); old = art(300, 500, 11) if case.get('small') else big.resize((620, 876)) if case.get('same') else art(620, 1000, 11); old, new = jpg(old), jpg(big)
    swapped(W, old, new, case.get('source'), **({'no': [E.md5_1032(old)]} if case.get('no') else {})); assert W['run']() == {'set': 1}; assert W['cov']['p'] == E.squared3020(old if back else new); quiet(W)


def test_f3021_the_front_of_an_inlay_only_for_the_same_design_or_a_small_picture(monkeypatch):
    front = jpg(art(1700, 2400, 4)); monkeypatch.setattr(E, '_square_cover896', lambda b, cur, no=(), bad=None: (b.update(held={'front': front}), (None, True))[1]); go = lambda im: E.square_cover896({}, jpg(im))[0]
    assert go(art(620, 1000, 11).rotate(180)) is None and go(art(1700, 2400, 4).resize((620, 876))) == front and go(art(300, 480, 11).rotate(180)) == front


# ---------------------------------------------------------------- F3022
def test_f3022_the_shelf_of_the_form_is_no_genre_of_the_story(monkeypatch):
    import graphic_audio as G
    L = [['Literature & Fiction', 'Drama & Plays'], ['Science Fiction & Fantasy', 'Fantasy', 'Dramatizations'], ['Science Fiction & Fantasy', 'Fantasy', 'Superhero'], ['Literature & Fiction', 'Drama']]
    monkeypatch.setattr(A, 'audible_result', lambda p, asin, host: {'meta_raw': {'ladders': L}}); p = {'narrators': [], 'asin': 'B1', 'host': 'api.audible.com'}
    assert G.ladders(A, p, True) == L[2:] and G.ladders(A, p) == [L[0], *L[2:]]
    e = {'kind': 'ga', 'vals': 2, 'w': {'genres': 'drama, fantasy'}, 'src': {'genres': 'Audible + publisher'}}; assert G.old_values(e) and not G.old_values({**e, 'vals': G.VALUES2545}) and not G.old_values({**e, 'w': {'genres': 'fantasy'}}) and not G.old_values({**e, 'src': {'genres': 'audiobooks'}})
