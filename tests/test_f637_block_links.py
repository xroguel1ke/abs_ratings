"""F637 (user 2026-12-09): the line icons of the rating block link to the source's book page - Audible: all three icons (🏆 🎙️ 📖) to
https://<store>/pd/<ASIN> (?ipRedirectOverride=true on every store but .de), Goodreads / Hardcover: their 🏆 to the book page found.
Web UI switch RATING_LINKS (default on). Every reader of the block accepts the plain and the linked icon; same data = same block."""
import os, re, sys, tempfile
cfg = tempfile.mkdtemp()
os.environ['CONFIG_DIR'] = cfg
os.environ['DATA_DIR'] = cfg
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, ROOT)
import pytest  # noqa: E402
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402
import abs_undo as U  # noqa: E402
from webui import core  # noqa: E402

K = 'L_1'
ASIN = 'B0ABCDEFGH'
AUD = {'count': 1534, 'overall': 4.7, 'performance': 4.8, 'story': 4.6, 'asin': ASIN, 'domain': 'www.audible.com'}
GR = {'count': 3936, 'val': '4.4', 'url': 'https://www.goodreads.com/book/show/213127051-scarred'}
HC = {'count': 50, 'val': 4.3, 'slug': 'scarred', 'id': 7}
U_AUD = f'https://www.audible.com/pd/{ASIN}?ipRedirectOverride=true'
U_GR = 'https://www.goodreads.com/book/show/213127051-scarred'
U_HC = 'https://hardcover.app/books/scarred'


@pytest.fixture(autouse=True)
def _settings(monkeypatch):
    for k, v in (('RATING_LINKS', True), ('RATING_ICONS', 'yellow_stars'), ('RATING_LABELS', 'en'), ('RATING_POSITION', 'top'),
                 ('RATING_MIN_COUNT', 0), ('RATING_ORDER', ['Audible', 'Goodreads', 'Hardcover'])):
        monkeypatch.setattr(A, k, v)
    for d in (A.GR_CACHE, A.HC_CACHE, A.SOURCE_STATE, A.RESULTS): d.clear()
    yield
    for d in (A.GR_CACHE, A.HC_CACHE, A.SOURCE_STATE, A.RESULTS): d.clear()


def a(url, icon='🏆'): return f'<a href="{url}" target="_blank">{icon}</a>'


def abs_stored(d):
    """What ABS keeps of our write: '<br />' and '&amp;'."""
    return re.sub(r'&(?!amp;)', '&amp;', d.replace('<br>', '<br />'))


def fresh(): return {'Audible': AUD, 'Goodreads': GR, 'Hardcover': HC}


def caches():
    A.SOURCE_STATE[K] = {'aud': {'asin': ASIN, 'domain': 'www.audible.com'}}
    A.GR_CACHE[K] = U_GR
    A.HC_CACHE[K] = {'id': 7, 'slug': 'scarred'}


# ------------------------------------------------------------------ line format
def test_line_format_all_sources():
    la = A.source_lines('Audible', AUD)
    assert la == ['Audible (1534):', f'{a(U_AUD)} ⭐⭐⭐⭐✨ 4.7 / 5 - Overall', f"{a(U_AUD, '🎙️')} ⭐⭐⭐⭐⭐ 4.8 / 5 - Performance",
                  f"{a(U_AUD, '📖')} ⭐⭐⭐⭐✨ 4.6 / 5 - Story"], la
    assert A.source_lines('Goodreads', GR) == ['Goodreads (3936):', f'{a(U_GR)} ⭐⭐⭐⭐✨ 4.4 / 5 - Rating']
    assert A.source_lines('Hardcover', HC) == ['Hardcover (50):', f'{a(U_HC)} ⭐⭐⭐⭐✨ 4.3 / 5 - Rating']
    d = A.build_description('Text.', fresh(), {})
    assert d.startswith(f'─── Ratings & Infos ───<br>Audible (1534):<br>{a(U_AUD)} ⭐⭐⭐⭐✨ 4.7 / 5 - Overall<br>'), d  # name + count plain


def test_store_urls():
    assert A.rating_url('Audible', {'asin': ASIN, 'domain': 'www.audible.com'}) == U_AUD
    assert A.rating_url('Audible', {'asin': ASIN, 'domain': 'www.audible.de'}) == f'https://www.audible.de/pd/{ASIN}'
    assert A.rating_url('Audible', {'asin': ASIN, 'domain': 'www.audible.co.uk'}) == f'https://www.audible.co.uk/pd/{ASIN}?ipRedirectOverride=true'
    assert A.rating_url('Audible', {'asin': ASIN, 'domain': 'www.audible.com.au'}).startswith('https://www.audible.com.au/pd/')
    # the ratings of the released edition (F262 Hanging Tree): its page, not the unreleased product's
    rel = dict(AUD, ratings_from='B0RELEASED', ratings_domain='www.audible.de')
    assert A.rating_url('Audible', rel) == 'https://www.audible.de/pd/B0RELEASED'
    assert A.rating_url('Goodreads', {'url': U_GR + '?ref=nav_sb_ss_1#x'}) == U_GR  # query / fragment dropped
    for bad in ({'asin': ASIN, 'domain': 'web'}, {'asin': 'x"><b', 'domain': 'www.audible.com'}, {'asin': ASIN}):
        assert A.rating_url('Audible', bad) is None, bad
    assert A.rating_url('Goodreads', {'url': 'https://www.goodreads.com/search?q=x'}) is None
    assert A.rating_url('Hardcover', {'slug': 'a b"'}) is None and A.rating_url('Hardcover', {}) is None


def test_no_url_plain_icon():
    assert A.source_lines('Audible', {k: v for k, v in AUD.items() if k != 'domain'})[1] == '🏆 ⭐⭐⭐⭐✨ 4.7 / 5 - Overall'
    assert A.source_lines('Goodreads', {'count': 5, 'val': '4.1'})[1] == '🏆 ⭐⭐⭐⭐ 4.1 / 5 - Rating'
    assert A.source_lines('Hardcover', {'count': 5, 'val': 4.1, 'slug': None})[1] == '🏆 ⭐⭐⭐⭐ 4.1 / 5 - Rating'


# ------------------------------------------------------------------ readers of the block
def test_parse_refresh_and_rewrite_linked_block(monkeypatch):
    cur = abs_stored(A.build_description('Text of the book.', fresh(), {}))
    old = A.parse_rating_block(cur)
    assert set(old) == {'Audible', 'Goodreads', 'Hardcover'} and old['Audible'].count('<a href=') == 3, old
    assert A.RE_RATING_BLOCK.sub('', cur) == 'Text of the book.'
    # recycled lines (no fresh data): links kept, symbols follow RATING_ICONS
    monkeypatch.setattr(A, 'RATING_ICONS', 'moons')
    d = A.build_description(cur, {}, old)
    assert f'{a(U_AUD)} 🌕🌕🌕🌕🌗 4.7 / 5 - Overall' in d and f"{a(U_AUD, '🎙️')} 🌕🌕🌕🌕🌕 4.8" in d and f'{a(U_HC)} 🌕🌕🌕🌕🌗 4.3' in d, d
    # 'Change all rating symbols' on a linked block
    sw = {c: A.RATING_SYMBOL_SETS['hearts'][i] for st in A.RATING_SYMBOL_SETS.values() for i, c in enumerate(st) if c}
    blk = A.RE_RATING_BLOCK.search(cur).group(0); nb = A.rewrite_block(blk, sw)
    assert f'{a(U_AUD)} ❤️❤️❤️❤️💗 4.7' in nb and f"{a(U_AUD, '📖')} ❤️❤️❤️❤️💗 4.6" in nb and f'{a(U_GR)} ❤️❤️❤️❤️💗 4.4' in nb, nb
    # the series task's rating tags read the linked line
    r = {'id': 1, 'lib': 'l', 'title': 'T', 'authors': ['B'], 'year': '2020', 'tags': set(), 'path': 'B/x', 'series': [], 'genres': ['Fantasy'],
         'narrators': ['N'], 'subtitle': '', 'media_tags': [], 'description': cur, '_themes': set()}
    got = {}
    S.manage_tags({'dry_run': True, 'abs_update': lambda iid, key, title, upd, old_, src, tags=None, old_tags=None, **kw: got.__setitem__(iid, tags) or True}, [r])
    assert got[1] == ['Audible 4.7+', 'Hardcover 4.2+'], got
    # live dry run 2026-12-09: a hand-linked 🏆 made the tags step plan to REMOVE both rating tags - a linked block keeps them unchanged
    got.clear()
    for d_ in (cur, cur.replace(' target="_blank"', ''), cur.replace('<a href=', '<a rel="noopener" href=')):
        S.manage_tags({'dry_run': True, 'abs_update': lambda iid, key, title, upd, old_, src, tags=None, old_tags=None, **kw: got.__setitem__(iid, tags) or True},
                      [dict(r, media_tags=['Audible 4.7+', 'Hardcover 4.2+'], description=d_)])
    assert got == {}, got


def test_mic_without_variation_selector_and_old_frame():
    old = (f'⭐ Ratings & Infos<br>Audible (120):<br>{a(U_AUD)} ⭐⭐⭐⭐✨ 4.6 / 5 - Overall<br><a href="{U_AUD}" target="_blank">🎙</a> ⭐⭐⭐⭐⭐ 4.8 / 5 - '
           f'Performance<br>⭐<br>Text.')
    assert A.RE_RATING_BLOCK.sub('', old) == 'Text.'
    p = A.parse_rating_block(old)
    assert p['Audible'].count('<br>') == 2, p
    d = A.build_description(old, {}, p)
    assert f"{a(U_AUD, '🎙')} ⭐⭐⭐⭐⭐ 4.8 / 5 - Performance" in d and d.endswith('───────────────<br>Text.'), d
    assert A.build_description(d, {}, A.parse_rating_block(d)) == d


def test_same_data_same_block_no_ping_pong():
    d1 = A.build_description('Text.', fresh(), {})
    assert A.build_description('Text.', fresh(), {}) == d1
    cur = abs_stored(d1)
    for f_, o_ in ((fresh(), A.parse_rating_block(cur)), ({}, A.parse_rating_block(cur)), ({'Audible': AUD}, A.parse_rating_block(cur))):
        assert A.normalize_desc(A.build_description(cur, f_, o_, A.cached_rating_urls(K, ASIN))) == A.normalize_desc(cur)
    # ABS's sanitizer may drop / reorder the other attributes: still the same description
    assert A.normalize_desc(cur.replace(' target="_blank"', '')) == A.normalize_desc(cur)
    assert A.normalize_desc(cur.replace('<a href=', '<a rel="noopener" href=')) == A.normalize_desc(cur)
    assert A.normalize_desc(cur.replace(U_GR, U_GR + '-other')) != A.normalize_desc(cur)  # another href is a change
    assert U.norm('description', cur.replace(' target="_blank"', '')) == U.norm('description', d1)  # undo: ABS's form = our write


def test_plain_block_upgraded_when_urls_known():
    plain = A.build_description('Text.', {'Audible': {k: v for k, v in AUD.items() if k != 'domain'}, 'Goodreads': {'count': 3936, 'val': '4.4'},
                                          'Hardcover': {'count': 50, 'val': 4.3}}, {})
    assert '<a ' not in plain
    cur = abs_stored(plain)
    # (1) the next run with fresh data
    assert A.build_description(cur, fresh(), A.parse_rating_block(cur)).count('<a href=') == 5
    # (2) recycled lines take the cached pages (no request)
    assert A.build_description(cur, {}, A.parse_rating_block(cur)) .count('<a ') == 0  # nothing known
    caches()
    up = A.build_description(cur, {}, A.parse_rating_block(cur), A.cached_rating_urls(K, ASIN))
    assert up == A.build_description('Text.', fresh(), {}), up
    # (3) the one-time pass: the same result, only the icons change, then nothing to do
    new = A.relink_description(cur, K, ASIN)
    assert new is not None and A.normalize_desc(new) == A.normalize_desc(up) and new.replace(f'<a href="{U_AUD}" target="_blank">', '') \
        .replace(f'<a href="{U_GR}" target="_blank">', '').replace(f'<a href="{U_HC}" target="_blank">', '').replace('</a>', '') == cur
    assert A.relink_description(abs_stored(new), K, ASIN) is None


def test_cached_audible_only_for_this_asin():
    caches()
    assert set(A.cached_rating_urls(K, ASIN)) == {'Audible', 'Goodreads', 'Hardcover'}
    assert 'Audible' not in A.cached_rating_urls(K, 'B0OTHER000')  # ASIN changed since: the stored product is another one
    A.RESULTS[K] = {'status': 'other_edition'}
    assert A.cached_rating_urls(K, 'B0OTHER000')['Audible'] == U_AUD  # the related edition whose ratings are shown


def test_existing_link_kept_over_cache():
    caches(); A.GR_CACHE[K] = 'https://www.goodreads.com/book/show/1-newer'
    cur = abs_stored(A.build_description('Text.', fresh(), {}))
    assert A.relink_description(cur, K, ASIN) is None  # the link written with the rating stays
    assert U_GR in A.build_description(cur, {}, A.parse_rating_block(cur), A.cached_rating_urls(K, ASIN))


# ------------------------------------------------------------------ the switch
def test_switch_off_and_on(monkeypatch):
    caches()
    linked = abs_stored(A.build_description('Text.', fresh(), {}))
    monkeypatch.setattr(A, 'RATING_LINKS', False)
    assert '<a ' not in A.build_description('Text.', fresh(), {})
    off = A.build_description(linked, {}, A.parse_rating_block(linked), A.cached_rating_urls(K, ASIN))
    assert '<a ' not in off and '</a>' not in off, off
    p = A.relink_description(linked, K, ASIN)
    assert p is not None and '<a ' not in p and A.normalize_desc(p) == A.normalize_desc(off)
    assert A.relink_description(abs_stored(p), K, ASIN) is None  # stable
    assert A.normalize_desc(A.build_description(abs_stored(off), {'Audible': AUD}, A.parse_rating_block(abs_stored(off)),
                                                A.cached_rating_urls(K, ASIN))) == A.normalize_desc(abs_stored(off))
    monkeypatch.setattr(A, 'RATING_LINKS', True)
    back = A.relink_description(abs_stored(p), K, ASIN)
    assert A.normalize_desc(back) == A.normalize_desc(linked)
    assert A.relink_description(abs_stored(back), K, ASIN) is None


def test_setting_wiring():
    f = next(x for x in core.FIELDS if x[0] == 'RATING_LINKS')
    assert f[2] == 'bool' and f[3] is True and f[5] == 'Metadata' and core.DEFAULTS['RATING_LINKS'] is True and 'RATING_LINKS' in core.SCRIPT_KEYS
    assert core.script_env({'RATING_LINKS': False})['RATING_LINKS'] == 'false' and core.script_env({})['RATING_LINKS'] == 'true'
    from webui import i18n
    assert f[1] in i18n.DE and f[4] in i18n.DE
    assert 'RATING_LINKS' in A.DEBUG_ENV_KEYS
    src = open(os.path.join(ROOT, 'abs_ratings.py'), encoding='utf-8').read()
    assert "RATING_LINKS = os.getenv('RATING_LINKS', 'true').lower() == 'true'" in src
    assert src.count('cached_rating_urls(key, meta.get(') == 2 and 'links_ = cached_rating_urls(key, asin)' in src and 'build_description(base_desc, fresh_, old_blocks, links_)' in src


def test_block_links_tool_plan():
    sys.path.insert(0, os.path.join(ROOT, 'tools'))
    import block_links as T
    caches()
    plain = abs_stored(A.build_description('Text.', {'Audible': {k: v for k, v in AUD.items() if k != 'domain'}}, {}))
    it = lambda i, d, tags=(): {'id': i, 'media': {'metadata': {'title': f'B{i}', 'asin': ASIN, 'description': d}, 'tags': list(tags)}}
    todo, n_locked = T.plan(A, [('L', it('1', plain)), ('L', it('2', 'No block.')), ('L', it('1', plain, ['lock_description']))])
    assert [t[1] for t in todo] == ['L_1'] and n_locked == 1 and todo[0][3].count('<a href=') == 3
    diff = T.block_diff(plain, todo[0][3], A)
    assert diff.count('\n-') == 2 and diff.startswith('-🏆'), diff
