"""Shadow test 2026-12-03 (folder-only imports: Audiobookshelf no longer reads the audio file tags), fixes F430-F437:
F430 'Full Cast' as narrator evidence / conflict in the ASIN search, F431 placeholder narrators -> Audible's cast, F432 umlaut
transliteration in match_author, F433 folder title 'X - Series, Book N' / Audible 'Series: X' in the search + co-author title check,
F434 identity switch without illustrators + 'author_editor' note, F435 the book's own author as narrator, F436 language of the author's
other library books, F437 an inexact listing waits for the narrator queries' exact one."""
import os, sys, tempfile
from collections import Counter
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_series as S
import abs_ratings as A

SRC = open(A.__file__, encoding='utf-8').read()


class _Resp:
    def __init__(self, products): self.status_code, self._p = 200, products
    def json(self): return {'products': self._p}


def _search_env(monkeypatch, products, search=None):
    """Audible search + product calls answered from `products` (asin -> product dict); `search(params)` -> list of ASINs."""
    monkeypatch.setattr(A, 'throttle', lambda *a, **k: None)
    monkeypatch.setattr(A, 'aud_prefetch_asins', lambda *a, **k: None)
    monkeypatch.setattr(A, 'search_domains', lambda lang: ['www.audible.com'])
    monkeypatch.setattr(A, 'get_audible_api', lambda asin, dom: products.get(asin))
    monkeypatch.setattr(A, 'abs_number_disproved', lambda *a, **k: None)
    pick = search or (lambda params: list(products))
    monkeypatch.setattr(A.requests, 'get', lambda url, params=None, **k: _Resp([
        {'asin': a, 'title': products[a]['title_raw'], 'runtime_length_min': products[a]['runtime_sec'] // 60} for a in pick(params or {})]))
    A.LAST_MATCH.clear(); A.SEARCH_CTX.clear(); A.LAST_SEARCH['related'] = None; A.LAST_SEARCH['weak'] = None
    A.SEARCH_CTX['key'] = 'lib_item'; A.SEARCH_CTX['has_asin'] = False


def _prod(asin, title, authors, narrators, rt, series=None, sub=None):
    return {'asin': asin, 'title_raw': title, 'subtitle_raw': sub, 'authors_raw': authors, 'narrators_raw': narrators, 'runtime_sec': rt,
            'count': 100, 'meta_raw': {'language': 'english', 'series': series or [], 'publisher': {'name': 'Pub'}, 'releaseDate': '2010-01-01'}}


def test_f430_full_cast_is_narrator_evidence(monkeypatch):
    # Anathem: ABS 'Full Cast' (book folder), Audible's 4 readers, runtime 2.5 min off -> was 'only weak evidence' (title, author, runtime)
    p = _prod('B086WNG3RK', 'Anathem', ['Neal Stephenson'], ['Oliver Wyman', 'Tavia Gilbert', 'William Dufris', 'Neal Stephenson'], 116820)
    _search_env(monkeypatch, {'B086WNG3RK': p})
    assert A.search_audible_api('Anathem', ['Neal Stephenson'], 116820 + 150, 'English', narrators=['Full Cast']) == 'B086WNG3RK'
    assert A.LAST_MATCH.get('confirmed') and 'narrator' in A.LAST_MATCH.get('evidence'), dict(A.LAST_MATCH)
    # Audible's own cast placeholder counts too; 2-3 people are neither evidence nor conflict
    p2 = dict(p, narrators_raw=['Full Cast'])
    _search_env(monkeypatch, {'B086WNG3RK': p2})
    assert A.search_audible_api('Anathem', ['Neal Stephenson'], 116820 + 150, 'English', narrators=['Full Cast']) and A.LAST_MATCH.get('confirmed')
    p3 = dict(p, narrators_raw=['Oliver Wyman', 'Tavia Gilbert'])
    _search_env(monkeypatch, {'B086WNG3RK': p3})
    assert A.search_audible_api('Anathem', ['Neal Stephenson'], 116820 + 150, 'English', narrators=['Full Cast']) and not A.LAST_MATCH.get('confirmed')


def test_f430_one_reader_conflicts_with_a_full_cast(monkeypatch):
    # Once Upon a Time in the North {Full Cast}: David Harewood's solo reading (2024) was taken
    p = _prod('B0CT47Z86N', 'His Dark Materials: Once Upon a Time in the North', ['Philip Pullman'], ['David Harewood'], 4800)
    _search_env(monkeypatch, {'B0CT47Z86N': p})
    assert not A.search_audible_api('Once Upon a Time in the North', ['Philip Pullman'], 4810, 'English', narrators=['Full Cast'])
    # a real ABS narrator: the normal narrator rules, no full-cast logic
    _search_env(monkeypatch, {'B0CT47Z86N': p})
    assert not A.search_audible_api('Once Upon a Time in the North', ['Philip Pullman'], 4810, 'English', narrators=['Someone Else'])


def test_f432_umlaut_transliteration_matches_authors():
    assert A.match_author(['Lars Machmueller'], 'Lars Machmüller') and A.match_author(['Lars Machmüller'], 'Lars Machmueller')
    assert A.match_author(['Lars Machmüller'], 'Lars Machmuller')  # folding as before
    assert A.match_author(['Hans Strauss'], 'Hans Strauß') and A.match_author(['Joerg Mueller-Lang'], 'Jörg Müller-Lang')
    assert not A.match_author(['Jon Muller'], 'Jon Mueller') and not A.match_author(['Lars Machmueller'], 'Lena Mächler')
    assert A.fold_translit('Gefährten') == 'Gefaehrten'  # decomposed umlaut (macOS names)


def test_f432_search_finds_the_umlaut_author(monkeypatch):
    p = _prod('B0DDMN65M7', 'Theft of Decks', ['Lars Machmüller'], ['Vikas Adam'], 40000)
    _search_env(monkeypatch, {'B0DDMN65M7': p})
    assert A.search_audible_api('Theft of Decks', ['Lars Machmueller'], 40030, 'English', narrators=['Vikas Adam']) == 'B0DDMN65M7'
    assert A.LAST_MATCH.get('confirmed') and 'author' in A.LAST_MATCH.get('evidence')
    assert "or ({ko3_(a_) for a_ in authors} == {ko3_(a_) for a_ in aud_auth} and _nk(authors) != _nk(aud_auth))" in SRC  # new book: Audible's spelling


def test_f433_folder_title_tail_with_dash(monkeypatch):
    p = _prod('B002VAEHDI', 'Dragon Harper', ['Anne McCaffrey', 'Todd McCaffrey'], ['Susan Ericksen'], 50000, [{'name': 'Dragonriders of Pern', 'part': '19'}])
    _search_env(monkeypatch, {'B002VAEHDI': p})
    assert A.search_audible_api('Dragon Harper - Dragonriders of Pern, Book 19', ['Anne McCaffrey'], 50030, 'English', narrators=['Susan Ericksen'],
                                abs_series=[{'name': 'Pern', 'sequence': '19'}]) == 'B002VAEHDI'
    # a numberless tail that names the candidate's series ('Dragonheart - Anne McCaffrey's Dragonriders of Pern')
    p2 = _prod('B002V02WEE', 'Dragonheart', ['Todd McCaffrey'], ['Emily Durante'], 60000, [{'name': 'Dragonriders of Pern', 'part': '20'}])
    _search_env(monkeypatch, {'B002V02WEE': p2})
    assert A.search_audible_api("Dragonheart - Anne McCaffrey's Dragonriders of Pern", ['Todd McCaffrey'], 60030, 'English', narrators=['Emily Durante']) == 'B002V02WEE'
    # the tail names ANOTHER number: no title match from the tail
    _search_env(monkeypatch, {'B002VAEHDI': p})
    assert not A.search_audible_api('Dragon Harper - Dragonriders of Pern, Book 7', ['Anne McCaffrey'], 50030, 'English', narrators=['Susan Ericksen'])


def test_f433_audible_title_is_series_colon_title(monkeypatch):
    # runtime 5 min off (the shadow file: 'runtime ✓' but not to 2 min - the 4-signal word rule needs 2 min)
    p = _prod('B00E63VB6Y', 'The Remaining: Fractured', ['D. J. Molles'], ['Christian Rummel'], 45000, [{'name': 'The Remaining', 'part': '4'}])
    _search_env(monkeypatch, {'B00E63VB6Y': p})
    assert A.search_audible_api('Fractured', ['D. J. Molles'], 45000 + 300, 'English', narrators=['Christian Rummel'],
                                abs_series=[{'name': 'The Remaining', 'sequence': '4'}]) == 'B00E63VB6Y'
    _search_env(monkeypatch, {'B00E63VB6Y': p})  # another number in the series: no
    assert not A.search_audible_api('Fractured', ['D. J. Molles'], 45030, 'English', narrators=['Christian Rummel'],
                                    abs_series=[{'name': 'The Remaining', 'sequence': '5'}])


def test_f433_coauthor_title_check_uses_the_folder_title_head():
    assert A.title_sim_head("Dragon's Kin - Dragonriders of Pern, Book 16", "Dragon's Kin") >= 0.9
    assert A.title_sim_head('Dragon Harper', 'Dragon Harper') == A.title_similarity('Dragon Harper', 'Dragon Harper')
    assert SRC.count("and title_sim_head(title, aud_data.get('title_raw') or '') >= 0.9)") == 2


def test_f434_identity_switch_skips_role_names_and_author_editor_note():
    assert "id_aut = [n for i_, n in enumerate(aud_data.get('authors_raw') or []) if not is_role_credit(n) and not (i_ > 0 and _ak(n) in _roles)]" in SRC
    assert S.AUTHOR_NOTE_RE.search('Ellen Datlow - author_editor') and S.AUTHOR_NOTE_RE.search('Ellen Datlow - author/editor')
    assert not S.is_role_credit('Ellen Datlow - author_editor')  # an AUTHOR credit: never dropped as a role (audit 2026-11-28)
    writes = []
    ctx = {'abs_update': lambda *a, **k: writes.append(a) or True, 'dry_run': True, 'new_rules_library': True}
    recs = [{'id': 'i', 'lib': 'l', 'title': 'The Best Horror of the Year, Vol. 4', 'authors': ['Ellen Datlow - author_editor', 'Peter Straub'], 'tags': []}]
    S.remove_role_credits(ctx, recs)
    assert recs[0]['authors'] == ['Ellen Datlow', 'Peter Straub'], recs


def test_f431_placeholder_narrators_take_audibles_cast():
    assert "elif aud_narr and meta.get('narrators') and all(name_key(n_) in NARR_CAST_PH for n_ in meta['narrators'] if n_)" in SRC
    i = SRC.index("# F431 (user decision 2026-12-03)")
    blk = SRC[i - 600:i + 1200]
    assert "abs(abs_dur - aud_data['runtime_sec']) <= 120" in blk and "if ppl_ else ['Full Cast']" in blk and "'lock_narrators' in tags" in blk
    assert "if name_key(c_) in ('fullcast', 'afullcast'): c_ = 'Full Cast'" in SRC
    assert A.NARR_CAST_PH <= A.NARR_PLACEHOLDERS and 'unknown' not in A.NARR_CAST_PH


def test_f435_own_author_as_missing_narrator():
    assert "and all(k_([n_]) & (k_(fn_) | k_(authors)) for n_ in miss_):" in SRC


def test_f436_language_of_the_authors_other_books(monkeypatch):
    monkeypatch.setitem(A.AUTHOR_LANG, ('lib', A.name_key('R.A. Salvatore')), Counter({'English': 31}))
    monkeypatch.setitem(A.AUTHOR_LANG, ('lib', A.name_key('Two Books')), Counter({'English': 2}))
    monkeypatch.setitem(A.AUTHOR_LANG, ('lib', A.name_key('Mixed')), Counter({'English': 40, 'German': 1}))
    assert A.author_language_sure('lib', ['R.A. Salvatore', 'X']) == 'English'
    assert A.author_language_sure('lib', ['Two Books']) is None and A.author_language_sure('lib', ['Mixed']) is None
    assert A.author_language_sure('lib', ['Nobody']) is None and A.author_language_sure('lib', []) is None
    assert A.author_language('lib', ['Mixed']) == 'English'  # F390's search language unchanged
    i = SRC.index('# F436 (user decision 2026-12-03)')
    blk = SRC[i:i + 1600]
    assert "'lock_language' not in tags" in blk and "abs_update(iid, key, title, {'language': al_}, meta, 'author_language')" in blk and 'rl_ != al_' in blk


def test_f437_inexact_listing_waits_for_the_narrator_query(monkeypatch):
    # Temeraire / Throne of Glass: an exact-title listing 5 min off was taken at once; the narrator query holds the file's own listing
    a = _prod('0008338922', 'Tongues of Serpents', ['Naomi Novik'], ['Simon Vance'], 40000 + 300, [{'name': 'Temeraire', 'part': '6'}])
    b = _prod('B00428AXWQ', 'Tongues of Serpents', ['Naomi Novik'], ['Simon Vance'], 40000 + 30, [{'name': 'Temeraire', 'part': '6'}])
    _search_env(monkeypatch, {'0008338922': a, 'B00428AXWQ': b}, search=lambda q: ['B00428AXWQ'] if q.get('narrator') else ['0008338922'])
    got = A.search_audible_api('Tongues of Serpents', ['Naomi Novik'], 40000, 'English', narrators=['Simon Vance'], abs_series=[{'name': 'Temeraire', 'sequence': '6'}])
    assert got == 'B00428AXWQ' and A.LAST_MATCH.get('asin') == 'B00428AXWQ', (got, dict(A.LAST_MATCH))
    assert not A.SEARCH_CTX.get('need_exact_rt')  # the nested search's setting is undone
    # no exact listing anywhere: the inexact one is taken as before
    _search_env(monkeypatch, {'0008338922': a}, search=lambda q: ['0008338922'])
    assert A.search_audible_api('Tongues of Serpents', ['Naomi Novik'], 40000, 'English', narrators=['Simon Vance'],
                                abs_series=[{'name': 'Temeraire', 'sequence': '6'}]) == '0008338922' and A.LAST_MATCH.get('asin') == '0008338922'


def test_lint_style_numbers_present():
    for f in ('F430', 'F431', 'F432', 'F433', 'F434', 'F435', 'F436', 'F437'):
        assert f in SRC or f in open(S.__file__, encoding='utf-8').read(), f
