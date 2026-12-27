"""F2685-F2689: who wrote THIS book is no role credit; the numbered sub-series against the bare umbrella; titles and writers of a comic of GraphicAudio; the release of another book in front of a text. All books are made up, but for the franchise 'Star Wars'."""
import copy, os, sys
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A, abs_series as S, ebook_meta as E, graphic_audio as G, main_fields as MF, role_proofs as RP, twin_rows as TR


# ---------------------------------------------------------------- F2685
def _item(i, title, authors, series='', lib='a', lang='English', **m):
    return {'id': i, 'libraryId': lib, 'media': {'tags': [], 'metadata': {'title': title, 'authorName': ', '.join(authors), 'authors': [{'name': a} for a in authors], 'seriesName': series, 'language': lang,
            'series': [{'name': n, 'sequence': q or None} for n, q in A.split_series_name(series)], **m}}}


@pytest.fixture
def lib(monkeypatch):
    it = {}; w = []
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'LIBRARY_IDS', ['a']); monkeypatch.setattr(A, 'EBOOK_LIBRARY_IDS', ['e']); monkeypatch.setattr(A, 'DRY_RUN', False)
    for n in ('CO_AUTHORS889', 'HC_CACHE', 'MANUAL_FIELDS', 'OVERRIDES', 'USER_DROPS'): monkeypatch.setattr(A, n, {})
    monkeypatch.setattr(E, 'items', lambda l: [i for i in it.values() if i['libraryId'] == l]); monkeypatch.setattr(E, 'full', lambda i: copy.deepcopy(it[i])); monkeypatch.setattr(E, 'lib_series_names732', lambda l: None)
    monkeypatch.setattr(E, 'left1900', lambda k, new, em, src: new); last = {}; monkeypatch.setattr(A, 'journal_last', lambda k, f: last.get((k, f)))
    def upd(i, k, t, u, old, src, **kw):
        m = it[i]['media']['metadata']; w.append((i, src, u)); last[(k, next(iter(u)))] = {'source': src, 'old': m.get(next(iter(u))), 'new': next(iter(u.values()))}; m.update(copy.deepcopy(u))
        m['seriesName'] = ', '.join(s['name'] + (f" #{s['sequence']}" if s.get('sequence') else '') for s in m['series']); m['authorName'] = ', '.join(a['name'] for a in m['authors']); return True
    monkeypatch.setattr(A, 'abs_update', upd)
    class L: pass
    L.it, L.w, L.last = it, w, last; L.add = staticmethod(lambda *a, **k: it.setdefault(a[0], _item(*a, **k))); return L


def _roles(lib, l, roles):
    S.remove_role_credits({'abs_update': A.abs_update, 'dry_run': False, 'role_proofs': RP.Proofs(A).names}, [S.record_of(l, i) for i in lib.it.values() if i['libraryId'] == l], roles); return lib.w


def test_who_stands_at_the_audiobook_or_in_a_chapter_wrote_it(lib):
    lib.add('a1', 'Forty Tales (Star Wars)', ['Ann First', 'Bea Second'])['media']['chapters'] = [{'title': t} for t in ('Opening Credits', '"Eyes" by Bea Second', '"Hunger" by Cal Third', 'Foreword by Dan Fourth', 'Illustrated by Eve Fifth')]
    lib.add('e1', 'Forty Tales', ['Ann First', 'Bea Second', 'Cal Third', 'Dan Fourth', 'Eve Fifth'], lib='e')
    _roles(lib, 'e', ['Bea Second', 'Cal Third', 'Dan Fourth', 'Eve Fifth'])
    assert [x['name'] for x in lib.it['e1']['media']['metadata']['authors']] == ['Ann First', 'Bea Second', 'Cal Third'] and len(lib.w) == 1
    lib.w.clear(); assert not _roles(lib, 'e', ['Bea Second', 'Cal Third'])


def test_the_illustrator_of_a_light_novel_still_goes(lib):
    lib.add('a1', 'Slimes, Vol. 2', ['Kiyo Writer']); lib.add('e1', 'Slimes, Vol. 2', ['Kiyo Writer', 'Beni Painter'], lib='e'); lib.add('e2', 'Another', ['Someone Else', 'Beni Painter'], lib='e')
    _roles(lib, 'e', ['Beni Painter']); assert {i for i, _, _ in lib.w} == {'e1', 'e2'}


def test_who_was_added_with_a_proof_stays(lib):
    lib.add('e1', 'Words', ['Ruth Main', 'Mary Co'], lib='e'); A.CO_AUTHORS889['e_e1'] = {'a': ['Mary Co']}; assert not _roles(lib, 'e', ['Mary Co'])
    lib.add('e2', 'Many Hands', ['Ruth Main', 'Rob Tale'], lib='e'); lib.last[('e_e2', 'authors')] = {'source': 'anthology1351', 'new': [{'name': 'Ruth Main'}, {'name': 'Rob Tale'}]}; assert not _roles(lib, 'e', ['Rob Tale'])
    lib.last.clear(); assert _roles(lib, 'e', ['Rob Tale'])


def test_an_audiobook_asks_its_own_chapters_and_no_answer_takes_nothing(lib, monkeypatch):
    b = lib.add('a1', 'Tales', ['Ann First', 'Kay River']); b['media']['chapters'] = [{'title': t} for t in ('Kickback: Kay River', 'One: P Q', 'Two: R S', 'Three: T U', 'Four: V W')]
    assert not _roles(lib, 'a', ['Kay River']); b['media']['chapters'] = [{'title': 'The Man at the Door: Kay River'}, {'title': 'Two'}]; assert _roles(lib, 'a', ['Kay River'])
    lib.w.clear(); lib.add('a2', 'Others', ['Ann First', 'Kay River']); monkeypatch.setattr(E, 'full', lambda i: 1 / 0); assert not _roles(lib, 'a', ['Kay River'])


def test_hardcover_contributor_is_no_role_in_an_anthology(monkeypatch):
    monkeypatch.setattr(A, 'ROLE_NAMES', set()); c = lambda r, n: {'contribution': r, 'author': {'name': n}}; five = [c('Contributor', f'{x} B') for x in 'VWXYZ']
    A.hc_learn_roles({'contributions': [c(None, 'A A'), *five, c('Writer', 'E E'), c('Illustrator', 'C C'), c('Translator', 'D D')]}); assert A.ROLE_NAMES == {'C C', 'D D'}
    A.ROLE_NAMES.clear(); A.hc_learn_roles({'contributions': [c('Author', 'A A'), *five[:4], c('Contributor', 'V B')]}); assert A.ROLE_NAMES == {'V B', 'W B', 'X B', 'Y B'}  # a light novel: its illustrator


# ---------------------------------------------------------------- F2686
SUB = 'Star Wars: Tales of the Forty'


def _three(lib):
    for l in 'ae':
        lib.add(f'{l}1', 'Tales of the Forty', ['Ann First'], f'{SUB} #1, Star Wars', l); lib.add(f'{l}3', 'Tales of the Forty: Third Part', ['Cal Third'], f'{SUB} #3, Star Wars', l)


def _go(lib, only=None): lib.w.clear(); TR.run(A, E, [(i['libraryId'], i) for i in lib.it.values()], False, {}, only); return [(i, [(s['name'], s['sequence']) for s in u['series']]) for i, _, u in lib.w]


def test_the_poorer_side_takes_the_row_both_ways(lib):
    _three(lib); new = [(SUB, '2'), ('Star Wars', None)]; lib.add('a2', 'Tales of the Forty: Second Part (Star Wars)', ['Bea Second'], 'Star Wars'); lib.add('e2', 'Tales of the Forty: Second Part', ['Bea Second'], f'{SUB} #2, Star Wars', 'e')
    assert _go(lib, {'e2'}) == [] and _go(lib, {'a2'}) == [('a2', new)] and _go(lib) == []
    lib.it['e2']['media']['metadata'].update(series=[{'name': 'Star Wars', 'sequence': None}], seriesName='Star Wars'); lib.last[('e_e2', 'series')] = {'source': 'ebook_twin725', 'old': [{'name': SUB, 'sequence': '2'}], 'new': [{'name': 'Star Wars'}]}
    assert _go(lib) == [('e2', new)]


def test_its_own_hardcover_record_is_enough(lib):
    _three(lib); lib.add('a2', 'Tales of the Forty: Second Part', ['Bea Second'], 'Star Wars'); hc = lambda **k: A.HC_CACHE.update({'a_a2': {'id': 1, 't': 'Tales of the Forty: Second Part', 'sp': ['star wars: tales of the forty', 2.0], **k}})
    assert _go(lib) == []; hc(t='Another Book'); assert _go(lib) == []; hc(sp=['star wars: tales of the forty', 3.0]); assert _go(lib) == []; hc(sp=['star wars: film novelizations', 2.0]); assert _go(lib) == []
    lib.it['a2']['media']['tags'] = ['lock_series']; hc(); assert _go(lib) == []; lib.it['a2']['media']['tags'] = []; assert _go(lib) == [('a2', [(SUB, '2'), ('Star Wars', None)])]


def test_who_took_it_off_on_purpose_is_not_overruled(lib):
    _three(lib); lib.add('a2', 'Tales of the Forty: Second Part', ['Bea Second'], 'Star Wars'); A.HC_CACHE['a_a2'] = {'id': 1, 't': 'Tales of the Forty: Second Part', 'sp': ['star wars: tales of the forty', 2.0]}
    lib.last[('a_a2', 'series')] = {'source': 'series_proofs1610', 'old': [{'name': SUB, 'sequence': '2'}], 'new': [{'name': 'Star Wars'}]}; assert _go(lib) == []


def test_the_bare_umbrella_is_not_copied_over_the_row(lib):
    A.HC_CACHE['e_e2'] = {'id': 1, 't': 'Second Part', 'sp': ['star wars: tales of the forty', 2.0]}; em = {'title': 'Second Part', 'series': [{'name': SUB, 'sequence': '2'}, {'name': 'Star Wars', 'sequence': None}]}; bare = [{'name': 'Star Wars', 'sequence': None}]
    k = lambda up, em=em: TR.kept(A, E, S, 'e_e2', 'a_a2', em, up)
    assert k(bare) == em['series'] and k([{'name': 'Star Wars Legends: X', 'sequence': '4'}]) == [{'name': 'Star Wars Legends: X', 'sequence': '4'}]
    assert k(bare, {'title': 'Second Part', 'series': [{'name': 'Star Wars: Other', 'sequence': '2'}]}) == bare
    am = {'title': 'Second Part', 'authors': [{'name': 'Bea Second'}], 'series': bare}; up, notes = E.twin_up1092('e', {'id': 'e2', 'media': {'tags': [], 'metadata': em}}, {**em, 'authors': [{'name': 'Bea Second'}]}, am, 'a_a2', {})
    assert 'series' not in up and any('sub-series stays' in n for n in notes)


# ---------------------------------------------------------------- F2687 / F2688
def _want(title, label, page_authors, aud_authors, tags=None, own=(), genre='Comics', series=(), folder='Mike Pen/x', text=''):
    b = {'title': title, 'authors': list(own), 'readers': [], 'genres': [], 'series': list(series), 'folder': folder.split('/')[-1], 'path': folder, 'text': '', 'sub': '', 'album': title, 'tags': tags or {}}
    h = {'kind': 'ga', 'label': label, 'part': None, 'of': 1, 'pages': [{'series': 'Dark Stable Comics', 'title': title, 'authors': list(page_authors), 'cast': [], 'genre': genre, 'text': text, 'isbn': ''}],
         'aud': [{'asin': 'B1', 'title': title + ' [Dramatized Adaptation]', 'publisher_name': 'GraphicAudio', 'narrators': [], 'authors': [{'name': a} for a in aud_authors], 'language': 'english', 'publisher_summary': '', 'series': [], 'host': 'api.audible.com'}]}
    return G.want(A, S, b, h, None, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {G.name(a): [] for a in page_authors}, 'wiki': {}})[0]


L1 = {'series': 'Living with Ghosts', 'no': None, 'title': 'A Ghost Bromance', 'part': None, 'of': 1}


def test_the_front_of_a_title_is_cut_only_for_a_series_that_is_written():
    t = 'Living with Ghosts: A Ghost Bromance'; f = lambda title, l, **k: _want(title, l, ['Mike Pen'], ['Mike Pen'], {'tagArtist': 'Mike Pen'}, ['Mike Pen'], **k)
    assert f(t, L1)['title'] == t and 'series' not in f(t, L1) and f('A Ghost Bromance', L1)['title'] == 'A Ghost Bromance'  # no source has the words in front ('Small Magics')
    v = f(t, {**L1, 'no': '1'}); assert v['title'] == 'A Ghost Bromance' and v['series'] == [{'name': 'Living with Ghosts', 'sequence': '1'}]
    assert f(t, L1, series=[('Living with Ghosts', '')])['title'] == t and f(t, L1, series=[('Living with Ghosts', '2')])['title'] == 'A Ghost Bromance'


def test_who_drew_a_comic_is_no_author():
    f = lambda pa, aa, tag, own, **k: _want('A Ghost Bromance', L1, pa, aa, {'tagArtist': tag} if tag else {}, own, **k).get('authors')
    assert f(['Mike Pen', 'Ben Brush'], ['Mike Pen'], 'Mike Pen', ['Mike Pen', 'Ben Brush']) == ['Mike Pen']                                    # the brush came from this step
    assert f(['Magdalene Vis', 'Jay Brush'], ['Magdalene Vis', 'Jay Brush'], 'Magadalene Vis', ['Magadalene Vis', 'Magdalene Vis'], folder='Magdalene Vis/x') == ['Magdalene Vis']  # the file's misspelling
    four = ['Magdalene Vis', 'Jay Brush', 'Hal Paint', 'Zak Letter']; assert f(four, four[:2], 'Magadalene Vis', four, folder='Magdalene Vis/x') == four[:1] == f(four, four[:2], 'Magadalene Vis', ['Magadalene Vis'])  # after the step had written all four
    assert f(['Mike Pen', 'Ann Pen', 'Ben Brush'], [], 'Mike Pen, Ann Pen', ['Mike Pen', 'Ann Pen']) == ['Mike Pen', 'Ann Pen']                  # two writers in the file
    assert f(['Mike Pen', 'Ben Brush'], [], 'Mike Pen, Ben Brush', ['Mike Pen', 'Ben Brush'], text='Written by Mike Pen with art by Ben Brush.') == ['Mike Pen']
    assert f(['Mike Pen', 'Ben Brush'], [], '', [], folder='x') == ['Mike Pen'] and f(['Mike Pen', 'Ben Brush'], [], 'Zoe Other', ['Zoe Other'], folder='Zoe Other/x') is None
    assert f(['Mike Pen', 'Ben Brush'], [], 'Mike Pen', ['Mike Pen', 'Zoe Other']) == ['Mike Pen', 'Zoe Other']                                  # nobody goes without a proof
    assert f(['Mike Pen', 'Ben Brush'], [], 'Mike Pen', ['Mike Pen'], genre='Horror') == ['Mike Pen', 'Ben Brush']                               # a novel by two


# ---------------------------------------------------------------- F2689
def test_the_release_of_another_book_in_front_of_a_text():
    body = "When you see your nation's flag, what do you feel? For thousands of years flags have stood for hopes and dreams. We wave them, burn them and march under their colours, and we still die for them. Nine chapters tell how the signs of nations came about, who carried them first and what they mean today."
    ad = '<b>OUT APRIL 2025! The iconic bestseller <i>Prisoners of Maps</i>, updated with brand new content since it was first published 10 years ago.</b>'
    f = lambda t: A._plain_text(A.film_lead2453(t)).strip(); assert f(f'<p>{ad}<b> When you</b>{body[8:]}</p>').startswith('When you see') and f(f'<p>{ad}</p><p>{body}</p>') == body
    own = f'<p>{ad}</p><p>{body} Prisoners of Maps shows it.</p>'; assert A.film_lead2453(own) == own                                          # the text is about that book
    plain = f'<p>OUT APRIL 2025! The new novel about a flag.</p><p>{body}</p>'; assert A.film_lead2453(plain) == plain                          # no other book named
    late = f'<p>{body}</p><p>{ad}</p>'; assert A.film_lead2453(late) == late
    assert f(f'<p>Get ready for audiobook three, League of Old, coming in January 2023, by listening to the best seller, Anton X (#1 overall).</p><p>{body}</p>') == body
    assert f(f'<p>The book was published in March 1905 by Smith. {body}</p>').startswith('The book was')


# ---------------------------------------------------------------- review of F2685 - F2689
def test_a_helper_with_the_word_writer_is_still_a_role(monkeypatch):
    def role(r): monkeypatch.setattr(A, 'ROLE_NAMES', set()); A.hc_learn_roles({'contributions': [{'contribution': None, 'author': {'name': 'A A'}}, {'contribution': r, 'author': {'name': 'X Y'}}]}); return bool(A.ROLE_NAMES)
    assert not any(role(r) for r in ('Writer', 'Co-Author', 'coauthor', 'Short Story', 'Autor', 'Contributor, Writer', 'Contributing Author'))
    assert all(role(r) for r in ('Foreword Writer', 'Writer of foreword', 'Contributor (Illustrations)', 'Contributor/Translator', 'Illustrator, Writer', 'Autor del prólogo', 'Screenwriter', 'Afterword contributor', 'Illustrator'))


def test_who_helped_with_the_book_is_not_named_as_its_writer():
    key = S.author_key; f = lambda t: bool(RP.named([t], ['Cal Third'], key))
    assert not any(f(f'{w} Cal Third') for w in ('Pictures by', 'With drawings by', 'A Note by', "Author's Note by", 'Zeichnungen von', 'Karten von', 'Herausgegeben von', 'Interior illustrations by', 'Preview: Other Book by', 'Excerpt from "Other" by', 'Commentary by', 'Annotated by', 'Lettering by', 'Epilogue by', 'Cover art by'))
    assert all(f(t) for t in ('"Hunger" by Cal Third', '“The Map” by Cal Third', '12. "A Note on Music" by Cal Third', 'The Weight of Water by Cal Third', '"Der Fund" von Cal Third'))


def test_the_audiobook_of_a_light_novel_proves_nobody(lib, monkeypatch):
    """A new light novel: Audible lists the illustrator like an author, the audiobook has him until its own steps have run."""
    monkeypatch.setattr(A, 'SIDE_CREDIT868', {}); lib.add('a1', 'Slimes, Vol. 2', ['Kiyo Writer', 'Beni Painter'], genres=['Light Novel', 'Fantasy']); lib.add('e1', 'Slimes, Vol. 2', ['Kiyo Writer', 'Beni Painter'], lib='e')
    _roles(lib, 'e', ['Beni Painter']); assert [i for i, _, _ in lib.w] == ['e1']
    lib.add('a2', 'Forty Tales', ['Ann First', 'Beni Painter']); lib.add('e2', 'Forty Tales', ['Ann First', 'Beni Painter'], lib='e'); lib.w.clear(); assert not _roles(lib, 'e', ['Beni Painter'])
    A.SIDE_CREDIT868['a_x'] = [A.name_key('Beni Painter')]; assert [i for i, _, _ in _roles(lib, 'e', ['Beni Painter'])] == ['e2']   # known as the one who draws a series


def _comic(pages, tag, own, people=None, text='', monkeypatch=None):
    t = 'Living with Ghosts: A Ghost Bromance'; b = {'title': t, 'authors': list(own), 'readers': [], 'genres': [], 'series': [], 'folder': 'x', 'path': 'x', 'text': '', 'sub': '', 'album': t, 'tags': {'tagArtist': tag} if tag else {}}
    h = {'kind': 'ga', 'label': L1, 'part': None, 'of': 1, 'pages': [{'series': 'Dark Stable Comics', 'title': t, 'authors': list(pages), 'cast': [], 'genre': 'Comics', 'text': text, 'isbn': ''}], 'aud': []}
    return G.want(A, S, b, h, None, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {G.name(a): (people or {}).get(a, []) for a in pages}, 'wiki': {}})[0].get('authors')


def test_the_one_who_drew_it_is_never_the_author():
    M, B = 'Mike Pen', 'Ben Brush'; art = {B: ['comic book artist'], M: ['American writer']}
    assert _comic([M, B], B, [B], art) == [M] == _comic([B, M], f'{B}, {M}', [B, M], art) == _comic([B, M], '', [], art)             # the file names only him, or him first, or nobody
    assert _comic([B, M], '', [], text=f'Written by {M}, art by {B}.') == [M] == _comic([M, B], f'{M}, {B}', [M, B], text=f'{M} (writer) and {B} (artist) return.')
    assert _comic([M, B], B, [B]) is None                                                                                                # nothing known of him, and the first name of the list is missing in the file: nothing is said
    assert _comic([M], M, [M], text=f'Written and illustrated by {M}.') == [M] == _comic([M, B], f'{M}, {B}', [M, B], art, f'Written and drawn by {M}, colours by {B}.')
    assert _comic([B], B, [B], art) == [B]                                                                                               # nobody else is named


def test_no_answer_about_a_comics_people_writes_nobody(monkeypatch):
    monkeypatch.setattr(G, 'artist', lambda A_, st, n: None); assert _comic(['Mike Pen', 'Ben Brush'], 'Mike Pen', ['Mike Pen']) is None


def test_the_title_does_not_go_back_and_forth():
    """F2544 writes the series without a number in the first look; in the second it stands there."""
    t = 'Living with Ghosts: A Ghost Bromance'; h = {'kind': 'ga', 'label': L1, 'part': None, 'of': 1, 'pages': [{'series': '', 'title': t, 'authors': ['Mike Pen'], 'cast': [], 'genre': 'Horror', 'text': '', 'isbn': ''}],
        'aud': [{'asin': 'B1', 'title': t, 'publisher_name': 'GraphicAudio', 'narrators': [], 'authors': [{'name': 'Mike Pen'}], 'language': 'english', 'publisher_summary': '', 'series': [{'title': 'Living with Ghosts'}], 'host': 'api.audible.com'}]}
    look = lambda title, series: G.want(A, S, {'title': title, 'authors': ['Mike Pen'], 'readers': [], 'genres': [], 'series': series, 'folder': 'x', 'path': 'x', 'text': '', 'sub': '', 'album': t, 'tags': {}}, h, None, {}, {'pages': {}, 'audible': {}, 'books': {}, 'people': {}, 'wiki': {}})[0]
    a = look(t, []); assert a['title'] == 'A Ghost Bromance' and a['series'] == [{'name': 'Living with Ghosts', 'sequence': None}]
    assert look(a['title'], [('Living with Ghosts', '')])['title'] == 'A Ghost Bromance'


def test_no_sentence_of_the_text_goes_with_the_advert():
    body = ' Nine chapters tell how the ship was lost, who carried the flag first and what the crew had to give up before the war ended and the last of them came home to a town that had forgotten them all, one after the other, in the long winter of that year.'
    for t in ('Coming March 2025. The war is over, but Ann and her ship, the <i>Dauntless</i>, are adrift in the north.', 'Coming June 2024, the thrilling sequel to <i>Fourth Wing</i> follows Violet as she returns to the college.',
              'Out April 2025: the new novel from the author of <i>Circe</i> tells of a queen who loses her crown.', 'Out in April 1912, the liner <i>Titanic</i> carried two thousand people, and Rose was one of them.',
              'Coming in July 2045: the colony ship <i>Ararat</i> will leave Earth with all who can pay.', 'Out April 2025: the bestselling <i>Dune</i>, a story of sand and spice, follows Paul.',
              'Get ready for book two, in which Ann learns that winter is coming in March and nobody is safe.', 'Get ready for book three, where the king is coming in May to claim the bride he was promised.'):
        h = f'<p>{t}{body}</p>'; assert A.film_lead2453(h) == h, t
    f = lambda t: A._plain_text(A.film_lead2453(f'<p>{t}{body}</p>')).strip()
    assert f('OUT APRIL 2025! The iconic bestseller <i>Maps</i>, updated with new content. The king is dead.').startswith('The king is dead') and f('Available from 3rd May 2026: the new novel <i>Other Maps</i>.') == body.strip()


def test_two_books_never_get_one_number(lib):
    _three(lib); lib.add('e2', 'Tales of the Forty (Part 2 of 2)', ['Ann First'], 'Star Wars', 'e'); assert _go(lib) == []                    # another piece than 'Tales of the Forty' #1
    for i, n, w in (('a7', 'Four A', 'Q Q'), ('a8', 'Four B', 'R R')):
        lib.add(i, f'Tales of the Forty: {n}', [w], 'Star Wars'); A.HC_CACHE[f'a_{i}'] = {'id': 1, 't': f'Tales of the Forty: {n}', 'sp': ['star wars: tales of the forty', 4.0]}
    assert _go(lib) == [] == _go(lib, {'a7'}); A.HC_CACHE.pop('a_a8'); assert _go(lib) == [('a7', [(SUB, '4'), ('Star Wars', None)])]
    A.HC_CACHE['a_a8'] = {'id': 1, 't': 'Tales of the Forty: Four B', 'sp': ['star wars: tales of the forty', 4.0]}; assert _go(lib) == []   # taken


def test_a_namesake_who_paints_takes_no_writer_away():
    M, B = 'Mike Pen', 'Ben Brush'
    assert _comic([M, B], M, [M], {M: ['British painter']}) == [M] == _comic([M, B], '', [], {M: ['American fashion designer']}) == _comic([M, B], f'{M}, {B}', [M, B], {B: ['Colorist']})
    assert _comic([M, B], M, [M], {M: ['comic book artist']}) is None                                                                    # he drew it, but nobody is known to have written it
