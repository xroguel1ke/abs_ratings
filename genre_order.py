"""F2457-F2459 (live sample 2, 2026-12-26): which genre stands first, and what a universe is.
  - 'Literary Fiction' (Audible files half of all fantasy there, too) or 'Thriller' in front of Epic or Urban Fantasy, LitRPG, Military Science Fiction or Space Opera goes behind those; only the order changes. It stays in front when
    Hardcover's readers name it at least as often as the fantasy / science fiction of the book (only 'Cloud Atlas'; 'The Fifth Season' has 18 votes for Fantasy and none for Literary Fiction, 'Hyperion' 23 for Science Fiction).
  - Warhammer 40,000 is Science Fiction: 'For the Emperor' stood as 'Fantasy' alone. 'Science Fiction' comes in as the first genre; 'Fantasy' may stay beside it.
  - F2637 (live sample 3): Science Fiction stands before Fantasy where the book is a Space Opera, Hard Science Fiction or Military Science Fiction (Audible names both roots, Fantasy first: 'God Emperor of Dune', 'Judas Unchained'); Military Science Fiction
    beside Epic or Military Fantasy proves nothing ('The Stiger Chronicles': Roman legions among orcs). Star Wars is Science Fiction first.
  - F2638: a mystery with 'Traditional Detectives' is no Historical Fiction: Christie wrote about her own days ('Sad Cypress'). It stays with 'Historical Mystery' beside it or when Hardcover's readers say so (3 votes).
  - F2639: the kind of book stands first that two witnesses name, Audible (it is one of the genres) and Hardcover's readers (4 votes, twice as many as for the kind that stands there): 'The Martian' was a Thriller, 'Men at Arms' a Mystery, 'Slaughterhouse-Five'
    Historical Fiction. Mystery and Thriller are one kind here. Only the order.
  - F2647: within a series the majority of the volumes decides which kind stands first (heads), else nothing changes.
One place for both libraries: abs_series.normalize_genres, rebuild_genres (without the votes) and ebook_meta.genre_pass985."""
import re

LATER = ('literaryfiction', 'thriller')
STRONG = frozenset({'epicfantasy', 'litrpg', 'militarysciencefiction', 'spaceopera', 'urbanfantasy'})  # F2502: 'Magic Strikes' (Kate Daniels)
KIND = STRONG | {'fantasy', 'sciencefiction'}
RE_40K = re.compile(r'(?i)\bwarhammer 40[., ]?(?:000|k)\b|\bhorus heresy\b')

RE_SW = re.compile(r'(?i)\bstar wars\b')

KINDS = ('fantasy', 'sciencefiction', 'horror', 'mystery', 'thriller', 'romance', 'historicalfiction', 'westerns')


def counts(votes):
    """{genre key: votes} of Hardcover's readers, the names of one genre added up."""
    from abs_series import canonical_genre, genre_key
    n = {}
    for v in votes or ():
        if not isinstance(v, (list, tuple)) or len(v) < 2: continue
        try: k = genre_key(canonical_genre(str(v[0] or '')) or str(v[0] or '')); n[k] = n.get(k, 0) + int(v[1] or 0)
        except (TypeError, ValueError): continue
    return n


def readers_first(votes, g):
    """Hardcover's readers name genre key g at least as often as every fantasy / science fiction one."""
    from abs_series import canonical_genre, genre_key
    n = {}
    for v in votes or ():
        if not isinstance(v, (list, tuple)) or len(v) < 2: continue
        try: c = int(v[1] or 0)
        except (TypeError, ValueError): continue
        k = genre_key(canonical_genre(str(v[0] or '')) or str(v[0] or '')); n[k] = max(n.get(k, 0), c)
    return n.get(g, 0) >= 3 and n[g] >= max([c for k, c in n.items() if k in KIND or 'fantasy' in k or 'sciencefiction' in k] or [0])


def eerie(ks):
    """F2648 ('The Dark Tower' 3 - 7: Thriller, Fantasy, ..., Supernatural): a thriller that Audible files under Fantasy AND under the supernatural is a fantasy book. Not 'The Island of Sheep' (Thriller, Fantasy, Espionage)."""
    return ks[0] == 'thriller' and 'fantasy' in ks and bool({'supernatural', 'paranormal', 'darkfantasy'} & set(ks))


def sums(hc, votes):
    """F2648: Hardcover's sums {'Fantasy': n, 'Science Fiction': n} with 'Dark Fantasy' counted, when the readers name no plain 'Fantasy' ('The Drawing of the Three': Science Fiction 5, Dark Fantasy 3 - its Fantasy went, the only volume of The Dark Tower)."""
    if not isinstance(hc, dict) or not votes: return hc
    n = max([c for k, c in counts(votes).items() if k.endswith('fantasy')] or [0])
    return {**hc, 'Fantasy': n} if n >= 2 and not hc.get('Fantasy') else hc


FORMS = ('adventure', 'classics', 'shortstories')  # what a book is like, not its kind


def forms3243(genres, votes=None, again=False):
    """F3243 (coordinator 2026-12-28; 'Dragonsteel Prime': Adventure, Fantasy, Epic Fantasy; 'Foundation': Classics, Science Fiction): Fantasy / Science Fiction in front of 'Adventure', 'Classics' and 'Short Stories'; an audience, 'Humorous' or 'Dystopian' between them
    does not count. A book whose own kind is another one ('Dracula': Classics, Horror, Thriller, Fantasy) keeps its order. again: 'Literary Fiction' behind the form is judged by `order`, with the readers' votes ('The Hobbit'). Only the order."""
    from abs_series import genre_key, AUDIENCE_GENRES
    g = list(genres or ()); k = lambda x: genre_key(x) if isinstance(x, str) else ''; n = next((i for i, x in enumerate(g) if k(x) not in FORMS), len(g))
    if not n or n == len(g): return g
    head, rest = g[:n], order(g[n:], votes) if again else g[n:]; i = next((i for i, x in enumerate(rest) if k(x) not in {*FORMS, *AUDIENCE_GENRES, 'childrensbooks', 'humorous', 'dystopian'}), None)
    return [rest[i], *head, *rest[:i], *rest[i + 1:]] if i is not None and k(rest[i]) in ('fantasy', 'sciencefiction') else g


def order(genres, votes=None):
    """The same genres; 'Literary Fiction' / 'Thriller' in front goes behind the fantasy / science fiction ones."""
    from abs_series import genre_key
    out = list(genres or ()); ks = [genre_key(g) if isinstance(g, str) else '' for g in out]; n = next((i for i, k in enumerate(ks) if k not in LATER), len(ks))
    if not n or readers_first(votes, ks[0]): return out
    if eerie(ks): i = ks.index('fantasy'); return [out[i]] + out[:i] + out[i + 1:]  # not 'Romance' ('Year One')
    if not STRONG & set(ks): return out
    at = max(i for i, k in enumerate(ks) if k in KIND); return out[n:at + 1] + out[:n] + out[at + 1:]


def space(genres):
    """F2637: Science Fiction before Fantasy."""
    from abs_series import genre_key
    g = list(genres or ()); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]
    if 'fantasy' not in ks or 'sciencefiction' not in ks or (f := ks.index('fantasy')) > (s := ks.index('sciencefiction')): return g
    if not ({'spaceopera', 'hardsciencefiction'} & set(ks) or 'militarysciencefiction' in ks and not {'epicfantasy', 'militaryfantasy'} & set(ks)): return g
    x = g.pop(s); g.insert(f, x); return g


def period(genres, votes=None):
    """F2638: no 'Historical Fiction' beside 'Traditional Detectives'."""
    from abs_series import genre_key
    ks = {genre_key(x) for x in genres or () if isinstance(x, str)}
    if not {'historicalfiction', 'traditionaldetectives'} <= ks or 'historicalmystery' in ks or readers_first(votes, 'historicalfiction'): return list(genres or ())
    return [x for x in genres if not (isinstance(x, str) and genre_key(x) == 'historicalfiction')]


def universe(genres, names, most=6):
    """'Science Fiction' for a book of Warhammer 40,000 or Star Wars. names: its series, title and subtitle."""
    from abs_series import genre_key, HINT_KEYS, MAIN_GENRES, AUDIENCE_GENRES
    g = list(genres or ()); sw = any(RE_SW.search(str(n or '')) for n in names or ()); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]
    if not g or not sw and not any(RE_40K.search(str(n or '')) for n in names or ()): return space(g)
    if 'sciencefiction' in ks:
        if not sw: return space(g)
        x = g.pop(ks.index('sciencefiction')); return [x, *g]
    while most and len(g) >= most: g.pop(next((i for i in range(len(g) - 1, -1, -1) if genre_key(str(g[i])) not in {*HINT_KEYS, *MAIN_GENRES, *AUDIENCE_GENRES}), len(g) - 1))
    return ['Science Fiction', *g]


def kind(genres, votes=None):
    """F2639: the kind of book both Audible and the readers name goes in front of the one that stands first."""
    from abs_series import genre_key
    g = list(genres or ()); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]; al = counts(votes); n = {k: v for k, v in al.items() if k in KINDS}
    at = next((i for i, k in enumerate(ks) if k in KINDS), None)
    if not n or at is None: return g
    top = max(n, key=lambda k: (n[k], k in KIND, k in ks and -ks.index(k) or -99)); first = ks[at]
    if top not in ks or top == first or {top, first} == {'mystery', 'thriller'} or n[top] < 4 or n[top] < 2 * n.get(first, 0): return g
    if not n.get(first) and any(v >= 2 and k.endswith(first) for k, v in al.items()): return g  # F2647: 'Dark Fantasy' and no 'Fantasy' ('The Dark Tower'): the readers do call it fantasy
    x = g.pop(ks.index(top)); g.insert(at, x); return g


OTHER_WORLD3325 = {'epicfantasy', 'highfantasy', 'militaryfantasy'}


def history3325(genres, votes=None):
    """F3325 ('The Kingdom of Liars': Historical Fiction, Fantasy, Renaissance, Epic Fantasy, Historical Fantasy, Military Fantasy): 'Historical Fiction' in front of a book that is Epic, High or Military Fantasy, a world of its own: Fantasy goes to the front. Not when Hardcover's readers name
    Historical Fiction as often as Fantasy ('The Winter King' 5 : 2, 'Between Two Fires' 6 : 5), and without such a sub-genre nothing is said ('Timekeeper', 'The Clan of the Cave Bear'), nor behind another genre ('Cloud Atlas': Literary Fiction first). No reader says Fantasy: two of the sub-genres, else a book whose votes are missing for a while would turn and turn back (review). Only the order."""
    from abs_series import genre_key
    g = list(genres or ()); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]; n = counts(votes)
    if next((k for k in ks if k not in FORMS), '') != 'historicalfiction' or 'fantasy' not in ks or len(OTHER_WORLD3325 & set(ks)) < (1 if n.get('fantasy') else 2) or n.get('historicalfiction', 0) and n['historicalfiction'] >= n.get('fantasy', 0): return g
    x = g.pop(ks.index('fantasy')); g.insert(ks.index('historicalfiction'), x); return g


RE_LN = re.compile(r'(?i)^\s*(?:j-?novel club|one peace|seven seas|cross infinite world|airship|hanashi media|yen on)\b')


def series_marks(rows):
    """F2640 ('The Great Cleric', 'Reborn to Master the Blade': 21 light novels of J-Novel Club without the genre; 'Portal to Nova Roma' 1 of 5 LitRPG volumes without it): what the volumes of a series are, all of them are.
    rows: [(id, series, volume, {genre keys}, publisher)], editions of one volume carry the same number. LitRPG: three volumes in four and at least three have it; not for light novels (there it is a matter of the single book: 'Slime').
    Light Novel: the same, or two volumes of a house that prints nothing else. A single novel from such a house proves nothing ('The Samurai and the Prisoner'). -> {'litrpg': {ids}, 'lightnovel': {ids}} without those that have it"""
    ser, out = {}, {'litrpg': set(), 'lightnovel': set()}
    for r in rows: ser.setdefault(r[1], []).append(r)
    for rs in ser.values():
        vols = {r[2] for r in rs}; has = {g: {r[2] for r in rs if g in r[3]} for g in out}; most = lambda g: len(has[g]) >= 3 and len(has[g]) >= 0.75 * len(vols)
        ln = most('lightnovel') or len({r[2] for r in rs if RE_LN.search(str(r[4] or ''))}) >= 2
        for g in (['lightnovel'] if ln else ['litrpg'] if most('litrpg') and not has['lightnovel'] else []): out[g] |= {r[0] for r in rs if g not in r[3]}
    return out


def names_of(r):
    """The names of one book of the series task."""
    return [r.get('title'), r.get('subtitle'), *((s.get('name') if isinstance(s, dict) else s) for s in r.get('series') or ())]


def _tidy(genres, names=(), votes=None, most=6):
    from abs_series import genre_key
    g = period(universe(genres, names, most), votes); ks = [genre_key(x) if isinstance(x, str) else '' for x in g]
    if ks and eerie(ks): g = order(g, votes)
    return forms3243(order(g if own_world(names) else history3325(kind(g, votes), votes), votes), votes, True)


def own_world(names): return any(RE_40K.search(str(n or '')) or RE_SW.search(str(n or '')) for n in names or ())


def head(genres):
    """The kind of book that stands first."""
    from abs_series import genre_key
    return next((k for x in genres or () if isinstance(x, str) and (k := genre_key(x)) in KINDS), '')


def heads(rows):
    """F2647 (review of package 276: 'Wolves of the Calla' became Science Fiction and 'The Wind Through the Keyhole' Horror in the middle of The Dark Tower): the kind that stands first in a series is that of most of its volumes.
    rows: [(series, volume, genres, names, votes)] of ALL books, as they would be without their series -> {series: (kind, '' = no kind has more than half of the volumes; three volumes and three quarters of them have it)}. Series with one volume here are not in it."""
    vol = {}
    for s, q, g, names, votes in rows:
        if s and g: vol.setdefault(s, {}).setdefault(q, []).append(head(_tidy(g, names, votes)))
    out = {}
    for s, v in vol.items():
        if len(v) < 2: continue
        n = {}
        for hs in v.values():
            for h in hs: n[h] = n.get(h, 0) + 1 / len(hs)
        top = max(n, key=lambda h: (n[h], h)); out[s] = (top if n[top] > len(v) / 2 else '', bool(top) and len(v) >= 3 and n[top] >= 0.75 * len(v))
    return out


def tidy(genres, names=(), votes=None, most=6, series=None):
    """series: heads()[its series], None = it has none (or one volume). A rule that would put another kind in front does so only with the series: else the kind of the series goes in front, or the order stays. A clear majority brings the odd volume along,
    when that has the kind ('The Gunslinger': Horror, Fantasy)."""
    from abs_series import genre_key
    new = _tidy(genres, names, votes, most); was, now = head(genres), head(new)
    if series is None or not was or own_world(names): return new
    series, clear = series
    if now == series or was == now and not clear: return new
    key = lambda x: genre_key(x) if isinstance(x, str) else ''; have = {key(x) for x in new}; old = {key(x) for x in genres or ()}
    out = [x for x in genres if key(x) in have] + [x for x in new if key(x) not in old]; first = series if series in have else was
    if was == now: genres = new
    if first not in have or head(out) == first: return out
    x = out.pop(next(i for i, y in enumerate(out) if key(y) == first)); out.insert(next((i for i, y in enumerate(out) if key(y) in KINDS), len(out)), x); return out
