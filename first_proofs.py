"""F1470 - F1485 (2026-12-25, 293 fresh books of the raw-import bench, the ones that were still wrong after their first run): proofs the tool already had in its hands and did not use. Pure rules, no request, no write; the
callers are abs_ratings (first_people1430), ebook_meta (tail1320, title_rules743, series_fix732, co_pass889, fixed_series_pass860, first_series_pass1323). Without a proof every function answers "nothing"."""
import re
import first_run as FR
import first_credits as FC  # F1643

_k, _q, _f, _num, _real = FR._k, FR._q, FR._f, FR._num, FR._real
_KIND1474 = {'trilogy', 'trilogie', 'duology', 'dilogie', 'tetralogy', 'tetralogie', 'quartet', 'quintet', 'cycle', 'zyklus', 'chronicles', 'chroniken', 'novels', 'books', 'romane', 'reihe', 'series', 'saga', 'serie'}
_LITTLE = {'the', 'a', 'an', 'der', 'die', 'das', 'ein', 'eine'}
_bare = lambda x: [w for w in _k(x) if w not in _LITTLE and w not in _KIND1474]


# ------------------------------------------------------------------------------------------------ people
def label_series2030(title, folder, no, series, key, held):
    """F2030 ('Ella 14 - Ella und das Abenteuer im Wald' in 'Ella/14 - ...' with the file's series 'Parvela Reihe' #21; 'Breathless Magic (Star-Crossed Book 6.5)' without any series): the file's own title and the folder of the import chain name the same
    series AND number, only the series field says something else or nothing. The title is cut in the same step and nobody could know it afterwards. A series of the file that another e-book has (held(name) > 0) stays beside it.
    A light novel in its folder without a series ('I'm the Evil Lord ...!, Vol. 7') is the same. -> the new list or None"""
    no = re.sub(r'\.0$', '', str(no or '')).lstrip('0') if '.' not in str(no or '') or str(no).endswith('.0') else str(no)
    if not no or not re.fullmatch(r'\d{0,3}(?:\.\d+)?', no) or len(key(folder)) < 4 or any(key(n) == key(folder) for n, _ in series or []): return None
    words = [w for w in re.split(r'[\W_]+', str(folder).lower()) if w]
    if words and words[-1] in ('series', 'reihe', 'saga') and len(words) > 1: words = words[:-1]
    t = re.sub(r'[’\']', "'", str(title or '').lower()); words = [re.escape(w) for w in words]
    hit = re.search(r"(?<!\w)" + r"[\W_]+".join(words) + r"(?:\W+(?:series|reihe|saga))?\W+(?:(?:book|band|buch|teil|vol|volume|bd|nr|no)\W+)?0*" + re.escape(no) + r"(?![\w]|\.\d|\s*(?:[-–—&+]|bis|to|and|und)\s*\d)", t)  # review: 'World End Book 1-3' is the omnibus
    return [(n, q) for n, q in series or [] if held(n) > 0] + [(folder, no)] if hit else None


def same_name2026(a, b):
    """F2026 review: two names of one series: only case, articles, a bracket ('(Publication Order)', '(New Series)'), a sign and the shop's words 'Series' / 'A ... Novel' differ. 'Saga', 'Cycle', 'Trilogy' are content: 'Riftwar Saga' (four books) is a part of
    'Riftwar Cycle', and its volumes 1 to 4 have the same numbers in both."""
    def k(n):
        n = re.sub(r"[®™'’`]", '', re.sub(r'\s*[\[(][^\[\]()]*[\])]', '', str(n or '').lower()))
        return [w for w in re.findall(r'[^\W_]+', n) if w not in ('the', 'a', 'an', 'der', 'die', 'das', 'series', 'serie', 'reihe', 'novel', 'novels', 'mystery', 'mysteries', 'thriller', 'thrillers')]
    return bool(k(a)) and k(a) == k(b)


def library_count2026(aud, mine, library, names, members, title):
    """F2026 ('Dragongirl': Audible has it in 'Dragonriders of Pern (New Series)' #22, 'Pern Novels [chronological order]' #8 and 'Pern Novels [publication order]' #21; the library calls that last count 'Pern'): a new book joins the library's series
    when Audible's own list of its series gives three or more of the library's volumes exactly the numbers they have here, and hardly any another, AND the two names are the same but for the shop's words (same_name2026).
    Of Audible's other series of the book one goes only when its name has the library's in it and two or more volumes here are in its list without having it: another count nobody uses here. The book's own sub-series ('The Empire Trilogy') stays.
    aud = Audible's series of the book ([{name, part, asin}]), mine = its series field, library = {series: [(ASIN, number, title)]} of the author, names = all series names of the library (lower case), members(asin) -> [(ASIN, number, title)] or None
    -> (Audible's series under the library's names, the field without Audible's other counts, the reason) or None"""
    q = lambda x: re.sub(r'\.0$', '', str(x or '').strip()); low = lambda x: str(x or '').strip().lower()
    lib = {s: b for s, b in library.items() if sum(bool(a and q(n)) for a, n, _ in b) >= 3}
    if not lib or any(low(x.get('name')) in names for x in mine or []): return None
    hits, lists = {}, {}
    def list_(x):
        if x['asin'] not in lists: lists[x['asin']] = {a: q(n) for a, n, *_ in members(x['asin']) or [] if q(n)}
        return lists[x['asin']]
    for x in aud:
        if not (q(x.get('part')) and x.get('asin')) or low(x.get('name')) in names: continue
        for s, b in lib.items():
            if not same_name2026(x.get('name'), s): continue
            both = [list_(x)[a] == q(n) for a, n, _ in b if a in list_(x) and q(n)]
            if sum(both) >= 3 and both.count(False) * 10 <= sum(both) and not any(q(n) == q(x['part']) and low(t) != low(title) for _, n, t in b): hits[s, q(x['part'])] = (x['name'], sum(both))
    if len(hits) != 1: return None
    (s, n), (was, k) = next(iter(hits.items())); here = {a for a, _, _ in lib[s] if a}
    other = lambda x: same_name2026(x.get('name'), s) or bool(x.get('asin') and re.search(r'(?<!\w)' + re.escape(low(s)) + r'(?!\w)', low(x.get('name'))) and len(here & set(list_(x))) >= 2)
    gone = {low(x.get('name')) for x in aud if low(x.get('name')) not in names and other(x)}
    return ([{'name': s, 'part': n}, *(x for x in aud if low(x.get('name')) not in gone | {low(s)})], [x for x in mine or [] if low(x.get('name')) not in gone],
            f"Audible's '{was}' #{n} is the library's '{s}': {k} volumes here have the number of that list")


def file_roles2024(authors, bare, aud, key):
    """F2024: who the file credits as translator, illustrator or for a foreword, while others stand there without a role, is no author, when Audible's list is the same people without the roles. Editors stay (F678: they are a collection's authors).
    authors = as in the file, bare = without the roles, aud = Audible's names, key = name_key -> (bare, aud) without them"""
    ro = {key(b) for a, b in zip(authors, bare) if isinstance(a, str) and re.search(r'(?i)\s[-–—]\s*(?:translat|übersetz|illustrat|foreword|afterword|introduction|vorwort|nachwort)\w*$', a)}
    ro -= {key(a) for a in authors if isinstance(a, str)}  # review: who stands there without the role, too, is an author
    if not ro or all(key(b) in ro for b in bare) or sorted(map(key, bare)) != sorted(map(key, aud)): return bare, aud
    return [x for x in bare if key(x) not in ro], [x for x in aud if key(x) not in ro]


def any_language2025(title, narrators):
    """F2025 ('Drachenhaut' by Kevin McLaughlin, 'Schwarzlicht'): one or a few words without any function word name no language, and the English stores have nothing. With a narrator to compare (author, runtime and language are checked as well) the
    German store is asked, too; 'Behind the Mask' is English. -> bool"""
    ws = re.findall(r"[a-zäöüß']+", str(title or '').lower())
    return bool(narrators) and bool(ws) and len(''.join(ws)) >= 4 and not set(ws) & {'the', 'and', 'of', 'a', 'an', 'to', 'on', 'for', 'with', 'is', 'my', 'your', 'how', 'what', 'from', 'book', 'volume', 'by', 'at', 'i', 'you', 'we', 'not', 'no'}


def parent1912(hc_name, hc_no, series):
    """F1912 ('Magic Tides & Magic Claims', 'Kate Daniels: Wilmington Years' #1-2, got the year of 'Magic Strikes', 'Kate Daniels' #3, which has our title among its alternative ones): the caller knows that only an alternative title
    fits. Hardcover's series is the main series of ours or a part of it, and its number is none of ours: another book. The same series is hc_series_check's case, also when ours has no number there.
    Review: a franchise (umbrella_series692) counts everything its own way: 'Allies' ('Star Wars Legends: Fate of the Jedi' #5) is 'Star Wars Legends' #0 there, 'The Rising Storm' ('Star Wars' #5) 'Star Wars: The High Republic' #7. -> bool"""
    try: h = float(hc_no)
    except (TypeError, ValueError): return False
    a = _k(hc_name); seen = False; wide = __import__('abs_series').umbrella_series692
    if not a or wide(str(hc_name)) or any(_k(n) == a and not re.search(r'\d', str(q or '')) for n, q in series or []): return False
    for n, q in series or []:
        b = _k(n); x, y = _k(str(n or '').split(': ')[0]), _k(str(hc_name or '').split(': ')[0]); r = [float(v) for v in re.findall(r'\d+(?:\.\d+)?', str(q or ''))]
        if not b or not r or wide(str(n)): continue
        if r[0] <= h <= r[-1]: return False
        seen = seen or a != b and (x == a or y == b)
    return seen


def reader1911(authors, narrators, folder, wrote, read, title, hc, aud=(), text=''):
    """F1911 ('Am Abend des Mordes' by 'Håkan Nesser, Dietmar Bär', read by Dietmar Bär; 23 raw imports of the journal, all right): one author too many in a new audiobook's file, and he is its reader. He goes when the author folder is
    another one of the authors who does not read here, and in the library he has written nothing else but reads at least two other books. A co-author who reads himself has written elsewhere or reads nothing else ('Stephen J. Dubner').
    Review: only somebody behind the folder's author goes, never the first name ('Gary Sinise, Marcus Brotherton', read by Sinise, in a folder of the co-writer), and nobody whom the book's text names in one breath with him ('by A and B').
    Proof (owner's check of 'The Angel of Rome': Edoardo Ballerini wrote it with Jess Walter and reads it; Audible and Hardcover both name him): hc, Hardcover's record of this very title (not 'The Angel of Rome: And Other Stories'), rated,
    names the folder's author and not him in any part of an author, and Audible's list (aud), when there is one, does not name him either. No record, no answer: he stays.
    wrote / read: name -> number of the library's books, this one is in both; text: the description. -> the authors or None"""
    if not hc or not hc.get('count') or _k(hc.get('title')) != _k(title): return None
    said = {tuple(_k(x)) for x in [*(hc.get('authors') or []), *(((c or {}).get('author') or {}).get('name') for c in hc.get('contributions') or [] if str((c or {}).get('contribution') or 'Author').lower() != 'narrator')] if x}; told = {tuple(_k(x)) for x in aud or [] if x}
    if tuple(_k(folder)) not in said: return None
    said |= told
    a = [str(x).strip() for x in authors or [] if str(x or '').strip()]; rk = {tuple(_k(x)) for x in narrators or [] if x}; f = tuple(_k(folder))
    if len(a) < 2 or not f or f in rk or f != tuple(_k(a[0])): return None
    w = ' '.join(_k(re.sub(r'<[^>]+>', ' ', str(text or '').replace('&amp;', '&')).replace('&', ' and '))); one = ' '.join(f)
    pair = lambda x: any(f' {p} {c} {q} ' in f' {w} ' for p, q in ((one, ' '.join(_k(x))), (' '.join(_k(x)), one)) for c in ('and', 'und', 'with', 'mit'))
    left = [x for x in a if not (tuple(_k(x)) in rk and wrote(x) <= 1 and read(x) >= 3 and tuple(_k(x)) not in said and not pair(x))]
    return left if len(left) < len(a) else None


def swapped1471(authors, narrators, folder, writes=lambda n: 0, reads=lambda n: 0):
    """F1471 ('The Saga of Tanya the Evil, Vol. 10' in 'Carlo Zen/': the file says author 'Erin Rieman', narrator 'Carlo Zen'): the two fields are swapped. The folder's author stands as the narrator and not as an author, whoever
    stands as the author has written nothing here, and the library knows one of the two in his real part: the folder's as an author or the other one as a reader. Journal: 13 of 13 such files were swapped.
    An author who reads his own book stands in both fields; two who write together (Ann Druyan reads, Carl Sagan is the author) have books of their own. -> (authors, narrators) or None"""
    a, n = [str(x).strip() for x in authors or [] if str(x or '').strip()], [str(x).strip() for x in narrators or [] if str(x or '').strip()]; f = _k(folder)
    if not a or len(n) != 1 or len(f) < 1 or _k(n[0]) != f or any(FR.akin1430(x, folder) for x in a) or any(writes(x) for x in a) or not (writes(folder) or any(reads(x) for x in a)): return None
    # 'Harper Audio' as the author of a book Neil Gaiman wrote and reads: a firm is no reader (people1430 has put the folder's author in), and a folder author who reads books here needs the other one known as a reader
    if any(FR.nobody1430(x, True) for x in a) or reads(folder) and not any(reads(x) for x in a): return None
    return [folder], a


# in front of a name: another deed than writing the book ('Translated by Ken Liu', 'mit einem Vorwort von ...', 'read by ...'; Hardcover credits many of them without a role), or another book's author ('for fans of ...')
_DEED1480 = re.compile(r'(?:\b(?:translat|introduc|edit|illustrat|narrat|read\b|perform|abridg|foreword|preface|afterword|adapt|u?e?bersetz|u?e?bertrag|vorwort|nachwort|einleit|einfue?hr|herausgegeben|illustriert|gelesen|gesprochen)\w*(?: \w+){0,3} (?:by|from|von)|\b(?:fans|readers) (?:of|von))(?: \w+){0,5} $')


def co_proof1480(name, sibs, desc, others):
    """F1480 ('Rama II' without Gentry Lee: 'The Garden of Rama' has both; 'Cosmic Queries' without Neil deGrasse Tyson, whom its own description names): Hardcover credits a further Author of this very book. Second proof: ONE other
    volume of its series carries him beside one of its authors (F889 wanted two), or the book's description names him in full and he has another book here. Whole stock: 23 of 23 and 76 of 76 have him; without
    either only 21 of 45. sibs: such volumes, others: his other titles here. -> bool"""
    w = _k(name); d = f" {' '.join(_k(re.sub(r'<[^>]+>', ' ', str(desc or ''))))} "
    if sibs >= 1: return True
    n = f" {' '.join(w)} "; at = [i for i in range(len(d)) if d.startswith(n, i)] if others and len(w) >= 2 else []
    return bool(at) and not any(_DEED1480.search(d[:i + 1]) for i in at)


# ------------------------------------------------------------------------------------------------ titles
def series_title1474(t, ser, folder):
    """F1474 ("The Night's Dawn Trilogy", #2 of "Night's Dawn" in '02 - The Neutronium Alchemist'): F1397's rule for a title that is the series' name and the word for its kind. From #2 on, one whole number: the omnibus
    ("The Dragon's Blade Trilogy", #1-3) is called like that itself. A folder called like the series says nothing. -> title or None"""
    f = str(folder or '').strip(); b = _bare(t)
    if not b or not _real(f) or FR._numbered(f) or not set(_k(t)) & _KIND1474 or _bare(f) == b: return None
    return f if any(_bare(n) == b and _q(q).isdigit() and int(_q(q)) >= 2 for n, q in ser) and not any(set(_bare(n)) <= set(_k(f)) for n, _ in ser) else None


def own_no1475(tail, ser, folder):
    """F1475 ('Der Herr Der Ringe. 1. Die Gefährten' -> '1. Die Gefährten'): behind the series' name stood the book's own number; the folder has the title without it. -> title"""
    m = re.match(r'^(\d{1,3})\s*(?:[.:)]|\s[-–—])\s*(\D.*)$', str(tail or '').strip())
    return m[2].strip() if m and _q(m[1]) in {_q(q) for _, q in ser} and _k(m[2]) == _k(folder) and _real(m[2]) else tail


def article1476(t, folder, hc):
    """F1476 ('Plantagenets: The Warrior Kings Who Invented England' in 'Dan Jones/The Plantagenets', Hardcover: 'The Plantagenets: The Warrior Kings and Queens Who Made England'): F1380, but the file lost the article. The
    folder and Hardcover's title have it. -> (title, subtitle) or None"""
    h, sep, tail = str(t or '').partition(': '); f = str(folder or '').strip(); fk = _k(f)
    if not sep or len(fk) < 2 or fk[0] not in _LITTLE or _k(h) != fk[1:] or _k(str(hc or '').split(': ')[0]) != fk or not _real(tail) or re.search(r'\d', tail) or FR._numbered(tail): return None
    return f, tail.strip()


def sister_sub1477(t, ser, mates):
    """F1477 ('Silverborn: The Mystery of Morrigan Crow' beside 'Wundersmith' + 'The Calling of Morrigan Crow', 'Hollowpox' + 'The Hunt for Morrigan Crow'): two other volumes of the series have the same formula as their SUBTITLE,
    and none has it behind a colon in the title (a folder name has ' - ' instead). The formula: the last two words or more, one of them a name or word of four letters. The series' own name in front is F1381's and own_title852's case.
    mates [(title, subtitle)] -> (title, subtitle) or None"""
    h, sep, tail = str(t or '').partition(': ') if ': ' in str(t or '') else str(t or '').partition(' - '); w = _k(tail); little = FR._ART | {'novel', 'roman', 'story'}
    if not sep or re.search(r': | - |\d', tail) or not _real(h) or not _real(tail) or len(w) < 3 or FR._numbered(tail) or FR._numbered(h) or any(_bare(n) == _bare(h) or not set(_bare(h)) - set(_bare(n)) for n, _ in ser): return None
    end = lambda x: next((i for i in range(min(len(w), len(x)), 0, -1) if w[-i:] == x[-i:]), 0); ok = lambda x: (i := end(_k(x))) >= 2 and len([y for y in w[-i:] if len(y) >= 4 and y not in little]) >= 1
    vols = {tuple(_k(a)) for a, s in mates if s and ': ' not in str(a) and ok(s)}
    return (h.strip(), tail.strip()) if len(vols) >= 2 and not any(': ' in str(a) and ok(str(a).split(': ', 1)[1]) for a, _ in mates) else None


_SOUND1478 = [set(x) for x in ('iy', 'ck', 'cz', 'sz', 'kq', 'fv', 'vw', 'uv')]


def misspelt1478(name, title, q):
    """F1478 ('Cryptonomicon' with the series 'Criptonomicón' #1, the Spanish edition's): the name of a single novel's 'series' is its title with one letter different, none more ('Dungeoneers' #1 of 'Dungeoneer' is a series); the caller knows that nobody else has the series. Two letters that languages
    write for one sound: 'Awakened' #1 of 'Awakener', 'Dragonborn' #1 of 'Dragonworn' are series whose next volumes are not here yet. -> bool"""
    a, b = _k(name), _k(re.split(r'\s*:\s+', str(title or ''))[0]); d = [(x, y) for x, y in zip(a, b) if x != y]
    return _q(q) in ('', '0', '1') and len(a) == len(b) and len(d) == 1 and len(d[0][0]) == len(d[0][1]) >= 7 and [set(z) for z in zip(*d[0]) if z[0] != z[1]] in [[x] for x in _SOUND1478]


def other_name1485(targets, title, series, alts=()):
    """F1485 ('Rebuild the World: Maine' got Hardcover's 'Rebuild the World: Alaska', score 0.90, and lost it again in the next run): both are '<own series>: <name>' and the names have no word in common - two volumes. Only a
    name says so: a number or label ('Book 2', 'Volume Two') is the volume check's, 'A LitRPG Adventure' a tagline. None of our titles and no alternative title of Hardcover's (or the title of the edition that was asked for by its number) may be the other's name. -> bool"""
    import abs_series as Q
    own = {' '.join(_bare(n)) for n, *_ in series or [] if n and not Q.franchise_series692(n)} - {''}; big = lambda x: {w for w in _k(x) if w not in FR._ART and len(w) > 2}
    def name(x):
        p = str(x or '').split(': '); return p[1].strip() if len(p) > 1 and ' '.join(_bare(p[0])) in own else ''
    real = lambda x: bool(x) and _real(x) and not FR._numbered(x) and not re.search(r'\d', x) and not FR.genre_like(x) and not Q.franchise_series692(x) \
        and not set(_k(x)) & {'novel', 'roman', 'edition', 'ausgabe', 'novella', 'series', 'saga', 'litrpg', 'gamelit', 'complete', 'collection', 'stories', 'chronicles', 'final'}
    h, ours = name(title), [y for x in targets or [] if (y := name(x))]
    # one of the two may hold the other further behind ('Star Wars: The High Republic: Into the Light'), our own title may stand among the targets without the series
    if str(title or '').count(': ') != 1 or not real(h) or not ours or not all(map(real, ours)) or any(big(h) & big(str(x).partition(': ')[2] or x) - set().union(*(set(o.split()) for o in own)) for x in targets if x): return False
    # one name written differently ('Defence' / 'Defense', 'Star Fall' / 'Starfall') is no other name
    if any(__import__('difflib').SequenceMatcher(None, ''.join(_k(h)), ''.join(_k(o)), autojunk=False).ratio() >= 0.75 for o in ours): return False
    return not any(_k(a) in [_k(x) for x in [*targets, *ours]] for a in alts or ())


# ------------------------------------------------------------------------------------------------ the name of a series or world in front of the title
COMMON2110 = 'in common with our title'
_BRANDS2110 = {}  # library -> (state of the listing, names)


def split2110(t):
    """'<head>: <rest>' (also ' - ', '(...)', '[...]') -> (head, rest), both '' without a rest."""
    t = re.sub(r'\s+', ' ', __import__('html').unescape(str(t or ''))).strip()
    m = re.match(r'(.{2,60}?)(?:\s*:\s+|\s+[-–—]\s+)(\S.*)$', t) or re.match(r'(.{2,60}?)\s*[(\[]([^()\[\]]{2,80})[)\]]$', t)
    return (m[1].strip(), m[2].strip()) if m else ('', '')


def library_brands2110(lib=None):
    """{name of a series in the library (words, without article and 'Series'): True}, from the listing."""
    A = FR.mod(); sig = (len(A.SERIES_BOOKS), len(A.SIB849)); at = _BRANDS2110.get(lib)
    if not at or at[0] != sig: at = _BRANDS2110[lib] = (sig, {' '.join(_bare(n)) for d in (A.SERIES_BOOKS, A.SIB849) for l, n in list(d) if lib in (None, l)} - {''})
    return at[1]


def is_brand2110(head, series=(), more=(), lib=None):
    """F2110: the words in front of the colon name a series, a world or a brand and no book: the book's own series (its whole name or two words and more / one long word of it: 'Warcraft' in 'World of Warcraft'), a series of the library, a
    franchise of the list, or (more) a head that several different hits of one search carry."""
    import abs_series as Q
    b = ' '.join(_bare(head))
    if not b: return False
    own = [' '.join(_bare(n)) for n, *_ in series or [] if n]
    return any(b == n or len(b) >= 5 and f' {b} ' in f' {n} ' for n in own) or b in library_brands2110(lib) or ' '.join(_k(head)) in Q._FRANCH810 or b in {' '.join(_bare(x)) for x in more}


def shared_heads2110(titles):
    """The heads that three or more different titles of one search answer (the caller: of our author, not in a foreign language; two are often one book with two subtitles: 'Spy the Lie', 'The Five Love Languages') carry in front of different names ('World of Warcraft: Arthas', 'World of Warcraft: Illidan')."""
    d = {}
    for t in titles:
        h, r = split2110(t)
        v = d.setdefault(' '.join(_bare(h)), [])
        if r and name2110(r) and all(apart2110(r, x) for _, x in v): v.append((h, r))
    return [v[0][0] for k, v in d.items() if k and len(v) >= 3]


_NONAME2110 = {'novel', 'novels', 'roman', 'edition', 'ausgabe', 'novella', 'series', 'serie', 'reihe', 'saga', 'litrpg', 'gamelit', 'complete', 'collection', 'collected', 'omnibus', 'boxset', 'graphic', 'comic', 'manga', 'thriller', 'krimi',
               'unabridged', 'ungekürzt', 'audiobook', 'hörbuch', 'hörspiel', 'trilogy', 'trilogie', 'trilogía', 'books', 'anniversary', 'volume', 'band', 'book', 'buch', 'teil', 'part', 'memoir', 'biography', 'history', 'geschichte', 'guide'}


# a tagline: 'How to Express Heartfelt Commitment to Your Mate', 'An Easy & Proven Way to Build Good Habits', 'A Kaiju Tale', 'Tales by Masters of Fantasy' (not 'A New Dawn', 'Tales from Jabba's Palace')
_TAGLINE2110 = re.compile(r"(?i)^(?:(?:how|why|wie|warum)\s+(?:\S+\s+){2,}\S|(?:an?|eine?|einen)\s+(?:\S+\s+){3,}\S|(?:an?|eine?)\s.*\b(?:tales?|story|journey|autobiography|life|mystery|erzählung|geschichte)\b|(?:tales|stories|essays|poems)\s+by\b|(?:\S+\s+){8,}\S)|^(?:rewrite|rewritten|revised|remastered|autobiography)$")


def name2110(x):
    """What stands behind the head is a name of its own, no number, label, kind of book or tagline."""
    return bool(x) and _real(x) and not _TAGLINE2110.search(x.strip()) and not FR._numbered(x) and not re.search(r'\d', x) and not FR.genre_like(x) and not set(_k(x)) & _NONAME2110


def _big2110(x): return {w for w in _k(x) if w not in FR._ART and len(w) > 2}


def apart2110(a, b):
    """Two names of which none is the other in another spelling or a longer form: each has a word the other lacks ('Folk & Fairy Tales of Azeroth' / 'The Shattering', 'War Crimes' / 'War of the Ancients')."""
    ratio = lambda x, y: __import__('difflib').SequenceMatcher(None, x, y, autojunk=False).ratio()
    p, q = _big2110(a), _big2110(b)
    if not p or not q or p <= q or q <= p or ratio(''.join(_k(a)), ''.join(_k(b))) >= 0.75: return False
    x, y = p - q, q - p
    return not any(ratio(i, j) >= 0.75 for i in x for j in y)


def rest2111(title, series=(), lib=None):
    """F2111: the name behind the brand ('World of Warcraft: The Shattering' -> 'The Shattering') -> (name, may the brand alone be the title: the first volume of its series) or ('', True)."""
    import abs_series as Q
    h, r = split2110(title)
    if not r or not name2110(r) or Q.franchise_series692(r) or is_brand2110(r, series) or not is_brand2110(h, series, lib=lib): return '', True
    b = ' '.join(_bare(h)); own = [_q(q) for n, q, *_ in series or [] if n and f" {b} " in f" {' '.join(_bare(n))} "]
    return r, '0' in own or '1' in own or may_be_title2110(h, series, lib) or not own and ' '.join(_k(h)) not in Q._FRANCH810 and not Q.franchise_series692(h)


def both_people2212(ours, theirs):
    """F2212: two and more authors here and Hardcover's record names every one of them as an author ('Trump' by Donald J. Trump and Tony Schwartz): it is that book and no other of his."""
    f = lambda L: {__import__('ebook_meta').surname(x) for x in L or [] if x} - {''}
    return len(f(ours)) >= 2 and f(ours) <= f(theirs)


def sole_short2212(targets, rows, plain):
    """F2212 ('Trump' by Donald J. Trump, Hardcover's 'Trump: The Art of the Deal'; 'Patton', 'Vagabond'): a main title under eight letters is taken by the search only when, among the hits by our author, ONE book alone begins with it - then the rest is its
    subtitle. Two of them ('Unlearn' and 'Unlearn: 101 Simple Truths', 'Empire: Tyrant' and 'Empire: Usurper') prove nothing. rows: [(id, Hardcover's title)] of the hits by our author; plain: title -> comparable. -> id or None"""
    ours = {plain(t) for t in targets or [] if t and ':' not in str(t)}
    fit = {i: t for i, t in rows if (h := plain(re.split(r'\s*:\s', str(t or ''))[0])) in ours and 3 <= len(h) < 8}
    if len(ours) != 1 or len({plain(t) for t in fit.values()}) != 1: return None
    t = next(iter(fit.values())); rest = re.split(r'\s*:\s', str(t), maxsplit=1)[1:]
    return next(iter(fit)) if len(fit) == 1 and rest and len(rest[0].split()) >= 3 and not re.search(r'(?i)[/;|]|\d|\b(?:book|volume|vol|part|graphic novel|edition|collection|omnibus|box(?:ed)? ?set|series|saga|trilogy|complete|teil|band|buch)\b', rest[0]) else None


def main_rest2111(titles, title, series, hc_series=''):
    """F2111: Hardcover's main title (in front of its colon) is exactly the name behind our brand: 'The Shattering: Prelude to Cataclysm' for 'World of Warcraft: The Shattering'. A name of one short word ('Arthas') needs Hardcover's series, too. The
    author, the numbers and the kind of book are the caller's checks."""
    h, x = split2110(title)
    if not x or re.search(r'[/;|]', x): return False
    for t in titles or []:
        r, h_, x_ = rest2111(t, series)[0], h, x
        if r and ' '.join(_bare(h)) == ' '.join(_bare(split2110(t)[0])): h_, x_ = split2110(x)  # 'World of Warcraft: The Shattering: Prelude to Cataclysm'
        if r and x_ and _k(r) == _k(h_) and (len(_big2110(r)) >= 2 or len(''.join(_k(r))) >= 8 or f" {' '.join(_bare(split2110(t)[0]))} " in f" {' '.join(_bare(hc_series))} "): return True
    return False


def behind2851(titles, title, series=()):
    """F2851 ('Guardians of the Galaxy: Rocket Raccoon & Groot Steal the Galaxy!' for 'Rocket Raccoon and Groot Steal the Galaxy!', title score 0.73): behind the first colon of the source's title stands our whole title, four words or more, '&' = 'and'. The caller has checked the author.
    In front stands a known franchise or the name of the book's series, and the title is no series itself: 'The Slime Diaries: That Time I Got Reincarnated as a Slime, Vol. 2', 'How to Get Married: The School of Life' are other books (5 of 33 pairs in the kept answers)."""
    import html
    n = lambda t: ' '.join(re.findall(r'[^\W_]+', re.sub(r'[\u2019\']', '', html.unescape(str(t or '')).replace('&', ' and ')).lower())); h, c, x = str(title or '').partition(':')
    if not c or len(n(x).split()) < 4 or not any(n(t) == n(x) for t in titles or [] if t): return False
    import abs_series as Q, final_check as F
    rows = {n(re.sub(r'(?i)^(?:the|der|die|das)\s+', '', str(s))) for s in series or [] if s}; h_, x_ = (n(re.sub(r'(?i)^(?:the|der|die|das)\s+', '', y.strip())) for y in (h, x))
    return not any(f' {r} ' in f' {x_} ' or f' {x_} ' in f' {r} ' for r in rows if r) and (h_ in rows or F.brand2850(h) or n(h) in Q._FRANCH810 or bool(Q.franchise_series692(h)))


def titled2110(head, lib=None):
    """A volume of the library's series <head> is called like the series ('Jane Eyre', 'The Wandering Inn')."""
    A = FR.mod(); b = ' '.join(_bare(head))
    return any(' '.join(_bare(x)) == b for D in (A.SIB849, A.SERIES_BOOKS) for (l, n), rows in list(D.items()) if lib in (None, l) and ' '.join(_bare(n)) == b for r in rows or () if isinstance(r, dict) for x in [str(r.get('title') or '')])


def may_be_title2110(head, series=(), lib=None, kept=False, world=False):
    """The words in front of the colon may be the book's own title: the first volume of the series of that name, or one word out of the name of its series that is no series itself ('Nemesis: ...' in 'Project Nemesis'). kept: also when only the
    library's series has the name, our book no number in it, and a volume there is called so ('Jane Eyre: ...').
    world: the hit has a name behind the head, too: a franchise of the list is never the title then ('Halo: The Flood' for 'Halo: The Fall of Reach' #1)."""
    import abs_series as Q
    b = ' '.join(_bare(head)); own = [(' '.join(_bare(n)), _q(q)) for n, q, *_ in series or [] if n]; own = [(n, q) for n, q in own if f' {b} ' in f' {n} ']
    if ' '.join(_k(head)) in Q._FRANCH810 or Q.franchise_series692(head): return not world and any(n == b and q in ('0', '1') for n, q in own)  # 'Star Wars: ...' #1 of a sub-series is not called 'Star Wars'
    if any(q in ('0', '1') for _, q in own): return True
    if own and ' ' not in b and all(n != b for n, _ in own) and b not in library_brands2110(lib): return True
    return kept and not any(q for _, q in own) and titled2110(head, lib)


def other_book2110(titles, title, series=(), subtitle='', alts=(), more=(), lib=None, place=(), lang=None, sure=True, kept=False):
    """F2110 ('World of Warcraft: The Shattering' got Hardcover's 'World of Warcraft: Folk & Fairy Tales of Azeroth' through the search with 'World of Warcraft' alone): the head is a brand (is_brand2110) and the hit has only that in common with us; what
    stands behind it is another name. The same
    - when the hit is called by the brand alone (sure: its title is known, not made from an address) - but the first volume is often called like its series ('Eragon', 'Legion: The Many Lives of Stephen Leeds'), and so may be a book that has the bare name among its own titles;
    - when our title has lost the brand by now ('The Shattering', English) and the hit still has our series' name in front of another name.
    Not when one of our titles or a title Hardcover lists (alts) says the hit's name, nor when both stand at the same number of the same series (place: Hardcover's; a translation has other words). kept: the match stands already (or an ASIN / ISBN brought it): what is not clear - the head may be the title itself and both rests taglines (may_be_title2110) - stays; a new match by the words of a title is not taken on it. -> reason or ''"""
    import abs_series as Q
    world = lambda x: is_brand2110(x, series) or bool(Q.franchise_series692(x)); real = lambda x: name2110(x) and not world(x); key = lambda x: ' '.join(_bare(x))
    titles = [h if r and Q.franchise_series692(r) or r and key(r) in {key(n) for n, *_ in series or [] if n} else t for t in titles or [] if t for h, r in [split2110(t)]]  # 'The Shattering (World of Warcraft)'
    ht = __import__('html').unescape(str(title or '')).strip(); h2, x = split2110(ht); rows = [split2110(t) for t in titles]
    ours = [(h, r) for h, r in rows if r and is_brand2110(h, series, more, lib)]; heads = {key(h) for h, _ in ours}
    if not x and key(ht) in heads and name2110(str(subtitle or '')): h2, x = ht, str(subtitle)
    if not ours:  # our title without the brand
        if lang != 'English' or not x or any(r for _, r in rows) or not titles or key(h2) not in {key(n) for n, *_ in series or [] if n} or not all(map(real, titles)): return ''
        heads, names = {key(h2)}, titles
    else: names = [r for _, r in ours]
    if not names or not all(map(real, names)): return ''
    bare = any(key(t) in heads for t in titles); mine = [t for t, (_, r) in zip(titles, rows) if not r and key(t) not in heads]
    nums = {(key(n), _q(q)) for n, q, *_ in series or [] if n and _q(q)}
    if any((key(n), _q(f'{float(q):g}')) in nums for n, q in place or () if n and _f(str(q)) is not None): return ''
    if any(_big2110(y) & _big2110(r) and not apart2110(r, y) for r in [*names, *mine] for a in alts or () for y in [split2110(a)[1] or a] if y): return ''
    if x and not FR.german1392(x) and (lang not in (None, '', 'English') or not lang and any(map(FR.german1392, names))): return ''  # the original's or another edition's title says nothing against a translation
    open_ = lambda k_, w_=False: any(may_be_title2110(h, series, lib, k_, w_) for h, _ in ours)
    if x:
        if key(h2) not in heads or not real(x) or not all(apart2110(r, x) for r in [*names, *mine]): return ''
        # Hardcover's own number in that series is another one than ours: clear
        if kept and open_(True, True) and not any(key(n) in heads and _f(str(q)) is not None and any(k == key(n) for k, _ in nums) for n, q in place or ()): return ''
    elif not ours or not sure or bare or key(ht) not in heads or open_(kept): return ''
    return f"'{ht}' has only '{h2 or ht}' {COMMON2110}"


# ------------------------------------------------------------------------------------------------ series beside the other volumes
def bare2161(n):
    """F2161: the name without its article in front and the shop's word behind it, for comparing only."""
    x = re.sub(r'(?i),\s*(?:the|an?)$', '', re.sub(r'\s+', ' ', str(n or '')).strip()); y = re.sub(r'(?i)^(?:the|an?)\s+|\s+(?:mystery|mysteries|novels?|thrillers?|series)$', '', x)
    return re.sub(r'[\W_]+', '', y).casefold()


RE_OWNER3588 = re.compile(r"(?i)^(.{2,40}?['’]s?)\s+(\S.*)$")


def same_row3588(y, n):
    """F3588: is y only the row n under a longer name? 'recording': an audiobook row that names its reader ('Harry Potter - Gesprochen von Rufus Beck', 'Harry Potter (Narrated by Stephen Fry)'); 'owner': somebody's name in front ("R.A. Salvatore's War of the Spider Queen"). '' = no"""
    b = bare2161(n); y = str(y or '')
    if not b or bare2161(y) == b: return ''
    if (z := __import__('ebook_meta').ebook_series_name748(y)) != y and bare2161(z) == b: return 'recording'
    return 'owner' if (m := RE_OWNER3588.match(y)) and bare2161(m[2]) == b else ''


def folder_named1860(r, ser, carry, key, umbrella, held, counted, book=lambda: None):
    """F1860 (set frisch9, 3 of 175 new e-books: 'Dragonheart' with the file's 'Pern Pass 3' #4 in 'Pern/20 - ...', 'Sailing to Sarantium' with 'Kay Historical' #4 in 'Sarantine Mosaic/01 - ...', 'The Measure of the Magic' with
    'Shannara' #10 in 'Legends of Shannara/02 - ...'): the file has the numbering of the person who made it. The folder of the import chain and Hardcover's series of this very book name the same
    series AND the same number: the book gets it. (Not always two witnesses: for a missing volume the chain takes the number from Hardcover itself; for the e-book of an audiobook it is the audiobook's.)
    Review: a series of the file goes only when no other book here has it AND Hardcover's list of this very book (book(): kept answer of hc_lists1161) has neither its name nor another series with its number - the first volume of a real
    part ('Harper Hall of Pern' #1 in 'Pern/3 - Dragonsong') looks the same (as in F1592). No list: it stays.
    Hardcover may call it otherwise when it counts four or more of the library's volumes exactly like the library ('Dragonriders of Pern'); then the library must have the folder's name already.
    Measured on the stock: folder and Hardcover agree on 3,486 books, the library has that series on all of them and the number on 3,479; of 24 series of raw files that nobody else had none is in the library today.
    New e-books only (r['hc']). -> (series, reason) or None"""
    sp, no, fs = r.get('hc'), _q(r['no']), str(r['fs'] or '').strip()
    if not r.get('fresh') or not isinstance(sp, (list, tuple)) or len(sp) < 2 or sp[1] is None or not no or not _f(no) or not key(fs) or umbrella(fs) or r.get('omni') or _q(f'{float(sp[1]):g}') != no: return None
    if any(key(n) == key(fs) for n, _ in ser): return None
    # F2161 ('Haunted Guesthouse' #2 of the file beside 'A Haunted Guesthouse Mystery' #2 of the folder): the shop's frame around the name makes no second series
    if any(bare2161(n) == bare2161(fs) != '' for n, _ in ser): return None
    names, alien, nos = {}, set(), {}
    for v in carry.values():
        for w, bs in v.items():
            for b, _ in bs:
                if w == r['w'] or b['raw']: continue
                for n, q in b['ser']:
                    if key(n) != key(fs): continue
                    if b['au'] & r['au']: names[n] = names.get(n, 0) + 1
                    else: alien.add(n)
                    nos.setdefault(n, set()).add(_q(q))
    # review: a volume by another author ('The Redemption of Time' of "The Remembrance of Earth's Past", Hardcover and the folder without 'The') takes the one name the library has, never a second spelling
    if not names and alien:
        if len(alien) > 1: return None
        names = {n: 1 for n in alien}
    y = max(sorted(names), key=names.get) if names else ''
    if key(sp[0]) != key(fs):
        if not y: return None
        yes, bad = counted(y.lower(), str(sp[0]).lower()); yes, bad = yes - {r['w']}, bad - {r['w']}
        if len(yes) < 4 or 10 * len(bad) > len(yes) + len(bad): return None
    if not y:
        if (m_ := re.fullmatch(r'(?i)(.+\w)\s+\(light novels?\)', fs)) and fs.lower() == str(sp[0]).lower(): fs = m_[1]; sp = [fs, *sp[1:]]  # F2167 ('Secrets of the Silent Witch (Light Novel)' at both): the label is no part of a name here
        if re.search(r'[_\[\](){}]', fs): return None  # a folder's way of writing it, no name
        y = fs.replace(' - ', ': ') if ': ' in str(sp[0]) else fs  # review: a folder cannot have the colon ('Star Wars - Thrawn Ascendancy')
        if y.lower() != str(sp[0]).lower() and re.search(r'[:?*"<>|/\\]| - |\.$', f'{sp[0]} {y}'): return None  # other signs it had to leave out: the name is not known
    if not names and re.fullmatch(r'(?i)' + re.escape(str(sp[0])) + r'\s+(?:book )?series', y): y = y[:len(str(sp[0]))]  # F2031 ('Nightlord Series' of the folder, Hardcover 'Nightlord')
    # F3588 ('Harry Potter und der Feuerkelch', 'Resurrection'): the folder has the audiobook's row, which names its reader or its owner. An e-book never gets the reader's beside its own; the owner's is the library's name of the very row the file has, not a second one
    twice = [(n, q, w) for n, q in ser if (w := same_row3588(y, n))]
    if any(w == 'recording' for *_, w in twice): return None
    if umbrella(y) or held(y, no, r): return None
    if nos.get(y) == {''}: no = ''  # review: a series that stands without numbers here ('The Cosmere') gets none
    if own := [n for n, q, w in twice if w == 'owner' and _q(q) in ('', no)]: return [(y, no) if n == own[0] else (n, q) for n, q in ser if n not in own[1:]], f"'{own[0]}' -> '{y}' (the library's name of the row: the folder and Hardcover)"
    off = [(n, _q(q)) for n, q in ser if not any(w != r['w'] for w in carry.get(n.lower()) or ())]; l = book() if off else None
    off = [n for n, q in off if l and l[1] and not any(set(key(n)) <= set(key(m)) or key(m) and set(key(m)) <= set(key(n)) and key(m) not in (key(fs), key(sp[0])) or q and _q(p) == q and q != no for m, p in l[1])]
    return [(n, q) for n, q in ser if n not in off] + [(y, no)], f"+ '{y}'{no and ' #' + no} (the folder and Hardcover{f', the file' + chr(39) + 's ' + ', '.join(off) + ' goes' if off else ''})"


def more_series(rows, plan, facts=lambda k: {}, lists=None, umbrella=lambda n: False):
    """What first_run.series_plan leaves (rows: its rows after it ran, 'w' = the work; plan: its answer {key: (series, reason)}). facts(key): Hardcover's short facts ('id', 'sp' = [series, number]), lists(ids) -> {id: (title, [(series, number)])}:
    every series Hardcover has for the books, asked only for F1482. No number is given that another book of the series holds; a book whose own first run is not over proves nothing.
    F1473 ('Insurrection' by Thomas M. Reid: 'War of the Spider Queen' #2 in the folder "R.A. Salvatore's War of the Spider Queen", whose other volumes have that name, each by another author): the name with its owner in front.
    F1643 (new books): the same for a name the file has cut ('War of the Spider' #5), when no other book here is called that.
    F1472 ('Straken', #20 of 'Shannara', in 'High Druid of Shannara/03 - ...'): every other volume of the folder has the folder's series, each with its folder's number: the number is that of this folder.
    New books only ('fresh'): 'The Lord of the Rings' and 'Collected Joe Abercrombie' in '01 - ...' stand without a number on purpose. A number the book's own series has already is no second one ('Amplitude', 'Dimension Space' #3 in
    'Multiverse Space/03 - ...'). A series of its own that stands without its number ('Amplitude' again): the folder's may be that one's.
    Two books in one folder with the same number, or one that holds two volumes ('Titan and Greymane'): none. Taking the number off each volume of the stock: 6,696 came back right, none wrong.
    F1481 ('Dragondrums', #3 of 'Harper Hall of Pern', without 'Pern' #6: 1 - 2 - 3 are 3 - 4 - 6 there, no distance holds, F1324): all other volumes of its series are in the wider one, and Hardcover gives the number - its list
    ('Dragonriders of Pern') counts four or more of the library's volumes exactly as the library does and at most one in ten differently.
    F1482 ("On Blue's Waters" without 'Solar Cycle'): all other volumes of its series carry an UNNUMBERED wider series and Hardcover's list of this very book names it. Without Hardcover nothing ('The Frugal Wizard's Handbook' is no
    Cosmere book though all other 'Secret Projects' are). -> {key: (new series, reason)}, plan included"""
    carry, dirs, out, ask = {}, {}, dict(plan), {}
    for r in rows:
        for n, q in r['ser']: carry.setdefault(n.lower(), {}).setdefault(r['w'], []).append((r, _q(q)))
        if r['dir']: dirs.setdefault(r['dir'], {}).setdefault(r['w'], []).append(r)
    key = lambda n: [w for w in FR._w(re.sub(r'\s*\([^()]*\)\s*$', '', str(n))) if w not in FR._ART and w not in ('series', 'saga', 'reihe', 'light', 'novel')]
    ripe = lambda d, r, f=lambda x: x: {w: v for w, v in d.items() if w != r['w'] and any(not f(x)['raw'] for x in v)}
    others = lambda n, r: ripe(carry.get(n.lower()) or {}, r, lambda x: x[0]); no_of = lambda b, n: next((_q(q) for m, q in b['ser'] if m.lower() == n.lower()), None)
    # series_plan makes one work of two books with the same folder and number (audiobook and e-book); within ONE library those are two books: 'The Maid's War' in '03 - ' beside 'Poisonwell' #3
    twin = lambda b, r: b['k'] != r['k'] and b['k'].split('_')[0] == r['k'].split('_')[0] and b['t'] != r['t']
    held = lambda n, q, r: any(p == q and (w != r['w'] or twin(b, r)) for w, v in (carry.get(n.lower()) or {}).items() for b, p in v); lang = lambda a, b: not a['la'] or not b['la'] or a['la'] == b['la']
    def several(r, y, no):
        """'Titan and Greymane' (#1-2 in '01 - ...'): the title joins two names, and one of them is another volume here, or the folder goes on with the number after the next."""
        ws = r['t'].split()
        if not r.get('two'): return False
        if any(q != no and b['t'] and b['t'] != r['t'] and set(b['t'].split()) - FR._ART <= set(ws) and not set(b['t'].split()) - FR._ART <= set(key(y)) for v in (carry.get(y.lower()) or {}).values() for b, q in v): return True
        ns = {_f(b['no']) for v in dirs[r['dir']].values() for b in v if b['k'].split('_')[0] == r['k'].split('_')[0] and b['no']} - {None}
        return _f(no) + 1 not in ns and _f(no) + 2 in ns
    owner = lambda y, x: bool((m := re.match(r"(?i)^(.{2,40}?['’]s?)\s+(\S.*)$", str(y))) and key(m[2]) and key(m[2]) == key(x) != key(y)); counts = {}

    def counted(u, h):
        """How Hardcover's series h counts the library's volumes of u: (the same number, another number) in works."""
        if (u, h) not in counts:
            yes, no = set(), set()
            for w, v in (carry.get(u) or {}).items():
                for b, q in v:
                    sp = (facts(b['k']) or {}).get('sp')
                    if q and isinstance(sp, (list, tuple)) and len(sp) > 1 and sp[1] is not None and str(sp[0]).lower() == h and not b['raw']: (yes if _q(f'{float(sp[1]):g}') == q else no).add(w)
            counts[u, h] = (yes, no - yes)
        return counts[u, h]
    for r in rows:
        ser, why = [(n, str(q or '')) for n, q in (plan[r['k']][0] if r['k'] in plan else r['ser'])], []
        if r['fix'] and not ser and r['au'] and not r.get('rg') and r['au'] & set(FR._w(r['dir'].split('/')[0])) and (x := folder_named1860(r, ser, carry, key, umbrella, held, counted)):
            # F2081 ('The Hunter' in 'Victor the Assassin/01 - ...', Hardcover: Victor the Assassin #1; 12 of 133 foreign e-books): a new book without ANY series was left out here - the folder and Hardcover's entry of this very book (title and
            # author checked) name the same series and number. Stock: both agree on 1,903 e-books, 1,902 have that series, 1,897 with that number
            out[r['k']] = x; continue
        # review of F2080 ('Deutsche Geschichte - Ein Versuch' of the folder, taken over with the file's title before Hardcover was asked; bench probe3): a folder cannot hold a colon, Hardcover's series of this very book is the same name with it. No other book here has the folder's form
        if r['fix'] and r.get('fresh') and isinstance(sp_ := r.get('hc'), (list, tuple)) and sp_ and (i_ := next((i for i, (n, _) in enumerate(ser) if ' - ' in n and n == str(r['fs'] or '').strip() and n.replace(' - ', ': ').lower() == str(sp_[0]).lower()), None)) is not None and not others(ser[i_][0], r):
            why.append(f"'{ser[i_][0]}' -> '{ser[i_][0].replace(' - ', ': ')}' (Hardcover's sign, no folder can have it)"); ser[i_] = (ser[i_][0].replace(' - ', ': '), ser[i_][1])
        if not r['fix'] or not ser or not r['au'] or r.get('rg') or any(umbrella(n) for n, _ in ser):
            if why: out[r['k']] = (ser, '; '.join([*([plan[r['k']][1]] if r['k'] in plan else []), *why]))
            continue
        if x := folder_named1860(r, ser, carry, key, umbrella, held, counted, lambda: (lists([int(i_)]) or {}).get(int(i_)) if lists and str(i_ := (facts(r['k']) or {}).get('id') or '').isdigit() else None): ser, w_ = x; why.append(w_)
        have = lambda n: next((i for i, (m, _) in enumerate(ser) if m.lower() == n.lower()), None); no = _q(r['no'])
        mates = [b for v in ripe(dirs.get(r['dir']) or {}, r).values() for b in v if not b['raw']] if r['dir'] else []
        ys = {n.lower(): n for b in mates for n, _ in b['ser'] if key(n) and key(n) == key(r['fs']) and not umbrella(n)}
        if len({b['w'] for b in mates}) >= 2 and len(ys) == 1 and no and _f(no) and all(no_of(b, y_ := next(iter(ys))) and lang(b, r) for b in mates):
            y = ys[y_]; i = have(y); free = not held(y, no, r) and not any(twin(b, r) and _q(b['no']) == no for b in (dirs[r['dir']].get(r['w']) or []))
            j = next((j for j, (x, q) in enumerate(ser) if _q(q) == no and (owner(y, x) or r.get('fresh') and FC.cut_name1643(x, y) and not any(w != r['w'] for w in carry.get(x.lower()) or ())) and not others(x, r)), None)
            if i is None and j is not None and free: why.append(f"'{ser[j][0]}' -> '{y}' (the name of every other volume in the folder)"); ser[j] = (y, no)
            elif free and r.get('fresh') and key(r['t']) != key(y) and not r.get('omni') and not several(r, y, no) and not any(_q(q) == no for _, q in ser) and not (isinstance(sp := (facts(r['k']) or {}).get('sp'), (list, tuple)) and len(sp) > 1 and sp[1] is not None and key(sp[0]) == key(y) and _q(f'{float(sp[1]):g}') != no) \
                    and (i is not None and not _q(ser[i][1]) or i is None and all(_q(q) for _, q in ser) and all(b['au'] & r['au'] for b in mates) and not any(set(key(y)) <= set(key(n)) and not others(n, r) for n, _ in ser)) \
                    and all(no_of(b, y) == _q(b['no']) for b in mates):
                if i is None: ser.append((y, no))
                else: ser[i] = (ser[i][0], no)
                why.append(f"'{y}' #{no} (the folder's number, as on every other volume in it)")
        for s, qs in list(ser):
            os_ = others(s, r)
            if len(os_) < 2 or not any(b['au'] & r['au'] for v in os_.values() for b, _ in v) or not any(lang(b, r) for v in os_.values() for b, _ in v): continue
            for u in sorted(set.intersection(*({n.lower() for b, _ in v for n, _ in b['ser']} for v in os_.values())) - {s.lower()}):
                i = have(u); name = next(n for v in os_.values() for b, _ in v for n, _ in b['ser'] if n.lower() == u)
                if i is not None and _q(ser[i][1]) or umbrella(name) or key(name) == key(s) or not set(others(name, r)) - set(os_): continue
                nos = {no_of(b, u) for v in os_.values() for b, _ in v} - {None}; f = facts(r['k']) or {}; sp = f.get('sp')
                if '' not in nos:
                    if not isinstance(sp, (list, tuple)) or len(sp) < 2 or sp[1] is None or key(sp[0]) == key(s) or _f(f'{float(sp[1]):g}') in (None, 0.0): continue
                    p = f'{float(sp[1]):g}'; yes, bad = counted(u, str(sp[0]).lower()); yes, bad = yes - {r['w']}, bad - {r['w']}
                    if len(yes) < 4 or 10 * len(bad) > len(yes) + len(bad) or held(u, p, r): continue
                    if i is None: ser.append((name, p))
                    else: ser[i] = (ser[i][0], p)
                    why.append(f"+ '{name}' #{p} (every other volume of '{s}'; Hardcover's number, it counts {len(yes)} volumes here the same way)")
                elif nos == {''} and i is None and lists and str(f.get('id') or '').isdigit(): ask[r['k']] = (r, s, name, int(f['id']))
        if why: out[r['k']] = (ser, '; '.join([*([plan[r['k']][1]] if r['k'] in plan else []), *why]))
    got = lists(sorted({x[3] for x in ask.values()})) if ask else {}
    for k, (r, s, u, h) in ask.items():
        if any(key(n) == key(u) for n, _ in (got.get(h) or ('', ()))[1]):
            ser = [(n, str(q or '')) for n, q in (out[k][0] if k in out else r['ser'])] + [(u, '')]
            out[k] = (ser, '; '.join([*([out[k][1]] if k in out else []), f"+ '{u}' (every other volume of '{s}', and Hardcover's list of this book)"]))
    return out


# ------------------------------------------------------------------------------------------------ F2590 - F2609: a title that names no book
_FORM2595 = {'hörbuch', 'hörspiel', 'hörspiele', 'hörbücher', 'hörspielserie', 'audiobook', 'audiobooks', 'audio', 'ebook', 'folge', 'lesung', 'ungekürzt', 'unabridged', 'reihe', 'series', 'serie'}
RE_NO2590 = re.compile(r'(?i)(?:\d{1,3}(?:\.\d+)?|[ivx]{1,5}|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|first|second|third|fourth|fifth|sixth|eins|zwei|drei|vier|fünf|sechs|sieben|acht|neun|zehn)')
_VOL2590 = {'volume', 'volumes', 'vol', 'vols', 'book', 'band', 'bd', 'buch', 'teil', 'part', 'folge', 'episode', 'nr', 'no', 'number'}
_WORDNO2590 = {w: str(i) for i, w in enumerate('one two three four five six seven eight nine ten eleven twelve'.split(), 1)} | {w: str(i) for i, w in enumerate('eins zwei drei vier fünf sechs sieben acht neun zehn'.split(), 1)} \
    | {w: str(i) for i, w in enumerate('first second third fourth fifth sixth'.split(), 1)} | {w: str(i) for i, w in enumerate('i ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi xvii xviii xix xx'.split(), 1)}
# a line about the book, no name of it
RE_LINE2590 = re.compile(r"(?i)^(?:an?|ein|eine|einer|eines|includes?|including|contains?|with|mit|from|by|von|as|based|basierend|for|für|how|why|wie|warum|book|band|buch|teil|volumes?|vol|part|folge|the (?:complete|novel|story|official|epic|first|second|third|final|\w+ (?:book|novel|volume|instal\w+))|der (?:\w+ )?(?:roman|band|teil|fall)|die (?:komplette|ganze|geschichte))\b"
                         r"|\b(?:novels?|novellas?|noveli[sz]ation|roman|romane|romance|romantasy|thrillers?|krimi|krimis|myster(?:y|ies)|\w*fantasy|horror|sci-?fi|science[ -]fiction|litrpg|realrpg|gamelit|isekai|xianxia|wuxia|cultivation|progression|boys[ -]love|series|serie|reihe|saga|trilogy|trilogie|omnibus|box(?:ed)?[ -]?set|collection|collected|sammlung|sammelband|gesamtausgabe|edition|ausgabe|audiobook|hörbuch|hörspiel|hörbuchfassung|dramati[sz]ed|adaptation|unabridged|ungekürzt|bestsell\w*|cosy|cozy|light novel|manga|comics?|graphic|retelling|sequel|prequel|conclusion|finale|bonus|preview|erz\w+ von|told by)\b(?!\s+(?:of|des|der)\b)|[.!?…]\s+\S")


def _w2590(x): return re.findall(r"[^\W_]+(?:\.\d+)?", re.sub(r"['’`´]", '', str(x or '')).casefold().replace('ß', 'ss'))
def _n2590(w): return _WORDNO2590.get(w) or (re.sub(r'^0+(?=\d)|\.0$', '', w) if w[:1].isdigit() else '')


def says_no_book2590(title, names, franchises=()):
    """F2590 (owner's sample: 'Das Lied von Eis und Feuer 4', 'Nancy Drew 55', 'Doctor Who', 'The Princess Diaries, Volume I'): the title says no more than the series row: words of one series' name in their order, a volume word, a number; or it is the bare
    name of a franchise. That may be right (volume 1 is called like its series, 'Heretical Fishing 4'): the question is only whether a witness has more. -> (True, the number in the title or '') or None"""
    w = _w2590(title); no = [x for x in w if RE_NO2590.fullmatch(x)]
    if ' '.join(w) in franchises: return True, ''
    for n in names or ():
        s = _w2590(n); own = [x for x in w if x not in _LITTLE]; i = iter(x for x in s if x not in _LITTLE); left = []
        rest = list(i); at = 0
        for x in own:
            if x in rest[at:]: at = rest.index(x, at) + 1
            else: left.append(x)
        if at and all(x in _VOL2590 or RE_NO2590.fullmatch(x) for x in left) and (at == len(rest) or len(own) - len(left) >= 2):
            q = [_n2590(x) for x in left if RE_NO2590.fullmatch(x)]
            if len(q) < 2: return True, q[0] if q else ''
    return None


def real_title2590(title, series, sources, franchises=(), real=lambda x: True):
    """F2590: `title` says no more than the series row, and a witness' whole title (sources: Hardcover's, Audible's, the one that stood here) has the book's own name behind just that label: 'Nancy Drew 55: Mystery of Crocodile Island', 'Doctor Who: Technophobia'
    (a franchise is no series: its title stays whole), 'The Princess Diaries, Volume I: The Princess Diaries' (volume 1 has the series' name). The label in front has to carry the book's own number, a line about the book ('A Cozy Guide ...', 'Ein Fall für ...') is no
    name. A name said twice is said once. series [(name, number)] -> the title or None"""
    names = [n for n, _ in series or () if n]; own = {_num(q) for _, q in series or () if q}; is_ = says_no_book2590(title, names, franchises)
    if not is_: return None
    for s in sources or ():
        s0 = re.sub(r'\s+', ' ', str(s or '')).strip()
        if re.search(r'(?i)\(light novel\)', s0): continue  # its volumes are called 'Title, Vol. N'
        p = [x.strip() for x in re.split(r'\s*:\s+|\s+[-–—|]\s+', s0) if x.strip()]; n0 = len(p)
        p = [x for i, x in enumerate(p) if not i or _w2590(x) != _w2590(p[i - 1])]
        if len(p) < 2: continue
        rest = ': '.join(p[1:]); head = ' '.join(_w2590(p[0]))
        if RE_LINE2590.search(rest) or len(rest) > 90: continue
        if head in franchises:
            if ' '.join(_w2590(title)) == head and real(rest) and not says_no_book2590(rest, names): return s0 if len(p) == n0 else f'{p[0]}: {rest}'
            continue
        lab = says_no_book2590(p[0], names)
        # an omnibus ('Guardians of the Flame: To Home and Ehvenor' #6-7): a part of the row that does not begin with volume 1 must not be called like the whole row; 'The Space Trilogy' #1-3 is the name of that edition
        if lab and not lab[1] and not is_[1] and any(re.fullmatch(r'(?!0*1\D|0\D)\d[\d.]*\s*[-–]\s*\d[\d.]*', str(q or '').strip()) for _, q in series) and real(rest) and not says_no_book2590(rest, names) and not re.search(r'\d|(?i:\b(?:stories|tales|geschichten)\b)', rest): return rest
        if not lab or not lab[1] or own and lab[1] not in own or is_[1] and lab[1] != is_[1]: continue
        if any(_w2590(rest) == _w2590(n) for n in names): return rest if lab[1] == '1' and is_[1] else None
        if len(p) == 2 and real(rest) and not says_no_book2590(rest, names) and not re.search(r'\d', rest): return rest
    return None


def raw_rest2592(title, source):
    """F2592 ('Foundation / Foundation and Empire / ... / I, Robot tfw-3-6'): the title is a source's whole title and one raw word behind it: letters and digits tied by '-' or '_', no label of a volume, nothing a reader could read. -> the source's title or None"""
    t, s = (re.sub(r'\s+', ' ', str(x or '')).strip() for x in (title, source)); m = re.fullmatch(r'(.+\S)[\s_]+[\[(]?([a-z]{2,6}(?:[-_]\d+)+)[\])]?', t)  # small letters: 'Crime Scene K-9', 'I Am C-3PO', '... (2-in-1)' are titles
    if not m or len(_w2590(s)) < 2 or _w2590(m[1]) != _w2590(s) or _w2590(m[2])[0] in _VOL2590: return None
    return s


_RANGE2593 = re.compile(r'(?i)(.+?)\s*[,:–-]?\s*\(?(?:#|books?|volumes?|vols?\.?|b(?:ä|ae)nde|band|bd\.?|teile?|parts?)\s*#?\s*(\d{1,3})\s*[-–]\s*(\d{1,3})\)?')


def range_title2593(title, series, sources=(), real=lambda x: True):
    """F2593 ('The Murderbot Diaries #1-4', 'The Witcher Vol. 1-5'): the title of an omnibus is the series' name and the range its row has already. The edition's own name, when a source has one ('The Saga of the Witcher'), else the name alone; the range stays in
    the series row. 'Artemis Fowl Boxed Set: Books 1-5' has a name of its own. -> the title or None"""
    t = re.sub(r'\s+', ' ', str(title or '')).strip(); m = _RANGE2593.fullmatch(t)
    if not m: return None
    q = f'{int(m[2])}-{int(m[3])}'; own = [n for n, x in series or () if re.sub(r'\s*[-–]\s*', '-', str(x or '').strip()) == q and _w2590(re.sub(r'(?i)^(?:the|die|der|das)\s+', '', n)) == _w2590(re.sub(r'(?i)^(?:the|die|der|das)\s+', '', m[1]))]
    if not own: return None
    for s in sources or ():
        s = re.sub(r'\s+', ' ', str(s or '')).strip()
        # review: it has to carry the row's name ('The Saga of the Witcher'); 'Blood of Elves' is its first volume, found by the omnibus' ISBN
        if s and not re.search(r'\d', s) and {w for w in _w2590(s) if w not in _LITTLE and len(w) > 2} & {w for w in _w2590(m[1]) if w not in _LITTLE} and not says_no_book2590(s, [n for n, _ in series]) and real(s) and not RE_LINE2590.search(s): return s
    return m[1].strip()


def line_title2591(title, series, prods, key=lambda x: ' '.join(_w2590(x))):
    """F2591 ('Das Lied von Eis und Feuer 4'; Audible: 'Das Lied von Eis und Feuer 04 | Die Saat des goldenen Löwen'): the title says no more than the series row, and Audible's line below that very title is the volume's name. A line alone may be an advert
    ('Eine Cosy-Krimi-Novelle ...'); what differs from volume to volume names the volume: two or more other volumes of the row are called 'label N' as well, each with a line of its own. prods: the author's products in Audible's answer. -> title or None"""
    names = [n for n, _ in series or () if n]; is_ = says_no_book2590(title, names); lines, own = {}, set()
    if not is_ or not is_[1] or re.search(r'(?i)\bvol(?:ume)?\b', str(title)): return None  # 'Overlord, Vol. 4', 'Black Summoner: Volume 9': the light novels' form
    for p in prods or ():
        t, l = str(p.get('title') or ''), re.sub(r'[\s–—:-]+$', '', re.sub(r'\s+', ' ', str(p.get('subtitle') or '')).strip()); x = says_no_book2590(t, names)
        if not x or not x[1] or not l: continue
        lines.setdefault(x[1], set()).add(key(l))
        if x[1] == is_[1]: own.add(l)
    said = own and {key(l) for l in own}
    if not said or len(said) != 1 or sum(1 for q, v in lines.items() if q != is_[1] and not v & said and not any(RE_LINE2590.search(y) for y in v)) < 2 or any(v & said for q, v in lines.items() if q != is_[1]): return None
    l = max(sorted(own), key=lambda x: sum(c.isupper() for c in x))
    return None if len(l.split()) > 8 or re.search(r'\d', l) or RE_LINE2590.search(l) or says_no_book2590(l, names) or 3 * sum(any(RE_LINE2590.search(y) for y in v) for v in lines.values()) > len(lines) else l  # one of ten may look like an advert ('Ein Tanz mit Drachen')


def label_sub2595(sub, series):
    """F2595 ('Zickia-Alarm!' with 'Bibi Blocksberg Hörbuch'): the subtitle is the name of the book's own series and the kind of the shelf."""
    s = _w2590(sub); c = lambda x: [w for w in x if w not in _FORM2595]
    return bool(s) and len(c(s)) < len(s) and any(c(_w2590(n)) and [w for w in c(s) if w not in _LITTLE] == [w for w in c(_w2590(n)) if w not in _LITTLE] for n in series or ())
