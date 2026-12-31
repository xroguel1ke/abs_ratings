"""F1320 - F1326, F1380 - F1404, F1410 - F1420: a new book is right after its FIRST run (raw-import bench 2026-12-24: 740 books of the library as ABS showed them right after the
import, or with nothing but their folder name). Pure functions; the callers are abs_ratings, abs_series and ebook_meta. Without a proof every
function answers "nothing to change"."""
import functools, re

A = None
_DONE = None  # F1321: the books that were finished before this run
_HIST = {}  # F1323: the same, but as it stands now (the run writes into it)


def start(mod, history):
    global A, _DONE, _HIST
    A = mod; _HIST = history if history is not None else {}; _DONE = frozenset(k for k in history or () if k not in mod.NEW_PENDING)


def mod():
    """abs_ratings for the functions its book step calls directly: neither start() here nor the e-book task (ebook_meta.A) need have run before."""
    import sys; return A or next(m for n in ('abs_ratings', '__main__') if (m := sys.modules.get(n)) is not None and hasattr(m, 'HC_CACHE'))


class Names(set):
    """F1321: the lower-case series names of one listed book (FOLDER_SERIES), with its key and the time it was added."""
    def __init__(self, names, key='', added=0.0): super().__init__(names); self.key, self.added = key, added


def unfinished(s):
    """F1321 (raw-import bench 2026-12-24: 'Ile-Rien' #3, #4 and #5 imported together lost the folder's series, because the volume beside them still stood
    there with ABS's own 'Fall of Ile-Rien' only): a book whose first run is not over is no witness for what its folder's volumes carry."""
    import time
    return bool(_DONE is not None and getattr(s, 'key', '') and s.key not in _DONE and s.added and time.time() - s.added <= A.NEW_BOOK_DAYS * 86400)


def raw_now(key, added_ms):
    """F1323 review: a new audiobook whose first run is not over at this moment (left out of a quick run, stopped, not found). Its series is what ABS read off the folder: several of
    them must not prove each other's."""
    import time
    a = float(added_ms or 0) / 1000
    return bool(_DONE is not None and a and time.time() - a <= A.NEW_BOOK_DAYS * 86400 and (key not in _HIST or key in A.NEW_PENDING))


def folder_sets(mod, lib, item_data):
    """F1321 review: the series names of the FINISHED other books in this book's series folder (FOLDER_SERIES)."""
    p = [x.strip().lower() for x in str((item_data or {}).get('relPath') or '').replace('\\', '/').split('/') if x.strip()][:-1]
    return [s for s in mod.FOLDER_SERIES.get((lib, '/'.join(p))) or [] if not unfinished(s) and getattr(s, 'key', '') != f"{lib}_{(item_data or {}).get('id')}"]


def own_count(folder_ser, folder_no, others, sets=()):
    """F1321: the folder's series counts for itself - its number is the 'NN - ' of the book folder and Audible's series has another one ('Ile-Rien' #3 in
    'Ile-Rien/03 - The Wizard Hunters', Audible 'Fall of Ile-Rien' #1). The same number in both ('Camp Half-Blood Chronicles' #3 beside 'Percy Jackson' #3)
    says nothing: there the other volumes decide as before. Review: two or more finished volumes of the folder that carry Audible's series and none that carries the folder's
    ('Camp Half-Blood Chronicles/07' beside two 'Heroes of Olympus' only) - the user's rule of 2026-11-22 stands."""
    fs, au_ = str((folder_ser or {}).get('name') or '').strip().lower(), {str((x or {}).get('name') or '').strip().lower() for x in others or []} - {str((folder_ser or {}).get('name') or '').strip().lower()}
    if not any(fs in s for s in sets) and sum(bool(s & au_) for s in sets) >= 2: return False
    n = lambda x: re.sub(r'^0+(?=\d)', '', str((x or {}).get('sequence') or '').strip()); q = n(folder_ser); o = {n(x) for x in others or [] if x is not folder_ser and x.get('name') != folder_ser.get('name')} - {''}
    return bool(q and folder_no and q == re.sub(r'^0+(?=\d)', '', str(folder_no)) and o and q not in o)


RE_EDITION = re.compile(r'(?i)\b(?:un)?abridged\b|\brevised\b|\bupdated\b|\banniversary\b|\bdramati[sz]\w*|\bfull[- ]cast\b|\bgraphic ?audio\b|\bgekürzt\w*|\bungekürzt\w*|\bhörspiel\b|\blesung\b')


def edition_words(t): return {re.sub(r'\W', '', x.lower()) for x in RE_EDITION.findall(str(t or ''))}


def other_volume(title, series, cand_title, cand_series, pairs):
    """F1325 review: Audible counts the candidate as another volume ('Arcane Kingdom Online' #7 and #6 have the same title, reader and nearly the same length): the same series with another number, or
    a title that is only the series' name and another number."""
    from abs_series import series_key
    a, c = [(k, n) for k, n in pairs(series) if n is not None], [(k, n) for k, n in pairs(cand_series) if n is not None]; t = {series_key(title or ''), series_key(cand_title or '')}
    if any(k == k2 and n == n2 for k, n in a for k2, n2 in c): return False
    return bool(any(k == k2 for k, _ in a for k2, _ in c) or a and c and t & {k for k, _ in a + c} and not {n for _, n in a} & {n for _, n in c})


def same_book_1pct(dur, title, authors, aud, mod=None):
    """F1325 ('Assassination Vacation' {Full Cast}: 442 min, Audible 439; 'The World': 4092 / 4089): the file names nobody but the cast, title and author are
    Audible's and the runtime is within 1 % (2 minutes are 0.05 % of 68 hours) - Audible's names of two or more readers, or its own cast credit, may be taken.
    F1399 ('The First Time I Saw Him' {Full Cast}: 436 min, Audible 445): 2 % when Audible names three or more (3 of 3 in the stock)."""
    m = mod or A; rt = (aud or {}).get('runtime_sec'); k = lambda x: m.normalize_title_text(re.split(r':\s', str(x or ''))[0]); nr = [n for n in (aud or {}).get('narrators_raw') or [] if n]
    s = lambda x: m.normalize_title_text(re.split(r':\s', str(x or ''), maxsplit=1)[1]) if re.search(r':\s', str(x or '')) else ''; s1, s2 = s(title), s(aud.get('title_raw')) if aud else ''
    if s1 and s2 and s1 != s2 and not (s1.startswith(s2) or s2.startswith(s1)): return False  # 'Mistborn: The Final Empire' / 'Mistborn: The Hero of Ages': only the head is the same
    return bool(dur and rt and abs(dur - rt) <= (0.02 if len(nr) >= 3 else 0.01) * rt and k(title) and k(title) == k(aud.get('title_raw')) and not edition_words(title) ^ edition_words(aud.get('title_raw'))
                and authors and m.match_author(authors, ', '.join(aud.get('authors_raw') or [])) and (len(nr) >= 2 or any(m.name_key(n) in m.NARR_CAST_PH for n in nr)))


def whole1398(old, new, names, hc='', slug='', carriers=0, vols=(), later=True):
    """F1398 ('The Romanovs: The Final Chapter', #4 of 'The Romanovs' by Massie: own_title852, ebook_moved803 and the audiobook's book step cut it to 'The Final Chapter', main_fields924 to 'The Romanovs', same_title867 put it together
    again - a swing whenever the book was due). NON-FICTION only (in a novel the series' name in front goes, F574, your decision): the words before the colon are the title itself (F1161's rule of own_titles852), unless another volume
    carries them, too, a volume is called by them alone ('Cosmos', then 'Cosmos: Possible Worlds' = 'Possible Worlds')
    or Hardcover's book is called by the short form ('Sapiens'). names: the book's series, vols: the titles of its other volumes, later: its number is above 1 (volume 1 may be called like the series: 'Sapiens'). -> True: this cut is not written"""
    a, sep, b = str(old or '').partition(': '); n = _k(new)
    if not sep or not n or n not in (_k(a), _k(b)) or not any([w for w in _k(x) if w not in _ART] == [w for w in _k(a) if w not in _ART] for x in names): return False
    if _k(hc) == n or carriers or any(_k(v) == _k(a) for v in vols): return False
    if n == _k(a) and not later: return False
    if _k(old) in (_k(hc), _k(str(slug or '').replace('-', ' '))): return True
    return n == _k(b)


def author_reads1400(names, aud, authors, dur, rt, nk):
    """F1400 ('A City on Mars' {Brittany Pressley}, Audible: Pressley, Kelly and Zach Weinersmith; 'The Selfish Gene' {Lalla Ward}): the folder leaves out the author who reads along. Audible's list of the same recording holds every reader we have
    and more, all of them authors of the book, runtime within 1 %: its list. Such books in the stock: 39 of 39 have it. nk: the person key. -> bool"""
    a, b, c = ({nk(x) for x in y or [] if x} for y in (names, aud, authors)); return bool(a and a < b and b - a <= c and dur and rt and abs(dur - rt) <= 0.01 * rt)


def same_words1391(a, b, norm):
    """F1391 ('Spice & Wolf Vol.06' beside Audible's 'Spice and Wolf, Vol. 6': the score was 0.83, the same author, reader, runtime and number were 'weak evidence' and the book stayed without its ASIN):
    '&' is 'and', '06' is 6, everything else the same words in the same order."""
    w = lambda x: [re.sub(r'^0+(?=\d)', '', y) for y in norm(re.sub(r'\s*&\s*', ' and ', str(x or ''))).split()]; x = w(a); return len(x) >= 2 and x == w(b)


def english1401(t):
    """F1401 ('Homo Deus' without a language, Hardcover: 'Homo Deus: A Brief History of Tomorrow', title score 0.39): F659's rule for English books also when nobody has said the language and Hardcover's title is English beyond doubt."""
    ws = set(re.findall(r"[a-zäöüß]+", str(t or '').lower())); return bool(ws & (mod()._EN_TITLE_WORDS680 | {'a'})) and not ws & {'der', 'die', 'das', 'und', 'ein', 'eine', 'roman', 'thriller', 'krimi', 'de', 'la', 'el', 'le', 'les', 'du', 'des', 'il', 'di', 'da', 'do', 'los', 'las', 'une', 'een', 'het', 'van'} and not re.search('[äöüß]', str(t).lower())


def german1392(t):
    """F1392: one German article or an umlaut and no English word. 'Die Trying' would only cost a question: author, runtime and language are checked.
    F1910 ('Am Abend des Mordes', 'Eine Familie in Berlin - Paulas Liebe': no language, the German store never asked): any German function word counts, 'in' and 'an' are German as well."""
    ws = re.findall(r"[a-zäöüß]+", str(t or '').lower())
    # F2021 ('Reise in die Finsternis'): 'die' behind a preposition is the article
    art_ = any(a in ('in', 'an', 'auf', 'hinter', 'neben', 'um', 'durch') and b in ('die', 'der', 'das', 'den', 'dem') for a, b in zip(ws, ws[1:]))
    return len(ws) >= 2 and not set(ws) & (mod()._EN_TITLE_WORDS680 - {'in', 'an'}) and bool(art_ or ws[0] in ('der', 'die', 'das', 'ein', 'eine') or re.search('[äöüß]', ' '.join(ws)) or set(ws) & (mod()._DE_TITLE_WORDS680 - {'die', 'den'}))


def author_reads_too(have, aud, authors, mod=None):
    """F1325: all of the book's readers are among Audible's, and what is missing is only the book's own author(s)."""
    k = (mod or A).narr_keys; h = k(have); miss = [n for n in aud or [] if n and not k([n]) & h]
    return bool(h and miss and h <= k(aud) and all(k([n]) & k(authors) for n in miss))


# ------------------------------------------------------------------------------------------------ F1320: tails of e-book titles
_EN = 'one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty'.split()
_EN_O = 'first second third fourth fifth sixth seventh eighth ninth tenth eleventh twelfth thirteenth fourteenth fifteenth sixteenth seventeenth eighteenth nineteenth twentieth'.split()
_DE = 'eins zwei drei vier fünf sechs sieben acht neun zehn elf zwölf dreizehn vierzehn fünfzehn sechzehn siebzehn achtzehn neunzehn zwanzig'.split()
_DE_O = 'erst zweit dritt viert fünft sechst siebt acht neunt zehnt elft zwölft dreizehnt vierzehnt fünfzehnt sechzehnt siebzehnt achtzehnt neunzehnt zwanzigst'.split()
_ROM = 'i ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi xvii xviii xix xx'.split()
_WORDNUM = {**{w: str(i) for l_ in (_EN, _EN_O, _DE, _ROM) for i, w in enumerate(l_, 1)}, **{w + e: str(i) for i, w in enumerate(_DE_O, 1) for e in ('e', 'er', 'es', 'en', 'em')}}
_ART = set('the a an of der die das des dem den ein eine einer eines in aus und and zur zum im von vom'.split())
_LABEL = set('book band bd buch volume vol teil part fall roman romane krimi krimis thriller reihe buchreihe serie series saga zyklus trilogie trilogy cycle chronicles novel novels'.split())
_GENRE = set('fantasy litrpg gamelit epic cozy cosy dark progression portal isekai cultivation adventure adventures action historischer historische historical kriminalroman'.split())
_STRONG = {'litrpg', 'gamelit', 'isekai', 'cultivation', 'progression', 'portal'}
# F2216 ('Mord vor der Premiere - Historischer Roman', nine authors): what kind of book it is and nothing else goes with the title's tail, it does not become the subtitle (like 'Roman', 'Kriminalroman')
RE_KIND2216 = re.compile(r'(?i)(?:ein(?:e)?\s+)?(?:(?:historisch|phantastisch|fantastisch|episch|spannend|humorvoll|packend)e[rs]?\s+)?(?:kriminal|fantasy|liebes|psycho|abenteuer)?-?(?:roman|thriller|krimi)\W*')
RE_GENRE_DE = re.compile(r'(?i)\s*(?::|\.|\s[-–—/])\s+(?:ein(?:e)?\s+)?(?:(?:historisch|phantastisch|fantastisch|episch|spannend|humorvoll|packend)e[rs]?\s+)?(?:[a-zäöüß]+-)?(?:kriminal|fantasy|liebes|psycho|abenteuer)?(?:roman|thriller|krimi)\s*$')
RE_SEP = re.compile(r'\s*[:.]\s+|\s+[-–—]\s+|\s*,\s+|\s*[(\[](?=[^()\[\]]*[)\]]\s*$)')


def _w(x):
    import unicodedata
    return re.findall(r'[^\W_]+', unicodedata.normalize('NFKC', str(x or '')).lower().replace('’', "'").replace("'s ", 's '))


def _num(w): return _WORDNUM.get(w) or (re.sub(r'^0+(?=\d)', '', w) if w.isdigit() else None)


def _left(tail, ser):
    """What is left of a title's tail without the words of one own series, its own number and label words -> (rest, whole series name in it, own number in
    it, words of a label). None: the tail names another number."""
    ws = _w(tail); best = None
    for name, q in ser:
        core = [w for w in _w(re.sub(r'\s*\([^()]*\)\s*$', '', str(name or ''))) if w not in _ART and w not in _LABEL]
        if not core or len(''.join(core)) < 3: continue
        rest, need = [], list(core); own = re.sub(r'^0+(?=\d)', '', str(q or '').strip()); no_, lab, bad = False, set(), False
        for w in ws:
            hit = next((c for c in need + core if w == c or w == c + 's' or (_num(w) and _num(w) == _num(c) and len(c) > 1)), None)
            if hit: need = [c for c in need if c != hit]
            elif w in _ART and w != 'i': continue
            elif w in _LABEL: lab.add(w)
            elif _num(w):
                if own and _num(w) == own: no_ = True
                else: bad = True
            else: rest.append(w)
        r_ = (rest, not need, no_, lab)
        if not bad and (best is None or (len(r_[0]), not r_[1]) < (len(best[0]), not best[1])): best = r_
    return best


def _real(x, sub=False):
    import abs_series as Q
    x = str(x or '').strip(); return len(x) > 2 and Q._real_title810(x, sub) and not re.search(r'(?i)(?:^|\s)(?:of|the|a|an|and|und|der|die|das|des|&|to|from|in|zu|von)$', x) and x.count('(') == x.count(')')


def _name(x): return _real(x, sub=True)  # F3510: the subtitle behind '<series>, Vol. N' ('Spice and Wolf, Vol. 17: Epilogue', ': Side Story')


def _same(a, b): return _w(a) == _w(b)


def label_tail(t, ser, folder=''):
    """F1320: a tail that only says which volume of its own series the book is goes - 'Lunapark. Gereon Raths sechster Fall', "A Scion's Duty, The Grand Game,
    Book 6", 'Harry Potter und die Kammer des Schreckens (Die Harry-Potter-Buchreihe)', 'Die Ewigkeit des Eises: Der 13. Paladin Band XII' ('Der dreizehnte
    Paladin' #12). Every word must be the series' own, the own number or a label; one word more ('Khan: Empire of Silver') and it stays. -> title or None"""
    names = [n for n, _ in ser]
    bare = lambda x: [w for w in _w(x) if w not in _ART]; twice = lambda n, tl: bool(bare(n)) and bare(RE_SEP.split(tl, maxsplit=1)[0]) == bare(n) and all(bare(tl).count(w) >= 2 * bare(n).count(w) for w in bare(n) if w not in _LABEL)
    for m in RE_SEP.finditer(t):
        head, tail, sep = t[:m.start()].rstrip(' -–:,'), t[m.end():], m.group(0).strip()
        if sep == '.' and (not re.match('[A-ZÄÖÜ]', tail) or re.search(r'(?i)(?:^|[\s.])(?:\w|vol|bd|dr|mrs?|st|inc|no|nr|sir|jr|sr|vs|prof|capt|lt|col|gen|sgt|rev|feat|ft)$', head)): continue  # 'Vol. 3', 'Magic, Inc.', 'State vs. Lassiter'
        if sep == ',' and (tw := [w for w in _w(tail) if w not in _ART]) and not (any(tw[0] in _w(n) for n in names) or tw[0] in _LABEL and tw[1:2] and _num(tw[1])): continue  # '..., and the First Fall (<series>)'
        if any(twice(n, tail) for n in names): continue  # 'Nova Terra: Titan (The Titan 1)': the first one belongs to the title
        if any(_w(n)[:len(_w(head)) + 1] == _w(head) + _w(tail)[:1] for n in names): continue  # the comma or colon stands in the series' own name: 'Hey, hey, hey, Taxi! 2', 'Ask, Tell', 'Death: Genesis 4 (Death: Genesis 4)', 'Mushoku Tensei: Jobless Reincarnation'
        # the title's own count with the series behind it: 'The Book of Lost Tales, Part I (The History of Middle-Earth 1)', 'Konosuba, Vol. 3: Konosuba, Book 3' - only what follows it goes
        if (m2 := re.match(r"(?i)(vol(?:ume)?|part|teil|book|band|buch)\b\.?\s*(\w+)\s*(?:[:(\[,]|\s[-–—]\s)\s*\S", tail)) and _num(m2[2].lower()) and (m2[1].lower() in ('vol', 'volume', 'part', 'teil') or any(set(_w(head)) <= set(_w(n)) for n in names)): continue
        if not _real(head) or any(_same(head, n) or _left(head, [(n, q)]) == ([], True, False, set()) for n, q in ser): continue
        r = _left(tail, ser)
        if not r: continue
        rest, whole, no_, lab = r; comma = sep == ','
        if whole and (not rest and (lab or no_) or rest and lab & {'series', 'saga', 'novel', 'reihe', 'buchreihe', 'book'} and set(rest) <= _GENRE) and not (comma and not (no_ or lab & {'series', 'saga'})): return head
    # no separator left (a folder name): the whole series name with 'series' or the own number behind it, nothing else ('A Fellowship of Tomes & Troth Adenashire, A Cozy Fantasy Book Series')
    if re.search(r'[:(\[|/–]|\s-\s', t) or not re.match(r'[A-ZÄÖÜ0-9]', t): return None
    ps = [m.start() for m in re.finditer(r'(?<=\s)(?=[^\W_])', t)]
    for n, q in ser:
        nw = _w(n)
        for p in ps:
            head, tail = t[:p].rstrip(' ,'), t[p:]
            if _w(tail)[:len(nw)] != nw or not _real(head): continue
            if any(_w(n2)[:len(_w(head))] == _w(head) for n2, _ in ser) or folder and _k(folder) == _k(t): continue  # F1394: 'That Time I Got Reincarnated as a Slime, Vol. 9' (series 'Reincarnated as a Slime' in the file) became 'That Time I Got'
            r = _left(tail, [(n, q)])
            if r and r[1] and set(r[0]) <= _GENRE and (r[2] and r[3] & {'book', 'band', 'volume', 'vol', 'buch', 'teil'} or r[3] & {'series', 'buchreihe'}): return head
    return None


RE_PLACE2217 = re.compile(r'(?i)\s*(?::|\.|\s[-–—/])\s+ein(?:e)?\s+(?:[a-zäöüß-]+(?:er|es|e)\s+|[A-ZÄÖÜ][\wäöüß]+\s+){0,2}(?:[\wäöüß-]*(?:krimi|thriller)|co[sz]y[ -]crime)(?:\s+(?:aus|von|in)\s+(?:der\s+|dem\s+)?[\wäöüß-]+)?\s*$')


# F2246 ('Das Geheimnis des Toten: Ein historischer Cosy Krimi mit typisch britischem Humor', 'Das Klassentreffen: Ein Psychothriller voller nervenaufreibender Spannung'): the kind of book with praise in front of it or behind it. What says something about
# the book stays: 'Ein Roman über Prozessoptimierung', 'Ein Politthriller über Sabotage', 'Ein Krimi für Kinder', 'Ein historischer Roman um ein Familiengeheimnis', 'Ein Schwedenkrimi mit August Strindberg'; and 'Ein LitRPG-Roman' (like 'A LitRPG Adventure')
_KIND2246 = r"(?:[\wäöüß-]*(?:krimi|thriller|roman|romanze)|co[sz]y[ -](?:krimi|crime))"
_PRAISE2246 = r"(?:hoch)?(?:packend|fesselnd|mitreißend|mitreissend|spannend|wendungsreich|nervenaufreibend|atemberaubend|actionreich|bewegend|berührend|humorvoll|sinnlich|prickelnd|gefühlvoll|herzerwärmend|rasant)e[rs]?"
RE_PRAISE2246 = re.compile(r"(?i)\s*(?::|\.|\s[-–—/|])\s+(?=(?P<l>.+)$)(?:eine?\s+)(?:(?:[\wäöüß-]+(?:er|es|e)|" + _PRAISE2246 + r"),?\s+(?:und\s+)?){0,3}" + _KIND2246 + r"(?P<z>\s+voller\s.+|\s+mit\s+(?:viel|einem\s+twist|typisch|überraschend|unerwartet|jeder\s+menge)\S*.*|\s+(?:der|von)\s+(?:sonder|extra)klasse|,\s+(?:der|die|das)\s+(?:dich|sie|den\s+atem|einen|unter)\b.*)?\s*$")


def praise2246(t):
    m = RE_PRAISE2246.search(str(t or ''))
    if not m or re.search(r'(?i)litrpg|gamelit|progression|\büber\b|\bum\b', m['l']) or (n_ := re.search(r'\s*\((?=[^()]*\d)[^()]+\)', m['l'])) and re.search(r'\d', m['l'].replace(n_[0], '')) or not n_ and re.search(r'\d', m['l']) or not (m['z'] or re.search(rf'(?i)\b{_PRAISE2246}\b', m['l'])): return ''
    return t[:m.start()].strip() + (n_[0] if n_ else '') if _real(t[:m.start()]) else ''  # the series and its number in brackets stay for the rules that know them: '... voller Twists (Die Frau des Arztes 3)'


def light2218(t):
    """F2218 ('Berserk of Gluttony (Light Novel) Vol. 4', 'The Eminence in Shadow, (Light Novel), Vol. 2'): the format inside a title goes, as it goes from the audiobooks' titles; the volume stays."""
    x = re.sub(r'(?i)\s*,?\s*[(\[]light novels?[)\]]\s*,?\s*(?=(?:vol(?:ume|\.)?|band)\s*\d)', ', ', str(t or ''))
    x = re.sub(r'(?i)(\bvol(?:ume|\.)?\s*\d+)(?:\s*[(\[]light novels?[)\]]|:\s*light novel$)\s*(?=$|:)', r'\1', x)
    return x if x != str(t or '') and len(re.sub(r'\W', '', x)) >= 5 else str(t or '')


def genre_tail(t, ser):
    """F1320: a tail of pure genre words - 'Der Palast der Meere - Historischer Roman', 'The Violent Stones An Epic Portal Fantasy', 'Judicator Jane 8 A LitRPG
    Adventure', 'Konosuba ..., Vol. 2 (light novel)'. -> (title, tail for an empty subtitle or '') or None"""
    if (m := re.match(r'(?i)^(.+\bvol(?:ume|\.)?\s*\d+)\s*\((?:light |web )?novel\)$', t)): return m[1], ''
    # F2217 ('Mord in schottischer Gesellschaft. Ein schottischer Cosy Crime', 'Einsame Entscheidung. Ein Portugal-Krimi'; 155 titles of 53 authors at Audible, all read): the kind with its place or colour. 'Ein Roman über Prozessoptimierung' says more and stays
    if (m := RE_PLACE2217.search(t)) and _real(t[:m.start()]): return t[:m.start()].strip(), ''
    if x := praise2246(t): return x, ''  # F2246
    if (m := RE_GENRE_DE.search(t)) and len(_w(m[0])) + m[0].count('-') + (_w(m[0])[-1] not in ('roman', 'thriller', 'krimi')) > 1 and _real(t[:m.start()]) and not re.search(r'(?i)\b(?:der|die|das|the|a)$', t[:m.start()]): return t[:m.start()].strip(), ''
    m = re.match(r"^(.+?[^\s:,.–-])\s+(An?\s+[A-Z][\w'-]*(?:\s+[\w'-]+){1,4})$", t)
    if m:
        ws = [w for w in _w(m[2]) if w not in ('a', 'an')]
        if len(ws) >= 2 and set(ws) <= _GENRE | {'novel', 'series', 'story', 'saga'} and set(ws) & _STRONG and ws[-1] in ('adventure', 'fantasy', 'novel', 'series', 'story', 'saga', 'litrpg') and (_real(m[1]) or any(_left(m[1], [x]) and _left(m[1], [x])[:3] == ([], True, True) for x in ser)): return m[1], m[2]
    return None


def tagline1410(t, ser):
    """F1410 ('Settlement Stone 2: A LitRPG Fantasy', 'Savannah: A LitRPG Adventure (System Universe Book 3)', '12 Miles Below IV: The Mite Forge: (A Progression Fantasy Epic)'): the publisher's genre line behind a title.
    The title loses it (clean_search_title, F736) and the library keeps it as subtitle - Audible gives the same line to 278 of 290 audiobooks of such files -, but it was thrown away. Only a line with a word of
    the shelf's own kind ('LitRPG', 'Progression' ...); an own series' name in it is a label, and so is a line about the series ('A Xanxia Cultivation Series'). ser [{'name', 'sequence'}] -> (title, line) or None"""
    # F1743 ('Arcane Kingdom Online: The Siege (A LitRPG Adventure, Book 5)'): the book's own number inside the bracket is no part of the line
    t = str(t or '').strip()
    if (m := re.fullmatch(r'(.*\S\s*\([^()]+?),?\s+(?:book|volume|vol\.?)\s+(\d+)\)', t, re.I)) and any(str(x.get('sequence') or '') == str(int(m[2])) for x in ser or []): t = m[1] + ')'
    g = mod().title_tagline579(re.sub(r':\s*(?=\()', ' ', t), ser)
    if not g or not set(_w(g[1])) & (_STRONG | {'xianxia', 'wuxia'}) or _numbered(g[1]) or len(_w(g[1])) < 3 or _w(g[1])[-1] in ('series', 'saga') or any(set(_w(x['name'])) - _ART and set(_w(x['name'])) - _ART <= set(_w(g[1])) for x in ser or []): return None
    return g[0], g[1]


RE_NOVEL1411 = re.compile(r"(?i)an?\s+(?:epic\s+)?(?:novel|story|tale)\s+(?:of|about)\s+\S.*")


def novel_line1411(sub, ser):
    """F1411: in a novel Hardcover's subtitle field holds whatever some edition carried ('A Discworld Big Comic', 'Three body', 'The Gathering Storm' on 'Storm Front', 'Where TikTok's Faerie Obsession Began': of 119 fills on the
    fiction stock 40 were wrong). Only the kind that says what the book is about is taken: 'A Story of the French Revolution', 'A Novel of World War II'. Not about its own series ('A Novel of the Dreseden Files'). -> bool"""
    import difflib
    if not RE_NOVEL1411.fullmatch(str(sub or '').strip()) or re.search(r'[(:|/]|\bintroducing\b', str(sub), re.I) or _numbered(sub): return False
    ws = [w for w in _k(sub) if len(w) > 3 and w not in _LABEL]
    return not any(difflib.SequenceMatcher(None, w, x).ratio() >= 0.8 for w in ws for x in (y for n, _ in ser for y in _k(n) if len(y) > 3 and y not in _LABEL))


_ROMANCE1412 = set('le la les il el los las una unas uno une un des du de del della di et y mundodisco historia'.split())


def foreign_sub1412(sub, lang):
    """F1412 (the files of the Discworld e-books: 'Mécomptes de fées', 'Le faucheur', 'Trois soeurcières', 'una historia del mundodisco', 'Выпуск No1', 'Zwei Romane in einem Band' on the English novels): the subtitle in the
    file of an ENGLISH book is in another language: another script, French / Spanish / Italian or German function words and no English one. A name ('La Brea') is none: one such word alone counts only in front ('Omnes una Manet Nox', Latin, stays), of two words the second small. -> bool"""
    import abs_series as Q
    s = str(sub or '').strip(); w = re.findall(r"[^\W\d_]+", s.lower())
    if not w or lang != 'english': return False
    if not Q.is_latin(s): return True
    if set(w) & (mod()._OWN_EN674 - {'in', 'an'} | {'a', 'as', 'novel', 'story', 'book', 'tales', 'stories', 'new', 'world'}): return False
    de = [x for x in w if x in ('der', 'die', 'das', 'und', 'von', 'vom', 'zum', 'zur', 'ein', 'eine', 'einem', 'einen', 'einer', 'eines', 'zwei', 'romane', 'roman', 'band', 'mit', 'im')]
    ro = [x for x in w if x in _ROMANCE1412]
    return len(set(de)) >= 2 or len(set(ro)) >= 2 or w[0] in ro and (len(w) >= 3 or re.search(r'\s[a-zà-ÿ]', s) is not None) or len(w) >= 2 and re.search(r'[èêàùçœ]', s.lower()) is not None or bool(ro) and len(w) >= 3 and re.search(r'[é]', s.lower()) is not None


def label_sub1412(sub, ser):
    """F1412 ('A Tiffany Aching Novel' on 'Discworld: Tiffany Aching' #1): the kind-of-book line of the part of a series behind the colon; 'A Discworld Big Comic' on the novel. -> bool"""
    m = re.fullmatch(r"(?i)(?:an?|the)\s+(.+?)\s+(?:novel|book|story|adventure|mystery|(big )?comic)", str(sub or '').strip())
    return bool(m) and any(re.search(r'(?i)comic$', str(sub)) and _k(m[1]) in (_k(n), _k(str(n).split(': ', 1)[0])) for n, _ in ser) or bool(m) and any(': ' in str(n) and _k(m[1]) == _k(str(n).split(': ', 1)[1]) for n, _ in ser)


# ------------------------------------------------------------------------------------------------ F1380 - F1382: the folder's own title, labels in front, one form per series
def _k(x):
    import abs_series as Q
    return _w(Q.fold_accents(re.sub(r'\s*&\s*', ' and ', str(x or ''))))


RE_FILE1381 = re.compile(r'(?i)^(.+?)[\s,:(\[-]+(?:part |teil |disc |cd )?\d{1,2} ?(?:of|von|/) ?\d{1,2}[)\]]?$')  # 'Stranger in a Strange Land, 1 of 2'
RE_SEP1380 = re.compile(r'\s*:\s*|\s*-{2,}\s*|\s+[-–—]\s+|(?<=\w)[-–—]\s+|\.\s+|\s+(?=[(\[])')
RE_VOL1380 = re.compile(r'(?i)\b(?:vol(?:ume|\.)?|book|band|bd\.?|buch|teil|part)\s*[#.]?\s*(\w+)\b')


def _numbered(x): return any(_num(m[1].lower()) for m in RE_VOL1380.finditer(str(x or '')))


def plain_label(t, ser):
    """F1380 ('Madness of the Fallen, Book 5', file and folder): a label behind a title of its own that says the book's own number and nothing else. 'The Grand Game, Book 1' is the series' name,
    'That Time I Got Reincarnated as a Slime, Vol. 6' holds it: both stay, and so does 'The Book of Lost Tales, Part I'. -> title or None"""
    m = re.match(r'(?i)^(.+?)\s*(?:,|:|\s[-–—]|(?=\())\s*\(?(?:book|band|bd\.?|buch|vol(?:ume|\.)?)\s*#?(\w+)\)?$', str(t or '')); no = {_q(q) for _, q in ser} - {''}
    if not m or _num(m[2].lower()) not in no or not _real(m[1]): return None
    h = {w for w in _k(m[1]) if w not in _ART}
    for n, _ in ser:
        c = {w for w in _k(n) if w not in _ART and w not in _LABEL}
        if c and (c <= h or h <= c or any(len(w) > 3 for w in c & h)): return None
    return m[1].rstrip(' ,:-–—')


def label_needed2871(t, x, ser, hc, hc_series, mates, first):
    """F2871 ('The Culling Trials, Book 2', Shadowspell Academy #2: volumes 1 - 3 are all called so): does the label tell this volume from its sisters? x: the title without it. Yes, when another volume here has the same words in front, when Hardcover's book of the bare name has another
    number of the row or carries ours itself; from volume 2 on also as long as Hardcover has said nothing: a label too many goes later, a title three books share finds the wrong book."""
    own = {_q(q) for _, q in ser} - {''}; head = lambda y: re.sub(r'(?i)\s*(?:,|:|\s[-\u2013\u2014]|(?=\())\s*\(?(?:book|band|bd\.?|buch|vol(?:ume|\.)?)\s*#?\w+\)?$', '', str(y or '')).strip()
    if any(_same(head(y), x) for y in mates or ()): return True
    if hc:
        if _same(hc, x): return n not in own if (n := _q(str(hc_series[1])) if hc_series and len(hc_series) > 1 and hc_series[1] is not None else '') else own != {'1'}  # without a number it does not say which volume it is
        return _same(head(hc), x) or bool(m := re.match(r'^(.+?)\s+#?(\d+)$', hc)) and _same(m[1], x) and m[2] in own
    return own != {'1'}


def ad_label(t, ser):
    """F1381 ('Rebuild the World: Michigan: Post-Apocalyptic City-Building GameLit Book 3' in the file AND the folder, the sister 'Rebuild the World: Alaska'): a last part of its own that ends with the own number and
    names a shop's genre (LitRPG, GameLit, isekai, cultivation, progression) is an advert. A title that is the series alone in front of it keeps its number. -> title or None"""
    m = re.match(r'(?i)^(.+\S)\s*(?::|\s[-–—]|\.)\s+([^:]+?),?\s+(?:book|band|vol(?:ume|\.)?)\s*#?(\w+)$', str(t or ''))
    if not m or _num(m[3].lower()) not in {_q(q) for _, q in ser} - {''} or not set(_k(m[2])) & (_STRONG - {'portal'}) or not _real(m[1]) or _numbered(m[1]): return None
    b = lambda x: [w for w in _k(x) if w not in _ART and w not in _LABEL]; return None if any(b(m[1]) == b(n) or len(b(n)) > len(b(m[1])) and b(n)[:len(b(m[1]))] == b(m[1]) for n, _ in ser) else m[1].rstrip(' ,:-–—')


def lead1381(t, ser, folder='', hc='', others=0, mates=()):
    """F1381 ('The Prydain Chronicles Book Two - The Black Cauldron', '12 Miles Below IV: The Mite Forge: (A Progression Fantasy Epic)'): the whole own series AND the own number in front of a title of
    its own go when two other volumes are called without the series, or the folder / Hardcover call the book what remains. 'Sword Art Online 15: Alicization Invading' (all volumes carry the
    name) and 'Death: Genesis 4' (the colon is in the name) stay. -> title or None"""
    for m in re.finditer(r'\s*:\s+|\s+[-–—]\s+', t):
        head, tail = t[:m.start()], re.sub(r'\s*[:–—-]?\s*\([^()]*\)$', '', t[m.end():]).strip()
        r = next((r for x in ser if x[1] and (r := _left(head, [x])) and not r[0] and r[1] and r[2]), None)
        if not r or _numbered(head) and not r[3]: continue
        if g := genre_tail(tail, ser): tail = g[0]
        if re.search(r'\d', tail) or not _real(tail) or _numbered(tail) or ': ' in tail and not (_k(tail) in (_k(folder), _k(hc))) or any(_same(tail, n) for n, _ in ser): continue
        # a folder called like the series and the number says that the number is the name ("A Soldier's Life, Book 2") - until Hardcover calls the book otherwise ('12 Miles Below IV' = 'The Mite Forge')
        # or another volume here is called by series and number, too; without one ('A House Reborn', 'The Icon of Stars', 'Grand Design') the number is only the folder's
        fs = any((r2 := _left(folder, [x])) and not r2[0] and r2[1] and r2[2] for x in ser if x[1]) and (len(mates) < 3 or any(set(_k(x[0])) <= set(_k(y)) and (_numbered(y) or re.search(r'\d', re.sub(re.escape(x[0]), '', y))) for y in mates for x in ser))
        if others >= 2 and not fs or _k(tail) in (_k(folder), _k(hc)): return tail
    return None


def folder1380(t, folder, ser, mates=(), hc='', authors=(), parent=''):
    """F1380 (300 books no rule had seen: 'Stiff: The Curious Lives of Human Cadavers' in 'Mary Roach/Stiff', 'Accessory to War- The Unspoken Alliance ...', 'Calde of the Long Sun--The Third Volume
    of the Book of the Long Song' in '03 - Caldé of the Long Sun', 'Star Wars: Shadow of the Sith', 'Sea of Sorrow. LitRPG Wuxia Series: Book 5'): the import chain names the folder by the title alone.
    When the file's title is that one with something behind or in front of it, divided by a mark, the rest is subtitle, label or series. Measured on the 5,217 e-books with a known import state:
    the folder was right in 1,330 of 1,400 cases; the others are a folder called like the series ('Konosuba', 'The Great Cleric', 'Genghis': several volumes) or like the series and the number
    ('Chrysalis 6', F1381) - nothing is cut there. mates: the folder titles of the other volumes. -> (title, subtitle or '') or None"""
    f = str(folder or '').strip(); f = plain_label(f, ser) or label_tail(f, ser) or f
    if (m := re.match(r'^(.+?)\s*(?:\s[-–—]\s|:\s|(?=\())\(?([^()]+)\)?$', f)) and _real(m[1]) and (genre_like(m[2]) and not _numbered(m[2]) or any(_same(m[2], n) and not _same(m[1], n) for n, _ in ser)): f = m[1]  # 'Secrets and Strife - An Isekai LitRPG', 'Teresa - Everybody Loves Large Chests'
    lab = ()  # "Dragon's Time - Dragonriders of Pern, Book 22" in 'Pern/': the folder itself says what is title and what the label of the series; 'Mushoku Tensei - Jobless Reincarnation, Vol. 25' is all series
    if (m := re.match(r'(?i)^(.+?)\s+[-–—]\s+(.+?),?\s+(?:book|band|vol(?:ume|\.)?)\s*#?(\w+)$', f)) and _real(m[1]) and any(_num(m[3].lower()) == _q(q) != '' and (c := {w for w in _k(n) if w not in _ART and w not in _LABEL}) and c <= set(_k(m[2]))
            and _k(n)[:len(_k(m[1]))] != _k(m[1]) for n, q in ser): f, lab = m[1], set(_k(m[2]))
    fk = _k(f); import abs_series as Q
    if not fk or not _real(f) or _k(t) == fk or fk in [_k(x) for x in mates]: return None
    own = [_k(n) for n, _ in ser]; bare = lambda x: [w for w in x if w not in ('the', 'a', 'an', 'series', 'saga')]
    # F1397 ('Artemis Fowl' #2 in '02 - The Arctic Incident', 'Percy Jackson and the Olympians' #7): the file is called like its series alone; volume 1 may be ('Mistborn')
    if any(bare(_k(n)) == bare(_k(t)) and _q(q) not in ('', '0', '1') for n, q in ser) and not any(set(bare(s)) <= set(fk) for s in own) and not _numbered(f): return f, ''
    is_ser = any(bare(s) == bare(fk) for s in own)
    for m in RE_SEP1380.finditer(t):
        head, tail = t[:m.start()].strip(), t[m.end():].strip()
        if not head or not tail: continue
        if _k(head) == fk:
            # the folder's name is (the start of) the series' name, or the series and a number: which volume it is stands behind it
            # review: also at volume 1 - '12 Miles Below: The Frozen Realm' (your title: '12 Miles Below') and 'Mistborn: The Final Empire' in 'Mistborn/01 - Mistborn' (yours: 'The Final Empire') look the same, the folder decides nothing
            if is_ser and ({_q(q) for _, q in ser} - {'', '1'} or not genre_like(tail)) or any(s[:len(fk)] == fk and len(s) > len(fk) for s in own) or any((r := _left(f, [x])) and not r[0] and r[1] and r[2] for x in ser if x[1]): return None
            if _numbered(tail) and not ser: return None
            low = f if _k(f) == _k(head) and any(ord(c) > 191 for c in f) and not any(ord(c) > 191 for c in head) else head  # 'Caldé'
            s = re.sub(r'(?i)\s*[(\[](?:97[89][\d-]{10,14}|unabridged|[^()\[\]]*\b(?:edition|ausgabe)|the [^()\[\]]* series)[)\]]$', '', tail.strip(' :-–—')); s = '' if lab and set(_k(s)) <= lab or re.search(r'(?i)^\W*[\w ]{0,30}(?:\bedition|ausgabe)\b', s) else s  # '... Keeps You Alive (9780593241332)', 'Kommentierte Ausgabe'
            s = s[1:-1] if s[:1] == '(' and s[-1:] == ')' and genre_like(s) else s; bad = re.fullmatch(r'(?i)(?:an?|ein|eine)?\s*(?:novel|roman|thriller|story|novella)', s) or _numbered(s) or re.search(r'\d(?:rd|nd|st|th)?\s+(?:book|volume)|\b(?:book|volume|novel)\s+(?:of|in|\d)', s, re.I) or s[:1] in '([' or len(_w(s)) < 2 or not s[:1].isupper() or ((r := _left(s, ser)) and r[1])
            bad = bad or re.search(r'(?i)\b(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|last|final)\s+(?:book|volume|novel|part)\b', s)
            return low, '' if bad else s
        # in front: a series, a franchise, the author, a number - 'Khan: Empire of Silver' keeps what is nothing of that, 'Eragon - Das Erbe der Macht' by your decision
        if _k(tail) == fk and m[0].strip() != '.' and not is_ser and _k(re.split(r'\s+-\s+', parent or '-')[-1]) != fk and _w(head) != ['eragon'] and (_numbered(head) or re.search(r'\d', head) or _k(hc) == fk or ' '.join(_w(head)) in Q._FRANCH810 or set(_k(head)) & {w for a in authors for w in _k(a) if len(w) > 3}
                or any(set(bare(_k(head))) & {w for w in bare(s) if len(w) > 3} for s in own)):
            return tail, ''
    # both sides ('Dragon Heart: Land of Demons. LitRPG Wuxia Series: Book 7' in 'Dragon Heart/07 - Land of Demons'): the own series in front goes first
    if (m := next((m for m in RE_SEP1380.finditer(t) if m[0].strip() == ':'), None)) and any(bare(s) == bare(_k(t[:m.start()])) for s in own) and not is_ser and _k(t[m.end():])[:len(fk)] == fk: return folder1380(t[m.end():], folder, ser, mates, hc, authors, parent)
    return None


def genre_like(s): return bool(re.match(r"(?i)^\(?an?\s+(?:[\w'’-]+\s+){0,5}(?:adventure|fantasy|epic|novel|story|series|saga|litrpg|romance|thriller)\b", str(s or '')))


def fresh1382(added_ms):
    """F1382: an audiobook of the last days (NEW_BOOK_DAYS); for the e-books the pass knows whose first run it is (raw). The form of the other volumes is for these, not for a title that has stood here."""
    import time
    a = float(added_ms or 0) / 1000; return bool(a and time.time() - a <= mod().NEW_BOOK_DAYS * 86400)


def forms1382(rows):
    """F1382 ('Spice & Wolf Vol.06', '..., Volume 6' beside five '..., Vol. N', 'Sword Art Online 15: Alicization Invading' beside 'Sword Art Online 14' + 'Alicization Uniting'): three or more other volumes, and
    two thirds of the series, are called '<series><the same words><own number>'. A title that is only series and number is written like that; what stands behind the number is the subtitle
    (e-books: an audiobook keeps what Audible writes there). rows [(key, title, [(series, number)], subtitle, audiobook?)] -> ({key: (title, subtitle or '')}, {keys whose title has the form})"""
    # both libraries come in one list: the audiobooks have their own form
    grp, out, same, old = {}, {}, set(), {r[0]: str(r[1] or '') for r in rows}; strip = lambda x: re.sub(r'(?i)\s*[(\[](?:light |web )?novel[)\]]', '', re.sub(r'\s+', ' ', str(x or '')).strip())
    # 'Cinnamon Bun (Volume Two)' beside 'Cinnamon Bun: Volume 3', "Villains' Vignettes Volume I": the own number as a word or in roman letters, '(Premium)' is the shop's
    digit = lambda t, q: re.sub(rf'(?i)\s*\((vol(?:ume|\.)?\s+{re.escape(q)})\)$', r': \1', re.sub(r'(?i)(\bvol(?:ume|\.)?|\bbook|\bband)\s+([a-z]+)\b', lambda m: f'{m[1]} {q}' if _num(m[2].lower()) == q else m[0], re.sub(r'(?i)\s*\(premium\)$', '', t)))
    cut = lambda t, n, q: next(((t[:m.start()], t[m.end():]) for m in re.finditer(rf'(?<![\d.])0*{re.escape(q)}(?![\d.]\d|\d)', t) if (r := _left(re.sub('&', ' and ', t[:m.end()]), [(n, q)])) and not r[0] and r[1] and r[2] and r[3] <= {'vol', 'volume', 'book', 'band'}), None) if q.isdigit() else None
    for k, t, ser, sub, au in rows:
        for n, q in ser: grp.setdefault((au, *(w for w in _k(n) if w not in _ART)), []).append((k, digit(strip(t), _q(q)), n, _q(q), sub, au))
    for g in grp.values():
        if len(g) < 4: continue
        cs = {(k, t): cut(t, n, q) for k, t, n, q, _, _ in g}; forms = {}
        for k, t, n, q, _, _ in g:
            if (c := cs[k, t]) and not c[1] and _k(strip(old[k])) == _k(t): forms.setdefault(c[0], set()).add(q)
        if not forms: continue  # 'Azarinth Healer: Book One' ... 'Book Seven': words are a form of their own
        form = max(forms, key=lambda f: len(forms[f])); all_ = {x[3] for x in g if x[3].isdigit()}
        for k, t, n, q, sub, au in g:
            c = cs[k, t]
            if not c or len(forms[form] - {q}) < 3 or 3 * len(forms[form] - {q}) < 2 * len(all_ - {q}): continue
            same.add(k); tail = c[1].strip(); s = re.sub(r'^\s*[:–—-]\s*', '', tail)
            # F1447 ('Ishura, Vol. 10 The Martyr Walks Alone'): a folder name has no colon; behind a label and the own number a capital begins the subtitle all the same
            if tail and (au or s == tail and not (re.search(r'(?i)\bvol(?:ume|\.)?\s*$', form) and c[1][:1] == ' ' and tail[:1].isupper()) or not _real(s) or _numbered(s)) or _k(old[k]) == _k(form + q): continue
            out[k] = (form + q, s if tail and not str(sub or '').strip() else '')
    return out, same


def one_too_many1419(names, hc_authors, folder_author, title, mates, key, ratings):
    """F1419: the file names one author too many. Hardcover's book of this title names two or more of them and not this one ('Casual Farming 3': Ahmet Nergiz beside Wolfe Locke and Mike Caliban); or it names one, the folder's, and
    the other name wrote ANOTHER volume of the series alone ('Solo Command' by Allston: 'Michael A. Stackpole' of the X-Wing volumes 1-4; 'Dragonsblood': Anne McCaffrey). Not on Hardcover's word alone: it knows one author for 45 of
    our 337 e-books with several ('Dragons of Autumn Twilight' without Hickman, 'The Long Cosmos' without Baxter) - none of them passes.
    F1915 ('Fireproof': Eric Wilson, who wrote the novel, beside Alex and Stephen Kendrick, who wrote the film): a record nobody has rated is no proof that several are ALL of them. mates: [(title, {author keys})] of the series, key: name -> key. -> new list or None"""
    w = {key(a) for a in hc_authors or [] if a}; me = {key(a) for a in names}; more = me - w
    if not w or not more or not w < me: return None
    if len(w) > 1 and not ratings: return None
    if len(w) < 2 and not (key(folder_author) in w and all(any(e in o and not w & o and t != title for t, o in mates) for e in more)): return None
    return [n for n in names if key(n) in w]


_VOL1418 = {'vol', 'volume', 'book', 'band', 'part', 'final', 'light', 'novel', 'the', 'a', 'an'}


def forms1418(rows, want):
    """F1418, what forms1382 leaves ('Path of the Berserker II', 'Cinnamon Bun (Volume Two)' without a label in common; 'Alicization Exploding' = 'Sword Art Online 16', 'Town of Strife I' = 'Spice and Wolf, Vol. 8',
    'Part 5 - Avatar of a Goddess Volume 3' = 'Ascendance of a Bookworm: Part 5, Volume 3'): three or more other volumes from #2 on, ALL of them called by one form with their own number (whole stock: 518 volumes the same,
    of the real exceptions - 'A Journey of Two Lifetimes', Mushoku Tensei 28, 'Short Story Chronicles' - none passes below). The book must say itself which volume it is: series, number and label words are its whole title
    (roman and written numbers count), or Hardcover's title of the book holds this title, the series and the number; with two numbers ('Part 5, Volume 3') the same labels with their numbers stand in it.
    rows [(key, title, [(series, number)], audiobook?, language, Hardcover's title)], want: the keys of new books -> {key: (title, subtitle or '')}"""
    grp, out = {}, {}; held = {}; fold_ = lambda x: re.sub(r'\s*[(\[](?:light |web )?novel[)\]]', '', str(x or ''), flags=re.I)
    for r in rows:
        for n, q in r[2]:
            if re.fullmatch(r'\d+', _q(q)): grp.setdefault((r[3], r[4], ' '.join(_k(n))), []).append((r, n, _q(q)))
    for g in grp.values():
        mine = [x for x in g if x[0][0] in want and int(x[2]) >= 2]
        if not mine or len(g) < 4: continue
        for r, n, q in mine:
            oth = [(re.sub(r'\s+', ' ', str(x[0][1])).strip(), x[2]) for x in g if x[0][0] != r[0] and int(x[2]) >= 2 and x[0][0] not in want]; t = re.sub(r'\s+', ' ', str(r[1] or '')).strip()
            if len(oth) < 3 or len({z for _, z in oth}) < 3 or q in {z for _, z in oth}: continue
            one = {re.sub(rf'(?<![\d.]){z}(?![\d.])', '\0', o, count=1) if re.search(rf'(?<![\d.]){z}(?![\d.])$', o) else o for o, z in oth}; w = _k(t); new = ''; tail = ''
            if len(one) == 1 and '\0' in (f := next(iter(one))):
                new = f.replace('\0', q); base = set(_k(f.replace('\0', ' '))) | set(_k(n)) | _VOL1418
                head, _, rest = t.partition(': ') if not f.startswith(t.partition(': ')[0] + ':') else (t, '', '')
                num_ = lambda ws: [x for x in ws if x not in base]
                own = len(set(_k(f.replace('\0', ' '))) - _VOL1418 - set(_k(head))) == 0 and [_num(x) or x for x in num_(_k(re.sub(r'(?i)\s*\(premium\)$', '', head)))] == [q]
                h = _k(fold_(r[5])); said = len(w) >= 2 and h and q in h and set(_k(f.replace('\0', ' '))) - _VOL1418 <= set(h) and f' {" ".join(x for x in w if x != "the")} ' in f' {" ".join(x for x in h if x != "the")} ' and _k(t) != h
                if own: tail = rest if rest and _name(rest) and (not _numbered(rest) or len(_k(RE_VOL1380.sub('', rest))) > 2) else ''
                elif said and not set(_k(f.replace('\0', ' '))) - _VOL1418 <= set(w): tail = t
                else: new = ''
            elif len(two := {re.sub(r'\d+', '\0', o) for o, _ in oth}) == 1 and (f := next(iter(two))).count('\0') == 2 and f.endswith('\0'):
                labs = [m.lower() for m in re.findall(r'([A-Za-z]+)\.? \0', f)]; got = [re.findall(rf'(?i)\b{x}\.? (\d+)\b', t) for x in labs]
                if len(labs) == 2 and all(x in _VOL1418 for x in labs) and all(len(x) == 1 for x in got) and len(re.findall(r'\d+', t)) == 2: new = f.replace('\0', got[0][0], 1).replace('\0', got[1][0], 1)
            if new and new != t and new.lower() not in {o.lower() for o, _ in oth}: out[r[0]] = (new, tail)
    for g in grp.values():
        for r, n, q in g:
            if r[0] in want and r[0] not in out and len(g) >= 4 and (x := major1520(r, n, q, [y for y in g if y[0][0] != r[0] and y[0][0] not in want])): out[r[0]] = x
    return out


def behind1520(name, vols):
    """The name of a volume that is to be called '<form> N' (F1520, F1444): the subtitle, '' when it belongs to the series, None = the title stays as it is. vols [(title, number, Hardcover's title)]: the other volumes."""
    line = lambda x: ' '.join(_k(x))
    if name and 2 * len({z for t, z, _ in vols if re.search(rf'(?<!\d){re.escape(z)}:\s+\S', str(t or ''))}) > len({z for _, z, _ in vols}): return None  # review: most of them (a volume that lies here twice counts once) carry their name behind the number ('Sword Art Online 14: Alicization Uniting'): that is the form, it stays
    # 'Spring Log III', 'Unital Ring III': a part of the series with volumes of its own; two others here have it in the title ('Spice and Wolf, Vol. 20: Spring Log III'), a form of their own that stays
    if set((a := _k(name))[:-1]) - _ART and _num(a[-1]) and sum(f" {' '.join(a[:-1])} " in f' {line(t)} ' for t, _, _ in vols) >= 2: return None
    return '' if name and any(f' {line(name)} ' in f' {line(y)} ' for t, _, h in vols for y in (t, h)) else name


def major1520(r, n, q, oth):
    """F1520, one book against the form MOST of its series has ('Jobless Reincarnation 18, Mushoku Tensei' beside 26 'Mushoku Tensei: Jobless Reincarnation, Vol. N' and one 'Recollections'; 'Epilogue' beside 'Spice and Wolf, Vol. N', five of
    them with ': Spring Log III' behind it; 'The Great Cleric: White-Collar Survival in Another World, Vol. 8'): forms1418 wanted ALL of them and gave up at the first exception. Three other volumes and two thirds of them set the form, what
    stands behind a colon after the number is no other form. The book must say its number: (a) series, number and label words are its whole title, in any order; (b) '<series>: <name>, Vol. N'; (c) Hardcover's title is '<series> ... N: <title>'; (d) '<series> N: <name>', also as F890 has just built it.
    The name is the subtitle, unless Hardcover's titles or ours have it on another volume too (then it belongs to the series). r, oth: rows of forms1418, oth [(row, series name, number)] -> (title, subtitle or '') or None"""
    fold_ = lambda x: re.sub(r'\s+', ' ', re.sub(r'(?i)\s*[(\[](?:light |web )?novel[)\]]', '', str(x or ''))).strip(); t = re.sub(r'(?i)\s*\(premium\)$', '', fold_(r[1])); forms = {}; nos = set()
    for x, _, z in oth:
        o = re.sub(r'\s+', ' ', str(x[1] or '')).strip(); nos.add(z); m = re.match(rf'^(.*\D)0*{re.escape(z)}(?=$|:\s)', o)
        if m: forms.setdefault(m[1], set()).add(z)
    f = max(forms, key=lambda x: len(forms[x]), default=''); lab = _VOL1418 | {'vol'}
    if not f or len(forms[f]) < 3 or 3 * len(forms[f]) < 2 * len(nos) or q in nos or not t: return None
    new = f + q; core = set(_k(f)) - lab - _ART; base = set(_k(f)) | set(_k(n)) | lab | _ART; line = lambda x: ' '.join(_k(x))
    if not core or set(core) - set(_k(n)) or line(new) == line(t) and new.lower() == t.lower(): return None  # the form must be the series' own name
    no = lambda ws: [_num(w) or w for w in ws]; w = _k(t); name = None; vol = r'(?:vol(?:ume|\.)?|book|band|part)\s*#?0*'
    left = list(w); [left.remove(b) for b in _k(f) if b in left]; left = [x for x in left if x not in base]
    if no(left) == [q] and set(w) & (core | set(_k(n)) - _ART - lab): name = ''  # (a)
    elif (m := re.match(rf'(?i)^(.+?)\s*(?::|\s[-–—])\s+(.+?),?\s+{vol}(\w+)$', t)) and _num(m[3].lower()) == q and set(_k(m[1])) <= base and core & set(_k(m[1])) and _name(m[2]) and not _numbered(m[2]): name = m[2]  # (b)
    elif (m := re.match(r'^(.+?)(?::|\s[-–—])\s+(\S.*)$', t)) and no([x for x in _k(m[1]) if x not in base]) == [q] and core & set(_k(m[1])) and _name(m[2]) and (not _numbered(m[2]) or len(_k(RE_VOL1380.sub('', m[2]))) > 2): name = m[2]  # (d)
    elif (h := fold_(r[5])) and (m := re.match(rf'^(.+?\D)0*{re.escape(q)}\s*:\s+(.+)$', h)) and core <= set(_k(m[1])) <= base and [x for x in _k(m[2]) if x != 'the'] == [x for x in w if x != 'the'] and _name(t): name = t  # (c)
    if name is None: return None
    name = behind1520(name, [(x[1], z, x[5]) for x, _, z in oth]); return None if name is None else (new, name)


def unwrap1445(t, ser):
    """F1445 ('Thrawn Ascendancy (Book II - Greater Good)' = volume 2 of 'Star Wars: The Ascendancy Trilogy'): the title stands in the bracket behind its number. Only the book's own number, and a word of the series in front.
    Review: what stands in the bracket is a title, not the series ('Red Rising (Book 1 - Red Rising Saga)'). -> title"""
    m = re.fullmatch(r'(?i)(.{3,}?)\s*[(\[](?:book|vol(?:ume|\.)?|band|part|teil)\s+(\w+)\s*(?:\s[-–—]|:)\s+([^()\[\]]+)[)\]]', str(t or '').strip())
    return m[3].strip() if m and _real(m[3]) and not any({w for w in _k(m[3]) if w not in _ART and w not in _LABEL} <= set(_k(n)) for n, _ in ser) and any((_num(m[2].lower()) or _q(m[2])) == _q(q) != '' and {w for w in _k(m[1]) if len(w) > 3} & {w for w in _k(n) if len(w) > 3} for n, q in ser) else str(t or '')


def forms1444(rows, want):
    """F1444, what forms1382 / forms1418 leave: the title of a new volume (from #2 on) says nothing about which one it is, or does not hold the series' name, and the others are called '<form> N' with their own number.
    a) the title is only the beginning of the series' name ('The Haunted Bookstore' #3 in 'The Haunted Bookstore: Gateway to a Parallel Universe', twelve others '..., Vol. N'): four or more others and two thirds of the series.
    b) the folder says exactly this form with this number ('Moon Cradle' in '19 - Sword Art Online 19'): three or more others; the title is the subtitle then.
    c) Hardcover's title of the book does ('The Archer of Beast Woods' = 'The Faraway Paladin: Volume 2'): two or more others.
    A title with a number of its own ('Unital Ring VI, Vol. 27' in '02 - Sword Art Online 2') is another case: nothing. rows [(key, title, [(series, number)], audiobook?, language, folder title, Hardcover's title)] -> {key: (title, subtitle or '')}"""
    grp, out = {}, {}
    for r in rows:
        for n, q in r[2]:
            if _q(q).isdigit(): grp.setdefault((r[3], r[4], ' '.join(_k(n))), []).append((r, n, _q(q)))
    for g in grp.values():
        if len(g) < 3: continue
        for r, n, q in g:
            t = re.sub(r'\s+', ' ', str(r[1] or '')).strip()
            if r[0] not in want or r[0] in out or int(q) < 2 or not t or re.search(r'\d', t) or _numbered(t): continue  # RE_VOL1380 alone finds a 'book' in 'The Haunted Bookstore'
            oth = {(str(x[0][1]).strip(), x[2]) for x in g if x[0][0] not in want and x[2] != q}; forms = {}
            for o, z in oth:
                if m := re.fullmatch(rf'(.*\D)0*{z}', o): forms.setdefault(m[1], set()).add(z)
            taken = {str(x[0][1]).strip().lower() for x in g if x[0][0] != r[0]}; w = _k(t); key_ = [x for x in _k(n) if x not in _ART]; own = re.sub(r'(?i)\s*[(\[][^()\[\]]*\b(?:edition|ausgabe)[)\]]$', '', t)
            if set(key_) <= set(w):  # review: the series' name is no subtitle ('Black Summoner', 'Path of the Berserker II'), of 'Spice & Wolf VII - Side Colors' it is the end; another number than the own one in it: nothing
                if not _left(t, [(n, q)]): continue
                own = next((p for p in re.split(r'\s*:\s+|\s+[-–—]\s+', own)[:0:-1] if _real(p) and not _numbered(p) and not set(_k(p)) <= set(key_) | set(_ART) | _VOL1418), '')
            # the name behind the form follows F1520's three questions ('Fresh Wind' beside 'Sword Art Online 3: Aincrad' ... keeps its title, 'Spring Log VI' too)
            own = behind1520(own, [(x[0][1], x[2], x[0][6]) for x in g if x[0][0] not in want and x[2] != q])
            for f, zs in sorted(forms.items(), key=lambda x: (-len(x[1]), x[0])):
                new = f + q
                if new.lower() in taken or not (set(_k(f)) - _VOL1418 - set(_ART)) <= set(_k(n)) or not set(_k(f)) - _VOL1418: continue
                head = len(w) < len(_k(n)) and [x for x in w if x not in _ART] == key_[:len([x for x in w if x not in _ART])] != []
                if head and len(zs) >= 4 and 3 * len(zs) >= 2 * len({z for _, z in oth}): out[r[0]] = (new, ''); break
                if own is None and not head: break
                if len(zs) >= 3 and _k(r[5]) == _k(new) or len(zs) >= 2 and r[6] and re.match(re.escape(' '.join(_k(new))) + r'(?!\w)', ' '.join(_k(r[6]))): out[r[0]] = (new, '' if head else own); break
    return out


def title1320(t, ser, folder='', hc='', hc_series=(), others=0, parent='', mates=(), mates_f=(), authors=(), folder1st=True):
    """F1320: the title of an e-book WITHOUT an audiobook, freed of what its file or folder put behind (or before) it. ser [(series, number)], folder: the title in the
    folder name, hc: the title of the matched Hardcover book ('' = none: only what needs no witness), hc_series its (name, number), others: volumes of the series
    whose title does not hold the series' name, parent: the series folder, mates: titles of its other volumes, mates_f: their folder titles, folder1st: the first look at a new file, where the folder's title counts (F1380; a finished book keeps 'The Skrayling Tree: The Albino in America'). -> (title, subtitle for an empty field or '') or None"""
    t0 = t = re.sub(r'\s+', ' ', str(t or '')).strip(); folder, hc = (re.sub(r'\s+', ' ', str(x or '')).strip() for x in (folder, hc)); sub = ''; ser = [(str(n), str(q or '')) for n, q in ser if n]
    if not t: return None
    t = light2218(t)
    t, folder = unwrap1445(t, ser), unwrap1445(folder, ser)
    if m := re.match(r'^-\d{1,2}\s+-\s+(.+)$', t): t = m[1]  # '-1 - Four Shifters and a Stranger'
    split_ = lambda x: (x.partition(': ')[0], x.partition(': ')[2])
    is_ser = lambda x: any(_same(x, n) or _same(re.sub(r'(?i)^the\s+', '', x), re.sub(r'(?i)^the\s+', '', n)) for n, _ in ser)
    # not 'Leia, Princess of Alderaan', 'Mother of Learning Arc 2', 'Chapterhouse Dune' (only the series name behind the colon)
    if hc and _same(hc, t) and ': ' not in t and ' - ' not in t and t.lower().startswith(split_(hc)[0].lower() + ' ') and split_(hc)[1] and not re.match(r'(?i)(?:arc|vol|volume|book|part|band|teil)\b\.?\s*\w+$', split_(hc)[1]) \
            and not ((k := _left(split_(hc)[1], ser)) and k[1] and not k[0]): t = hc  # the folder has no colon: 'Songs of the Sun Eater Tales From The Sun Eater Universe'
    if (m := re.match(r'(?i)^(.{3,}?)[\s:(–-]+star wars legends\)?$', t)) and _real(m[1]) and any(_w(n)[:2] == ['star', 'wars'] for n, _ in ser) and not re.search(r'(?i)^star wars$', m[1]): t = m[1]  # 'The Force Unleashed Star Wars Legends'; without a series the label is the franchise rule's only proof ('Shadows of the Empire: Star Wars Legends' lost its umbrella)
    elif m and _real(m[1]) and _w(m[1])[-2:] != ['star', 'wars'] and ':' not in t and ' - ' not in t: t = f"{m[1].rstrip(' (')}: Star Wars Legends"  # a folder name lost the colon: with it the franchise rule reads the umbrella in the same run
    m = re.match(r'^([^:]+?)(?::|\s[-–])\s+(.+)$', t); import abs_series as Q
    if m and Q.umbrella_series692(m[1]) and not _w(m[1])[:2] == ['star', 'wars'] and _real(m[2]) and _w(folder)[:len(_w(m[2]))] == _w(m[2]): t = m[2]  # 'Forgotten Realms: Homeland' in '01 - Homeland - Legend of Drizzt'
    if (m := RE_FILE1381.match(t) or re.match(r'(?i)^(.+?\w),\s+[^,:]*\bedition$', t)) and _k(m[1]) == _k(folder): t = m[1]  # 'Apotheosis, Remastered Edition'; the file's own count of its parts; the folder has the title
    if x := ad_label(t, ser): t = x
    if folder1st and (r := folder1380(t, folder, ser, mates_f, hc, authors, parent)): t, sub = r  # F1380
    if (x := plain_label(t, ser)) and not label_needed2871(t, x, ser, hc, hc_series, [*mates, *mates_f], folder1st): t = x  # F2871
    if x := lead1381(t, ser, folder, hc, others, mates): t, sub = x, sub or (g[1] if (g := re.search(r':\s*\((An?\s[^()]*)\)$', t0)) and not _numbered(g[1]) else '')  # '...: (A Progression Fantasy Epic)'
    if folder1st and (r := folder1380(t, folder, ser, mates_f, hc, authors, parent)): t, sub = r[0], sub or r[1]  # 'Dear Spellbook, Volume 2: Wizard - A Time Loop Progression Adventure'
    # 'The High Republic - Race to Crashpoint Tower' in 'Star Wars - The High Republic (Middle Grade)': the folder is the line of the franchise
    p_ = _w(re.sub(r'\s*\([^()]*\)$', '', re.sub(r'(?i)^star wars\W+', '', parent or ''))) if re.match(r'(?i)star wars\W+\w', parent or '') else []
    # the other volumes must show that the line is no part of the titles: 'From a Certain Point of View: Return of the Jedi' became 'Return of the Jedi'
    if len(p_) >= 2 and _w(t)[:len(p_)] == p_ and mates and not any(_w(x)[:len(p_)] == p_ for x in mates) and (m := re.match(r'(?i)^' + r'\W+'.join(p_) + r"\W+(?=[A-Z])(.+)$", t)) and _real(m[1]): t = m[1]
    for _ in range(3):
        if g := genre_tail(t, ser): t, sub = g[0], sub or g[1]; continue
        if x := label_tail(t, ser, folder): t = x; continue
        break
    h_, r_ = split_(t)
    if hc and r_ and _real(h_) and not is_ser(h_):
        k = _left(r_, ser)
        # 'Tales From The Sun Eater Universe' / 'How Power and Politics in Space Will Change Our World': Hardcover has the same two parts, the second one describes the book
        if _same(hc, t) and (k and k[1] and k[0] and set(k[0]) <= {'tales', 'stories', 'from', 'universe', 'world', 'set', 'novella', 'prequel', 'short'} or re.match(r'(?i)(?:how|why|what)\s+(?:\S+\s+){3,}', r_)): t, sub = h_, sub or r_
    if folder and hc:
        m = re.match(r'^(.+?)\s*(?::|\s[-–])\s+(.+)$', t)
        if m and _same(m[1], folder) and (_same(hc, folder) or _same(split_(hc)[0], folder)) and re.match(r'(?i)(?:an?|how|why|the)\s', m[2]) and not re.search(r'\d', m[2]) and (not is_ser(folder) or {q for n, q in ser if _same(n, folder)} == {'1'}) and not _same(hc, t): t, sub = m[1], sub or m[2]  # 'Mythos: A Retelling of the Myths of Ancient Greece'
        if _same(folder, hc) and len(_w(t)) > 1 and re.match(r'(?i)^(?:an?|the)\s', folder) and _w(folder)[1:] == _w(t): t = folder  # 'Promised Land'
    if others >= 2 and folder and _real(folder):
        for n, _ in ser:
            if not Q.franchise_series692(n) and _w(t) == _w(n) + _w(folder) and not is_ser(folder) and folder[:1].isupper(): t = folder  # 'Drachenelfen Die letzten Eiskrieger' in '04 - Die letzten Eiskrieger'
    if hc and is_ser(t) and _real(hc) and not is_ser(hc) and hc_series and ': ' not in hc:
        # 'The Dragon's Blade' #3: file and folder hold only the series; the Hardcover book of this author counts as the same volume of the same series
        for n, q in ser:
            if q not in ('', '0', '1') and _skey(n) == _skey(t) and _skey(hc_series[0]) == _skey(n) and _num(str(hc_series[1]).split('.0')[0]) == q: t = hc; break
    return (t, sub) if t != t0 and t else None


def people1396(authors, folder):
    """F1396: the file's author field in a shop's form, the folder's author among what it holds - 'Andrew Rowe, Mallory Reaves' as ONE name (it became 'Mallory Reaves Andrew Rowe'), 'Rovelli, Carlo, Carnell, Simon, Segre, Erica',
    'Blood Pact # Dan Abnett', 'Herman Pontzer PhD'. Only when a piece is exactly the folder's author. -> authors or None"""
    fw = _k(folder); a = [str(x or '').strip() for x in authors or []]; ps = [p.strip() for p in ', '.join(a).split(',') if p.strip()]
    if len(fw) < 2 or any(_k(x) == fw for x in a): return None
    if len(a) == 1 and '#' in a[0] and _k(a[0].split('#')[-1]) == fw: return [folder]
    first = lambda x: sorted(dict.fromkeys(x), key=lambda p: _k(p) != fw)  # the folder's author leads ('Mike Caliban, Wolfe Locke' in 'Wolfe Locke/')
    if len(a) == 1 and len(ps) >= 2 and any(_k(p) == fw for p in ps) and all(len(p.split()) >= 2 for p in ps): return first(ps)
    if len(a) == 1 and len(ps) >= 4 and len(ps) % 2 == 0 and any(_k(f'{f} {l}') == fw for l, f in zip(ps[::2], ps[1::2])) and not any(re.fullmatch(r'(?i)(?:jr|sr|ph\.?d|m\.?d)\.?', p) for p in ps): return first(f'{f} {l}' for l, f in zip(ps[::2], ps[1::2]))
    b = [re.sub(r'(?i),?\s+(?:ph\.?\s?d|m\.?d|psy\.?d)\.?$', '', x) for x in a]
    return b if b != a and any(_k(x) == fw for x in b) else None


def once1443(authors, folder):
    """F1443 ('Inversions' by 'Iain Banks, Iain M Banks' in 'Iain M. Banks/'): one person twice, with and without the middle initial, and the folder has one of the two: that spelling stays, once. Not 'Tim Berra' / 'Tim M Berra Jr'
    (the suffix differs: father and son), not two different initials. -> authors or None"""
    a = list(authors or []); f = next((x for x in a if _k(x) == _k(folder)), None); p = person1420(folder)
    if not f or not p: return None
    out = [x for x in a if x == f or not (same_person1420(x, folder) and (q := person1420(x)) and q[3] == p[3] and q[2] != p[2])]
    return [folder if x == f and [w for w in re.split(r'[\s.]+', folder) if w] == [w for w in re.split(r'[\s.]+', f) if w] else x for x in out] if len(out) < len(a) else None


def reader1405(authors, folder, reads, works):
    """F1405 ('Stranger in a Strange Land' by 'Larry McKeever, Robert A. Heinlein': the file was made from his recording): a further name that leads no book and is author of no other one here, but reads audiobooks of two other
    authors, is the narrator. An author who reads his own books or those of his partner (Ann Druyan, Owen King) stays. reads(name): the author lists of the audiobooks he reads, works(name): his other books. -> authors or None"""
    a = list(authors or []); fw = _k(folder)
    if len(a) < 2 or not any(_k(x) == fw for x in a): return None
    mine = {tuple(_k(x)) for x in a}; no = set()
    for x in a:
        r = [{tuple(_k(y)) for y in v} for v in reads(x)]
        if _k(x) != fw and len(_k(x)) >= 2 and not works(x) and len({min(v) for v in r if v and not v & mine}) >= 2 and not any(v & mine for v in r): no.add(x)
    return [x for x in a if x not in no] if no else None


def typo1383(authors, folder, count):
    """F1383 ('Tm Elliot' in the file, folder 'Tom Elliot', nine other volumes by Tom Elliot): one letter is missing, too many or another one in the FIRST name, the surname is the folder's, two or more other
    books here are by the folder's author and none by the file's. Initials are no typo ('J. Smith'), nor are two names with another first letter ('Dan' / 'Ian'). count(name): the books by it. -> authors or None"""
    a = list(authors or []); fw = _k(folder); i = [i for i, x in enumerate(a) if _k(x) != fw]
    if len(fw) < 2 or any(_k(x) == fw for x in a) or count(folder) < 2: return None
    for i in i:
        w = _k(a[i])
        if len(w) != len(fw) or w[1:] != fw[1:] or min(len(w[0]), len(fw[0])) < 2 or max(len(w[0]), len(fw[0])) < 3 or w[0][0] != fw[0][0] or count(a[i]): continue
        x, y = sorted((w[0], fw[0]), key=len)
        if len(y) - len(x) == 1 and any(y[:j] + y[j + 1:] == x for j in range(len(y))) or len(x) == len(y) and (sum(p != q for p, q in zip(x, y)) == 1 or sorted(x) == sorted(y) and sum(p != q for p, q in zip(x, y)) == 2): return [*a[:i], folder, *a[i + 1:]]
    return None


def person1420(name):
    """'Elio M. García Jr' -> ('elio', 'garcia', ('m',), 'jr'): first name, the rest without middle initials, the initials, Jr / Sr. None without a written-out first and last name ('V. E. Schwab')."""
    w = _k(re.sub(r"[.,]", ' ', re.sub(r"['’]", '', str(name or '')))); suf = w.pop() if len(w) > 2 and w[-1] in ('jr', 'sr', 'junior', 'senior', 'ii', 'iii') else ''
    if len(w) < 2 or len(w[0]) < 2 or len(w[-1]) < 2: return None
    return w[0], ' '.join(x for x in w[1:] if len(x) > 1), tuple(x for x in w[1:] if len(x) == 1), {'junior': 'jr', 'senior': 'sr'}.get(suf, suf)


def same_person1420(a, b):
    """F1420: two spellings of one person: accents, a middle initial or 'Jr' on one side only. Two DIFFERENT initials or suffixes, another letter ('Brian Greene' / 'Brian Keene') or a whole middle name are two people. -> bool"""
    a, b = person1420(a), person1420(b)
    return bool(a and b) and a[:2] == b[:2] and (not a[2] or not b[2] or a[2] == b[2]) and (not a[3] or not b[3] or a[3] == b[3])


def credited1420(name, credits, others=()):
    """F1420 ('Elio M. García Jr' at Audible, 'Elio M. García' at Hardcover, 'The Rise of the Dragon'; 'Michael T Anderle' / 'Michael Anderle', 'Raid'): Hardcover's entry of this very book names this person as Author in another
    spelling. Exactly one of ALL its people (any role) and none of the book's other authors may fit: father and son, both credited, are not joined. credits [(name, role)] -> bool"""
    fit = [(n, r) for n, r in credits if same_person1420(name, n)]
    return len({n for n, _ in fit}) == 1 and all(r == 'Author' for _, r in fit) and not any(o != name and same_person1420(name, o) for o in others)


def library_form1420(name, forms):
    """The spelling this library already uses for the person ('Michael T Anderle' or 'Michael Anderle'); forms {spelling: books}. Two people who both fit (Jr and Sr) say nothing. -> name"""
    if name in forms or not (fit := [n for n in forms if same_person1420(name, n)]): return name
    return max(fit, key=lambda n: (forms[n], n)) if all(same_person1420(x, y) for x in fit for y in fit) else name


def typo_name1403(a, b):
    """F1403: one name with one letter wrong in ONE word of three or more, the first letters are the same and every other word, of which one is no initial: 'Phill' / 'Phil Kelly'. Not 'Brian Greene' / 'Brian Keene',
    'Jennifer Kim' / 'Lim' (another first letter), 'Tom Holland' / 'Hollander' (two letters). Alike is no proof: ebook_meta.witness1403."""
    x, y = _k(a), _k(b); d = [(p, q) for p, q in zip(x, y) if p != q]
    return len(x) == len(y) >= 2 and len(d) == 1 and min(map(len, d[0])) >= 3 and d[0][0][0] == d[0][1][0] and any(p == q and len(p) > 1 for p, q in zip(x, y)) and mod()._one_edit(*d[0])


def _skey(n): return [w for w in _w(n) if w not in ('the', 'series', 'saga')]


# ------------------------------------------------------------------------------------------------ F1323 / F1324: series of a book beside its other volumes
def _q(x):
    x = re.sub(r'^0+(?=\d)', '', str(x or '').strip()); return re.sub(r'\.0+$', '', x)


def _f(x): return float(x) if re.fullmatch(r'\d+(?:\.\d+)?', _q(x)) else None


def series_plan(rows, umbrella=lambda n: False, clean=lambda n: n):
    """F1323 / F1324: what the other volumes in the library prove about a book's series. rows: one dict per book of both libraries: k (key), t (folded title; the same title
    or the same 'series folder / number' = one work in two editions), au (author
    surnames), la (language or ''), ser [(name, number)], dir (series folder 'author/series', '' = none), no (its 'NN - '), rg (its 'A-B - '), two (the title joins two names), fs (name of that folder), fix (may be changed),
    raw (its own first run is not over: it can speak against a change, never for one), new (its first run is this one: its series is the file's word). clean: a series name without shop words.
    F1323 (raw-import bench 2026-12-24) one series under two names: 'Mickey Haller' #2 beside 'Lincoln Lawyer' #2, 'Lightbringer Saga' #2 beside 'Licht-Saga' #2 on the German book - the name no
    other volume carries goes; 'Pern Pass 3' #3 in 'Pern/19', 'Realist Hero' in the folder of 'How a Realist Hero Rebuilt the Kingdom' - every other volume of the folder has the series, the number is the folder's.
    F1324 the wider series every other volume of the book's own one carries ('The Fall of Shannara' #2 -> 'Shannara (Chronological Order)' #28), its number by the one distance all others show.
    -> {key: (new series, reason)}"""
    out, carry, dirs, up, all_au = {}, {}, {}, {}, {}

    def root(x):
        while up.setdefault(x, x) != x: x = up[x]
        return x
    for r in rows:
        ids = [('t', r['t'], a) for a in r['au']] + ([('d', r['dir'], _q(r['no']))] if r['dir'] and r['no'] else []) or [('k', r['k'])]
        for i in ids[1:]: up[root(i)] = root(ids[0])
        r['w'] = ids[0]
    for r in rows: r['w'] = root(r['w'])
    for r in rows:
        for n, q in r['ser']: carry.setdefault(n.lower(), {}).setdefault(r['w'], []).append((r, _q(q))); all_au.setdefault(n.lower(), set()).update(r['au'])
        if r['dir']: dirs.setdefault(r['dir'], {}).setdefault(r['w'], []).append(r)
    names_ = lambda r: {n.lower() for n, _ in r['ser']}
    others = lambda n, r: {w: v for w, v in (carry.get(n.lower()) or {}).items() if w != r['w'] and any(x['au'] & r['au'] for x, _ in v)}
    lang_ = lambda a, b: not a['la'] or not b['la'] or a['la'] == b['la']
    ripe = lambda d: {w for w, v in d.items() if any(not (x[0] if isinstance(x, tuple) else x).get('raw') for x in v)}  # works that may prove something
    near = lambda d, r: {w for w in ripe(d) if any(lang_(x[0] if isinstance(x, tuple) else x, r) for x in d[w])}  # ... in the book's own language: a German e-book gets no name only English books carry
    held = lambda n, q, r: any(q_ == q and lang_(x, r) for v in others(n, r).values() for x, q_ in v)
    key = lambda n: [w for w in _w(re.sub(r'\s*\([^()]*\)\s*$', '', n)) if w not in _ART and w not in ('series', 'saga', 'reihe', 'light', 'novel')]
    inside = lambda a, b: bool(a and b) and len(''.join(a)) >= 4 and (set(a) <= set(b) or set(b) <= set(a) and len(''.join(b)) >= 4)

    def plain(n, r):
        """F1406: "Morris' Theodore Roosevelt" by Edmund Morris in the folder 'Theodore Roosevelt' -> 'Theodore Roosevelt', else None."""
        m = next((m for a in r['au'] if (m := re.match(rf"(?i)^(?:\S+ ){{0,2}}{re.escape(a)}['’]s?\s+(\S.*)$", n))), None); return m[1] if m and key(m[1]) and key(m[1]) == key(r['fs']) else None

    def renamed(q, y, r, mates):
        """F1384 ('The Saxon Stories' #2 in 'Last Kingdom (formerly Saxon Tales)/02 - The Pale Horseman'): no word in common, but the book's own number is the folder's, and the volume before it stands here
        in the folder's series without the other name - a line of its own would have begun with that one. #1 proves nothing ('Iron Covenant' #1 = 'Kate Daniels' #11)."""
        q = _q(q); return q.isdigit() and int(q) >= 2 and q == _q(r['no']) and any(n.lower() == y.lower() and _q(p) == str(int(q) - 1) for v in mates.values() for b in v for n, p in b['ser'])
    for r in rows:
        ser, why = [(n, str(q or '')) for n, q in r['ser']], []
        if not r['fix'] or not ser or not r['au'] or any(umbrella(n) for n, _ in ser): continue
        mates = {w: v for w, v in (dirs.get(r['dir']) or {}).items() if w != r['w'] and any(x['au'] & r['au'] for x in v)} if r['dir'] else {}
        # '1-3 - His Dark Materials' (ABS and Hardcover's position: #1): the omnibus holds the volumes its folder names, all 23 of the library have it that way
        if r.get('rg'):
            lo = r['rg'].split('-')[0]; i = [i for i, (n, q) in enumerate(ser) if _q(q) in ('', lo) and key(n) and key(n) == key(r['fs'])]
            if len(i) == 1: ser[i[0]] = (ser[i[0]][0], r['rg']); why.append(f"'{ser[i[0]][0]}' #{r['rg']} (the folder's volumes)")
        # F1406 (raw-import bench: 'Theodore Roosevelt' by Edmund Morris, three volumes imported together: two files say "Morris' Theodore Roosevelt", the folder 'Theodore Roosevelt'): the author's name in front is a shop's way to
        # tell two series apart; when the folder is called by the rest, that is the series
        for i, (n, q) in enumerate(ser):
            p = plain(n, r)
            if not p or p.lower() in {x.lower() for x, _ in ser} or held(p, _q(q), r): continue
            ser[i] = (next((x for v in (carry.get(p.lower()) or {}).values() for b, _ in v for x, _ in b['ser'] if x.lower() == p.lower()), p), _q(q)); why.append(f"'{n}' -> '{ser[i][0]}' (the author's name in front; the folder)")
        # 'A Jack Ryan Novel' #27 by a new author of the line: the library's 'Jack Ryan' (several authors), the number is free
        for i, (n, q) in enumerate(ser):
            c = str(clean(n) or ''); v = {w: b for w, b in (carry.get(c.lower()) or {}).items() if w != r['w']}
            if c.lower() == n.lower() or not _q(q) or c.lower() in names_(r) or len(near(v, r)) < 2 or len(carry.get(n.lower()) or {}) > 1 \
                    or not (all_au[c.lower()] & r['au'] or not set.intersection(*(set().union(*(x['au'] for x, _ in b)) for b in v.values())) or len(all_au[c.lower()]) >= 4) \
                    or any(q_ == _q(q) for b in v.values() for _, q_ in b): continue
            ser[i] = (next(x for b in v.values() for y, _ in b for x, _ in y['ser'] if x.lower() == c.lower()), q); why.append(f"'{n}' -> '{ser[i][0]}' (the library's name)")
        # two names, one number
        for x, qx in list(ser):
            for y, qy in ser:
                if x == y or not _q(qx) or _q(qx) != _q(qy) or (x, qx) not in ser: continue
                oy, ox = others(y, r), others(x, r); q = _q(qx)
                if len(near(oy, r)) < 2 or any(x.lower() in names_(b) for v in oy.values() for b, _ in v): continue
                foreign = ox and r['la'] and all(b['la'] and b['la'] != r['la'] for v in ox.values() for b, _ in v) and key(y) == key(r['fs'])
                if ox and not foreign: continue
                before = q.isdigit() and int(q) >= 2 and any(q_ == str(int(q) - 1) for v in oy.values() for _, q_ in v)  # a series of its own would have its number 1 among them
                # F1449 ('Assassin': 'Hero of Darkness' #1, the old name, beside 'Darkblade' #1 in 'Darkblade/01 - ...'): at volume 1 the one BEHIND it speaks - a series of its own would go on there; only in the folder of y
                if not before and q == '1' and key(y) == key(r['fs']) and _q(r['no']) == '1' and r.get('new') and len(near(oy, r)) >= 3: before = any(q_ == '2' for w in near(oy, r) for _, q_ in oy[w])  # review: a volume 2 that is new itself proves nothing
                if before or inside(key(x), key(y)): ser.remove((x, qx)); why.append(f"'{x}' is '{y}' under another name"); break
        # every other volume of the folder has a series this book lacks, and the book's own one is on no other book
        if len(near(mates, r)) >= 2 and r['no'] and _f(r['no']) is not None:
            all_ = set.intersection(*(set.intersection(*(names_(b) for b in v)) for v in mates.values())) - {n.lower() for n, _ in ser}
            cand = [y for y in all_ if not umbrella(y) and not plain(y, r)]
            y = cand[0] if len(cand) == 1 else next((c for c in cand if key(c) == key(r['fs'])), None)
            # the folder's number is the number of that series on the others
            # F1406: volume 1 with the folder's own 'Theodore Roosevelt' got the "Morris' Theodore Roosevelt" of the two volumes imported WITH it, a name nobody had proven. Volumes that were here before have the library's name
            # ('Hercule Poirot' in 'A Hercule Poirot Mystery/', 'Green Town' in 'GreenTown/'): that one wins
            if y and key(y) != key(r['fs']) and any(key(n) == key(r['fs']) for n, _ in ser) and all(b.get('new') for v in mates.values() for b in v): y = None
            if y and all(any(n.lower() == y and _q(q) == _q(b['no']) for n, q in b['ser']) for v in mates.values() for b in v if b['no']) and not held(y, _q(r['no']), r):
                y_ = next(n for v in mates.values() for b in v for n, _ in b['ser'] if n.lower() == y); alone = [(n, q) for n, q in ser if not others(n, r) and (inside(key(n), key(y_)) or renamed(q, y_, r, mates))]
                if len(alone) == 1:
                    (n, q), = alone; i = ser.index((n, q)); sub_ = ':' in n and _q(q) != _q(r['no'])
                    ser[i:i + 1] = [(y_, _q(r['no']))] + ([(n, q)] if sub_ else []); why.append(f"'{n}' -> '{y_}' #{_q(r['no'])} (every other volume of the folder)")
        # the wider series
        for s, qs in list(ser):
            os_ = others(s, r); k = _f(qs)
            if k is None or not near(os_, r): continue
            for u in sorted(set.intersection(*(set.intersection(*(names_(b) for b, _ in v)) for v in os_.values())) - {s.lower()}):
                # F1455 ('Mort': 'Discworld: Death' #1, all four others are 'Discworld' too, 4 - 11 - 16 - 26: no distance holds): Hardcover's own place of the book in exactly this wider series, a number no other book has.
                # Review: where ONE distance holds between the others' two numbers, the library's own count decides, not Hardcover's; "Captive's War" / "The Captive's War" are one series, no wider one
                hc_ = r.get('hc') or (); d_ = {b_ - a_ for v in os_.values() for b, q in v if (a_ := _f(q)) and (b_ := _f(next(q2 for n2, q2 in b['ser'] if n2.lower() == u))) is not None}
                # and as F1481 asks (the same case under two names): Hardcover's list must not count the library's volumes of this series differently, one in ten at most
                same_ = {w: any(x) for w, v in (carry.get(u) or {}).items() if w != r['w'] and (x := [_f(b['hc'][1]) == _f(q_) for b, q_ in v if q_ and len(b.get('hc') or ()) == 2 and _f(b['hc'][1]) is not None and key(b['hc'][0]) == key(u)])}
                # review: 'Shannara' at Hardcover and 'Shannara (Chronological Order)' here are two counts: under a name that is not the same to the word a volume here must prove the count
                off_ = 10 * sum(not x for x in same_.values()) > len(same_) or not same_ and [w for w in _w(hc_[0] if hc_ else '') if w not in _ART] != [w for w in _w(u) if w not in _ART]
                if len(hc_) == 2 and not off_ and key(u) not in [key(n) for n, _ in ser] and not umbrella(u) and len(ripe(os_)) >= 2 and len(d_) != 1 and key(hc_[0]) == key(u) != key(s) and (p_ := _f(hc_[1])) and p_ >= 1 and all(_q(q2) for v in os_.values() for b, _ in v for n2, q2 in b['ser'] if n2.lower() == u) \
                        and not any(q_ == f'{p_:g}' and lang_(x, r) for w, v in carry[u].items() if w != r['w'] for x, q_ in v): ser.append((next(n for v in os_.values() for b, _ in v for n, _ in b['ser'] if n.lower() == u), f'{p_:g}')); why.append(f"+ '{ser[-1][0]}' #{p_:g} (every other volume of '{s}' has it, the number is Hardcover's)"); continue
                have = next((i for i, (n, _) in enumerate(ser) if n.lower() == u), None)
                # F1395 ('The Talismans of Shannara': the file's 'Shannara' #8 became 'Shannara (Chronological Order)' #8, 'The Elfstones' has that one; its trilogy says #17): a number another book holds is no obstacle
                if have is not None and _q(ser[have][1]) and not held(ser[have][0], _q(ser[have][1]), r) or umbrella(u): continue
                name = next(n for v in os_.values() for b, _ in v for n, _ in b['ser'] if n.lower() == u)
                if [w for w in _w(name) if w not in _ART] == [w for w in _w(s) if w not in _ART]: continue  # "Captive's War" / "The Captive's War": one series, no second entry
                ou = others(name, r)
                # an unnumbered wider series proves nothing: 'The Frugal Wizard's Handbook' is no Cosmere book though all other 'Secret Projects' are (so 'Solar Cycle' on 'Calde of the Long Sun' stays open)
                pairs = {(_f(q), _f(next(q2 for n2, q2 in b['ser'] if n2.lower() == u))) for v in os_.values() for b, q in v}
                if not (ripe(ou) - set(os_)) or any(None in p for p in pairs): continue  # the wider one has volumes outside the own series, every volume its number
                if k >= 1: pairs = {p for p in pairs if p[0]}  # a prequel #0 stands elsewhere: 'First King of Shannara' is #0 and #9, the trilogy #1 - #3 is #11 - #13
                d = {b - a for a, b in pairs}
                if len(d) != 1 or not pairs or len(ripe(os_)) < 2 and not (d == {0.0} and set(key(name)) & set(key(s))): continue
                if (k != int(k) or k < 1) and d != {0.0}: continue  # 'First King of Shannara' (#0) is no #10; 'The Inheritance' (Rain Wild #0.5): where a story stands in the wider count nobody has said
                n_ = k + next(iter(d)); a_ = min((a for a, _ in pairs), key=lambda a: abs(a - k)); lo, hi = sorted((k, a_))
                if n_ <= 0 or abs(k - a_) > 1 and any(float(i) not in {a for a, _ in pairs} for i in range(int(lo) + 1, int(hi + 0.999))): continue
                # a volume of another line between this one and the nearest known one: the distance does not hold here (Discworld)
                if any(q2 is not None and min(n_, n_ + a_ - k) <= q2 <= max(n_, n_ + a_ - k) and s.lower() not in names_(b) for v in ou.values() for b, qq in v for q2 in [_f(qq)]): continue
                no = f'{n_:g}'
                if held(name, no, r): continue
                if have is None: ser.append((name, no))
                else: ser[have] = (ser[have][0], no)
                why.append(f"+ '{name}' #{no} (every other volume of '{s}')")
        if why and ser and sorted((n, _q(q)) for n, q in ser) != sorted((n, _q(q)) for n, q in r['ser']): out[r['k']] = (ser, '; '.join(why))
    return out


def row(key, title, authors, language, series, path, fix, mod=None, raw=False, new=False):
    """One book for series_plan; path: with the author folder ('.../ebooks/Author/Series/NN - Title' or relPath)."""
    p = [x for x in str(path or '').replace('\\', '/').split('/') if x]; r_ = next((i for i, x in enumerate(p) if x in ('audiobooks', 'non_fiction_audiobooks', 'ebooks', 'non_fiction_books', 'manga')), -1); p = p[r_ + 1:]
    m = re.match(r'^(\d+(?:\.\d+)?)\s+-\s+', p[-1]) if p else None; g = re.match(r'^(\d+(?:\.\d+)?)-(\d+(?:\.\d+)?)\s+-\s+', p[-1]) if len(p) >= 3 else None; la = (mod or A).map_language(language) if language and (mod or A) else language
    return {'k': key, 't': ' '.join(_w(title)), 'two': bool(re.search(r'(?i)[&+/]|\b(?:and|und)\b', str(title or ''))), 'au': {(_w(a) or [''])[-1] for a in authors or []} - {''}, 'la': str(la or '').lower(), 'ser': [(str(n), str(q or '')) for n, q in series if n],
            'dir': '/'.join(p[:-1]).lower() if len(p) >= 3 else '', 'fs': p[-2] if len(p) >= 3 else '', 'no': m[1] if m else '', 'rg': f'{_q(g[1])}-{_q(g[2])}' if g and float(g[1]) < float(g[2]) else '', 'fix': fix, 'raw': raw, 'new': new}


# F1430 ('Iron Fist', 2026-12-24: author AND narrator 'NLS BARD Program', the library service for the blind that made the recording): credits that name nobody. Lists for two uses: `nobody1430` when the
# folder names a person instead, `strict` when the credit only stands BESIDE a person ('Bill Press', 'Frank Library' may be people). 'Various' / 'Anonymous' as author and a cast as narrator are answers, not errors.
_NOBODY1430 = frozenset(('nls bard bardprogram nlsbard nlsbardprogram nlstalkingbooks nlstalkingbook talkingbooks nationallibraryservice libraryofcongress libraryofcongressrecording audible audiblestudios audibleoriginals '
                         'audiblecom audiobook audiobooks ebook ebooks librivox librivoxvolunteers librivoxcommunity librivoxorg graphicaudio graphicaudiollc projectgutenberg gutenberg calibre unknown unknownauthor unknownartist unknownnarrator '
                         'unknownreader nn notspecified notavailable na none tba tbc tbd tobeannounced tobeconfirmed author narrator reader artist autor sprecher unbekannt unbekannterautor unbekannterautorin podiumaudio '
                         'tantoraudio tantormedia harperaudio penguinaudio macmillanaudio hachetteaudio blackstoneaudio blackstonepublishing brillianceaudio recordedbooks randomhouseaudio listeninglibrary bolindaaudio '
                         'soundbooththeater thegreatcourses greatcourses theteachingcompany dreamscapemedia bbcaudio bbcradio naxosaudiobooks simonschusteraudio audibleverlag derhorverlag derhoerverlag argonverlag lubbeaudio luebbeaudio randomhouseaudiodeutschland').split())
_CAST1430 = frozenset('fullcast afullcast thefullcast thefullcastfamily graphicaudiocast'.split())
RE_ADDRESS1430 = re.compile(r'(?i)@|\bhttps?:|\bwww\.|\w\.(?:com|org|net|info|io|cc|ru|to)\b|^audioz$|^mobilism$')
RE_SERVICE1430 = re.compile(r'\bNLS\b|\bBARD (?:Program|PROGRAM|Talking)|(?i:\bnational library service\b|\blibrary of congress\b|\btalking books?\b|\blibri\s?vox\b|\bgraphic\s?audio\b|\bproject gutenberg\b|^(?:read|narrated|recorded|uploaded|ripped|encoded|produced|gelesen) (?:by|von)\b)')
RE_FIRM1430 = re.compile(r'(?i)\S\s+(?:audio|audio\s?books?|books|publish(?:ing|ers?)|press|(?:h[oö]e?r)?verlag|h[oö]e?rb[uü]e?ch(?:er)?|media|studios?|productions?|publications?|entertainment|recordings?|records|library|program(?:me)?|llc|inc|ltd|gmbh|group|network|foundation)\.?$')
RE_LOOSE1430 = re.compile(r'(?i)^\S+\s+(?:press|books?|media|library|records|group|studio|program)$')  # two words: may be a surname


def nobody1430(name, reader=False, strict=False):
    k = ''.join(_k(name))
    if not k: return True
    if k in _CAST1430: return not reader  # a cast reads, it does not write
    if k in _NOBODY1430 or RE_ADDRESS1430.search(str(name)) or RE_SERVICE1430.search(str(name)): return True
    return bool(RE_FIRM1430.search(str(name).strip())) and not (strict and RE_LOOSE1430.match(str(name).strip()))


def folder_person1430(folder, title='', series=()):
    """The author the folder names ('Allston, Aaron' too), or '' when it names none: a producer, the title, the series, two people in one name."""
    f = str(folder or '').strip()
    if m := re.fullmatch(r"([^\s,]+),\s*([^,]+)", f): f = f'{m[2]} {m[1]}'
    return '' if not f or ',' in f or '_' in f or ' - ' in f or re.search(r'(?i)\s(?:&|\+|and|und)\s', f) or nobody1430(f) or _k(f) in [_k(x) for x in (title, *series) if x] or _k(f)[0] in ('various', 'verschiedene', 'diverse', 'anonymous', 'anonym', 'anthology', 'anthologies') else f


def _latin(x): return not re.search(r'[^\W\d_a-zA-Z\u00c0-\u024f]', str(x))


def akin1430(a, b):
    """Two names that may be one person: a shared word of 3+ letters, the same initials, one written like the other ('Dostojewski' / 'Dostoevsky'), another script, a pen name in one word."""
    import difflib
    x, y = _k(a), _k(b)
    if not x or not y or x == y or not _latin(a) or not _latin(b) or {w for w in x if len(w) > 2} & {w for w in y if len(w) > 2}: return True
    return len(x) < 2 or len(y) < 2 or difflib.SequenceMatcher(None, ''.join(x), ''.join(y)).ratio() >= 0.65 or difflib.SequenceMatcher(None, x[-1], y[-1]).ratio() >= 0.7


RE_NO_NAME1430 = re.compile(r'(?i)\S\s(?:of|the|to|in|on|at|for|from|with|des|der|im|vom)\s\S')  # inside a name only a title has these ('Guns of Tanith', not 'The Dalai Lama')


def fits1431(title, folder_title):
    """The file calls itself like the folder ('Star Wars - X-Wing [06] Iron Fist' in '06 - Iron Fist'). Another title AND another author = another book lies there: its author is no slip of the tags, nobody renames it."""
    t, f = set(_k(title)), set(_k(folder_title)); return bool(t and f and (t <= f or f <= t))


def people1430(authors, narrators, folder, readers=(), title='', series=(), twin=(), folder_title=''):
    """F1430 - F1432: author and narrators of a new book before anything is searched with them. folder: the author folder, readers: the folder's {narrators}, twin: the authors of the other edition in the same folder.
    F1430 a credit that names nobody, or the book's / series' own name in the author field ('Guns of Tanith'), gives way to the folder's person; beside a person it only goes - the own name only when no person can be called so
    ('Dolly Parton' by 'Dolly Parton, Robert K. Oermann' keeps both).
    F1431 the file's authors are the folder's {narrators} ('Chris Guerrero' on 'Overlord 14'; 22 books of the journal, all right) or people the other edition in this folder does not know, while it names the folder's author.
    F1432 the only narrators are nobody or the book's author, the folder names a real reader (25 books of the journal, all right). An author who reads himself is in the braces too.
    Pen names, editors, co-authors, other scripts: `akin1430` or no proof - nothing happens. -> (authors or None, narrators or None, [reasons])"""
    a0 = [str(x).strip() for x in authors or [] if str(x or '').strip()]; n0 = [str(x).strip() for x in narrators or [] if str(x or '').strip()]; why = []; a = a0; n = None
    raw2550 = n0; n0 = list(dict.fromkeys(__import__('abs_series').reader_name2550(x) for x in n0))  # F2550: 'Narrated by X', before anything is searched with it
    f = folder_person1430(folder, title, series); readers = [r for r in readers or [] if not nobody1430(r)]; rk = {tuple(_k(r)) for r in readers}
    a = [re.sub(r'(?i)^(?:by|von)\s*:\s*', '', x) for x in a]; a = people1396(a, f) or a if f else a  # F1396 was for e-books only
    if f and len(a) == 1 and '/' in a[0] and _k(f) in (p := [_k(x) for x in a[0].split('/') if x.strip()]) and all(q == _k(f) or tuple(q) in rk for q in p): a = [f]  # 'Mark Forsyth/Don Hagen' {Don Hagen}
    own = {tuple(_k(x)) for x in (title, folder_title, *series) if x}; no = lambda x, s=False: nobody1430(x, strict=s) or tuple(_k(x)) in own and not (s and (_k(x) == _k(folder) or not RE_NO_NAME1430.search(x)))
    if a != a0: why.append(f"authors {a0} -> {a} (F1430: written as the folder has it)")
    if (left := [x for x in a if not no(x, True)]) and len(left) < len(a): a = [f if f and re.search(r'[\[\]/]', x) and set(_k(f)) <= set(_k(x)) else x for x in left]; why = []  # 'Dan] Dan Simmons [Simmons', 'chenjin5.com'
    if f and any(_k(x) == _k(f) for x in a) and (left := [x for x in a if _k(x) == _k(f) or not re.fullmatch(r'(?i)[\w&\'’.-]+ books', x)]) and len(left) < len(a): a = left  # F1442 'Infernal Bones' by 'Jonathan Smidt, Portal Books' in 'Jonathan Smidt/': one word and 'Books' may be a person only where nobody else is named ('Bill Press' stays)
    if f and (o := once1443(a, f)): a = o; why.append(f"authors {a0} -> {a} (F1443: one person twice, written as the folder has it)")
    if f and all(no(x) for x in a0): a = [f]
    elif f and not any(_same1430(f, r) for r in readers) and all(tuple(_k(x)) in rk for x in a): a = [f]; why.append(f"authors {a0} -> {a} (F1431: the folder's narrators)")
    elif f and (not title or not folder_title or fits1431(title, folder_title)) and (tw := [x for x in twin or [] if not no(x)]) and any(_k(x) == _k(f) for x in tw) and not any(akin1430(x, y) for x in a for y in [f, *tw]): a = tw; why.append(f"authors {a0} -> {a} (F1431: the folder's author, and so says the other edition in this folder)")
    if a != a0 and not why: why.append(f"authors {a0} -> {a} (F1430: {', '.join(x for x in a0 if x not in a) or 'no name'} is no author" + (f", the folder names '{f}')" if a == [f] else ')'))
    if not a or a == a0: a = None
    au = [x for x in [*(a or a0), f] if x and not no(x)]  # swapped tags: the file's 'author' is the reader
    if n0 and any(not any(_same1430(r, x) for x in au) for r in readers) and all(nobody1430(x, True) or any(_k(x) == _k(y) for y in [*a0, *au]) for x in n0): n = readers
    elif len(m := [x for x in n0 if not nobody1430(x, True, True)]) and m != n0: n = m
    if n == n0: n = None
    if not n and n0 != raw2550: n = n0; why.append(f"narrators {raw2550} -> {n} (F2550: only the name)")
    elif n: why.append(f"narrators {n0} -> {n} (F1432: " + ("the folder names the reader)" if n == readers else "names nobody)"))
    return a, n, why


def _same1430(a, b):
    """The same person in another spelling: 'Dr. Elen Feurriegel', 'Paul M. Sutter PhD', 'Frank Verstraete & Celine Broeckaert'."""
    import difflib
    x, y = _k(a), _k(b); return x == y or bool({w for w in x if len(w) > 2} & {w for w in y if len(w) > 2}) or difflib.SequenceMatcher(None, ''.join(x), ''.join(y)).ratio() >= 0.75


def online1431(authors, folder, title, hits, akin=akin1430):
    """F1431, the file's author is a person who has nothing in common with the folder's: Hardcover decides. hits: [(title, [authors])] of ONE search with the folder's title and author. The folder's author wins only when a
    book of exactly this title is his and none of that title is by the file's author ('The Night of the Triffids' in 'John Wyndham/' is Simon Clark's), and he shares no name with him. -> bool"""
    same = [au for t, au in hits if _k(t) == _k(title) or _k(str(t).split(': ')[0]) == _k(title)]
    if not authors or not same or any(akin(a, folder) for a in authors): return False
    return any(any(_k(x) == _k(folder) for x in au) for au in same) and not any(akin(a, x) for au in same for x in au for a in authors)
