"""F1970 - F1981 (2026-12-25, user: 'good metadata for the library Graphic Audio, by the tool, for new books too'): dramatized audiobooks in a library of their own (GRAPHIC_AUDIO_LIBRARY_IDS).
No other step sees this library: its ids are in neither LIBRARY_IDS nor EBOOK_LIBRARY_IDS, so its series, authors and readers never mix into the rules and lists of the four others. This step only READS those.

What proves what (measured on 87 books, 2026-12-25):
  facts of the WORK (title, series + number, author's spelling, genres, first publication)  -> the ordinary edition in the owner's other libraries (`work`);
  facts of the PRODUCTION (cast, date of the recording, (P), ISBN, text, cover)             -> the publisher's product page (graphicaudio.net, open to robots: sitemap.xml and *.html, never an address with '?');
  rating, ASIN, the exact length, the big cover                                             -> Audible's catalogue, only products of the same publisher (GraphicAudio's Mistborn and Stormlight are not sold there).
A production is taken only when title AND author agree and the length fits: Audible's minutes (sum of the parts, when the file holds them all), or the publisher's rounded hours together with the cast or the publisher's name in the
file's tags / folder (`fits`). Everything else in the library (Full-Cast Editions, Audible Originals, BBC, Hörspiel) is matched by its ASIN or its length at Audible (`other`) and keeps its form.
No proof = nothing is written and the book is on the log's list. An outage is no answer: nothing is noted, the book is asked again in the next run (`Outage`).
State graphic_audio1970.json: the kept answers (asked again after REFRESH_DAYS) and per book what was written last: a value that is neither that nor the file's tag is yours and stays (`mine`). Journal source SRC."""
import collections, datetime, difflib, functools, hashlib, html, json, logging, os, re, time, unicodedata
import pulse as PU, hand_covers as HC2620  # F2621, F2620

FILE, SRC = 'graphic_audio1970.json', 'graphic_audio1970'
SITE = 'https://www.graphicaudio.net/'  # sends visitors from Europe to graphicaudiointernational.net, same pages
UA = 'Mozilla/5.0 (compatible; book-metadata-check/1.0)'
GAP, CATALOG_DAYS, OPEN_DAYS, PAGE_DAYS = 1.1, 7, 2, 180
RULES2264 = 7  # F2264: raise it with every change that makes `find` prove more: the books without proof are then looked at once in the next full run
PER_RUN, PER_QUICK, SAVE_EVERY = 300, 100, 25  # books looked up in one run (about 3 s each), the rest in the next one; the state is saved in between
CAST_MAX = 12  # readers per book: the publisher's order (narrator and leading roles first); F2505: 'Full Cast' only when nobody is named
NAME, SUB = 'GraphicAudio', 'Dramatized Adaptation'
# F1975 (user 2026-12-25): the year shown is that of the AUDIO release ('audio') or the first publication of the book ('book'). Both are kept with their proof in the state; this is the one place that chooses; the common switch AUDIOBOOK_YEAR (F1990) is followed as soon as it exists.
YEAR_SHOWN = (os.getenv('GRAPHIC_AUDIO_YEAR') or os.getenv('AUDIOBOOK_YEAR') or 'audio').strip().lower()
_NUM = {w: str(i) for i, w in enumerate('zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty'.split())}
RE_PART = re.compile(r'(?i)[\s,:–-]*[(\[]?\s*(?:part\s+)?(\d{1,2})\s+of\s+(\d{1,2})\s*[)\]]?\s*$')
RE_FORM = re.compile(r'(?i)\s*[(\[{]\s*(?:dramati[sz]ed|binaural(?:\s+(?:audio|edition|version))?)\s*[)\]}]|[\s:,–-]*[(\[]?\s*(?:a\s+)?(?:dramati[sz]ed\s+adaptation|graphic\s*audio(?:,?\s*llc\.?)?|full[- ]cast(?:\s+edition)?(?!\s+\w)|unabridged|mp3 cd)\s*[)\]]?')
RE_SERNO = re.compile(r'\s*[(\[][^()\[\]]{2,80}?,?\s*#\s*\d+(?:\.\d+)?(?:\s*[-–]\s*\d+)?[)\]]\s*$')  # F2463: 'The Wind in the Willows (The Wind in the Willows #1) (Unabridged)', the tag of a download
RE_EDITION = re.compile(r"(?i)(?:\s*[:,–(\[-]\s*(?:[\w’'-]+ ){1,5}|\s+\w+ anniversary (?:[\w’'-]+ ){0,2})edition\s*[)\]]?\s*$")  # any edition the publisher names behind the title ('Tenth Anniversary Author's Definitive Edition'): another production, kept in the subtitle
RE_LINE = re.compile(r'(?i)\s*:\s*(?:an?|the)\s+[\w\'’ ]{2,40}\s(?:novel|adventure|story|novella)\s*$')  # 'Tress of the Emerald Sea: A Cosmere Novel'
RE_GA = re.compile(r'(?i)graphic\s*audio')
RE_DRAMA = re.compile(r'(?i)dramati[sz]ed|graphic\s*audio')
RE_SHOP = re.compile(r'(?i)graphic\s*audio|dramati[sz]ed\s+adaptation')  # F2720: its name or its mark; 'dramatized' alone is said by the BBC, too
RE_MADE2737 = re.compile(r'(?i)(?<!as a )(?<!as the )(?<!with the )(?<!with a )graphic\s*audio\W*production')  # F2737: 'GraphicAudio®Production.' at the end of a text whose product another house sells ('The Avengers: Everybody Wants to Rule the World', Marvel)
# whole paragraphs / sentences of the shop, no word about the story
RE_ADS = re.compile(r"(?i)(?:^|(?<=[.!?]\s))\s*(?:adapted from the (?:novel|book|novella|graphic novel)s?\b[^.!?]{0,200}\b(?:full cast|cinematic music)[^.!?]*[.!?]|don['’]t miss this [^.!?]*graphic ?audio[^.!?]*[.!?])")  # such a sentence inside a paragraph
RE_AD = re.compile(r"(?i)^(?:(?:an? )?graphic\s*audio\W*production\W*$|adapted from the (?:novel|book|novella|graphic novel)s?\b.{0,160}\b(?:full cast|sound effects|cinematic music).*|(?:performed|starring|with performances|narrated|directed|written) by\b.*|director [A-Z][\w. ]+ says\b.*"
                   r"|don['’]t miss the (?:start|beginning|first) of the next\b.*|\*? ?(?:the )?bonus chapters? (?:are|is) included\b.*|also listen to\b.*|earphones award winner\b.{0,30}|please visit\b.*|.{0,60}\bgraphic ?audio\b.{0,80}\b(?:proud to present|a movie in your mind)\b.*|a movie in your mind\W*|.{0,40}#1 new york times best-?selling (?:author|series)[^.!?]{0,60}[.!]?|for the first time ever in audio!?.*|(?:click (?:here )?to )?listen to (?:the|a) (?:audio )?sample\W*|your browser does not support\b.*)$")


RE_SPACE2697 = re.compile(r"(?i)\b(?:wander\w*|roam\w*|cross\w*|across|throughout|edges? of|reaches of|corners? of|rul\w+|conquer\w*|travel\w*) (?:of )?(?:the )?(?:entire |whole |known )?galaxy\b|\bspaceships?\b|\bstarships?\b|\binterstellar\b|\bspace stations?\b|\bouter space\b|\bintergalactic\b")
RE_MAGIC2697 = re.compile(r"(?i)\b(?:magic\w*|magi|mages?|wizards?|sorcer\w*|dragons?|elf|elves|elven|dwar(?:f|ves|ven)|witch\w*|spells?|demons?|gods?|goddess\w*|necromanc\w*|orcs?|vampires?|werewol\w*|faer?(?:ie|y)|prophec\w*)\b")


def space2697(genres, text):
    """F2697 ('The Bezoar of Kings' of Vagrant Queen: 'wander the galaxy', filed as Fantasy, Epic Fantasy): Audible has one shelf 'Science Fiction & Fantasy' and files the publisher's dramas on its fantasy side by chance. The text plays in space and has nothing of
    magic: Science Fiction takes the place of the fantasy genres. -> the new list or None"""
    fan = [g for g in genres if re.search(r'(?i)fantasy', g)]; text = re.sub(r'<[^>]+>', ' ', str(text or ''))
    if not fan or any(re.search(r'(?i)science fiction|space opera|litrpg', g) for g in genres) or not RE_SPACE2697.search(text) or RE_MAGIC2697.search(text): return None
    return ['Science Fiction', *(g for g in genres if g not in fan)]


def relinked2701(A, E, i, k, b, m, v, new, locks, e, now, days=3):
    """F2701 ('The Warrior' #8 and #10: 'Michael Anderle, Martha Carr' in the listing, the other volumes and the publisher the other way round): a scan links both authors in one millisecond, and ABS shows them now one way, now the other (F1375). So the
    book itself read right and nothing was written. Linked again once, one after the other, when the listing has another order than the publisher, or the book is new and we never wrote its authors."""
    au = list(v.get('authors') or []); seen = E.author_list732(((i.get('media') or {}).get('metadata') or {}).get('authorName')); own = [a.get('name') for a in m.get('authors') or []]
    if len(au) < 2 or 'authors' in new or own != au or sorted(seen) != sorted(au) or e.get('links') == au or 'lock_authors' in locks or 'authors' in (A.MANUAL_FIELDS.get(k) or {}): return False
    if seen == au and (A.journal_last(k, 'authors') or now * 1000 - (i.get('addedAt') or 0) > days * 86400000): return False
    if not A.abs_author_order(i['id'], k, b['title'], seen, au, SRC, firm=True): return False
    if not A.DRY_RUN: e['links'] = au
    return True


class Outage(Exception): pass


FRESH = []  # F2124: the books this run looked at for the first time (their authors get photo and biography in the same run)


# ---------------------------------------------------------------- names
def key(s):
    """One form of a title: 'Bastille vs Evil Librarians' = 'Bastille Versus the Evil Librarians', 'Year 1' = 'Year One'."""
    s = unicodedata.normalize('NFKD', html.unescape(str(s or ''))).lower().replace('&', ' and ')
    s = re.sub(r"['’‘`´]", '', ''.join(c for c in s if not unicodedata.combining(c)))
    w = [_NUM.get(x, x) for x in re.findall(r'[^\W_]+', s)]
    return ' '.join('versus' if x == 'vs' else x.lstrip('0') or '0' for x in w if x not in ('the', 'a', 'an'))


def name(n): return re.sub(r'[^\w]+', '', unicodedata.normalize('NFKD', str(n or '')).lower())


def writer2789(a, b):
    """F2789 ('Robert R. McCammon' here and in the folder, 'Robert McCammon' on the publisher's pages and at Audible: three dramas were 'no production of this title'): one author, also when only one of the two has the middle initial. Not 'John A. Smith' / 'John B. Smith', not 'J. Ward' / 'J. R. Ward'."""
    if name(a) == name(b): return bool(name(a))
    x, y = (re.findall(r'[^\s.]+', str(n or '')) for n in (a, b)); long_, short = (x, y) if len(x) > len(y) else (y, x)
    return len(short) >= 2 and len(short[0]) >= 3 and len(short[-1]) >= 3 and name(long_[0]) == name(short[0]) and name(long_[-1]) == name(short[-1]) and [name(w) for w in long_ if len(w) > 1] == [name(w) for w in short] and not any(len(w) == 1 for w in short)


def writers2789(xs, ys): return any(writer2789(x, y) for x in xs for y in ys)


def bare(t):
    """A title without the marks of the form -> (title, part, parts)."""
    t = re.sub(r'\s*\{[^{}]*\}', '', html.unescape(str(t or ''))).strip(); part = of = None  # '{Full Cast}': the importer's folder
    for _ in range(4):
        n = RE_FORM.sub('', t).strip(' -–:,')
        if m := RE_PART.search(n):
            if 0 < int(m[1]) <= int(m[2]): part, of = int(m[1]), int(m[2])
            n = n[:m.start()].strip(' -–:,')
        n = RE_SERNO.sub('', re.sub(r'\s*[(\[]\s*[)\]]', '', n)) or n
        if n == t: break
        t = n
    return t, part, of


# F2716 ('Ender's Game Alive: The Full Cast Audioplay' became 'TheAudioplay'): 'full cast' in front of another word is part of a phrase, RE_FORM leaves it
def label(t):
    """The publisher's title 'Series 3: Title 1 of 2' / 'Vampire Hunter D: Volume 11 - Pale Fallen Angel Parts One and Two' -> {series, no, title, part, of}."""
    t, part, of = bare(t); se = no = None; ed = (RE_EDITION.search(t) or [''])[0]; t = t[:len(t) - len(ed)] or t
    if m := re.fullmatch(r'(.+?):\s*Volume (\d+)(?:\s+-\s+(.+))?', t): se, no, t = m[1], m[2], m[3] or t
    elif m := re.match(r'(.+?) (\d+(?:\.\d+)?):\s+(.+)$', t): se, no, t = RE_VOLUME3363.sub('', m[1]), m[2], m[3]  # F3363 ('X Volume 1: Big Bad', 'Ghost Volume 1: In the Smoke and Din'): the word in front of the number is not the row's
    elif m := re.match(r'([^:]+):\s+(.+)$', t): se, t = m[1], m[2]
    return {'series': se, 'no': no, 'title': t + (ed if ed != t else ''), 'part': part, 'of': of}


def names(b):
    """Every form this book's title may have in a source: the title in ABS, the album tag, the folder. b: see facts()."""
    out = []
    for t in (b['title'], b['album'], b['folder']):
        t = bare(t)[0]
        for a in b['authors']:
            if t.lower().startswith(a.lower() + ' - '): t = t[len(a) + 3:]
        if m := re.match(r'(.{2,60}?)[ ,]+(?:book |vol\.? |volume )?\[?0*(\d{1,2})\]?\s*(?:-|:|–)?\s+(.+)$', t): out += [m[3], t]
        t2 = re.sub(r'^\s*\d{1,2}(?:\.\d)?\s*[-–.]\s*', '', t); out += [t, t2, t2.split(': ', 1)[-1], t2.split(': ', 1)[0], RE_LINE.sub('', t2), RE_EDITION.sub('', t2)]
    return set(b.get('was') or ()) | {k for t in out if (k := key(t)) and not re.fullmatch(r'(?:book |volume |vol |part )?\d+(?: \d+)*', k)}


def nobody(n):
    """F2202 ('DRUDEN': author 'Graphic Audio LLC.', folder 'Scott Sigler'): the publisher, 'Full Cast' and the like in the author's field name no author."""
    return bool(RE_GA.search(str(n or ""))) or name(n) in ("", "fullcast", "afullcast", "various", "variousauthors", "unknown", "unknownauthor", "na", "none")


def facts(item):
    """What the listing / the item knows about the file."""
    me = item.get('media') or {}; m = me.get('metadata') or {}; fs = me.get('audioFiles') or []; tag = ((fs[0] if fs else {}).get('metaTags')) or {}
    path = str(item.get('relPath') or item.get('path') or '').strip('/'); say = ' | '.join(str(tag.get(k) or '') for k in ('tagComposer', 'tagArtist', 'tagComment', 'tagDescription', 'tagAlbumArtist', 'tagPublisher'))
    ser = [(str(s.get('name') or ''), str(s.get('sequence') or '')) for s in m.get('series') or [] if isinstance(s, dict)]
    part_ = next((x for x in (bare(m.get('title'))[1:], bare(path.split('/')[-1])[1:]) if x[0]), (None, None)); raw_, ser = ser, [(s, whole2810(q, part_[0])) for s, q in ser if not own_row2812(s, q, bare(m.get('title'))[0], part_[0], ser)]  # F2810, F2812
    au = [a['name'] for a in m.get('authors') or [] if a.get('name')]; own = [a for a in au if not nobody(a)]; top = path.split('/')[0].strip() if '/' in path else ''; rd = {name(n) for n in m.get('narrators') or []}
    if top and not nobody(top):  # F2202: the importer's folder names the author; in front of a cast, behind an author of the file (the folder may be misspelt: 'Sarah J. Mass')
        same = [a for a in own if name(a) == name(top)]; rest = [a for a in own if name(a) != name(top)]; own = [*(same or [top]), *rest] if same or len(rest) > 3 or {name(a) for a in rest} <= rd else [*rest, top]
    return {'title': m.get('title') or '', 'sub': m.get('subtitle') or '', 'album': tag.get('tagAlbum') or '', 'folder': path.split('/')[-1], 'path': path, 'series': ser, 'rows': raw_, 'part': part_, 'authors': own,
            'readers': [str(n) for n in m.get('narrators') or []], 'asin': m.get('asin') or '', 'min': float(me.get('duration') or 0) / 60, 'tags': tag, 'say': say, 'ga': bool(RE_DRAMA.search(f"{path} | {m.get('title')} | {m.get('subtitle')} | {tag.get('tagTitle')} | {tag.get('tagAlbum')} | {m.get('publisher')} | {say}")),
            'shop': bool(RE_SHOP.search(f"{path} | {m.get('title')} | {m.get('subtitle')} | {tag.get('tagTitle')} | {tag.get('tagAlbum')} | {m.get('publisher')} | {say}")), 'text': m.get('description') or '', 'lang': m.get('language') or '', 'genres': list(m.get('genres') or []),
            'marks': [float(c.get('end') or 0) - float(c.get('start') or 0) for c in (fs[0].get('chapters') or [])] if len(fs) == 1 else [float(f.get('duration') or 0) for f in fs],  # F3302: of the file itself, never ABS's list (that may be Audible's)
            'size': [round(float(me.get('duration') or 0)), len(fs), path], 'id': str(item.get('id') or ''),
            'place': '/'.join([*str(item.get('path') or '').rstrip('/').removesuffix(path).rstrip('/').split('/')[-1:], path])}  # F3374: '<library folder>/<book folder>'


def small(t, *others):
    """F2203 ('DRUDEN' in the publisher's catalogue): a title in capitals only takes the form another source has for the same title; one word of up to four letters may be an abbreviation. Nobody writes it otherwise: as it is."""
    if not t.isupper() or len(re.findall(r'[^\W\d_]', t)) < 5: return t
    return next((x for o in others for x in (bare(o)[0], bare(re.sub(r'^\s*\d+(?:\.\d+)?\s*-\s*', '', str(o or '')))[0]) if key(x) == key(t) and not x.isupper() and not x.islower()), t)


def place(b):
    """The importer's folder 'Author/Series/02 - Title' -> (series, '2') or None."""
    f = str(b.get('path') or '').split('/'); m = re.match(r'0*(\d+(?:\.\d+)?)\s+-\s', f[-1]); no = m and (m[1].lstrip('0') or '0')
    return (f[-2], no) if len(f) > 2 and no and no != '0' else None


def glued(b):
    """F2201: 'Nightfall Saga 2' (one string of the file, no number of its own) and the importer's folder 'The Nightfall Saga/02 - ...' say the same: the folder's name and number. For a production no source knows a series of. -> series list or None"""
    p = place(b); return [{'name': aside(p[0]), 'sequence': p[1]}] if p and len(b['series']) == 1 and not b['series'][0][1] and key(b['series'][0][0]) == key(' '.join(p)) else None


RE_ASIDE = re.compile(r'(?i)\s*\([^()]*\b(?:prequels?|sequels?|spin-?offs?|side stor(?:y|ies))\b[^()]*\)\s*$')


def aside(n):
    """F2540: a series' name without the shop's explanation: 'The Reawakening Trilogy (Shadow Ops Prequel)'. 'Harry Potter (Full-Cast Editions)' is a name."""
    n = RE_ASIDE.sub('', str(n)) or str(n); n = __import__('abs_series').RE_PRODUCTION3155.sub('', n)  # F3155
    n = __import__('ebook_meta').clean_series818(n) if re.match(r'(?i)(?!an? |the ).+\s(?:mystery|thriller)$', n) else n  # F3132 ('Ishmael Jones Mystery'): one rule for the e-book and the drama
    n = re.sub(r'(?i)(?<=\w)\s+series$', '', n) if key(n) not in ('series', '') else n; return re.sub(r'(?i)(?<=\w)\s+novel$', '', n) if re.match(r'(?i)(?!an? |the )\S+\s+\S+.*\snovel$', n) and not re.search(r'(?i)\b(?:graphic|light|visual|web) novel$', n) else n  # F2742: Audible's 'Janitors of the Post-Apocalypse Series'; F2783: its 'Rylee Adamson Novel' ('The Kingsbridge Novels' is a name)


def makers(hit): return {name(a) for q in hit.get('pages') or [] for a in q.get('authors') or []} | {name(a['name']) for p in hit.get('aud') or [] for a in p.get('authors') or []}


RE_NO = re.compile(r'(?i)\s*(?:(?:volume|vol\.?|book)\s+)?(\d+(?:\.\d+)?)(?![\d.]*\s*[-–]\s*\d)')  # '1.6, Dramatized Adaptation'; 'Volume 1' (F2544: 'Heroes Road'); no range


def line(t): return aside(re.sub(r'(?i)\s*[\[(]dramati[sz]ed[\])]$', '', bare(t)[0]))  # Audible's 'Warlock Holmes [Dramatized]'


def numbered(hit): return [(line(s['title']), m[1]) for p in hit.get('aud') or [] for s in p.get('series') or [] if s.get('title') and (m := RE_NO.match(str(s.get('sequence') or '')))]


_ALIAS = {}  # F2543: (author, key of Audible's name) -> the publisher's name of the same row


_SHORT3150 = {}  # F3150: (author, key of the publisher's 'Forest Kingdom Saga: Hawk and Fisher') -> Audible's 'Hawk & Fisher'


def short3150(hit):
    """F3150 ('Hawk & Fisher' #1 beside 'Forest Kingdom Saga: Hawk and Fisher' #2, #3, #5, #6): the publisher puts the wider row in front of the row's own name, on the pages of some volumes only. Audible gives the name behind the colon as the row, with the same number on every volume that has both:
    that is the row's name for all of them. 'Kate Daniels: Wilmington Years' is called so at Audible, too, and stays."""
    l = aside(str((hit.get('label') or {}).get('series') or '')); return next((n for a in makers(hit) if (n := _SHORT3150.get((a, key(l))))), '') if l else ''


def aliases(st):
    """F2543 ('Nekropolis' #1 'Meet Matt Richter' beside 'Matt Richter' #0.5, #2.5, #3.5): the publisher and Audible call one row by two names. Proof: a production of the same author both of them number, with the same number under the two names. One that
    they number apart ('The Reawakening Trilogy' #1 = 'Shadow Ops' #4) or two names of the publisher show that Audible's is a wider row: no alias. The publisher's name counts, it stands on the covers and on the numbered volumes."""
    got = {}
    for e in st['books'].values():
        h = e.get('hit') or {}; l = h.get('label') or {}
        if h.get('kind') == 'ga' and l.get('series') and l.get('no'):
            for s, q in numbered(h):
                for a in makers(h): got.setdefault((a, key(s)), set()).add((aside(l['series']) if q == str(l['no']) else '', key(aside(l['series']))))
    _SHORT3150.clear()
    for e in st['books'].values():  # F3150
        h = e.get('hit') or {}; l = h.get('label') or {}; tail = aside(l.get('series') or '').rsplit(': ', 1)
        if h.get('kind') == 'ga' and l.get('no') and len(tail) == 2:
            for s, q in numbered(h):
                if key(s) == key(tail[1]):
                    for a in makers(h): _SHORT3150.setdefault((a, key(aside(l['series']))), set()).add(s if q == str(l['no']) else '')
    own = {(a, key(s)) for e in st['books'].values() if (h := e.get('hit') or {}).get('kind') == 'ga' for s, _ in numbered(h) for a in makers(h)}  # the long name is Audible's, too: it stays
    for k in [k for k, v in _SHORT3150.items() if len(v) != 1 or '' in v or k in own]: del _SHORT3150[k]
    _SHORT3150.update({k: next(iter(v)) for k, v in _SHORT3150.items()})
    for k in [k for k, v in got.items() if any((k[0], x) in _SHORT3150 for _, x in v)]: del got[k]
    _ALIAS.clear(); _ALIAS.update({k: next(iter(v))[0] for k, v in got.items() if len({x for _, x in v}) == 1 and all(n for n, _ in v) and k[1] != next(iter(v))[1]})


def series_of(hit, b=None):
    """F2200 ('The Hidden Queen': the file's 'Nightfall Saga 2' stayed): the series + number of a proven production -> (name, number, source). The publisher's label, else a series Audible counts this product in - the raw one of the file counts for nothing. Of
    several numbered ones the publisher's or the folder's, else the first; an umbrella without a number ('The Cosmere') is none. '1.6, Dramatized Adaptation' = 1.6.
    Review: only another series with another number than the importer's folder 'Series/04 - ' ('The Cosmere' #12): not taken, what the file says stays."""
    l = hit.get('label') or {}
    if l.get('series') and l.get('no'): return (n_, l['no'], 'publisher + Audible') if (n_ := short3150(hit)) else (aside(l['series']), l['no'], 'publisher')  # F3150
    if hit.get('kind') != 'ga': return '', '', ''
    rows = numbered(hit)
    if len({q for _, q in rows if key(_) == key(rows[0][0])}) > 1: return '', '', ''  # the parts disagree
    like = {key(aside(q.get('series') or '')) for q in hit.get('pages') or []} | ({key(aside(x)) for x in str(b.get('path') or '').split('/')[:-1]} if b else set())
    r = next((r for r in rows if key(r[0]) in like), rows[0] if rows else None); p = place(b) if b else None
    if r and l.get('series') and (n := next((n for a in makers(hit) if (n := _ALIAS.get((a, key(r[0])))) and key(n) == key(aside(l['series']))), '')): return n, r[1], 'publisher + Audible'
    return ('', '', '') if not r or p and key(r[0]) not in like and r[1] != p[1] else (*r, 'Audible')


def range3351(hit, b=None):
    """F3351 ('Just Add Water, Money Back Guarantee and Optical Delusion', three novellas in one: the file's 'Mail Order Massacres' #1, Audible counts this very product as #1-3; its sister 'One Size Eats All' had the publisher's row name, F2736, this one has no page there any more):
    the range Audible names for the one product that is proven to be this production. -> (name, 'a-b') or None. b: the book must count itself in the same series (its row or a folder above it), without a number or with the first one of the range; any other number is another source's."""
    if hit.get('kind') != 'ga' or hit.get('part') or (hit.get('label') or {}).get('no') or len(hit.get('aud') or []) != 1: return None
    r = [(line(s['title']), m[1], m[2]) for s in hit['aud'][0].get('series') or [] if s.get('title') and (m := re.fullmatch(r'(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)', str(s.get('sequence') or '').strip())) and float(m[1]) < float(m[2])]
    if len(r) != 1: return None
    n, lo, hi = r[0]
    if b is not None:
        own = [q for s, q in b['series'] if key(line(s)) == key(n)]
        if any(q and q != lo for q in own) or not own and key(n) not in {key(aside(x)) for x in str(b.get('path') or '').split('/')[:-1]}: return None
    return n, f'{lo}-{hi}'


def series_kept(e):
    """series_of for a book of the state: with the same folder (size[2]) as when its values were made, else row and book name two numbers and write against each other in every run."""
    return series_of(e.get('hit') or {}, {'path': str(([*(e.get('size') or [])] + ['', '', ''])[2])})


_WRITE2831 = {}  # one name without dots and blanks -> (Counter of its spellings in this library, Counter in the owner's other libraries)


def note2831(here, there=()):
    """here, there: [[author]] of each book."""
    from collections import Counter
    _WRITE2831.clear()
    for i, books in enumerate((here, there)):
        for xs in books:
            for x in {str(x or '').strip() for x in xs or []} - {''}: _WRITE2831.setdefault(name(x), (Counter(), Counter()))[i][x] += 1


def one_spelling2831(names_):
    """F2831 ('R.S. Belcher' on two volumes of Golgotha, 'R. S. Belcher' on the first): one person has one spelling in this library, else Audiobookshelf makes two authors of him. The owner's other libraries decide, then most books here, then the alphabet. A name on one book only keeps its source's form."""
    def one(x):
        h, o = _WRITE2831.get(name(x)) or ({}, {})
        if not name(x) or sum(h.values()) < 2 or len({*h, x}) < 2: return x
        return min({*h, x}, key=lambda y: (-o.get(y, 0), -h.get(y, 0), y))
    straight = __import__('abs_series').apostrophe2641; return list(dict.fromkeys(straight(one(x)) for x in names_))  # F3230 ('Kathleen O’Neal Gear', the first volume that came): also the name of one book only has the sign of the stock, not first when the second volume is there


_TAKEN2810 = {}  # (key of a series, number) -> its authors: what stands in the libraries, without the numbers this step made


def whole2810(q, part):
    """F2810: '1.2' (or '1.02') on part 2 is volume 1. Everything in this file reckons with the volume's number."""
    m = re.fullmatch(r'(\d+)\.0*(\d+)', str(q or '')); return m[1] if part and m and int(m[2]) == part else q


_ROWS2812 = {}  # key of a series -> [(key of a title in it, its authors)], all libraries


def own_row2812(s, q, title, part, rows):
    """F2812: is this the row number2810 made of the book's own name (part 1 of 'Warbreaker': 'Warbreaker' #1.1 beside 'The Cosmere')? Nothing else in this file sees it."""
    return bool(part) and key(s) == key(title) and whole2810(q, part) == '1' != q and len(rows) > 1 and not any(q_ for s_, q_ in rows if key(s_) != key(s))


def own_name2812(st, e, hit, t, rows, au):
    """F2812 (owner: the two parts of 'Warbreaker' stood in any order in 'The Cosmere', which has no numbers): the name of a second row for a part whose series all have no number, else ''. Not when a series of this name exists (another book's or writer's here, or one of the publisher's) and only beside a series the publisher, Audible or the ordinary edition names: the file's own 'Something Else 2' may only lack its number."""
    k = key(t); said = {key(line(aside(n))) for n in [(hit.get('label') or {}).get('series'), *(p.get('series') for p in hit.get('pages') or []), *(x.get('title') for p in hit.get('aud') or [] for x in p.get('series') or []), *(n for n, _ in (e.get('work') or {}).get('series') or [])] if n}
    if not k or not rows or any(q for _, q in rows) or any(key(s) == k or key(line(s)) not in said for s, _ in rows) or any(k_ != k or not writers2789(x, au) for k_, x in _ROWS2812.get(k, [])): return ''
    if _PRODS['rows'] is not st['catalog']['rows']: _PRODS.update(rows=st['catalog']['rows'], p=productions(st['catalog']['rows']))
    return '' if any(p[0] == k for p in _PRODS['p']) else t


def note2810(st, pairs):
    """Fills _TAKEN2810 and _ROWS2812. pairs: [(book key, title, authors, [(series, number)])]"""
    _TAKEN2810.clear(); _ROWS2812.clear()
    for k, t, au, rows in pairs:
        p, made_ = bare(t)[1], {n for _, n, _ in (st['books'].get(k) or {}).get('no2810') or []}
        t = next((str(t)[len(a) + 3:] for a in au if str(t or '').lower().startswith(f'{a} - '.lower())), t)  # F3361: 'Brandon Sanderson - Warbreaker', as the file came, is the book 'Warbreaker'
        for s, q in rows:
            _ROWS2812.setdefault(key(s), []).append((key(bare(t)[0]), list(au)))
            if re.fullmatch(r'\d+\.\d+', str(q or '')) and str(q) not in made_ and whole2810(q, p) == q: _TAKEN2810.setdefault((key(s), str(q)), set()).update(au)


def split2810(st, hit, b, names_, no, part, of):
    """F2810 (owner: 'The Dragonbone Chair' stood as part 2, 3, 1, all '#1'): the number of part 2 of volume 1 = '1.2'. Audiobookshelf sorts a series as decimal numbers, its row of covers digit by digit ('1.10' after '1.2'): from ten parts on every part has two digits ('1.02', '1.10'), right in both.
    F2811: a number of the set that is a volume of its own (here, in the other libraries, in the publisher's catalogue: the novella 1.5 beside a fifth part) stays with that volume; all parts of the set get one more digit ('1.01' ... '1.05', all before 1.5), also when the novella is not here: so no part changes its number later.
    Only a whole number: '0.5' (0.51 would stand behind 0.6 in the row of covers) and '1-3' stay."""
    if not part or not of or of < 2 or part > of or not re.fullmatch(r'\d+', str(no or '')): return no
    if _PRODS['rows'] is not st['catalog']['rows']: _PRODS.update(rows=st['catalog']['rows'], p=productions(st['catalog']['rows']))
    ks = {key(aside(x)) for x in names_ if x} - {''}; au = [*(a for q in hit.get('pages') or [] for a in q.get('authors') or []), *(a['name'] for p in hit.get('aud') or [] for a in p.get('authors') or []), *b['authors']]
    got = {float(k[1]) for k in _PRODS['p'] if k[0] in ks and re.fullmatch(r'\d+\.\d+', str(k[1] or ''))} | {float(q) for (s, q), x in _TAKEN2810.items() if s in ks and writers2789(x, au)}
    return __import__('volume_parts').number(no, part, of, got)


def number2810(st, e, b, hit, v, src):
    """F2810: the last step of the values of a book: a part gets its own number in every numbered series it stands in; the whole book gets the volume's back (e['no2810']: [series, written, volume]). An entry without proof is a part when its title or folder says so.
    F2812: a proven part whose series all have no number gets a second row of its own name with the number ('Warbreaker' #1.1); it goes when the whole book comes (e['own2812']: its name)."""
    part, of = (hit.get('part'), hit.get('of')) if hit['kind'] == 'ga' else b['part'] if hit['kind'] == 'none' else (None, None); l = (hit.get('label') or {}).get('series')
    rows = [(x['name'], str(x.get('sequence') or '')) for x in v['series']] if 'series' in v else b['series']; new = [(s, split2810(st, hit, b, (s, l), q, part, of)) for s, q in rows]
    e.pop('no2810', None)
    if new != rows: e['no2810'] = [[key(s), q, q0] for (s, q), (_, q0) in zip(new, rows) if q != q0]
    had = b.get('own2812'); e.pop('own2812', None); t = bare(v.get('title') or b['title'])[0]; au = [*(a for x in hit.get('pages') or [] for a in x.get('authors') or []), *(a['name'] for p in hit.get('aud') or [] for a in p.get('authors') or []), *b['authors']]
    hid_ = [(s, q) for s, q in b['rows'] if own_row2812(s, q, bare(b['title'])[0], part, b['rows'])] if hit['kind'] == 'none' else []  # F2814, review: no proof, no reason to take it away (your own row; ours after a lost state): it goes with the whole book only
    if hid_: new = [*new, *hid_]; e.update({'own2812': had} if had else {})
    elif part and (hit['kind'] == 'ga' or had) and (q_ := split2810(st, hit, b, (t,), '1', part, of)) != '1' and (t_ := own_name2812(st, e, hit, t, new, au)): e['own2812'] = t_; new = [*new, (t_, q_)]
    if 'series' in v or new != b['rows']: v['series'] = [{'name': s, 'sequence': q or None} for s, q in new]; src.setdefault('series', 'one part of a volume' if e.get('no2810') or e.get('own2812') else 'the whole volume')


# ---------------------------------------------------------------- the publisher
_LAST = {}


def paced(A, url, **kw):
    """One request, at most one per GAP seconds and host (pictures as well)."""
    host = url.split('/')[2]; w = GAP - (time.monotonic() - _LAST.get(host, -9))
    if w > 0: time.sleep(w)
    try: return A.requests.get(url, headers={'User-Agent': UA}, timeout=60, **kw)
    finally: _LAST[host] = time.monotonic()


def fetch(A, url, **kw):
    """One public page -> text, None for 'not there' (404); everything else is an outage."""
    host = url.split('/')[2]
    try: r = paced(A, url, **kw)
    except A.requests.RequestException as e: raise Outage(f"{host}: {type(e).__name__}")
    if r.status_code == 404: return None
    if r.status_code != 200: raise Outage(f"{host}: HTTP {r.status_code}")
    return r.text


def catalog(xml):
    """sitemap.xml -> [[page, title]] of the single productions (no sets, no CDs: their pages are gone)."""
    out = []
    for u in re.findall(r'(?s)<url>(.*?)</url>', xml or ''):
        l, t = re.search(r'<loc>https?://[^/<]+/([^<?]+\.html)</loc>', u), re.search(r'<image:title>([^<]+)</image:title>', u)
        if l and t and '/' not in l[1] and not re.search(r'(?i)\((?:mp3 cd|series set|download set|[^()]*\bset)\)\s*$', t[1]): out.append([l[1], html.unescape(html.unescape(t[1])).strip()])
    return out


def reader2550(x):
    """F2550: the words in front of the name, a role text behind it ('Nanette Savard . Of Swine'), the placeholder twice ('Full Cast Full Cast')."""
    x = __import__('abs_series').reader_name2550(re.split(r'\s+\.\s+', str(x or ''))[0].strip()); return 'Full Cast' if re.fullmatch(r'(?i)(?:\s*(?:(?:an?|the)\s+)?full[\s-]*cast\b)+', x) else x


_KNOWN3232 = {}  # name of a reader without dots and blanks -> how the publisher's other pages and Audible write it


def apart3232(xs):
    """F3232 ('Tony Nam andy Clemence', 'Tia Shearer Andy Brownstein' in the publisher's own lists): a comma is missing. Four or more words are two readers when both halves stand as readers of their own on other pages and Audible does not list the whole as one."""
    out = []
    for x in xs or []:
        w = str(x or '').split(); two = next(([_KNOWN3232[name(' '.join(h))] for h in (w[:i], w[i:])] for i in range(2, len(w) - 1) if all(name(' '.join(h)) in _KNOWN3232 for h in (w[:i], w[i:]))), [x]) if len(w) > 3 and name(x) not in _KNOWN3232 else [x]
        out += [y for y in two if name(y) not in {name(o) for o in out}]
    return out


CALLED3397 = frozenset('mother father mom dad king queen prince princess lord lady sir captain major general colonel sergeant lieutenant commander admiral doctor dr professor uncle aunt brother sister grandma grandpa grandmother grandfather master mistress mr mrs ms miss'.split())


def glued3397(s, only=None):
    """F3397: two more ways a name of the publisher's cast lists is no name ('Kimberly Gilbert Mother Leahlabel', 'Andrew Quilpa Eric Larsson'). More than three words, no such reader at Audible.
    A role behind the reader: the first two words are a reader in three other casts and more, the rest begins with a title or a word of kinship and is no reader itself, nor is one of its other words the surname of one -> the rest goes.
    A reader nobody else lists: one half (two words) is a reader of other casts and stands alone in a sister part of this production, the other half is a first name of at least three other readers and one word -> two readers.
    Anything else stays as it stands and is named in the report (graphic_open.json). only: this page alone. -> [(page, name)] left open"""
    casts = {u: [str(x) for x in p.get('cast') or []] for u, p in s['pages'].items() if isinstance(p, dict)}; aud = {name(a['name']) for e in s['audible'].values() for p in e.get('p') or [] for a in p.get('narrators') or [] if isinstance(a, dict) and a.get('name')}; left = []
    todo = {u: [x for x in c if len(x.split()) > 3 and name(x) not in aud] for u, c in casts.items() if only in (None, u)}
    if not any(todo.values()): return left
    in_, plain = {}, set()  # reader -> pages; every name of two or three words
    for u, c in casts.items():
        for x in c:
            if len(x.split()) < 4: in_.setdefault(name(x), set()).add(u); plain.add(x)
    plain |= {a['name'] for e in s['audible'].values() for p in e.get('p') or [] for a in p.get('narrators') or [] if isinstance(a, dict) and 1 < len(str(a.get('name') or '').split()) < 4}
    first, last = {}, {name(x.split()[-1]) for x in plain}
    for x in plain: first.setdefault(name(x.split()[0]), set()).add(name(x))
    of = lambda p: (key(p.get('series') or ''), key(bare(p.get('title') or '')[0]))
    for u, xs in todo.items():
        for x in xs:
            w = x.split(); a, b = ' '.join(w[:2]), ' '.join(w[2:]); at = in_.get(name(a), set()) - {u}; new = None
            if len(at) > 2 and name(w[2]) in CALLED3397 and name(b) not in in_ and name(b) not in aud and not {name(y) for y in w[3:]} & last: new = [a]
            elif len(w) == 4:
                for one, two in ((a, b), (b, a)):
                    if any(of(s['pages'][o]) == of(s['pages'][u]) and bare(s['pages'][o].get('title') or '')[1] for o in in_.get(name(one), set()) - {u}) and name(two.split()[0]) not in CALLED3397 and len(first.get(name(two.split()[0]), set()) - {name(two)}) > 2: new = [a, b]; break
            if not new:
                if at: left.append((u, x))
                continue
            c = s['pages'][u]['cast']; i = c.index(x); have = {name(y) for y in c}; c[i:i + 1] = [y for y in new if name(y) not in have]
            if len(new) == 2 and not {name(y) for y in new} & have and (q := [name(y) for y in new]) not in (l_ := s.setdefault('pairs', [])): l_.append(q)
    return left


def places3397(st, c):
    """Two readers that stood in one name take one place of CAST_MAX, on every later run, too: the split must not push a real reader out ('Dies the Fire' 1: Zeke Alton, the last of the twelve)."""
    ns, k = [name(x) for x in cast(c, None)], 0
    for i in range(1, len(ns)): k += i < CAST_MAX + k + 1 and [ns[i - 1], ns[i]] in (st.get('pairs') or [])
    return CAST_MAX + k


def people(t):
    """'Dylan Lynch as Narrator, Andy Clemence as Dalinar Kholin and Chris Genebach as Pattern. With Mort Shelby, ...' -> the names in the publisher's order."""
    out, bits, role = [], re.split(r'(\s*[,;]\s*|\.\s+(?=(?:With|Also|Featuring)\s)|\s+(?:and|with)\s+(?=[A-Z]))', re.sub(r'\([^()]*\)', '', t or '')), False
    for i in range(0, len(bits), 2):
        x = bits[i]; had, role = role, bool(re.search(r'(?i)\s(?:as|at)\s', x))
        if had and not role and i and bits[i - 1].strip() == 'and': role = True; continue  # F1982: 'Terence Aselford as Narrator and Spurr Morgan' = his second role, no reader
        x = re.sub(r'(?i)^(?:and|with|starring|also|featuring|(?:narrated|performed|read) by)\s+', '', re.split(r'(?i)\s+(?:as|at)\s+', x.strip())[0]).strip(' .')
        x = reader2550(x)
        if re.fullmatch(r"[^\W\d_][\w.'’-]*(?: [\w.'’\"“”-]+){1,4}", x) and x[0].isupper() and not re.search(r' (?:the|of|\w)$', re.sub(r' the .*', ' the', x)) and name(x) not in {name(o) for o in out}: out.append(x)
    return out


def writers(t):
    """'Chris and Karen Rohan' -> both with their surname."""
    a = [x for x in re.split(r'\s*(?:,| and | & )\s*', t) if x]
    return [f"{x} {a[i + 1].split()[-1]}" if ' ' not in x and i + 1 < len(a) and ' ' in a[i + 1] else x for i, x in enumerate(a)]


def page(h):
    """A product page -> what it says about the production; {} when it names neither cast nor ISBN (nothing to prove with, asking again changes nothing), None when it is no such page (a notice, a block: an outage)."""
    txt = lambda s: re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', s or ''))).strip(); f = lambda rx: (re.search(rx, h, re.S) or ['', ''])[1]
    if 'product-info-main' not in (h or ''): return None
    cast = {txt(a): txt(b) for a, b in re.findall(r'(?s)class="attribute-label">(.*?)</div>\s*<div class="attribute-value">(.*?)</div>', h)}
    c = txt(f(r'class="product-copyright">(.*?)</div>')); when = txt(f(r'class="product-releasedate">(.*?)</div>')).partition(':')[2].strip(); ep = f(r'class="episode-name">(.*?)</div>\s*</div>') or f(r'class="episode-name">(.*?)</div>')
    try: d = time.strftime('%Y-%m-%d', time.strptime(when, '%b %d, %Y'))
    except ValueError: d = ''
    img = [x.replace('\\/', '/') for x in re.findall(r'"full":"(https:[^"]+?\.(?:jpe?g|png))"', h)]; rt = txt(f(r'class="product-runningtime">(.*?)</div>'))
    p = {'series': txt(re.sub(r'(?s)<div class="episode-name.*', '', f(r'class="series-name"[^>]*>(.*?)</div>'))), 'title': re.sub(r'^(?:Episode number\s*)?(?:[\d.]+)?\s*:\s*|^Episode number\s*', '', txt(ep)), 'date': d,
         'authors': [a for x in re.findall(r'(?s)itemprop="author">(.*?)</div>', h) for a in writers(txt(x))], 'min': 60 * int((re.search(r'(\d+)\s*Hour', rt) or [0, 0])[1]) + int((re.search(r'(\d+)\s*Min', rt) or [0, 0])[1]),
         'isbn': (re.search(r'ISBN #:\s*(97[89]\d{10})', h) or ['', ''])[1], 'genre': txt(f(r'class="product-genre">(.*?)</div>')).partition(':')[2].strip(), 'text': f(r'class="product-description">(.*?)</div>').strip(),
         'c': (re.search(r'©[^℗]*?\b((?:19|20)\d\d)\b', c) or ['', ''])[1], 'p': (re.search(r'℗[^©]*?\b((?:19|20)\d\d)\b', c) or ['', ''])[1], 'cast': apart3232(people(cast.get('Starring', ''))), 'director': cast.get('Director', ''), 'img': img[0] if img else '', 'rate': page_rate(h)}
    return p if p['title'] and (p['cast'] or p['isbn']) else {}


def page_rate(h):
    """F2343: the publisher's own rating of this production: [stars, number of ratings], [] = nobody rated it yet."""
    b = (re.search(r'(?s)itemprop="aggregateRating"(.{0,1500})', h or '') or ['', ''])[1]; f = lambda n: (re.search(rf'itemprop="{n}"[^>]*>\s*(\d+(?:\.\d+)?)\s*<', b) or ['', '0'])[1]
    v, n = float(f('ratingValue')), int(float(f('ratingCount'))); return [v, n] if 1 <= v <= 5 and n else []


def productions(rows):
    """The catalogue's pages by production: {(series key, number, title key): {'pages': {part: page}, 'of', label}}."""
    out = {}
    for u, t in rows:
        l = label(t); p = out.setdefault((key(l['series']), l['no'], key(l['title'])), {**l, 'pages': {}}); p['pages'][l['part'] or 1] = u; p['of'] = l['of'] or 1
    return out


def candidates(b, prods):
    """Productions with this book's title; a misspelt one ('Rythm of War') or the end of it ('The Dark Talent' for 'Alcatraz Versus The Dark Talent') only with the same series and number (F2207: ABS's or those of the importer's folder; the length has to agree anyway)."""
    ns = names(b); nos = {(key(s), q) for s, q in [*b['series'], *filter(None, [place(b)])]}; sk = {key(s) for s, _ in b['series']} | {key(x) for x in str(b.get('path') or '').split('/')[:-1]}
    ks = lambda k, p: {k[2], key(RE_LINE.sub('', p['title'])), key(RE_EDITION.sub('', p['title'])), f'{k[0]} {k[2]}'.strip()} - {''}
    hit = [(k, p) for k, p in prods.items() if ks(k, p) & ns]
    if not hit: hit = [(k, p) for k, p in prods.items() if k[1] and any(q == k[1] and (s == k[0] or k[0] and s and (s in k[0] or k[0] in s)) for s, q in nos) and any(difflib.SequenceMatcher(None, k[2], n).ratio() >= 0.88 or len(n) > 8 and k[2].endswith(' ' + n) for n in ns)]
    if len(hit) > 1 and (same := [x for x in hit if x[0][0] and any(x[0][0] == s or x[0][0] in s or s and s in x[0][0] for s in sk)]): hit = same
    return hit


def misspelt2830(t, ks):
    """F2830 ('The Nekropolis Empire' at Audible, 'The Necropolis Empire' on the publisher's page and its cover): is the title of the product with the file's own ASIN one of these but for a letter? The numbers in it have to be the same ('Space Team 3: ...' is another book)."""
    d = lambda x: re.findall(r'\d+', x); return len(t) > 7 and any(t != k and len(t.split()) == len(k.split()) and d(t) == d(k) and difflib.SequenceMatcher(None, t, k).ratio() >= 0.88 for k in ks)


def respelt2830(e):
    """Was the product of the file's ASIN kept without its page, though the publisher's catalogue has this title in other letters, by a writer whose name stands in the row? -> look at it once more."""
    h = e.get('hit') or {}
    if h.get('kind') != 'ga' or h.get('pages') or len(h.get('aud') or []) != 1 or not str(h.get('why')).startswith('its ASIN'): return False
    s = {key(line(x['title'])) for x in h['aud'][0].get('series') or [] if x.get('title')}
    return any(k[2] not in (None, h.get('key')) and k[0] in s and misspelt2830(str(h.get('key')), [k[2]]) for k in _PRODS['p'])


# ---------------------------------------------------------------- Audible
GROUPS = 'category_ladders,contributors,media,product_attrs,product_desc,product_details,product_extended_attrs,rating,series'


def audible(A, host='api.audible.com', **q):
    """Audible's catalogue (the tool's own pace and counter of outages) -> products."""
    A.throttle('audible_api', host)
    try:
        r = A.requests.get(f'https://{host}/1.0/catalog/products', params={'response_groups': GROUPS, 'image_sizes': '500,2400', 'num_results': 50, **q}, headers={'User-Agent': A.FIXED_USER_AGENT, 'Accept': 'application/json'}, timeout=25)
        if r.status_code != 200: raise Outage(f'{host}: HTTP {r.status_code}')
        ps = r.json().get('products')
    except (A.requests.RequestException, ValueError, AttributeError) as e: raise Outage(f'{host}: {type(e).__name__}')
    if not isinstance(ps, list): raise Outage(f'{host}: no list')
    return [slim(p, host) for p in ps if isinstance(p, dict) and p.get('title') and p.get('asin') and not A.audible_placeholder(p)]


def slim(p, host):
    """What is kept of a product."""
    r = p.get('rating') or {}; im = p.get('product_images') or {}
    return {**{k: p.get(k) for k in ('asin', 'title', 'subtitle', 'publisher_name', 'release_date', 'language', 'isbn', 'copyright', 'series', 'category_ladders', 'publisher_summary')}, 'host': host, 'runtime_length_min': p.get('runtime_length_min') or 0,
            'authors': [{'name': a.get('name')} for a in p.get('authors') or [] if a.get('name')], 'narrators': [{'name': a.get('name')} for a in p.get('narrators') or [] if a.get('name')], 'img': im.get('2400') or im.get('500') or '',
            'rating': {k: {'average_rating': (r.get(k) or {}).get('average_rating'), 'num_ratings': (r.get(k) or {}).get('num_ratings')} for k in ('overall_distribution', 'performance_distribution', 'story_distribution')}}


def audible_sets(prods):
    """GraphicAudio's products by production: {title key: {part: product}}; an anniversary edition is a production of its own."""
    out = {}
    for p in prods:
        if not made(p): continue
        t, part, of = bare(p['title']); l = label(t); k = key(l['title'] if l['no'] or l['series'] else t)
        s = out.setdefault((k, of or 1), {}); s.setdefault(part or 1, p)
        if l['series']: s['alt'] = key(t)
    return out


def close(a, b):
    """Two lengths in minutes of one recording (Audible's are exact; a file lacks the credits of the parts)."""
    return bool(a and b) and abs(a - b) <= max(8, 0.025 * b)


def hours2786(mine_, hs):
    """F2786 ('Wind and Truth', five parts of 10, 10, 5, 11 and 10 hours at the publisher; the third has 630 minutes): the hours of the parts together. One page of four or more that shows at most 60 % of what the others have in the middle is a slip, when the file has just the length with that middle in its place."""
    s, rest = sum(hs), sorted(hs)[1:]
    if len(hs) < 4 or abs(mine_ - s) <= 35 * len(hs) + 0.03 * s: return s
    mid = rest[(len(rest) - 1) // 2]; fixed = sum(rest) + mid
    return fixed if min(hs) <= 0.6 * mid < rest[0] and abs(mine_ - fixed) <= 35 * len(hs) else s


def shared(b, cast):
    """How many names of the cast the file or ABS names ('Full Cast' on both sides names nobody)."""
    t = name(b['say'] + ' '.join(b['readers'])); return sum(1 for n in cast if len(name(n)) > 6 and name(n) not in ('fullcast', 'afullcast', 'graphicaudioplayers', 'various') and name(n) in t)


# ---------------------------------------------------------------- the match
def whole3359(b, part, n, ps, sets):
    """F3359 ('Mistborn 7: The Lost Metal 1 of 2', the album of the first of 14 files): the file or its folder says 'part 1 of 2', but all parts are there: the length is the whole production's and not this part's, by Audible's minutes or the publisher's hours."""
    if not part or n < 2: return False
    for e in sets:
        if len(e) == n and part in e: return close(b['min'], sum(v['runtime_length_min'] for v in e.values())) and not close(b['min'], e[part]['runtime_length_min'])
    off = lambda x, k: abs(b['min'] - x) <= 35 * k + 0.03 * x
    return len(ps) == n and all(q.get('min') for q in ps.values()) and part in ps and off(hours2786(b['min'], [q['min'] for q in ps.values()]), n) and not off(ps[part]['min'], 1)


_WORDS3360 = {'all': lambda: (), 'w': None}  # the listings of this run and, once asked, their words


def words3360(A):
    if _WORDS3360['w'] is None: _WORDS3360['w'] = A.glue_words3360((m.get('title'), m.get('language'), A.RE_RATING_BLOCK.sub('', m.get('description') or '')) for _, i in _WORDS3360['all']() for m in [(i.get('media') or {}).get('metadata') or {}])
    return _WORDS3360['w']


def row3361(hit):
    """F3361 ('Cemetery Girl': the publisher's 'Cemetery Girl Trilogy' 1, Audible's 'Cemetery Girl' 1): the word for the kind of row is not its name when Audible gives the same recording the same number in the row without it. Never 'Saga': it belongs to the name."""
    l = hit.get('label') or {}; m = re.fullmatch(r'(?i)(.{3,}?)\s+(?:trilogy|duology|quartet|tetralogy|series)', str(l.get('series') or '').strip())
    if hit['kind'] != 'ga' or not m or not l.get('no'): return hit
    s = [x for p in hit.get('aud') or [] for x in p.get('series') or [] if x.get('title')]
    ok = any(key(x['title']) == key(m[1]) and str(x.get('sequence') or '') == str(l['no']) for x in s) and not any(key(x['title']) == key(l['series']) for x in s)
    return {**hit, 'label': {**l, 'series': m[1]}} if ok else hit


def find(A, b, st): return row3361(find_hit(A, b, st))


def find_hit(A, b, st):
    """-> {'kind': 'ga' / 'other' / 'none', 'part', 'of', 'pages': [...], 'aud': [...], 'why'}. Raises Outage when a source did not answer."""
    prods = productions(st['catalog']['rows']); au = lambda xs: writers2789(xs, b['authors']) or not [a for a in b['authors'] if name(a) != 'fullcast']
    own_part = next((x for x in (bare(b['title'])[1:], bare(b['folder'])[1:], bare(b['album'])[1:]) if x[0]), (None, None))
    if len(b['size']) and b['size'][1] > 1: own_part = next((x for x in (bare(b['title'])[1:], bare(b['folder'])[1:]) if x[0]), (None, None))  # the album of the first of several files names a part
    got, why = [], NONE2739; known = any(name(a) not in ('fullcast', 'various', 'unknown', 'graphicaudio', '') for a in b['authors'])
    hits = candidates(b, prods); pages = {}
    for k, p in hits[:6]:
        for u in p['pages'].values():
            if u not in st['pages'] or time.time() - st['pages'][u].get('t', 0) > PAGE_DAYS * 86400:
                h = fetch(A, SITE + u); q = page(h) if h else None
                if h and q is None: raise Outage(f'{u}: page not readable')
                st['pages'][u] = {**(q or {'gone': 1}), 't': int(time.time())}; glued3397(st, u)
        ps = {n: st['pages'][u] for n, u in p['pages'].items() if not st['pages'][u].get('gone')}
        if ps and au([a for q in ps.values() for a in q['authors']]): pages[k] = (p, ps)
    sets, own = {}, []
    if hits or b['ga']:
        a0 = next((q['authors'][0] for _, ps in pages.values() for q in ps.values() if q['authors']), None) or next((a for a in b['authors'] if name(a) != 'fullcast'), '')
        tt = dict.fromkeys([RE_EDITION.sub('', RE_LINE.sub('', p['title'])) for p, _ in pages.values()] + ([bare(b['title'])[0]] if not pages else []))
        own = [p for p in (ask(A, st, '', b['asin']) if b['asin'] else []) if made(p) and not bare(p['title'])[1] and close(b['min'], p['runtime_length_min'])]  # (a part needs its set) the importer's checked ASIN: nothing to search
        found = own or [x for t in list(tt)[:3] for x in ask(A, st, t, a0, keep=made)] or [p for p in asked2737(A, b, st, 'api.audible.com', RE_FORM.sub('', b['title']).strip()) if made(p) and RE_MADE2737.search(re.sub(r'<[^>]+>', '', str(p.get('publisher_summary') or '')))]; sets = audible_sets([x for x in found if au([a['name'] for a in x['authors']]) or name(a0) in [name(a['name']) for a in x['authors']]])
    n_own_ = lambda ps_: len({p['asin'] for p in ps_}) == 1 and ps_[0]['asin'] == b['asin']  # F2830
    def pick(ks, of):  # Audible's parts of this production
        for (k, n), s in sets.items():
            if (k in ks or s.get('alt') in ks) and (n == of or n == 1) and (e := {q: v for q, v in s.items() if q != 'alt'}) and len(e) == n: yield n, e
    for k, (p, ps) in pages.items():
        ks = {k[2], key(RE_LINE.sub('', p['title'])), f'{k[0]} {k[2]}'.strip()}; ks |= {x for x, _ in sets if own and n_own_(own) and misspelt2830(x, ks)}; n = p['of']; part = own_part[0] if own_part[1] == n and not whole3359(b, own_part[0], n, ps, [e for m, e in pick(ks, n) if m == n]) else None; use = ({part: ps[part]} if part in ps else {}) if part else ps
        if len(use) != (1 if part else n): why = 'the publisher shows not every part' if not part else f'the publisher shows no part {part}'  # F1983: never the page of another part; Audible may still have it
        if not part and len(ps) != n: continue
        for m, e in [*pick(ks, n), (0, {})]:
            e = {part: e[part]} if part and m == n and part in e else e
            exact = sum(v['runtime_length_min'] for v in e.values()); rough = hours2786(b['min'], [q['min'] for q in use.values()]); cast = [c for q in use.values() for c in q['cast']]
            if e and close(b['min'], exact): got.append((3, abs(b['min'] - exact), k, part, n, use, e, f"length {b['min']:.0f} = {exact} min at Audible"))
            elif e and rough and abs(b['min'] - exact) <= 0.2 * exact and (shared(b, cast) >= 2 or b['asin'] in [v['asin'] for v in e.values()]): got.append((2.2, abs(b['min'] - exact), k, part, n, use, e, f"cast or ASIN agrees ({shared(b, cast)} names), but the file has {b['min']:.0f} of {exact} min"))
            elif rough and abs(b['min'] - rough) <= 35 * len(use) + 0.03 * rough and (shared(b, cast) >= 2 or b['shop'] and known) and not e: got.append((2, abs(b['min'] - rough), k, part, n, use, {}, f"length {b['min']:.0f} ~ {rough} min at the publisher, {shared(b, cast)} names of the cast in the file"))
            elif e or rough: why = f"length {b['min']:.0f} min, the production has {exact or rough}"
    if not got or got[0][0] < 3:  # an old production whose page is gone (Elantris, Warbreaker in three parts)
        for (k, n), s in sets.items():
            e = {q: v for q, v in s.items() if q != 'alt'}
            if len(e) == n and (k in names(b) or s.get('alt') in names(b)) and close(b['min'], x := sum(v['runtime_length_min'] for v in e.values())): got.append((3 if n > 1 else 2.5, abs(b['min'] - x), (None, None, k), None, n, {}, e, f"length {b['min']:.0f} = {x} min at Audible"))
            elif n > 1 and own_part[1] == n and own_part[0] in e and (k in names(b) or s.get('alt') in names(b)) and close(b['min'], x := e[own_part[0]]['runtime_length_min']): got.append((2.9, abs(b['min'] - x), (None, None, k), own_part[0], n, {}, {own_part[0]: e[own_part[0]]}, f"length {b['min']:.0f} = {x} min at Audible, part {own_part[0]}"))  # F2207: one part of a set, no page, no ASIN
    if (not got or max(x[0] for x in got) < 3) and b['asin']:  # the importer names the ASIN of the dramatized edition: its title may be another than the folder's; the ordinary reading's ASIN proves nothing here
        for p in ask(A, st, '', b['asin']):
            t, pa, of = bare(p['title'])
            if RE_GA.search(str(p.get('publisher_name'))) and close(b['min'], p['runtime_length_min']) and au([a['name'] for a in p['authors']]):
                lb = next(((k, q) for k, q in prods.items() if key(label(p['title'])['title']) == k[2]), (None, None))
                got.append((2.9, 0, lb[0] or (None, None, key(label(p['title'])['title'])), pa, of or 1, {}, {1: p}, f"its ASIN, length {b['min']:.0f} = {p['runtime_length_min']} min at Audible"))
    if not got and b['ga'] and known and not own_part[1] and (fs_ := [x for x in forms2739(b) if ': ' in x]):
        # F2781 ('Astonishing X-Men - Days of Future Past', the tag; 'X-Men - Days of Future Past', the folder): the title behind the colon is asked for, the whole title of the product has to be one of ours. A file that names GraphicAudio may be 5 % longer or shorter (292 of 283 min) when it is the only one
        ps_ = {p['asin']: p for t in list(dict.fromkeys(x.split(': ', 1)[1] for x in fs_))[:2] for p in ask(A, st, t, next(a for a in b['authors'] if not nobody(a)), keep=made, of='behind') if not bare(p['title'])[1] and key(bare(p['title'])[0]) in {key(x) for x in fs_} and au([a['name'] for a in p['authors']]) and p.get('runtime_length_min')}
        for p in ps_.values():
            m = p['runtime_length_min']; ok_ = close(b['min'], m)
            if ok_ or len(ps_) == 1 and said2739(b) == 'name' and abs(b['min'] - m) <= 0.05 * m: got.append((2.5 if ok_ else 2.3, abs(b['min'] - m), (None, None, key(bare(p['title'])[0])), None, 1, {}, {1: p}, f"length {b['min']:.0f} {'=' if ok_ else '~'} {m} min at Audible" + ('' if ok_ else f', the file names {NAME}')))
    if any(x[0] == 2 for x in got) and (o_ := other(A, b, st) if b['asin'] else None) and o_['aud'][0]['asin'] == b['asin'] and house(o_['aud'][0]): got = [x for x in got if x[0] != 2 or shared(b, [c for q in x[5].values() for c in q['cast']]) >= 2]  # F2720: rounded hours and the word 'Dramatized' against the file's own product of another house
    if got:
        seen = lambda x: shared(b, [c for q in x[5].values() for c in q['cast']]); g = sorted(got, key=lambda x: (-x[0], -seen(x) if x[0] == 2 else 0, x[1]))[0]
        if g[0] == 2 and any(x[0] == 2 and x[2] != g[2] and seen(x) >= seen(g) for x in got): return {'kind': 'none', 'why': 'two productions of this title fit the rounded hours'}  # F1983
        return {'kind': 'ga', 'part': g[3], 'of': g[4] if g[3] else 1, 'pages': [g[5][i] for i in sorted(g[5])], 'aud': [g[6][i] for i in sorted(g[6])], 'why': g[7], 'short': g[0] == 2.2, 'key': g[2][2], 'label': next((p for k, (p, _) in pages.items() if k == g[2]), None) or ({**label(g[6][min(g[6])]['title']), 'pages': {}} if g[6] and not g[5] else None)}
    if o_ := other(A, b, st): return licensed2740(o_, b['path'], st)
    if (p_ := reading2739(A, b, st)) and (o_ := licensed2740({'kind': 'other', 'part': None, 'of': 1, 'pages': [], 'aud': [p_], 'why': f"length {b['min']:.0f} = {p_['runtime_length_min']} min at Audible"}, b['path'], st))['kind'] == 'ga': return o_
    if v_ := version3374(A, b, st): return v_
    return {'kind': 'none', 'why': why, **({'more': r_} if (r_ := reason3375(A, b, st)) else {})}


def ask(A, st, title, author, host='api.audible.com', keep=None, of=''):
    """Audible's products for title + author (no title: for an ASIN), kept for REFRESH_DAYS. keep: which of them (50 whole answers per book would make a state of 100 MB for 800 books), of: its name in the key."""
    q = f'{host}|{title}|{author}' + (f'|{of}' if of else ''); e = st['audible'].get(q)
    if not e or time.time() - e['t'] > A.REFRESH_DAYS * 86400: e = st['audible'][q] = {'t': int(time.time()), 'p': [p for p in (audible(A, host, title=title, author=author) if title else audible(A, host, asins=author)) if not keep or keep(p)]}
    return e['p']


def ahead(A, st, asins):
    """The products of many books' own ASINs, 50 with one question; the answer 'no such product' is kept, too."""
    now = time.time(); todo = [a for a in dict.fromkeys(asins) if a and now - (st['audible'].get(f'api.audible.com||{a}') or {'t': 0})['t'] > A.REFRESH_DAYS * 86400]
    for i in range(0, len(todo), 50):
        got = {p['asin']: p for p in audible(A, asins=','.join(todo[i:i + 50]))}
        for a in todo[i:i + 50]: st['audible'][f'api.audible.com||{a}'] = {'t': int(now), 'p': [got[a]] if a in got else []}


def house(p): return not nobody(p.get('publisher_name')) and not RE_GA.search(str(p.get('publisher_name'))) and not RE_MADE2737.search(re.sub(r'<[^>]+>', '', str(p.get('publisher_summary') or '')))  # F2720: Audible names another publisher (BBC, Simon & Schuster, L.A. Theatre Works)


def made(p):
    """GraphicAudio's product. F2720 ('The Hitchhiker's Guide to the Galaxy: The Primary Phase (Dramatized)', BBC): 'dramatized' in a title proves it only when Audible names no publisher at all."""
    return not house(p) and bool(RE_GA.search(str(p.get('publisher_name'))) or RE_DRAMA.search(f"{p['title']} {p.get('subtitle')}") or RE_MADE2737.search(re.sub(r'<[^>]+>', '', str(p.get('publisher_summary') or ''))))


RE_MARK2739 = re.compile(r'(?i)(?<!full.cast )dramati[sz]ed\s+adaptation')


def own_house(hit):
    """F2720: a kept answer that took another house's product for GraphicAudio's -> the same product as `other`. With a page of the publisher it is proven otherwise."""
    if hit.get('kind') != 'ga' or hit.get('said') or hit.get('pages') or len(hit.get('aud') or []) != 1 or not house(hit['aud'][0]): return hit
    return {**hit, 'kind': 'other', 'label': None, 'part': None, 'of': 1}


RE_CAST2740 = re.compile(r'(?i)\bpodcast|sirius\s*xm|\bstitcher\b|audible originals?\b')


def company2740(st, p):
    """Is a named reader of this product one of GraphicAudio's company (five of its own pages at least)?"""
    ns = {name(n['name']) for n in p.get('narrators') or [] if not nobody(n['name'])}; return bool(ns) and max(sum(any(name(c) == n for c in q.get('cast') or []) for q in st['pages'].values()) for n in ns) >= 5


def licensed2740(hit, path, st):
    """F2740 ('Ant-Man: Natural Enemy'): Marvel sells GraphicAudio's dramas under its own name; the text of this one does not say so. The comic house as publisher, 'Full Cast' among the readers and the mark in the folder -> GraphicAudio's production.
    But Marvel's own podcasts ('Marvel's Wastelanders', 'Wolverine: The Long Night', with SiriusXM and Stitcher) have a full cast as well, and the mark is the importer's word: a named reader has to be of GraphicAudio's company
    (on five of its kept pages: Richard Rohan stands on 254 of 447), unless the folder itself names GraphicAudio; a text that speaks of a podcast is never one."""
    p = hit['aud'][0] if hit.get('kind') == 'other' and len(hit.get('aud') or []) == 1 else None
    if p and not house(p) and not bare(p['title'])[1] and (RE_GA.search(str(p.get('publisher_name'))) or RE_MADE2737.search(re.sub(r'<[^>]+>', '', str(p.get('publisher_summary') or '')))):
        # F2833 ('The Ultimates: Against All Enemies', folder only '{Full Cast}', Marvel as publisher): the product's own text ends with 'GraphicAudio(R) Production.': it needs no word of the importer
        return {**hit, 'kind': 'ga', 'said': 1, 'key': key(bare(p['title'])[0]), 'label': {**label(p['title']), 'pages': {}}}
    if not p or not re.fullmatch(r'(?i)(?:marvel|dc)(?: comics| entertainment)?', str(p.get('publisher_name')).strip()) or not any(name(n['name']) in ('fullcast', 'afullcast') for n in p.get('narrators') or []) or RE_CAST2740.search(f"{p.get('title')} {p.get('subtitle')} {p.get('publisher_summary')}") or not (RE_GA.search(path) or RE_MARK2739.search(path) and company2740(st, p)): return hit
    return {**hit, 'kind': 'ga', 'said': 1, 'key': key(bare(p['title'])[0]), 'label': {**label(p['title']), 'pages': {}}}


def asked2737(A, b, st, h, t):
    """Audible's products for this title of about this length, one kept question."""
    return ask(A, st, re.split(r'[:.] ', t)[0], b['authors'][0] if b['authors'] else '', h, lambda p: p['asin'] == b['asin'] or close(b['min'], p['runtime_length_min']), f"{b['min']:.0f}")


def parts3302(lens, durs, tail=45, short=10):
    """F3302 ('Battlefield Earth', Galaxy Audio, its own ASIN, +95 of 2753 min): 248 files, each with music behind its chapter that Audible does not have. The marks of the file are Audible's chapters from the first to the last (up to four of them under one mark, a mark
    up to 45 s longer, one in a hundred an extra), and the first two and the last one are the same to the second: another reader's announcement and credits are not. The same proof as the importer's (label_check.parts_with_tails). The cast is NO proof: the importer
    writes Audible's names into the file. -> matching marks or 0"""
    n = len(durs)
    if n < 20 or len(lens) < 20 or durs[-1] < 20 or abs(durs[-1] - lens[-1]) > 1: return 0
    i = fit = extra = 0
    for k, d in enumerate(durs):
        best, t = None, 0.0
        for m in range(1, min(4, len(lens) - i) + 1):
            t += lens[i + m - 1]; long_ = sum(1 for x in lens[i:i + m] if x > 30)
            if -short <= d - t <= tail * max(1, long_) and (best is None or abs(d - t) < best[0]): best = (abs(d - t), m)
        if k < 2 and (best is None or best[0] > 1 or d < 20): return 0
        if best is None:
            extra += 1
            if extra > n // 100: return 0
            continue
        i += best[1]; fit += 1
    return fit if i == len(lens) else 0


def same_parts3302(A, b, p):
    """The marks inside the file against the chapters of its own ASIN, only for a file up to 5 % longer. -> matching marks or 0"""
    m = p.get('runtime_length_min') or 0
    if not m or not 0 < b['min'] - m <= 0.05 * m or len(b.get('marks') or []) < 20: return 0
    aud = A.audible_chapters(p['asin'], str(p.get('host') or 'api.audible.com').replace('api.', 'www.')); return parts3302([c[1] for c in aud[0]], b['marks']) if aud else 0


VERDICTS3374, VERDICT_SLACK = 'import_verdicts.json', lambda s: max(5, s * 0.001)  # seconds the two programs may measure one file differently ('The Secondary Phase': 3.8 s of 2.9 h)
_VERDICTS = {}  # path -> (mtime, size, content)
RE_PRODUCT3374 = re.compile(r"(?i)\bre-?master|\bre-?record|\bre-?mix|\bre-?(?:issue|release)|\bnew(?:ly)? (?:mix|recorded|restored|edited|digital|edition|version|release)|\b(?:digitally|specially) (?:restored|recorded|edited)|\bbonus\b|\bextra (?:chapters?|materials?|content|scenes?|features?|interviews?|episodes?)\b|\balso (?:included|includes|features?|contains?)\b|\binterviews? (?:with|by|between) (?:the |its |their )?(?:author|writer|director|producer|cast|actors?|stars?|creators?)\b|\bexclusive (?:audio|interviews?|content|materials?|to audible)\b|\b(?:previously )?(?:unreleased|unheard|unbroadcast)\b|\b(?:with an|new|includes an) introduction by\b|\bsleeve ?notes\b|\bbooklet\b|\b(?:CDs?|(?:\d+|two|three|four|five|six)[ -]discs?|audiobook|audio edition|running time)\b|\bthis (?:(?:new|audio|special|digital|unabridged|remastered|complete) )?(?:edition|release|recording|version)\b|\btheme tune\b")


def verdicts3374(A):
    """The importer's own file (what it proved about each recording), written by ANOTHER program: read quietly, never written, copied or taken for a state of ours. Missing, broken or half-written = empty, which is as before F3374: nothing is ever taken away because of it."""
    p = os.path.join(A.SCRIPT_DIR, VERDICTS3374)
    try:
        s = os.stat(p); k = (s.st_mtime_ns, s.st_size)
        if (_VERDICTS.get(p) or ((), {}))[0] != k:
            with open(p, encoding='utf-8') as f: d = json.load(f)
            _VERDICTS[p] = (k, d if isinstance(d, dict) else {})
        return _VERDICTS[p][1]
    except (OSError, ValueError): return {}


def verdict3374(A, b):
    """The verdict about exactly this file: by the item id, which outlives a renamed folder, else '<library folder>/<book folder>'; and the same duration (another file since then: none)."""
    d = verdicts3374(A); i = b.get('id'); of = lambda v: isinstance(v, dict) and v.get('item_id') or ''; at = d.get(b.get('place') or '')
    def fits(v):
        try: return isinstance(v, dict) and b['min'] and abs(float(v['duration']) - b['min'] * 60) <= VERDICT_SLACK(b['min'] * 60)
        except (KeyError, TypeError, ValueError): return False
    return next((v for v in [*(x for x in d.values() if i and of(x) == i), *([at] if not i or of(at) in ('', i) else [])] if fits(v)), {})  # a folder's entry that belongs to another item says nothing


def play_text3374(t):
    """The product's text without the sentences about the product: a bonus interview, the new mix, the theme tune recorded again are not in our recording. What is left has to say something, else ''."""
    out = []
    for x in re.split(r'(?i)(?:<br\s*/?>\s*){2,}|\s*</?p\b[^>]*>\s*', t or ''):
        s = re.split(r'(?<=[.!?…])((?:</\w+>)*)\s+(?=(?:<\w+>)*["“‘\'(]?[A-Z0-9])', x); s = [a + (c or '') for a, c in zip(s[::2], [*s[1::2], ''])]
        k = ' '.join(y for y in s if not RE_PRODUCT3374.search(re.sub(r'<[^>]+>|&\w+;', ' ', y))).strip()
        if len(k) < len(x.strip()) and re.search(r'<', k) and any(len(re.findall(rf'(?i)<{g}>', k)) != len(re.findall(rf'(?i)</{g}>', k)) for g in ('b', 'i', 'em', 'strong', 'u')): k = re.sub(r'<[^>]+>', '', k)
        if re.search(r'\w', re.sub(r'<[^>]+>|&\w+;', '', k)): out.append(f'<p>{k}</p>')
    return ''.join(out) if len(re.sub(r'<[^>]+>', '', ''.join(out))) >= 100 else ''


def version3374(A, b, st):
    """F3374 ('The Hitchhiker's Guide to the Galaxy: The Secondary Phase': our file is the broadcast, Audible sells a new mix with an interview behind it): the importer has proved the play and its volume, and says whose title, series, cover and text belong to it (`other_version`, `data_of`).
    The product comes without everything that is true of ITS recording only: ASIN, ISBN, length (so no chapters), ratings, publisher, dates. The readers only when they are the file's own or heard in it (`narrators_from`; 'audible' is this very product's list again), all stand in the product's cast and it proved the whole play by its episodes. Another writer or title: nothing. -> hit or None"""
    v = verdict3374(A, b); a = str(v.get('data_of') or '')
    if v.get('kind') != 'other_version' or v.get('asin') or not re.fullmatch(r'[0-9A-Z]{10}', a): return None
    for h in ('api.audible.com', 'api.audible.co.uk', 'api.audible.de'):
        for p in ask(A, st, '', a, h):
            if p['asin'] != a or not writers2789([x['name'] for x in p['authors']], b['authors']) or not any(n in key(p['title']) for n in names(b)): continue
            has = {name(x['name']) for x in p.get('narrators') or []}; r = [str(x) for x in v.get('narrators') or [] if not nobody(x)] if isinstance(v.get('narrators'), list) else []
            ok = 'episodes' in (v.get('basis') or []) and v.get('narrators_from') in ('file', 'heard') and len(r) > 1 and {name(x) for x in r} <= has
            q = {**p, 'subtitle': None if RE_PRODUCT3374.search(str(p.get('subtitle') or '')) else p.get('subtitle'), 'asin': '', 'isbn': None, 'runtime_length_min': 0, 'rating': {}, 'publisher_name': None, 'release_date': None, 'copyright': '', 'narrators': [{'name': x} for x in r] if ok else [], 'publisher_summary': play_text3374(p.get('publisher_summary'))}
            return {'kind': 'other', 'part': None, 'of': 1, 'pages': [], 'aud': [q], 'why': f"another version of {a} (the importer: {', '.join(map(str, v.get('basis') or []))})", 'label': None, 'version': a}
    return None


def reason3375(A, b, st):
    """The true reason of a drama without proof whose own ASIN Audible knows: 'no production of this title' was wrong for 'The Secondary Phase'. No question that `other` has not asked."""
    p = next((p for h in ('api.audible.com', 'api.audible.co.uk', 'api.audible.de') for p in (st['audible'].get(f"{h}||{b['asin']}") or {}).get('p') or []), None) if b['asin'] else None
    if not p: return ''
    if not writers2789([a['name'] for a in p['authors']], b['authors']) or not any(n in key(p['title']) for n in names(b)): return f"its ASIN {b['asin']} is '{p['title']}' by {', '.join(a['name'] for a in p['authors'])} at Audible"
    return f"its ASIN {b['asin']} has {p.get('runtime_length_min')} min at Audible, the file {b['min']:.0f}" if not close(b['min'], p.get('runtime_length_min')) else ''


def other(A, b, st):
    """Not GraphicAudio: the product of its own ASIN, or of the same title, author and length (1 %, 3 min) with a common name."""
    german = bool(re.search(r'(?i)h[öo]e?rspiel|\bder\b|\bdie\b|\bund\b', b['title'])); t = RE_FORM.sub('', b['title']).strip()
    if b['asin']:  # its own product, wherever it is sold ('His Dark Materials Part 1: Northern Lights' in Britain only)
        for h in ('api.audible.com', 'api.audible.co.uk', 'api.audible.de'):
            for p in ask(A, st, '', b['asin'], h):
                if writers2789([a['name'] for a in p['authors']], b['authors']) and any(n in key(p['title']) for n in names(b)) and ((near_ := close(b['min'], p['runtime_length_min'])) or (fit := same_parts3302(A, b, p))):
                    return {'kind': 'other', 'part': None, 'of': 1, 'pages': [], 'aud': [p], 'why': f"length {b['min']:.0f} {'=' if near_ else '~'} {p['runtime_length_min']} min at Audible, its ASIN" + ('' if near_ else f", {fit} of its {len(b['marks'])} marks are Audible's chapters"), 'label': None}
    for h in (('api.audible.de', 'api.audible.com') if german else ('api.audible.com', 'api.audible.co.uk')):
        ps = asked2737(A, b, st, h, t)
        for p in ps:
            if (own := [a for a in b['authors'] if name(a) not in ('fullcast', 'various', '')]) and not writers2789([a['name'] for a in p['authors']], own): continue  # F1983: another writer's book of this name
            tk = {key(p['title']), key(f"{p['title']} {p.get('subtitle') or ''}"), key(bare(p['title'])[0])}; m = p['runtime_length_min']
            if not (tk & names(b) or any(x.startswith(key(t) + ' ') for x in tk)) or not m: continue
            if p['asin'] == b['asin'] and close(b['min'], m) or abs(b['min'] - m) <= max(3, 0.01 * m) and shared(b, [n['name'] for n in p['narrators']]):
                return {'kind': 'other', 'part': None, 'of': 1, 'pages': [], 'aud': [p], 'why': f"length {b['min']:.0f} = {m} min at Audible, " + ('its ASIN' if p['asin'] == b['asin'] else 'its cast'), 'label': None}
    return None


# ---------------------------------------------------------------- the owner's other libraries
def index(E, rows):
    """[(library, item, is audiobook)] -> the works of the other libraries, for `work`."""
    out = []
    for l, i, au in rows:
        m = (i.get('media') or {}).get('metadata') or {}
        if not m.get('title') or i.get('isMissing'): continue
        se = [(s, str(q or '')) for s, q in E.eb_series849(m, l)]
        out.append({'title': m['title'], 'key': key(m['title']), 'id': i['id'], 'authors': [a['name'] for a in m['authors']] if isinstance(m.get('authors'), list) else E.author_list732(m.get('authorName')), 'series': se, 'year': str(m.get('publishedYear') or ''),
                    'genres': list(m.get('genres') or []), 'asin': m.get('asin') or '', 'audio': au, 'lang': m.get('language') or '', 'sub': m.get('subtitle') or '', 'publisher': m.get('publisher') or '', 'cast': re.split(r',\s*', m.get('narratorName') or '')})
    READERS2714.update(name(n) for x in out if x['audio'] for n in x['cast'])
    return out


def exact(E, w):
    """The work with its item's own lists: the listing has one string for the series ('Mistborn, Era 1: Original Trilogy #1, The Mistborn Saga #1')."""
    m = ((E.full(w['id']) or {}).get('media') or {}).get('metadata') or {}
    if not m.get('title'): return dict(w)
    return {**w, 'series': [(s, str(q or '')) for s, q in E.eb_series849(m)], 'authors': [a['name'] for a in m.get('authors') or [] if a.get('name')] or w['authors'], 'cast': list(m.get('narrators') or []) or w['cast']}


def misprint3152(a, b):
    """F3152 ('Down Among the Deadman' of the publisher and Audible, the book is 'Down Among the Dead Men'): one title but for one letter. Only asked for the same author, row and number. Another number or a word more is another title."""
    x, y = a.replace(' ', ''), b.replace(' ', ''); return min(len(x), len(y)) >= 12 and abs(len(x) - len(y)) <= 1 and re.findall(r'\d+', a) == re.findall(r'\d+', b) and sum(m.size for m in difflib.SequenceMatcher(None, x, y, autojunk=False).get_matching_blocks()) >= max(len(x), len(y)) - 1


def work(E, b, hit, idx):
    """The ordinary edition of the same work: the same author AND the same title, or the same series and number with a title that ends alike ('Alcatraz Versus the Dark Talent' - 'The Dark Talent')."""
    l = hit.get('label') or {}; asin = hit['aud'][0]['asin'] if len(hit['aud']) == 1 else ''
    if asin and (w := [x for x in idx if x['asin'] == asin]): return {**exact(E, w[0]), 'same': True, 'ids': [x['id'] for x in w][:4]}
    ks = {key(x) for t in (l.get('title'), *([] if l.get('title') else [no_call3154(bare(b['title'])[0])])) if t for x in (t, RE_LINE.sub('', t), RE_EDITION.sub('', t))} - {''} | ({hit['key']} if hit.get('key') and not l.get('title') else set()); aus = [*{name(a): a for a in [*(a for q in hit['pages'] for a in q['authors']), *b['authors']]}.values()]
    if hit['kind'] == 'other' and len(hit['aud']) == 1: ks |= {key(bare(hit['aud'][0].get('title') or '')[0])} - {''}  # F3242 ('Die Therapie: Das Hörspiel zur Prime Video Serie ...' of the folder): Audible's own title in the first run, not in the second one only
    cand = [x for x in idx if writers2789(x['authors'], aus)]; ser = {(key(s), str(q)) for s, q in [*b['series'], (l.get('series') or '', l.get('no') or ''), series_of(hit, b)[:2], *filter(None, [hit['kind'] == 'ga' and place(b)])] if s and q}  # F2204: Audible's or the folder's number too, else the title is found in the second run only (when the series stands in ABS)
    r = [x for x in cand if x['key'] in ks] or [x for x in cand if len(x['key']) > 5 and any(k.endswith(' ' + x['key']) for k in ks) and {(key(s), q) for s, q in x['series']} & ser] or [x for x in cand if {(key(s), str(q)) for s, q in x['series']} & ser and any(misprint3152(k, x['key']) for k in ks)]
    if not r: return None
    if hit['kind'] == 'other' and len({tuple(x['series']) for x in r if x['audio']}) > 1: r = [x for x in r if set(x['series']) & set(b['series'])]
    r.sort(key=lambda x: (not x['audio'], not x['genres'])); w = exact(E, r[0]) if r else None
    if w: w['ids'] = [x['id'] for x in r][:4]  # F2343
    if w and (ys := sorted(x['year'] for x in r if x['year'].isdigit())): w['year'] = ys[0]
    return w


TURN2195 = 86400


_PRODS = {'rows': None, 'p': {}}


def shelf(st, me, aus, idx):
    """F2222 ('Shadow's Son' alone = 'Shadow Saga' #1 by the publisher, the e-books of 2 and 3 here = 'Shadow'): the other volumes of the publisher's series, by its catalogue, that the other libraries have as ordinary editions: same author, same title. -> [(publisher's number, [(series, number)])]"""
    if not idx: return []
    if _PRODS['rows'] is not st['catalog']['rows']: _PRODS.update(rows=st['catalog']['rows'], p=productions(st['catalog']['rows']))
    want_, s = {}, key(me['series'])
    for k in _PRODS['p']:
        if k[0] == s and k[1] and k[2]: want_.setdefault(k[2], set()).add(str(k[1]))
    # review: the publisher's productions are English; a translation of the same title ('Red Rising') carries the series name of its own language
    return [(no, x['series']) for x in idx if x['key'] in want_ and (x.get('lang') or 'en').strip().lower().startswith('en') and {name(a) for a in x['authors']} & aus for no in sorted(want_[x['key']])]


def alike2910(a, b):
    """F2910: one name but for 'The' in front or 'Series' behind ('Elemental' / 'The Elemental', 'The Harbinger Series' / 'The Harbinger')."""
    n = lambda s: re.sub(r'(?i)^the\s+|\s+series$', '', re.sub(r'\s+', ' ', str(s or '')).strip()).lower(); return bool(n(a)) and n(a) == n(b)


def with_the2910(name_, hit, aus, idx):
    """F2910 ('Riyria Revelations' of the e-book 'Avempartha', which cannot take 'The' because the omnibus editions with other numbers stand under it): this library has only the publisher's volumes. Its own name with 'The' counts when a row of this author is called so in the other libraries, too."""
    l = aside(str((hit.get('label') or {}).get('series') or '')); return l if hit.get('kind') == 'ga' and l.lower() == 'the ' + str(name_ or '').lower() and any(s == l and {name(a) for a in x['authors']} & aus for x in idx for s, _ in x['series']) else name_


def bare_row3363(s, p, l, ps):
    """F3363 ('Ghost, Volume 1: In the Smoke and Din' stands in Audible's row 'The Ghost'): the article is Audible's alone when the product's own title, the publisher's title and his page all name the row without it."""
    n = s[4:]; return s.lower().startswith('the ') and bool(re.match(rf"(?i){re.escape(n)}[,:]?\s+(?:volume|vol\.?|book|part|issue|#)?\s*\d", str(p.get('title') or ''))) and all(str(x or '').lower() == n.lower() for x in (l.get('series'), *(q.get('series') for q in ps))) and bool(ps)


def told3213(e):
    """Audible's names for the series of this production that are the publisher's but for 'The' or 'Series', each once."""
    h = e.get('hit') or {}; s = series_kept(e)[0]; return {n for p in h.get('aud') or [] for x in p.get('series') or [] if x.get('title') and alike2910(n := aside(bare(x['title'])[0]), (h.get('label') or {}).get('series') or s)}


def row_name(st, k, e, idx=()):
    """F2195 ('Child of a Mad God' = 'A Tale of the Coven' #1 by the publisher, 'Reckoning of Fallen Gods' = 'The Coven' #2 by the e-book here): the volumes of one publisher's series by one author carry ONE name. The library's name comes from the volumes
    whose ordinary edition is here and has the publisher's number in a series of its own ('The Mistborn Saga' #5, not 'Era 2' #2); most volumes win, a tie decides only for the publisher's own name. Once taken it stays (e['row'], or that of a sister volume) until the editions say another one.
    Review: an edition numbered otherwise only (Era 2 #1 = the publisher's #4) or beside the publisher's own series shows that the names here are part series: no vote at all; another name than the one taken has to stand for a day (`turn`): a passing fault in one edition does not drag the row."""
    l = lambda x: dict(zip(('series', 'no'), series_kept(x))); au = lambda x: {name(a) for q in (x.get('hit') or {}).get('pages') or [] for a in q['authors']} | {name(a['name']) for p in (x.get('hit') or {}).get('aud') or [] for a in p.get('authors') or []}; me, votes = l(e), {}
    if not me.get('series') or not me.get('no'): return ''
    sis = [x for k2, x in st['books'].items() if k2 != k and x.get('kind') == 'ga' and l(x).get('no') and key(l(x).get('series')) == key(me['series']) and au(x) & au(e)]; part = False
    for no, ns in [(str(l(x)['no']), [(s, str(q)) for s, q in (x.get('work') or {}).get('series') or []]) for x in sis] + shelf(st, me, au(e), idx):
        part |= any(q for _, q in ns) and no not in [q for _, q in ns] or any(key(s) == key(me['series']) and q != no for s, q in ns)
        for s, q in ns:
            if q == no: votes.setdefault(s, set()).add(q)
    if part: votes = {}
    if votes: votes_ = {}; [votes_.setdefault(with_the2910(s, e.get('hit') or {}, au(e), idx), set()).update(v) for s, v in votes.items()]; votes = votes_
    s3213 = ''
    if not votes and not e.get('row') and not told3213(e):  # F3213 ('Judgement Day', Templar Chronicles 5, has no product at Audible; five others stand there under 'The Templar Chronicles')
        from collections import Counter; ns = Counter(n for x in sis for n in told3213(x)); s_, q_ = (ns.most_common(1) or [('', 0)])[0]
        if q_ >= 2 and q_ > sum(ns.values()) / 2 and s_ != me['series'] and alike2910(s_, me['series']): s3213 = s_
    top = [s for s, v in votes.items() if len(v) == max(map(len, votes.values()))]; rows = {x['row'] for x in sis if x.get('row')}
    old = e.get('row') or (rows.pop() if len(rows) == 1 else '' if rows else s3213); old = next((n for a in makers(e.get('hit') or {}) if (n := _SHORT3150.get((a, key(old))))), old); new = top[0] if len(top) == 1 else next((s for s in sorted(top) if key(s) == key(me['series'])), '')
    if not new or not old or new == old or alike2910(new, old): e.pop('turn', None); return new or old  # F2910: a rename of the row (F2800) reaches the dramas in the same run; the day is for another name
    if (e.get('turn') or [''])[0] != new: e['turn'] = [new, int(time.time())]
    return new if time.time() - e['turn'][1] >= TURN2195 else old


def rows_follow(A, E, S, st, libs, idx=(), only=None):
    """F2196: a volume read earlier in this run, or one a quick run does not look at, takes the name of its row as soon as another volume has it. Only the series, only over this step's own value. -> books changed"""
    n = 0; aliases(st)
    for k, e in st['books'].items():
        if only is not None and k not in only: continue  # F3011: the others follow in the next normal run
        sk_ = series_kept(e); l = {'no': sk_[1]}; lib, iid = next(((x, k[len(x) + 1:]) for x in libs if k.startswith(x + '_')), ('', ''))
        if not lib or e.get('kind') != 'ga' or e.get('work') or not e.get('w') or not (r := row_name(st, k, e, idx) or (sk_[0] if sk_[2] == 'publisher + Audible' else '')): continue
        if sk_[2] != 'publisher + Audible': e['row'] = r
        r = aside(r)  # F2911 ('The Harbinger Series'): as `want` writes it, else the two wrote against each other in every run
        if not l['no'] and (x_ := range3351(e.get('hit') or {})):  # F3351: only the range this step wrote itself, behind the name of that very series; else its row is not touched
            if key(line(x_[0])) != key(line(r)) or not re.search(rf'#{re.escape(x_[1])}(?:,|$)', str(e['w'].get('series') or '')): continue
            l['no'] = x_[1]
        h_ = e['hit']; new = [{'name': r, 'sequence': split2810(st, h_, {'authors': []}, (r, (h_.get('label') or {}).get('series')), l['no'], h_.get('part'), h_.get('of'))}]
        if (o_ := e.get('own2812')) and not new[0]['sequence']: new.append({'name': o_, 'sequence': split2810(st, h_, {'authors': []}, (o_,), '1', h_.get('part'), h_.get('of'))})  # F2812
        if A.listing_value('series', new) == e['w'].get('series') or (A.OVERRIDES.get(k) or {}).get('ignore'): continue
        try:
            it = E.full(iid); b, m = facts(it), it['media']['metadata']; locks = S.expand_locks({t.strip() for t in it['media'].get('tags') or [] if isinstance(t, str)}); done = {}
            if it.get('isMissing') or 'lock_all' in locks or not (c := changes(A, b, m, locks, {'series': new}, e['w'], A.MANUAL_FIELDS.get(k) or {})): continue
            if A.abs_update(iid, k, b['title'], c, m, SRC, written=done) and done.get('series'): n += 1; e['w']['series'] = A.listing_value('series', done['series'])
        except Exception as x: logging.warning(f"🎭 series of '{iid}': not taken over ({type(x).__name__}: {x}) - again in the next run")
    return n


def row_wins3241(own, others):
    """F3241 ('The Peach Blonde Bomber', Nuclear Bombshell 0: Audible files it under 'Fantasy > Epic', its sisters are all 'Mystery, Science Fiction, Humorous'): three other volumes and more (two parts of one volume count once) have the same genres without exception, this one lacks one of theirs and is of a kind
    (Fantasy, Science Fiction, Horror ...) none of them is: it gets the row's genres. More or fewer sub-genres alone are no contradiction. -> the row's genres or None"""
    from genre_order import KINDS; from abs_series import genre_key, AUDIENCE_GENRES, KIDS845
    aud = lambda x: genre_key(x) in AUDIENCE_GENRES | KIDS845; own_, own = [x for x in own if aud(x)], [x for x in own if not aud(x)]; others = [(q, [y for y in x if not aud(y)]) for q, x in others]  # F3383: whom a book is for is no part of the comparison, and each volume keeps its own word on it (behind the row's genres)
    s = {tuple(sorted(map(genre_key, x))) for _, x in others}; mine = {genre_key(x) for x in own}
    return [*others[0][1], *own_] if len({q for q, _ in others}) >= 3 and len(s) == 1 and (r := set(next(iter(s)))) - mine and (mine - r) & set(KINDS) and r & set(KINDS) else None


def teller3372(g, no):
    """F3372 ('Archie' 3, 4: 'Young Adult' alone, 5, 6: 'Contemporary Fiction'): for whom a book is says nothing about what it tells (F3256). Such a volume gets what two other volumes at least and most of those that tell anything have, its own genre behind it. g: {book: genres}, no: {book: number}. -> {book: genres}"""
    from collections import Counter; from abs_series import AUDIENCE_GENRES, KIDS845, genre_key
    for_ = lambda xs: all(genre_key(x) in AUDIENCE_GENRES | KIDS845 for x in xs); tell = {}
    for k in sorted(g):
        if g[k] and not for_(g[k]): tell.setdefault(no[k], g[k])
    c = Counter(x for v in tell.values() for x in dict.fromkeys(v) if not for_([x])); most = [x for x in dict.fromkeys(x for v in tell.values() for x in v) if c[x] >= 2 and 2 * c[x] > len(tell)]
    return {k: [*most, *v] for k, v in g.items() if v and for_(v)} if most else {}


def level2832(st):
    """F2832 ('The Boys: Volume 2' only 'Literary Fiction', five of the others 'Fantasy' first): the volumes of one row by one author have the same first genre, as in the book libraries: of those that stand first anywhere the one most volumes have at all (more than half, three at least).
    A volume that has it moves it to the front, one that shares nothing with any other volume takes the genres most of them have; the rest gets it in front of its own. Only GraphicAudio's productions with genres of their own (F3373: 'Dark War', whose ordinary edition says something else, too), not those that have the ordinary edition's; judged from every book's own genres, so the result does not depend on the order. -> {key: genres}
    F3171 ('Impact Winter' #1, #2 'Fantasy' first, #3 only 'Science Fiction'; 'Hitchhiker's Guide (radio plays)' #3 'Classics', #4 'Fantasy'): the dramas of other houses, too, but only a genre EVERY volume has moves to the front; nobody gets one Audible does not give him."""
    from collections import Counter; from abs_series import umbrella_series692 as umbrella, main_first3174 as main_first, AUDIENCE_GENRES, KIDS845, genre_key
    for_ = lambda y: genre_key(y) in AUDIENCE_GENRES | KIDS845
    rows, out, no = {}, {}, {}
    for k, e in st['books'].items():
        if e.get('kind') not in ('ga', 'other') or e.get('work') and not e.get('own73') or not e.get('own_g'): continue
        r = ([x for x in numbered(e['hit']) if not umbrella(x[0])] or [('', '')])[0] if e['kind'] == 'other' else ('', ''); no[k] = r[1] or e['hit'].get('key'); s = key(r[0] if e['kind'] == 'other' else e.get('row') or series_kept(e)[0])  # F3171: another house has neither row nor key
        for a in makers(e['hit']) if s else (): rows.setdefault((s, a, e['kind']), []).append(k)
    for r_, ks in sorted(rows.items()):
        g = {k: st['books'][k]['own_g'] for k in ks}
        own_ = g  # F3382 ('Archie' 5, 6: Audible names only 'Contemporary Fiction', four sisters 'Young Adult'): whom a book is for stands only where its own sources say it (owner, F626): no row hands that on, and it leads none
        if r_[2] == 'ga' and (told_ := teller3372(g, no)): out.update(told_); g = {k: told_.get(k, x) for k, x in g.items()}
        n = Counter(y for x in g.values() if (y := next((z for z in x if not for_(z)), None)))
        if not n: continue
        all_ = Counter(y for x in g.values() for y in set(x)); top = max(n, key=lambda y: (all_[y], n[y], y)); c = all_[top]
        if len({no[k] for k in ks}) < 3 or c < 3 or 2 * c <= len(ks) or r_[2] == 'other' and c < len(ks): continue
        most = [y for y in dict.fromkeys(y for k in sorted(ks) for y in g[k]) if 2 * all_[y] > len(ks) and y != top]
        for k in ks if r_[2] == 'ga' else ():
            if (x := row_wins3241(g[k], [(no[q], g[q]) for q in sorted(ks) if no[q] != no[k]])) and k not in out: out[k] = main_first([top, *(y for y in x if y != top)]) if top in x else x
        for k, x in g.items():
            if next((y for y in x if not for_(y)), None) == top or k in out: continue
            alone = not any(set(x) & set(o) for q, o in g.items() if q != k)
            out[k] = main_first([top, *(most if alone else [y for y in x if y != top])][:max(len(x), len(most) + 1 if alone else len(x) + 1)])  # F3174: 'Epic Fantasy' on all, 'Fantasy' on two of three
            if len(out[k]) > 6 and st['books'][k].get('own73'):  # F3373: no more than usual; first what no other volume has, from the end ('Private Investigators')
                for y in [y for y in reversed(out[k]) if y != top and all_[y] == 1][:len(out[k]) - 6]: out[k].remove(y)
            if out[k] == x: del out[k]
        for k in [k for k in ks if k in out]:
            out[k] = [y for y in out[k] if y in own_[k] or not for_(y)]
            if out[k] == own_[k] or not out[k]: del out[k]
    return out


def kept3231(A, S, k, genres):
    """F3231: the genres without the ones you took off this drama: they come back from no shelf and no row."""
    off = A.user_dropped(k, 'genres'); return [x for x in genres or [] if S.genre_key(x) not in off and x.lower() not in off]


def genres_follow2832(A, E, S, st, libs, only=None):
    """Writes what `level2832` says; e['lvl'] is what the row gives this book, so nothing is asked again in the next run. -> books changed"""
    n, want_ = 0, level2832(st)
    for k, e in st['books'].items():
        if only is not None and k not in only: continue  # F3011
        new = want_.get(k); old = e.get('lvl')
        if new == old or not e.get('w') or e.get('kind') not in ('ga', 'other') or (A.OVERRIDES.get(k) or {}).get('ignore'): continue
        lib, iid = next(((x, k[len(x) + 1:]) for x in libs if k.startswith(x + '_')), ('', ''))
        if not lib: continue
        v = new or e.get('own_g')
        if not v or e.get('work') and not e.get('own73'): e.pop('lvl', None); continue
        try:
            it = E.full(iid); b, m = facts(it), it['media']['metadata']; locks = S.expand_locks({t.strip() for t in it['media'].get('tags') or [] if isinstance(t, str)}); done = {}; hand = A.MANUAL_FIELDS.get(k) or {}
            if it.get('isMissing') or 'lock_all' in locks: continue
            v = kept3231(A, S, k, v); c = changes(A, b, m, locks, {'genres': v}, e['w'], hand) if v else {}
            if v and not c and 'lock_genres' not in locks and 'genres' not in hand and not mine(b, m, 'genres', e['w'], A) and A.listing_value('genres', m.get('genres')) == A.listing_value('genres', v) and [str(x).lower() for x in m.get('genres') or []] != [x.lower() for x in v]: c = {'genres': v}  # only the order
            if c and A.abs_update(iid, k, b['title'], c, m, SRC, written=done) and done.get('genres'): n += 1; e['w']['genres'] = A.listing_value('genres', done['genres']); logging.info(f"🎭 '{b['title']}': genres {v}: the first one as on the other volumes")
            if A.DRY_RUN: continue
            if new: e['lvl'] = new
            else: e.pop('lvl', None)
        except Exception as x: logging.warning(f"🎭 genres of '{iid}': not taken over ({type(x).__name__}: {x}) - again in the next run")
    return n


# ---------------------------------------------------------------- the values
def text(A, t, lang='English'):
    """The publisher's text without its advertising -> HTML."""
    t = re.sub(r'(?i)</?(?:div|h\d)\b[^>]*>', '<br><br>', A.shop_html3337(t or '')); t = re.sub(r'(?i)</?(?!(?:p|br|b|strong|i|em|u|ul|ol|li)\b)[a-z][^>]*>', '', t); t = re.sub(r'\s*\n\s*', ' ', t); bl = [x for x in re.split(r'(?i)(?:<br\s*/?>\s*){2,}|\s*</?p\b[^>]*>\s*', t) if re.search(r'\w', re.sub(r'<[^>]+>|&\w+;', '', x))]
    keep = [x for x in bl if not RE_AD.match(A._plain_text(x).strip())]
    keep = [y for x in keep if re.sub(r'<[^>]+>|\s', '', y := RE_ADS.sub('', x).strip())]
    if not keep: return ''
    out = ''.join(y if re.match(r'(?is)<([uo]l)\b.*</\1>$', y := close_tags(x.strip())) else f'<p>{y}</p>' for x in keep)  # F2582: a list does not stand inside a paragraph (ABS takes it out: a change in every run)
    return out if len(A._plain_text(out)) >= 100 else ''


RE_DREW = re.compile(r'(?i)illustrat|mangaka|colou?rist|pencill?er|\binker|letterer|(?:comics?|comic[- ]book|cartoon) (?:\w+ )?artist|cartoonist')  # F2688, review: the trades of a comic; a namesake who paints says nothing about its writer
RE_ART, RE_PEN = re.compile(r'(?i)illustrat|painter|artist|designer|mangaka'), re.compile(r'(?i)writer|novelist|author|poet|journalist|screenwriter')


def artist(A, st, n):
    """F1974 ('Hideyuki Kikuchi and Yoshitaka Amano' on Vampire Hunter D): is the second name of the publisher's line the illustrator? Wikidata knows people of this very name, one of them an artist and none a writer.
    None = no answer: the authors are not written in this run, the name is asked for again in the next one."""
    if name(n) not in st['people']:
        try: d = json.loads(fetch(A, 'https://www.wikidata.org/w/api.php', params={'action': 'wbsearchentities', 'search': n, 'language': 'en', 'format': 'json', 'limit': 7}) or '{}')['search']
        except (Outage, ValueError, KeyError): return None
        st['people'][name(n)] = [str(x.get('description') or '') for x in d if name(x.get('label')) == name(n)]
    d = st['people'][name(n)]; return any(RE_ART.search(x) for x in d) and not any(RE_PEN.search(x) for x in d)


def first_year(A, st, b, hit):
    """The original's year of a work the other libraries do not have: the publisher's (C) of a translation is that of the translation (Vampire Hunter D 1: 2005, in Japan 1983). Wikipedia's 'List of <series> novels', with the author's name in it."""
    l = hit.get('label') or {}; s = l.get('series')
    if hit['kind'] != 'ga' or not s or not b['authors']: return ''
    if s not in st['wiki']:
        try: t = ((json.loads(fetch(A, 'https://en.wikipedia.org/w/api.php', params={'action': 'parse', 'page': f'List of {s} novels', 'prop': 'wikitext', 'format': 'json', 'redirects': 1}) or '{}').get('parse') or {}).get('wikitext') or {}).get('*') or ''
        except (Outage, ValueError): return ''
        st['wiki'][s] = {'by': [a for q in hit['pages'] for a in q['authors'] if a in t], 'y': {key(x): [y, z or ''] for x, y, z in re.findall(r"''(?:\[\[(?:[^\]|]*\|)?)?([^\]'|]+(?:'[^\]'|]+)*)(?:\]\])?'' \((\d{4})(?:\D(\d{4}))?\)", t)}}
    d = st['wiki'][s]; t = key(l['title']); t = key(s) if t in (key(f'{s} volume 1'), 'volume 1') else t; m = re.fullmatch(r'(.+?) parts? (\d+)(?: and \d+)?', t); y = d['y'].get(t) or (d['y'].get(m[1]) if m else None)
    return y[0] if y and d['by'] and (not y[1] or m and m[2] == '1') else ''


def close_tags(x):
    """A paragraph whose <b> / <i> began or ended in its neighbour."""
    x = re.sub(r'(?i)^(?:<br\s*/?>\s*)+|(?:\s*<br\s*/?>)+$', '', x)
    for g in ('b', 'i', 'em', 'strong'):
        o, c = len(re.findall(rf'(?i)<{g}>', x)), len(re.findall(rf'(?i)</{g}>', x))
        x = f'<{g}>' * max(0, c - o) + x + f'</{g}>' * max(0, o - c)
    return re.sub(r'(?i)<(b|i|em|strong)>\s*</\1>', '', x)


def rating(aud):
    """The ratings of exactly this production; a file of several parts: their mean, weighted by the number of ratings."""
    out = {}
    for f, k in (('overall', 'overall_distribution'), ('performance', 'performance_distribution'), ('story', 'story_distribution')):
        v = [(float(p['rating'][k]['average_rating'] or 0), int(p['rating'][k]['num_ratings'] or 0)) for p in aud if p.get('rating')]; v = [x for x in v if x[0] and x[1]]
        if len(v) != len(aud) or not v: continue
        out[f] = str(round(sum(a * n for a, n in v) / sum(n for _, n in v), 2))
        if f == 'overall': out['count'] = sum(n for _, n in v)
    return {**out, 'asin': aud[0]['asin'], 'domain': aud[0]['host'].replace('api.', 'www.')} if out.get('count') else {}


_RATE_AWAY = []
OL2782 = 'https://openlibrary.org/search.json'


def own_rate(A, st, hit):
    """F2343: GraphicAudio's own rating of this production, for one Audible does not sell or nobody rated there (Mistborn). All its parts have to be rated, the mean by number, as in `rating`. A page kept from before is read once more. -> (stars, number), None = no rating, False = no answer"""
    us = {int(n): u for n, u in ((hit.get('label') or {}).get('pages') or {}).items()}; us = [us.get(int(hit['part']))] if hit.get('part') else [us[n] for n in sorted(us)]; v = []
    if hit.get('kind') != 'ga' or not hit.get('pages') or len(us) != len(hit['pages']): return None
    for u in us:
        p = st['pages'].get(u) or {}
        if not u or p.get('gone'): return None
        if 'rate' not in p:
            if 1 in _RATE_AWAY: return False  # one outage is enough for a run
            try: h = fetch(A, SITE + u)
            except Outage: h = ''
            if h == '' or h and 'product-info-main' not in h: _RATE_AWAY.append(1); return False
            p['rate'] = page_rate(h)
        if not p.get('rate'): return None
        v.append(p['rate'])
    n = sum(x[1] for x in v); return (round(sum(a * c for a, c in v) / n, 2), n)


RE_OFTHE2739 = re.compile(r'(?i)\s*:\s*(?:an?|the) (?:\w+ )?(?:novel|story) (?:of|from) .*$')  # Hardcover's 'Civil War: A Novel of the Marvel Universe'


RECORD2739 = 'query($s:[String!]){ books(where:{slug:{_in:$s}}, limit:4){ slug title subtitle cached_tags description } }'


RE_NOVEL2739 = re.compile(r'(?i)\b(?:prose|original|full-length|debut) novel\b|\bthis (?!graphic )(?:\w+ )?(?<!graphic )novel\b|\bnoveli[sz]ation\b|(?<!graphic )\bnovel (?:of|from|by|based|set)\b|: an? (?:\w+ )?(?<!graphic )novel\b|\b(?:adapted from|based (?:up)?on) (?:the|a) (?:[\w-]+ ){0,4}(?:graphic novel|comic)')


def tags3281(r):
    """F3281: the genre tags of a record of Hardcover, none when their counts are the whole site's (abs_ratings.site_totals3281)."""
    ts = [t for t in (r.get('cached_tags') or {}).get('Genre') or [] if isinstance(t, dict)]
    return [] if __import__('abs_ratings').site_totals3281([(t.get('tag'), t.get('count')) for t in ts]) else ts


def votes2739(r):
    n = collections.Counter()
    for g in tags3281(r):
        if isinstance(g, dict): k = name(g.get('tag')); n['comic' if re.search(r'comic|graphicnovel|manga|sequentialart', k) else k] += int(g.get('count') or 0)
    return n


def novel2780(r):
    """F2780, review: does a record nobody rated say itself that it is the novel - its text, or readers' votes for genres and none for comics? An empty one is often a second record of the comic ('Civil War' without a number, a text, a vote)."""
    n = votes2739(r); return not comic2739(r) and (bool(RE_NOVEL2739.search(f"{r.get('title') or ''} {r.get('subtitle') or ''} . {re.sub(r'<[^>]+>', ' ', str(r.get('description') or ''))}")) or sum(n.values()) > 0 and not n['comic'])


def comic2739(r):
    """F2739 (review: 'Batman: No Man's Land', Greg Rucka wrote the novel and stands on the collected comics too): is this record (Hardcover's or Audible's) the comic? Its text collects issues, or speaks of a graphic novel or an artist without calling the
    book a novel (a novel's text may say 'adapted from the graphic novel by'), or most readers' votes are for 'Comics' / 'Graphic Novels'. F2780 ('It's Superman!', 'Batman: Dead White': one vote each for 'Comics', 'Adventure', 'Fantasy'): a tie of one or two votes says nothing."""
    t = f"{r.get('title') or ''} {r.get('subtitle') or ''}"; d = re.sub(r'<[^>]+>', ' ', str(r.get('description') or r.get('publisher_summary') or ''))
    if re.search(r'(?i)\b(?:collect(?:s|ing|ed|ion)|reprint(?:s|ing))\b[^.!?]{0,160}(?:#\s*\d|\bissues?\b)|#\s*\d+\s*(?:[-–,&]|to)\s*#?\s*\d|\btrade paperback\b|\b(?:deluxe|omnibus|absolute) edition\b', f'{t} . {d}'): return True
    if RE_NOVEL2739.search(f'{t} . {d}'): return False
    if re.search(r'(?i)\bgraphic novel|\bcomic (?:book )?(?:series|event|epic|saga)\b|\b(?:pencill?ers?|art by|illustrated by|drawn by)\b', f'{t} . {d}') or re.search(r'\b[Aa]rtists? [A-Z]\w+ [A-Z]', d): return True
    n = votes2739(r); top = max([v for k, v in n.items() if k not in ('comic', 'fiction')] or [0]); return n['comic'] > top or n['comic'] == top >= 3


def hc_work(A, E, st, b, hit, prose=False):
    """F2343: Hardcover's rating of a work the other libraries do not have. All books of its author with ONE question (E.shelf762), only the very title (or the same series and number with a title that ends alike) by this author, no adaptation, no
    bundle; of several records of the work the one with the most ratings. What was found is kept for REFRESH_DAYS, 'nothing' as well; no answer = asked again. -> {'val', 'count', 'slug'} or {}
    prose (F2739, a drama without a product): the record must be the book, not the comic of the same name; one more question for the texts and genres of the (four at most) records that fit. Only comics: just their title, no text, no genre, no rating. F2780: a record nobody rated proves the book as well when it says itself that it is the novel (novel2780, or 'Novelization' beside its row)."""
    l = hit.get('label') or {}; aus = [a for a in dict.fromkeys([*(next((x for x in b['authors'] if writer2789(x, a)), a) for q in hit['pages'] for a in q['authors']), *b['authors']]) if not nobody(a)]; t0 = l.get('title') or bare(b['title'])[0]
    if not aus or not t0: return {}
    ks = {key(x) for t in (t0, *([] if l.get('title') else [b['title']])) for x in (t, RE_LINE.sub('', t), RE_EDITION.sub('', t))} - {''}; se = l.get('series') or (series_of(hit, b)[0] if hit['kind'] == 'ga' else ''); no = str(l.get('no') or '')
    if se: ks |= {key(f'{se} {k}') for k in list(ks)} | ({key(se)} if no == '1' and any(re.fullmatch(r'(?:volume|book|part) 1', k) for k in ks) else set())
    k0 = f"{'prose2|' if prose else ''}{name(aus[0])}|{key(se)}|{sorted(ks)[0]}"; e = st.setdefault('hc', {}).get(k0)  # prose2: F2780 reads what F2739 kept otherwise
    if e and time.time() - e['t'] < A.REFRESH_DAYS * 86400: return e['r']
    if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled') or aus[0] in _RATE_AWAY: return (e or {}).get('r') or {}
    rows = E.shelf762('a', aus[:1])
    if ('a', tuple(aus[:1])) not in E._SHELF762: _RATE_AWAY.append(aus[0]); return (e or {}).get('r') or {}
    def fits(r):
        t = str(r.get('title') or ''); k = key(t)
        if r.get('compilation') or re.search(r'\d\s*(?:[-–,&]|to)\s*\d', str(r.get('range') or '')) or RE_DRAMA.search(f"{t} {r.get('subtitle')}") or A.RE_HC_SPECIAL.search(f"{t} {r.get('subtitle')}") or not writers2789(aus[:1], r.get('authors') or []): return False
        if prose and ': ' in t0 and k == key(t0.split(': ', 1)[1]) and key(t0.split(': ', 1)[0]) in key(' '.join([str(r.get('subtitle') or ''), *(s for s, _ in r.get('series') or [])])): return True  # F2781: Hardcover has the title without the words in front, and they stand beside it
        return k in ks or key(RE_OFTHE2739.sub('', t)) in ks or key(t.split(': ', 1)[-1]) in ks and ': ' in t and any(key(t.split(': ', 1)[0]).startswith(key(s)) for s in (se, *(s for s, _ in r.get('series') or [])) if s)
    told_ = lambda r: bool(re.search(r'(?i)\bnoveli[sz]ation\b', f"{r.get('range')} {r.get('subtitle')} {' '.join(s for s, _ in r.get('series') or [])}"))  # F2780 ('Final Crisis', Greg Cox: 'Novelization' of the row, nobody rated it)
    c = [r for r in rows if fits(r) and (prose or r.get('val') and r.get('count'))]; r = max(c, key=lambda r: r.get('count') or 0, default=None)
    if prose and c:
        c = sorted(c, key=lambda r: (not told_(r), -(r.get('count') or 0), str(r['slug'])))[:4]; d = E.hc_ask760(RECORD2739, {'s': sorted(str(r['slug']) for r in c)})
        if d is None: _RATE_AWAY.append(aus[0]); return (e or {}).get('r') or {}
        said = {x.get('slug') for x in d.get('books') or [] if novel2780(x)}; bad = {x.get('slug') for x in d.get('books') or [] if comic2739(x)} | {r['slug'] for r in c if not r.get('count') and r['slug'] not in said}; bad -= {r['slug'] for r in c if told_(r)}; r = next((r for r in c if r['slug'] not in bad), None)
        if not r: st['hc'][k0] = {'t': int(time.time()), 'r': {'title': c[0]['title']}}; return st['hc'][k0]['r']
    st['hc'][k0] = {'t': int(time.time()), 'r': {x: r.get(x) for x in ('val', 'count', 'slug', 'title')} if r else {}}; return st['hc'][k0]['r']


def hc_genres2738(A, E, S, st, b, hit):
    """F2738 (review of F2733, 'Deep Roots': the publisher only says 'Comics', Audible does not have it, no ordinary edition here): before a book is left without a genre, the readers' genres of its Hardcover record (hc_work: title and author agree). A little known comic has few votes, so only
    main genres ('Horror', 'Fantasy') and only those with the most votes, two at most. One question per such book, the answer is kept (F855). -> genres, [] = none known, None = no answer"""
    slug = hc_work(A, E, st, b, hit).get('slug')
    if not slug: return None if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled') or any(a in _RATE_AWAY for a in b['authors']) else []
    d = E.hc_ask760('query($s:String!){ books(where:{slug:{_eq:$s}}, limit:1){ cached_tags } }', {'s': slug})
    if d is None: return None
    return voted2738(S, (d.get('books') or [{}])[0])


def voted2738(S, rec):
    got = collections.Counter()
    for t in tags3281(rec)[:15]:
        g = S.canonical_genre(str(t.get('tag') or '')) if isinstance(t, dict) else None
        if g and S.genre_key(g) in S.MAIN_GENRES: got[g] += int(t.get('count') or 0)
    return [g for g, n in got.items() if n > 0 and n == max(got.values())][:2]


def lines2343(A, E, st, b, hit, live, w, e, own, ra):
    """F2343 (owner 2026-12-26: dramatized productions show the Goodreads and Hardcover ratings of the ordinary book): both are ratings of the WORK, so the ordinary edition's lines are copied (live: `work` found it in this run; all parts of a book = the one work),
    letter for letter, never asked for: no question to Goodreads. Without an ordinary edition here Hardcover is asked (hc_work); a Goodreads line from before stays. The Audible line stays that of this very production; without one the publisher's own
    rating stands there. An edition that is away for a while (w from the state) changes nothing. -> ({source: fresh data}, {source: kept lines}) for build_description"""
    old, fresh, took, block = {s: x for s, x in own.items() if s in ('Goodreads', 'Hardcover')}, {}, e.get('lines') or {}, False
    if live:
        got = {}
        for i in live.get('ids') or [live['id']]:
            d = A.parse_rating_block((((E.full(i) or {}).get('media') or {}).get('metadata') or {}).get('description')); block |= bool(d)
            for s in ('Goodreads', 'Hardcover'):
                if d.get(s): got.setdefault(s, d[s])
            if len(got) == 2: break
        for s in list(old):
            if s not in got and block and took.get(s) == old[s]: old.pop(s)  # the edition no longer shows it (it was another book's): neither do we
        old.update(got); e['lines'] = got
    elif not w and (hit['kind'] == 'ga' or 'Hardcover' not in old) and (h := hc_work(A, E, st, b, hit, hit['kind'] == 'none')) and h.get('val'): fresh['Hardcover'] = h
    v = None if ra else own_rate(A, st, hit)
    if v is False and own.get('GraphicAudio'): old['Audible'] = own['GraphicAudio']
    if v and v[1] >= (A.RATING_MIN_COUNT or 0):
        L = A.LABELS.get(A.RATING_LABELS, A.LABELS['en']); old['Audible'] = f"GraphicAudio ({v[1]}):<br>🏆 {A.moon_rating(A.r1(v[0]))} {A.r1(v[0])} / 5 - {L['overall']}"  # in Audible's place, under the publisher's name
    return fresh, old


def disc2782(A, st, b, hit):
    """F2782 (owner: the year of the recording; Marvel put GraphicAudio's dramas of 2013-2015 up at Audible in 2019, (P) 2019, and the publisher's pages are gone): Open Library has some of its CDs ('Civil War Prose Novel', GraphicAudio, Mar 01, 2013). Asked only for a production without a page
    whose one date is Audible's. Proof: the same title and author, GraphicAudio is the ONLY publisher of the record (else its dates are those of the books), every date has its day (a bare '2021' there is the day of an upload), no part. The tag's year alone proves nothing: of 19 files whose tag is
    older than Audible's date and whose true year is known, 11 have it (F2784 names the one exception). -> [year, date] or []"""
    l = hit.get('label') or {}; t = bare(l.get('title') or b['title'])[0]; au = [a for a in b['authors'] if not nobody(a)]
    if hit['kind'] != 'ga' or hit['pages'] or not hit['aud'] or hit['part'] or not t or not au: return []
    k = name(au[0]); e = st.setdefault('discs', {}).get(k)  # one question per author
    if (not e or time.time() - e['t'] > A.REFRESH_DAYS * 86400) and OL2782 not in _RATE_AWAY:
        try:
            d = json.loads(fetch(A, OL2782, params={'q': 'publisher:GraphicAudio AND author:"' + re.sub(r'[^\w ]+', ' ', au[0]).strip() + '"', 'fields': 'title,author_name,publisher,publish_date', 'limit': 200}) or '{}').get('docs') or []
            ok = [x for x in d if k in {name(a) for a in x.get('author_name') or []} and x.get('publisher') and all(RE_GA.search(p) for p in x['publisher']) and x.get('publish_date') and all(re.fullmatch(r'[A-Z][a-z]+ \d{1,2}, \d{4}|\d{4}-\d\d-\d\d', str(y)) for y in x['publish_date'])]
            e = st['discs'][k] = {'t': int(time.time()), 'r': [[str(x.get('title') or ''), re.search(r'\d{4}', y)[0], y] for x in ok for y in x['publish_date']]}
        except (Outage, ValueError, AttributeError): _RATE_AWAY.append(OL2782)  # asked again in the next run
    got = []
    for n, y, day in (e or {}).get('r') or []:
        n, part, _ = bare(re.sub(r'(?i)\s*[:(]?\s*(?:a )?prose novel\)?\s*$', '', n))
        if not part and key(n) in {key(t), key(f"{l.get('series') or ''} {t}")}: got.append([y, day])
    return min(got) if got else []


def tagged2784(b, hit, rel, known=()):
    """F2784 (Marvel's dramas): Audible's 2019 is the day Marvel put them up, not the recording. For seven of these files a source outside names the year of GraphicAudio's CD (AudioFile's reviews, the house's press releases): 'Civil War' and 'Drowned in Thunder' 2013, 'Tomorrow Men', 'Extremis',
    'Gifted' and 'Breakout' 2014, 'Days of Future Past' 2015 - and the file's tag has it seven times out of seven, Audible never. So the tag counts here: only for a product the comic house sells itself, only when the title or the album in the file names GraphicAudio (a rip of its CD; the importer
    does not write that), at least two years before Audible's date. Review: only Marvel (nothing proves it for DC), not before 2013, when GraphicAudio's first Marvel drama came out, and never a year that is the BOOK's (known: (c); Wikipedia, which is only asked when there is no ordinary edition here). F3030: the ordinary edition itself is no such witness any more ('Rocket Raccoon and Groot Steal the Galaxy!': the e-book got its 2014 from this very drama (F3017), and four minutes later the drama lost it, 2014 -> 2019): a novel and its play may be of one year, and of 16 such rips whose date the publisher's page names none has the novel's (thin: the novel's year is sure for 6 of them, for 2 it is the recording's, too). For all other files it does not: there it is often the year of the novel ('Mortalis' 2000) or of a download."""
    g = b.get('tags') or {}; y = (re.search(r'(?:19|20)\d\d', str(g.get('tagDate') or g.get('tagYear') or '')) or [''])[0]
    return y if y and rel and hit['kind'] == 'ga' and not hit['pages'] and hit['aud'] and all(re.fullmatch(r'(?i)marvel(?: comics| entertainment)?', str(p.get('publisher_name')).strip()) for p in hit['aud']) and RE_GA.search(f"{g.get('tagTitle')} {g.get('tagAlbum')}") and 2013 <= int(y) <= int(rel) - 2 and y not in {str(k) for k in known} else ''


def years(b, hit, w, wiki='', disc=()):
    """F1975: both years, each with its proof. audio: the date the publisher released (the first part), (P) beside it; Audible's (P) when it is two or more years older than Audible's date, which is then that of a later upload (Elantris: (P) 2009, there since 2020)."""
    ps, au, out = hit['pages'], hit['aud'], {}
    if ps and ps[0]['date']: out['audio'] = {'y': ps[0]['date'][:4], 'proof': f"publisher: released {ps[0]['date']}" + (f", (P) {ps[0]['p']}" if ps[0]['p'] else '')}
    cp = [(re.search(r'\(P\)\s*((?:19|20)\d\d)', str(p.get('copyright'))) or ['', ''])[1] for p in au]; c = [(re.search(r'©\s*((?:19|20)\d\d)', str(p.get('copyright'))) or ['', ''])[1] for p in au]; rel = min((str(p.get('release_date') or '')[:4] for p in au), default='')
    if 'audio' not in out and (y := min([x for x in cp if x] or [''])) and (not rel or int(y) <= int(rel) - 2): out['audio'] = {'y': y, 'proof': f"Audible: (P) {y}, there since {rel}"}
    if 'audio' not in out and rel and disc and 2004 <= int(disc[0]) <= int(rel) - 2: out['audio'] = {'y': disc[0], 'proof': f"Open Library: {NAME}'s CD, {disc[1]}; at Audible since {rel}"}  # F2782 (the house began in 2004)
    if 'audio' not in out and (y := tagged2784(b, hit, rel, [*c, wiki])): out['audio'] = {'y': y, 'proof': f"the file, a rip of {NAME}'s CD; {au[0].get('publisher_name')} put it up at Audible in {rel}"}
    if 'audio' not in out and rel: out['audio'] = {'y': rel, 'proof': f'Audible: released {rel}'}
    first = [(y, s) for y, s in ((w['year'] if w else '', "the owner's other libraries"), (wiki, 'Wikipedia, the original'), (ps[0]['c'] if ps else '', "the publisher's ©"), (min([x for x in c if x] or ['']), "Audible's ©")) if str(y).isdigit()]
    if first:
        y, s = first[0]; out['book'] = {'y': y, 'proof': s + ''.join(f'; {t}: {z}' for z, t in first[1:]), 'sure': bool(w or wiki)}
    return out


def shown(y):
    """The year ABS gets (the ONE place that chooses)."""
    x = y.get('audio' if YEAR_SHOWN != 'book' else 'book') or {}; return x.get('y') or '' if x.get('sure', True) else ''  # a (C) line alone names no first publication ('Dark Nocturne' (C) 2012, in Japan in the nineties): ABS keeps its year


# F2322: short forms of a first name, only those that belong to one full name (not 'Chris' = 'Christina', 'Dan' = 'Danielle')
NICK2322 = {'chris': 'christopher', 'rob': 'robert', 'bob': 'robert', 'robb': 'robert', 'matt': 'matthew', 'mike': 'michael', 'rick': 'richard', 'rich': 'richard', 'dick': 'richard', 'dan': 'daniel', 'tom': 'thomas', 'tim': 'timothy', 'jim': 'james', 'bill': 'william', 'will': 'william',
            'ben': 'benjamin', 'dave': 'david', 'joe': 'joseph', 'ken': 'kenneth', 'greg': 'gregory', 'jeff': 'jeffrey', 'steve': 'steven', 'tony': 'anthony', 'andy': 'andrew', 'nate': 'nathaniel', 'kate': 'katherine', 'liz': 'elizabeth', 'cathy': 'catherine', 'jen': 'jennifer', 'jenny': 'jennifer'}


# a frequent surname: 'Bradley Foster Smith' and 'Bradley Smith' play in the same part of 'Heroes Road' - two people; the middle name is there BECAUSE of the other
COMMON2322 = set('smith johnson williams brown jones miller davis wilson anderson taylor thomas moore martin jackson thompson white harris clark lewis robinson walker young allen king wright scott green baker adams hall lee evans hill campbell mitchell roberts carter phillips parker turner collins stewart morris murphy cook rogers cooper james ross kelly gray'.split())


def alike2322(a, b):
    """May the two be spellings of ONE name? 'Chris / Christopher Genebach', 'Bradley (Foster) Smith', 'David (M.) Jourdan', 'Tracy (Lynn) Olivera', 'Colleen Delany / Delaney', 'Nanette / Nannette Savard'. Different middle names ('Michael John Casey', 'Michael Paul Casey') are two people."""
    w = lambda n: [x for x in (re.sub(r'[^a-z]', '', unicodedata.normalize('NFKD', y).lower()) for y in re.split(r'[\s.]+', n)) if x]
    x, y = w(a), w(b)
    if a == b or len(x) < 2 or len(y) < 2: return False
    if ''.join(x) == ''.join(y): return True
    if x[-1] == y[-1] and x[-1] not in COMMON2322 and (x[0] == y[0] and len(x) != len(y) and min(len(x), len(y)) == 2 or len(x) == len(y) == 2 and NICK2322.get(x[0], x[0]) == NICK2322.get(y[0], y[0])): return True
    slip = lambda p, q: p[0] == q[0] and min(len(p), len(q)) >= 3 and difflib.SequenceMatcher(None, p, q).ratio() >= 0.8
    if x[-1] == y[-1] and len(x) == len(y) == 2: return min(len(x[0]), len(y[0])) >= 6 and difflib.SequenceMatcher(None, x[0], y[0]).ratio() >= 0.9 and x[0][-1] == y[0][-1]  # 'Nannette'; not 'Daniel' / 'Daniela'
    return len(x) == len(y) and x[:-1] == y[:-1] and slip(x[-1], y[-1])


def persons2322(st):
    """F2322 (owner's library: 17 books with 'Chris Genebach', one with 'Christopher Genebach'; 'Bradley Foster Smith' 24, 'Bradley Smith' 15): one spelling for one reader of this company's ensemble. {spelling: the one to use}.
    Proof that it is one person: the names are spellings of one another (`alike2322`), NEVER stand in the same production (363 productions, publisher's pages and Audible), and the people they play with are the same ensemble: at least 8 of them and half
    of what the rarer one has. All 50 pairs among 412 names were read, none is two people. The most used form wins; the choice is kept in the state (`persons2322`) until another form is used twice as often, so equal numbers never swing. Only this library."""
    size = (id(st), len(st['pages']), sum(len(e['p']) for e in st['audible'].values()))
    if _PERSONS2322.get('size') == size: return _PERSONS2322['map']
    rows, seen = [p.get('cast') or [] for p in st['pages'].values()], set()
    for e in st['audible'].values():
        for p in e['p']:
            if RE_GA.search(str(p.get('publisher_name'))) and p.get('asin') not in seen: seen.add(p.get('asin')); rows.append([a['name'] for a in p['narrators']])
    on, mates = collections.defaultdict(set), collections.defaultdict(set)
    for i, c in enumerate(rows):
        c = [x for x in c if name(x) not in ('fullcast', 'fullcastfullcast', 'afullcast', 'graphicaudioplayers')]
        for x in c: on[x].add(i); mates[x] |= {name(y) for y in c if y != x}
    by, group = collections.defaultdict(list), {}
    for x in on: by[name(x)[:1]].append(x)  # every pair begins with the same letter ('Bob' / 'Robert' is left out on purpose)
    for l in by.values():
        for i, x in enumerate(l):
            for y in l[i + 1:]:
                if alike2322(x, y) and not on[x] & on[y] and len(s := mates[x] & mates[y]) >= 8 and 2 * len(s) >= min(len(mates[x]), len(mates[y])):
                    g = group.get(x, {x}) | group.get(y, {y})
                    if any(on[p] & on[q] for p in g for q in g if p < q): continue
                    for p in g: group[p] = g
    kept, out = st.get('persons2322') or {}, {}
    for x, g in group.items():
        n = {y: len(on[y]) for y in g}; best = max(sorted(g), key=lambda y: (n[y], "\u2019" not in y)); was = next((y for y in sorted(g) if y.replace('\u2019', "'") in {kept.get(z) for z in g}), None)
        best = was if was and n[was] * 2 > n[best] else best
        plain = lambda t: unicodedata.normalize('NFKD', t).encode('ascii', 'ignore').lower(); acc = [y for y in g if y != best and plain(y) == plain(best) and any(ord(c) > 0x2100 or 0xC0 <= ord(c) <= 0x24F for c in y) and n[y] >= 2 and n[y] * 10 >= n[best]]
        out[x] = (max(sorted(acc), key=n.get) if acc else best).replace('\u2019', "'")  # F2134: an accent is information
    if out: st['persons2322'] = out
    _PERSONS2322.update(size=size, map=out); return out


_PERSONS2322 = {}


def near3381(st):
    """F3381 ('Blood and Honor', four times to and fro in four days: 'Kate Foster' 19 times on the publisher's pages and at Audible, 'Katie Foster' 7, just at the border of `spelled`'s three to one): spellings `alike2322` does not judge (short first names, a slip in a short surname: 'Sura Sui' / 'Siu',
    'Yazmin' / 'Yasmin Tuazon', 'Stephen' / 'Steven Carpenter', 'Daniel' / 'Danny Gavigan', 'Kaylee' / 'Kay Eluvian'). One word differs, by a slip or as a longer form of the other. Proof that it is one person: the two NEVER stand in one cast, although at least 25 people have played with the rarer one and nine of ten of them with the other, too.
    ('Katie' / 'Katy Carkuff' has one fellow reader: no proof, both stay.) The form used twice as often wins; the choice is kept (`near3381`) until the other one is twice as frequent. -> {spelling: the one to use}"""
    size = (id(st), len(st['pages']), sum(len(e['p']) for e in st['audible'].values()))
    if _NEAR3381.get('size') == size: return _NEAR3381['map']
    rows, seen = [p.get('cast') or [] for p in st['pages'].values()], set()
    for e in st['audible'].values():
        for p in e['p']:
            if RE_GA.search(str(p.get('publisher_name'))) and p.get('asin') not in seen: seen.add(p.get('asin')); rows.append([a['name'] for a in p['narrators']])
    on, mates, by, kept, pairs = collections.defaultdict(set), collections.defaultdict(set), collections.defaultdict(list), st.get('near3381') or {}, {}
    for i, c in enumerate(rows):
        for x in c: on[x].add(i); mates[x] |= {name(y) for y in c if y != x}
    w = lambda n: tuple(re.sub(r'[^a-z]', '', unicodedata.normalize('NFKD', t).lower()) for t in n.split())
    # 'Daniel' / 'Daniela', 'Christian' / 'Christina', 'Mark' / 'Mary' are two people whatever house they play in
    # ('Daniel' / 'Danielle', 'Sam' / 'Samantha', 'Bernard' / 'Bernadette'), so a longer form with a woman's ending proves nothing
    she = lambda p, q: q.startswith(p[:3]) and len(q) > len(p) and bool(re.search(r'(?:a|le|ette|ine|ina)$', q)) and SHORT3381.get(p, p) != SHORT3381.get(q, q) and not p.endswith(('a', 'le', 'ette', 'ine'))
    slip = lambda p, q: p[:1] == q[:1] and min(len(p), len(q)) >= 3 and not {p, q} & {'iii', 'cast'} and p[-1:] + q[-1:] not in ('na', 'an') and p.endswith('ine') == q.endswith('ine') and frozenset((p, q)) not in TWO3381 and not she(p, q) and not she(q, p) \
        and (p.startswith(q) or q.startswith(p) or SHORT3381.get(p, p) == SHORT3381.get(q, q) or sorted(p) == sorted(q) or difflib.SequenceMatcher(None, p, q).ratio() >= 0.8)
    for x in on:
        t = w(x)
        for i in range(len(t) if len(t) > 1 and all(t) else 0): by[(len(t), i, t[:i] + t[i + 1:])].append((x, t[i]))
    for l in by.values():
        for i, (x, p) in enumerate(l):
            for y, q in l[i + 1:]:
                a, b = sorted((x, y), key=lambda z: (len(on[z]), z)); m = len(mates[a]); had = kept.get(a) == b or kept.get(b) == a  # a is the rarer one; a pair once proven ends only with a common cast: which one is the rarer may turn over
                if p != q and slip(p, q) and not on[x] & on[y] and (had or m >= 25 and 10 * len(mates[x] & mates[y]) >= 9 * m):
                    if kept.get(b) == a and len(on[b]) < 2 * len(on[a]): a, b = b, a
                    elif kept.get(a) != b and len(on[b]) < 2 * len(on[a]): continue
                    if a not in pairs or len(on[b]) > len(on[pairs[a]]): pairs[a] = b
    out = {}
    for a, b in pairs.items():
        seen = {a}
        while b in pairs and pairs[b] not in seen: seen.add(b); b = pairs[b]
        out[a] = b
    for a, b in sorted(pairs.items()):
        if kept.get(a) != b: logging.info(f"   🎙️ One reader in two spellings: '{a}' ({len(on[a])} times) is '{b}' ({len(on[b])}): never in one cast, {len(mates[a] & mates[b])} of its {len(mates[a])} fellow readers are the same (F3381)")
    if pairs or kept: st['near3381'] = pairs  # the pairs themselves, not where a chain of them ends
    _NEAR3381.update(size=size, map=out); return out


_NEAR3381 = {}
TWO3381 = {frozenset(x.split()) for x in ('simon simone', 'louis louise', 'denis denise', 'dennis denise', 'yvon yvonne', 'francis frances', 'rene renee', 'andre andree', 'jean jeanne', 'jean jeannie', 'claude claudette', 'marc marcy', 'noel noelle', 'joel joelle')}  # a woman's name one or two letters away from a man's; 'Stephon' / 'Stephone' is one reader
SHORT3381 = {'stephen': 'steven', 'danny': 'daniel', 'dan': 'daniel', 'dave': 'david', 'mike': 'michael', 'nick': 'nicholas', 'joe': 'joseph', 'tony': 'anthony', 'steve': 'steven', 'andy': 'andrew', 'jenny': 'jennifer', 'katy': 'katherine', 'kate': 'katherine', 'katie': 'katherine'}


def reader_forms(st):
    """{spelling: the one to use}, the ONE answer of both rules: F2322 (the ensemble; kept in the state, so it never swings) decides, F2501 only for the forms F2322 does not judge ('Chris Walker', a frequent surname). Whatever F2501 says ends in F2322's form.
    Real state 2026-12-26: 454 names, 65 of them respelled, 3 by F2501 alone, no name that moves again when it is asked twice."""
    all_ = persons2322(st); p = {x: y for x, y in all_.items() if x != y}; q = {x: y for x, y in near3381(st).items() if p.get(y) != x}; one = {x: y for x, y in one_person(st).items() if p.get(y) != x and q.get(y) != x}  # F2322 names the winner itself, too: that is no way on; the stronger rule wins where two say the opposite
    def end(x):  # F3381: to the end of the way, so that every book shows the same form
        way = [x]
        while (y := p.get(x) or q.get(x) or one.get(x)):
            if y in way: return max(way[way.index(y):])
            way.append(y); x = y
        return x
    return {x: end(x) for x in {**one, **q, **all_}}


def spelled(st, ns):
    """One person, one spelling ('Zeke Altonn', 'Khaya Fraits' once on a page): the one the kept pages and Audible use at least three times as often,
    or the one Audible has when it never writes the page's (the first live test run knew few pages: 'Zeke Altonn' 14 times on the publisher's pages, 0 at Audible, 'Zeke Alton' 37 times there)."""
    ns = [reader2550(x) for x in ns]  # F2550 first: the words in front of a name are no spelling of it (answers fetched in this very run have not been through load())
    aud = collections.Counter(a['name'] for e in st['audible'].values() for p in e['p'] for a in p['narrators'] if RE_GA.search(str(p.get('publisher_name')))); n = collections.Counter(x for p in st['pages'].values() for x in p.get('cast') or []) + aud
    turn = lambda x: ' '.join(x.split()[1:] + x.split()[:1])  # 'Gabriel Rayner' once, 'Rayner Gabriel' 33 times
    ns = [t if len(x.split()) == 2 and n[t := turn(x)] >= 10 * max(n[x], 1) else x for x in ns]; one = reader_forms(st)
    kept, out = st.setdefault('loose3381', {}), []
    both = lambda x, y: any(x in c and y in c for p in st['pages'].values() if (c := p.get('cast'))) or any({x, y} <= {a['name'] for a in p['narrators']} for e in st['audible'].values() for p in e['p'])
    for x in ns:
        y = max([y for y in n if y[:1] == x[:1] and (n[y] >= 3 * max(n[x], 1) or aud[y] and not aud[x] and name(x) != name(y)) and difflib.SequenceMatcher(None, name(x), name(y)).ratio() >= 0.92] or [x], key=n.get)
        if y == x and (was := kept.get(x)) and n[was] and n[x] < 2 * n[was]: y = was  # F3381: once chosen it stays until this form is twice as frequent as the other; the border of three to one is no reason to go back
        if y != x and x.split()[-1] == y.split()[-1] and name(x) != name(y) and both(x, y): y = x  # F3381: 'Jon' and 'John Lister' in ONE cast are two people, however rare the one is; 'Karen Novak' beside 'Karen Novack' (15 : 262) is one page's slip
        if y != x: kept[x] = y
        else: kept.pop(x, None)
        out.append(y)
    out = [one.get(y) or one.get(x) or y for x, y in zip(ns, out)]
    return [__import__('abs_series').accents2134(y, n, 10) for y in out]  # F2134: a tenth of the publisher's pages, two at least, have the accent (one cast, one company); a single page may be a slip


READERS2714 = set()  # the readers of the kept products and of the owner's other libraries


def quoted2785(texts):
    """What stands in quotation marks, by paragraph: curly ones in pairs, straight ones only when their number is even ('A 12" record. "Hill" Bea Row "Great."': nobody knows which two belong together, the reader between two quotes would be a title)."""
    for t in texts:
        for p in re.split(r'(?i)</p>|<br\s*/?>|\n', str(t or '')):
            p = html.unescape(re.sub(r'<[^>]+>', ' ', p)); yield from (m for m in re.findall(r'“([^“”]{3,90})”', p))
            if p.count('"') % 2 == 0: yield from (m for m in p.split('"')[1::2] if 3 <= len(m) <= 90)


def no_story2785(st, hit, ns):
    """F2785 ('A Lot of Weird Space Shizz': the publisher's cast begins with 'The Holiday Special', one of its five stories): a name that is a title of this very product - the one in quotes in its text, or its own title; the part behind a colon when the front part is its title or series - and that no other page and no product at Audible has as a reader."""
    qs = [*(hit.get('pages') or []), *(hit.get('aud') or [])]; titles = [bare(q.get('title'))[0] for q in qs if q.get('title')]; ts = {key(y) for t in titles for y in (t, t.split(': ', 1)[-1])}
    front = {key(y) for t in titles for y in (t, t.split(': ', 1)[0])} | {key(s if isinstance(s, str) else (s or {}).get('title') or (s or {}).get('name')) for q in qs for s in [(hit.get('label') or {}).get('series'), *(q.get('series') if isinstance(q.get('series'), list) else [q.get('series')])] if isinstance(s, (str, dict))}
    for t in quoted2785(x for q in qs for x in (q.get('text'), q.get('publisher_summary'))): ts |= {key(t)} | ({key(t.split(': ', 1)[1])} if ': ' in t and (k := key(t.split(': ', 1)[0])) and any(k == f or len(k) >= 5 and f.startswith(k) for f in front if f) else set())
    ts -= {''}
    if not any(key(n) in ts for n in ns): return ns
    many = collections.Counter(name(x) for p in st['pages'].values() for x in p.get('cast') or []) + collections.Counter(name(a['name']) for a in {a['name']: a for e in st['audible'].values() for p in e['p'] for a in p.get('narrators') or []}.values()); n_ = collections.Counter(map(name, ns))
    return [n for n in ns if key(n) not in ts or many[name(n)] > n_[name(n)] or name(n) in READERS2714]


FULL3361 = 5  # user rule 2026-11-17: five or more named readers are a full cast, fewer are not


def crew3361(names_, had=False):
    """F3361: the readers of a drama of another house, every one of them (never cut to CAST_MAX: 'The Sandman: Act II' has 13). 'Full Cast' beside five or more names says nothing ('Northern Lights'); beside fewer it does, and stands behind them ('Space: 1969' with Natasha Lyonne alone
    would look like a solo reading). had: 'Full Cast' stood here already."""
    ns = cast([str(n) for n in names_], None); full = had or any(name(n) in ('fullcast', 'afullcast') for n in names_)
    return ns if ns == ['Full Cast'] else [*ns, 'Full Cast'] if full and len(ns) < FULL3361 else ns


def cast(names_, most=CAST_MAX):
    names_ = [p if (p := __import__('abs_series').RE_MS2714.sub('', str(n))) != n and name(p) in {*READERS2714, *map(name, names_)} else str(n) for n in names_]  # F2714: only a name known as a reader's without it ('Mr. Creepy Pasta' stays)
    ns = [n for i, n in enumerate(names_) if name(n) not in ('fullcast', 'afullcast', 'graphicaudioplayers') and name(n) not in {name(x) for x in names_[:i]}]
    return ns[:most] or (['Full Cast'] if names_ else [])


RE_TOLD = re.compile(r"(?i)\b(?:narrated|performed|read) by:?\s+([^:!?]{20,3000}?)\s*\.?\s*$")


def told(p):
    """F2505 ('Shadow's Edge': Audible's reader is 'full cast', its text ends 'Narrated by: Casie Platt, Christopher Graybill, ...'): the names of that line of the text, when Audible's list names nobody. Three at least."""
    ns = [n['name'] for n in p.get('narrators') or []]
    if any(name(reader2550(n)) not in ('fullcast', 'afullcast') for n in ns): return ns
    rows = [re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', t))).strip() for t in re.split(r'(?i)</p>|<br\s*/?>', str(p.get('publisher_summary') or ''))]; x = next((people(m[1]) for t in reversed(rows) if (m := RE_TOLD.search(t))), [])
    return x if len(x) >= 3 else ns


SHORT2501 = {'chris': 'christopher', 'matt': 'matthew', 'mike': 'michael', 'nick': 'nicholas', 'rob': 'robert', 'bob': 'robert', 'tom': 'thomas', 'tim': 'timothy', 'joe': 'joseph', 'dan': 'daniel', 'dave': 'david', 'ben': 'benjamin', 'will': 'william', 'bill': 'william', 'jim': 'james', 'ken': 'kenneth',
             'andy': 'andrew', 'tony': 'anthony', 'steve': 'steven', 'greg': 'gregory', 'jeff': 'jeffrey', 'ed': 'edward', 'sam': 'samuel', 'alex': 'alexander', 'pat': 'patrick', 'kate': 'katherine', 'liz': 'elizabeth', 'jen': 'jennifer', 'jenny': 'jennifer', 'sue': 'susan', 'becky': 'rebecca'}
_ONE2501 = {'k': None, 'm': {}}


def one_person(st):
    """F2501: {spelling: the one this company uses most} for the readers of GraphicAudio written in two ways: another case or apostrophe ('K'Lai'), the short form of the first name ('Chris' / 'Christopher Genebach'), with and without the middle name ('Ryan Dalusung', 'Ryan Carlo Dalusung').
    Never two people: not when the group has two different middle names or first names, nor when two of the spellings stand on one production - save a single slip where chance alone would have brought ten ('Bradley Smith' until 2018, 'Bradley Foster Smith' since, 92 and 63 productions)."""
    sets = [set(p.get('cast') or ()) for p in st['pages'].values() if p.get('cast')] + [{a['name'] for a in p['narrators']} for e in st['audible'].values() for p in e['p'] if RE_GA.search(str(p.get('publisher_name')))]; k = (id(st), len(st['pages']), sum(map(len, sets)))
    if _ONE2501['k'] == k: return _ONE2501['m']
    n = collections.Counter(x for s in sets for x in s); by, out = {}, {}
    for x in n:
        w = [t for t in (name(t) for t in x.split()) if t]
        if len(w) >= 2 and not (w[-1] in ('jr', 'sr', 'ii', 'iii') or 'cast' in w): by.setdefault((SHORT2501.get(w[0], w[0]), w[-1]), []).append((x, w))
    for g in by.values():
        if len(g) < 2: continue
        mid = {' '.join(w[1:-1]) for _, w in g} - {''}; full = {m for m in mid if not any(o != m and o.startswith(m) for o in mid)}  # 'C.' is 'Carlo'
        if len(full) > 1: continue
        forms = {}  # one key per way of writing: letters only
        for x, w in g: forms.setdefault(' '.join(w), []).append(x)
        F = list(forms.values()); on = [[sum(x in s for x in f) > 0 for s in sets] for f in F]; clash = False
        for i in range(len(F)):
            for j in range(i + 1, len(F)):
                both = sum(a and b for a, b in zip(on[i], on[j])); clash = clash or both > (1 if sum(on[i]) * sum(on[j]) / len(sets) >= 10 else 0)
        if clash: continue
        best = max((x for x, _ in g), key=lambda x: (n[x], len(x), x)); n[best] >= 3 and out.update({x: best for x, _ in g if x != best})
    _ONE2501.update(k=k, m=out); return out


FORM2710 = frozenset('audiobook audiobooks audio audiodrama audiodramas radiodrama radiodramas dramatized dramatised dramatizedadaptation graphicaudio fullcast podcast podcasts spokenword hoerbuch hoerbuecher hoerspiel hoerspiele horbuch horbucher horspiel horspiele '
                      'general unknown other speech fiction nonfiction books book ebook ebooks genre originals audibleoriginals'.split())


NONE2739 = 'no production of this title'  # `find`: neither the publisher nor Audible has one (another length or a missing part is a doubt about the file, F1971)


def said2739(b):
    """F2739 (twelve Marvel / DC dramas whose licence is over: no page at the publisher, for the DC ones no product at Audible): does the title, a tag or the folder name GraphicAudio, or
    its mark 'Dramatized Adaptation'? The mark is as good as the name: of the 260 productions here with it in the folder and a product, 260 are GraphicAudio's; at Audible only Simon & Schuster says 'Full-Cast Dramatized Adaptation'. But the importer
    writes it into the folder: 'mark' alone counts only for a book that is known (`want2739`). -> 'name', 'mark' or ''"""
    t = ' | '.join([b['title'], b['sub'], b['path'], b.get('album') or '', b.get('say') or '', *(str(x) for x in (b.get('tags') or {}).values())])
    return 'name' if RE_GA.search(t) or any(RE_INITIALS2893.search(s) for s, _ in b['series']) else 'mark' if RE_MARK2739.search(t) else ''


def reading2739(A, b, st):
    """Another house's product of this title, author and length at Audible: the file may be the ordinary reading in a folder with the wrong mark. Asked in `find`, only the kept answer is read."""
    e = st['audible'].get(f"api.audible.com|{re.split(r'[:.] ', RE_FORM.sub('', b['title']).strip())[0]}|{b['authors'][0] if b['authors'] else ''}|{b['min']:.0f}") or {}
    return next((p for p in e.get('p') or [] if not made(p) and close(b['min'], p['runtime_length_min']) and writers2789([a['name'] for a in p['authors']], b['authors']) and (key(bare(p['title'])[0]) in names(b) or key(p['title'].split(': ', 1)[-1]) in names(b))), None)


def forms2739(b):
    """The titles the file has, the one in ABS first: without the marks, the author in front and the number; ' - ' as ': ' ('Iron Man - Extremis')."""
    out = []
    for t in (b['title'], b['folder'], b.get('album')):
        t = re.sub(r'^\s*\d{1,2}(?:\.\d)?\s*[-–.]\s+', '', bare(t)[0]) if t is not b['title'] else bare(t)[0]
        for a in b['authors']: t = t[len(a) + 3:] if t.lower().startswith(a.lower() + ' - ') else t
        if t and ': ' not in t: t = re.sub(r'\s+[-–]\s+', ': ', t, count=1)
        if t and key(t) not in map(key, out): out.append(t)
    return out


RE_COMICS2843 = re.compile(r'(?i)\bcomics?\b|^(?:dc|marvel)\b|\b(?:vertigo|panini|titan|urban|idw|dark horse|image|boom!?|dynamite|graphix|graphic\s*audio|manga)\b')


def novel2843(A, st, t, author):
    """F2843 ('Batman: Inferno', Alex Irvine: neither Hardcover nor Audible has the novel, so the mark in the folder proved nothing): does Open Library have a book of exactly this title (title, or title + subtitle: 'Batman' + 'Inferno') by this author, and no
    comic house among its publishers (Del Rey)? It proves the book, as Hardcover's record does, nothing else: no year, no genre. One question per title, the answer is kept. -> True / False, None = no answer"""
    k = f'{name(author)}|{key(t)}'; e = st.setdefault('novels', {}).get(k)
    if e and time.time() - e['t'] < A.REFRESH_DAYS * 86400: return bool(e['r'])
    if OL2782 in _RATE_AWAY: return bool(e['r']) if e else None
    q = lambda x: re.sub(r'[^\w]+', ' ', x).strip()
    try:
        ds = json.loads(fetch(A, OL2782, params={'q': f'title:"{q(t.split(": ")[-1])}" AND author:"{q(author)}"', 'fields': 'title,subtitle,author_name,publisher,editions,editions.title,editions.subtitle', 'limit': 20}) or '{}')['docs'] or []  # an answer without the list is none
        same = lambda x: key(t) in {key(str(x.get('title') or '')), key(f"{x.get('title') or ''} {x.get('subtitle') or ''}")}
        r = [d['title'] for d in ds if writers2789([author], d.get('author_name') or []) and d.get('publisher') and not any(RE_COMICS2843.search(str(p)) for p in d['publisher']) and any(same(x) for x in (d, *((d.get('editions') or {}).get('docs') or [])))]
    except (Outage, ValueError, AttributeError, TypeError, KeyError): _RATE_AWAY.append(OL2782); return bool(e['r']) if e else None
    st['novels'][k] = {'t': int(time.time()), 'r': r[:1]}; return bool(r)


def initials2893(S, b, idx):
    """F2893 ('Mistborn: Collected Tales' in the series 'Mistborn - GA'): without the house's initials. The row itself when it is one here; else the row without numbers ('The Cosmere', it holds other books of his, too) in which three books or more of this author, and all of the rows called so ('The Mistborn Saga', 'Mistborn, Era 1'), stand. -> the series, None = nothing to do"""
    if not any(RE_INITIALS2893.search(s) for s, _ in b['series']): return None
    out = []
    for s, q in b['series']:
        n = RE_INITIALS2893.sub('', s).strip()
        if n == s: out.append((s, q)); continue
        his = [x for x in idx if writers2789(x['authors'], b['authors'])]; same = next((m for x in his for m, _ in x['series'] if key(m) == key(n)), '')
        if same: out.append((same, q)); continue
        in_ = [x for x in his if any(f' {key(n)} ' in f' {key(m)} ' for m, _ in x['series'])]; names_ = {m for x in in_ for m, z in x['series'] if not z and key(n) not in key(m)}; wide = {m for x in his if x not in in_ for m, z in x['series'] if not z}
        # the listing may glue two rows together ('The Cosmere, The Mistborn Saga' #1)
        if len({x['key'] for x in in_}) >= 3 and (u := {m for m in names_ & wide if all(any(m == s or f'{m}, ' in s for s, _ in x['series']) for x in in_)}): out.append((sorted(u)[0], ''))
    return [{'name': s, 'sequence': q or None} for s, q in dict.fromkeys(out)]


def file_cast2893(st, b):
    """F2893: no source has this production and ABS only says 'Full Cast' (the importer's folder), but the file's tag names the readers: they count when three of them or more, and at least half, are in the casts the publisher's pages name."""
    if any(not nobody(n) for n in b['readers']): return []
    ns = [n.strip() for n in re.split(r'[,;]', str(b['tags'].get('tagComposer') or '')) if n.strip() and not nobody(n.strip())]; known = {name(x) for p in st['pages'].values() for x in p.get('cast') or []}
    return spelled(st, list(dict.fromkeys(ns))) if len(ns) >= 3 and (h := sum(name(n) in known for n in ns)) >= 3 and 2 * h >= len(ns) and all(' ' in n and len(n) <= 40 for n in ns) else []


def no_form3375(genres): return [g for g in genres if name(g) not in ('audiobook', 'audiobooks')]  # this word only: 'Fiction' stays where nothing is proven


def want2739(A, E, S, st, b, w, idx=()):
    """F2739: the values of a drama that only the file proves. Title, series and genres are the book's: the ordinary edition here, else the Hardcover record of the same title and author (of the title in ABS, the folder, the album the first one that has a record:
    'Astonishing X-Men - Days of Future Past' in the folder 'X-Men - Days of Future Past'); a text only when there is none: that edition's, Hardcover's, the text of Audible's reading of this very title. Never a year, a reader, a language, an ISBN: those belong to the production,
    and nothing proves them. -> (values, sources, the book under the title found)"""
    v, src, say, fs = {}, {}, said2739(b), forms2739(b); pre = {'kind': 'ga', 'pages': [], 'aud': [], 'label': None}; lib = "the owner's other libraries"
    def put(f, x, s):
        if x and f not in v: v[f], src[f] = x, s
    if not say or bare(b['title'])[1]: return v, src, b  # nothing said, or one part of several
    put('subtitle', SUB, 'the file'); put('publisher', NAME, 'the file'); put('narrators', file_cast2893(st, b) if say == 'name' else [], 'the file')
    if not w and (x_ := initials2893(S, b, idx)) is not None: v['series'], src['series'] = x_, "the author's other books here"
    own = [a for a in b['authors'] if not nobody(a)]; away = read = False; rec, t = {}, fs[0] if fs else ''
    plain = lambda x: len(A._plain_text(A.strip_rating_block(x or ''))) >= 100; lang = A.map_language(b.get('lang')) or 'English'
    def told(x, s):
        if not plain(b['text']) and x and E.desc_ok755(x := text(A, re.sub(r'\s*\n\s*\n\s*', '<br><br>', x)), lang): put('description', x, s)
    if w and (not w.get('lang') or A.map_language(w['lang']) == lang):
        put('title', w['title'], lib); put('authors', w['authors'], lib); put('series', [{'name': s, 'sequence': q or None} for s, q in w['series']], lib); put('genres', w['genres'], lib)
        told(A.strip_rating_block((((E.full(w['id']) or {}).get('media') or {}).get('metadata') or {}).get('description') or ''), lib); t = w['title']
    elif own and fs:
        for x in fs:
            if (r := hc_work(A, E, st, {**b, 'title': x}, pre, True)) and (r.get('slug') or not rec): t, rec = x, r  # the first with the book itself, else the first whose title only a comic has
            if rec.get('slug'): break
        away = not rec and (not A.HARDCOVER_ENABLED or bool(A.HC_STATE.get('disabled')) or own[0] in _RATE_AWAY)
        if rec:
            h = RE_LINE.sub('', RE_OFTHE2739.sub('', rec.get('title') or '')); t = h if key(h) == key(t) and t is not fs[0] else t
        if rec.get('slug'):
            d = E.hc_ask760(RECORD2739, {'s': [rec['slug']]}); away |= d is None; r = ((d or {}).get('books') or [{}])[0]
            put('genres', voted2738(S, r), 'Hardcover'); told(r.get('description'), 'Hardcover')
        if 'genres' not in v or not plain(b['text']) and 'description' not in v:
            for p in ask(A, st, t, own[0], keep=lambda p: key(RE_OFTHE2739.sub('', bare(p['title'])[0])) == key(t) and not made(p) and not comic2739(p), of='reading'):
                if name(own[0]) not in {name(a['name']) for a in p['authors']}: continue
                read = True  # Audible has the novel read aloud: the book is known
                put('genres', [g for g in S.rebuild_genres([], ladders(A, p), A.GENRE_MAX or 6) or [] if isinstance(g, str) and S.canonical_genre(g) not in ('Graphic Novel', 'Comic')], "Audible's reading"); told(p.get('publisher_summary'), "Audible's reading")
    if say == 'mark' and own and not w and not rec.get('slug') and not read and not away:  # F2843
        for x in fs:
            if (n_ := novel2843(A, st, x, own[0])) is None: away = True; break
            if n_: read, t = True, x; break
    if say == 'mark' and not w and not rec.get('slug') and not read:  # neither here nor at Hardcover or Audible is a book of this title and author (a comic is not the book): nothing about it is sure
        # F2780 ('Batman: Inferno' with 'Fiction', 'Batman: Dead White [Dramatized Adaptation]' with 'Audiobook'): the title ABS has without the mark, the mark in the subtitle, and no genre that is none, need no book
        if away: return ({'genres': g_}, {'genres': 'the file' if g_ else 'no genre'}, b) if (g_ := no_form3375(b['genres'])) != b['genres'] else ({}, {}, b)  # no answer: the next run asks again; 'Audiobook' needs none (F3375)
        v.clear(); src.clear(); t, rec = fs[0] if fs else '', {}; put('subtitle', SUB if RE_MARK2739.search(b['title']) else '', 'the file')
    if t and not (away and len(fs) > 1): put('title', small(t, b['folder'], b['title']), 'Hardcover' if rec else 'the file')  # without an answer two forms cannot be told apart
    if 'genres' not in v and not away and b.get('genres'):  # no source: what the file has, without the form, the house and the shop's words
        g_ = [g for g in genres2710(A, S, b['genres'], []) if S.canonical_genre(g) not in (None, 'Graphic Novel', 'Comic') and name(g) not in FORM2710 and not RE_HOUSE2733.fullmatch(g)]
        if g_ != b['genres']: v['genres'], src['genres'] = g_, 'the file' if g_ else 'no genre'
    elif 'genres' not in v and (g_ := no_form3375(b['genres'])) != b['genres']: v['genres'], src['genres'] = g_, 'the file' if g_ else 'no genre'
    return v, src, {**b, 'title': v.get('title') or b['title']}


def genres2710(A, S, own, lads, form=False):
    """F2710 ('Zero G', 'Locke & Key': 'Audiobook'; 'My Heart Is Full of Blood': 'Literature & Fiction, Horror'; 'The Downloaded': 'Post-Apocalyptic'): the genres of a drama of another house: its own, each by the library's name, several in one string taken
    apart, without the words that name the form - and Audible's categories of this very product. What the book had stays (that is no other order in a second run)."""
    out = []
    for g in own or []:
        whole = S.canonical_genre(g); parts = [g] if whole and whole != g or not re.search(r'[,;/|]', str(g)) else re.split(r'\s*[,;/|]\s*', str(g))
        for x in parts:
            c = S.canonical_genre(x) if x else None
            if c and name(c) not in FORM2710 and c not in out: out.append(c)
    most = A.GENRE_MAX or 6; got = [g for g in S.rebuild_genres(out, lads, most + form) or [] if isinstance(g, str) and name(g) not in FORM2710] or out
    return [g for g in got if g != 'Drama' or len(got) == 1][:most] if form else got  # form, F3376: 'Drama' is only the shop's shelf for another version's form; it goes before the list is cut, no real genre makes room for it


def book_votes3154(A, w):
    """F3154: the readers' genres at Hardcover of the ordinary editions here."""
    ids = set(w.get('ids') or ()); return [v for k, x in A.HC_CACHE.items() if k.split('_')[-1] in ids and isinstance(x, dict) and (v := x.get('gva') or x.get('gv'))]


@functools.lru_cache(maxsize=None)
def split3371(title): t, part, of = bare(title); return key(t), part, of or 1


def parts3371(st, hit):
    """F3371 ('Covet', part 1 'Young Adult', part 2 not; 'Crush', part 1 'Paranormal'; 'Burning Earth'; 'The Starter', only part 2 'Fantasy'): the parts are one book, but Audible files each of them on shelves of its own. -> (the products, the publisher's pages) of all parts of this
    production as far as they are known, in their order: from Audible's kept answers and from the other parts here, no request. A whole book, or a part without mates: its own ones."""
    au, ps = hit['aud'], hit['pages']
    if hit.get('kind') != 'ga' or not hit.get('part') or (hit.get('of') or 1) < 2: return au, ps
    of, ks = hit['of'], {x for x in (hit.get('key'), *(split3371(p['title'])[0] for p in au)) if x}; who = {name(x['name']) for p in au for x in p.get('authors') or []} | {name(x) for q in ps for x in q.get('authors') or []}; got, pages = {}, {}
    def take(p):
        k, n, o = split3371(str(p.get('title') or ''))
        if n and o == of and k in ks and made(p) and (not who or who & {name(x['name']) for x in p.get('authors') or []}): got.setdefault(n, p)
    for p in au: got[hit['part']] = p
    for q in ps: pages[hit['part']] = q
    for e in (st.get('audible') or {}).values():
        for p in e.get('p') or []: take(p)
    for e in (st.get('books') or {}).values():
        h = e.get('hit') or {}
        if h.get('kind') == 'ga' and h.get('part') and h.get('of') == of and h.get('key') == hit.get('key') and (not who or who & ({name(x['name']) for p in h.get('aud') or [] for x in p.get('authors') or []} | {name(x) for q in h.get('pages') or [] for x in q.get('authors') or []})):
            for p in h.get('aud') or []: got.setdefault(h['part'], p)
            for q in h.get('pages') or []: pages.setdefault(h['part'], q)
    return [got[n] for n in sorted(got)], [pages[n] for n in sorted(pages)]


def shelves3371(A, S, au, ga, main='', form=False):
    """The genres of Audible's shelves of these products together (form: the shelf 'Drama' only tells the form here; it goes before the list is cut, F3376). Of Fantasy and Science Fiction the one that only some of the parts name goes when all of them (or the book itself, main) name the other: one part of 'The Starter', a football story in space, stands under Fantasy."""
    each = [{S.genre_key(g) for g in S.rebuild_genres([], ladders(A, p, ga), A.GENRE_MAX or 6) or [] if isinstance(g, str)} for p in au]; each = [x for x in each if x]
    most = A.GENRE_MAX or 6; out = [g for g in S.rebuild_genres([], [x for p in au for x in ladders(A, p, ga)], most + form) or [] if isinstance(g, str)]
    if form: out = [g for g in out if g != 'Drama' or len(out) == 1][:most]
    if len(each) > 1:
        for no, yes, sub in (('fantasy', 'sciencefiction', S.FANTASY_SUBGENRES), ('sciencefiction', 'fantasy', S.SF_SUBGENRES)):
            if (main == yes or all(yes in x for x in each)) and not all(no in x for x in each) and main != no: out = [g for g in out if S.genre_key(g) != no and S.genre_key(g) not in sub]
    return out


def thin3173(A, S, work, au):
    """F3173 ('Cherish, Part 2': Fantasy, Young Adult, Dark Fantasy, Paranormal, Fantasy Romance; the e-book came and has only 'Fantasy'): an ordinary edition with ONE genre knows less, no other thing, when Audible files the drama there, too: its genre first, Audible's behind it.
    Two or more genres of the edition count as they are (F1985: both editions alike)."""
    ks = [S.genre_key(S.canonical_genre(g) or g) for g in work or [] if isinstance(g, str)]
    if len(ks) != 1: return work
    for ps in ([au] if len(au) > 1 else []) + [[p] for p in au]:
        own = shelves3371(A, S, ps, True, ks[0])
        if ks[0] in map(S.genre_key, own): return [*work, *(g for g in own if S.genre_key(g) != ks[0])]
    return work


def other_kind3373(A, S, work, au, ps):
    """F3373 ('Dark War', Matt Richter 3: the e-book has 'Science Fiction' and nothing else; the publisher's page says 'Fantasy', Audible has it under Horror, Mystery and Supernatural, all other dramas of the row are Fantasy): one lent main genre, Fantasy or Science Fiction, that neither
    Audible nor the publisher names for the drama while the publisher names the other one, is not taken over: the drama's own sources count."""
    ks = {S.genre_key(S.canonical_genre(g) or g) for g in work or [] if isinstance(g, str)}; two = {'fantasy', 'sciencefiction'}
    if len(ks) != 1 or not ks <= two: return False
    page = {S.genre_key(S.canonical_genre(x) or x) for q in ps for x in re.split(r'\s*,\s*', str(q.get('genre') or '')) if x}; shop = {S.genre_key(S.canonical_genre(str(n)) or str(n)) for p in au for x in ladders(A, p, True) for n in x}
    return page & two == two - ks and not ks & shop


def own_audience3352(A, S, genres, w, au):
    """F3352: an audience genre lent by the e-book stays only when Audible names that audience for the drama; an audiobook's own genres were asked at its own product (F626). The last genre is never taken."""
    if not genres or w.get('audio') or not au: return genres
    off = S.unnamed_all3352([ladders(A, p, True) for p in au]); return [g for g in genres if S.genre_key(g) not in off] or genres


def poorer3051(S, own, work):
    """F3051: a drama of another house keeps the genres of its file, but not when its ordinary edition here plainly knows more: they have no main genre in common ('The Last Wish': Adventure, Short Stories; the book also Fantasy, Epic Fantasy, Historical Fantasy), or
    all the file has is a part of the book's ('The Wind in the Willows': only Classics). Then the book's genres count, as for GraphicAudio's productions."""
    a, b = ({S.genre_key(S.canonical_genre(g) or g) for g in x or []} for x in (own, work)); main = lambda x: x & S.MAIN_GENRES
    return bool(a and b) and (a < b or bool(main(b)) and not main(a) & main(b))


def ladders(A, p, ga=False):
    """Audible's categories of a product, without its shelf for the form ('Audio Performances & Dramatizations'). ga: also without 'Drama & Plays': F3022 ('The Boys: Volume 4', 'Tracker', 'Bloody Acquisitions', no other of 506 productions): GraphicAudio dramatizes
    novels and comics, the shelf means the production and no genre of the story. Productions of other houses keep it: there it may be a stage play."""
    lads = ((A.audible_result({**p, 'narrators': p['narrators']}, p['asin'], p['host'].replace('api.', 'www.')) or {}).get('meta_raw') or {}).get('ladders') or []
    return [x for x in lads if not any(re.search(r'(?i)audio performances|dramatizations' + (r'|^drama & plays$' if ga else ''), str(n)) for n in x)]


def junk_rows(S, b, au):
    """F2712 ('All-Star Superman' in the series 'Adult', the file's tag): a series without a number that is only a genre or an audience, and neither the importer's folder nor Audible has it -> the series that stay, else None."""
    known = {key(x) for x in str(b.get('path') or '').split('/')[:-1]} | {key(x['title']) for p in au for x in p.get('series') or [] if x.get('title')}
    ok = [(s, q) for s, q in b['series'] if q or key(s) in known or not (S.genre_row2323(s) or name(s) in FORM2710)]
    return None if len(ok) == len(b['series']) else [{'name': s, 'sequence': q or None} for s, q in ok]


RE_HOUSE2733 = re.compile(r"(?i)(?:(?:vault|archie|dynamite|image|valiant|boom!?|titan|skybound|top cow|aftershock|mad cave|ahoy|black mask) (?:comics|studios|entertainment|books)|(?:dark horse|idw|marvel|dc|fantagraphics)(?: comics| books| entertainment)?|oni press|[\w .&'’-]+ (?:publishing|publishers|publications|verlag)|[\w .&'’-]+ press)")


OF2876 = frozenset('of in on at to from for with by into'.split())


def small_of2876(S, t, *others):
    """F2852, F2876 ('Fury Of The Orcas'), F2894 ("The Hitchhiker's Guide To The Galaxy: Tertiary Phase"): small words small. Behind 'of' a 'The' begins no title; else it needs the library to say so: then the title stays as it is. others: titles of this very production, a small 'the' in one of them says so, too ('Hellboy And The BPRD: The Goddess Of Manhattan')."""
    x = S.small_words795(t); w = t.split(' '); flat = lambda x_: re.sub(r'[^\w ]', '', x_).lower(); same = [o.split(' ') for o in others if flat(o) == flat(t) and len(o.split(' ')) == len(w)]
    return x if all(a == c or a != 'The' or p.lower() in OF2876 or any(o[i] == 'the' for o in same) for i, (p, a, c) in enumerate(zip(['', *w], w, x.split(' ')))) else t


RE_LABEL2892 = re.compile(r'(?i)(?:act|part|season|series|volume|vol\.?|book|episode|phase|year)\s+(?:\d+|[ivx]+|one|two|three|four|five|six|seven|eight|nine|ten)')  # 'Act II' alone is no title
def place_only(t): return bool(RE_LABEL2892.fullmatch(t) or __import__('abs_series').only_place3510(t))  # F3510: the one question before a cut, 'Year One' and 'Phase 2' are Graphic Audio's own
RE_INITIALS2893 = re.compile(r'(?:\s+[-\u2013]\s+|\s*[(\[])GA[)\]]?$')  # 'Mistborn - GA', 'Mistborn (GA)': GraphicAudio's initials behind a row
RE_ALONE2876 = re.compile(r'(?i)(?:graphic\s*audio\W*\s*)?stand[\s-]?alone(?:\s+(?:titles?|audiobooks?|books?|novels?|stor(?:y|ies)|dramati[sz]ed|dramati[sz]ations?|adaptations?|productions?|series))*')  # F2876 ('GraphicAudio Stand-Alone Title'): the publisher's word for 'no series'


def house_rows2733(b, hit):
    """F2733 ('Deep Roots' in the series 'Vault Comics', the file's tag; 'Archie Comics' of 'Jughead'): the house that printed the comic is no series: a row without a number that is a known house, or whose name the publisher's page has as the partner ('GraphicAudio and Vault
    Comics are proud to present'). 'Detective Comics', 'Action Comics' are rows. -> the series that stay, else None"""
    says = {key(m[1]) for q in hit.get('pages') or [] if (m := re.search(r'(?i)graphic\s*audio\W*\s+and\s+(.{3,40}?)\s+(?:are|is) proud to present', re.sub(r'<[^>]+>', ' ', str(q.get('text') or ''))))}
    rows = {key(line(x['title'])) for p in hit.get('aud') or [] for x in p.get('series') or [] if x.get('title')}  # review: 'Titan', 'Vault', 'The Hill Press' may be a row: what Audible has as one stays
    # F2852 ('Megalodon in Paradise' in the series 'Hunter Shea Adaptation', the file's genre tag): the author's name with 'Adaptation' behind it is no row; Audible's own rows stay
    by_ = lambda s: any(re.fullmatch(rf'(?i){re.escape(a)}(?:[\'\u2019]s?)?\s+(?:dramati[sz]ed\s+)?(?:adaptations?|dramati[sz]ations?)', y.strip()) for y in (s, line(s)) for a in [*b['authors'], *(a for p in hit.get('pages') or [] for a in p.get('authors') or [])] if a) and key(line(s)) not in rows
    ok = [(s, q) for s, q in b['series'] if not by_(s) and not RE_ALONE2876.fullmatch(s.strip()) and (q or key(s) not in says and (key(line(s)) in rows or not RE_HOUSE2733.fullmatch(s.strip())))]
    return None if len(ok) == len(b['series']) else [{'name': s, 'sequence': q or None} for s, q in ok]


def own_writing2735(t, hit):
    """F2735 ('Rattus New Yorkus Jurassic Florida and The Devil's Fingers'): the publisher's catalogue leaves commas out; its own page, else Audible, has the same title with them.
    F3320 ('What the Puck', the catalogue's line; the page, Audible and the folder 'What the Puck?'): a question or exclamation mark likewise."""
    marks = lambda x: sum(x.count(c) for c in ',?!')
    for q in [*(hit.get('pages') or []), *(hit.get('aud') or [])]:
        for x in (bare(q.get('title'))[0], label(q.get('title'))['title']):
            if key(x) == key(t) and re.sub(r'\W', '', x) == re.sub(r'\W', '', t) and marks(x) > marks(t): return x
    return t


def cut_text2713(A, b, theirs):
    """F2713 ('Alethea': 237 characters of the file, 1,334 at Audible; 'Zero G', 'Phreaks', 'Third Eye'): the book's text is the file's (its tag, or the beginning of Audible's) and Audible has at least a third more of it. A text of yours is neither, also when it goes on behind the tag's (review)."""
    p = lambda t: re.sub(r'\W+', '', A._plain_text(A.strip_rating_block(str(t or '')))).lower(); own, full = p(b['text']), p(theirs)
    if not own or len(full) < 1.33 * len(own): return False
    return full.startswith(own[:-3] or own) or any(x.startswith(own) for x in (p((b.get('tags') or {}).get(k)) for k in ('tagDescription', 'tagComment')) if len(x) >= 60)


def no_call3154(t):
    """F3154: 'The Wonderful Wizard of Oz: Rediscover The Magic!' without the call to the reader (F3100), also as the title of a file."""
    p = str(t or '').rsplit(': ', 1); return p[0] if len(p) == 2 and p[0].strip() and __import__('abs_series').RE_CALL3100.fullmatch(p[1]) else t


RE_SUB3357 = re.compile(r'(?i)\s*(?:(?:an?|the|das|ein)\s+)?(?:(?:bbc|radio|full[- ]cast|audible|original|audio|immersive)\s+)*(?:originals?|drama|dramati[sz]ation|dramati[sz]ed\s+adaptation|audio\s?(?:drama|play|book)|play|h(?:ö|oe)rspiel|production)(?:\s+series)?\s*')


def own_title3151(t, rows, authors, sub=''):
    """F3151 ('Robert J. Sawyer - The Downloaded 02 - Ghosts in the Machine' of the file, 'The Downloaded 2: Ghosts in the Machine' at Audible): author, row and number in front of the title go when the row and this very number are the book's. 'The Downloaded 2: Part One' keeps them, the rest would say nothing;
    F3357, neither does a rest that is only the product's subtitle and names the form ('Arabian Nights: Volume 2: An Audible Original Drama'); 'Ghosts in the Machine' can be Audible's subtitle, too, and is the title."""
    x = str(t or '')
    for a in authors or ():
        if x.lower().startswith(str(a).lower() + ' - '): x = x[len(a) + 3:]
    m = re.match(r'(?i)(.{2,80}?)[ ,]+(?:book |vol\.? |volume |#)?0*(\d{1,3}(?:\.\d+)?)\s*(?::|\s[-–])\s+(\S.*)$', x)
    return m[3] if m and any(key(n) == key(m[1]) and str(q) == m[2] for n, q in rows) and not place_only(m[3]) and not re.fullmatch(r'[\W\d]*', m[3]) and not (sub and key(m[3]) == key(sub) and RE_SUB3357.fullmatch(sub)) else t


def drama_of(A, S, b, one):
    """F2463 (live 2026-12-26, Audible Studios' 'The Wind in the Willows'): title, subtitle and series of a proven drama of another house (BBC, Audible, Marvel ...) that has no ordinary edition here. The title is Audible's when it is the same one ('Northern Lights' stays beside 'His Dark Materials Part 1:
    Northern Lights'), else ours without the marks. A series only with a number that Audible gives and the importer's folder does not contradict; a universe without one. -> (title, subtitle, series or None)"""
    rows = [(aside(bare(x['title'])[0]), str(x.get('sequence') or '').strip()) for x in one.get('series') or [] if x.get('title')]
    def cut(t):
        t = bare(re.sub(r'(?i)\s*[(\[](?:bbc (?:radio(?: \d)? )?)?(?:full[- ]cast )?dramati[sz](?:ed|ation)[)\]]\s*$', '', str(t or '')))[0]; m = re.search(r'\s*[(\[]([^()\[\]]+)[)\]]$', t); return t[:m.start()] or t if m and key(m[1]) in {key(n) for n, _ in rows} else t  # 'Doctor Aphra (Star Wars)'
    sub = str(one.get('subtitle') or '').strip(); ours, theirs = (own_title3151(no_call3154(cut(t_)), [*rows, *b['series']], b.get('authors') or [], sub) for t_ in (b['title'], one.get('title')))
    if sub and theirs and key(ours) == key(f'{theirs}: {sub}') and ours.lower().endswith(sub.lower()) and re.search(r'[\s:–-]$', ours[:-len(sub)]): ours = ours[:-len(sub)].strip(' :–-,')  # F2711 ('Arkham County: An Audible Original Drama', 'A Crazy Inheritance: Ghostsitter 1'): the file has title and subtitle in one
    if sub and theirs and key(ours) == key(sub) != key(theirs) and RE_SUB3357.fullmatch(ours): ours = theirs  # F3365 ('Arabian Nights: Volume 1', cut to 'An Audible Original Drama' before F3357): only the form is left, which is the product's subtitle: its title is the title
    if place_only(ours) and key(theirs).endswith(' ' + key(ours)): ours = theirs  # F2892 ('Act II' -> 'The Sandman: Act II')
    if name(ours) != name(theirs) and name(ours) == name(re.sub(r'(?i)full[- ]cast', '', theirs)): ours = theirs  # F2716: heals what was written without the words
    if ': ' in theirs and name(theirs.rsplit(': ', 1)[1]) == name(ours) and not any(key(n) and key(n) in key(theirs.rsplit(': ', 1)[0]) for n, _ in [*rows, *b['series']]) \
            and key(theirs) in {key(cut(re.sub(r'^\s*\d+(?:\.\d+)?\s*-\s*', '', re.sub(r'\s*\{[^{}]*\}', '', str(x or ''))))) for x in (b.get('folder'), b.get('album'))}: ours = theirs  # F2721 ('The Primary Phase'): the words in front go only when they are the written series; the file or its folder has the whole title, too
    t = (ours if ours.lower() == theirs.lower() and not ours.isupper() and not ours.islower() else theirs) if theirs and (not ours or key(ours) == key(theirs)) else ours
    if A.RE_GENERIC_SUBTITLE.fullmatch(sub) or RE_FORM.fullmatch(sub) or key(sub) in {key(x) for n, q in [*rows, *b['series']] for x in (n, f'{n} {q}', f'{n} book {q}')} | {key(t)}: sub = ''  # F2711: 'Ghostsitter 1' is the series field; F3151: 'The Downloaded, Book 2'
    if ': ' in t and not place_only(t.split(': ', 1)[1].strip()) and any(key(n) == key(t.split(': ', 1)[0]) and re.fullmatch(r'\d+(?:\.\d+)?', str(q)) for n, q in [*rows, *b['series']]) and key(t.split(': ', 1)[1]) == key(re.sub(r'^\s*\d+(?:\.\d+)?\s*-\s*', '', bare(b.get('folder'))[0])): t = t.split(': ', 1)[1]  # F2721 ('Halo: The Fall of Reach', Halo #1, folder '01 - The Fall of Reach')
    if RE_LABEL2892.fullmatch(t) and (n := next((n for n, q in [*rows, *b['series']] if q and not S.umbrella_series692(n)), '')): t = f'{n}: {t}'  # F2892: the product has no more either
    t = small_of2876(S, t)  # F2894
    p = place(b); rows.sort(key=lambda r: not (p and key(p[0]) == key(r[0]) and p[1] == r[1]))  # F2716: of two rows of Audible ('The Enderverse' #6, 'The Ender Saga' #1) the one the importer's folder has, name and number
    n = next(((n, q) for n, q in rows if re.fullmatch(r'\d+(?:\.\d+)?', q) and not S.umbrella_series692(n) and not (p and key(p[0]) == key(n) and p[1] != q)), None)
    ser = [{'name': n[0], 'sequence': n[1]}] if n else [{'name': u, 'sequence': None}] if (u := next((n for n, _ in rows if S.umbrella_series692(n)), '')) else None
    if ser and any(key(x) == key(ser[0]['name']) and q == (ser[0]['sequence'] or '') for x, q in b['series']): ser = None  # the same: our spelling stays
    if ser and b['series'] and not n: ser = None
    return t, sub, ser


RE_ADAPTER = re.compile(r"(?i:\b(?:retelling|retold|adapt(?:ed|ation)|dramati[sz](?:ed|ation))(?: for (?:audio|radio))? by )((?:[A-Z][\w.'’-]*\s?){2,4})")


def no_adapter(A, b, one, authors):
    """F2463: who retold or dramatized the book ('In this retelling by Dina Gregory') is not its author, as in the other libraries (F2140). Only beside the author of the book, who has to be named. -> the authors"""
    t = A._plain_text(str(one.get('publisher_summary') or '')); ad = {name(m[1]) for m in RE_ADAPTER.finditer(t)}
    # F3170 ('The Sandman: Act II': "adapted and directed by the award-winning audio master Dirk Maggs", Act III: "Dirk Maggs adapts the blockbuster DC graphic novel series written by Neil Gaiman"): words between 'by' and the name, or the name in front.
    # Only when the text names another of the authors as the writer: 'written by', 'by writer', "NAME's"
    w = {a: re.escape(a).replace(r'\ ', r'\s+') for a in authors}; wrote = {a for a in authors if re.search(rf"(?i:\b(?:written|created|penned|series|novels?|comics?|books?) by(?: [\w'’-]+){{0,4}}? ){w[a]}\b|\b{w[a]}['’]s\b", t)}
    does = {a for a in authors if re.search(rf"(?i:\badapted(?: for \w+)?,?(?: and| &) (?:directed|produced|dramati[sz]ed) by )(?:(?!\bby\b)[^.;:!?]){{0,80}}?\b{w[a]}\b|\b{w[a]} (?:adapts|dramati[sz]es)\b", t)}
    ad |= {name(a) for a in does if wrote - does}
    return [a for a in authors if name(a) not in ad] or authors


RE_COMIC = re.compile(r"(?i)\bcomics?\b|\bgraphic novels?\b")
RE_COMIC_TEXT = re.compile(r"(?i)\badapted (?:directly )?from the (?:\w+ ){0,3}(?:issues|graphic novels?|comics?)\b")


def near(x, y):
    """One person in two spellings: 'Magadalene Visaggio' (file) = 'Magdalene Visaggio' (publisher)."""
    a, b = str(x).split(), str(y).split(); return name(x) == name(y) or len(a) > 1 and len(b) > 1 and name(a[-1]) == name(b[-1]) and name(a[0])[:1] == name(b[0])[:1] and difflib.SequenceMatcher(None, name(x), name(y)).ratio() >= 0.9


def spelling3306(a, here, aud):
    """F3306 ('Stalag-X': GraphicAudio's page writes 'Kevin. J. Anderson', the file and Audible 'Kevin J. Anderson'): a spelling of the publisher's page that differs from the present one or Audible's only by punctuation or spaces replaces neither. What stands here stays when the page or
    Audible writes it, too; else Audible's. A full stop behind a whole first name ('Kevin.') or at the end ('These Savage Shores': 'Ram V.', at Audible 'Ram V'; not 'Jr.') is a slip of the page and never wins."""
    bare_ = lambda n: re.sub(r'[\W_]+', '', str(n or '')); slip = lambda n: bool(re.match(r"\s*(?!(?:Prof|Capt|Chas|Thos|Benj|Alex|Saml|Robt|Matt|Fred)\.)[^\W\d_]{4,}\.\s", str(n))) or bool(re.search(r'\.\s*$', str(n)) and not re.search(r'(?i)\b\w\.\s?\w\.\s*$|\b(?:[js]r|esq|ph\. ?d|phd|m\. ?d|m\. ?a|b\. ?a)\.\s*$', str(n)))
    forms = [x for x in (*aud, a) if bare_(x) == bare_(a)]; ok = [x for x in forms if not slip(x)]
    return next((x for x in here if x in ok), None) or (ok[0] if ok else next((x for x in here if bare_(x) == bare_(a) and not slip(x)), a))


def comic(hit):
    return any(RE_COMIC.search(str(q.get('genre') or '')) or RE_COMIC_TEXT.search(str(q.get('text') or '')) for q in hit.get('pages') or []) or any(RE_COMIC_TEXT.search(str(p.get('publisher_summary') or '')) for p in hit.get('aud') or [])


RE_NAME3370 = r"[A-Z][\w.'’-]*(?:\s+(?:[A-Z][\w.'’-]*|de|van|von|la)){1,3}"
RE_JOIN3370 = re.compile(rf"\b[Ww]riters?\s+({RE_NAME3370}(?:\s*\([^()]*\))?(?:\s*(?:,|&|\band\b)\s*(?!artists?\b){RE_NAME3370}(?:\s*\([^()]*\))?)*)\s*,?\s*(?:and|&|,|with)\s+(?:the\s+)?artists?\s+[A-Z]")


def join3370(text):
    """F3370 ('Jughead: The Hunger': "Join writer Frank Tieri (Wolverine) and artists Michael Walsh (Secret Avengers) and Pat & Tim Kennedy", the book showed Michael Walsh): the publisher's text gives writers and artists in one sentence -> [the writers], [] = it does not. Two sentences that differ say nothing."""
    got = {tuple(n.strip() for n in re.split(r'\s*(?:,|&|\band\b)\s*', re.sub(r'\s*\([^()]*\)', '', m[1])) if n.strip()) for m in RE_JOIN3370.finditer(re.sub(r'\s+', ' ', str(text or '')))}
    return list(got.pop()) if len(got) == 1 else []


def drew3370(st, n, writers):
    """F3370 ('Jughead: The Hunger' #2 kept 'Michael Walsh', who is in none of its sources: the importer took him over from #1, whose text says 'artists Michael Walsh ...'): the text of another production by the same writers names him among its artists."""
    for e in (st.get('books') or {}).values():
        h = e.get('hit') or {}
        if h.get('kind') != 'ga': continue
        t = re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', ' '.join(str(x or '') for x in (*(q.get('text') for q in h.get('pages') or []), *(p.get('publisher_summary') for p in h.get('aud') or []))))))
        if (got := join3370(t)) and {name(x) for x in got} == {name(x) for x in writers} and any(re.search(rf"\b{re.escape(n)}\b", re.split(r'(?:\)|\w\w) for |\w\w[.!] ', t[m.end() - 1:], maxsplit=1)[0]) for m in RE_JOIN3370.finditer(t)): return True
    return False


def comic_writers(A, st, b, hit, names_):
    """F2688 ('The Mask': Christopher Cantwell wrote it, the publisher's product also names Patric Reynolds and Lee Loughridge, who drew and coloured it): the product of a comic lists everybody of its cover without a role, Audible some of them. When the
    file or the importer's folder names somebody of the list, only those; when it names nobody, the first; when it names others only, nothing is said. An author who stands there and is in no product stays. -> names or None
    Review: whoever drew it (the text, Wikidata) is never the one, also not as the first name or the file's only one: then the first of the others that is known to write; a file that names somebody but not the first of the list, and nothing is known of him: nothing is said."""
    t = b.get('tags') or {}; top = str(b.get('path') or '').split('/'); said = [n.strip() for x in (t.get('tagAlbumArtist'), t.get('tagArtist'), top[0] if len(top) > 1 else '') for n in re.split(r'\s*(?:[,;/&]|\band\b)\s*', str(x or '')) if n.strip() and not nobody(n.strip())]
    text_ = html.unescape(re.sub(r'<[^>]+>', ' ', ' '.join(str(x or '') for x in (*(q.get('text') for q in hit.get('pages') or []), *(p.get('publisher_summary') for p in hit.get('aud') or [])))))
    drew = lambda n: re.search(rf"(?i)\b(?:art(?:work|ist)?|illustrat\w+|pencils?|inks?|colou?r\w*|letter\w*)(?: (?:and|&) \w+)? (?:by )?{re.escape(n)}", text_)
    wrote = lambda n: re.search(rf"(?i)\b(?:writ\w+|script\w*|story|stories|words)(?: (?:and|&) \w+)? by {re.escape(n)}", text_); drew_ = lambda n: re.search(rf"(?i){re.escape(n)} \([^()]*\b(?:art|artist|illustrator|colou?rist|inker|letterer)\b[^()]*\)", text_)
    if j_ := join3370(text_): return [next((x for x in [*b['authors'], *names_] if near(x, n)), n) for n in j_] + [a for a in b['authors'] if not nobody(a) and not any(near(a, n) for n in names_) and not re.search(rf"\b{re.escape(a)}\b", text_) and not drew3370(st, a, j_)]
    off = {}  # name -> True (he drew it), False, None (Wikidata did not answer)
    def out(n):
        if n not in off:
            off[n] = False if len(names_) < 2 or wrote(n) else True if drew(n) or drew_(n) else None if artist(A, st, n) is None else (any(RE_DREW.search(x) for x in st['people'].get(name(n)) or []) and not any(RE_PEN.search(x) for x in st['people'].get(name(n)) or []))
        return off[n]
    pen = lambda n: wrote(n) or any(RE_PEN.search(x) for x in st['people'].get(name(n)) or [])
    got = [n for n in names_ if any(near(n, x) for x in said)]
    if said and not got: return None
    got_ = [n for n in got if out(n) is False]
    if None in off.values(): return None
    if got_: got = got_ if got_[0] == names_[0] or pen(got_[0]) or out(names_[0]) else None  # the first of the list is missing in the file, and nothing says why
    else: got = (got if len(names_) < 2 else [n for n in names_ if out(n) is False and pen(n)][:1]) if got else names_[:1] if out(names_[0]) is False else [n for n in names_ if out(n) is False and pen(n)][:1]
    if None in off.values(): return None
    if got:  # F3306 ('Stalag-X': 'veteran screenwriter, Steven L. Sears', on the cover and at Audible; the file names Kevin J. Anderson alone): another author of the publisher's list whom Audible names, too, and whose writing the text tells. Not by Wikidata: page and Audible list everybody of a comic's cover, and an inker can have a namesake who writes (review)
        aud_ = {name(x['name']) for p in hit.get('aud') or [] for x in p.get('authors') or []}
        told_ = lambda n: wrote(n) or re.search(rf"(?i)\b(?:screen ?|script ?|play|comics? |co-?)?(?:writers?|novelists?|authors?|playwrights?),? {re.escape(n)}\b", re.sub(r'\s+', ' ', text_))
        got = [n for n in names_ if n in got or name(n) in aud_ and not drew(n) and not drew_(n) and told_(n)]
    return [*got, *(a for a in b['authors'] if not nobody(a) and not any(near(a, n) for n in names_))] if got else None


_LIST3401 = rf"({RE_NAME3370}(?:\s*\([^()]*\))?(?:\s*(?:,\s*(?:and\b)?|&|\band\b|\bwith\b)\s*{RE_NAME3370}(?:\s*\([^()]*\))?)*)"
RE_AUTHORS3401 = re.compile(rf"(?:\b(?:[Aa]uthors|[Nn]ovelists|[Ww]riters)|\b(?:[Ww]ritten|[Ss]cripted|[Ss]tory) by),?\s+{_LIST3401}")
RE_AUTHOR3401 = re.compile(rf"\b(?:[Aa]uthor|[Nn]ovelist|(?:[Ss]creen)?[Ww]riter),?\s+({RE_NAME3370})")
RE_PAIR3401 = re.compile(rf"\b(?:collection|series|saga|stor(?:y|ies)|novels?|book|comics?) by (?:[a-z]+ ){{0,2}}{_LIST3401}")


ROLES3401 = 'query($l:[String!],$n:[String!]){ books(where:{_and:[{contributions:{author:{name:{_in:$l}}}},{contributions:{author:{name:{_in:$n}}}}]}, limit:100){ title subtitle contributions{ contribution author{ name } } } }'
RE_DRAWS3401 = re.compile(r'(?i)^(?!.*\b(?:cover|colou?rs?|variant)\b).*(?:illustrat|artist|pencil|drawing|visual art|artwork|^art$)')  # who drew it; colours, letters and covers say nothing about the story


def roles3401(A, st, hit, lead, more):
    """The roles Hardcover states on the records of this very comic (title, or row and number): [[(name, role)]] per record. ONE question per drama; the answer is kept with the state, one without a proof for 90 days; [] without an answer (then the next run asks)."""
    l = hit.get('label') or {}; t, s, no = str(l.get('title') or ''), str(l.get('series') or ''), str(l.get('no') or ''); n_ = lambda x: re.sub(r'\bvol\b', 'volume', key(x))
    ks = {n_(x) for x in (t, *([f'{s} {t}'] if s else []), *([f'{s} volume {no}', f'{s} volume {no} {t}'] if s and no else []), *([s] if no == '1' else []))} - {''}  # 'The Black Ghost' = 'The Black Ghost' 1, 'Hard Revolution'
    if not t: return []
    k = f"{name(lead)}|{'|'.join(sorted(ks))}|{','.join(sorted(name(x) for x in more))}"; kept = st.setdefault('roles', {}); e = kept.get(k) or {}
    if not e or time.time() - e['t'] > 90 * 86400 and not any(writes3401(e['r'], n, pen3401(st, n)) for n in more):
        if not A.HARDCOVER_ENABLED or A.HC_STATE.get('disabled'): return e.get('r') or []
        d = __import__('ebook_meta').hc_ask760(ROLES3401, {'l': [lead], 'n': sorted(more)})
        if not isinstance(d, dict) or not isinstance(d.get('books'), list): return e.get('r') or []
        kept[k] = {'t': int(time.time()), 'r': [[[str((c.get('author') or {}).get('name') or ''), str(c.get('contribution') or '')] for c in r.get('contributions') or [] if isinstance(c, dict)] for r in d['books']
                   if not RE_DRAMA.search(f"{r.get('title')} {r.get('subtitle')}") and {n_(r.get('title')), n_(f"{r.get('title')} {r.get('subtitle') or ''}")} & ks]}
    return kept[k]['r']


def pen3401(st, n):
    """Wikidata calls the one of this very name a writer (asked for by `artist` before). Nobody known = no; somebody else of this name who is no writer = no, too: nothing says which of the two it is ('Jason Smith': five people)."""
    d = [x for x in (st.get('people') or {}).get(name(n)) or [] if x.strip()]; return bool(d) and all(RE_PEN.search(x) and not RE_ART.search(x) for x in d)


def writes3401(rows, n, pen=False):
    """Hardcover's proof that n wrote it: 'Writer'. 'Author' is what Hardcover puts beside everybody nobody gave a role ('Jughead: The Hunger vs. Vampironica': nine 'Author', the letterer among them), also beside a named artist (Ron Garney on 'Captain America by Mark Waid, Ron Garney and Andy Kubert',
    Chris Samnee on 'Daredevil' 4; on up to half of the records with an artist and two 'Author' one of them is listed elsewhere as artist, colourist or letterer): it counts only with pen, when Wikidata calls him a writer. A missing name is better than a wrong one; no role says nothing.
    Any record of this comic that has n draw it speaks against him ('Batman & Robin' 1: Philip Tan is 'Author' on one, 'Penciller' on the other)."""
    his = [(r, role.strip()) for r in rows for x, role in r if near(n, x)]
    if any(RE_DRAWS3401.search(role) for _, role in his): return False
    return any(re.fullmatch(r'(?i)(?:co-?)?writer', role) or pen and re.fullmatch(r'(?i)(?:co-?)?author', role) and any(RE_DRAWS3401.search(o) for x, o in r if not near(n, x)) for r, role in his)


def cowriters3401(A, st, hit, have):
    """F3401 ('The Pretenders' by Charlaine Harris and Christopher Golden stood there with her alone, 'Vampironica' without Meg Smallwood): the publisher's page names further people beside the author. Mostly they drew, coloured and lettered it, so the page alone is no proof; a name comes in
    when the text of the page or of Audible says that he WROTE: 'author X', 'authors A and B', 'written by A with B', or 'first collection by siblings A & B' of a page that names just these two. Nobody whom the text or Wikidata calls an artist and no writer. Without such a sentence Hardcover's roles decide (`roles3401`); Open Library lists artists as authors and is not asked.
    have: the authors so far. -> all authors in the page's order, None = nothing to add, False = Wikidata did not answer (nothing is written, asked again)"""
    names_ = list({name(a): a for q in hit.get('pages') or [] for a in q.get('authors') or [] if not nobody(a)}.values()); more = [n for n in names_ if not any(near(n, h) or writer2789(n, h) for h in have)]
    if not have or not more or not any(near(n, h) or writer2789(n, h) for n in names_ for h in have): return None
    t = re.sub(r'\s+', ' ', ' '.join(html.unescape(re.sub(r'<[^>]+>', ' ', str(x or ''))) + ' .' for x in (*(q.get('text') for q in hit.get('pages') or []), *(p.get('publisher_summary') for p in hit.get('aud') or []))))
    split = lambda s: [x.strip(' .') for x in re.split(r'\s*(?:,|&|\band\b|\bwith\b)\s*', re.sub(r'\s*\([^()]*\)', '', s)) if x.strip(' .')]
    wrote = [x for m in RE_AUTHORS3401.finditer(t) for x in split(m[1])] + [m[1].strip(' .') for m in RE_AUTHOR3401.finditer(t)] + ([x for m in RE_PAIR3401.finditer(t) for x in split(m[1])] if len(names_) == 2 else [])
    tale = lambda n: re.search(rf"(?i)\b(?:art(?:work|ists?)?|illustrat\w+|pencils?|inks?|colou?r\w*|letter\w*)(?: (?:and|&) \w+)? (?:by )?{re.escape(n)}|{re.escape(n)} \([^()]*\b(?:art|artist|illustrator|colou?rist|inker|letterer)\b", t)
    out, ask = [], []
    for n in more:
        if tale(n): continue
        if (a := artist(A, st, n)) is None:
            if any(near(n, x) for x in wrote): return False
        elif not a: (out if any(near(n, x) for x in wrote) else ask).append(n)
    if ask and (rows := roles3401(A, st, hit, next(n for n in names_ if any(near(n, h) or writer2789(n, h) for h in have)), ask)): out += [n for n in ask if writes3401(rows, n, pen3401(st, n))]
    if not out: return None
    rest = [h for h in have if not any(near(n, h) or writer2789(n, h) for n in names_)]
    return [*(next((h for h in have if near(n, h) or writer2789(n, h)), n) for n in names_ if n in out or any(near(n, h) or writer2789(n, h) for h in have)), *rest]


def want(A, S, b, hit, w, ys, st, row=''):
    """-> ({field: value}, {field: where from}); only what is proven."""
    v, src = {}, {}; ps, au = hit['pages'], hit['aud']; ga = hit['kind'] == 'ga'; l = hit.get('label') or {}; l = {**l, 'title': bare(l['title'])[0]} if l.get('title') else l  # a kept label may still have '(Dramatized)'
    def put(f, x, s):
        if x and f not in v: v[f], src[f] = x, s
    lib = "the owner's other libraries"; one = au[0] if len(au) == 1 else None
    ed = next((m[0].strip(' :,-–([)]') for t in (l.get('title'), *(q['title'] for q in ps[:1]), *(p['title'] for p in au[:1])) if (m := RE_EDITION.search(bare(t)[0]))), '')  # wherever a source of this production names it
    if ga:
        t = w['title'] if w else re.sub(r'\s*:\s*$', '', RE_LINE.sub('', RE_EDITION.sub('', l.get('title') or bare(b['title'])[0])))
        if not w and l.get('series') and (re.match(r'(?i)(?:volume|book|year|part) \w+$', t) or RE_LABEL2892.fullmatch(t)): t = f"{l['series']}: {t}"  # 'Super Powereds: Year One', 'White Sand: Volume One'
        for a in b['authors']: t = t[len(a) + 3:] if t.lower().startswith(a.lower() + ' - ') else t
        if not w: t = small(t, *(bare(p['title'])[0] for p in au), b.get('folder'), b['title'])
        if not w: t = own_writing2735(t, hit)
        if (t_ := small_of2876(S, t, *(bare(p['title'])[0] for p in au))) != t: t = t_  # F2852 ('Megalodon In Paradise'): what spelling_pass790 does later; F3398: the other libraries' title, too ('The Trouble With Fate': its e-book is put right in the same run, this answer would have stood 90 days)
        put('title', t + (f", Part {hit['part']} of {hit['of']}" if hit['part'] else ''), lib if w else 'publisher'); put('subtitle', f'{ed}, {SUB}' if ed else SUB, 'form')
        put('publisher', NAME, 'publisher')
    elif w: put('title', small_of2876(S, w['title']), lib); put('subtitle', w['sub'] if w.get('same') and not b['sub'] else '', lib); put('publisher', w['publisher'] if w.get('same') else '', lib)
    if not ga and one: put('publisher', one['publisher_name'], 'Audible')
    if not ga and one and not w:
        t_, s_, r_ = drama_of(A, S, b, one); put('title', t_, 'Audible'); put('subtitle', s_, 'Audible'); put('series', r_, 'Audible'); own_ = [a for a in b['authors'] if not nobody(a)]
        if len(x_ := no_adapter(A, b, one, own_)) < len(own_): put('authors', x_, 'Audible')
        said_ = re.search(r'(?i)dramati[sz]ed\s+adaptation', f"{one['title']} {one.get('subtitle')}")
        if said_: put('subtitle', SUB, 'Audible')
        elif 'subtitle' not in v and key(b['sub']) == key(SUB): v['subtitle'], src['subtitle'] = '', 'no source'  # F2722: GraphicAudio's mark on a drama of another house, whose product does not say so
        if 'series' not in v and (x_ := junk_rows(S, b, au)) is not None: v['series'], src['series'] = x_, 'no series'  # F2712
    if w: put('authors', w['authors'], lib)
    elif ps or ga and au:
        a_, s_ = (ps[0]['authors'], 'publisher') if ps else ([a['name'] for a in au[0]['authors'] if not nobody(a['name']) and not re.search(r'\s[-–]\s', a['name']) and not (name(a['name']) == name(au[0].get('publisher_name')) and len(au[0]['authors']) > 1 and RE_HOUSE2733.fullmatch(a['name'].strip()))], 'Audible')  # F2202: 'Graphic Audio LLC.' would stay when the publisher's page is gone; 'X - translator'
        a_ = [next((x for x in b['authors'] if name(x) != name(a) and writer2789(x, a)), a) for a in a_]  # F2789: the way the owner's library writes him, no second author
        a_ = [spelling3306(a, b['authors'], [x['name'] for p in au for x in p.get('authors') or []]) for a in a_] if ps else a_
        all_ = {name(a) for a in a_}
        if ga and comic(hit): a_ = comic_writers(A, st, b, hit, a_) or []  # F2688
        art = [False, *(name(a) in all_ and artist(A, st, a) for a in a_[1:])]
        if a_ and None not in art: put('authors', [a for a, x in zip(a_, art) if not x], s_)
    if ga and ps and (x_ := cowriters3401(A, st, hit, v.get('authors') or [a for a in b['authors'] if not nobody(a)])) is not None:
        if x_: v['authors'], src['authors'] = x_, src.get('authors') or 'publisher'
        elif x_ is False: v.pop('authors', None); src.pop('authors', None)
    if v.get('authors'): v['authors'] = one_spelling2831(v['authors'])
    both_ = ga and l.get('series') and any(key(line(x['title'])) == key(aside(l['series'])) for p in au for x in p.get('series') or [] if x.get('title'))
    if w: put('series', [{'name': s, 'sequence': q or None} for s, q in w['series']], lib)
    elif (sn := series_of(hit, b))[1]:
        n = row or next((s for s in (*(bare(x['title'])[0] for p in au for x in p.get('series') or [] if x.get('title') and not bare_row3363(bare(x['title'])[0], p, l, ps)), *(s for s, _ in b['series'])) if key(s) == key(sn[0])), sn[0]); put('series', [{'name': aside(n), 'sequence': sn[1]}], sn[2])  # row: F2195
    elif ga and (x := glued(b)): put('series', x, 'folder')
    elif both_ and (r_ := next((str(x['sequence']) for p in au for x in p.get('series') or [] if key(line(x['title'])) == key(aside(l['series'])) and re.fullmatch(r'\d+\s*-\s*\d+', str(x.get('sequence') or ''))), '')):
        if (key(aside(l['series'])), r_) not in {(key(s), q) for s, q in b['series']}: put('series', [{'name': aside(l['series']), 'sequence': r_}], 'publisher + Audible')  # F2736 (three novellas in one, 'One Size Eats All [Dramatized}' 1-3)
    elif x := range3351(hit, b):  # F3351: only this row, the others stay
        o_ = [(s, q) for s, q in b['series'] if key(line(s)) != key(x[0])]; put('series', [{'name': aside(next((line(s) for s, _ in b['series'] if key(line(s)) == key(x[0])), x[0])), 'sequence': x[1]}, *({'name': s, 'sequence': q or None} for s, q in o_)], 'Audible')
    elif both_ and key(aside(l['series'])) not in {key(s) for s, _ in b['series']}:
        put('series', [{'name': aside(l['series']), 'sequence': None}], 'publisher + Audible')  # F2544 ('The Reigateway to Another World', a story of 'Warlock Holmes'): both name the series, neither a number
    left_ = b['series'] if not ga or w or (h_ := house_rows2733(b, hit)) is None else [(x['name'], x['sequence']) for x in h_]  # the house in the file's series field goes in this very run
    # F3418: the title of this run, the one with the words in front ('Lobster Johnson: The Proteus Club', cut here and put back below, F2687), the one that stands: the file's own is no title of a book ('What Lurks Beneath [GraphicAudio]')
    if 'series' not in v and (x_ := next((r for t_ in (v.get('title'), f"{l['series']}: {l.get('title') or ''}" if l.get('series') else '', b['title']) if t_ and (r := __import__('series_places').row3418(t_, v.get('authors') or b['authors']))), None)) and (not left_ or [key(s) for s, _ in left_] == [key(x_[0])]): put('series', [{'name': x_[0], 'sequence': x_[1] or None}], 'publisher')  # F3418
    if 'series' not in v and (c_ := [(line(s), q) for s, q in b['series']]) != b['series'] and all(s for s, _ in c_) and any(re.search(r'(?i)[(\[{]\s*(?:a\s+)?(?:dramati[sz]ed|graphic\s*audio)', s) for s, _ in b['series']): put('series', [{'name': s, 'sequence': q or None} for s, q in c_], 'form')
    if ga and not w and 'series' not in v and (x_ := house_rows2733(b, hit)) is not None: v['series'], src['series'] = x_, 'no series'
    rows_ = [(x['name'], x['sequence']) for x in v['series']] if v.get('series') else b['series'] if 'series' not in v else []
    front_ = ga and not w and l.get('series') and not l.get('no') and rows_ and not any(key(aside(l['series'])) in (key(s), key(line(s))) or _ALIAS.get((a, key(s))) for s, _ in rows_ for a in makers(hit))  # F2734 ('Jughead: The Hunger Volume 1' in 'Jughead the Hunger', 'AstroNuts Mission One: The Plant Planet' in 'AstroNuts'): another row is written than the words in front
    if front_ and 'title' in v or ga and not w and l.get('series') and not both_ and 'title' in v and not v.get('series') and not any(q for _, q in b['series']):
        # F2687 ('Living with the Dead: A Zombie Bromance', 'The Mask: I Pledge Allegiance to the Mask'): the words in front are cut only for a series that is written; no source gives one here, so the title stays whole as the sources have it (both_, review: F2544 wrote the series in the first look, it stands there in the second: the title went back and forth)
        f_ = next((x for t_ in (*(q.get('title') for q in ps), *(p.get('title') for p in au), b['title'], b.get('album')) if key(x := bare(t_)[0]) == key(f"{l['series']}: {l.get('title') or ''}")), '')
        if f_: v['title'] = small_of2876(S, f_, *(bare(p['title'])[0] for p in au)) + (f", Part {hit['part']} of {hit['of']}" if hit.get('part') else '')
    c = spelled(st, no_story2785(st, hit, [x for q in ps for x in q['cast']])); c = [x for i, x in enumerate(c) if name(x) not in {name(y) for y in c[:i]}]
    if ga: put('narrators', cast(c, places3397(st, c)), 'publisher'); put('narrators', cast(spelled(st, [n for p in au for n in told(p)])), 'Audible')
    elif w and w.get('same'): put('narrators', [x for x in w['cast'] if x], lib)
    elif au and len([n for n in b['readers'] if name(n) not in ('fullcast', 'afullcast')]) < 2: put('narrators', crew3361([n['name'] for n in au[0]['narrators']], any(name(n) in ('fullcast', 'afullcast') for n in b['readers'])), 'Audible')  # also when 'Full Cast' stands alone (review)
    elif any(name(n) in ('fullcast', 'afullcast') for n in b['readers']): put('narrators', crew3361(b['readers']), 'the file')
    if one: put('asin', one['asin'], 'Audible')
    if len(ps) == 1: put('isbn', ps[0]['isbn'], 'publisher')
    elif one: put('isbn', one.get('isbn'), 'Audible')
    put('language', A.map_language(one['language'] if one else au[0]['language'] if au else 'English'), 'Audible' if au else 'publisher')
    own_ = [] if ga else genres2710(A, S, b.get('genres'), [])  # a drama of another house keeps its genres, and Audible's come to them (F2710)
    if own_ and w and poorer3051(S, own_, w['genres']): own_ = []
    if own_ and w and not any(S.genre_key(g) == 'sciencefiction' for g in w['genres']) and (g_ := next((g_ for v_ in book_votes3154(A, w) if (g_ := S.fantasy3101(own_, v_))), None)): own_ = g_  # F3154: F3101 for a drama of another house, not before its ordinary edition is rid of Science Fiction (F3101 has its guards there)
    if own_ or not ga and one and not w: put('genres', genres2710(A, S, own_, ladders(A, one), bool(hit.get('version'))) if one and not w else own_, 'kept + Audible')  # with the ordinary edition here nothing comes to them (F1986)
    au_, ps_ = parts3371(st, hit) if ga else (au, ps)  # F3371: every part of one book from the same sources
    if w and not (ga and other_kind3373(A, S, w['genres'], au_, ps_)): put('genres', own_audience3352(A, S, thin3173(A, S, w['genres'], au_), w, au_) if ga else w['genres'], lib)
    if au_ and 'genres' not in v:
        g_ = shelves3371(A, S, au_, ga, form=bool(hit.get('version') and not w)); gk = {S.genre_key(g) for g in g_}
        put('genres', g_ + [g for q in ps_[:1] for x in re.split(r'\s*,\s*', q['genre']) if (g := S.canonical_genre(x)) and g != 'Graphic Novel' and not any(S.genre_key(g).rstrip('s') == y.rstrip('s') for y in gk)], 'Audible + publisher')
    if hit.get('version') and not w and len(v.get('genres') or []) > 1: v['genres'] = [g for g in v['genres'] if g != 'Drama']  # F3374: the shop's shelf for the form, no other volume of the row is on it; alone it stays
    if ps and 'genres' not in v: put('genres', [g for x in re.split(r'\s*,\s*', ps[0]['genre']) if (g := S.canonical_genre(x)) and g != 'Graphic Novel'], 'publisher')
    formed_ = lambda g: name(S.canonical_genre(g) or g) in FORM2710
    if 'genres' not in v and b.get('genres') and (ga and any(S.canonical_genre(g) == 'Graphic Novel' for g in b['genres']) or all(map(formed_, b['genres']))):  # F2743 ('The City on the Edge of Forever': only 'Audiobook', and Audible has no category for it): the form alone is no genre
        v['genres'], src['genres'] = [g for g in b['genres'] if S.canonical_genre(g) != 'Graphic Novel' and name(g) not in FORM2710], 'no genre'  # F2733 ('Deep Roots': the publisher only says 'Comics'): the form is no genre, none is better
    if ga and v.get('genres') and (g_ := space2697(v['genres'], b.get('text') or v.get('description'))): v['genres'] = g_
    if v.get('genres') and S.modern_book((ys.get('book') or {}).get('y')) and (ga or (ys.get('book') or {}).get('sure')):   # F2541 (= F87, the four other libraries): 'Classics' only for a book first published before 2000; Audible files 'Fortress Frontier' (2013) there
        v['genres'] = [g for g in v.get('genres') or [] if S.genre_key(g) != 'classics'] or v.get('genres')
        if not v['genres']: del v['genres']
    if v.get('genres'): v['genres'] = S.main_first3174(v['genres'])
    if y := shown(ys): put('publishedYear', y, 'years')
    if not ga and len(A._plain_text(A.strip_rating_block(b['text']))) >= 100 and not (one and cut_text2713(A, b, one.get('publisher_summary'))): return v, src  # a full text of its own stays
    def glue_(t):  # F3360: the publisher's page has 'theone', the text here stands apart already
        own_ = A.strip_rating_block(b.get('text') or ''); return own_ if A.respaced3360(own_, t) else A.glued3360(t, [own_], words3360(A), ' '.join([b['title'], *(s for s, _ in b['series'])])) if str(b.get('lang') or 'English').lower() in ('en', 'english') else t
    if ps: put('description', glue_(text(A, ps[0]['text'])), 'publisher')
    if au: put('description', glue_(text(A, au[0]['publisher_summary'])), 'Audible')
    return v, src


# ---------------------------------------------------------------- the run
def bare3375(it, b, hit, e):
    """F3375: a drama without proof and without a picture is reported with the true reason, also one with GraphicAudio's mark."""
    if (it.get('media') or {}).get('coverPath'): e.pop('bare', None); return
    e['bare'] = 1; logging.warning(f"🎭 '{b['title']}': no cover, and no source to take it from: {hit.get('more') or hit['why']}")


def mine(b, m, f, last, A):
    """The value in ABS is yours: not what this step wrote last, and not what the file says (ABS reads the tags again after a change of the file)."""
    if f not in last: return False
    now = A.listing_value(f, m.get(f)) if f != 'description' else A.normalize_desc(A.strip_rating_block(m.get(f) or ''))
    if not now or now == (last[f] if f != 'description' else A.normalize_desc(last[f])): return False
    t = b['tags']; tag = {'title': (t.get('tagAlbum'), t.get('tagTitle')), 'subtitle': (t.get('tagSubtitle'),), 'publishedYear': (t.get('tagDate'),), 'publisher': (t.get('tagPublisher'),), 'description': (t.get('tagDescription'), t.get('tagComment')), 'asin': (t.get('tagASIN'),),
                          'genres': (t.get('tagGenre'),), 'narrators': (t.get('tagComposer'),), 'authors': (t.get('tagArtist'), t.get('tagAlbumArtist')), 'series': (t.get('tagGrouping'), t.get('tagSeries')), 'language': (t.get('tagLanguage'),), 'isbn': (t.get('tagIsbn'),)}.get(f, ())
    if f == 'title' and key(bare(m.get(f))[0]) in names({**b, 'title': '', 'was': ()}): return False
    return not any(x and name(A._plain_text(str(x)))[:200] == name(A._plain_text(str(now)))[:200] for x in tag)


LOCK = {'publishedYear': 'lock_year'}


def respelt2813(S, cur, hit):
    """F2813 ("Jeff Wayne's the War of the Worlds"): the product's writing when our spelling rule of before F2749 made the title here out of it (it did not know an owner's name in front of 'The': the rule over the product's title without apostrophes gives what stands here) and today's rule leaves the 'The'; else ''."""
    cur = str(cur or ''); plain_ = lambda t: re.sub("['\u2019]", '', t); tail = m[0] if (m := re.search(r', Part \d+ of \d+$', cur)) else ''; t = cur[:len(cur) - len(tail)]
    for p in [*(p.get('title') for p in hit.get('aud') or []), *(p.get('title') for p in hit.get('pages') or [])]:
        p = bare(p)[0]; now = S.small_words795(p)
        if now != t and now.lower() == t.lower() and S.small_words795(plain_(p)) == plain_(t): return now + tail
    return ''


def changes(A, b, m, locks, v, last, manual=()):
    """The fields to write: {field: new}. A value the book has and no source proves stays - but not one of another recording (asin / isbn, see run).
    F3073 ('Dark Moon', ten new imports of 2026-12-26 / 27): the importer writes 'english', every other book has 'English'; ABS shows two languages in its filter."""
    out = {}
    for f, x in v.items():
        if f in ('description', 'cover') or LOCK.get(f, 'lock_' + f) in locks or f in manual or mine(b, m, f, last, A): continue
        cur = m.get(f)
        if A.listing_value(f, cur) != A.listing_value(f, x) or f == 'language' and cur != x or f == 'title' and cur != x and (str(cur).isupper() or str(cur).lower() == str(x).lower() and __import__('abs_series').small_words795(cur) == x): out[f] = [{'name': n} for n in x] if f == 'authors' else x
    return out


def cover_of(hit):
    """The production's own picture: Audible's (up to 2400 px) of the whole book / of part 1, else the publisher's (1200 px)."""
    return next((u for u in (*(p['img'] for p in hit['aud'][:1]), *(p['img'] for p in hit['pages'][:1])) if u), '')


def load(A):
    s = A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), track=False); s = s if isinstance(s, dict) else {}
    for k, d in (('catalog', {'t': 0, 'rows': []}), ('pages', {}), ('audible', {}), ('books', {}), ('people', {}), ('wiki', {}), ('hc', {}), ('discs', {})):
        if not isinstance(s.get(k), dict): s[k] = d
    for p in s['pages'].values():  # F2550: the kept pages are read again only after REFRESH_DAYS
        if any(reader2550(x) != x for x in p.get('cast') or []): ys = [y for x in p['cast'] if (y := reader2550(x))]; p['cast'] = [y for i, y in enumerate(ys) if name(y) not in {name(o) for o in ys[:i]}]
    for e in s['audible'].values():
        for p in e.get('p') or []:
            for a in p.get('narrators') or []:
                if isinstance(a, dict) and a.get('name'): a['name'] = reader2550(a['name'])
    for e in s['books'].values():
        if (h_ := licensed2740(own_house(e.get('hit') or {}), str(([*(e.get('size') or [])] + ['', '', ''])[2]), s)) is not e.get('hit') and h_: e['hit'], e['kind'] = h_, h_['kind']  # F2720
    READERS2714.clear(); READERS2714.update(name(a['name']) for e in s['audible'].values() for p in e.get('p') or [] for a in p.get('narrators') or [] if isinstance(a, dict) and a.get('name'))
    _KNOWN3232.clear(); _KNOWN3232.update({name(x): x for xs in ([a.get('name') for e in s['audible'].values() for p in e.get('p') or [] for a in p.get('narrators') or [] if isinstance(a, dict)], *(p.get('cast') or [] for p in s['pages'].values())) for x in xs if isinstance(x, str) and 1 < len(x.split()) < 4 and all(y[0].isupper() for y in x.split())})
    _KNOWN3232.update({name(x): x for e in s['audible'].values() for p in e.get('p') or [] for a in p.get('narrators') or [] if isinstance(a, dict) and len((x := str(a.get('name') or '')).split()) > 3})  # one reader of Audible's stays one
    for e in [*s['pages'].values(), *(q for b in s['books'].values() for q in (b.get('hit') or {}).get('pages') or [])]:
        if any(len(str(x).split()) > 3 for x in e.get('cast') or []): e['cast'] = apart3232(e['cast'])  # F3232
    was_ = {u: list(p.get('cast') or []) for u, p in s['pages'].items() if any(len(str(x).split()) > 3 for x in p.get('cast') or [])}; glued3397(s)
    for q in (q for b in s['books'].values() for q in (b.get('hit') or {}).get('pages') or [] if q.get('cast') and q['cast'] in was_.values()): q['cast'] = list(s['pages'][next(u for u, c in was_.items() if c == q['cast'])]['cast'])  # F3397: the pages kept with a book
    aliases(s); return s


HAND = ('manual', 'review', 'book_page', 'series_page', 'applied:')


def written(A, k):
    """F1984: the state file is lost, or a killed run did not save: what this step wrote last on this book, from the change journal."""
    out = {}
    for f in ('title', 'subtitle', 'authors', 'series', 'narrators', 'publishedYear', 'publisher', 'asin', 'isbn', 'genres', 'language'):
        j = A.journal_last(k, f) or {}
        if j.get('source') == SRC: out[f] = A.listing_value(f, j.get('new'))
    return out


def covers(A):
    """{book: (source, url)} of the last cover written on every book of these libraries, from the change journal (one reading per run, only when a book without a state has a cover)."""
    out = {}
    try:
        for l in A.journal_lines(A.CHANGES_FILE, '"field": "cover"'):
            if not any(x in l for x in A.GRAPHIC_AUDIO_LIBRARY_IDS): continue
            try: e = json.loads(l)
            except ValueError: continue
            if isinstance(e, dict) and e.get('field') == 'cover' and not e.get('dry_run') and e.get('key'): out[e['key']] = (str(e.get('source') or ''), str(e.get('new') or ''))
    except OSError: pass
    return out


VALUES2545 = 6  # F2545: raise it when `old_values` finds more, and with every rule that reads a kept answer in another way (F3363 was in 336 without it: four books stayed as they were)
RE_VOLUME3363 = re.compile(r'(?i)(?<=\w)[,:]?\s+(?:volume|vol\.?|issue)$')


def old_values(e):
    """F2545: what F2540, F2541, F2544 decide otherwise than this step wrote it: looked at once, not when the answers are 90 days old."""
    import abs_series as S
    if e.get('kind') != 'ga' or e.get('vals') == VALUES2545 or not e.get('w'): return False
    h_ = e.get('hit') or {}; ps_, by_ = h_.get('pages') or [], str(e['w'].get('authors') or '')  # version 6: F3397, F3398, F3401 (a further name on the page, two readers in one, 'With' in a title)
    if len({name(a) for q in ps_ for a in q.get('authors') or []}) > 1 and any(name(a) not in name(by_) for q in ps_ for a in q.get('authors') or []) or any(len(x.split()) > 3 for x in str(e['w'].get('narrators') or '').split(', ')) \
            or any(re.search(r'\w (?:Of|From|With|As) \w', t) and S.small_words795(t) != t for q in [*ps_, *(h_.get('aud') or [])] if (t := bare(q.get('title'))[0])): return True
    if e.get('vals') == 5: return False
    if RE_VOLUME3363.search(str(((e.get('hit') or {}).get('label') or {}).get('series') or '')): return True  # version 5: F3363 ('X Volume', 'Ghost Volume' were kept with the answers)
    if e.get('vals') == 4: return False
    if range3351(e.get('hit') or {}): return True  # version 4: F3351
    if e.get('vals') == 3: return False
    w, l = e['w'], (e.get('hit') or {}).get('label') or {}; g = w.get('genres') or ''; g = g if isinstance(g, str) else ', '.join(map(str, g)); s = str(w.get('series') or '')
    if 'Audible' in str((e.get('src') or {}).get('genres')) and 'drama' in g.lower().split(', '): return True  # version 3: F3022
    if e.get('vals') == 2: return False
    if respelt2830(e): return True
    if e.get('vals') == 1: return False  # version 2 adds only F2830
    return 'classics' in g.lower() and S.modern_book(((e.get('years') or {}).get('book') or {}).get('y')) or bool(re.search(RE_ASIDE.pattern[:-1] + r'(?:#|$)', s)) or not s and bool(l.get('series') and any(p.get('series') for p in e['hit'].get('aud') or []))


def due(e, b, now, refresh, said=''):
    """A new book, another file, or the answers are old; a book without proof every OPEN_DAYS, and at once when the rules prove more than those it failed with (F2264: 'DRUDEN' waited two days for the version made for it)."""
    if not e or e.get('size') != b['size'] or e.get('kind') == 'none' and e.get('rules') != RULES2264 or old_values(e) or said and said != e.get('vt') and (e.get('kind') == 'none' or (e.get('hit') or {}).get('version')): return True
    return not 0 <= now - e.get('t', 0) < (refresh if e.get('kind') != 'none' else min(refresh, OPEN_DAYS)) * 86400


def names3405(A, k, it, e):
    """F3405: 'Kapitel 1' in an English drama. The production found says the language: Audible's product(s) of it, or GraphicAudio's own page (English only)."""
    h = (e or {}).get('hit') or {}; ls = {A.map_language(p.get('language') or '') for p in h.get('aud') or []}; l = ((it.get('media') or {}).get('metadata') or {}).get('language') or ''
    r = A.names3405(k, it, None, proven=h.get('kind') not in (None, 'none') and (ls == {A.map_language(l)} if ls else h.get('kind') == 'ga' and bool(h.get('pages')) and A.map_language(l) == 'English'))
    if r is None: logging.info(f"   ℹ️ '{it['media']['metadata'].get('title')}': its chapters carry the word of another language, but neither the recording nor its edition proves the language - they stay (F3405)")
    return r


def run(A, E, only_new=False, report=None, only=None):
    """The step: every book of GRAPHIC_AUDIO_LIBRARY_IDS (quick run: only those never looked at; only, F3011: exactly these keys, asked for by hand and therefore due). report: a list that gets one entry per book (preview)."""
    import abs_series as S, brake as BR, new_books as NB
    READ2262.clear(); _RATE_AWAY.clear()
    if getattr(E, 'A', None) is None: E.A = A  # quick mode (GRAPHIC_ONLY): no e-book step ran before that sets it
    libs = [l for l in A.GRAPHIC_AUDIO_LIBRARY_IDS if l not in A.LIBRARY_IDS and l not in A.EBOOK_LIBRARY_IDS]
    if not libs: return {}
    st, now, n = load(A), time.time(), {'books': 0, 'changed': 0, 'open': 0, 'later': 0}; rows, all_ = [], []
    for l in libs:
        r = A.abs_session.get(f'{A.ABS_URL}/api/libraries/{l}/items', params={'limit': 0}, timeout=120)
        if r.status_code != 200: (logging.debug if r.status_code == 404 else logging.warning)(f'🎭 GraphicAudio: library {l} not listed (HTTP {r.status_code})'); continue
        its = [i for i in r.json().get('results') or [] if not i.get('isMissing')]; here = {f"{l}_{i['id']}" for i in its}
        if its: st['books'] = {k: e for k, e in st['books'].items() if not k.startswith(l + '_') or k in here}
        all_ += [(l, i) for i in its]; NB.note(l, its)  # F2261: the self-check of new books, figures of their own
        rows += [(l, i) for i in its if (f"{l}_{i['id']}" in only if only is not None else not only_new) or only is None and (f"{l}_{i['id']}" not in st['books'] or st['books'][f"{l}_{i['id']}"].get('cr'))]
    if not rows: return n
    idx = index(E, [(l, i, True) for l in A.LIBRARY_IDS for i in E.items(l)] + [(l, i, False) for l in A.EBOOK_LIBRARY_IDS for i in E.items(l)]); bad, said, short, cov = 0, [], [], None
    note2810(st, [*((f"{l}_{i['id']}", m_.get('title'), [a['name'] for a in m_['authors']] if isinstance(m_.get('authors'), list) else E.author_list732(m_.get('authorName')), E.eb_series849(m_, l)) for l, i in all_ for m_ in [(i.get('media') or {}).get('metadata') or {}]), *((x['id'], x['title'], x['authors'], x['series']) for x in idx)])
    _WORDS3360.update(all=lambda: [*all_, *((l, i) for l in [*A.LIBRARY_IDS, *A.EBOOK_LIBRARY_IDS] for i in E.items(l))], w=None)  # the words of all libraries (review)
    names_ = lambda i: [a['name'] for a in m_['authors']] if isinstance((m_ := (i.get('media') or {}).get('metadata') or {}).get('authors'), list) else E.author_list732(m_.get('authorName')); note2831([names_(i) for _, i in all_], [x['authors'] for x in idx])
    if _PRODS['rows'] is not st['catalog']['rows']: _PRODS.update(rows=st['catalog']['rows'], p=productions(st['catalog']['rows']))
    def cat(days):
        if now - st['catalog'].get('t', 0) > days * 86400:
            c = catalog(fetch(A, SITE + 'sitemap.xml') or '')
            if len(c) < 500: raise Outage(f'sitemap with {len(c)} pages')
            st['catalog'] = {'t': int(now), 'rows': c}
    fresh = [(l, i) for l, i in rows if (x := st['books'].get(f"{l}_{i['id']}")) is None or now - x.get('t', 0) >= A.REFRESH_DAYS * 86400]; left = max(PER_RUN, len(rows)) if only is not None else PER_QUICK if only_new else PER_RUN
    try: ahead(A, st, [((i.get('media') or {}).get('metadata') or {}).get('asin') for _, i in fresh[:left]])
    except Outage as x: logging.warning(f'🎭 GraphicAudio: {x}')  # each book asks for itself
    save = lambda: None if A.DRY_RUN else A.rw_json(os.path.join(A.SCRIPT_DIR, FILE), st)
    for l, i in PU.each(rows, 'Graphic Audio', 'books'):
        k = f"{l}_{i['id']}"; e = st['books'].get(k) or {}; n['books'] += 1
        try:
            it = E.full(i['id']); b, m, tags = facts(it), it['media']['metadata'], it['media'].get('tags') or []; b['series'] = [(s_, next((o_ for k_, q1, o_ in e.get('no2810') or [] if k_ == key(s_) and q1 == q_), q_)) for s_, q_ in b['series'] if key(s_) != key(e.get('own2812'))]; b['own2812'] = e.get('own2812'); locks = S.expand_locks({t.strip() for t in tags if isinstance(t, str)})
            if 'lock_all' in locks or (A.OVERRIDES.get(k) or {}).get('ignore'): e.pop('cr', None); n['left'] = n.get('left', 0) + 1; continue  # F3031: not looked at
            said_v = str(verdict3374(A, b).get('time') or ''); d = only is not None or due(e, b, now, A.REFRESH_DAYS, said_v)
            if not d: names3405(A, k, it, e)
            if d and (bad >= 3 or left <= 0): n['later'] += 1; continue  # a source is away, or enough for one run: the rest in the next one
            left -= bool(d)
            if d and left % SAVE_EVERY == 0: save()
            if not e.get('w') and (w0 := written(A, k)): e = {**e, 'w': w0}
            first = not e.get('w')  # nothing of this step on the book: only then it counts like an import for the brake (a lost state file frees nothing)
            if d:
                b['was'] = [e['hit']['key']] if (e.get('hit') or {}).get('key') else []  # the title this step wrote is the work's, not the shop's
                try: cat(CATALOG_DAYS if e else 1); hit = find(A, b, st); bad = 0
                except Outage as x: bad += 1; n['later'] += 1; logging.warning(f"🎭 '{b['title']}': {x} - again in the next run"); continue
                same = not e.get('hit') or e['hit'].get('key') == hit.get('key')  # still the same production
                e = {'t': int(now), 'size': b['size'], 'hit': hit, 'kind': hit['kind'], **({'vt': said_v} if said_v and (hit['kind'] == 'none' or hit.get('version')) else {}), **({'rules': RULES2264} if hit['kind'] == 'none' else {'vals': VALUES2545}), 'w': e.get('w') or {}, 'cover': (e.get('cover') or '') if same else '', 'work': e.get('work') if same else None, **({f_: e[f_] for f_ in ('row', 'turn', 'lines', 'links', 'lvl') if e.get(f_)} if same else {}), **({f_: e[f_] for f_ in ('ch', 'spelt') if e.get(f_)})}
            hit = e['hit']
            if hit['kind'] == 'none' and not (said_ := hit['why'] == NONE2739 and not reading2739(A, b, st) and said2739(b)):
                n['open'] += 1; said.append(f"{b['title']} ({hit.get('more') or hit['why']})"); FRESH.extend([k] * (k not in st['books'])); st['books'][k] = e
                if e.get('ch') or __import__('chapter_ends').suspect(it['media'].get('chapters'), it['media'].get('duration')) or __import__('chapter_marks').due(it, it['media'].get('chapters') or [], float(it['media'].get('duration') or 0), None, True): chapters(A, i['id'], k, b, it, hit, e, locks, m.get('asin'), now)  # another file came: the times of the old one go; F3384; F3391
                v_, done = {}, {}; number2810(st, e, b, hit, v_, {})
                if (g75_ := no_form3375(b['genres'])) != b['genres']: v_['genres'] = g75_  # F3375: 'Audiobook' is no genre, without a proven production, too (only this word: 'Fiction' stays where nothing is proven)
                c_ = changes(A, b, m, locks, v_, e['w'], A.MANUAL_FIELDS.get(k) or {})  # F2810: the number needs no source, the title says it
                if c_ and A.abs_update(i['id'], k, b['title'], c_, m, SRC, written=done) and done:
                    n['changed'] += 1
                    for f_ in done: e['w'][f_] = A.listing_value(f_, done[f_])
                bare3375(it, b, hit, e)
                if report is not None: report.append({'id': i['id'], 'b': b, 'm': m, 'hit': hit, 'new': {}, 'src': {}, 'years': {}, 'chg': {}})
                continue
            if hit['kind'] == 'none':  # F2739: no product, but the file says whose production it is: still without proof (asked again every OPEN_DAYS), the values that need none are written
                n['open'] += 1; said.append(f"{b['title']} ({hit['why']}; the file says {NAME})"); hit = {**hit, 'pages': [], 'aud': []}
            w = here_ = work(E, b, {**hit, 'kind': 'ga', 'label': None} if hit['kind'] == 'none' else hit, idx)
            if hit['kind'] == 'none' and not w: pass
            elif w: e['work'] = w
            else: w = e.get('work')  # F1985: the ordinary edition is away (being replaced): its facts stay, else title, series and genres flip there and back
            if hit.get('short'): short.append(f"{b['title']} ({hit['why']})")
            if hit['kind'] == 'none': y = {}; v, src, b_ = want2739(A, E, S, st, b, w, idx)
            else: y = years(b, hit, w, first_year(A, st, b, hit) if not w else '', disc2782(A, st, b, hit)); v, src = want(A, S, b, hit, w, y, st, '' if w else row_name(st, k, e, idx)); b_ = b
            if v.get('genres'): v['genres'] = S.leaf3214(v['genres'], A.GENRE_MAX or 6, A.user_dropped(k, 'genres'))  # F3214
            if v.get('series'): v['series'] = [{**x, 'name': with_the2910(x['name'], hit, {name(a) for a in b['authors']}, idx)} for x in v['series']]  # F2910
            number2810(st, e, b, hit, v, src); e['years'], e['src'] = y, src
            m71_ = [{'category_ladders': p.get('category_ladders') or []} for p in parts3371(st, hit)[0]] if hit.get('part') else []  # F3371: for the e-book of this work (F3352)
            if len(m71_) > 1: e['parts71'] = m71_
            else: e.pop('parts71', None)
            e.pop('own_g', None); e.pop('own73', None)
            if hit['kind'] in ('ga', 'other') and (not w or hit['kind'] == 'ga' and src.get('genres') == 'Audible + publisher') and v.get('genres') and src.get('genres') != 'no genre':  # F2832, F3171: its own ones are kept, the row's are written
                e['own_g'] = list(v['genres'])
                if w: e['own73'] = 1  # F3373: with an ordinary edition, but genres of its own
                if e.get('lvl'): v['genres'] = list(e['lvl'])
            if src.get('genres') == 'no genre' and not v['genres'] and hit['kind'] != 'none':  # F2738: an empty list only when Hardcover has none either; no answer: what stands there stays, and it is asked in the next run
                if g_ := hc_genres2738(A, E, S, st, b, hit): v['genres'], src['genres'] = g_, 'Hardcover'
                elif g_ is None: del v['genres'], src['genres']
            if v.get('genres') and not (g_ := kept3231(A, S, k, v['genres'])): del v['genres']  # F3231
            elif v.get('genres'): v['genres'] = g_
            new = changes(A, b, m, locks, v, e['w'], A.MANUAL_FIELDS.get(k) or {})
            if not e.get('spelt') and 'title' not in new and 'title' in e['w'] and 'lock_title' not in locks and 'title' not in (A.MANUAL_FIELDS.get(k) or {}) and not mine(b, m, 'title', e['w'], A) and (t_ := respelt2813(S, m.get('title'), hit)): new['title'] = t_  # F2813
            if hit['kind'] == 'ga':  # values of another recording: the ordinary edition's ASIN / ISBN on a file of several parts
                for f in ('asin', 'isbn'):
                    if m.get(f) and f not in v and 'lock_' + f not in locks and not mine(b, m, f, e['w'], A): new[f] = ''
            if 'lock_description' not in locks and 'description' not in (A.MANUAL_FIELDS.get(k) or {}):
                own = '' if not v.get('description') or mine(b, m, 'description', e['w'], A) else v['description']; ra = rating(hit['aud']); fresh_, old = lines2343(A, E, st, b_, hit, here_, w, e, {s: x for s, x in A.parse_rating_block(m.get('description')).items() if s != 'Audible'}, ra); body = own or A.strip_rating_block(m.get('description') or '')
                if ra or own or fresh_ or old:
                    t = A.build_description(body, {**({'Audible': ra} if ra else {}), **fresh_}, old)  # the lines of Goodreads and Hardcover are about the work: they stay (F2343: the ordinary edition's)
                    if A.normalize_desc(t) != A.normalize_desc(m.get('description') or '') and not A.undone_before(k, 'description', t): new['description'] = t
            if first: BR.RUN.added.setdefault(k, now)  # its first look counts like an import: the brake is for later waves
            done = {}
            if v.get('genres') and 'genres' not in new and 'lock_genres' not in locks and 'genres' not in (A.MANUAL_FIELDS.get(k) or {}) and not mine(b, m, 'genres', e['w'], A) and S.main_first3174(m.get('genres') or []) != (m.get('genres') or []) \
                    and A.listing_value('genres', m.get('genres')) == A.listing_value('genres', v['genres']) and list(v['genres']) != list(m.get('genres') or []): new['genres'] = v['genres']  # F3174: only the order
            if new and A.abs_update(i['id'], k, b['title'], new, m, SRC, written=done) and done: n['changed'] += 1
            if 'title' not in new or 'title' in done or A.DRY_RUN: e['spelt'] = 1  # F2813: looked at once; what could not be written is tried again
            for f in done: e['w'][f] = A.listing_value(f, done[f]) if f != 'description' else A.normalize_desc(A.strip_rating_block(done[f] or ''))
            relinked2701(A, E, i, k, b, m, v, new, locks, e, now)
            for f, x in v.items():  # right already: known as this step's value from now on
                if f not in e['w'] and f != 'description' and A.listing_value(f, m.get(f)) == A.listing_value(f, x): e['w'][f] = A.listing_value(f, x)
            if d and not e['cover'] and it['media'].get('coverPath'):
                if cov is None: cov = covers(A)
                src_, u_ = cov.get(k, ('', ''))
                if src_ == SRC or src_.startswith(HAND): e['cover'] = u_ or 'yours'
            cr = None if d or not e.get('cr') else cover_again(A, k, e['cr'], it['media'].get('coverPath') or '', now)
            if e.get('cr') and not d and cr is None:
                o_, p_ = e.pop('cr'), it['media'].get('coverPath') or ''
                if isinstance(o_, dict) and o_.get('replace') and p_ and o_.get('cover') != p_: e['cover'] = 'yours'  # another cover since: it stays, also at the next look
            cv = put_cover(A, E, i['id'], k, b, it, hit, e, locks, bool(new.get('asin') == '' or new.get('isbn') == '')) if d or cr else ''
            if hit['kind'] == 'none': bare3375(it, b, hit, e)
            FRESH.extend([k] * (k not in st['books'])); st['books'][k] = e
            ch = chapters(A, i['id'], k, b, it, hit, e, locks, done.get('asin', m.get('asin')), now)
            if report is not None: report.append({'id': i['id'], 'b': b, 'm': m, 'hit': hit, 'new': v, 'src': src, 'years': e['years'], 'chg': new, 'done': done, 'cover': cv, 'w': bool(w), 'ch': ch})
        except Exception as x: logging.warning(f"🎭 '{((i.get('media') or {}).get('metadata') or {}).get('title')}': not processed ({type(x).__name__}: {x})")  # one book never stops the others
    if short: logging.warning(f"🎭 GraphicAudio: {len(short)} files are shorter than the production, a part may be missing: {'; '.join(short[:20])}")
    n['changed'] += rows_follow(A, E, S, st, libs, idx, only) + genres_follow2832(A, E, S, st, libs, only)
    if not A.DRY_RUN: open2263(A, st, now)
    st['audible'] = {q: x for q, x in st['audible'].items() if now - x['t'] < 2 * max(A.REFRESH_DAYS, 30) * 86400}
    save()
    logging.info(f"🎭 GraphicAudio: {n['books']} books, {n['changed']} changed, {n['open']} without proof, {n['later']} later (source away, or more than one run takes)" + (f": {'; '.join(said[:20])}" if said else ''))
    return n


COVER_TRIES = 8  # F2260: as for the audiobooks: a replacement ends then or after a day, a book without any cover is tried once a day


def cover_again(A, k, cr, path, now):
    """F2260: is the failed download of this book tried again? None = it is over: you set another cover since, you undid it, or a replacement failed for too long."""
    try: age = now - datetime.datetime.fromisoformat(cr['ts']).timestamp(); n = int(cr['n'])
    except (KeyError, TypeError, ValueError): return None
    if cr.get('cover') != path or A.cover_undone(k) or cr.get('replace') and (n >= COVER_TRIES or age > 86400): return None
    return n < COVER_TRIES or age >= 86400


def cover_failed(A, k, e, path, now, pic=''):
    """A picture could not be loaded, or ABS did not take it: noted in the form the web UI reads (`_cover_retry_due`). Not in a test run, not when the brake held it."""
    import brake as BR
    if A.DRY_RUN or BR.held(k, SRC): return ''
    e['cr'] = {'n': int((e.get('cr') or {}).get('n') or 0) + 1, 'ts': datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat(timespec='seconds'), 'replace': bool(path), 'cover': path, **({'pic': pic} if pic else {})}; return ''


REPORT2263 = 'graphic_open.json'


def open2263(A, st, now):
    """F2263: the productions without proof and those too short, in a file for the reports: {key: {title, kind 'unproven' / 'short', why, item_id, path, asin, min, audible_min, since}}. No review list (nobody reads it) and no order: 'without proof' proves nothing
    about the file, and too short files the chain finds and orders by itself. An entry goes by itself: proven, another file, the book is gone, or the chain has read the whole text of this very file."""
    p = os.path.join(A.SCRIPT_DIR, REPORT2263); old = A.rw_json(p, track=False); old = old if isinstance(old, dict) else {}; out = {}
    for k, e in st['books'].items():
        h, (sec, _, path) = e.get('hit') or {}, (e.get('size') or [0, 0, ''])
        kind = 'unproven' if h.get('kind') == 'none' else 'short' if h.get('short') and sum(x.get('runtime_length_min') or 0 for x in h.get('aud') or []) * 60 > sec + 300 else ''
        if not kind: continue
        aud = sum(x.get('runtime_length_min') or 0 for x in h.get('aud') or [])
        if kind == 'short' and A.settled1360(k, sec, round(aud - sec / 60)): continue
        o = old.get(k) or {}; out[k] = {'title': path.split('/')[-1], 'kind': kind, 'why': h.get('more') or h.get('why') or '', **({'no_cover': True} if e.get('bare') else {}), 'item_id': k.split('_', 1)[-1], 'path': path, 'asin': h['aud'][0]['asin'] if len(h.get('aud') or []) == 1 else '',
                                        'min': round(sec / 60), 'audible_min': aud, 'since': o['since'] if o.get('kind') == kind and o.get('since') else time.strftime('%Y-%m-%d', time.localtime(now))}
    for u, x in glued3397(st):  # F3397
        k = 'reader ' + u + ' ' + x; out[k] = {'title': f"{st['pages'][u].get('title')}: '{x}'", 'kind': 'reader', 'item_id': '', 'path': '', 'why': "two readers or a reader and a role in one name of the publisher's list", 'since': (old.get(k) or {}).get('since') or time.strftime('%Y-%m-%d', time.localtime(now))}
    if out != old: A.rw_json(p, out)
    for t, ks in (('new', out.keys() - old.keys()), ('settled', old.keys() - out.keys())):
        if ks: logging.info(f"🎭 GraphicAudio report ({REPORT2263}), {t}: " + '; '.join(f"{(out.get(k) or old[k]).get('title')} ({(out.get(k) or old[k]).get('kind')})" for k in sorted(ks)[:20]))


def put_cover(A, E, iid, k, b, it, hit, e, locks, foreign=False):
    """The production's own square cover, when the present one is missing, not square, small, or another picture. -> why, or ''. F2260: a failed download leaves e['cr']."""
    url = cover_of(hit)
    if not url or 'lock_cover' in locks or 'cover' in (A.MANUAL_FIELDS.get(k) or {}) or A.cover_undone(k): e.pop('cr', None); return ''
    pic = ''; path = it['media'].get('coverPath') or ''; has = bool(path); why = 'no cover'; failed = lambda: cover_failed(A, k, e, path, time.time(), pic)
    if has and HC2620.chosen(A, k): e.pop('cr', None); return ''  # F2620: you put it into ABS yourself, or chose it in the web UI
    if has and hit.get('version'): e.pop('cr', None); return ''  # F3374: the picture of the other version only where there is none
    if has and e.get('cover'): return ''  # F1977: looked at once - what stands there now is ours or yours
    if has:
        r = A.abs_session.get(f'{A.ABS_URL}/api/items/{iid}/cover', params={'raw': 1}, timeout=60)
        if r.status_code not in (200, 404): return failed()
        pic = hashlib.md5(r.content).hexdigest() if r.status_code == 200 else ''
        if pic and (e.get('cr') or {}).get('pic', pic) != pic: e.pop('cr'); e['cover'] = 'yours'; return ''  # ABS keeps the path when you put another picture there
        why = judge(E, r.content, url, A, len(hit['aud'] or hit['pages']) > 1 and not foreign, it['media'].get('metadata') or {}) if r.status_code == 200 else 'no cover'
    if why is None: return failed()
    if why is False: e.pop('cr', None); return ''
    if why and not A.abs_set_cover(iid, k, b['title'], url, SRC, replace=has): return failed()
    e.pop('cr', None); e['cover'] = url; return why


NIGHT2262 = 10  # audio files read for one run (about 2 min each); the rest in the next night
READ2262 = []  # the books whose audio this run has read
READS2262 = 3  # nights a file that cannot be read is tried
CH_MARK, CH_MIN = 3 * 3600, 3  # marks further apart on average are parts of a download (as abs_ratings.chapters_poor); a list of less than three real chapters is no gain


def file_marks(it, dur, name_):
    """The chapters as the files themselves give them (what ABS shows after a scan): their own marks, else one per file; one file without marks = one chapter for the whole book."""
    out, off = [], 0.0
    for f in sorted((x for x in it['media'].get('audioFiles') or [] if not x.get('exclude')), key=lambda x: x.get('index') or 0):
        t = (f.get('metaTags') or {}).get('tagTitle') or os.path.splitext(str((f.get('metadata') or {}).get('filename') or ''))[0]
        out += [(off + float(c.get('start') or 0), c.get('title') or '') for c in f.get('chapters') or []] or [(off, t)]; off += float(f.get('duration') or 0)
    if len(out) < 2 or out[-1][0] >= dur or any(y[0] <= x[0] for x, y in zip(out, out[1:])): out = [(0.0, name_)]
    return [{'id': i, 'start': round(s, 3), 'end': round(out[i + 1][0] if i + 1 < len(out) else dur, 3), 'title': t or f'Chapter {i + 1}'} for i, (s, t) in enumerate(out)]


def marks3391(A, iid, k, b, it, old, dur, c, size, e, one, now):
    """F3391 / F3394 ('Dawnshard': 4 of the 6 chapters its file has, 42 min without one; 'Forget This Ever Happened': 65 min): ABS keeps the list of the file before when one is replaced under the same id, no journal of ours says so. The marks inside the file and the pauses
    decide (chapter_marks), at night, once per file. -> why when a list was written, '' when ABS did not take it, None = nothing here, the rest decides."""
    import chapter_audio as CA, chapter_marks as CM
    if c.get('m') == size or not CM.due(it, old, dur, None, True) or len(READ2262) >= NIGHT2262 or not A.CHAPTER_AUDIO or A.DRY_RUN or CA.CACHE_ONLY or not CA.audio_window_open() or not CA.available(): return None
    READ2262.append(k); sil = CA.book_silences(it, A.SILENCE_CACHE_DIR)
    if sil is None: return None
    aud = A.audible_chapters(one['asin'], one['host'].replace('api.', 'www.')) if one else None; new, why = CM.decide(it, old, dur, aud, sil, b['title'], 'English'); done = A.abs_set_chapters(iid, k, b['title'], new, old, SRC) if new else None
    if done is False: return ''
    e['ch'] = {**c, 'm': size, **({'t': int(now), 'seen': size, 'size': size, 'asin': one.get('asin', ''), 'n': len(((aud or [None])[0]) or []), 'why': why, 'audio': size} if done else {})}
    if not done: c['m'] = size; return None
    logging.info(f"📑 '{b['title']}': {len(new)} chapters (before: {len(old)}; {why})"); return why


def chapters(A, iid, k, b, it, hit, e, locks, asin, now):
    """F2250: Audible's chapters of the proven production, when the file has none, one, or only marks hours apart. In ABS only, never the file. -> why, or ''
    match_chapters decides, but its loose rule (length within 60 s: the list as listed, laid on the file's pauses at night) does not count here: no night step sees this library, 'The Desert Prince' (-35 s) would get every mark 28 s late.
    Written once per file (e['ch']['size']): what stands there afterwards is ours or yours, also when you removed it. Marks the file does not have are yours. A replaced file for which nothing fits gets its own marks (`own`: only a stopgap, Audible's may still come):
    the times of the old one are wrong for it."""
    import chapter_audio as CA
    one = hit['aud'][0] if len(hit.get('aud') or []) == 1 and hit['aud'][0]['asin'] else {}; old = it['media'].get('chapters') or []; dur = float(it['media'].get('duration') or 0); c = e.get('ch') or {}; size = b['size'][:2]
    if not A.MATCH_CHAPTERS or not dur or 'lock_chapters' in locks or 'chapters' in (A.MANUAL_FIELDS.get(k) or {}) or CA.duplicate_audio(it): return ''
    if (asin or one.get('asin')) != one.get('asin'): one = {}
    if (new_ := A.chapter_ends3384(iid, k, b['title'], it, one.get('asin'), str(one.get('host') or 'api.audible.com').replace('api.', 'www.'))): old = it['media']['chapters'] = new_
    j = A.journal_last(k, 'chapters') or {}
    if A.chapter_source1251(k) == 'chapter_ends': j = {}  # F3384: only what lay behind the end went, that is no list of ours
    ours = A.same_chapters(j.get('new'), old, tol=1.0)
    swapped = c['size'] != size if c.get('size') else abs(float(((j.get('new') or [{}])[-1]).get('end') or dur) - dur) > 2  # (without a state: our list ends where the old file did)
    if j and (j.get('source') != SRC or not swapped and not (ours and c.get('own') == size)): return ''
    if (w_ := marks3391(A, iid, k, b, it, old, dur, c, size, e, one, now)) is not None: return w_
    stale = bool(j) and ours  # the file was replaced, ABS still has the times of the old one
    if not one and not stale: return ''
    if not stale and len(old) > 1 and (dur / len(old) <= CH_MARK or any(min(abs(float(x.get('start') or 0) - y['start']) for y in file_marks(it, dur, '')) > 2 for x in old)): return ''
    night = c.get('audio') != size and len(READ2262) < NIGHT2262 and A.CHAPTER_AUDIO and not A.DRY_RUN and not CA.CACHE_ONLY and CA.audio_window_open() and CA.available()
    if c.get('seen') == size and c.get('asin') == one.get('asin', '') and 0 <= now - c['t'] < (A.REFRESH_DAYS if c.get('n') else OPEN_DAYS) * 86400 and not (night and c.get('wait')): return ''
    aud = A.audible_chapters(one['asin'], one['host'].replace('api.', 'www.')) if one else None; real = [x for x in aud[0] if not A.RE_CHAPTER_EXTRA.search(x[2])] if aud else []
    enough = len(real) >= max(CH_MIN, 0 if stale else 2 * len(old)); new, why = A.match_chapters([] if stale else old, dur, aud) if enough else (None, f'Audible has {len(real)}'); audio, bad = c.get('audio'), c.get('bad', 0) if c.get('seen') == size else 0
    if new and 'length within' in why: new, why = None, why + ', not exact enough without the pauses'
    if enough and not new and night:  # F2262: refused for its length: the pauses of the file, at night, once per file, only with chapter_audio's own proof (no list 'as listed')
        READ2262.append(k); sil = CA.book_silences(it, A.SILENCE_CACHE_DIR)
        if sil is not None: audio = size; new, w2 = CA.decide([] if stale else old, dur, aud, sil); why = f'{why}; pauses: {w2}'
        elif CA.audio_files(it):  # the file is there but cannot be read: three nights, then no more
            bad += 1; why += '; the pauses could not be read'
            if bad >= READS2262: audio = size
        if new and old and A.same_chapters(new, old): new = None
    elif enough and not new and audio == size: why += '; pauses read before'
    done = A.abs_set_chapters(iid, k, b['title'], new, old, SRC) if new else None
    if done is False: return ''  # ABS did not take it: again in the next run
    n_, own = len(new or []), c.get('own') if stale and not swapped else None
    if stale and swapped and not done:
        mk = file_marks(it, dur, b['title']); n_, poor = len(mk), len(mk) < 2 or dur / len(mk) > CH_MARK
        done = A.abs_set_chapters(iid, k, b['title'], mk, old, SRC); why += '; the times of the replaced file went'
        if done is False: return ''
        own = size if poor else None
    elif done: own = None
    wait = enough and not new and audio != size and (not done or own)
    e['ch'] = {**({'m': size} if c.get('m') == size else {}), 't': int(now), 'seen': size, 'size': size if done else c.get('size'), 'asin': one.get('asin', ''), 'n': len(real), 'why': why, **({'audio': audio} if audio else {}), **({'wait': 1} if wait else {}), **({'own': own} if own else {}), **({'bad': bad} if bad else {})}
    logging.info(f"📑 '{b['title']}': " + (f"{n_} chapters from {'Audible' if new else 'the file itself'} (before: {len(old)}; {why})" if done else f'no chapters from Audible ({why})')); return why if done else ''


def judge(E, data, url, A, parts=False, book=None):
    """Why the cover in ABS goes: '' = it stays, None = the new one could not be loaded, False = the new one is no good (F2260: not asked for again). parts: the file holds all parts, but the shop's picture says '1 of 2' - a large square cover of yours is better, unless the book carried the
    ASIN of another recording ('Super Powereds: Year Four', 'Read by Kyle McCarley')."""
    im = E._img750(data)
    if im is None: return 'unreadable'
    w, h = im.size
    try: r = paced(A, url)
    except A.requests.RequestException: return None
    if r.status_code != 200 or (new := E._img750(r.content)) is None: return None
    if abs(new.size[0] - new.size[1]) > 0.03 * max(new.size) or min(new.size) < 500: return False
    if abs(w - h) > 0.03 * max(w, h): return f'not square ({w}x{h})'
    if book is not None and E.corner_worse3553(data, r.content, book): return ''  # F3553
    if min(w, h) < 800 and min(new.size) > 1.2 * min(w, h): return f'small ({w}x{h})'
    return '' if parts or E.same_picture763(data, r.content, 70) else 'another picture'
