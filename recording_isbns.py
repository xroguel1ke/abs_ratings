"""F2310 (reading of 300 books, 2026-12-26: 'Circe', 'The Blood Mirror', 'Library of Souls' ... with the number of the CD): is this ISBN the one of a recording? Hardcover is no witness for it - it files the CDs of Hachette
Audio, Blackstone and Recorded Books as prints ('Orbit', format 1). Proofs, the cheapest first:
  1. a block of numbers only recordings have (ebook_meta.RE_ISBN_REC1165, the 978 part of RE_ISBN_REC832);
  2. the number is the ASIN of an audiobook here (Audible's older products are called by their ISBN-10: 1490656243 'Age of Legend'; checked 2026-12-26: Audible names the same number for 43 of 43);
  3. Audible names it as the ISBN of the twin's product (178 more e-books) - asked for 50 products at once, the answer is kept in audible_isbns.json;
  4. a number of Blackstone, which presses the CDs of Tantor, Recorded Books, HarperAudio ..., on an e-book of another house (Quirk Books, J-Novel Club, HarperCollins) that Hardcover does not know.
F2311: the number of the play ('Black Coffee' with Samuel French's acting edition, 'The Grapes of Wrath' with that of the Dramatists Play Service) or of a book we know it from (OTHERS) is not the book's either.
A number Hardcover knows as an e-book stays against 3: a small publisher can give one number to everything ('Blood of Liscor')."""
import os
import re
import time

RE_BLACKSTONE = re.compile(r'978(?:1094|1504[67]|1538[45]|1982[56]|1799[789]|1664[2-9]|1665[01])|979(?:8200|8212|887469|88747|88748)')  # its prints and the e-books of Aethon are numbered here too: no proof alone
RE_OWN = re.compile(r'(?i)blackstone|aethon')
RE_SCRIPT = re.compile(r'978(?:0573|08222)')  # Samuel French, Dramatists Play Service
RE_SCRIPT_PUB = re.compile(r'(?i)dramatists play|samuel french|concord theatricals')
RE_ACTS = re.compile(r'(?i)\b(?:play|drama|comedy|tragedy|farce|thriller|mystery) in (?:one|two|three|four|five|\d) acts?\b')
RE_STAGE = re.compile(r'(?i)\b(?:plays?|drama|dramas|theat(?:er|re)|screenplays?)\b')
OTHERS = {'9780786013029': ('Journey of the Mountain Man', None), '9780787118457': ('the cassette', None), '9780787120948': ('the cassette', None), '9780787112851': ('the cassette', None),  # Open Library, 2026-12-26: Hardcover lists them at 'Make Me King' and 'Quitters, Inc.'
          '9781592402779': ("'Digging for the Truth' by Josh Bernstein", None), '9781467976893': ("'Chrysalis - the Awakening' by M. Lacy", None),  # F2456: 'War of the Noobs', 'The Antventure Begins'
          '9780261102224': ('The Book of Lost Tales 1', r'(?i)\b(?:part|book|vol\w*)?\.? ?(?:one|1|I)\b')}
AGAIN = 90 * 86400  # Audible without a number for a product: asked again after this
_KEPT = {'path': None, 'd': {}}  # asin -> [number or '', when]
_ASINS = {'of': None, 's': set()}


def kept(A):
    p = os.path.join(A.SCRIPT_DIR, 'audible_isbns.json')
    if _KEPT['path'] != p: _KEPT.update(path=p, d={k: v for k, v in (A.rw_json(p) or {}).items() if isinstance(v, list) and len(v) == 2})
    return _KEPT['d']


def answered(A, asin): v = kept(A).get(str(asin or '').upper()); return bool(v and (v[0] or time.time() - v[1] < AGAIN))


def ask(A, asins, lang=None, most=20):
    """Audible's own numbers of these products, 50 per request; a German book at audible.de, what it does not have at .com and the other way round. Nothing goes out in a replay."""
    if A.recorder.REPLAY_DIR or A.recorder.RECORD_DIR: return
    todo = [a for a in dict.fromkeys(str(x or '').upper() for x in asins) if re.fullmatch(r'[A-Z0-9]{10}', a) and not answered(A, a)][:50 * most]; new = {}
    for host in (h := ['api.audible.com', 'api.audible.de'])[::-1 if lang == 'German' else 1]:
        left = [a for a in todo if not new.get(a)]
        for n in range(0, len(left), 50):
            A.throttle('audible_api', host)
            try:
                r = A.requests.get(f'https://{host}/1.0/catalog/products', params={'asins': ','.join(left[n:n + 50]), 'response_groups': 'product_details'}, headers={'User-Agent': A.FIXED_USER_AGENT, 'Accept': 'application/json'}, timeout=30)
                got = r.json().get('products') if r.status_code == 200 else None
            except (A.requests.RequestException, ValueError): got = None
            if got is None: todo = [a for a in todo if a not in left[n:n + 50] or new.get(a)]; continue  # no answer is no 'has none'
            for p in got:
                if isinstance(p, dict) and p.get('isbn'): new[str(p.get('asin')).upper()] = A.normalize_isbn(p['isbn']) or ''
    if todo:
        d = kept(A); d.update({a: [new.get(a, ''), int(time.time())] for a in todo})
        if not A.DRY_RUN: A.rw_json(_KEPT['path'], d)


def asin_numbers(E):
    """The numbers our audiobooks have as their ASIN."""
    by = E._AUDIO_BY750
    if _ASINS['of'] != (id(by), len(by)):
        m = lambda v: ((v[1].get('media') or {}).get('metadata') or {}).get('asin') if isinstance(v, tuple) and len(v) == 2 and isinstance(v[1], dict) else None
        _ASINS.update(of=(id(by), len(by)), s={E.isbn13_755(a) for k, v in by.items() if k[0] == '__folder__' and re.fullmatch(r'\d{9}[\dX]', a := str(m(v) or ''))} - {None})
    return _ASINS['s']


def stage(m):
    """The book is a play itself."""
    return bool(RE_STAGE.search(' | '.join([*map(str, (m or {}).get('genres') or []), str((m or {}).get('title') or '')])))


def other(i13, m):
    """F2311: whose number it is when it is surely not this book's, or ''. m: title and genres."""
    if (o := OTHERS.get(i13 or '')) and not (o[1] and re.search(o[1], str((m or {}).get('title') or ''))): return o[0]
    return 'the script of the play' if i13 and RE_SCRIPT.match(i13) and not stage(m) else ''


# F2456 (live sample 2, 2026-12-26: 'War of the Noobs' with the number of 'Digging for the Truth' by Josh Bernstein, written over a good one): Hardcover's editions WITHOUT a publisher are typed in by hand; of 289 such numbers here Open Library knew
# 107, two of them as another author's other book. Open Library is asked before one is taken (50 numbers per request), and once for each in the stock; the answer is kept for good, 'not known' for AGAIN.
OWNERS = 'isbn_owners2456.json'  # number -> [title, [authors], when, publisher (since F2634)]
# F2634 (live sample 3): the number of an edition nobody reads as this e-book. Large print and cassettes (Thorndike, Large Print Press, Books on Tape), the book club's own print (0-7394), another language ('Atonement' with a Chinese number, 'Tigana' with a
# Polish one; German numbers: ebook_meta.other_market830) - not where an English house abroad printed it -, and a retelling or a study guide of the book ('Classic Starts: The Wind in the Willows').
RE_LARGE = re.compile(r'978(?:07366|07862|14104|159413|07394)')
RE_ABROAD = re.compile(r'978(?:2|4|7|80|83|84|85|86|87|88|90|91|94)|9791')
RE_ENGLISH_ABROAD = re.compile(r'(?i)magic dome|\bbrill\b|elsevier|springer|kluwer|benjamins|amsterdam university')
RE_RETOLD = re.compile(r"(?i)\bclassic starts\b|\bgreat illustrated classics\b|\boxford bookworms\b|\bpenguin readers\b|\bsparknotes\b|\bcliffs ?notes\b|\byork notes\b|\bstudy guide\b|\bliterature guide\b")
# F3071 (level check 2026-12-27): numbers of the comic of the same name on nine light novels ('Spice and Wolf, Vol. 14' with that of 'Spice and Wolf, Vol. 14 (manga)') and of another volume ('Mother of Learning Arc 2' with that of 'ARC 1').
RE_COMIC3071 = re.compile(r'(?i)\bmanga\b|\bgraphic novel\b|(?:^|[.:,(\[-]\s*)comics?\W*$')
_OWN = {'path': None, 'd': {}}
_LOCK3368 = __import__('threading').RLock()


def no_house(e): return not str(((e or {}).get('publisher') or {}).get('name') or '').strip()


def owners(A):
    p = os.path.join(A.SCRIPT_DIR, OWNERS)
    if _OWN['path'] != p: _OWN.update(path=p, d={k: v for k, v in (A.rw_json(p) or {}).items() if isinstance(v, list) and len(v) in (3, 4)})
    return _OWN['d']


def owner_known(A, i13): v = owners(A).get(i13 or ''); return bool(v and (v[0] or time.time() - v[2] < AGAIN))


def ask_owners(A, E, numbers, most=8):
    """Open Library's title and authors of these numbers. -> False when one was not answered. Nothing goes out in a replay. One thread at a time (F3368: the books are worked on side by side); who goes through all cards takes a list of them first."""
    with _LOCK3368: return ask_owners_(A, E, numbers, most)


def ask_owners_(A, E, numbers, most):
    todo = [n for n in dict.fromkeys(numbers) if n and not owner_known(A, n)]; new, ok = {}, True
    if todo and (A.recorder.REPLAY_DIR or A.recorder.RECORD_DIR): return False
    for i in range(0, len(todo), 50):
        if i >= 50 * most: ok = False; break
        part = todo[i:i + 50]; done, r = E._ask853(E.OL_BASE + '/api/books', {'bibkeys': ','.join(f'ISBN:{n}' for n in part), 'format': 'json', 'jscmd': 'data'}, E._OL734, E.OL_GAP, E.OL_PER_RUN)
        try: got = r.json() if done and r is not None else None
        except ValueError: got = None
        if not isinstance(got, dict) or got.get('error'): ok = False; break   # F3335: a message of the server is no 'does not know'
        for n in part:
            b = got.get(f'ISBN:{n}') or {}; new[n] = [str(b.get('title') or ''), [str(a.get('name') or '') for a in b.get('authors') or [] if isinstance(a, dict)], int(time.time()), str(next((p.get('name') for p in b.get('publishers') or [] if isinstance(p, dict) and p.get('name')), ''))]; new[n][0] += f": {b['subtitle']}" if b.get('subtitle') and RE_RETOLD.search(str(b['subtitle'])) and not RE_RETOLD.search(new[n][0]) else ''
    if new:
        d = owners(A); d.update(new)
        if not A.DRY_RUN: A.rw_json(_OWN['path'], d)
    return ok


def stranger(A, E, i13, m):
    """F2456: whose number it is when Open Library names another book by other people, or ''. One name (three letters and more) in common, or a title that fits, and it stays."""
    v = owners(A).get(i13 or ''); m = m or {}
    if not v or not v[0] or not v[1] or not m.get('title'): return ''
    ours = [a.get('name') if isinstance(a, dict) else a for a in m.get('authors') or ()] or str(m.get('authorName') or '').split(','); w = lambda names: {x for n in names for x in E.fold(str(n or '')).split() if len(x) > 2 and x.isascii()}  # a name in another script cannot be compared; the same first name is no common name ('Mark Arrows', 'Mark Lawrence')
    first = lambda names: {y[0] for n in names if len(y := E.fold(str(n or '')).split()) > 1}
    one = lambda names: {re.sub(r'\W', '', E.fold(str(n or ''))) for n in names}  # 'KamikazePotato', 'pirate aba'
    if not w(ours) or not w(v[1]) or (w(ours) & w(v[1])) - (first(v[1]) & first(ours)) or one(ours) & one(v[1]) or not all(re.search('[A-Za-z]', str(x)) for x in v[1]) or not E.other_title761(v[0], m['title']): return ''
    # F2634: asked for every number now, so a wrong card of Open Library counts, too: its 'author' is our publisher ('Treadle' by Random House Worlds), or our book's own kept edition is the e-book of a named house or has the number from another house than that card ('Endymion', 'Assorted Coloring Books')
    pub = w([m.get('publisher')]) - {'books', 'press', 'publishing', 'group', 'the', 'and', 'house'}
    if pub & w(v[1]) or any(e.get('reading_format_id') == 4 and not no_house(e) and e.get('title') and not E.other_title761(e['title'], m['title']) for _, e in numbers(A, E).get(i13, ())) or len(v) > 3 and v[3] and same_house(A, E, i13, m, v[3]) is False: return ''
    return '' if contradicts3366(A, E, i13) else f"'{v[0]}' by {v[1][0]}"


_PAGES = {'own': {}, 'read': {}, 'seen': set(), 'kinds': {}, 'np': {}, 'npk': {}}  # npk: np with the way the page names each; kinds: book -> {number: {how the page calls it}}, np: book -> [houses the page names] (review of F2636); F2532: number -> [the book whose file prints it as its own]; book -> the numbers its file names


def book2532(E, m): m = m or {}; a = m.get('authors'); return E.fold(m.get("title")), E.fold((a[0].get('name') if isinstance(a[0], dict) else a[0]) if a else str(m.get('authorName') or '').split(',')[0])


_KEYS3270 = [s for w in (1, 2) for n in [[str(i).zfill(w) for i in range(0, 61)]] for s in (''.join(n), ''.join(n[1:]), ''.join(reversed(n)))] + ['1234567890', '0987654321', '1357910864200', '13579111315171920181614121086420', '0135798642', '2468109753100']


def key3270(x):
    """F3270: a printer's key is no ISBN: '10 9 8 7 6 5 4 3 2' was read as 1098765432 in 107 books, '20 19 18 17 16', '05 06 07 08 09' in others."""
    return len(d := re.sub(r'\D', '', str(x or ''))) == 10 and any(d in s for s in _KEYS3270)


def pages(A, E, ebooks, content):
    """F2532 ('The General of Izril' had the number that the file of 'The Witch of Webs' prints): what the files themselves say about the numbers, once per run. A number is a file's own when the page calls it the e-book's or it is the only one
    without a word, the file holds one book, and the number does not belong to another language area."""
    own, read, kinds, np, npk = {}, {}, {}, {}, {}; seen = set()   # F3335: the books whose copyright page certainly was read: it gave a year, a house or a number
    for l_, it in ebooks:
        e = content.get(f"{l_}_{it['id']}") or {}; m = (it.get('media') or {}).get('metadata') or {}
        note3366(A, f"{l_}_{it['id']}", m)
        if e.get('v') not in ('right', 'unclear') or 'nv' not in e: continue
        b = book2532(E, m); n = [(E.isbn13_755(x), q) for x, q in e.get('ni') or () if not key3270(x)]; read.setdefault(b, set()).update(i for i, _ in n)
        if not e.get('ne') and any(e.get(x) for x in ('yr', 'np', 'ni')): seen.add(b)
        mine = {i for i, q in n if q == 'e'} or {i for i, q in n if q == ''}
        if len({i for i, q in n if q in ('e', 'p', '')} - {None}) > 4 and len(mine) == 1 and (rec_ := {i for i, q in n if q == 'r'} & {i for i, q in n if q == ''}) - mine - {i for i, q in n if q == 'p'} and not rec_ & mine:
            continue   # F2534: 'Firefight' lists the numbers of the whole series, one of them as an e-book's: that of 'Calamity'; the file's record names another printed one. Review: 16 more books print as many, one for each format ('Six of Crows', 'Der Schwarm'): those keep theirs
        if not e.get('many'):
            for i, q in n:
                if i: kinds.setdefault(b, {}).setdefault(i, set()).add(q)
            np.setdefault(b, []).extend(h for _, h in e.get('np') or ()); npk.setdefault(b, []).extend((q, h) for q, h in e.get('np') or ())
        if len(mine) == 1 and not e.get('many') and not E.other_market830(i := mine.pop(), m.get('language')): own.setdefault(i, []).append((b, m.get('title'), A.map_language(m.get('language')) or '', (i, 'r') in n))
    _PAGES.update(own=own, read=read, seen=seen, kinds=kinds, np=np, npk=npk)


def not_a_recording(E, e, m):
    """F2533 ('Monster Hunter Siege': Hardcover calls Baen's hardcover 9781481482554 an audio edition, so the ISBN step took it off again after the file's own page had given it): a number this book's own file prints as its own is no recording's
    because of the word 'audio' alone. With a length or an audiobook publisher the edition stays a recording. -> the edition, as a print one."""
    if e.get('reading_format_id') != 2 or not E.edition_audio755(e) or E.edition_audio755(p := {**e, 'reading_format_id': 1}): return e
    return p if any(b == book2532(E, m) for i in (e.get('isbn_13'), e.get('isbn_10')) if i for b, *_ in _PAGES['own'].get(E.isbn13_755(i), ())) else e


def own_page(E, i13, m):
    """Review of F2634: this book's own file prints this number as its own: the first witness. No card of Open Library, no block of numbers and no list of Hardcover takes it away."""
    return bool(i13 and (m or {}).get('title') and any(b == book2532(E, m) for b, *_ in _PAGES['own'].get(i13, ())))


def page_number(A, E, m, hid=''):
    """The number this book's own file prints as its own, or ''. Two 'e-book' numbers: the one Hardcover lists as an e-book of this book ('Stories of Your Life': 9780525433682, the edition 'Arrival')."""
    if not (m or {}).get('title') or not (k := _PAGES['kinds'].get(b := book2532(E, m))): return ''
    n = [i for i, q in k.items() if 'e' in q] or [i for i, q in k.items() if '' in q]
    if len(n) > 1: n = [i for i in n if 'e' in k[i] and hid and any(str(h) == str(hid) and e.get('reading_format_id') == 4 for h, e in numbers(A, E).get(i, ()))] or next((o for o in ([i for i in n if k[i] <= {'e', 'r'} and ('r' in k[i] or len(n) == 2 and all(k[j] & {'p', ''} for j in n if j != i))], [i for i in n if {'e', 'r'} == k[i]]) if len(o) == 1), n)  # F3270: else the only one that is nothing else ('Pet Sematary': the paperback's number stands there as 'e' and without a word; without the record's word only of two: a page can list the author's other e-books), else the only one the record has, too
    return n[0] if len(n) == 1 and all(x[0] == b for x in _PAGES['own'].get(n[0], ())) and not E.other_market830(n[0], (m or {}).get('language')) else ''


def page_says(E, i13, m):
    """How this book's own page calls the number: {'e', 'p', ''}; not the file's record ('r'), which a shop or a loader wrote, and not a number out of an excerpt ('x')."""
    return _PAGES['kinds'].get(book2532(E, m or {}), {}).get(i13, set()) & {'e', 'p', ''}


def printed_elsewhere(A, E, i13, m):
    """F2532: the title of the book whose own file prints this number while this book's file, read for it, does not name it, or ''. One slip of a page is possible ('Death and Glory' prints the number of 'Sand and Steel'), so when Hardcover or Open Library
    has the number on this very book, the record inside the other file has to agree with its page."""
    rows = _PAGES['own'].get(i13 or '')
    if not rows or not (m or {}).get('title') or (b := book2532(E, m)) not in _PAGES['read'] or i13 in _PAGES['read'][b] or len({x[0] for x in rows}) > 1 or rows[0][0] == b: return ''
    _, t, lang, rec = rows[0]
    if (A.map_language(m.get('language')) or '') != lang: return ''
    if not rec and ((v := owners(A).get(i13)) and v[0] and not E.other_title761(v[0], m['title']) or any(i13 in (E.isbn13_755(e.get('isbn_13')), E.isbn13_755(e.get('isbn_10'))) and not E.other_title761(e.get('title'), m['title']) for _, e in E.kept_editions1011())): return ''
    return t


def same_house(A, E, i13, m, house):
    """Does Hardcover's kept edition of our title with this number come from that house? None: it has none, or one without a publisher."""
    import main_fields as MF
    got = [str((e.get('publisher') or {}).get('name') or '') for _, e in numbers(A, E).get(i13, ()) if e.get('title') and not E.other_title761(e['title'], m['title'])]; got = [g for g in got if g]
    if not got: return None
    word = lambda x: {y for y in E.fold(x).split() if len(y) > 2} - {'books', 'press', 'publishing', 'group', 'the', 'and', 'llc', 'inc'}
    return any(word(g) & word(house) or (f := MF.family1164(g)) and f == MF.family1164(house) for g in got)


_NUMBERS = {'n': None, 'd': {}, 't': 0}


def numbers(A, E):
    """ISBN-13 -> [(Hardcover id, edition)] of all kept editions; read anew after ten minutes (a second each time)."""
    p = E._KEEP855['path']
    if _NUMBERS['n'] != p or time.time() - _NUMBERS['t'] > 600:
        d, k = {}, E.kept_editions1011()
        for h, e in k:
            for i in {E.isbn13_755(e.get('isbn_13')), E.isbn13_755(e.get('isbn_10'))} - {None}: d.setdefault(i, []).append((h, e))
        _NUMBERS.update(n=p, d=d, t=time.time())
    return _NUMBERS['d']


def another3071(A, E, i13, m):
    """F3071: the number belongs to the comic of our prose book, or to another volume of it, by Open Library's card of this very number -> what it is, or ''. Our book is no comic by title, subtitle and genres. Another volume: both titles are the same but for the
    numbers in them, none of theirs is ours, and Hardcover's kept lists do not have the number on our title ('The Echoes Saga' and its second row count the same book differently: other words in the title, so nothing)."""
    v = owners(A).get(i13 or ''); m = m or {}; t = str(m.get('title') or '')
    if not v or not v[0] or not t: return ''
    if RE_COMIC3071.search(v[0]) and not re.search(r'(?i)\bmanga\b|graphic novel|\bcomics?\b', ' | '.join([t, str(m.get('subtitle') or ''), *map(str, m.get('genres') or [])])): return f"the comic '{v[0]}'"
    split = lambda x: (re.sub(r'\W+', '', re.sub(r'\b(?:volume|vol|book|part|arc|band|teil|the|a)\b|\d+(?:\.\d+)?', ' ', E.fold(x))), {float(n) for n in re.findall(r'(?<![\w.])\d{1,3}(?:\.\d+)?(?![\w.])', E.fold(x))}); (w1, n1), (w2, n2) = split(t), split(v[0])
    if len(w1) < 5 or w1 != w2 or not n1 or not n2 or n1 & n2 or any(e.get('title') and split(e['title']) == (w1, n1) for _, e in numbers(A, E).get(i13, ())): return ''
    return f"another volume, '{v[0]}'"


# F3366, F3367 (coordinator's list of 2026-12-29): the number of ANOTHER edition's writer under the very same title ('Weaveworld' with that of Marvel's comic by Eric Saltzgaber, 'The Lost World' with Gail Herman's retelling, 'Casual Farming' with 'Mini farming').
BOOKS3366 = {}  # book -> (number, title, [authors]) of the listings of this run
SRC_HOUSE3366 = ('ebook_isbn_pub755', 'publisher_isbn1011', 'publisher_hc1012', 'publisher_house1164')  # these take the publisher from the number or its edition: no witness for the number
COMICS3367 = [(re.compile('(?i)' + h), re.compile('978(?:' + b + ')')) for h, b in ((r'\bmarvel\b', '07851|087135|1302'), (r'\bdc comics\b|\bvertigo\b|\bwildstorm\b', '14012|177950|156389|0930289'), (r'\bidw\b', '160010|161377|163140|168405'),
                                                                               (r'\bimage comics\b', '158240|160706|163215|15343'), (r'\bdynamite\b|\bdynamic forces\b', '1933305|160690|15241'), (r'\bboom! studios\b', '160886|168415'))]  # not Dark Horse: it prints novels, too ('Will Destroy the Galaxy for Cash')
_BLOCKS3366, _PEN3366 = {'n': None, 'b': {}}, {'n': None, 'p': {}}


def _one3366(n): return re.sub(r'[\W_]+', '', __import__('ebook_meta').fold(str(n or '')))


def _names3366(m): m = m or {}; return [str(a.get('name') if isinstance(a, dict) else a) for a in m.get('authors') or ()] or [x.strip() for x in str(m.get('authorName') or '').split(',') if x.strip()]


def note3366(A, key, md):
    import ebook_meta as E
    if E.A is None: E.A = A
    BOOKS3366[key] = (E.isbn13_755((md or {}).get('isbn')), str((md or {}).get('title') or ''), _names3366(md)); _PEN3366['n'] = None


def pen_name3366(A, E, ours, theirs):
    """Two names of one person: both stand on one card of Open Library, or the same two stand against each other on two titles of the library ('Shirtaloon' / 'Travis Deverell')."""
    if _PEN3366['n'] != (id(owners(A)), len(owners(A)), len(BOOKS3366)):
        d = {}
        for i, t, au in list(BOOKS3366.values()):
            v = owners(A).get(i or '')
            if v and v[0] and v[1]:
                for a in au:
                    for b in v[1]: d.setdefault((_one3366(a), _one3366(b)), set()).add(E.fold(t))
        for v in list(owners(A).values()):
            if len(v[1]) > 1:
                for a in v[1]:
                    for b in v[1]:
                        if a != b: d.setdefault((_one3366(a), _one3366(b)), set()).update(('card', 'card2'))
        _PEN3366.update(n=(id(owners(A)), len(owners(A)), len(BOOKS3366)), p=d)
    return any(len(_PEN3366['p'].get((_one3366(a), _one3366(b)), ())) >= 2 for a in ours for b in theirs)


def block3366(A, E, i13):
    """The group whose numbers these are, by Hardcover's kept editions, or ''."""
    import main_fields as MF
    k = (E._KEEP855['path'], id(numbers(A, E)))
    if _BLOCKS3366['n'] != k: _BLOCKS3366.update(n=k, b=blocks3270(A, E, MF, ()))
    return MF.block_family1164(i13, '', _BLOCKS3366['b'])


def publisher_part3366(i13):
    """How many digits of an English number name its publisher, 978 and the language included ('978-0-7522' = 8): shorter starts are shared by strangers. None: not an English number, or a range that was divided anew later (then the block proves nothing)."""
    i13 = str(i13 or '')
    if not re.fullmatch(r'978[01]\d{9}', i13): return None
    g, r = i13[3], int(i13[4:9])
    if any(a <= r <= b for a, b in {'0': ((22800, 22899), (36900, 36999), (63900, 63999), (64500, 64599), (64800, 64899), (65500, 65599)), '1': ((3500, 3999), (7000, 9999), (65000, 67999), (68600, 71399), (71700, 73999), (79000, 79999), (97300, 98779))}[g]): return None
    return 4 + next(n for top, n in {'0': ((20000, 2), (70000, 3), (85000, 4), (90000, 5), (95000, 6), (100000, 7)), '1': ((10000, 2), (39800, 3), (55000, 4), (86980, 5), (99900, 6), (100000, 7))}[g] if r < top)


def contradicts3366(A, E, i13):
    """Open Library's card names another house than the one the number belongs to ('How to Defeat a Demon King': a card of Louisiana State University Press on a number of Hachette): the card is wrong, it proves nothing.
    Only numbers with the whole publisher's part in common say so: 978-0-752 is Orion's (0-7528) and Boxtree's (0-7522), 978-1-602 Skyhorse's (1-60239) and others'."""
    import main_fields as MF
    if not (part := publisher_part3366(i13)): return False
    block3366(A, E, i13); near_ = {i13[:n]: _BLOCKS3366['b'].get(i13[:n], {}) for n in range(max(7, part), 13)}
    v = owners(A).get(i13 or ''); h = v[3] if v and len(v) > 3 else ''; f = MF.block_family1164(i13, '', near_) if h else ''
    return bool(f) and MF.family1164(h) != f and not any({f, MF.family1164(h)} == k for k in MF._KIN1164) and re.sub(r'\W', '', f).lower() not in _one3366(h)


def own_house3366(A, E, i13, m, card):
    """The book's own publisher is the house of the card or of the number's block."""
    import main_fields as MF
    p = str((m or {}).get('publisher') or ''); f = MF.family1164(p)
    if not p: return False
    return bool(MF.house_key1011(p)) and MF.house_key1011(p) == MF.house_key1011(card) or bool(f) and (f == MF.family1164(card) or f == block3366(A, E, i13)) or _one3366(p) == _one3366(card)


def other_writer3366(A, E, i13, m, derived=False, readers=()):
    """F3366: whose number it is when Open Library's card of this very number names other writers under the same (or any) title, or ''. A fitting title is no proof of the edition: a retelling, the stage play and the comic are called like the book.
    It stays when one name is common or only spelled otherwise, when the card names nobody or in another script, when its 'writer' is our publisher or reader or stands in our text (a translator), when the two are names of one person (pen_name3366),
    when the file itself carries the number, when the house is ours (derived: the publisher was taken from this number, it proves nothing) and when card and block contradict each other."""
    from difflib import SequenceMatcher
    v = owners(A).get(i13 or ''); m = m or {}
    if not v or not v[0] or not v[1] or not m.get('title'): return ''
    ours, theirs = _names3366(m), [str(x) for x in v[1]]; o, t = [_one3366(x) for x in ours], [_one3366(x) for x in theirs]
    if not all(x and x.isascii() for x in [*o, *t]) or not o or not all(re.search('[A-Za-z]', x) for x in theirs): return ''
    words = lambda names: {x for n in names for x in E.fold(n).split() if len(x) > 2}; first = lambda names: {y[0] for n in names if len(y := E.fold(n).split()) > 1}
    if any(len(x) > 1 for x in first(ours) & first(theirs)) and E.fold(v[0]) == E.fold(m['title']): return ''  # 'The Lost Bookshop': Evie Gaughan writes as Evie Woods; two people with one first name and one title are rarer than a pen name
    if (words(ours) & words(theirs)) - (first(ours) & first(theirs)) or any(a in b or b in a or SequenceMatcher(None, a, b).ratio() >= 0.75 for a in o for b in t): return ''
    card = str(v[3] or '') if len(v) > 3 else ''; said = _one3366(A._plain_text(A.strip_rating_block(str(m.get('description') or '')))); mine = {_one3366(x) for x in [*readers, *(m.get('narrators') or []), *str(m.get('narratorName') or '').split(',')]} - {''}
    if (words([m.get('publisher') or '']) - {'books', 'press', 'publishing', 'group', 'the', 'and', 'house'}) & words(theirs) or set(t) & mine or any(len(x) > 6 and x in said for x in t): return ''
    if own_page(E, i13, m) or i13 in _PAGES['read'].get(book2532(E, m), ()) or not derived and own_house3366(A, E, i13, m, card) or contradicts3366(A, E, i13) or pen_name3366(A, E, ours, theirs): return ''
    return f"'{v[0]}' by {theirs[0]}"


def comic3367(A, E, i13, m, derived=False):
    """F3367 ('Road Rage' and 'Stardust', novels with the numbers of IDW's and DC's comics, whose cards name the same writer): card AND block of numbers are those of a house that prints comics, and the book is of another house. A comic itself and a novel this
    house prints ('Iron Man: Extremis Prose Novel') keep theirs."""
    v = owners(A).get(i13 or ''); m = m or {}
    if not v or len(v) < 4 or not v[0] or not v[3] or not m.get('title') or not any(h.search(v[3]) and b.match(i13) for h, b in COMICS3367) or re.search(r'(?i)\bprose\b|\bnovel\b', re.sub(r'(?i)graphic novel', '', v[0])): return ''
    p = str(m.get('publisher') or '')
    if not derived and (not p or any(h.search(p) and b.match(i13) for h, b in COMICS3367)) or re.search(r'(?i)\bmanga\b|graphic novel|\bcomics?\b', ' | '.join([m['title'], str(m.get('subtitle') or ''), *map(str, m.get('genres') or [])])): return ''
    return '' if own_page(E, i13, m) or i13 in _PAGES['read'].get(book2532(E, m), ()) else f"the comic '{v[0]}' ({v[3]})"


def derived3366(A, key): return str((A.journal_last(key, 'publisher') or {}).get('source') or '') in SRC_HOUSE3366


def edition(A, i13, m):
    """F2634: what kind of edition has this number, when it is none of the e-book here, or ''."""
    m = m or {}; lang = A.map_language(m.get('language')) if m.get('language') else None
    if RE_LARGE.match(i13) and not (i13.startswith('97807394') and re.search(r'(?i)random house|book club', str(m.get('publisher') or ''))): return 'a large-print, cassette or book-club edition'
    if lang in ('English', 'German') and RE_ABROAD.match(i13) and not RE_ENGLISH_ABROAD.search(str(m.get('publisher') or '')): return 'an edition in another language'
    v = owners(A).get(i13)
    if x := another3071(A, __import__('ebook_meta'), i13, m): return x
    return 'a retelling or a study guide' if v and RE_RETOLD.search(v[0]) and not RE_RETOLD.search(f"{m.get('title')} {m.get('subtitle') or ''}") else ''


def block(i13):
    import ebook_meta as E
    return bool(E.RE_ISBN_REC1165.match(i13) or i13.startswith('978') and E.RE_ISBN_REC832.match(i13))


def unbacked3335(A, E, e, m, twin):
    """F3335 ('The Goblin Horde', 'The Grand Tournament', both 47North, with 9798200342419 and 9798200342402): a kept edition of Hardcover that is no witness for a number: Blackstone's block, though the book is from another house; Hardcover names
    neither a house nor a language nor calls it an e-book; Open Library, asked, does not know it; this book's own file was read and does not print it; and an audiobook house (Tantor, sold by Blackstone) made the recording here. All together: the number
    is the recording's, it is neither kept nor taken again. A question without an answer is no 'does not know': Open Library not asked, too long ago or failed, Hardcover silent or empty, a copyright page not read. The block alone proves nothing: 'Vein Pursuits', 'Hell Divers' and 'Cold as Hell' are Blackstone's own e-books."""
    i13 = E.isbn13_755((e or {}).get('isbn_13')) or E.isbn13_755((e or {}).get('isbn_10')); m = m or {}; pub = m.get('publisher')
    if not i13 or not RE_BLACKSTONE.match(i13) or not no_house(e) or e.get('reading_format_id') == 4 or ((e.get('language') or {}).get('language')): return False
    if E.publisher_clean755(pub)[1] != 'ok' or RE_OWN.search(str(pub)) or E.publisher_clean755((twin or {}).get('publisher'))[1] != 'audio': return False
    b = book2532(E, m); return owner_known(A, i13) and not owners(A)[i13][0] and b in _PAGES['seen'] and b in _PAGES['read'] and i13 not in _PAGES['read'][b] and not own_page(E, i13, m)


def sure(E, i13): return block(i13) or i13 in asin_numbers(E)


def why(A, E, i13, pub, twin, m=None):
    """Why the number is a recording's, or ''. twin: the audiobook's metadata, m: the book's own. 'strong ...': against Hardcover's e-book edition, too. Asks nobody."""
    if not i13: return ''
    own_ = own_page(E, i13, m)
    if o := other(i13, m) or not own_ and (stranger(A, E, i13, m) or other_writer3366(A, E, i13, m, readers=_names3366({'authorName': (twin or {}).get('narratorName')})) or comic3367(A, E, i13, m)): return f'strong: the number of {o}'
    if t := printed_elsewhere(A, E, i13, m): return f"strong: the number of '{t}', whose file prints it"
    if m and not own_ and (o := edition(A, i13, m)): return f'strong: the number of {o}'  # F2634
    if sure(E, i13): return 'strong: only recordings have such a number'
    if (v := kept(A).get(str((twin or {}).get('asin') or '').upper())) and v[0] and E.isbn13_755(v[0]) == i13: return 'Audible has it on the recording'
    if RE_BLACKSTONE.match(i13) and E.publisher_clean755(pub)[1] == 'ok' and not RE_OWN.search(str(pub)): return f"weak: a number of Blackstone, the book is from '{pub}'"
    return ''


def open_question(A, E, i13, twin):
    """Would Audible's answer decide? Only for the twin's own number."""
    return bool(i13 and (twin or {}).get('asin') and E.isbn13_755(twin.get('isbn')) == i13 and not sure(E, i13) and not answered(A, twin['asin']))


def audio_strangers(A, E, audio, dry, st, only=None):
    """F2634, the audiobooks: they carry the number of a print edition. It goes when it is another book's: Open Library names other people and another title ('Grand Design' with 'The Book That Broke the World'), or Hardcover's kept lists have it only at
    another book ('Moreta' with that of 'Titan Blood'). The step that fills empty numbers may find the right one."""
    import logging
    import abs_series as Q
    from main_fields import held_
    rows = [(f"{l}_{it['id']}", it, (it.get('media') or {}).get('metadata') or {}) for l, it in audio if only is None or it['id'] in only]
    if not dry: ask_owners(A, E, [i for _, _, m in rows if (i := E.isbn13_755(m.get('isbn')))], 4)
    for k, it, m in rows:
        i13 = E.isbn13_755(m.get('isbn')); hid = str(A.hc_facts(k).get('id') or '')
        if not i13: continue
        got = numbers(A, E).get(i13, ()); why_ = stranger(A, E, i13, m) or another3071(A, E, i13, m) or other_writer3366(A, E, i13, m, derived3366(A, k)) or comic3367(A, E, i13, m, derived3366(A, k))  # F3071, F3366, F3367
        if not why_ and hid and got and all(str(h) != hid and e.get('title') and E.other_title761(e['title'], m.get('title')) and E.other_title761(e['title'], f"{m.get('title')} {m.get('subtitle') or ''}") for h, e in got) \
                and not any(E.fold(m.get('title')) in E.fold(e['title']) for _, e in got): why_ = f"'{got[0][1]['title']}'"
        if not why_ or held_(A, Q, k, it, 'isbn') or A.yours981(k, 'isbn', m.get('isbn')): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if E.isbn13_755(em.get('isbn')) != i13 or held_(A, Q, k, it, 'isbn', f_['media'].get('tags')) or A.undone_before(k, 'isbn', ''): continue
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'isbn': ''}, em, 'isbn_owner2634'):
            m['isbn'] = ''; st['isbn_owner'] = st.get('isbn_owner', 0) + 1; logging.info(f"   📚 '{em.get('title')}': ISBN {i13} taken off - it is the number of {why_}")


def ebook_strangers3366(A, E, ebooks, dry, st, only=None):
    """F3366, F3367, the e-books: the ISBN step looks at a number once; this looks at every one in every run, from the kept answers. A publisher taken from that very number goes with it ('Boxtree Ltd' of Gail Herman's 'The Lost World')."""
    import logging
    import abs_series as Q, main_fields as MF
    gone = {}
    for l, it in ebooks:
        k, m = f"{l}_{it['id']}", (it.get('media') or {}).get('metadata') or {}; i13 = E.isbn13_755(m.get('isbn'))
        if not i13 or only is not None and it['id'] not in only: continue
        d_ = derived3366(A, k) if owners(A).get(i13, [''])[0] else False; why_ = other_writer3366(A, E, i13, m, d_) or comic3367(A, E, i13, m, d_)
        if not why_ or MF.held_(A, Q, k, it, 'isbn') or A.yours981(k, 'isbn', m.get('isbn')): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']; v = owners(A)[i13]; up = {'isbn': ''}
        if E.isbn13_755(em.get('isbn')) != i13 or em.get('title') != m.get('title') or MF.held_(A, Q, k, it, 'isbn', f_['media'].get('tags')) or A.undone_before(k, 'isbn', ''): continue
        if d_ and len(v) > 3 and em.get('publisher') and own_house3366(A, E, i13, em, v[3]) and not MF.held_(A, Q, k, it, 'publisher', f_['media'].get('tags')): up['publisher'] = ''
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, 'isbn_owner2634'):
            m.update(up); gone[it['id']] = up; st['isbn_owner'] = st.get('isbn_owner', 0) + 1; logging.info(f"   📚 '{em.get('title')}': ISBN {i13} taken off - it is the number of {why_}" + (f", and so the publisher '{em.get('publisher')}'" if 'publisher' in up else ''))
    return gone  # F3376: {book: what it lost}, its own number may be among the kept answers


WAIT3368 = 'isbn_waiting3368.json'  # book -> [number, source, when]: Open Library did not answer
RANK3368 = {'goodreads_isbn': 1, 'isbn_fix_audible': 2, 'isbn_fill_audible': 2}  # which number is the better one: the print edition's (all others), Goodreads', the audio edition's
REFUSED3368 = {}  # book -> {numbers this run did not write, for they are another edition's}


def waits3368(A, key):
    """The number of this book that waits for Open Library's answer: [number, source, when] or None."""
    v = (A.rw_json(os.path.join(A.SCRIPT_DIR, WAIT3368), track=False) or {}).get(key); return v if isinstance(v, list) and len(v) == 3 and time.time() - v[2] < 30 * 86400 else None


def guard3368(A, key, title, updates, old, source):
    """F3368: the one check in front of every step that writes a number (called by abs_update): Open Library is asked whose it is. Another writer's or a comic's is not written; without an answer it waits and is asked again in the next run (waiting3368).
    'Not known' is an answer: the number is written as before. -> the updates without the number, or as they are. Not for dramas and manga (the publisher's own page, the comic itself), not for your own choice and what is put back, nor a number that already stands there."""
    import logging, ebook_meta as E
    if E.A is None: E.A = A  # a run over audiobooks alone
    new = E.isbn13_755(updates.get('isbn')); lib = str(key or '').split('_', 1)[0]; old = old or {}
    if new and new == E.isbn13_755(old.get('isbn')) or A.RE_YOURS981.match(str(source)) or re.search('undo|restore', str(source)) or str(source) in ('graphic_audio1970', 'manga1950') or lib in [*A.GRAPHIC_AUDIO_LIBRARY_IDS, *A.MANGA_LIBRARY_IDS]: return updates
    off = lambda: {k: v for k, v in updates.items() if k != 'isbn'}
    if not str(updates.get("isbn") or "").strip(): return updates
    if not new:
        logging.info(f"        ⛔ ISBN '{str(updates.get('isbn'))[:20]}' not taken ({source}): it is no valid number")
        if key: REFUSED3368.setdefault(key, set()).add(updates['isbn'])  # F3376: the next source is asked in this run
        return off()
    if not key: return updates
    rank_ = RANK3368.get(str(source), 0)
    if rank_ and (w_ := waits3368(A, key)) and RANK3368.get(w_[1], 0) < rank_ and new != w_[0]:  # the audio edition's number would stay for good
        logging.info(f"        ⏳ ISBN {new} not taken ({source}): the better one, {w_[0]} ({w_[1]}), waits for Open Library's answer"); return off()
    def answered_():
        try: return ask_owners(A, E, [new], 1) or owner_known(A, new)
        except Exception as x: logging.info(f"        ⚠️ Open Library not asked ({type(x).__name__}: {x})"); return False
    if not owner_known(A, new) and not (A.recorder.REPLAY_DIR or A.recorder.RECORD_DIR) and not answered_():
        logging.info(f"        ⏳ ISBN {new} waits ({source}): Open Library has not answered whose it is")
        if not A.DRY_RUN:
            with _LOCK3368: d = A.rw_json(p := os.path.join(A.SCRIPT_DIR, WAIT3368)) or {}; d[key] = [new, str(source), int(time.time())]; A.rw_json(p, d)  # a weaker one never gets here while a better one waits
        return off()
    had = BOOKS3366.get(key) or ('', '', []); m = {**old, **{f: v for f, v in updates.items() if f in ('title', 'authors', 'narrators', 'publisher', 'subtitle', 'genres')}}; m['title'] = m.get('title') or title or had[1]
    if not _names3366(m): m['authors'] = had[2]
    d_ = 'publisher' in updates and str(source) in SRC_HOUSE3366 or derived3366(A, key)
    if w := other_writer3366(A, E, new, m, d_) or comic3367(A, E, new, m, d_): logging.info(f"        ⛔ ISBN {new} not taken ({source}): it is the number of {w}"); REFUSED3368.setdefault(key, set()).add(new); forget3376(A, key, new); return off()
    return updates


def forget3376(A, key, number):
    """F3376: a number that is refused no longer waits for an answer, and holds back no weaker one."""
    if A.DRY_RUN or (waits3368(A, key) or [''])[0] != number: return
    with _LOCK3368: d = A.rw_json(p := os.path.join(A.SCRIPT_DIR, WAIT3368)) or {}; (d.get(key) or [''])[0] == number and d.pop(key) and A.rw_json(p, d)


def waiting3368(A, E, rows, dry, st):
    """F3368: the numbers that waited for Open Library's answer: written now, when the book has none since. rows: (library, item) of all books."""
    p = os.path.join(A.SCRIPT_DIR, WAIT3368); d = {k: v for k, v in (A.rw_json(p) or {}).items() if isinstance(v, list) and len(v) == 3}
    if not d or dry or A.DRY_RUN or A.recorder.REPLAY_DIR: return
    import abs_series as Q
    from main_fields import held_
    ask_owners(A, E, [v[0] for v in d.values()], 4); by = {f"{l}_{it['id']}": it for l, it in rows}; left = dict(d)
    for k, (i, src, t) in d.items():
        it = by.get(k)
        if it is None and time.time() - t < 30 * 86400: continue   # not in this run
        if it is not None and not owner_known(A, i): continue
        left.pop(k)
        if it is None or held_(A, Q, k, it, 'isbn'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if not str(em.get('isbn') or '').strip() and not held_(A, Q, k, it, 'isbn', f_['media'].get('tags')) and not A.undone_before(k, 'isbn', i) and A.abs_update(it['id'], k, em.get('title'), {'isbn': i}, em, src): st['isbn_waited'] = st.get('isbn_waited', 0) + 1
    if left != d: A.rw_json(p, left)


OURS = {'ebook_isbn_pub755', 'ebook_twin725', 'ebook_hc725', 'isbn_owner2634', 'isbn_pair2636'}  # sources of this tool that gave an e-book its number


def pair_edition(E, MF, m, eds, i13, taken=lambda i: False):
    """F2636 ('Empire of the Vampire', HarperCollins, with the number of St. Martin's Press; 'Captain's Fury', Penguin, with Hachette's): publisher and number are of two houses, and one kept E-BOOK edition of this book is of our publisher's house -> its number,
    else ''. The publisher is the file's own word (60 of 73 such pairs), the number was chosen by this tool from the first e-book edition of the list."""
    house = MF.family1164(m.get('publisher')); name = lambda e: str((e.get('publisher') or {}).get('name') or ''); num = lambda e: E.isbn13_755(e.get('isbn_13')); same = lambda e: e.get('title') and E.core_title(e['title']) == E.core_title(m.get('title'))
    if not house or not (cur := [f for e in eds if num(e) == i13 and (f := MF.family1164(name(e)))]) or house in cur: return ''
    lang = E.A.map_language(m.get('language')) or ''
    ok = [e for e in eds if e.get('reading_format_id') == 4 and same(e) and MF.family1164(name(e)) == house and num(e) and num(e) != i13 and E.A.isbn_group_fits(num(e), lang) and not E.edition_audio755(e)
          and not E.RE_ISBN_REC832.match(num(e)) and not E.RE_ISBN_REC1165.match(num(e)) and str((e.get('language') or {}).get('language') or '') == lang and not taken(num(e))
          and not (num(e).startswith(('978174', '978176')) and house != 'Macmillan' and not re.search(r'(?i)allen|australia|\bau\b', name(e)))]  # Australian numbers: 'The Secret Chapter' of Pan Macmillan Australia is filed as 'Ace'
    return num(max(ok, key=lambda e: e.get('users_count') or 0)) if ok else ''


def by_page(A, E, MF, m, i13, new, hid):
    """Review of F2636: the file's own page is the first witness for the number that goes with the publisher. new: what pair_edition found in Hardcover's list -> the number to write or ''.
    The page names the present number: it stays. The page's own number: taken when its house is the publisher's ('The Dark Archive': Pan's 9781529000610, not the Australian one); of another house: nothing, the publisher is wrong then, not the number ('A Column of
    Fire': Macmillan's file with 'Viking Penguin'). Only the file's record: it must not name the present number ('The Scions of Shannara'). A book whose file was not read yet waits."""
    b = book2532(E, m)
    if b not in _PAGES['read']: return ''
    k = _PAGES['kinds'].get(b) or {}
    if page_says(E, i13, m) or 'r' in k.get(i13, ()): return ''
    if not k or new in k: return new
    f = page_number(A, E, m, hid); house = MF.family1164(m.get('publisher'))
    if not f: return '' if any(page_says(E, i, m) for i in k) else new
    eds = [e for _, e in numbers(A, E).get(f, ())]; fam = {x for e in eds if (x := MF.family1164(str((e.get('publisher') or {}).get('name') or '')))} or {x for h in _PAGES['np'].get(b) or () if (x := MF.family1164(h))}
    if house not in fam: return ''
    return f if 'e' in k[f] or not eds or new.startswith(('978174', '978176')) or any(e.get('reading_format_id') == 4 for e in eds) else new


def blocks3270(A, E, MF, ebooks):
    """MF.blocks1164 from Hardcover's kept editions and the e-books here, without those whose own page names only houses of other groups: nine volumes of Tor's 'Wheel of Time' with Orbit in the record made Tor's block of numbers look like nobody's."""
    out = [(i, (e.get('publisher') or {}).get('name'), f'hc{h}') for i, v in numbers(A, E).items() for h, e in v if (e.get('publisher') or {}).get('name') and not E.edition_audio755(e)]
    for _, it in ebooks:
        m = (it.get('media') or {}).get('metadata') or {}; page = {f for h in _PAGES['np'].get(book2532(E, m)) or () if (f := MF.family1164(h))}
        if (i := E.isbn13_755(m.get('isbn'))) and not (page and MF.family1164(m.get('publisher')) not in page): out.append((i, m.get('publisher'), it['id']))
    return MF.blocks1164(out)


def family3270(A, E, MF, i, blocks, book=''):
    """The groups a number belongs to: Hardcover's editions with it, else its block."""
    return {f for h, e in numbers(A, E).get(i, ()) if (f := MF.family1164(str((e.get('publisher') or {}).get('name') or '')))} or {MF.block_family1164(i, book, blocks)} - {''}


def other_edition3270(A, E, MF, m, i13, new, src, blocks, book, here=()):
    """F3270 ('King Kong': the file prints the e-book number 9781466841888, Hardcover's reissue 9781966434009 of 2025 stood there; 'Twisted Vows': a number of Penguin Random House beside HarperCollins): a number of this very book, but of ANOTHER edition than the file.
    What the page calls the e-book's number wins over one this tool chose, and over the file's record. A number without a word can be the printed book's: it wins only when the present one belongs to another house than the publisher and this one to the
    publisher's own, or its house is not known, the file's record has it, too, and the page names the publisher's house. A number of unknown origin (not this tool's, not the record's) goes only when it is of a house the page does not name and the page's own number is of one it
    names ('The Fires of Heaven': Orbit's number, left of an earlier file, in Tor's)."""
    b = book2532(E, m); k = _PAGES['kinds'].get(b) or {}; q = k.get(new, set()); known = src in OURS or 'r' in k.get(i13, ())
    if known and 'e' in q: return True
    fam = lambda i: family3270(A, E, MF, i, blocks, book)
    house = MF.family1164(m.get('publisher')); was, now = fam(i13), fam(new); page = {f for h in _PAGES['np'].get(b) or () if (f := MF.family1164(h))}
    if was and page and not was & page and now & page and not any({p, w} in MF._KIN1164 for w in was for p in page):
        if 'e' in q: return True
        # review: without a word only when no other number there is called a print one ('The Crippled God': Tor's e-book number was right, London's hardcover stood there) and the publisher fits or follows (F3271: the page's house has books here; F1164: Hardcover's edition)
        if house and not any('p' in v and 'e' not in v for i, v in k.items() if i != new) and (house in now or any((e.get('publisher') or {}).get('name') for _, e in numbers(A, E).get(new, ())) or any(MF.family1164(h) in now and MF.house_key1011(h) in here for h in _PAGES['np'].get(b) or ())): return True
        return False
    if not known: return False
    if not house and '' in q and not k.get(i13, set()) & {'e', 'p', ''}:   # F3296 ('The Eagle Has Landed', Open Road's e-book with the number of a large print edition): a house of no known group: Open Library has the page's number at the publisher that stands here, the page names it, and prints no other
        others = {MF.house_key1011(str(p)) for p in [*((e.get('publisher') or {}).get('name') or '' for _, e in numbers(A, E).get(i13, ())), *(owners(A).get(i13) or [])[3:4]]} - {''}
        return bool(h_ := MF.house_key1011(m.get('publisher'))) and bool(others) and h_ not in others and h_ == MF.house_key1011(str(((owners(A).get(new) or [])[3:4] or [''])[0])) and any(MF.house_key1011(h) == h_ for h in _PAGES['np'].get(b) or ())
    if not house or not was or house in was or any({house, w} in MF._KIN1164 for w in was): return False
    return house in now or not now and 'r' in q and any(MF.family1164(h) == house for h in _PAGES['np'].get(b) or ())


DAY2646 = 90  # numbers of the stock in 24 hours (the brake holds a rule at 100)


def world_title3321(E, owner, m, here=()):
    """F3321 ('Chaos Rising', page number 9780593157695: Open Library has it as 'Star Wars' of Timothy Zahn): the record's title is only the name of the world in front of the colon of the book's row
    ('Star Wars: The Ascendancy Trilogy'), and an author is the same: that names no other book. Not a row's whole name: 'Reckless' and 'Die Seiten der Welt' are first volumes, too.
    here: (title, authors) of the books of the library: one of the same author called exactly so is that other book ('Dark Imperium', volume 1 of 'Dark Imperium: Warhammer 40,000'; review)."""
    t = E.series_key732(owner[0]) if owner and owner[0] else ''; low = lambda n: re.sub(r'[\W_]+', '', str(n)).lower()
    rows = [re.sub(r'\s+#[\d.,\s-]+$', '', x.strip()) for x in str(m.get('seriesName') or '').split(', ')]
    names = {E.series_key732(r.split(':')[0]) for r in rows if re.search(r'\S:\s', r)} - {''}
    if t in names and any(E.series_key732(x) == t and {low(a) for a in E.author_list732(who)} & {low(a) for a in E.author_list732(m.get('authorName'))} for x, who in here): return False
    return bool(t) and t in names and bool({low(a) for a in (owner[1:2] or [[]])[0] or ()} & {low(a) for a in E.author_list732(m.get('authorName'))} - {''})


def own_numbers(A, E, ebooks, dry, st, only=None):
    """F2646 (review of package 276; 'Michigan' 9781968858001 -> 9781968858179; 151 of 5,383 books, all looked at: 'Beware of Chicken 2' with the number of the recording, 'Edgedancer' of Tor with a British one nobody knows): the number on an e-book is refused
    (`why`) or nobody knows it as this book's - not its own file, not Hardcover's kept lists, not Open Library - and the file prints another one as its own -> that one. Before the ISBN step; from what is kept, one question to Open Library for 50 numbers."""
    import logging
    import abs_series as Q, brake as BR, time as T, main_fields as MF
    held_ = MF.held_
    rows = [(f"{l}_{it['id']}", it, (it.get('media') or {}).get('metadata') or {}) for l, it in ebooks]; used, todo = {}, []; blocks = blocks3270(A, E, MF, ebooks); from collections import Counter; n_ = Counter(MF.house_key1011(m.get('publisher')) for _, _, m in rows); here = {h for h, c in n_.items() if h and c >= 3}
    for k, _, m in rows: used.setdefault(E.isbn13_755(m.get('isbn')), set()).add(k)
    fits = lambda i, m, hid: any(str(h) == hid or not E.other_title761(e.get('title'), m['title']) for h, e in numbers(A, E).get(i, ()) if e.get('title'))
    for k, it, m in rows:
        i13 = E.isbn13_755(m.get('isbn')); hid = str(A.hc_facts(k).get('id') or '')
        if not i13 or only is not None and it['id'] not in only or not (new := page_number(A, E, m, hid)) or new == i13 or page_says(E, i13, m) or used.get(new): continue
        tw = E._AUDIO_BY750.get(('__folder__', E.folder_key739(it.get('path')))); twm = ((tw[1].get('media') or {}).get('metadata') or {}) if tw else {}
        if why(A, E, new, m.get('publisher'), twm, m) or numbers(A, E).get(new) and not fits(new, m, hid): continue
        bad = why(A, E, i13, m.get('publisher'), twm, m); ed = other_edition3270(A, E, MF, m, i13, new, (A.journal_last(k, 'isbn') or {}).get('source'), blocks, it['id'], here)
        if not ed and not bad.startswith('strong') and 'e' not in _PAGES['kinds'][book2532(E, m)][new] and m.get('publisher') and (f_ := family3270(A, E, MF, new, blocks, it['id'])) and MF.family1164(m['publisher']) not in f_: continue  # review ('Messenger's Legacy': JABberwocky's e-book with the number of Subterranean's print edition)
        if not ed and not bad.startswith('strong') and fits(i13, m, hid): continue
        if held_(A, Q, k, it, 'isbn') or A.yours981(k, 'isbn', m.get('isbn')): continue
        todo.append((k, it, m, i13, new, bad.startswith('strong') or ed, any(str(h) == hid for h, _ in numbers(A, E).get(new, ()))))
    if todo and not dry and not A.DRY_RUN: ask_owners(A, E, [i for x in todo for i in (x[3], x[4])], 8)
    here3321 = [(x_.get('title'), x_.get('authorName')) for x_ in (*(m for _, _, m in rows), *((a_.get('media') or {}).get('metadata') or {} for v_ in E._AUDIO_BY750.values() for _, a_ in (v_ if isinstance(v_, list) else [v_])))] if todo else []
    left = DAY2646 - sum(T.time() - t < 86400 for t in (BR.RUN.seen.get('page_isbn2646|isbn') or {}).values()); wait = not dry and not A.DRY_RUN
    for k, it, m, i13, new, bad, hers in todo:  # hers: Hardcover has the page's number on this very book (F3296, 'Khan: Empire of Silver': Open Library calls it 'Empire of Silver')
        if left <= 0: break
        o, n = owners(A).get(i13) or [''], owners(A).get(new) or ['']
        if wait and not (owner_known(A, i13) and owner_known(A, new)) or not bad and o[0] and not E.other_title761(o[0], m['title']) or n[0] and not hers and E.other_title761(n[0], m['title']) and not world_title3321(E, n, m, here3321): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if E.isbn13_755(em.get('isbn')) != i13 or em.get('title') != m.get('title') or held_(A, Q, k, it, 'isbn', f_['media'].get('tags')) or A.undone_before(k, 'isbn', new): continue
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'isbn': new}, em, 'page_isbn2646'):
            left -= 1; m['isbn'] = new; used.setdefault(new, set()).add(k); st['page_isbn'] = st.get('page_isbn', 0) + 1; logging.info(f"   📚 '{em.get('title')}': ISBN {i13} -> {new}, the one its own file prints")


def pairs(A, E, ebooks, dry, st, only=None):
    """F2636 over the listing, from the kept answers; only numbers this tool wrote."""
    import logging
    import abs_series as Q, main_fields as MF
    by = {}; used = {}
    for i, v in numbers(A, E).items():
        for h, e in v: by.setdefault(str(h), {})[id(e)] = e
    rows = [(f"{l}_{it['id']}", it, (it.get('media') or {}).get('metadata') or {}) for l, it in ebooks]
    for k, _, m in rows: used.setdefault(E.isbn13_755(m.get('isbn')), set()).add(k)
    for k, it, m in rows:
        i13 = E.isbn13_755(m.get('isbn')); hid = str(A.hc_facts(k).get('id') or '')
        if not i13 or not hid or only is not None and it['id'] not in only or (A.journal_last(k, 'isbn') or {}).get('source') not in OURS: continue
        new = pair_edition(E, MF, m, list(by.get(hid, {}).values()), i13, lambda i: bool(used.get(i)) or bool(why(A, E, i, m.get('publisher'), {}, m)))
        new = new and by_page(A, E, MF, m, i13, new, hid)
        if not new or used.get(new) or why(A, E, new, m.get('publisher'), {}, m) or MF.held_(A, Q, k, it, 'isbn'): continue
        f_ = E.full(it['id']); em = f_['media']['metadata']
        if E.isbn13_755(em.get('isbn')) != i13 or em.get('publisher') != m.get('publisher') or MF.held_(A, Q, k, it, 'isbn', f_['media'].get('tags')) or A.undone_before(k, 'isbn', new): continue
        if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), {'isbn': new}, em, 'isbn_pair2636'):
            m['isbn'] = new; used.setdefault(new, set()).add(k); st['isbn_pair'] = st.get('isbn_pair', 0) + 1; logging.info(f"   📚 '{em.get('title')}': ISBN {i13} -> {new}, the e-book of '{em.get('publisher')}'")
