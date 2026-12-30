"""F1640 - F1645 (2026-12-25, set frisch6, 300 fresh books): who stands in the author field of a new e-book and is no author of it, and series names of the file that are another count or a cut name.
Pure rules; callers: ebook_meta (people_pass871 -> credits_pass1640, series_fix732), first_proofs.more_series, abs_ratings (book step)."""
import html, re, unicodedata
import first_run as FR

_DAY = r'(?: \d{4})?(?: ?[-–] ?(?:\d{4})?)?'
# the deed in front of the name: 'Translated from the Dutch by X', 'Cover art by X', 'Illustrations copyright © 2019 by X', 'nach der Übers. v. X', 'Aus dem Englischen von X', 'Deutsch von X'; between deed and 'by' at most six words, no other line
_DEED = {'translator': r'(?:translat(?:ed|ion)|rendered into english|ubersetz(?:t|ung)|ubers|ubertragen|ubertragung|(?:ins deutsche|deutsch)|aus dem (?:\w+ )?\w+(?:ischen|englischen))',
         'illustrator': r'(?:illustrat(?:ed|ions?|or)|(?:cover|jacket|interior|title page) (?:and \w+ )?(?:art(?:work)?|illustrations?|design|painting|images?)|artwork|drawings|illustriert|illustrationen|(?:umschlag|titel|cover)(?:illustration(?:en)?|gestaltung|bild|zeichnung|design)|zeichnungen)',
         'foreword': r'(?:foreword|introduction|introduced|afterword|preface|vorwort|nachwort|einleitung)'}
_OF = {'translator': r'(?:translator|ubersetzer(?:in)?|trans)', 'illustrator': r'(?:illustrator(?:in)?|cover artist|artist)', 'foreword': r'(?:writer of (?:foreword|introduction|afterword|preface|added commentary))'}
# words between the deed and 'by': not 'Translation of the novel by X', 'Cover based on the characters by X' - there X is who wrote it
_GAP = r'(?: (?!(?:of|des|based|novel|story|stories|roman|works?|text)\b)[^\s¶,;|]+){0,6}?'
# a line '... by X' that says none of these lets him write or edit: 'Edited by A and X', 'The Long Night by X'
RE_NO_PEN1640 = re.compile(r'translat|illustrat|cover|jacket|\bart\b|artwork|design|draw|\bmaps?\b|photo|paint|image|picture|fore ?word|introduc|afterword|preface|\bnotes?\b|ubersetz|\bubers|ubertrag|deutsch|aus dem|umschlag|titel|zeichn|bild|karte|gestalt|vorwort|nachwort|einleitung|lektor|typeset|layout|format|proof|copy ?-?edit|narrat|gelesen')
RE_PICTURES1640 = re.compile(r'(?i)\b(?:comics?|manga|graphic|picture ?books?|juvenile|children|kinder\w*|bilderb\w*)\b')


def _flat(s):
    s = ''.join(c for c in unicodedata.normalize('NFKD', str(s or '').translate({0xdf: 'ss', 0xf8: 'o', 0xd8: 'o', 0x142: 'l', 0x141: 'l'})) if not unicodedata.combining(c))  # as fold_accents: the program itself is not imported a second time
    return re.sub(r'\s+', ' ', s.lower().replace('.', ' ')).strip()


def lines1640(text):
    """The first pages (ebook_meta.epub_text889) as one line of folded text, '¶' = a new line; the file's own description is no title page."""
    raw = str(text or '').partition('<!--dc:description-->')[0]
    b = re.sub(r'(?i)</?(?:p|div|h\d|li|br|td|tr|title|head|body|html|section|header|blockquote|center|hr)\b[^>]*>', ' ¶ ', raw.replace('¶', ' '))
    return re.sub(r'(?:¶ ?)+', '¶ ', _flat(html.unescape(re.sub(r'<[^>]+>', ' ', b))))


def deed1640(text, name):
    """F1640 ('Alice im Wunderland' by 'Lewis Carroll, Antonie Zimmermann'; the file calls both 'aut', its first page 'nach der Übers. v. Antonie Zimmermann'): what the first pages say this person did, when it is nothing but a translation, pictures or a
    foreword. The library record counts, too ('Kawahara, Reki, author | abec, 1985- illustrator'). One line that lets him write ('Written and illustrated by X', 'by X', 'X, author', his name alone on a line, 'A and X') -> ''. -> role or ''"""
    b = lines1640(text) if '<' in str(text) else _flat(text); w = _flat(name).split()
    if not w or len(''.join(w)) < 4: return ''
    x = re.escape(' '.join(w)); inv = rf'{re.escape(w[-1])}, {re.escape(" ".join(w[:-1]))}' if len(w) > 1 else x; end = r'(?![\w-])' + ('' if len(w) > 1 else r'(?= ?(?:[¶,;:()|/&]|and\b|und\b|$))'); got, seen = set(), []
    for role, deed in _DEED.items():
        for m in re.finditer(rf'(?<!\w){deed}{_GAP}(?: ¶)?(?: ?:| (?:by|von|v|durch))(?: ¶)? (?:[^¶;|/]{{2,40}}?(?: and| &| und|,) )?({x}){end}', b):
            if re.search(r'(?:written|story|stories|text|words|novel|told|created|erzahlt|geschrieben|geschichte)(?: ?,| and| &| und)+ $', b[max(0, m.start() - 25):m.start()]): return ''  # 'Written and illustrated by X'
            got.add(role); seen.append(m.span(1))
    for role, of in _OF.items():
        for m in re.finditer(rf'(?<!\w)({x}|{inv}),?{_DAY},? \(?{of}\b', b): got.add(role); seen.append(m.span(1))
    if not got: return ''
    for m in re.finditer(rf'(?<!\w)(?:{x}|{inv}){end}', b):
        if any(a <= m.start() < z for a, z in seen): continue
        pre, post = b[max(0, m.start() - 40):m.start()], b[m.end():m.end() + 30]
        if re.match(rf',?{_DAY},? \(?(?:co-?)?(?:author|autor|verfasser|editor|herausgeber|hrsg)', post) or re.search(r'(?:^|¶|\bwritten|\bnovel|\bstory|\bbook|\broman|\btext|\bwords|\bauthors?) ?(?:by|von|:) (?:¶ )?$', pre) or re.search(r'¶ $|^$', pre) and re.match(r' ?(?:¶|$)', post) \
                or re.search(r'(?<!\w)(?:text )?(?:copyright )?© ?\d{4} (?:by )?$', pre) and 'illustrat' not in pre: return ''
        line = b[b.rfind('¶', 0, m.start()) + 1:m.start()]; by = list(re.finditer(r'(?<!\w)(?:by|von) ', line))
        if by and len(line) - by[-1].end() <= 60 and not RE_NO_PEN1640.search(line[max(0, by[-1].start() - 60):]): return ''
    return min(got, key=list(_DEED).index)


def off1640(names, folder, text, page=lambda rest, name: 0, hc=(), kept=lambda n: False, genres=(), key=lambda n: _flat(n)):
    """F1640: the authors without those the first pages know only by another deed (deed1640). Never the folder's author, never the last one, nobody Hardcover's record of this book credits as author (hc) or whom another book of this author here has as
    co-author (kept). The artist of a comic, a picture or children's book may be half of it ('The Gruffalo': the genres say so): he stays, a translator does not. page(rest, name): title_page1190, side by side as authors = stays. -> new list or None"""
    fw = {key(folder)}; out = list(names)
    if len(out) < 2 or not any(key(n) in fw for n in out): return None
    for n in names:
        if key(n) in fw or kept(n): continue
        r = deed1640(text, n)
        if key(n) in {key(h) for h in hc or ()} and (r != 'translator' or not fw & {key(h) for h in hc}): continue  # F2438 ('In Desert and Wilderness': Hardcover lists Max A. Drezmal without a role, the book's own page says 'translated by')
        if not r or r != 'translator' and any(RE_PICTURES1640.search(str(g)) for g in genres or ()): continue
        rest = [a for a in out if a != n]
        if page(rest, n): continue
        out = rest
    return out if len(out) < len(names) else None


def handle1641(names, folder, mates, text, known=lambda n: False):
    """F1641 ('Duskbound 1' by 'D.E. Sherman, EmergencyComplaints', volumes 2 and 3 stand here by D.E. Sherman alone): the writer's name on the web, ONE word, beside the folder's author with his full name. The owner keeps both where the library
    has both; a new volume follows the others: two or more other volumes of its series are by the folder's author, none names the other one, nor does any page of this book ('Casual Farming' by a guest called 'Actus' would). No text = no answer: both stay.
    known(name): he stands as an author at another book here ('Actus', 'pirateaba'): that is a writer, not the other name of this one.
    mates: the author lists of the series' other volumes. -> new list or None"""
    k = lambda n: re.sub(r'\W', '', _flat(n)); fw = k(folder); out = [n for n in names if k(n) == fw or not re.fullmatch(r'[^\s,]{5,}', str(n).strip()) or known(n)]
    off = [n for n in names if n not in out]
    if not off or len(str(folder).split()) < 2 or not any(k(n) == fw for n in out) or not text: return None
    m = [{k(a) for a in v} for v in mates if any(k(a) == fw for a in v)]
    if len(m) < 2 or len(m) < len(mates) or any(k(n) in v for v in m for n in off): return None
    b = re.sub(r'[^\w¶]', '', lines1640(text)); return None if any(k(n) in b for n in off) or fw not in b else out


RE_PART1704 = re.compile(r'\b(?:illustrat|translat|übersetz|cover|jacket|art\b|artwork|artist|maps?\b|design|photo|foreword|afterword|introduction|preface|vorwort|nachwort|drawings|pictures|narrat|recording|edited|editor|excerpt)')


def holder1704(names, folder, mates, text):
    """F1704 ('Battlemaster' by 'Plum Parrot', the ten other volumes stand here as 'MC Gallup, Plum Parrot'): the pen name on the cover, the real name in the copyright line ('© 2024 by Miles C. Gallup'). The owner keeps both names; a new volume gets them like
    the others. Everything has to be there: only the folder's author on the book, two or more other volumes of its series and ALL of them by the same two, and this book's own copyright line gives the rights to the second one and to nobody else
    ('Honor Road' beside volumes by Kirkham and Ross names other holders). Initials count ('MC' = 'Miles C.'). mates: the author lists of the other volumes. -> the list of the others or None"""
    k = lambda n: re.sub(r'\W', '', _flat(n)); fw = k(folder)
    if [k(n) for n in names] != [fw] or len(mates) < 2 or len({frozenset(map(k, v)) for v in mates}) != 1 or len(mates[0]) != 2 or fw not in map(k, mates[0]): return None
    other = next(n for n in mates[0] if k(n) != fw); w = _flat(other).split()
    if len(w) < 2: return None
    raw = other.replace('.', ' ').split(); ini = [c for r_, f in zip(raw[:-1], w[:-1]) for c in (f if r_.isupper() and len(r_) <= 3 else [f])]  # 'MC' -> m, c; 'Miles' stays a word
    b = re.sub(r'\(c\) ', '© ', lines1640(text)); held = []
    for y in re.finditer(r'(?:©|\(c\)|copyright)[ ©,]*(?:(?:19|20)\d\d[ ,]*)+(?:by )?([^¶]{3,60}?) ?(?:¶|,|all rights|$)', b):
        # the rights to a part of the book ('Illustrations copyright © 2012 by ...', 'Cover art ¶ © 2012 ...', '© 2012 ..., illustrator') are not the rights to the text: such a line proves nothing
        *_, up, pre = ['', *b[:y.start()].split('¶')]; up = up.strip() if not pre.strip() else ''  # the line above only when it is a heading ('Cover art'), not 'Cover design by J Caleb Design'
        if RE_PART1704.search(pre) or len(up.split()) <= 3 and RE_PART1704.search(up) or RE_PART1704.search(b[y.end(1):].split('¶')[0][:25].split('all rights')[0]): continue
        if not re.search(r'\b(?:publish|press|books|inc|llc|ltd|media|house|design|illustrat)', y[1]): held.append(y[1].split())
    if re.search(rf"(?:©|copyright)[ ©,\d]*(?:by )?{re.escape(' '.join(_flat(folder).split()))}(?!\w)", b): return None  # the folder's author holds rights himself ('Text © Isuna Hasekura 2012'): two people
    def he(h):
        if len(h) < 2 or h[-1] != w[-1]: return False
        return len(h) - 1 >= 1 and h[0][0] == ini[0][0] and all(a == b or (len(a) == 1 or len(b) == 1) and a[0] == b[0] for a, b in zip(h[:-1], ini))
    if not held or not all(he(h) for h in held): return None
    form = [tuple(v) for v in mates]; return list(max(sorted(set(form)), key=form.count))


# what Hardcover calls people who made pictures or translated (its 5,789 kept book records, 2026-12-25). 'Contributor' - the second most common of all - is a writer's story in an anthology as well as a cover: it proves nothing, nor do 'Editor', 'Introduction', 'Adapter', 'Creator'
RE_NO_WRITER1642 = re.compile(r'illustrat|cover|artist|penciller|inker|colou?rist|letterer|design|translat')


def shelf_role1642(name, shelf, key):
    """F1642: what Hardcover's own shelf of this person says: [(contributions of one book)]. An illustrator / translator / designer in five or more books, anything else (author, editor, 'Contributor') in at most one of ten -> the role, else ''. No answer (outage) = an empty shelf = ''."""
    no = yes = 0; roles = {}
    for cs in shelf or ():
        r = {str((c or {}).get('contribution') or 'Author').strip().lower() for c in cs or () if key(((c or {}).get('author') or {}).get('name')) == key(name)} - {'narrator'}
        if any(not RE_NO_WRITER1642.search(x) for x in r): yes += 1
        elif r: no += 1; x = min(r); roles[x] = roles.get(x, 0) + 1
    return max(roles, key=roles.get) if no >= 5 and yes * 10 <= no + yes else ''


def silent1642(text, folder, more):
    """F1642: do the first pages name the folder's author (they are pages that name people) and nowhere, not even by the surname, any of the others?"""
    b = f' {re.sub(r"[^a-z0-9]+", " ", lines1640(text))} '; w = lambda n: re.sub(r'[^a-z0-9]+', ' ', _flat(n)).split()
    return bool(w(folder)) and f" {' '.join(w(folder))} " in b and all(w(n) and f' {w(n)[-1]} ' not in b for n in more)


def cut_name1643(x, y):
    """F1643 ('War of the Spider' #5 in the folder "R.A. Salvatore's War of the Spider Queen", file of a shop that cuts the name): x is the beginning of y (y without its owner), two words of its own or more, one or two words short."""
    y = re.sub(r"^\S(?:.{0,38}?)['’]s?\s+(?=\S+\s+\S)", '', str(y)) if re.match(r"(?i)^.{2,40}?['’]s?\s+\S", str(y)) else str(y); a, b = FR._w(x), FR._w(y)
    if a[:1] and a[0] in ('the', 'a', 'an') and b[:1] != a[:1]: a = a[1:]
    return len([w for w in a if w not in FR._ART and w not in ('of', 'and', 'in', 'to', 'der', 'die', 'das', 'und')]) >= 2 and 1 <= len(b) - len(a) <= 2 and b[:len(a)] == a and not any(re.search(r'\d', w) for w in b[len(a):])


def too_many1645(series, aud, size, own=lambda n, z: False):
    """F1645 ('No Quarter': Audible 'The Unification War Trilogy' #2, the file's 'The Expansion Wars Trilogy' #8 stayed beside it, F1321: 'the folder's own count'): a trilogy has no volume 8. One above the size stays: the fourth book of a trilogy is common ('The Bartimaeus Trilogy' #4, 'Night Angel Trilogy' #4), and Audible's entry may be the world around it. The entry goes when Audible's series of this recording, with a whole
    number, stands beside it, and the library itself does not count that way (own(name, size): a finished book here stands above the size, joined on purpose). size(name) -> 3 or 0. -> new list or None"""
    big = lambda s: bool((z := size(str(s.get('name') or ''))) and re.fullmatch(r'\d+(?:\.0+)?', q := str(s.get('sequence') or '').strip()) and float(q) > z + 1)
    at = {str(a.get('name') or '').lower() for a in aud or () if re.fullmatch(r'\d+', str(a.get('sequence') or '').strip())}
    if not any(str(s.get('name') or '').lower() in at and not big(s) and str(s.get('sequence') or '').strip() for s in series): return None
    out = [s for s in series if not big(s) or str(s.get('name') or '').lower() in at or own(s['name'], size(s['name']))]
    return out if len(out) < len(series) else None


_NAME1820 = r"(?:[^\W\d_a-z]\w{0,2}\.|[^\W\d_a-z][\w'’-]*)(?:\s*(?<=\.)\s*(?:[^\W\d_a-z]\.)|\s+(?:(?:de|der|den|van|von|la|le|du|di|del|af|al|bin|ten)\s+)*(?:[^\W\d_a-z]\.|[^\W\d_a-z][\w'’-]*)){1,3}"  # a full stop ends the name but behind an initial
_LIST1820 = rf"{_NAME1820}(?:\s*(?:,\s*(?:and\s+|&\s*)?|\band\b|&)\s*{_NAME1820}){{0,3}}"
_SPLIT1820 = re.compile(r'\s*(?:,\s*(?:and\s+|&\s*)?|\band\b|&)\s*')
_HOUSE1820 = re.compile(r"(?i)\b(?:books?|press|publish\w*|inc|llc|ltd|limited|group|house|estate|trust|company|partnership|propert(?:y|ies)|holdings|heirs|associates|enterprises|society|institute|museum|magazine|network|productions?|pictures|films?|media|entertainment|corporation|foundation|university|studios?|times|tribune|newspaper|games?|editions?|verlag|gmbh)\b")
_HOLD1820 = re.compile(rf"(?i:©|\(c\)|copyright)[\s©,]*(?:\([cC]\)\s*)?(?:(?:19|20)\d\d(?:\s*(?:,|and|&)\s*)?)+\s*,?\s*(?i:by\s+)?({_LIST1820})(?=\s*(?:[.,;|]|(?i:all rights)|$))")
_NOVEL1820 = re.compile(rf"(?i:\b(?:adapted\s+(?:as|into)\s+a\s+novel|a\s+novel\s+adapted|novel[iy][sz]ed|noveli[sz]ation)\s+by|^\W*as\s+told\s+to)\W*\s*({_NAME1820})\s*$")

_SHELF1820 = re.compile(r'(?i)^\W*(?:also\b|(?:other|more|further) (?:\w+ ){0,3}(?:by|from)\b|(?:books|novels|works|titles|e-?books|plays) by\b|by the same author|available)')
_ART1820 = r'(?:photograph(?:s|y|ed)?|pictures|paintings|drawings|art|maps|translation|recipes)'


def _pages1820(text):
    """The first pages as lines, with their capitals; the description of the file's record is not among them."""
    t = html.unescape(re.sub(r'<[^>]+>', ' ', re.sub(r'(?i)</?(?:p|div|h\d|li|br|td|tr|title|head|body|html|section|header|blockquote|center|hr)\b[^>]*>', '\n', str(text or '').partition('<!--dc:description-->')[0])))
    return [x for x in (re.sub(r'\s+', ' ', y).strip(' *•') for y in t.split('\n')) if x]


def more1820(title, ours, text, named, same):
    """F1820 ('Surely You're Joking, Mr. Feynman!' without Ralph Leighton, 'Shadowed Souls' without Kerrie L. Hughes, 'My Own Words' without Mary Hartnett and Wendy W. Williams, 'Black Coffee' without Charles Osborne): the further authors of a book
    that Hardcover (and mostly Audible) names by the first one alone. Two witnesses, one of them the book's own pages:
    - the copyright line of the WHOLE book gives the rights to one of ours and to him ('© 1985 by Richard P. Feynman and Ralph Leighton') AND he stands there with a deed ('as told to Ralph Leighton', 'edited by Jim Butcher and Kerrie L. Hughes') or
      a record names him as an author (named: Audible's list for the recording, the file's own record; None = everybody on the line, asked for again later). The copyright alone proves nothing ('Dragonheart': 'Todd McCaffrey and Anne McCaffrey', he alone wrote it), nor a line for a part of the book.
    - the title page itself, with the title and our author right above: he made the novel out of our author's play or film ('adapted as a novel by / Charles Osborne') or wrote down what he told ('as told to Ralph Leighton').
    same(a, b): one person. -> their names as the title page writes them, or []"""
    b = _pages1820(text); out = []; ours = [o for o in ours if o]; F = lambda x: ' '.join(re.findall(r'\w+', _flat(re.sub(r"['’‘`]", '', x)))); T = F(title.split(':')[0])
    if not b or not ours: return []
    mine = lambda n: any(same(n, o) for o in ours); names = lambda s: [re.sub(r'\s+', ' ', x).strip(" .,'’") for x in _SPLIT1820.split(s) if x.strip(" .,'’")]
    good = lambda n: len(n.split()) > 1 and not _HOUSE1820.search(n)
    whole = []
    for i, l in enumerate(b):
        for m in _HOLD1820.finditer(l):
            if RE_PART1704.search(l[:m.start()].lower()) or RE_PART1704.search(l[m.end():m.end() + 25].lower()) or i and len(b[i - 1].split()) <= 3 and not l[:m.start()].strip() and RE_PART1704.search(b[i - 1].lower()): continue
            if (h_ := l[:m.start()].strip(' (')) and h_[-1] not in '.:;!|,' and T not in F(h_) and not re.search(r'(?i)\b(?:text|book|work|novel)$', h_): continue  # '“Eye of Newt” copyright © ...': one story of it
            if len(L := names(m[1])) > 1 and all(map(good, L)) and any(map(mine, L)): whole += [n for n in L if not mine(n) and not any(same(n, x) for x in whole)]
    j = ' '.join(b)
    # 'by Todd McCaffrey' on the title page, above the copyright line: he alone wrote it (behind it stands the list of stories)
    c_ = next((i for i, l in enumerate(b) if _HOLD1820.search(l)), 0)
    alone = any(re.fullmatch(rf'(?i)(?:written )?(?:by|von) {re.escape(o)}', l) and not re.match(r'(?i)(?:and|&|with|as told)\b', b[i + 1]) for i, l in enumerate(b[:c_]) for o in ours)
    rest = ''.join(f'<p>{html.escape(l)}</p>' for l in b if not _HOLD1820.search(l))  # without the line that made him a candidate
    for n in whole if not alone else ():
        # the pages call him translator / illustrator / writer of the foreword, or he is one of ours under another name
        if deed1640(rest, n) or re.search(rf"(?i)\b{_ART1820}\s+by\s+{re.escape(n)}\b", j) or re.search(rf"(?i)(?:{'|'.join(map(re.escape, [n, *ours]))})\W{{1,4}}(?:writing|published|also known)\s+as\b|\ba\.?\s?k\.?\s?a\b\.?|\bpseudonym|\bpen name", j): continue
        f = n if named is None else next((x for x in named if same(x, n)), None)
        told = re.search(rf"\b(?i:as\s+told\s+to)\s+({_NAME1820})", j); told = told and same(told[1], n) and told[1]
        ed = next((x for s in (j, *b) for m in re.finditer(rf"(?i:\b(?:edited|compiled)\s+by)\W*({_LIST1820})", s) if any(map(mine, L := names(m[1]))) for x in L if same(x, n)), None)  # F1918: also line by line, what follows may read like one more name ('... Hughes Copyright')
        if (w := told or ed or f): out.append(w if len(w) >= len(n) and not w.isupper() else n)
    line_ = lambda x: _flat(re.sub(r'(?i)^by ', '', x)); own_ = {_flat(o) for o in ours}; shelf = next((i for i, l in enumerate(b[:120]) if _SHELF1820.match(l)), 999)
    for i, l in enumerate(b[:120]):  # the title page (behind contents and praise): the deed, the title and our author close by
        z = l if re.search(rf'(?i:\b(?:by|to))\W*\s*{_NAME1820}\s*$', l) else f"{l} {(b + [''])[i + 1]}"; up = b[max(0, i - 5):i + 1]
        if not (m := _NOVEL1820.search(z)) or not good(m[1]) or m[1].lower().startswith('the ') or mine(m[1]) or not T or not any(line_(x) in own_ for x in up) or any(same(m[1], x) for x in out): continue
        # what stands right above the deed is this book: a list of his books has another one there ('Curtain', 'Black Coffee', 'novelised by Charles Osborne'). Only 'as told to' may have the subtitle between, on no such list
        d = i + (m.start() > len(l)); pre = F(z[:m.start()]) if d == i else ''; above = [x for x in b[max(0, d - 5):d] if line_(x) not in own_]
        if any(F(x).startswith(T) for x in ([pre] if pre else above[-2:] if re.match(r'(?i)\W*as\s+told', b[d]) and i < shelf else above[-1:])): out.append(m[1].strip(" .,'’"))
    return out[:3]


_ROLE3277 = re.compile(r'(?i)\b(?:edit|translat|illustrat|narrat|introduc|foreword|afterword|preface|cover|art\b|artwork|design|photo|maps?\b|adapt|abridg|praise|also|other|titles|novels|books\b|works|series|acclaim|bestsell|pictures?\b|photos?\b|paint|plates?\b|drawings?|sketch|story by|created|creator|characters?\b|bonus|material|chapters?\b|guide\b|gratitude|thanks|excerpt|essays?\b|notes?\b|interview|questions|extras?\b)')


def cased3277(n):
    """'J. A. JOHNSTONE' -> 'J. A. Johnstone', "O'NEAL" -> "O'Neal", 'MCCAFFREY' -> 'McCaffrey'; a name with small letters stays."""
    if not n.isupper(): return n
    return re.sub(r"[^\W\d_]+", lambda m: 'Mc' + m[0][2:].capitalize() if m[0].startswith('MC') and len(m[0]) > 4 else m[0].capitalize(), n)


def beside3277(title, ours, text, same):
    """F3277 ('Jackknife': 'JACKKNIFE / WILLIAM W. JOHNSTONE / WITH J. A. JOHNSTONE' on the title page; the file's record names the first one alone and Hardcover does not know the book, so nobody proposed the second): who stands on the title page
    beside one of ours, joined by 'and', '&' or 'with': one line of nothing but names ('By Scott Sigler & Matt Wallace'), or ours alone on a line and 'with X' / 'and X' on the next one. Above the copyright line, the title at most four lines above or two below;
    no line of a list, of a role or of praise. same(a, b): one person. -> [names], [] = nobody. Only a proposal: title_page889 and Hardcover's roles judge it."""
    b = _pages1820(text)[:60]; F = lambda x: ' '.join(re.findall(r'\w+', _flat(re.sub(r"['’‘`]", '', x)))); T = F(str(title or '').split(':')[0]); c = next((i for i, l in enumerate(b) if re.search(r'(?i)©|\bcopyright\b', l)), len(b)); b = b[:c]
    good = lambda n: 1 < len(n.split()) <= 4 and not _HOUSE1820.search(n) and not n.lower().startswith('the ') and re.fullmatch(_NAME1820, cased3277(n)); mine = lambda n: any(same(n, o) for o in ours)
    if not T: return []
    for i, l in enumerate(b):
        z = re.sub(r'(?i)^(?:a novel |a story |a novella )?(?:written )?by[: ]+', '', l).strip(' .'); up = b[max(0, i - 4):i]; nx = b[i + 1] if i + 1 < len(b) else ''
        if len(z) > 90 or _ROLE3277.search(l) or not any(F(x) == T or F(x).startswith(T + ' ') for x in [*up, *b[i + 1:i + 4]]) or any(_ROLE3277.search(x) and F(x) != T for x in up[-1:]): continue
        L = [x.strip(' .') if not re.search(r'\b\w\.$', x.strip()) else x.strip() for x in re.split(r'(?i)\s*,\s*(?:and\s+|&\s*)?|\s+(?:and|&|with)\s+', z)]
        if len(L) == 1 and mine(L[0]) and (m := re.match(r'(?i)(?:and|&|with)\s+(.{4,40})$', nx.strip())) and not _ROLE3277.search(nx): L.append(m[1].strip())
        if any(re.match(r'(?i)\W*(?:edit|translat|illustrat|narrat|introduc|foreword|afterword|artist|photo|pictures?\b|paintings?\b|drawings?\b|plates\b|maps?\b)', x) for x in b[i + 1:i + 3]): continue  # 'Pictures' below the names, 'Pictures by Bo Marsh'
        if 1 < len(L) <= 4 and any(map(mine, L)) and all(map(good, L)) and not any(F(x) == T or _ROLE3277.search(x) for x in L) and (new := [cased3277(re.sub(r'\s+', ' ', x)) for x in L if not mine(x)]): return new[:3]
    return []


def story3380(title, ours, text, same):
    """F3380 ('Ai! Pedrito!': 'An original story by / L. Ron Hubbard / Novelized by / Kevin J. Anderson' on the title page; the file's record and Hardcover's authors name the second alone): who thought the story out, when the book itself calls BOTH its authors. Three conditions together:
    the title page says 'story by X' and close by 'novelized by Y'; Y is one of ours; the first pages have the two in one list of 'the authors' ('Other Selected Works by the Authors' with both names behind it) or the file's own document record names both.
    'Story by' alone is no author (the film's writer in a novel after a film). same(a, b): one person. -> the name or ''"""
    b = _pages1820(text)[:400]; F = lambda x: ' '.join(re.findall(r'\w+', _flat(re.sub(r"['’‘`]", '', x)))); T = F(str(title or '').split(':')[0])
    good = lambda n: 1 < len(n.split()) <= 4 and not _HOUSE1820.search(n) and re.fullmatch(_NAME1820, cased3277(n)); neat = lambda n: re.sub(r'(?<=[^\W\d_])\.(?=[^\W\d_]{2})', '. ', n).strip(' ,*•')
    def said(i, deed):  # 'deed by X' on one line, or X alone on the next one
        m = re.fullmatch(rf'(?i)(?:{deed}) by:?\s*(.*)', b[i].strip(' .')) if i < len(b) else None
        n = neat((m[1] or (b + [''])[i + 1])) if m else ''; return n if n and good(n) else ''
    for i in range(min(len(b), 150)):
        x = said(i, r'(?:an? |the |based on an? )?(?:original )?story'); y = next((n for j in range(max(0, i - 3), i + 5) if j != i and (n := said(j, r'(?:a )?(?:novel|noveli[sz]ed|noveli[sz]ation|written)'))), '') if x else ''
        if not y or not any(same(y, o) for o in ours) or any(same(x, o) for o in ours) or not T or not any(F(l) == T or F(l).startswith(T + ' ') for l in b[max(0, i - 6):i + 10]): continue
        at = lambda n, L: any(same(neat(l), n) for l in L if good(neat(l)))
        both = any(re.search(r'(?i)\bthe authors\b', l) and len(l) < 60 and at(x, b[j + 1:j + 120]) and at(y, b[j + 1:j + 120]) for j, l in enumerate(b))
        rec = html.unescape(' & '.join(re.findall(r'(?is)<o:author>\s*(.*?)\s*</o:author>', str(text or '')))); rec = [re.sub(r'\s*\([^)]*\)|,\s*\d{4}-?(?:\d{4})?', '', p).strip(' ,.') for p in re.split(r'\s*[&;]\s*', rec)]
        if both or any(same(x, p) for p in rec if ' ' in p) and any(same(y, p) for p in rec if ' ' in p): return cased3277(re.sub(r'\s+', ' ', x))
    return ''


def witness3277(n, ours, text, named, same):
    """Review of F3277 ('Ada Quill / WITH COLOR PLATES' is no person): something besides the title page knows him as one who writes: a surname of ours ('Jackknife': the family of William W. Johnstone), the copyright line, 'About the authors' with his name behind it,
    or named: the authors of other books here, of the file's own record, of Hardcover's and Audible's records of this book."""
    w = _flat(n).split(); b = _pages1820(text)
    if any(same(n, x) for x in named or ()) or any(_flat(o).split()[-1:] == w[-1:] for o in ours): return True
    f = lambda l: ' ' + ' '.join(re.findall(r'[^\W_]+', _flat(l))) + ' '; me = f(n)
    return any(re.search(r'(?i)©|\bcopyright\b', l) and me in f(l) for l in b) or any(re.match(r'(?i)about the (?:co-?)?authors?\b', l) and any(me in f(x) for x in b[i:i + 12]) for i, l in enumerate(b))


# ------------------------------------------------------------------------------------------------ F2130 - F2132 (2026-12-26): the further author who is missing, the picture maker who is none
def alone2130(names, x, same):
    """F2130 ('World of Warcraft: Beyond the Dark Portal' in the folder 'Christie Golden': the file's own record names Aaron Rosenberg and nobody else, Hardcover's record of this book credits both; the title page is a picture, so F889 read
    'no'): a file whose ONLY author is x. A translator or illustrator stands in such a record beside the author, never instead of him. names: the authors of the file's record -> bool"""
    n = [str(a).strip() for a in names or () if str(a or '').strip()]
    return len(n) == 1 and len(_flat(x).split()) > 1 and not re.search(r'[&;/]|\b(?:and|und)\b', n[0]) and same(n[0], x)


def joined2131(desc, ours, x):
    """F2131 ('Altered Traits' by Daniel Goleman alone; Hardcover credits Richard J. Davidson as author, too, and the book's own text says 'two friends and collaborators at Harvard, Daniel Goleman and Richard Davidson'): the description names
    one of ours and him side by side, both with their full names (a middle name may be missing). Stock: 94 books whose text joins two of Hardcover's authors, all 94 have both. 'Translated by A and B', 'for fans of A and B', 'A and B's Other
    Book' (a series of names behind it) prove nothing. -> bool"""
    desc = str(desc or ''); last_ = {n.split()[-1] for n in [*(ours or ()), x] if len(str(n).split()) > 1 and len(str(n).split()[-1]) > 2}
    for w_ in last_: desc = re.sub(rf'(?<!\w){re.escape(w_)}(?=[A-Z][a-z]*\W)', w_ + ' ¶ ', desc)  # F3276 ('People of the Wolf': '... and Kathleen O'Neal GearAt the publisher's request'): two sentences without a space
    d = _flat(html.unescape(re.sub(r'<[^>]+>', ' ¶ ', re.sub(r'(?i)</?(?:b|i|em|strong|span|a|u)\b[^>]*>', '', str(desc or '').partition('─── Ratings')[0]))).replace('&', ' and ')); d = re.sub(r'\s+', ' ', re.sub(r"[^\w¶,;:()' ]+", ' ', d))
    def rx(n):
        w = re.findall(r"[\w']+", _flat(n))
        if len(w) > 2 and len(w[0]) == 1 < min(map(len, w[1:])): return re.escape(' '.join(w))  # F3276: 'W. Michael Gear', word for word
        return rf"{re.escape(w[0])}(?: [\w']+){{0,2}}? {re.escape(w[-1])}" if len(w) > 1 and len(w[0]) > 1 and len(w[-1]) > 1 else None  # F3276: "Kathleen O'Neal Gear"
    b = rx(x)
    for a in map(rx, ours or ()):
        if not a or not b: continue
        for m in re.finditer(rf"(?<!\w)(?:{a} (?:and|und) {b}|{b} (?:and|und) {a})(?![\w'])", d):
            if not _DEED2131.search(d[max(0, m.start() - 70):m.start()]): return True
    return False


_DEED2131 = re.compile(r'(?:\b(?:translat|introduc|edit|illustrat|narrat|voic|starr|read|perform|abridg|foreword|preface|afterword|adapt|ubersetz|ubertrag|vorwort|nachwort|einleit|herausgegeben|illustriert|gelesen|gesprochen|photo|pictures|drawings|art|praise|blurb|recommend)\w*(?: \w+){0,3} (?:by|from|von)|\b(?:short stories|stories|tales|poems|essays|anthology|collection|anthologie|kurzgeschichten)\b[^¶]*|\b(?:fans|readers|tradition|vein|works|books|novels|stories|likes) (?:of|von|by)|\b(?:like|wie|about|characters))\W*(?:[\w\']+[ ,]+){0,6}$')


def own_first2441(cands, authors, names, match):
    """F2441 ('Legend' by Jude Deveraux, 1996, got the genres and the year of Marie Lu's 'Legend', 2010: her record there also lists Deveraux by mistake, and it has more ratings): a record that somebody else leads goes when another one of the same
    title has our author alone and is three years older or more. Co-authors keep the record they share (its small double is not older). cands [(score, record)], names(record) -> its authors, match(ours, name) -> bool"""
    year = lambda d: int(d.get('release_year') or 0)
    own = [d for _, d in cands if (n := [x for x in names(d) if x]) and year(d) and all(match(authors, x) for x in n)] if authors else []
    return [c for c in cands if not (own and (n := [x for x in names(c[1]) if x]) and not match(authors, n[0]) and any(year(c[1]) - year(d) >= 3 for d in own))]


def role_only2437(A, n):
    """Review of F2437: role_credits.json holds every name that ever had ANY role, a foreword as well: Neil Gaiman, Stephen King, Joe Hill, Patrick Rothfuss. Who has an audiobook of his own here (AUTHOR_LINKS) is a writer, and a co-author Hardcover forgot."""
    own = _flat(n); return A.is_role_name(n) and not any(_flat(x) == own for x in tuple(A.AUTHOR_LINKS))


def abroad2437(names, lead, credited, known, key=lambda n: _flat(n)):
    """F2437 ('Die Seele will frei sein' by 'Michael A. Singer, Thomas G\u00f6rden'; Audible names the translator without a role, on six other books with it): the German edition of a book whose record at Hardcover (another title) credits the author alone,
    and the further one is known as a translator (known(name): Audible's '- translator' on another book). Hardcover's silence alone proves nothing (no_author2132). Pool of 5,416 German recordings with two names: such extras are translators, radio
    writers and directors, no single co-author. -> the names that are no authors"""
    au = {key(n) for n in credited or ()}
    if len(names) < 2 or not lead or key(lead) not in au or not any(key(n) == key(lead) for n in names): return []
    return [n for n in names if key(n) != key(lead) and key(n) not in au and len(_flat(n).split()) > 1 and known(n)]


def no_author2132(names, lead, hc, genres, no_roles, key=lambda n: _flat(n), desc=''):
    """F2132 ('The Eminence in Shadow, Vol. 2' by 'Daisuke Aizawa, Touzai', Audible names both without a role; Touzai draws): who stands beside the author of an AUDIOBOOK and is none. Only with a proof:
    (a) Hardcover's record of this very book (hc: its contributions) credits him with nothing but pictures, translation, foreword (no_roles), somebody else of ours as author: F783, which only the e-books had. A comic's artist stays.
    (b) the book's own text says it: 'illustrated by X', 'translated by X' and nothing that lets him write (deed1640); the artist of a comic, picture or children's book stays.
    Hardcover's silence alone proves nothing: 'Factfulness' without Ola Rosling, 'The Coming Wave' without Michael Bhaskar, 'What Do You Care What Other People Think?' without Ralph Leighton, and 'World of Warcraft: Traveler' without its
    illustrator Samwise Didier look the same, and so does the second writer, or the real name beside the pen name, of a light novel (review: such a part was cut). Never the author of the folder (lead). -> [(name, why)]"""
    r = {}
    for c in hc or ():
        if isinstance(c, dict) and (n := (c.get('author') or {}).get('name')) and 'contribution' in c: r.setdefault(key(n), set()).add(str(c.get('contribution') or 'Author').strip().lower())
    au = {k for k, v in r.items() if v & {'author', 'writer', 'co-author'}}
    if len(names) < 2 or not any(key(n) in au for n in names): return []
    g_ = [str(g).strip() for g in genres or ()]; light = any(re.fullmatch(r'(?i)light novels?', g) for g in g_); comic = any(re.search(r'(?i)\b(?:comics?|manga|graphic)\b', g) for g in g_) and not light; out = []  # a light novel is prose: its artist drew
    text = str(desc or '')
    for i, n in enumerate(names):
        k = key(n)
        if not k or k in au or k == key(lead) or not i and not lead: continue
        d = deed1640('<p>' + text + '</p>', n) if len(_flat(n).split()) > 1 else ''
        if r.get(k) and r[k] <= set(no_roles) and not (comic and 'translator' not in r[k]): out.append((n, f"Hardcover credits him here only as {', '.join(sorted(r[k]))}"))
        elif 'editor' not in r.get(k, ()) and (d == 'translator' or d and not any(RE_PICTURES1640.search(g) for g in g_ if not light)): out.append((n, f"the book's own text knows him as {d}"))
    return out if len(out) < len(names) else []


# ------------------------------------------------------------------------------------------------ F2340 (2026-12-26, owner: illustrators are no authors, the finished books too)
RE_ART2340 = re.compile(r'(?i)illustrat|\bpainter\b|\bartists?\b|\b(?:graphic|cover|book) designer')
# who draws comics often writes them, too; game designers write the novels of their games, fighters, musicians, scientists and photographers their lives and travels: such a co-author is a real one
RE_PEN2340 = re.compile(r'(?i)writer|novelist|author|poet|journalist|editor|comic|cartoon|manga|\bgames?\b|martial|recording|music|singer|\brap|hip.?hop|make-?up|performance|escape|photograph|direct|actor|actress|explorer|scien|histor|professor|academic|scholar|naturalist|architect|activist|producer|animat')


def drawn2340(names, lead, roles, genres, elsewhere, same):
    """F2340 ('World of Warcraft: Traveler' by 'Greg Weisman, Samwise Didier'): who may be the illustrator of a finished book although no source gives him a role HERE: a further author Hardcover's record of this very book does not know, neither
    as author nor otherwise, while it calls the folder's author (lead) its author. Hardcover's silence alone is no proof (F2132: Ola Rosling, Michael Bhaskar), the caller asks who he is (artist2340). Not in comics, manga and picture books, not in an
    anthology (four names and more), nobody who stands at another title here (elsewhere(name)). roles: [[name, role]] of the record, None = not known. -> [names]"""
    n = [x for x in names if x]
    if not 2 <= len(n) <= 3 or not roles or not any(same(lead, x) for x in n) or not any(r == 'author' and same(lead, x) for x, r in roles) or _KINDS2340(genres): return []
    return [x for x in n if not same(lead, x) and len(_flat(x).split()) > 1 and not any(same(x, y) for y, _ in roles) and not elsewhere(x)]


def unlisted2990(names, lead, authors, file, helpers, genres, elsewhere, same):
    """F2990 ('Kiki and the New Magic': Audible lists Joe Todd-Stanton beside Eiko Kadono without a role): a further author only the shop names. The e-book's own file (file: its names) lists the author AND a helper of this very book (helpers: whom Audible credits as translator ...),
    so it names everybody who worked on it, but not him; Hardcover's record (authors) has the author and not him either. A file without a helper proves nothing ('Factfulness' names Hans Rosling alone).
    Files and records join names in every way ('Wendy W. Williams [Ruth Bader Ginsburg]', 'Fuse and Mitz Vah', 'Jim Butcher/Kerrie L. Hughes', 'Steven Levitt;Stephen] ...'): his surname as a word anywhere in them keeps him. Kinds of books and names as in F2340. -> [names]"""
    n = [x for x in names if x]; has = lambda x, xs: any(same(x, y) for y in xs or ()); words = lambda x: [w for y in re.findall(r'\w+', str(x or '')) for w in _flat(y).split()]; said = {w for x in [*authors, *file, *helpers] for w in words(x)}
    last = lambda x: next((w for w in reversed(words(x)) if w not in ('jr', 'sr', 'ii', 'iii', 'iv', 'phd', 'md')), '')
    if not 2 <= len(n) <= 3 or not has(lead, n) or not has(lead, authors) or not has(lead, file) or not any(has(h, file) and not has(h, n) for h in helpers) or _KINDS2340(genres): return []
    return [x for x in n if not same(lead, x) and len(_flat(x).split()) > 1 and not has(x, authors) and not has(x, file) and not has(x, helpers) and last(x) not in said and not elsewhere(x)]


def _KINDS2340(genres): return any(re.search(r'(?i)\b(?:comics?|manga|graphic|picture ?books?|bilderb\w*|anthology|anthologies|art)\b', str(g)) for g in genres or ())


def named2340(name, text):
    """The book's own text speaks of him, and not as the one who drew: then he is more than its illustrator."""
    w = _flat(name).split(); t = _flat(re.sub(r'<[^>]+>', ' ', str(text or '')))
    return bool(w) and len(w[-1]) > 2 and any(not re.search(r'illustrat|\bart(?:work)? by|\bdrawn|drawings|\bartist', t[max(0, m.start() - 60):m.end() + 40]) for m in re.finditer(rf'\b{re.escape(w[-1])}\b', t))


def artist2340(name, found, year='', facts=False):
    """Wikidata's search for this name ([{'label', 'description'}]) -> True: everybody called so is an artist / illustrator and nothing else. The same question as graphic_audio.artist (F1974), but asked of namesakes, too: a writer Wikidata does not know shares his name with a painter
    more often than one thinks ('Peter Straub, German painter', 'Charles Soule, American artist (1809-1869)', both beside the novelists of our books). So: no second person of another trade or without a description, nobody who was dead or not grown up when the book came out (year).
    facts: a non-fiction book, where artists are real co-authors: only an illustrator."""
    k = lambda s: re.sub(r'\W', '', _flat(s)); d = [str(x.get('description') or '') for x in found or () if isinstance(x, dict) and k(x.get('label')) == k(name)]
    d = [x for x in d if not re.search(r'(?i)\b(?:family|given|male|female|unisex) name\b|disambiguation|surname', x)]; y = int(m[0]) if (m := re.search(r'(?:19|20)\d\d', str(year or ''))) else 0
    def lived(x):
        ys = [int(v) for v in re.findall(r'\b1\d{3}\b|\b20\d\d\b', x)]
        return not ys or len(ys) == 1 and ys[0] >= 1900 and (not y or y - ys[0] >= 16) and not re.search(r'(?i)\bdied|†|-\s*\d{4}\)|–\s*\d{4}\)|century', x) or len(ys) == 2 and bool(y) and ys[0] + 16 <= y <= ys[1] + 5
    return bool(d) and all(RE_ART2340.search(x) and not RE_PEN2340.search(x) and lived(x) and 'century' not in x and (not facts or 'illustrat' in x.lower()) for x in d)


def filled2732(doc, cands, targets, authors_of, match):
    """F2732 ('Legacy' by James Kerr: Hardcover has a stub 'Legacy' with 5 readers and 'Legacy: What the All Blacks Can Teach Us ...' with 58): the short record won for its title, and with it subtitle, year and ratings of the real one were lost. The record whose title goes on behind ours, by the same
    author, is taken when the bare one is a stub (fewer than 20 readers) and has not a fifth of its readers. A set, a volume, a workbook is another book (they did not pass hc_acceptable). -> the record or None"""
    n = lambda d: int(d.get('users_count') or 0); f = lambda t: re.sub(r'[\W_]+', ' ', str(t or '')).strip().lower(); t = f(doc.get('title'))
    if n(doc) >= 20 or t not in {f(x) for x in targets or []}: return None
    more = [d for _, d in cands if d is not doc and ': ' in str(d.get('title') or '') and f(str(d['title']).split(': ', 1)[0]) == t and len(f(str(d['title']).split(': ', 1)[1]).split()) >= 3 and n(d) >= 10 and n(d) >= 5 * n(doc)
            and not re.search(r'(?i)\b(?:workbook|summary|study guide|graphic|companion|adapted|young readers|box(?:ed)? set|collection|omnibus|vol(?:ume)?|book|part)\b', d['title']) and match(authors_of(doc), ', '.join(a for a in authors_of(d) if a))]
    return max(more, key=n) if more else None
