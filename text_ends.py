"""F2450 - F2452 (2026-12-26, live sample 2: 112 descriptions ended with '© Terry Pratchett 1983 (P) Penguin Audio 2022'): what stands behind the text of a description and is no word about the book. Only whole last lines / last sentences, every
one of them by its FORM (names and the small words of such a line); a sentence about the story has verbs and stays.
  F2450 rights ('TM & ©2023 Wizards of the Coast LLC', '(P)2003 Penguin Audiobooks') and credits (cover, photographer, music, production house). The (P) year is the proof for the year of a recording: `rights` hands it to audio_year (heard2450) before it goes.
  F2632 the notice of the translation's house, the advertisement for another book, a reading order (RE_ENDS2632).
  F2451 'Follow the author on his blog', a row of the author's addresses.
  F2452 a list of the author's other books: a heading and nothing but titles behind it. RE_SURE: headings said nowhere else, also behind the name under a quote; RE_ROW: 'A • B • C' in capitals without one. A list of what is IN the book ('Stories include: ...') stays.
Pure rules, no request; called by abs_ratings.tidy940, the one place every text of both kinds goes through."""
import html as _h, re

_C = r'(?:©|℗|\((?:c|C|p|P)\)|[Cc]opyright\b|COPYRIGHT\b)'
_CAP = r"(?:[^\W\d_a-zß]|[(“\"'‘]*[^\W\d_a-zß])[^\s]*"  # a word with a capital
RE_YEAR = re.compile(r'(?:19|20)\d\d|18\d\d')
_LOW = frozenset("by and of the all rights reserved used under authorization published in an a afterword introduction foreword first edition audio license to for with from original idea u.s. is are or registered trademark trademarks elsewhere artwork "
                 "cover art and/or other countries used permission reserved. le von und der de la du van den".split())
_LOWSET = lambda t: {w.strip('.,;:()\'"’') for w in re.findall(r"(?<![\w’'-])[a-zäöüß][\w./’'-]*", t)}
RE_RIGHTS = re.compile(rf"(?:(?:TM|™|®) ?& ?)?{_C}\s*[^\n]{{3,320}}|(?:19|20)\d\d by (?:{_CAP} ?|and ){{2,8}}℗[^\n]{{3,120}}"
                       rf"|(?:Motion Picture |Cover )?Artwork ©\s*(?:19|20)\d\d[^\n]{{3,200}}|[^\n]{{3,160}}(?:®|™)[^\n]{{0,80}} (?:is a|are) (?:registered )?trademarks? of [^\n]{{3,120}}")
RE_CREDIT = re.compile(rf"(?:(?:Original |Front )?[Cc]over (?:[Aa]rt(?:work)?|[Dd]esign|[Pp]hoto(?:graph)?|[Ii]mage|[Ii]llustration|[Cc]redit)s?(?: (?:&|and) [Dd]esign)?|Photographer(?: Credit)?|Photo(?:graph)?(?:y| [Cc]redit)|Author [Pp]hoto(?:graph)?)\s*(?:by|copyright|:|©)[^\n!?]{{3,250}}"
                       r"|(?:Introductory|Theme|Intro) music (?:from|by|composed)\b[^\n!?]{3,300}|Music for the [Aa]udio [Ee]dition:[^\n!?]{3,250}")
RE_MADE = re.compile(rf"(?:An? |a )?(?:{_CAP} ){{1,3}}(?:[Aa]udio(?:book)? )?[Pp]roduction (?:from|of|by) (?:{_CAP}|&|/|of|and| )+\.?"
                     r"|This audio ?book is (?:expertly )?(?:read|narrated|performed) by [^\n.!?]{3,80}\. It was produced and published by [^\n!?]{3,160}|(?:It|This audio ?book) was produced and published by [^\n!?]{3,160}")
_NET = r"(?:blog|web ?site|twitter|facebook|instagram|youtube|tik ?tok|patreon|discord|goodreads|bluesky|www\.|https?:|@\w|\w\.(?:com|net|org|co\.uk|de)\b)"
RE_FOLLOW = re.compile(rf"(?:(?:You can )?(?:[Ff]ollow|[Ff]ind|[Vv]isit|[Cc]onnect with|[Ll]ike) (?:the author|him|her|them|me|us|(?:{_CAP} ?){{1,4}}|[\w.-]+\.(?:com|net|org|co\.uk|de)\b|(?:his|her|the author's) (?:web ?site|blog))|(?:Read|Find out|Learn) more (?:about (?:it|him|her|the author|the series) )?(?:at|on))"
                       rf"(?=[^\n]*(?i:{_NET})|(?<=\.com)|(?<=\.net)|(?<=\.org))[^\n!?]{{0,140}}")
_SITE = r"(?:Instagram|Twitter|Facebook|Patreon|Newsletter|Blog|You ?Tube|Discord|Forum|Web ?site|Email|FB|Amazon [Aa]uthor [Pp]age|Facebook [Aa]uthor [Pp]age)"
RE_SITES = re.compile(rf"{_SITE}(?: and {_SITE})?(?:: | - )(?=[^\n]*(?:@\w|\w\.com))[^\n]{{3,700}}")
RE_LIKE = re.compile(rf"[Pp]lease (?:like|LIKE) (?:{_CAP} ){{1,3}}on (?:FB|Facebook)\.[^\n]{{0,160}}")
_END = r"[.!?…:\"”“»«’'‘)\]*★]"
# F2452. The heading may be a sentence, behind it stand titles only
_KIND = r"(?:[Ss]eries|SERIES|[Tt]rilogy|[Dd]uology|[Ss]aga|[Cc]hronicles?|[Cc]ollection|[Cc]ycle|[Qq]uartet)"
RE_HEAD = re.compile(rf"(?:Also (?:by|from|in) (?:the )?(?:{_CAP} ?)+(?i:series)?|(?:The )?[Oo]ther (?:books|titles|novels) in (?:the )?[^\n.!?:]{{3,60}}?(?:{_KIND}(?: include)?(?: \(in chronological order\))?|(?=[:\n]))|(?:The )?(?:(?:[Oo]ther )?[Bb]ooks|[Oo]ther (?:{_CAP} )?(?:books|titles|novels)) by (?:{_CAP} ?){{1,4}}"
                     rf"|(?:(?:The )?(?:complete|full|Complete|Full) list of |The )?[Bb]ooks in (?:the|this) (?:(?=series:)|[^\n.!?:]{{3,60}}?){_KIND}(?: include)?|Look for (?:more books in |all the books in |the whole |the other books in )?(?:the )?(?:blockbuster |bestselling )?[^\n.!?:]{{0,50}}?{_KIND}"
                     rf"|Don['’]t miss (?:any of|the other (?:books|novels) in|the rest of) [^\n!?:]{{3,80}}?{_KIND}|The (?:(?!The ){_CAP} |of |the |and ){{1,7}}{_KIND})\s*:?")
RE_OF = re.compile(r"(?:(?:BOOK (?:\d+|ONE|TWO|THREE|FOUR|FIVE|SIX|SEVEN|EIGHT|NINE|TEN) (?:OF|IN) THE [A-Z&' ’]{3,50} SERIES|Book (?:\d+|One|Two|Three|Four|Five|Six|Seven|Eight|Nine|Ten) (?:of|in) the (?:[A-Z][\w'’&]* ){1,5}Series)\s*)$")
# Review of 2026-12-26: 130 more books kept their list ('The Expanse', 'The Wheel of Time', Orbit's 'For more from <author>, check out:'). These headings are said nowhere else, so they may follow the name under a quote, too ('—NPR The Green Bone Saga Jade City ...')
_W = rf"(?:(?!The |THE ){_CAP}(?<![.!?…”\",:]) |of |the |and |& )"
_SERIES = r"(?:(?:[Ss]eries|SERIES|[Tt]rilogy|[Ss]aga|[Ss]equence|Memoirs)\b)"
RE_SURE = re.compile(rf"(?:Books in the series:|For more from (?:{_CAP} ?){{1,5}}check out:(?:\s*Novels in the [^\n.!?:]{{3,30}} world)?|Don['’]t miss (?:any of|the other|the rest of) [^\n.!?:]{{3,90}}(?:{_SERIES}|[Nn]ovels):|Look for all (?:of )?[^\n.!?:]{{3,80}}(?:{_SERIES}|[Nn]ovels):|Read the [^\n.!?:]{{3,60}}{_SERIES}:"
                     rf"|Don['’]t miss (?:these other|any of the) [^\n.!?:]{{3,60}}of Star Wars: The High Republic!|The (?:(?:full|complete) )?(?:series|{_W}{{1,5}}(?:series|collection)),? in order(?:, includes)?:|(?:Reading|Listening) Order:(?=\s*(?:Book )?#?1\b)|Other Series by (?:{_CAP} ){{1,4}}(?=\w+ #1 )"
                     rf"|(?:THE|The)(?: Books of The)? {_W}{{1,6}}{_SERIES}(?: includes)?:?(?=\s)|{_W}{{1,6}}{_SERIES}(?=\s+(?:1\. |#1 |Book 1\b))|Lady Astronaut(?=\s+The Calculating Stars\b)|(?:Hugo Award Winner for Best Series )?The Expanse(?=\s*Leviathan Wakes)|The Wheel of Time®(?=\s+New Spring\b)|THE ENDER UNIVERSE(?=\s+Ender\b)|The Final Architecture(?=\s+Shards of Earth\b))")
RE_BARE = re.compile(rf"(?<=[.!?…] ){_W}{{1,5}}{_SERIES}(?=\s)")  # '... before they are hanged. First Law Trilogy The Blade Itself ...'
RE_PRAISED = re.compile(rf"(?:[”\"’'“]\s*[—–-]+\s*|\s[—–-]+\s?)(?:{_CAP} ?|of |the |and |& ){{1,8}}(?:, \d+ Stars)?$|AWARD FOR [A-Z ]{{3,40}}, 20\d\d$")  # the name under a quote
RE_ROW = re.compile(rf"(?!{_END}|\s)[^a-zß•|\n]{{3,60}}(?:\s*[•|]\s*[^a-zß•|\n]{{3,60}}){{2,}}$"); RE_AWARD = re.compile(r"(?i)best ?sell|award|winner|finalist|prize|listed|best |book of|notable|pick\b|selection|editors|million|named|now a|season|series")
_TITLE = frozenset("a an the of and in to for with on at by from or & vol. vol book books other titles novels novel novella series include includes short story stories trilogy collection vs. vs saga chronicles part no is de la le du des und der die das im am von - – — • ● · | bis as novellas omnibus together forthcoming coming soon".split())


def lines(html):
    """The text as the reader sees it, one line per paragraph / break, and for each character the place in the HTML it comes from."""
    out, at = [], []
    for m in re.finditer(r'(?s)<[^>]*>|&(?:#?\w{1,8});|.', html or ''):
        s = m[0]
        if len(s) > 1 and s[0] == '<': s = '\n' if re.match(r'(?i)</?(?:p|br|div|li|ul|ol|h\d)\b', s) else ''
        elif len(s) > 1: s = _h.unescape(s)
        elif s == '\n': s = ' '
        for c in s: out.append(' ' if c == '\xa0' else c); at.append(m.start())
    return ''.join(out), at


def cut(html, at):
    """The HTML up to this place; what was open there is closed, what is empty then goes."""
    t, open_ = html[:at], []
    for m in re.finditer(r'<(/?)([a-zA-Z]\w*)\b[^>]*?(/?)>', t):
        n = m[2].lower()
        if n in ('br', 'hr', 'img') or m[3]: continue
        if not m[1]: open_.append(n)
        elif n in open_: del open_[len(open_) - 1 - open_[::-1].index(n):]
    t += ''.join(f'</{n}>' for n in reversed(open_))
    while (n_ := re.sub(r'(?i)<(p|b|strong|i|em|u|span|div|li|ul|ol)\b[^>]*>(?:\s|&nbsp;|<br\s*/?>)*</\1>|(?:\s|&nbsp;|<br\s*/?>)+$|(?:\s|&nbsp;|<br\s*/?>)+(?=(?:</\w+>)+$)', '', t)) != t: t = n_
    return t


def drop(html, i, j, at):
    """The HTML without the characters i to j of `lines`; the tags between them stay, what is empty then goes, and a break or space it leaves at the start of its paragraph."""
    a, b = at[i], at[j] if j < len(at) else len(html); t = html[:a] + ' ' + ''.join(re.findall(r'<[^>]+>', html[a:b])) + html[b:]
    while (n_ := re.sub(r'(?i)<(p|b|strong|i|em|u|span)\b[^>]*>(?:\s|&nbsp;|<br\s*/?>)*</\1>|(?<=<p>)(?:\s|&nbsp;|<br\s*/?>)+|^(?:\s|&nbsp;|<br\s*/?>)+|(?:\s|&nbsp;)+(?=</p>)|(?<=\s) |(?:\s|&nbsp;|<br\s*/?>)+$', '', t)) != t: t = n_
    return re.sub(r'(?i)^((?:<(?:p|b|strong|i|em|u|span)\b[^>]*>)+)\s+', r'\1', t)


# F2632 (live sample 3): the notice of a translation's house, the advertisement for the author's next book or for the other books of the world, a reading order. Whole endings only, each known by its form; 'Don't miss the start of this ... series', 'Don't miss
# book two of ...' speak of the book itself and stay.
_BOOKROW = r"[^\n.!?]{3,60}(?:\s*[•|]\s*[^\n.!?•|]{3,60}){1,8}"
RE_ENDS2632 = tuple(re.compile(x) for x in (
    r"Text copyright (?:© ?)?(?:19|20)\d\d by [\s\S]{3,700}English translation rights arranged with [^\n]{3,120}",
    rf"(?:After the landmark [^\n!?]{{3,80}}, the epic saga of [^\n.!?]{{3,40}} continues with [^\n!?]{{3,60}}\s?\.\s+)?Then don['’]t miss the (?:sequel|prequel) trilogy, [^\n.!?]{{3,120}}!",
    rf"Don['’]t miss (?:{_CAP} ){{1,4}}(?:epic |thrilling |bestselling )?new (?:trilogy|series|duology) [^\n.!?]{{3,90}}!\s+[A-Z][A-Z' ’]{{4,40}}\s[^.!?]{{3,160}}",
    rf"Look for (?:the modern fantasy classics of|the entire trilogy of) [A-Z][A-Z' ’]{{4,40}}:\s+{_BOOKROW}\s+And [^\n.!?]{{3,40}}adventures (?:continue|begin) in [A-Z][A-Z' ’]{{4,40}}:\s+{_BOOKROW}",
    rf"(?:Look for|Don['’]t miss) (?:{_CAP} ){{1,5}}?(?:(?:latest|bestselling|brand|thrilling|gripping),? )*(?:new|latest|next|bestselling) (?:(?:[a-z]+ )?(?:book|novel|thriller|memoir|collection)), [^\n.?“”]{{2,80}}!",
    r"Don['’]t miss the new (?:novella|novel|short story) by [^\n.!?“”]{3,40}, [“\"][^\n“”\"]{2,60}[”\"],? featured in [^\n!?]{3,140}",
    r"Don['’]t miss the continuation of this epic saga: [^\n!?]{3,120} available (?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, 20\d\d",
    r"Don['’]t miss all of the [^\n.!?]{3,70} adventures!",
    rf"(?:{_CAP} ){{1,4}}new (?:biography|book|novel), [^\n.!?]{{2,80}}?\s?, will be published by [^\n!?]{{3,80}}(?:19|20)\d\d\.?",
    r"(?:For those who do wish to [^\n.!?]{3,80}, )?two reading options exist:\s*Order of Publication:[\s\S]{10,900}",
    r"Music for the [Aa]udio [Ee]dition:\s*[^.!?]{3,300}",  # 'Lab Girl': one line for each musician
))


def _ad2632(p, floor):
    """Where such an ending begins that reaches to the end of p, or -1."""
    if not re.search(r"arranged with|['’]t miss|Look for|will be published|reading options|Music for the", p[floor:]): return -1
    at = [m.start() for rx in RE_ENDS2632 for m in rx.finditer(p, floor) if not p[m.end():].strip() and (not m.start() or re.search(rf'(?:{_END}|\n)\s*$', p[:m.start()]))]
    return min(at, default=-1)


def titles(t):
    """Nothing but titles: every word has a capital, is a number or one of the small words inside titles."""
    w = re.findall(r'\S+', re.sub(r'[()\[\],;:/“”"*\u200b]', ' ', t))
    return bool(w) and sum(x[0].isupper() for x in w) >= 1 and all(x.lower() in _TITLE or re.fullmatch(r"#?\d[\d.]*(?:st|nd|rd|th)?|[*/&]|['‘’]*[^\W\d_a-zß].*|\W+", x) for x in w)


def rights_line(t, first=False):
    """'© Ransom Riggs 2021 (P) Penguin Audio 2021': names, years, the small words of a notice."""
    t = t.strip()
    if first and re.fullmatch(rf"(?:{_CAP} ){{1,5}}?©\s*(?:19|20)\d\d[^\n!?“”]{{3,200}}", t) and _LOWSET(t) <= _LOW: return True  # 'American Gods ©2015 FremantleMedia ...': only as a line of its own ('... real of fantasies' Independent ©2013' is the source of a quote)
    if not RE_RIGHTS.fullmatch(t) or not (RE_YEAR.search(t) or re.search(r'®|™', t)) or re.search(r'[!?“”]', t): return False
    return _LOWSET(re.sub(r'\([cp]\)|\b\w+\.com\b', '', t)) <= _LOW


def _starts(line):
    """Where a unit may begin in the last line: its start, behind the end of a sentence, and before a (P) / © in front of which 'Read by <name>' stands."""
    yield 0
    for m in re.finditer(rf"(?:(?<={_END})|(?<=\. \.)|(?<=\.\.))\s+(?=\S)", line): yield m.end()
    for m in re.finditer(rf"(?<=\S)\s+(?=(?:TM ?& ?)?(?:©|℗|\([cCpP]\)\s*\d{{4}}|\([cC]\)|\([pP]\) (?=[A-Z])|Copyright \d{{4}}|Motion Picture Artwork ©))", line): yield m.end()


def _unit(rest, first=False):
    if rights_line(rest, first): return 'rights'
    if RE_CREDIT.fullmatch(rest) or RE_MADE.fullmatch(rest): return 'credit'
    if RE_FOLLOW.fullmatch(rest) and not re.search(r'[.!?] [A-Z]', rest) or RE_SITES.fullmatch(rest) or RE_LIKE.fullmatch(rest): return 'follow'
    return ''


def _list(p, floor):
    """Where a list of other books begins that reaches to the end of p, or -1."""
    for m in re.finditer(rf"(?:^|\n|{_END}|\s)\s*(?=(?:Also|The|Other|Books|Look|Don)\b)", p[floor:]):
        i = floor + m.end(); h = RE_HEAD.match(p, i)
        if not h: continue
        rest = p[h.end():]; before = p[:i].rstrip(' ')
        if len(rest) > 1600 or not (before.endswith(('\n', ' -', ' –')) or re.match(r'\s*Book 1\b', rest) or re.search(rf'{_END}$', before) or (o := RE_OF.search(p[:i])) or h[0].startswith(('Other ', 'Also by'))): continue
        if h[0].startswith('The ') and not (h[0].rstrip().endswith(':') and (re.search(r'\n|\bBook \d|\(Book|•', rest) or len(rest.split()) >= 6)): continue  # 'The Iron Druid Chronicles:' - a sentence begins like that, too
        if len(re.findall(r'[^\W\d_]\w+', rest)) < 2 and not (h[0].startswith('Also ') and len(h[0].split()) >= 6) or rest.strip() and not titles(rest): continue
        o = RE_OF.search(p[:i]); return o.start() if o else i
    for h in (*RE_SURE.finditer(p, floor), *RE_BARE.finditer(p, floor)):
        i, rest, before = h.start(), p[h.end():], p[:h.start()].rstrip(' ')
        if i and not p[i - 1].isspace() and not h[0].startswith('For more') or len(rest) > 1600 or not titles(rest) or len(re.findall(r'[^\W\d_]\w+', rest)) < 3 or re.search(r"(?i)best ?sell|award|winner|finalist|prize", rest): continue
        if re.match(rf'{_W}{{1,6}}{_SERIES}$', h[0]) and not h[0].startswith(('The ', 'THE ')) and RE_PRAISED.search(before[-120:]): continue  # '—George R. R. Martin Safehold Series 1. ...': where the name ends is not to be seen
        if not re.search(r'[:!]$|®$|check out:', h[0]) and not re.match(r'\s+(?:1\. |#1 |Book 1\b)', rest) and not h[0].startswith('Lady ') and not ((not before or before.endswith('\n') or re.search(rf'{_END}$', before) or RE_PRAISED.search(before[-120:])) and ' by ' not in rest): continue  # 'The Green Bone Saga Jade City Jade War ...'
        o = RE_OF.search(p[:i]); return o.start() if o else i
    if (m := RE_ROW.search(p, floor)) and re.search(rf'(?!:){_END}\s+$', p[:m.start()]) and not RE_AWARD.search(m[0]): return m.start()  # 'A GAME OF THRONES • A CLASH OF KINGS • ...'
    return -1


def tail(html, least=200):
    """-> (the text without these lines at its end, what went, last one first)."""
    out, went = html or '', []
    if not out or not re.search(r"©|℗|\([cCpP]\)|[Cc]opyright|®|™|[Cc]over|Photo|[Mm]usic|roduction|produced|ollow|isit|ike|onnect|more|@|\.com|Also|ther|ooks|series|Look|miss|The |[Ss]eries|SERIES|rilogy|TRILOGY|[Ss]equence|[Ss]aga|Memoirs|Order|UNIVERSE|published|[•|]", out[-1500:]): return html, went
    for _ in range(8):
        p, at = lines(out); p = p.rstrip(); k = p.rfind('\n') + 1; line = p[k:]; cut_ = None
        if not line.strip(): break
        k += len(line) - len(line.lstrip()); line = p[k:]
        for s in _starts(line) if len(line) < 6000 else (0,):
            if (u := _unit(line[s:].strip(), not s)): cut_ = (k + s, u); break
        if (i := _ad2632(p, max(0, len(p) - 1700))) >= 0 and (not cut_ or i < cut_[0]): cut_ = (i, 'advert')  # F2632
        if not cut_ and (i := _list(p, max(0, len(p) - 1700))) >= 0: cut_ = (i, 'list')
        if not cut_: break
        n = cut(out, at[cut_[0]]); left = lines(n)[0].strip()
        if re.search(r'[.!?…”"]\s*[-–]$', left): n = cut(n_ := re.sub(r'\s*[-–]((?:\s|</\w+>)*)$', r'\1', n), len(n_))
        if u_ := re.search(r'(?:\s*--)?\s*Copyright$', left):  # 'the Trilogy.Copyright © 2004 Phillips & Nelson Media': the word stood glued to the sentence
            t_, at_ = lines(n); n = cut(n, at_[len(t_.rstrip()) - len(u_[0])])
        if len(re.sub(r'\s+', ' ', left)) < least: break
        went.append((cut_[1], p[cut_[0]:].strip())); out = n
    # a notice in a line of its own in front of a last quote ('Pyramids')
    if '©' in out or '℗' in out or '(P)' in out:
        def own(m):
            t = lines(m[0])[0].strip()
            if len(t) < 330 and re.match(r'(?:TM ?& ?)?(?:©|℗|\([cCpP]\))', t) and rights_line(t): went.append(('rights', t)); return ''
            return m[0]
        n = re.sub(r'(?is)<p\b[^>]*>(?:(?!</p>|<p\b|<br).)*</p>\s*', own, out)
        if n != out and len(re.sub(r'\s+', ' ', lines(n)[0]).strip()) >= least: out = n
    return (out if went else html), went


RE_P = re.compile(r'(?i)(?:\(\s*p\s*\)|℗|&#8471;|&#x2117;)[^\n]{0,80}?(?:19|20)\d\d')


def rights(html):
    """The piece of a text that names the year of the recording, with the reader in front of it ('Read by William Dufris (p) 2006 Tantor, Inc'), or ''."""
    p = lines(html)[0]; m = [x for x in RE_P.finditer(p)]
    return re.sub(r'\s+', ' ', p[max(0, m[0].start() - 60):m[-1].end()]).strip()[-300:] if m else ''


# F2454, e-books alone (their text is often the one of the recording): one word turns the sentence into the printed one - and a sentence that speaks of the recording only goes
SWAP2454 = tuple((re.compile(a), b) for a, b in (
    (r"\b([Cc]asual|[Aa]ny|[Dd]ear|(?:[Ee]very|[Aa]ll) \w+|[Ee]very) listener\b(?! (?:to|in the (?:room|audience)))", r"\1 reader"), (r"(?<=\breader will )((?:[^.!?<]){0,60}) for having listened to(?=[.!])", r"\1 for having read"),
    (r"\b(essential|exhilarating|compelling|required|mandatory|compulsive) listening\b", r"\1 reading"), (r"(?<=n[’']t you )listening(?= already)", "reading"), (r"(?<=meant to be )(?:heard|listened to)(?= (?:following|after|before|in order))", "read"),
    (r"(?<=[Ii]ntroduction) audio ?book\b", ""), (r"\b([Ss]eine|[Ii]hre|[Dd]ie) Hörerinnen und Hörer\b", r"\1 Leserinnen und Leser"), (r"\b((?:entführt|nimmt|zieht|fesselt|hält|begeistert|überrascht)\b[^.!?<]{0,60}\b(?:seine|ihre|die)) Hörer\b", r"\1 Leser"),
    (r"(?:(?<=[.!?…] )|(?<=>)|^)(Listen|LISTEN) (?=(?:to|TO) (?:[Ii]t|IT) (?:[Bb]ecause|BECAUSE)\b)", lambda m: 'READ\0' if m[1].isupper() else 'Read\0'), (r"(?:(?<=[.!?…] )|(?<=>)|^)Listen (?=to (?:the (?:story that|entire)\b|[A-Z][\w'’]*['’]s (?:story|tale)\b))", 'Read\0')))
CUT2454 = tuple(re.compile(x) for x in (
    r"Audible listeners agree!", r"[^.!?]{3,300}\bon audio for the (?:very )?first time(?: ever)?[.!]", r"[Rr]ead by none other than [^!?]{3,60}?(?<![A-Z])[.!]", r"[^.!?]{3,120}\bleads? an? (?:talented,? )?full cast of (?:performers|actors|narrators)\b[^.!?]{0,120}[.!]",
    r"A (?:\w+ )?(?:reading|performance) (?:from|by) (?:\w+ ){1,3}narrators? [^.!?]{3,140}[.!]", r"Start listening (?:today|now)[.!]", r"Listen to [^.!?]{3,60} and you[’']ll see why\b[^\n]{0,160}\bnarrating\b[^\n]{0,80}[.!][”\"]?"))


def spoken(html, least=200):
    """F2454 ('Rexus': '... is meant to be heard following Regicide', 'Drachenelfen': 'entführt Bernhard Hennen seine Hörer', 'Jaws': '... is finally available on audio for the first time ever!'). A listener in the story, 'listening devices' and the
    narrator of a novel are none of these forms."""
    out = html or ''
    if not re.search(r'(?i)listen|audio|hörer|\bheard\b|read by|full cast|narrat|reading', out): return html
    for rx, to in SWAP2454: out = rx.sub(to, out)
    out = re.sub(r'(?i)(read)\0to ', r'\1 ', out).replace('\0', ' ')
    for _ in range(4):
        p, at = lines(out); hit = None
        for m in re.finditer(r"(?:^|(?<=\n)|(?<=[.!?…][\s\n])|(?<=[.!?…][”\"’'][\s\n]))[ ]*(?=\S)", p):
            hit = next((x for rx in CUT2454 if (x := rx.match(p, m.end())) and re.match(r'\s|$', p[x.end():])), None)
            if hit: break
        if not hit: break
        n = drop(out, *hit.span(), at)
        if len(re.sub(r'\s+', ' ', lines(n)[0]).strip()) < least: break
        out = n
    return out
