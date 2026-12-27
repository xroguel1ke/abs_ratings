"""F2660 - F2678 (coordinator 2026-12-26): the final check. Eleven control sets of foreign books each had about 9 % faults, every time of new kinds: a rule per pattern does not lower that
number. So the finished book is asked general questions, once every other step has had its say: at the end of its first import and in the pass over the stock.
QUESTIONS is the one table: (rule, field, what is asked, function). A function looks at a Book and answers None (nothing to say) or (field, value or None, why); None as value: doubtful, but no
kept source proves the right one - it stays and is only noted (final_check2660.json). A new question is one function and one line of the table.
What counts as proof: values nobody derived from each other. raw = what the file or the import brought (the first old value in the journal), folder = the folder's name, audible / hardcover = the kept
answers about this very book. No request is made. Your locks, your own values and what you undid are never touched. A value taken away here is refused to every other step (refused2660 in
abs_update), else the step that wrote it writes it again in the next run."""
import collections, difflib, logging, os, re, unicodedata

FILE = 'final_check2660.json'
SOURCE = 'final_check2660'
FIELDS = ('title', 'subtitle', 'authors', 'series')
OWN = ('applied:', 'manual', 'review', 'book_page', 'series_page', 'undo')

RE_VOL = re.compile(r'(?i)\b(?:book|volume|vol|part|band|buch|teil|folge|bd|nr|no)\b[\s.#]*(\d+(?:\.\d+)?|one|two|three|four|five|six|seven|eight|nine|ten|[ivx]+)\b')
NUMS = ('zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten')
ROMAN = {'i': 1, 'ii': 2, 'iii': 3, 'iv': 4, 'v': 5, 'vi': 6, 'vii': 7, 'viii': 8, 'ix': 9, 'x': 10}
SMALL = frozenset('the a an der die das ein eine of and'.split())
KIND = frozenset('book books volume volumes vol part parts band buch buecher teil folge bd nr no number series serie reihe saga cycle zyklus trilogy trilogie chronicles novel novels novella roman romane story stories complete collection omnibus box boxed set '
                 'edition ausgabe unabridged ungekuerzt gekuerzt abridged'.split())
KINDS = r'(?:novels?|romans?|stor(?:y|ies)|novellas?|series|serie|reihe|saga|adventures?|myster(?:y|ies)|thrillers?|tales?|books?)'
RE_EDITION = re.compile(r'(?i)\s*[\[(](?:[^\])]*\b(?:edition|ausgabe)|light novels?|web ?toon|unabridged|ungekürzt)[\])]|,\s*light novel(?=,?\s+vol)|[\s,:–-]+\d+(?:st|nd|rd|th) anniversary edition$')  # no part of a name
RE_KINDLINE = re.compile(rf'(?i)(?:(?:an?|the|eine?)\s.*\b(?:lit ?rpg|gamelit|fantasy|romance|{KINDS[3:-1]})\b.*|.*\b(?:lit ?rpg|gamelit)\b.*)')  # 'A Druid LitRPG': no title
RE_LIST = re.compile(r'[^/;,]+(?:\s*[/;]\s*[^/;]+){2,}|:\s*[^,]+(?:,\s*[^,]+){2,}|(?i:\b(?:collection|complete|omnibus|box(?:ed)? set)\b)')  # a list of contents
RE_CODE = re.compile(r'\s+[a-z]{2,5}-\d+(?:\.\d+)?(?:-\d+)?$')  # a release's own mark: 'Silent Night tpt-5.5'
RE_BOX = re.compile(r'(?i)\b(?:box(?:ed)?[ -]?set|omnibus|(?:the )?complete (?:series|collection|saga|trilogy)|sammelband|gesamtausgabe|books? \d+ ?[-–] ?\d+)\b')
RE_REMARK = re.compile(r'(?i)\s*[(\[](?:(?:un)?abridged|(?:un)?gekürzt|various|(?:german|english) edition|deutsche ausgabe)[)\]]$|\s+[-–]\s+(?:hörbuch|hörspiele?|audiobook)$')
RE_FORMAT = re.compile(r'(?i)\s+(?:hörbuch|hörspiel|audiobook|audio book|ebook|e-book)$')
RE_NOFOLDER = re.compile(r'(?i)\b(?:\d+ ?kbps|mp3|m4[ab]|flac|epub|retail|tie-?in|(?:un)?abridged|(?:un)?gekürzt|[\w-]+ (?:edition|ausgabe))\b')  # a folder that tells the file or the edition, not the book
FORMAT2677 = frozenset('book a and the edition with cassette cassettes cd cds audio audiobook hardcover paperback softcover kindle ebook mp3 unabridged abridged print library binding taschenbuch hoerbuch hoerspiel gebunden'.split())
KINDS2673 = frozenset('roman romane historischer historische psychothriller thriller krimi kriminalroman regionalkrimi liebesroman fantasy fantasyroman abenteuer abenteuerroman ein eine und erzaehlung erzaehlungen novelle a an novel'.split())
WORDS = {  # words that carry a sentence
    'english': frozenset('the of and to for with how your is from by on you what why we are not this that my his her their our it an at into who when all be was were or life in'.split()),
    'german': frozenset('der die das und ein eine einer eines einem den dem des im zum zur wie fuer mit aus ueber auf nicht ist wir sind ich du sie es von vom mein dein sein ihr als wenn auch ihre meine in'.split()),
    'spanish': frozenset('el los las del una con por para como que su y sobre mi sus en la de'.split()), 'portuguese': frozenset('os dos das uma um sobre com na em e sua ao pelo nos'.split()),
    'french': frozenset('le les des du une et dans pour avec sur aux est qui ou au ses la de'.split()), 'italian': frozenset('il gli della di delle nel un che per con e dei degli una alla la'.split()),
    'dutch': frozenset('het een van voor met op en niet zijn naar hoe de'.split())}


def fold(x):
    x = str(x or '').replace('ß', 'ss').replace('&', ' and ').replace('’', "'")
    for a, b in (('ä', 'ae'), ('ö', 'oe'), ('ü', 'ue'), ('Ä', 'Ae'), ('Ö', 'Oe'), ('Ü', 'Ue')): x = x.replace(a, b)
    return re.sub(r'[^\w]+', ' ', re.sub(r"['`´]", '', ''.join(c for c in unicodedata.normalize('NFKD', x) if not unicodedata.combining(c)).lower())).replace('_', ' ').strip()


ONE = {'und': 'and', 'vol': 'volume', 'bd': 'band'}
def words(x): return tuple(ONE.get(y, y) for y in fold(x).split())
def bare(x): return tuple(y for y in words(RE_EDITION.sub(' ', str(x or ''))) if y not in SMALL)
def same(a, b): return bool(bare(a)) and bare(a) == bare(b) or bool(words(a)) and words(a) == words(b)
def key(n): return ''.join(y for y in words(re.sub(r'\([^)]*\)|\[[^\]]*\]', ' ', str(n or ''))) if y not in SMALL and y not in KIND) or ''.join(words(n))


def number(q):
    q = str(q if q is not None else '').strip().lower(); q = str(NUMS.index(q)) if q in NUMS else q
    return re.sub(r'^0+(?=\d)', '', re.sub(r'\.0+$', '', q)) if re.fullmatch(r'\d+(?:\.\d+)?', q) else q


def language(text):
    """'english' / 'german' when only that language's own words carry the text, else ''."""
    w_ = fold(text).split(); e, g = (sum(x in WORDS[a] - WORDS[b] for x in w_) for a, b in (('english', 'german'), ('german', 'english')))
    return 'english' if e and not g else 'german' if g and not e else ''


def foreign(text, lang):
    """A line of three words or more with two that carry the sentence in a third language, and none of the book's own. English on German books and the other way round is usual, so are the readers' lines of language courses."""
    w_ = fold(text).split()
    if lang not in ('english', 'german') or len(w_) < 3 or re.search(r'\b(?:ingl\w+|angl\w+|engels\w*|alem\w+|allemand\w*|tedesc\w+|audio|lern\w*|learn\w*)\b', ' '.join(w_)): return False
    return not any(x in WORDS['english'] | WORDS['german'] for x in w_) and any(sum(x in s for x in w_) >= 2 for l, s in WORDS.items() if l not in ('english', 'german'))


class Book:
    """The finished book and who says what about it. t, sub, au, ser [(name, number)]: now. raw: {field: value} before our first write. out: [{'by', 't', 'sub', 'au', 'ser'}] the sources outside
    the library. folder: {'au', 'ser', 'no', 't'}. held(series, number) -> [(title, language)] of the other books here with that place; people(name) -> books of other titles here with this author;
    shelf(series) -> other books here in it; counted(series) -> they have numbers; begins(title) -> other books here go on behind it ('Genghis: Lords of the Bow'); alike() -> its other edition here has the same subtitle; line(series) -> it is no series of its own (franchise, publisher's row, genre)."""
    def __init__(self, **kw):
        self.key = self.lang = self.t = self.sub = ''; self.au, self.ser, self.out, self.raw, self.folder = [], [], [], {}, {}
        self.held, self.people, self.line, self.shelf, self.counted, self.begins, self.alike = lambda n, q: [], lambda n: 0, lambda n: False, lambda n: 0, lambda n: True, lambda t: False, lambda: False
        self.__dict__.update(kw)

    def names(self):
        """Every name a series of this book has anywhere."""
        return [n for n in dict.fromkeys([*(n for n, _ in self.ser), *(n for x in self.out for n, _ in x['ser']), *(n for n, _ in self.raw.get('series') or []), self.folder.get('ser') or '']) if n]

    def says(self, t):
        """The words of a title that are not its own series, a number or a kind of book."""
        own = {y for n in self.names() for y in words(n)}
        return [y for y in words(t) if y not in own and y not in SMALL and y not in KIND and y not in NUMS and not re.fullmatch(r'\d+|[ivx]+', y)]


def _short(x):
    """A source's title without its own subtitle and without a bracket behind it."""
    t = str(x['t'] or '').strip(); s = str(x['sub'] or '')
    if s and ': ' in t and same(t.split(': ', 1)[1], s): t = t.split(': ', 1)[0]
    return re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', t).strip() or t


def odd_letters(a, c):
    """a is in another writing than c: 'ヘルモード' for 'Hell Mode: Volume 5'."""
    l = lambda x: any('a' <= y <= 'z' for y in fold(x)); return l(c) and not l(a)


def near(a, c): return bool(bare(a)) and difflib.SequenceMatcher(None, ' '.join(sorted(set(bare(a)))), ' '.join(sorted(set(bare(c))))).ratio() >= 0.9


def title_names_nothing(b):
    """F2660 ('An Kyle Achilles' beside Hardcover's and the folder's 'Pushing Brilliance'; 'The Molly Murphy Band 3'; 'Civil War' #6 for 'Civil War: Fantastic Four'): the title says no more than its series and no source has it.
    Right is the one two witnesses share; or a source's that goes on behind ours, when this is not volume 1 and the source counts it the same."""
    f = b.folder
    if not b.says(b.t) and not b.sub and not RE_VOL.search(str(f.get('t') or '')) and not (RE_VOL.search(b.t) and b.shelf(f.get('ser'))) and f.get('no') and b.says(f.get('t')) and not RE_LIST.search(f['t']) and not RE_NOFOLDER.search(f['t']) and not odd_letters(f['t'], b.t) and key(f.get('ser')) == key(RE_VOL.sub('', b.t)) and number(f['no']) in ({number(q) for _, q in b.ser if q} or {number(q) for _, q in b.raw.get('series') or []} | {number(m[1]) for m in RE_VOL.finditer(str(b.raw.get('title')))}) \
            and not any(same(x['t'], b.t) for x in b.out) and not RE_KINDLINE.fullmatch(f['t']) and not any(same(re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', f['t']), n) for n in [*b.names(), b.t]): return 'title', f['t'], 'the title only named the series, the folder of this very volume names the book'
    for x in b.out if not b.sub else ():  # the source's title says no more either, but its subtitle is the book: 'Das Lied von Eis und Feuer 04' - 'Die Saat des goldenen Löwen', 'Nancy Drew 55', 'Doctor Who' - 'Technophobia'
        s_ = str(x['sub'] or '').strip(' -–:'); h = s_.split(': '); s_ = h[0] if len(h) == 2 and same(*h) else s_
        if not s_ or len(words(s_)) > 9 or not b.says(s_) or RE_KINDLINE.fullmatch(s_) or RE_VOL.search(s_) or RE_LIST.search(s_) or not same(re.sub(r'\b0+(?=\d)', '', _short(x)), b.t) or foreign(s_, b.lang): continue
        m = re.search(r'\s(\d+(?:\.\d+)?)$', b.t)
        if not b.says(b.t) and m and not RE_VOL.search(b.t) and any(number(q) == number(m[1]) for _, q in b.ser): return 'title', s_, 'the title only named the series and the number, the source has the book behind it'
        if b.line(b.t) and same(x['t'], f'{b.t}: {s_}'): return 'title', f'{b.t}: {s_}', 'the title only named the franchise'
    if (m := RE_VOL.search(b.t)) and any(number(q) in (number(m[1]), str(ROMAN.get(m[1].lower(), ''))) and same(b.t[:m.start()], n) and any(same(x['t'], f'{b.t}: {n}') for x in b.out) for n, q in b.ser): return 'title', b.t[:m.start()].rstrip(' ,:-–'), 'the label of the first volume, called like its series'
    if b.says(b.t) or any(same(x['t'], b.t) or same(_short(x), b.t) or near(x['t'], b.t) or set(bare(x['t'])) <= {*words(b.t), *words(b.sub)} for x in b.out) or not any(set(bare(n)) & set(words(b.t)) for n in b.names()): return None
    real = [(r, x) for x in b.out if b.says(r := _short(x)) and not RE_LIST.search(r)]; mine = {number(q) for _, q in b.ser} | {number(b.folder.get('no'))}
    for r, x in real:
        if near(r, b.sub): continue
        if m := re.match(r'(.+?)\s*(?::|\s[-–—])\s+(.+)$', r) if ' '.join(words(r)).startswith(' '.join(words(b.t)) + ' ') else None:
            if RE_KINDLINE.fullmatch(m[2]): continue
            if same(m[1], b.t) and same(m[2], b.folder.get('t')): return 'title', m[2], 'the title only named the series'
            if same(m[1], b.t) and not b.sub and any(re.fullmatch(r'\d+(?:\.\d+)?', q := number(z)) and float(q) > 1 and q in mine for _, z in x['ser']): return ('subtitle', m[2], 'the line behind the volume was missing') if RE_VOL.search(b.t) else ('title', r, 'the title only named the series')
        elif not RE_KINDLINE.fullmatch(r) and (same(r, b.folder.get('t')) or sum(same(r, y) for y, _ in real) > 1 or f" {' '.join(bare(r))} " in f" {' '.join(bare(b.raw.get('title')))} "): return 'title', r, 'the title only named the series'
    return ('title', None, f'names only the series; a source says {real[0][0]!r}') if real and not b.sub and not RE_KINDLINE.search(real[0][0]) and not any(number(q) == '1' for _, q in b.ser) else None


def title_known(b):
    """F2661: another book's title: it stands in no source, not in the file and not in the folder, and is no other spelling or a longer / shorter form of theirs. The one two of them share is right."""
    if bare(b.t) and not b.out and bare(b.folder.get('t')) and not set(bare(b.t)) & {*words(b.folder['t']), *words(b.folder.get('ser'))}: return 'title', None, f"the folder is called {b.folder['t']!r} and no source knows the book"
    t = set(bare(b.t)); have = [set(bare(h)) for h in (*(f"{x['t']} {x['sub']}" for x in b.out), b.raw.get('title'), b.folder.get('t'), f"{b.folder.get('ser')} {b.folder.get('t')}") if h]
    like = lambda a, c: difflib.SequenceMatcher(None, ' '.join(sorted(a)), ' '.join(sorted(c))).ratio() >= 0.8
    if not t or not b.out or any(t <= h or h and h <= t or like(t, h) for h in have): return None
    got = [g for g in map(_short, b.out) if b.says(g)]
    for g in got:
        if same(g, b.folder.get('t')) or same(g, b.raw.get('title')) or sum(same(g, y) for y in got) > 1: return 'title', g, 'the title stood in no source'
    return ('title', None, 'stands in no source') if got else None


def title_extra(b):
    """F2671 ('Keeper of the Lost Cities | Book 8 | Legacy', 'House of Robots - Book 1', 'Im Bann der Hexe - Darkest Reign, Band 1', 'The Spy Camp'): beside the title that a source and the folder (or two sources) share
    there are only words of the series, a number, a kind of book or an article."""
    got = [g for g in map(_short, b.out) if words(g)]; own = {y for n in b.names() for y in words(n)}
    if (m := RE_CODE.search(b.t)) and any(same(b.t[:m.start()], x) for x in [*got, *(y['t'] for y in b.out), b.folder.get('t')]): return 'title', b.t[:m.start()], "a release's own mark stood behind the title"
    if (m := re.search(r',\s+(?:book|band|teil|folge)\s+(\d+(?:\.\d+)?)$', b.t, re.I)) and b.says(b.t[:m.start()]) and not re.search(r':|\s[-–—|]\s', b.t) and any(number(q) == number(m[1]) for _, q in b.ser):
        head = b.t[:m.start()]; h = head.rsplit(', ', 1)
        if len(h) == 2 and key(h[1]) in {key(n) for n, _ in b.ser} and b.says(h[0]): head = h[0]  # 'Lover Unbound, The Black Dagger Brotherhood, Book 5'
        return 'title', head, 'the number of the series row stood behind the title, too'
    for n, q in b.ser:  # 'Warrior Cats - Die neue Prophezeiung. Mitternacht'; not 'Im Namen des Ordens. Die gesamte erste Staffel': only the name of a part of a series
        if q and re.search(r'\s[-–]\s', n) and (m := re.match(r'(.+?)\.\s+(\S.*)$', b.t)) and words(m[1]) == words(n) and b.says(m[2]) and not RE_VOL.search(m[2]) and not RE_KINDLINE.fullmatch(m[2]) and not set(fold(m[2]).split()) & (KIND | {'staffel', 'hoerspiel', 'hoerbuch'}): return 'title', m[2], 'the series stood before the title'
    got += [y.split(': ', 1)[0] for y in got if ': ' in y and same(y.split(': ', 1)[0], b.folder.get('t'))]
    for g in got:
        if not same(g, b.folder.get('t')) and sum(same(g, y) for y in got) < 2: continue
        w_, more = words(g), list(words(b.t))
        if same(g, b.folder.get('t')) and words(b.t) in ((*w_, 'series'), (*w_, 'serie')) and same(_short({'t': str(b.folder['t']), 'sub': ''}), g): return 'title', g, "'Series' stood behind the title"
        if collections.Counter(w_) - collections.Counter(more) or RE_VOL.search(g) or re.search(r'\d', g): continue
        for x in w_: more.remove(x)
        at = re.search(r'(?i)(?<!\w)' + r'\W+'.join(map(re.escape, re.findall(r'\w+', g))) + r'\W*$', b.t); art = tuple(more) in {(y,) for y in SMALL}
        if art and not {words(b.t)[0], words(b.t)[1]} <= SMALL or at and at.start() and b.t[at.start()].islower() and not art: continue  # the article is part of the title as long as anybody has it; 'Johannes Cabal the Detective' is one name
        if (v := RE_VOL.search(b.t)) and any((z := RE_VOL.search(str(x['t']))) and number(z[1]) == number(v[1]) for x in b.out): continue  # 'Nowhere Stars, Vol. 1': so at one of them
        if more and f" {' '.join(w_)} " in f" {' '.join(words(b.t))} " and all(x in own or x in SMALL or x in KIND or x in NUMS or x in KINDS2673 or re.fullmatch(r'\d+|[ivx]+', x) for x in more): return 'title', g, 'only the series, its number or an article stood beside the title'
    return None


def title_tail(b):
    """F2662 ('The Complete Novels of Jane Austen: Volume 2: Sense and Sensibility/Persuasion/...'): behind the title hangs its subtitle or a list of contents. A source, or the folder, must have the title alone."""
    for x in b.out if not b.sub else ():  # 'School of Greatness A Real-World Guide to Living Bigger ...': no sign between the two, but the source has the second as its subtitle
        s_ = str(x['sub'] or '').strip(); head = b.t[:-len(s_)].rstrip() if len(words(s_)) > 3 and b.t.lower().endswith(' ' + s_.lower()) else ''
        if words(head) and re.search(r'[^\W_]$', head) and words(head)[-1] not in SMALL and not re.search(r'(?i)\b(?:by|in|for|to|with|from|on|von|mit|für|zu|im|am|summary|guide)$', head): return 'title+subtitle', (head, s_), 'the subtitle hung on the title, without a sign between them'
    for m in re.finditer(r'\s*:\s+|\s+[-–—]\s+', b.t):
        head, rest = b.t[:m.start()].strip(), b.t[m.end():].strip(); listed = len([y for y in re.split(r'\s*[/;|•]\s*', rest) if bare(y)]) >= 3
        if not rest or not listed and not b.says(head): continue
        if not listed and label(rest, b) or not listed and RE_VOL.search(rest): continue  # a label is no subtitle: F2667 / F2671
        if listed and (same(head, b.folder.get('t')) or any(same(head, x['t']) for x in b.out)): return 'title+subtitle', (head, b.sub or rest), 'a list of contents behind the title'
        if not listed and any(same(head, x['t']) and same(rest, x['sub']) for x in b.out) and not any(same(x['t'], b.t) for x in b.out) and not b.begins(head): return 'title+subtitle', (head, b.sub or rest), 'the subtitle hung on the title'
    return None


def subtitle_language(b):
    """F2663 ('Hell's Angels': 'Medo e Delírio Sobre Duas Rodas'): the subtitle of an edition in another language. A source's line in the book's own language, else none: a wrong value is worse than none."""
    if not b.sub or not foreign(b.sub, b.lang) or foreign(b.t, b.lang) or language(b.t) not in ('', b.lang): return None
    good = [x['sub'] for x in b.out if x['sub'] and language(x['sub']) == b.lang and not label(x['sub'], b)]
    return 'subtitle', good[0] if good else '', f'in another language than the book ({b.lang})'


def label(line, b):
    """Every part of the line is a label of the book's own series - its name, a volume, 'A ... Novel' - in any order and any brackets. The name must be there, and a second part."""
    parts = [y.strip(' .!') for y in re.split(r'\s*[,;:()\[\]|]\s*|\s+[-–—]\s+', re.sub(r'(?i)\s+(?=(?:book|volume|vol\.?|band|buch|teil|folge)\s+#?\w+\s*(?:[,;:()\[\]]|$))', ', ', str(line or ''))) if y.strip(' .!')]
    own = {key(n) for n, _ in b.ser} - {''}; name = more = 0
    for y in parts:
        if RE_VOL.fullmatch(y) or re.fullmatch(r'#?\d+(?:\.\d+)?', y): more += 1
        elif key(y) in own or key(re.sub(rf'(?i)^(?:an?|the|ein|eine)\s+|\s+{KINDS}$', '', y)) in own: name += 1
        elif re.fullmatch(rf'(?i)(?:an?|the|ein|eine)\s+\S+(?:\s+\S+)?\s+{KINDS}', y): more += 1
        else: return False
    return name + more > 1 and name > 0


def subtitle_label(b):
    """F2664 ('The Dark Artifices, Book 2 (A Shadowhunter Novel)' on The Dark Artifices #2). 'A Portal Fantasy Adventure (The Lurran Chronicles, Book 6)': only the bracket goes, a line about the book stays."""
    if not b.sub or not b.ser: return None
    if not label(b.sub, b):
        f = RE_FORMAT.search(b.sub)  # 'Bibi Blocksberg Hörbuch'
        if f and any(key(b.sub[:f.start()]) == key(n) for n, _ in b.ser): return 'subtitle', '', 'only the series and the kind of file'
        m = re.match(r'(.+?):\s+(.+)$', b.sub)  # 'Das Reich der sieben Höfe – Teil 4: A Court of Frost and Starlight': the label, then the original's title
        if m and label(m[1], b) and language(m[2]) and b.lang in ('english', 'german') and language(m[2]) != b.lang: return 'subtitle', '', "the label of the book's own series and the original title"
        return None
    m = re.fullmatch(r'(.*\S)\s*[(\[][^()\[\]]*[)\]]', b.sub); keep = m[1] if m and not RE_VOL.search(m[1]) and not any(key(re.sub(rf'(?i)^(?:an?|the|ein|eine)\s+|\s+{KINDS}$', '', m[1])) == key(n) for n in b.names()) and RE_KINDLINE.fullmatch(m[1]) else ''
    return 'subtitle', keep, "only the label of the book's own series"


def _places(b, n):
    """{who: number} for one series: those who name this series with one single number."""
    k, out = key(n), {}
    for x in b.out:
        q = {number(q) for m, q in x['ser'] if key(m) == k} - {''}
        if len(q) == 1: out[x['by']] = next(iter(q))
        elif q: out[x['by']] = '?'
    q = {number(q) for m, q in b.raw.get('series') or [] if key(m) == k} - {''}
    if len(q) == 1: out['raw'] = next(iter(q))
    if b.folder.get('no') and key(b.folder.get('ser')) == k: out['folder'] = number(b.folder['no'])
    return out


def _proved(p):
    """The one number two witnesses give, and nobody another. A 0 only the file and its folder have is no number ('00 - ...' is the folder of a book without one)."""
    v = set(p.values()); q = next(iter(v)) if len(p) >= 2 and len(v) == 1 else ''
    return q if re.fullmatch(r'\d+(?:\.\d+)?', q) and (q != '0' or {'audible', 'hardcover'} & set(p)) else ''


def _taken(b, n, q):
    """Another work of the same language stands here with that number."""
    me = language(b.t) or b.lang
    return [t for t, l in b.held(n, q) if not same(t, b.t) and (not me or not (language(t) or l) or (language(t) or l) == me)]


def number_lost(b):
    """F2665 (Bobiverse #5 'Wir sind verschollen': the English #5 stood here, too): the series row has no number, but two witnesses had the same one."""
    for i, (n, q) in enumerate(b.ser):
        if number(q) or b.line(n) or any(number(z) and key(m) == key(n) for m, z in b.ser) or not (v := _proved(p := _places(b, n))): continue
        if not {'audible', 'hardcover'} & set(p) and not b.held(n, v) or not b.counted(n): continue  # nobody outside has it and nothing here explains why it went; or the series is kept without numbers ('The Cosmere')
        if _taken(b, n, v): return 'series', None, f'{n} #{v} by {sorted(p)}, but another book has that place'
        return 'series', [*b.ser[:i], (n, v), *b.ser[i + 1:]], f"{n} #{v}: so {' and '.join(sorted(p))}"
    return None


def volume_lost(b):
    """F2666 ('The World as Will and Representation, Vol. 2'): the volume stood in the title of the file and of a source; it was cut because the series carried it, and then the series went. No other place names it now."""
    if any(number(q) for _, q in b.ser) or RE_VOL.search(f'{b.t} | {b.sub}') or re.search(r'\d', b.t): return None
    r = RE_VOL.search(f"{b.raw.get('title') or ''} | {b.folder.get('t') or ''}")
    for x in b.out:
        m = RE_VOL.search(str(x['t'] or ''))
        if m and r and number(m[1]) == number(r[1]) and same(str(x['t'])[:m.start()].rstrip(' ,:-–('), b.t): return 'title', str(x['t']).strip(), 'the number of the volume stood nowhere any more'
    return None


def series_in_title(b):
    """F2667 ('Sondereinheit Themis: Auf Probe', Audible: Sondereinheit Themis #1; 'Im Bann der Hexe - Darkest Reign, Band 1'): the series and number a source gives to this very title stand in the title, not in the book's row. Hardcover alone
    counts box sets and twins of a volume like one: its number must stand somewhere else, too."""
    parts = [y for y in re.split(r'\s*:\s+|\s+[-–—−|]\s+', b.t) if y]
    if len(parts) < 2: return None
    named = {key(re.sub(r'[\s,]+$', '', RE_VOL.sub('', y))): i for i, y in enumerate(parts)}
    for x in b.out:
        for n, q in x['ser']:
            q = number(q)
            if key(n) not in named or any(key(m) == key(n) for m, _ in b.ser) or not re.fullmatch(r'\d+(?:\.\d+)?', q) or b.line(n): continue
            rest = [y for i, y in enumerate(parts) if i != named[key(n)] and b.says(y)]
            if not rest or not (same(x['t'], b.t) or any(same(_short(x), y) for y in rest)): continue
            if b.folder.get('no') and number(b.folder['no']) != q or any(number(z) not in ('', q) for y in b.out for o, z in y['ser'] if key(o) == key(n)): return 'series', None, f'{n} #{q} stands in its title, others give another number'
            if _taken(b, n, q): return 'series', None, f'{n} #{q} stands in its title, but another book has that place'
            if b.ser: return 'series', None, f'{n} #{q} stands in its title, the book has another series'
            if x['by'] == 'hardcover' and number(b.folder.get('no')) != q and q not in {number(m[1]) for m in RE_VOL.finditer(f"{b.t} | {b.sub} | {b.raw.get('title')} | {b.raw.get('subtitle')}")} | {number(m) for y in b.out if y['by'] != 'hardcover' for m in re.findall(r'\d+(?:\.\d+)?', y['sub'])}: return 'series', None, f'{n} #{q} stands in its title, only Hardcover has the number'
            if not spelled(b, n): return 'series', None, f'{n} #{q} stands in its title, its spelling is not known'
            return 'title+series', (next((y for y in rest if same(_short(x), y) and not same(x['t'], b.t)), b.t), [(spelled(b, n), q)]), f"its series stood in the title, {x['by']} names it"
    return None


def spelled(b, n):
    """Hardcover's kept place has the name in small letters: the file's, the folder's or this row's spelling, else ''."""
    return n if n != n.lower() or n == n.upper() else next((x for x in [*(m for m, _ in b.ser), *(m for y in b.out for m, _ in y['ser']), *(m for m, _ in b.raw.get('series') or []), b.folder.get('ser') or ''] if words(x) == words(n) and x != x.lower()), '')


def series_lost(b):
    """F2668: no series at all, but the import had one with a number, and a source outside gives the same series and number."""
    if b.ser: return None
    for n, q in dict.fromkeys((n, number(q)) for x in b.out for n, q in x['ser']):
        p = _places(b, n); three = len(p) > 2 and 'audible' in p and set(p.values()) == {q} and re.fullmatch(r'\d+(?:\.\d+)?(?:-\d+)?', q)  # a first volume or a whole trilogy that is called like its series: Audible, the folder and the file say it
        if not q or not three and (_proved(p) != q or key(n) == key(b.t)) or not {'raw', 'folder'} & set(p) or b.line(n): continue
        n = re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', n) or n
        if _taken(b, n, q): return 'series', None, f'{n} #{q} by {sorted(p)}, but another book has that place'
        if not spelled(b, n): return 'series', None, f'{n} #{q} by {sorted(p)}, its spelling is not known'
        return 'series', [(spelled(b, n), q)], f"so {' and '.join(sorted(p))}"
    n, q = b.folder.get('ser') or '', number(b.folder.get('no')); r = b.raw.get('series') or []  # 'Evermore Academy: Winter': file, folder and the title itself name it
    if q and q != '0' and any(key(m) == key(n) and number(z) in ('', q) for m, z in r) and re.search(r':\s|\s[-–—−]\s', b.t) and key(re.split(r'\s*:\s|\s+[-–—−]\s', b.t)[0]) == key(n) and number(next((m[1] for m in RE_VOL.finditer(str(b.raw.get('title')))), '')) == q and not b.line(n) and not _taken(b, n, q): return 'series', [(n, q)], 'so the folder, the file and the title itself'
    return None


def series_name(b):
    """F2678 ('Firstborn (abridged)', 'Meant to Be (Various)', 'Bibi und Tina - Hörbuch'): the kind of recording or edition is no part of a series' name."""
    new = [(RE_REMARK.sub('', n).strip() or n, q) for n, q in b.ser]
    if all(words(n) == words(o) for (n, _), (o, _) in zip(new, b.ser)): return None
    whole = {(key(n), number(q)) for (n, q), o in zip(new, b.ser) if (n, q) == o}  # beside 'Rizzoli & Isles' #7 'Rizzoli and Isles (abridged)' #7 goes
    return 'series', list(dict.fromkeys(y for y, o in zip(new, b.ser) if y == o or (key(y[0]), number(y[1])) not in whole)), 'the kind of edition is no part of the name'


def series_twice(b):
    """F2674 ('Haunted Guesthouse' #2 beside 'A Haunted Guesthouse Mystery' #2): one series in two rows with the same number. The name a source has stays."""
    for i, (n, q) in enumerate(b.ser):
        for j, (o, z) in enumerate(b.ser):
            if i == j or number(q) != number(z) or not q or key(re.sub(rf'(?i)\s+{KINDS}$', '', n)) != key(re.sub(rf'(?i)\s+{KINDS}$', '', o)) or b.shelf(n): continue
            bare_ = lambda y: words(re.sub(r'\([^)]*\)', ' ', y))  # 'Over the Garden Wall (Collection)': the plain name stays
            if bare_(n) == bare_(o) != words(n) and words(o) == bare_(o) or not (bare_(n) == bare_(o) != words(o)) and any(words(m) == words(o) for x in b.out for m, _ in x['ser']) and not any(words(m) == words(n) for x in b.out for m, _ in x['ser']): return 'series', [y for y in b.ser if y != (n, q)], f'{o} is the same series'
    return None


def number_against_all(b):
    """F2675 ('Artemis Fowl and the Arctic Incident' as #1-2, Audible and the folder: #2; 'Vampire Academy Box Set' as #1, Hardcover: #1-4): the number of the row is nobody's, two say the same other one. A set stands with the range a source gives, not as volume 1."""
    for i, (n, q) in enumerate(b.ser):
        q, p = number(q), _places(b, n); o = {w: v for w, v in p.items() if w != 'raw'}; out = [v for w, v in o.items() if w != 'folder']
        if not q or b.line(n) or not out: continue
        if (m := re.fullmatch(r'(\d+)-(\d+)', q)) and q not in p.values() and (v := _proved(o)) and int(m[1]) <= float(v) <= int(m[2]) and not RE_BOX.search(b.t): return 'series', [*b.ser[:i], (n, v), *b.ser[i + 1:]], f"one volume, {' and '.join(sorted(o))} say #{v}"
        if RE_BOX.search(b.t) and re.fullmatch(r'\d+', q) and len(set(out)) == 1 and (m := re.fullmatch(r'(\d+)-(\d+)', out[0])) and m[1] == q: return 'series', [*b.ser[:i], (n, out[0]), *b.ser[i + 1:]], f"a set of volumes, a source says #{out[0]}"
    return None


def number_in_title(b):
    """F2676 ("Saban's Go Go Power Rangers, Vol. 1" in its series without a number; 'Expanse Box Set Books 1-3'): the title names the series and the volume, the row has no number. A source has the title so."""
    if len(b.ser) != 1 or number(b.ser[0][1]) or b.line(b.ser[0][0]) or not any(same(x['t'], b.t) for x in b.out): return None
    n = b.ser[0][0]; m = re.search(r'(?i)[\s,:(]+(?:(?:box(?:ed)?[ -]?set|omnibus|collection)[\s,:]+)?(?:books?|volumes?|vols?\.?|band|bände|teil)\s*(\d+(?:\s*[-–]\s*\d+)?)\)?$', b.t)
    set_ = lambda y: set(bare(re.sub(r'\([^)]*\)', ' ', y))) - {'complete', 'collection', 'series'}
    if not m or set_(b.t[:m.start()]) != set_(n) or not b.counted(n) and b.shelf(n): return None
    q = re.sub(r'\s*[-–]\s*', '-', m[1]); a = re.fullmatch(r'(\d+)-(\d+)', q)
    if a and int(a[1]) >= int(a[2]) or any(v not in ('', q, a[1] if a else q) for v in _places(b, n).values()): return 'series', None, f'its title says #{q}, others another number'
    if _taken(b, n, q): return 'series', None, f'its title says #{q}, but another book has that place'
    return 'series', [(n, number(q))], 'the title itself names the volume of the series'


def series_known(b):
    """F2672 ('Bowen Reihe' #4 of the file on Molly Murphy #3): nobody but the file knows this series, no other book here has it - and a source and the folder (or two sources) name another one, with the same number."""
    if len(b.ser) != 1 or b.shelf(b.ser[0][0]): return None
    n, _ = b.ser[0]; k = set(bare(n)); others = [o for x in b.out for o, _ in x['ser']]
    if not k or any(set(bare(o)) <= k or k <= set(bare(o)) for o in [*others, b.folder.get('ser')] if bare(o)) or k <= {*words(b.t), *words(b.raw.get('title'))} and k & set(words(b.t)): return None
    for o, q in dict.fromkeys((o, number(q)) for x in b.out for o, q in x['ser']):
        p = {w: v for w, v in _places(b, o).items() if w != 'raw'}
        if not q or _proved(p) != q or b.line(o): continue
        if difflib.SequenceMatcher(None, ''.join(sorted(k)), ''.join(sorted(set(bare(o))))).ratio() >= 0.9 or difflib.SequenceMatcher(None, ''.join(bare(n)), ''.join(bare(o))).ratio() >= 0.9: return None  # 'Green Town' / 'GreenTown', 'Novels of the' / 'A Novel of the Malazan Empire': one series
        if _taken(b, o, q) or not spelled(b, o): return 'series', None, f'{o} #{q} by {sorted(p)}, but another book has that place' if _taken(b, o, q) else f'{o} #{q} by {sorted(p)}, its spelling is not known'
        return 'series', [(spelled(b, o), q)], f"only the file knew {n!r}; {' and '.join(sorted(p))} name this one"
    return ('series', None, f'nobody but the file knows {n!r}, a source says {others[0]!r}') if others else None


def subtitle_edition(b):
    """F2677 ('... and Make the Competition Irrelevant Unabridged'): the kind of recording is no part of the line."""
    if words(b.sub) and all(y in FORMAT2677 for y in words(b.sub)) and set(words(b.sub)) - {'book', 'a', 'and', 'the', 'edition', 'with'}: return 'subtitle', '', 'only the kind of file or print'  # 'Book and Cassette'
    m = re.fullmatch(r'(?i)(.*?\w[^\w\s]*?)[\s,;:–(\[-]+(?:(?:complete (?:and|&) )?unabridged|ungekürzt|ungekürzte (?:lesung|ausgabe)|unabridged (?:edition|audiobook))[\s)\].]*', b.sub or '')
    return ('subtitle', m[1].rstrip(' .,;:'), 'the kind of recording stood in it') if m else None


def subtitle_kind(b):
    """F2673 ('Historischer Roman', 'Roman, Abenteuer'): the line only names the kind of book."""
    return ('subtitle', '', 'only a kind of book') if words(b.sub) and all(x in KINDS2673 for x in fold(b.sub).split()) and not any(same(x['sub'], b.sub) for x in b.out) and not b.alike() else None


def author_is_series(b):
    """F2669 ('Megan Linski, Alicia Rades, Hidden Legends' on 'Hidden Legends Short Story Collection'): a name that is the beginning of the book's own series, and a source that names the others without it."""
    own = [words(n) for n in b.names()]
    for a in b.au if len(b.au) > 1 else ():
        w_ = words(a)
        if len(w_) < 2 or not any(o[:len(w_)] == w_ for o in own): continue
        rest = [x for x in b.au if x != a]; k = {words(x) for x in rest}
        if any(k & (y := {words(z) for z in x['au']}) and w_ not in y for x in b.out): return 'authors', rest, f'{a} is the name of the series'
        return 'authors', None, f'{a} is the name of the series, but no source names the others without it'
    return None


def author_turned(b):
    """F2670 ('Lockwood Ingersoll' for Ingersoll Lockwood): first and last name the wrong way round. More sources of this book, or other books here, have it the other way than ours."""
    for i, a in enumerate(b.au):
        w_ = words(a)
        if len(w_) != 2 or w_[0] == w_[1]: continue
        t_ = ' '.join(reversed(a.split())) if len(a.split()) == 2 else ''; hit = next((y for x in b.out for y in x['au'] if words(y) == w_[::-1]), t_)
        for_ = sum(any(words(y) == w_[::-1] for y in x['au']) for x in b.out) + b.people(hit); ours = sum(any(words(y) == w_ for y in x['au']) for x in b.out) + b.people(a)
        if hit and for_ > ours: return 'authors', list(dict.fromkeys([*b.au[:i], hit, *b.au[i + 1:]])), 'first and last name were the wrong way round'
    return None


QUESTIONS = (  # rule, field asked, question, function. The order counts: a later question sees what an earlier one repaired
    ('F2660', 'title', 'does the title say more than its series?', title_names_nothing),
    ('F2661', 'title', 'does any source, the file or the folder have this title?', title_known),
    ('F2662', 'title', 'does a subtitle or a list of contents hang on it?', title_tail),
    ('F2667', 'title', "does the title name a series the book's row lacks?", series_in_title),
    ('F2671', 'title', 'does anything of the series hang on it?', title_extra),
    ('F2668', 'series', 'has a series gone that the import and a source had?', series_lost),
    ('F2672', 'series', 'does anybody but the file know the series?', series_known),
    ('F2678', 'series', 'does the kind of edition stand in the name of a series?', series_name),
    ('F2674', 'series', 'does one series stand there twice?', series_twice),
    ('F2675', 'series', "is the row's number nobody's, and two agree on another?", number_against_all),
    ('F2676', 'series', 'does the title name the volume the row lacks?', number_in_title),
    ('F2665', 'series', 'has a number gone that two witnesses had?', number_lost),
    ('F2666', 'title', 'has the number of the volume gone everywhere?', volume_lost),
    ('F2663', 'subtitle', "is the subtitle in the book's language?", subtitle_language),
    ('F2664', 'subtitle', "is it more than the label of the book's own series?", subtitle_label),
    ('F2677', 'subtitle', 'is the kind of recording left in it?', subtitle_edition),
    ('F2673', 'subtitle', 'does it say more than the kind of book?', subtitle_kind),
    ('F2669', 'authors', 'is an author the name of the series?', author_is_series),
    ('F2670', 'authors', 'is a name the wrong way round?', author_turned),
)


def look(b, closed=()):
    """-> ([(rule, field, old, new, why)], [(rule, field, why)]): the repairs, the doubts. closed: fields that are not ours to write. b is changed on the way."""
    done, doubt = [], []; at = {'title': 't', 'subtitle': 'sub', 'authors': 'au', 'series': 'ser'}
    for rule, field, _, ask in QUESTIONS:
        r = ask(b)
        if not r: continue
        new = {r[0]: r[1]} if '+' not in r[0] else dict(zip(r[0].split('+'), r[1])); new = {f: v for f, v in new.items() if v != getattr(b, at[f])}
        if any(v is None for v in new.values()) or set(new) & set(closed): doubt.append((rule, field, r[2])); continue
        for f, v in new.items(): done.append((rule, f, getattr(b, at[f]), v, r[2])); setattr(b, at[f], v)
    return done, doubt


# ---- what is kept about a book, and the write
FIRST = {}  # (library_item, field) -> what stood there before our first write (journal_last / journal_change)
NO = {}     # (library_item, field) -> values this check took away (listing form); your own write or an undo ends it
YOURS = set()  # (library_item, field): the last write of the field was yours
HEARD = {}  # library_item -> Audible's products of the e-book's own title, asked in this run


def past(A, e, undone=False):
    """A line of the change journal, an old one or one of this run."""
    k, f, s = e.get('key'), e.get('field'), str(e.get('source') or '')
    if not k or f not in FIELDS or e.get('dry_run'): return
    if not undone or not s.startswith(OWN): FIRST.setdefault((k, f), e.get('old'))
    if not undone: (YOURS.add if s.startswith(OWN) else YOURS.discard)((k, f))
    if s.startswith(OWN): NO.pop((k, f), None)
    elif s == SOURCE and not undone: NO.setdefault((k, f), set()).add(A.listing_value(f, e.get('old')))


def refused2660(A, k, updates, source):
    """The fields of a write that would bring back what this check took away."""
    if str(source).startswith(OWN) or source == SOURCE: return []
    return [f for f, v in updates.items() if f in FIELDS and A.listing_value(f, v) in NO.get((k, f), ())]


def rows_(v): return [(str(x.get('name') or ''), str(x.get('sequence') if x.get('sequence') is not None else '')) if isinstance(x, dict) else (str(x[0]), str(x[1] if x[1] is not None else '')) for x in v or [] if x]
def names_(v): return [y for x in v or [] if (y := str((x.get('name') if isinstance(x, dict) else x) or '').strip())]


def _row(s):
    m = re.fullmatch(r'(.*?)\s+#(\S+)', str(s or '').strip()); return [(m[1], m[2])] if m else [(str(s).strip(), '')] if str(s or '').strip() else []


def facts(A, E, k, it):
    """The kept answers about this very book, no request: [{'by', 't', 'sub', 'au', 'ser'}]"""
    m = (it.get('media') or {}).get('metadata') or {}; out = []; role = re.compile(r'\s+-\s+\w[^-]*$')
    a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {}
    if a.get('title_raw') and a.get('asin') and a['asin'] == m.get('asin') and (A.RESULTS.get(k) or {}).get('status') == 'ok':
        out.append({'by': 'audible', 't': a['title_raw'], 'sub': a.get('subtitle_raw') or '', 'au': [n for n in names_(a.get('authors_raw')) if not role.search(n)], 'ser': [(RE_EDITION.sub('', x.get('name') or ''), x.get('part') or '') for x in (a.get('meta_raw') or {}).get('series') or []]})
    ours = [m.get('title'), E.folder_title854(it), *re.split(r'\s*:\s+|\s+[-–—|]\s+', str(m.get('title') or ''))]
    for p in HEARD.get(k) or ():
        if not any(same(p.get('title'), y) for y in ours): continue  # a product of the same search, not of this title
        out.append({'by': 'audible', 't': str(p.get('title') or ''), 'sub': str(p.get('subtitle') or ''), 'au': [n for n in names_(p.get('authors')) if not role.search(n)], 'ser': [(RE_EDITION.sub('', str(x.get('title') or '')), str(x.get('sequence') or '')) for x in p.get('series') or [] if x]})
    if (h := A.hc_facts(k)) and h.get('t'):
        ask, kept = lambda x: E.answer_get855(x) or {}, E.kept_roles1351(h.get('id')) or ((), ())
        ser = _row(b[1]) if (b := ask(E.key863(h.get('id'))).get('b')) and len(b) > 1 and b[1] else [(str(h['sp'][0]), str(h['sp'][1] if len(h['sp']) > 1 and h['sp'][1] is not None else ''))] if h.get('sp') else []
        out.append({'by': 'hardcover', 't': str(h['t']), 'sub': str(h.get('su') or ''), 'au': [n for n, r in kept[1] or () if r in ('author', '', None)], 'ser': [(RE_EDITION.sub('', n), q) for n, q in ser]})
    return out


def shelf(A, E, books):
    """What the other books here say: held(series, number, without) and people(name, without)."""
    at, who = {}, {}
    for l_, it in books:
        m = (it.get('media') or {}).get('metadata') or {}; k = f"{l_}_{it['id']}"
        for n, q in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if m.get('seriesName') else ():
            at.setdefault(key(n), []).append((k, number(q)))
            if number(q): at.setdefault((key(n), number(q)), []).append((k, str(m.get('title') or ''), E.lang_of(m.get('language'))))
        if ': ' in str(m.get('title') or ''): at.setdefault(('begins', words(m['title'].split(': ', 1)[0])), []).append(k)
        if m.get('subtitle'): at.setdefault(('alike', words(m.get('title')), words(m['subtitle'])), []).append(k)
        for a in E.author_list732(m.get('authorName')): who.setdefault(words(a), set()).add((k, words(m.get('title'))))
    return at, who


def book(A, E, Q, k, it, at, who):
    m = (it.get('media') or {}).get('metadata') or {}; l_ = k.split('_', 1)[0]; me = words(m.get('title')); lang = E.lang_of(m.get('language'))
    p = str(it.get('path') or it.get('relPath') or '').rstrip('/').split('/'); f = E.folder_series736(it) if l_ not in A.LIBRARY_IDS else (None, None); no = re.match(r'0*(\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?)?)\s+-\s', p[-1])
    r = {x: FIRST.get((k, x)) for x in FIELDS}
    now = {'title': str(m.get('title') or ''), 'subtitle': str(m.get('subtitle') or ''), 'authors': E.author_list732(m.get('authorName')), 'series': [(n, str(q or '')) for n, q in (A.split_series_name(m['seriesName'], E.lib_series_names732(l_)) if m.get('seriesName') else ())]}
    raw = {'title': r['title'] or now['title'], 'subtitle': r['subtitle'] or '', 'authors': names_(r['authors']) or now['authors'], 'series': rows_(r['series']) or ([] if (k, 'series') in FIRST else now['series'])}
    return Book(key=k, lang=lang, t=now['title'], sub=now['subtitle'], au=now['authors'], ser=now['series'], raw=raw, out=facts(A, E, k, it),
                folder={'t': E.folder_title854(it), 'no': no[1] if no else '', 'ser': f[0] or (p[-2] if no and len(p) > 2 else '')},
                held=lambda n, q: [(t, x) for z, t, x in at.get((key(n), number(q)), ()) if z != k], people=lambda n: len({t for z, t in who.get(words(n), ()) if z != k and t != me}),
                shelf=lambda n: sum(z != k for z, _ in at.get(key(n), ())), counted=lambda n: 2 * sum(bool(q) for z, q in at.get(key(n), ()) if z != k) >= sum(z != k for z, _ in at.get(key(n), ())),
                alike=lambda: any(z != k for z in at.get(('alike', me, words(m.get('subtitle'))), ())),
                begins=lambda t: any(z != k for z in at.get(('begins', words(t)), ())),
                line=lambda n: bool(Q.franchise_series692(n) or Q.umbrella_series692(n) or Q.genre_row2323(n) or E.house_row2213(n, None) or A.foreign_series2445(k, [{'name': n}], m.get('language'))))


def run(A, E, books, dry, st, only=None, faulty=()):
    """books: every book of the audiobook and e-book libraries (the shelf); only: the ids that are looked at and may be written, None = all. faulty: item keys with another book's file or metadata, never written."""
    A.journal_last('', 'title'); Q = __import__('abs_series'); MF = __import__('main_fields'); path = os.path.join(A.SCRIPT_DIR, FILE); at, who = shelf(A, E, books)
    old = A.rw_json(path, track=False); old = old if isinstance(old, dict) else {}; new = {} if only is None else dict(old)
    for l_, it in books:
        k = f"{l_}_{it['id']}"
        if only is not None and it['id'] not in only or it.get('isMissing') or (A.OVERRIDES.get(k) or {}).get('ignore'): continue
        try:
            new.pop(k, None); b = book(A, E, Q, k, it, at, who)
            closed = {f for f in FIELDS if MF.held_(A, Q, k, it, f) or (k, f) in YOURS} | ({'series'} if A.user_dropped(k, 'series') else set()); done, doubt = look(b, FIELDS if k in faulty else closed)
            if doubt: new[k] = {'t': b.t, 'doubt': [list(x) for x in doubt]}
            if not done: continue
            f_ = E.full(it['id']); em = f_['media']['metadata']; tags = f_['media'].get('tags')
            cur = {'title': em.get('title') or '', 'subtitle': em.get('subtitle') or '', 'authors': names_(em.get('authors')), 'series': [(x['name'], str(x.get('sequence') or '')) for x in em.get('series') or [] if x.get('name')]}
            first, last = {}, {}
            for _, f, o, v, _ in done: first.setdefault(f, o); last[f] = v
            if any(cur[f] != (o if f != 'series' else [tuple(x) for x in o]) for f, o in first.items()) or any(MF.held_(A, Q, k, it, f, tags) for f in last): continue  # the listing is older than the book
            up = {f: [{'name': n, 'sequence': q or None} for n, q in v] if f == 'series' else [{'name': n} for n in v] if f == 'authors' else v for f, v in last.items()}
            up = {f: v for f, v in up.items() if A.listing_value(f, v) not in A._UNDONE_VAL.get((k, f), ())}
            if len(up) != len(last): continue
            if up.get('subtitle') == '' and (tag := A.file_tag_subtitle(f_)) and fold(tag) == fold(cur['subtitle']) and A.listing_value('subtitle', cur['subtitle']) in NO.get((k, 'subtitle'), ()) and not A.embed_clears_subtitle(k, f_, em.get('asin')):
                if len(up) == 1: continue  # as F973: the file has it as tag, a scan put it back - cleared once, not in every run
                up.pop('subtitle')
            if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, SOURCE):
                kept = [f for f in up if not dry and not A.DRY_RUN and A.listing_value(f, first[f]) not in NO.get((k, f), ())]  # settled by a rule with proof (guard867, SP.guard): nothing was written
                if kept: new[k] = {'t': b.t, 'doubt': [*(new.get(k) or {}).get('doubt', []), *([r, f, f'{o!r} -> {v!r} refused, the value is settled'] for r, f, o, v, _ in done if f in kept)]}
                if len(kept) == len(up): continue
                st['final_check'] = st.get('final_check', 0) + 1
                for r, f, o, v, why in [x for x in done if x[1] in up and x[1] not in kept]: logging.info(f"   🔎 '{em.get('title')}': {f} {o!r} -> {v!r} ({r}: {why})")
        except Exception as e: logging.warning(f"   🔎 Final check of '{k}' failed ({type(e).__name__}: {e})")
    if new != old and not dry and not A.DRY_RUN: A.rw_json(path, new)
