"""F2660 - F2695 (coordinator 2026-12-26): the final check. Eleven control sets of foreign books each had about 9 % faults, every time of new kinds: a rule per pattern does not lower that
number. So the finished book is asked general questions, once every other step has had its say: at the end of its first import and in the pass over the stock.
QUESTIONS is the one table: (rule, field, what is asked, function). A function looks at a Book and answers None (nothing to say) or (field, value or None, why); None as value: doubtful, but no
kept source proves the right one - it stays and is only noted (final_check2660.json). A new question is one function and one line of the table.
What counts as proof: values nobody derived from each other. raw = what the file or the import brought (the first old value in the journal), folder = the folder's name, audible / hardcover = the kept
answers about this very book. No request is made. Your locks, your own values and what you undid are never touched. A value taken away here is refused to every other step (refused2660 in
abs_update), else the step that wrote it writes it again in the next run."""
import collections, difflib, json, logging, os, re, unicodedata

FILE = 'final_check2660.json'
SOURCE = 'final_check2660'
FIELDS = ('title', 'subtitle', 'authors', 'series')
OWN = ('applied:', 'manual', 'review', 'book_page', 'series_page', 'undo')

RE_VOL = re.compile(r'(?i)\b(?:book|volume|vol|part|band|buch|teil|folge|bd|nr|no)\b[\s.#]*(\d+(?:\.\d+)?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|[ivx]+)\b')
NUMS = ('zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten', 'eleven', 'twelve', 'thirteen', 'fourteen', 'fifteen', 'sixteen', 'seventeen', 'eighteen', 'nineteen', 'twenty')  # F3424: up to twenty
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
FORMAT2677 = frozenset('book a and the edition with cassette cassettes cd cds audio audiobook hardcover paperback softcover kindle ebook mp3 unabridged abridged print library binding taschenbuch hoerbuch hoerspiel gebunden pop up board'.split())  # F2752: 'A Pop-up Book' on Winnie-the-Pooh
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
    shelf(series) -> other books here in it; counted(series) -> they have numbers; begins(title) -> other books here go on behind it ('Genghis: Lords of the Bow'); alike() -> its other edition here has the same subtitle; line(series) -> it is no series of its own (franchise, publisher's row, genre).
    genres; nf: it stands in a non-fiction library; ebook; brand(name) -> a known franchise; writers(series) -> how many authors the other books here in it have; writes(series, author) -> one of them; places(series, title) -> that volume's numbers here; cast(series) -> the authors of each other book here in it; draws(name) -> known as an artist and no writer; writer(name) -> Wikidata has a writer who is called so (True, False, None = no answer); known(name) -> the spelling the other books here have; refused(line) -> this subtitle was taken off the book before."""
    def __init__(self, **kw):
        self.key = self.lang = self.t = self.sub = ''; self.au, self.ser, self.out, self.raw, self.folder = [], [], [], {}, {}
        self.labelled = lambda n: 0  # labelled(series) -> other volumes here with 'Book 2', 'Vol. 3' in their title
        self.labels = lambda n: []  # labels(series) -> the titles of those volumes
        self.filed = ''  # the title inside the e-book's file: its own, or the one of the e-book in the same folder and language (F3019)
        self.own_edition = False  # the e-book's copyright page has a year, but no publishing house and no ISBN: the author published it himself (F3258)
        self.lone = lambda: None  # F3568: lone() -> why it is the one story and not the collection
        self.printed = ''  # the title in the file's record and on its pages, when ours is a misprint of it (F2890)
        self.voice = lambda n: ''  # voice(series) -> how Audible writes the title of the audiobook here that is this very volume 1, when it is only the row's name with or without its number (F3338)
        self.pair, self.taken_off = '', lambda t: False  # F3343: the title of this e-book's audiobook (same folder, author, language) when Audible writes it so, too; taken_off(title) -> this check itself took that title off this book
        self.world = lambda n: False  # world(series) -> a listed franchise, or a series three writers or more have books in here ('World of Warcraft')
        self.held, self.people, self.line, self.shelf, self.counted, self.begins, self.alike = lambda n, q: [], lambda n: 0, lambda n: False, lambda n: 0, lambda n: True, lambda t: False, lambda: False
        self.genres, self.nf, self.ebook, self.known, self.refused = [], False, False, lambda n: '', lambda line: False
        self.brand, self.writers, self.writes, self.places = lambda n: False, lambda n: 0, lambda n, a: False, lambda n, t: set()
        self.fuller, self.fronts = lambda: [], lambda h: 0  # F3536: fuller() -> titles 'Front: <our title>' of its other edition here; fronts(front) -> other titles here that Audible and Hardcover both write with this front
        self.others = lambda n: False  # others(series) -> a book with another title stands in it here (F3611)
        self.heard = lambda n: False  # heard(series) -> the audiobook in the folder of this e-book has it (F3582: it decides)
        self.cast, self.draws, self.writer = lambda n: [], lambda n: None, lambda n: None
        self.__dict__.update(kw)

    def names(self):
        """Every name a series of this book has anywhere."""
        return [n for n in dict.fromkeys([*(n for n, _ in self.ser), *(n for x in self.out for n, _ in x['ser']), *(n for n, _ in self.raw.get('series') or []), self.folder.get('ser') or '']) if n]

    def says(self, t):
        """The words of a title that are not its own series, a number or a kind of book."""
        own = {y for n in self.names() for y in words(n)}
        return [y for y in words(t) if y not in own and y not in SMALL and y not in KIND and y not in (NUMS if RE_VOL.search(str(t or '')) else NUMS[:11]) and not re.fullmatch(r'\d+|[ivx]+', y)]


def _short(x):
    """A source's title without its own subtitle and without a bracket behind it."""
    t = str(x['t'] or '').strip(); s = str(x['sub'] or '')
    if s and ': ' in t and same(t.split(': ', 1)[1], s): t = t.split(': ', 1)[0]
    return re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', t).strip() or t


def odd_letters(a, c):
    """a is in another writing than c: 'ヘルモード' for 'Hell Mode: Volume 5'."""
    l = lambda x: any('a' <= y <= 'z' for y in fold(x)); return l(c) and not l(a)


def near(a, c): return bool(bare(a)) and difflib.SequenceMatcher(None, ' '.join(sorted(set(bare(a)))), ' '.join(sorted(set(bare(c))))).ratio() >= 0.9


# F2723, review: a line that tells the kind of book or advertises is not the book behind 'Kadaver 1' ('Zombie-Thriller'), 'Hotel Transsilvanien 1' ('Das Original-Hörspiel zum Kinofilm')
RE_NOBOOK2723 = re.compile(r"(?i)(?:.*[\s-])?(?:hörbuch|hörspiel|light novels?|\w*thriller|\w*krimi|short stor(?:y|ies)|experience)(?:\s+(?:zum|zur|für|for)\b.*)?|.*\bage \d+\+.*|(?:including|inklusive|tipps und tricks|ein wegweiser|nach einer? )\b.*")
RE_FIRST2719 = re.compile(r'(?i)\s*[:,–-]\s+(?:book|band|buch)\s+#?0*(?:1|one|eins|i)$|\s+#?0*1$|\s+(?-i:I)$')  # F2802: 'Dead Tired I', too
RE_RULER2802 = re.compile(r'(?i)^(?:the\s+)?(?:(?:king|queen|emperor|empress|pope|saint|st\.?|prince|tsar|czar|k[öo]nig(?:in)?|kaiser(?:in)?|papst|zar)\s.*|\S+|(?:.*\s)?(?:war|weltkrieg))$')
def first2802(t):
    """The label of volume 1 at a title's end. Review: 'World War I' (1), 'Elizabeth I', 'King James I' are names, no labels: a bare 'I' needs two words in front of it, no war and no ruler."""
    m = RE_FIRST2719.search(t); h = t[:m.start()].strip() if m else ''
    return None if m and (m[0].strip() == 'I' and RE_RULER2802.match(h) or m[0].strip() in ('I', '1') and re.search(r'(?i)\b(?:war|weltkrieg)$', h)) else m




# F2744 ('The Green Princess Trilogy' - 'Fallow, Book 2'): not volume 1, there the title may be the book ('A Darker Shade of Magic' - 'Shades of Magic, Book 1'); not what kind of book it is ('Ein apokalyptischer LitRPG-Roman Band 2', 'Chilling True Stories, Volume 3')
RE_NAMED2744 = re.compile(r'(?i)([^()\[\]:;/]+?)[.,]\s+(?:book|volume|vol\.?|band|buch|teil)\s*#?0*(\d+)')
RE_NONAME2744 = re.compile(r'(?i)^(?:an?|eine?|and|und)\s|\blit ?rpg\b|\w(?:geschichten|serie|reihe|roman|romane)\b|\b(?:guide|experiences|collection|edition|ausgabe|saga|academy|chroni(?:cles?|ken?)|trilog(?:y|ie)|duolog(?:y|ie)|series|cycle|zyklus|files|legends|universe|universum)\b')  # review of 292: 'The Iron Druid Chronicles, Book 2' names a row


# F2850: names of franchises and characters: many authors write books called 'Batman: ...' (counted over the kept answers), the name alone is never the title
BRANDS2850 = frozenset(' '.join(words(x)) for x in ('Batman', 'Superman', 'Wonder Woman', 'Spider-Man', 'Spider Man', 'X-Men', 'The Avengers', 'Avengers', 'New Avengers', 'Iron Man', 'Captain America', 'Captain Marvel', 'Wolverine', 'Deadpool', 'Daredevil', 'Black Panther',
                       'Black Widow', 'Ant-Man', 'Doctor Strange', 'Fantastic Four', 'Guardians of the Galaxy', 'The Incredible Hulk', 'Harley Quinn', 'Justice League', 'Justice League of America', 'Teen Titans', 'Green Lantern', 'Green Arrow', 'The Flash', 'Hellboy', 'Judge Dredd', 'Red Sonja',
                       'Buffy the Vampire Slayer', 'Stranger Things', 'Tomb Raider', 'Pirates of the Caribbean', 'Assassin\'s Creed', 'World of Warcraft', 'Warcraft', 'StarCraft', 'Diablo', 'Mass Effect', 'Dragon Age', 'Resident Evil', 'The Walking Dead', 'Planet of the Apes', 'Teenage Mutant Ninja Turtles'))


def brand2850(name): return ' '.join(words(name)) in BRANDS2850


def bare_brand2850(b):
    """F2850 ('Batman' - 'The Stone King', the check's own split): the title is only the franchise or its hero, the subtitle is the book, and a source writes both as the title: they belong together again."""
    if b.sub and b.brand(b.t) and not RE_VOL.search(b.sub) and any(same(x['t'], f'{b.t}: {b.sub}') for x in b.out): return 'title+subtitle', (f'{b.t}: {b.sub}', ''), 'the title was only the franchise, the source has the book behind it'
    return None


RE_LINE2850 = re.compile(r"(?i)(?:an?|or|how|why|what|when|ein|eine|oder|wie|warum)\s")


RE_LABEL2892 = re.compile(r'(?i)(?:act|part|season|series|volume|vol\.?|book|episode|phase|teil|band|staffel|folge)\s+(?:\d+|[ivx]+|' + '|'.join(NUMS[1:]) + r')[.\s]*')


def misprinted(b):
    """F2890: 'Down Among the Deadman', the importer's folder name; the file itself is called 'Down Among the Dead Men'."""
    return ('title', b.printed, 'a misprint, the file has this title in its record and on its pages') if b.printed and __import__('ebook_content').misprint2890(b.t, b.printed) else None


def label_only(b):
    """F2892 ('Act II' for 'The Sandman: Act II'): 'Part 2', 'Season 3' alone is never a title. A source's title that ends so, else the row in front."""
    part = RE_LABEL2892.fullmatch(b.t.strip())
    if not part and not __import__('abs_series').only_place3510(b.t): return None
    if not part and __import__('abs_series').said3523(b.t, '', [x['t'] for x in b.out]): return None  # F3523: a source calls the book exactly so
    if x := next((x['t'] for x in [*b.out, {'t': str(b.raw.get('title') or '')}] if ' '.join(words(x['t'])).endswith(' ' + ' '.join(words(b.t)))), ''): return 'title', x, 'only the label of a part stood there'
    n = part and next((n for n, q in b.ser if q and not b.line(n) and not b.brand(n) and not b.world(n)), ''); return ('title', f'{n}: {b.t}', 'only the label of a part stood there') if n else None


def style2872(t):
    """How a title writes its number: 'Dead Tired II' -> ('', '', 'roman'), 'Azarinth Healer: Book Two' -> (':', 'book', 'word')."""
    m = re.search(r'(?i)(?:\s*([:,\u2013-])?\s+(book|volume|vol\.?|part|band|buch|teil))?\s+#?(?:(\d+)|((?-i:[IVX]+))|(' + '|'.join(NUMS[1:]) + '))$', str(t or '').strip())
    return (m[1] or '', (m[2] or '').lower(), 'digit' if m[3] else 'roman' if m[4] else 'word') if m else None


def like2872(b, t):
    """F2872 ('Dead Tired 1' beside 'Dead Tired II', Audible has 'Dead Tired I'): one row writes its numbers one way. A title of this very volume, a source's or the folder's (the e-book 'Dead Tired 1' in '01 - Dead Tired I'), in the form all other volumes here have -> it, or ''."""
    f = {style2872(y) for n, q in b.ser if number(q) == '1' for y in b.labels(n)} - {None}
    return next((str(x['t']).strip() for x in [*b.out, {'t': b.folder.get('t') or ''}] if plain2802(x['t']) and plain2802(x['t']) == plain2802(t) and style2872(x['t']) in f), '') if len(f) == 1 and style2872(t) not in f else ''


def sister_label2917(b, w):
    """F2917 ('The Culling Trials, Book 2', Shadowspell Academy #2: Hardcover's 'The Culling Trials' is #1): the title w ends with the label of our own number (2 or more), and every source that has it without the label counts it as another volume of the row. The label tells the two apart -> its place, or None"""
    w = str(w or ''); m = RE_VOL.search(w); q = number(m[1]) if m else ''; q = str(ROMAN.get(q, q)); t = w[:m.start()] if m else ''
    if q in ('', '1') or w[m.end():].strip(' )]') or not any(number(z) == q and not same(n, t) for n, z in b.ser): return None
    at = [{number(z) for n, z in x['ser'] if any(same(n, y) for y, _ in b.ser)} - {''} for x in b.out if same(x['t'], t)]; return m if at and all(o and q not in o for o in at) else None


def voice3338(b):
    """F3338 ('Throne Hunters 1' as e-book, 'Throne Hunters' as audiobook; 'The Heroic Villain' beside 'The Heroic Villain 1'; 'Riftside 1' beside 'Riftside 01'): volume 1 is called like its row and the other volumes here carry their number. Whether volume 1 carries it, too, is the publisher's choice, and one book has one
    title in both libraries: as Audible writes it on the audiobook here. -> that title, or '' (no such audiobook, no labelled volumes, or its label is of another form than the row's: F2719, F2872 decide)"""
    m = first2802(b.t); t = b.t[:m.start()].rstrip(' ,:-–') if m else b.t
    for n, q in b.ser if words(t) else ():
        if number(q) != '1' or words(t) != words(n) or not b.labelled(n) or not (v := b.voice(n)) or b.sub and re.sub(r'\b0+(?=\d)', '', b.t) != v: continue  # with a subtitle only the zero goes ('Riftside 01')
        return v if not first2802(v) or style2872(v) in {style2872(y) for y in b.labels(n)} else ''
    return ''


def title_names_nothing(b):
    """F2660 ('An Kyle Achilles' beside Hardcover's and the folder's 'Pushing Brilliance'; 'The Molly Murphy Band 3'; 'Civil War' #6 for 'Civil War: Fantastic Four'): the title says no more than its series and no source has it.
    Right is the one two witnesses share; or a source's that goes on behind ours, when this is not volume 1 and the source counts it the same."""
    f = b.folder
    if not b.says(b.t) and not b.sub and not RE_VOL.search(str(f.get('t') or '')) and not (RE_VOL.search(b.t) and b.shelf(f.get('ser'))) and f.get('no') and b.says(f.get('t')) and not RE_LIST.search(f['t']) and not RE_NOFOLDER.search(f['t']) and not odd_letters(f['t'], b.t) and key(f.get('ser')) == key(RE_VOL.sub('', b.t)) and number(f['no']) in ({number(q) for _, q in b.ser if q} or {number(q) for _, q in b.raw.get('series') or []} | {number(m[1]) for m in RE_VOL.finditer(str(b.raw.get('title')))}) \
            and not any(same(x['t'], b.t) for x in b.out) and not RE_KINDLINE.fullmatch(f['t']) and not any(same(re.sub(r'\s*[(\[][^()\[\]]*[)\]]', '', f['t']), n) for n in [*b.names(), b.t]): return 'title', f['t'], 'the title only named the series, the folder of this very volume names the book'
    for x in b.out if not b.sub else ():  # the source's title says no more either, but its subtitle is the book: 'Das Lied von Eis und Feuer 04' - 'Die Saat des goldenen Löwen', 'Nancy Drew 55', 'Doctor Who' - 'Technophobia'
        s_ = str(x['sub'] or '').strip(' -–:'); h = s_.split(': '); s_ = h[0] if len(h) == 2 and same(*h) else s_
        if (v := re.match(r'(?i)(.*?\b(?:vol\.?|volume|band|book)\s*(\d+)):\s+(\S.+)$', s_)) and not b.says(b.t) and not b.says(v[1]) and b.says(v[3]) and same(_short(x), b.t) and number(v[2]) in {number(q) for _, q in b.ser} and not RE_KINDLINE.fullmatch(v[3]) and not RE_LIST.search(v[3]) and not foreign(v[3], b.lang): return 'title', v[3], 'the title only named the series, behind the source\'s number stands the book'  # F2705: 'Doctor Who' - 'The Twelfth Doctor, Vol. 6: Sonic Boom'
        if (v := RE_NAMED2744.fullmatch(s_)) and not b.says(b.t) and b.says(v[1]) and same(_short(x), b.t) and float(v[2]) > 1 and any(number(q) == number(v[2]) and key(n) == key(b.t) for n, q in b.ser) \
                and len(words(v[1])) <= 6 and not RE_NONAME2744.search(v[1]) and not RE_STORY.search(v[1]) and not RE_NOBOOK2723.fullmatch(v[1]) and not foreign(v[1], b.lang) and not b.shelf(v[1]): return 'title', v[1], "the title only named the series, the volume's own name stands before the source's number"  # F2744
        if not s_ or len(words(s_)) > 9 or not b.says(s_) or RE_KINDLINE.fullmatch(s_) or RE_NOBOOK2723.fullmatch(s_) or RE_VOL.search(s_) or RE_LIST.search(s_) or not same(re.sub(r'\b0+(?=\d)', '', _short(x)), b.t) or foreign(s_, b.lang): continue
        m = re.search(r'\s(\d+(?:\.\d+)?)$', b.t)
        if not b.says(b.t) and m and not RE_VOL.search(b.t) and any(number(q) == number(m[1]) for _, q in b.ser): return 'title', s_, 'the title only named the series and the number, the source has the book behind it'
        if b.line(b.t) and same(x['t'], f'{b.t}: {s_}'): return 'title', f'{b.t}: {s_}', 'the title only named the franchise'
    if (m := RE_VOL.search(b.t)) and any(number(q) in (number(m[1]), str(ROMAN.get(m[1].lower(), ''))) and same(b.t[:m.start()], n) and any(same(x['t'], f'{b.t}: {n}') for x in b.out) for n, q in b.ser): return 'title', b.t[:m.start()].rstrip(' ,:-–'), 'the label of the first volume, called like its series'
    if (v_ := voice3338(b)) and v_ != b.t: return 'title', v_, 'so Audible writes this very volume'
    if not v_ and (m := first2802(b.t)) and words(b.t[:m.start()]) and any(number(q) == '1' and same(b.t[:m.start()], n) and not b.labelled(n) for n, q in b.ser) and not any(re.search(r'(?i)light novel', x['t']) for x in b.out):
        return 'title', b.t[:m.start()].rstrip(' ,:-–'), 'the first volume is called like its series, and no other volume here is told apart by such a label'  # F2719, F2723 ('Dead Tired 1'; 'Punish the System: Book 1', 'Heaven Fall: Book 1'; not 'Azarinth Healer: Book One' beside 'Book Two')
    w = str(b.raw.get('title') or '')  # F2719, review: 'Heaven Fall: Book 2' arrived after volume 1 had lost its label: both carry it, as when they come together
    if not v_ and (m := first2802(w)) and same(w[:m.start()], b.t) and any(number(q) == '1' and same(b.t, n) and b.labelled(n) for n, q in b.ser) and any(words(x['t']) == words(w) or plain2802(x['t']) == plain2802(w) for x in b.out): return 'title', like2872(b, w) or w, 'the other volumes here carry such a label, and a source writes it'
    if (m := sister_label2917(b, w)) and same(w[:m.start()], b.t): return 'title', w, 'without its label it is called like another volume of the row'  # F2917
    if not v_ and first2802(b.t) and (x := like2872(b, b.t)): return 'title', x, 'the other volumes here write their number so, and a source has this one like them'  # F2872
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


RE_UNIT2931 = re.compile(r'(?i)(?:year|day|night|week|month|arc|jahr|tag|nacht|woche|monat)\s+#?0*(\d+|[ivx]+|' + '|'.join(NUMS[1:]) + r'|eins)')


def first_named(b):
    """F2931 ('Fallen Academy' #1, Hardcover's record is 'Fallen Academy: Year One'): the first volume carries only the row's name, the record of this very volume counts on behind it, in the unit of the story and with the row's own number. 'Book One', 'Volume 1' is a label (F2719) and no name;
    any other line behind the name of a first volume may be its subtitle ('Freakonomics: A Rogue Economist ...', 'Perfect Blue: Complete Metamorphosis'): nothing tells the two apart, it stays as it is."""
    if b.sub: return None
    for x in b.out:
        h = x['t'].split(': ', 1); m = RE_UNIT2931.fullmatch(h[1].strip()) if len(h) == 2 and words(h[0]) == words(b.t) else None
        no = m and number('one' if m[1].lower() == 'eins' else ROMAN.get(m[1].lower(), m[1]))
        if m and any(words(n) == words(b.t) and number(q) == no for n, q in b.ser) and any(key(n) == key(b.t) and number(q) == no for n, q in x['ser']): return 'title', x['t'], "the title only named the series, the record has the volume's own name"
    return None


RE_NTH2932 = re.compile(r'(?i)(?:the\s+)?(?:first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|\d+(?:st|nd|rd|th))\s+(?:book|volume|part)\s+(?:of|in)\s+(?:the\s+)?(.+)')


def file_named(b):
    """F3019 ('12 Miles Below' #1 and 'A Soldier's Life, Book 2', audiobooks; their e-books had become 'The Frozen Realm' and 'Sobral City'): the title is the row's name, Audible writes it so and F2660 stops there. Right is the volume's own name when two that do not
    know of each other have it: Hardcover's record of this very volume, and the title inside the e-book's file, behind the name of the row ('A Soldier's Life: Book 2: Sobral City'). One title for the e-book and the audiobook of one folder, whichever of them is asked."""
    if not b.filed or b.says(b.t): return None
    head = words(RE_VOL.sub('', b.t)); ours = {number(q) for n, q in b.ser if words(n) == head and q}
    if not head or not ours: return None
    part = [y for y in re.split(r'\s*:\s+|\s+[-–—|]\s+', re.sub(r'\s*\([^()]*\)', '', b.filed)) if y]
    if len(part) < 2 or words(part[0]) != head: return None
    for x in b.out:
        r = x['t']
        if x['by'] == 'hardcover' and b.says(r) and any(words(y) == words(r) for y in part[1:]) and any(key(n) == key(' '.join(head)) and number(q) in ours for n, q in x['ser']) and not RE_KINDLINE.fullmatch(r) and not RE_LIST.search(r) and not RE_BOX.search(r) and not foreign(r, b.lang) and not near(r, b.sub):
            return 'title', r, "the title only named the row, Hardcover and the e-book's file have the volume's own name"
    return None


def other_count(b):
    """F2932 ('The Edge Chronicles 7' #1 of 'The Edge Chronicles: Rook Trilogy', the record: 'The Edge Chronicles 7: The Last of the Sky Pirates: First Book of Rook'): the title is the name of the whole row and the volume's number there, no first volume called like its row; a record with the same number has the book
    behind it. A last part '... Book of <row>' is a label. Not when the number belongs to the row's name ('Area 51' #9, 'Monster 1983' #2) nor when the row counts nothing. Review: four digits are no count of volumes ('Metro 2033' #1 of 'Metro')."""
    m = re.fullmatch(r'(\S.*?)\s+#?(\d+)', b.t)
    if not m or b.sub or not 1 < int(m[2]) < 1000 or b.says(b.t) or any(number(q) == number(m[2]) for _, q in b.ser) or any(words(n)[:len(words(b.t))] == words(b.t) for n in b.names()) or not any(q and words(n)[:len(words(m[1]))] == words(m[1]) for n, q in b.ser): return None
    for x in b.out:
        p = [y.strip() for y in x['t'].split(': ')]
        if len(p) < 2 or words(p[0]) != words(b.t): continue
        if len(p) > 2 and (e := RE_NTH2932.fullmatch(p[-1])) and any(set(bare(e[1])) & set(words(n)) for n, _ in b.ser): p.pop()
        t = ': '.join(p[1:])
        if b.says(t) and not re.match(r'(?i)(?:and|or|und|oder)\s', t) and not RE_VOL.search(t) and not RE_LIST.search(t) and not RE_BOX.search(t) and not RE_KINDLINE.fullmatch(t) and not RE_NOBOOK2723.fullmatch(t) and not foreign(t, b.lang): return 'title', t, "the title only named the whole row and its number there, the record has the book behind it"
    return None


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


def own_brackets(b):
    """F2706 ('The Blood of Olympus (Heroes of Olympus Book 5)', no ASIN, 'Heroes of Olympus' #5): the brackets behind the title hold nothing but the row the book has, series and number. That needs no source."""
    m = re.fullmatch(r'(\S.*?)\s*[(\[]([^()\[\]]+)[)\]]', b.t)
    if not m or not words(m[1]): return None
    for n, q in b.ser:
        w, name = list(words(m[2])), [y for y in words(n) if y not in SMALL and y not in KIND] or list(words(n)); nos = [y for y in w if y not in name and y not in SMALL and y not in KIND]
        if all(y in w for y in name) and (not nos and not (set(w) & set(NUMS)) or q and number('-'.join(ONE_NO.get(y, y) for y in nos)) == number(q).replace(' ', '')): return 'title', m[1].strip(), 'the brackets behind it say what the series row says'
    return None


ONE_NO = {n: str(i) for i, n in enumerate(NUMS)}


def title_extra(b):
    """F2671 ('Keeper of the Lost Cities | Book 8 | Legacy', 'House of Robots - Book 1', 'Im Bann der Hexe - Darkest Reign, Band 1', 'The Spy Camp'): beside the title that a source and the folder (or two sources) share
    there are only words of the series, a number, a kind of book or an article."""
    if sister_label2917(b, b.t): return None  # F2917
    if b.pair and words(b.pair) == words(b.t): return None  # F3541 ('Mountain Man: Epilogue'): the audiobook of this very book is called so here and at Audible; F3343 brought the title back in every run
    got = [g for g in map(_short, b.out) if words(g)]; own = {y for n in b.names() for y in words(n)}
    if (m := RE_CODE.search(b.t)) and any(same(b.t[:m.start()], x) for x in [*got, *(y['t'] for y in b.out), b.folder.get('t')]): return 'title', b.t[:m.start()], "a release's own mark stood behind the title"
    if (m := re.search(r',\s+(?:book|band|teil|folge)\s+(\d+(?:\.\d+)?)$', b.t, re.I)) and b.says(b.t[:m.start()]) and not re.search(r':|\s[-–—|]\s', b.t) and any(number(q) == number(m[1]) for _, q in b.ser):
        head = b.t[:m.start()]; h = head.rsplit(', ', 1)
        if len(h) == 2 and key(h[1]) in {key(n) for n, _ in b.ser} and b.says(h[0]): head = h[0]  # 'Lover Unbound, The Black Dagger Brotherhood, Book 5'
        return 'title', head, 'the number of the series row stood behind the title, too'
    if (m := re.fullmatch(r'(\S.*?)\s+#?0*(\d+(?:\.\d+)?)\s+[-–—]\s+(\S.*)', b.t)) and same(m[3], b.folder.get('t')) and not RE_VOL.fullmatch(m[3]) and number(m[2]) == number(b.folder.get('no')) and any(number(q) == number(m[2]) for _, q in b.ser) and not any(same(x['t'], b.t) for x in b.out):
        return 'title', m[3], 'a series and its number stood before the title, the folder has them, too'  # F2715 ('Readyman 01 - Black Autumn' in 'Black Autumn/01 - Black Autumn')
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


def main_large(t):
    """The main words of an English title large, as F2747 has them."""
    return ' '.join(y[0].upper() + y[1:] if (not i or y.strip(',!?.') not in SMALL2748 | LOW2747 | SMALL) and re.fullmatch(r"[a-z]+(?:['’][a-z]+)?[,!?.]?", y) else y for i, y in enumerate(t.split(' ')))


def written_small(t, line):
    """F2838 ('Dirty daddy the chronicles of a family man turned filthy comedian'): the file writes every main word behind the first one small; a source has the same second line with its main words large."""
    big = [y for y in re.findall(r"(?<![\w'’])[A-Za-z][A-Za-z'’]*", line) if len(y) >= 4 and y.lower() not in LOW2747]
    rest = [y for y in re.findall(r"(?<![\w'’])[A-Za-z][A-Za-z'’]*", t.split(' ', 1)[-1]) if len(y) >= 4 and y.lower() not in LOW2747]
    return len(big) >= 3 and all(y[0].isupper() for y in big) and bool(rest) and all(y == y.lower() for y in rest)


def title_tail(b):
    """F2662 ('The Complete Novels of Jane Austen: Volume 2: Sense and Sensibility/Persuasion/...'): behind the title hangs its subtitle or a list of contents. A source, or the folder, must have the title alone."""
    for x in b.out if not b.sub else ():  # 'School of Greatness A Real-World Guide to Living Bigger ...': no sign between the two, but the source has the second as its subtitle
        if RE_OTHERS.fullmatch(str(x['sub'] or '').strip()): continue  # F2730: the end of the title
        s_ = str(x['sub'] or '').strip(); head = b.t[:-len(s_)].rstrip() if len(words(s_)) > 3 and b.t.lower().endswith(' ' + s_.lower()) else ''
        if head and b.lang == 'english' and written_small(b.t, s_): head = main_large(head)
        if words(head) and re.search(r'[^\W_]$', head) and words(head)[-1] not in SMALL and not re.search(r'(?i)\b(?:by|in|for|to|with|from|on|von|mit|für|zu|im|am|summary|guide)$', head): return 'title+subtitle', (head, s_), 'the subtitle hung on the title, without a sign between them'
    for m in re.finditer(r'\s*:\s+|\s+[-–—]\s+', b.t):
        head, rest = b.t[:m.start()].strip(), b.t[m.end():].strip(); listed = len([y for y in re.split(r'\s*[/;|•]\s*', rest) if bare(y)]) >= 3
        if not rest or not listed and not b.says(head): continue
        if not listed and label(rest, b) or not listed and RE_VOL.search(rest): continue  # a label is no subtitle: F2667 / F2671
        if listed and (same(head, b.folder.get('t')) or any(same(head, x['t']) for x in b.out)): return 'title+subtitle', (head, b.sub or rest), 'a list of contents behind the title'
        split = [x for x in b.out if same(rest, x['sub']) and (same(head, x['t']) or same(head, _short(x)))]  # F2745: Hardcover writes 'T: S' and S beside it
        whole = [x for x in b.out if same(x['t'], b.t) and not same(rest, x['sub']) and not (x['sub'] and key(re.sub(r'\s*#?\d+$', '', x['sub'])) in {key(n) for n, _ in b.ser})]  # its own line is only the series ('Race and Ethnicity in the American West Series #1'): it had no other place for the subtitle
        # F2850 ('Batman: The Stone King'): a franchise or its hero is never cut free, and a short line that is no 'A ...' / 'How ...' may be a novel's own name: then a source must have the head alone
        # review of 292: the one source with 'T: S' and S is no witness when S tells the volumes apart ('World of Warcraft: Sylvanas', "Carl Weber's Kingpins: Miami"), when T is the author ('Trish Hinde: Not My Fault') or a quotation mark opens there ('"Brasilien: Sagen, ..."')
        alone = not b.brand(head) and any(same(head, x['t']) for x in b.out) or len(words(rest)) > 2 and (len(words(rest)) > 4 or bool(RE_LINE2850.match(rest)) or factual(b, '')) and not any(f(head) for f in (b.brand, b.line, b.world)) and not any(words(head) == words(a) for a in b.au) and head.count('"') % 2 == 0 and head.count('„') == head.count('“')
        if not listed and split and not whole and alone and not b.begins(head): return 'title+subtitle', (head, b.sub or (rest if re.search(r"['’]", rest) and not re.search(r"['’]", split[0]['sub']) else split[0]['sub'])), 'the subtitle hung on the title'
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
        if number(q) or b.line(n) or len(several(b.t)) > 2 or __import__('series_places').main_row2935(n, b.au) or any(number(z) and key(m) == key(n) for m, z in b.ser) or not (v := _proved(p := _places(b, n))): continue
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
            rest = [y for i, y in enumerate(parts) if i != named[key(n)] and b.says(y) and not __import__('abs_series').only_place3510(y)]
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


def series_dot(b):
    """F2717 ('The Rise and Fall of D.O.D.O' of a folder, which cannot end in a dot; Audible: 'D.O.D.O.'): an abbreviation keeps its last dot, when a source or the book's own title writes the name so."""
    says = [*(m for x in b.out for m, _ in x['ser']), b.t, *(x['t'] for x in b.out)]
    new = [(f'{n}.', q) if re.search(r'(?:^|\s)(?:[^\W\d_]\.)+[^\W\d_]$', n) and any(m == f'{n}.' for m in says) else (n, q) for n, q in b.ser]
    return ('series', new, 'the last dot of the abbreviation was missing') if new != b.ser else None


def series_twice(b):
    """F2674 ('Haunted Guesthouse' #2 beside 'A Haunted Guesthouse Mystery' #2): one series in two rows with the same number. The name a source has stays."""
    for i, (n, q) in enumerate(b.ser):
        for j, (o, z) in enumerate(b.ser):
            if i == j or number(q) != number(z) or not q or key(re.sub(rf'(?i)\s+{KINDS}$', '', n)) != key(re.sub(rf'(?i)\s+{KINDS}$', '', o)) or b.shelf(n): continue
            bare_ = lambda y: words(re.sub(r'\([^)]*\)', ' ', y))  # 'Over the Garden Wall (Collection)': the plain name stays
            if bare_(n) == bare_(o) != words(n) and words(o) == bare_(o) or not (bare_(n) == bare_(o) != words(o)) and any(words(m) == words(o) for x in b.out for m, _ in x['ser']) and not any(words(m) == words(n) for x in b.out for m, _ in x['ser']): return 'series', [y for y in b.ser if y != (n, q)], f'{o} is the same series'
    return None


def one_row3611(b):
    """F3611 (row_names; switch DECIDE_ONE_ROW, only told: volume by volume it took the name of a real sub-series away, 'The First Law Trilogy' beside 'First Law World'; an e-book keeps what its audiobook has; 'Shaman': the file and Audible 'The Cole Trilogy (Gordon)' #2, Hardcover and 'The Physician' here 'Cole Family Trilogy' #2; the e-book got the second name from its audiobook): one row under two names with one number. The name no other
    title here has goes, the one the other volumes have stays or, when a source names it with this number for this author, takes its place. Only when one name has all the proper words of the other: 'Word and Void' #1 and 'Shannara' #1 are two rows."""
    core = lambda n: {w for w in words(re.sub(r'\([^)]*\)', ' ', n)) if w not in SMALL and w not in KIND}
    one = lambda a, c: bool(core(a)) and bool(core(c)) and (core(a) <= core(c) or core(c) <= core(a))
    for i, (n, q) in enumerate(b.ser):
        if not number(q) or b.line(n) or b.others(n) or b.heard(n): continue
        here = [o for o, z in b.ser if key(o) != key(n) and number(z) == number(q) and b.others(o) and one(n, o)]; rest = [x for j, x in enumerate(b.ser) if j != i]
        said = [] if here else list(dict.fromkeys(b.known(o) or o for x in b.out for o, z in x['ser'] if key(o) != key(n) and number(z) == number(q) and b.others(o) and one(n, o) and any(b.writes(o, a) for a in b.au) and not any(key(o) == key(y) for y, _ in b.ser)))
        if not here and len(said) != 1: continue
        new = rest if here else [*b.ser[:i], (said[0], q), *b.ser[i + 1:]]; why = f"'{(here or said)[0]}' is the name the other volumes here have"
        return ('series', new, why) if __import__('row_names').told('one_row', b.t, b.ser, new, why) else None
    return None


def lone3336(b, o):
    """F3336 ('Four Past Midnight' #1-4, four novellas: Hardcover's short entry and the folder say '1'): a source counts a set by its FIRST place, so the first number of a range speaks against the range only from a source that would write a range, too: Audible's product, Hardcover's full record.
    The folder, the file and Hardcover's short entry ('sp', a number alone; kept when the full answer is not there) cannot tell. o: {who: number}"""
    return bool(set(o) - {'folder', 'raw'} - {x['by'] for x in b.out if x.get('short')})


def number_against_all(b):
    """F2675 ('Artemis Fowl and the Arctic Incident' as #1-2, Audible and the folder: #2; 'Vampire Academy Box Set' as #1, Hardcover: #1-4): the number of the row is nobody's, two say the same other one. A set stands with the range a source gives, not as volume 1."""
    for i, (n, q) in enumerate(b.ser):
        q, p = number(q), _places(b, n); o = {w: v for w, v in p.items() if w != 'raw'}; out = [v for w, v in o.items() if w != 'folder']
        if not q or b.line(n) or not out: continue
        if m := re.fullmatch(r'(\d+)', q):
            r = {z for z in b.places(n, b.t) if re.fullmatch(rf'{q}-\d+', z)}
            if len(r) == 1 and not lone3336(b, o): return 'series', [*b.ser[:i], (n, r.pop()), *b.ser[i + 1:]], 'the other edition of this very book here holds these places, and nobody counts it as one volume'
        if (m := re.fullmatch(r'(\d+)-(\d+)', q)) and q not in p.values() and (v := _proved(o)) and (v != m[1] or lone3336(b, o) and q not in b.places(n, b.t)) and int(m[1]) <= float(v) <= int(m[2]) and not RE_BOX.search(b.t): return 'series', [*b.ser[:i], (n, v), *b.ser[i + 1:]], f"one volume, {' and '.join(sorted(o))} say #{v}"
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


def subtitle_world(b):
    """F2718 ('Shadows Rising', World of Warcraft #17: 'World of Warcraft: Shadowlands'): the franchise and one of its parts. The book must stand in that very franchise; a line that says something ('Star Wars: The Fall of the Jedi and What Came After') stays."""
    p = re.split(r'\s*:\s+|\s+[-–—]\s+', b.sub or '')
    if any(b.world(n) and same(p[0], n) for n, _ in b.ser) and (len(p) == 1 or len(p) == 2 and 0 < len(words(p[1])) <= 3): return 'subtitle', '', 'only the franchise and one of its parts'
    return None


def subtitle_edition(b):
    """F2677 ('... and Make the Competition Irrelevant Unabridged'): the kind of recording is no part of the line."""
    if RE_BEFORE2753.fullmatch(b.sub.strip()): return 'subtitle', '', 'only where it was published before'
    if words(b.sub) and all(y in FORMAT2677 for y in words(b.sub)) and set(words(b.sub)) - {'book', 'a', 'and', 'the', 'edition', 'with', 'up', 'board'}: return 'subtitle', '', 'only the kind of file or print'  # 'Book and Cassette'
    m = re.fullmatch(r'(?i)(.*?\w[^\w\s]*?)[\s,;:–(\[-]+(?:(?:complete (?:and|&) )?unabridged|ungekürzt|ungekürzte (?:lesung|ausgabe)|unabridged (?:edition|audiobook))[\s)\].]*', b.sub or '')
    return ('subtitle', m[1].rstrip(' .,;:'), 'the kind of recording stood in it') if m else None


def subtitle_kind(b):
    """F2673 ('Historischer Roman', 'Roman, Abenteuer'): the line only names the kind of book."""
    return ('subtitle', '', 'only a kind of book') if words(b.sub) and all(x in KINDS2673 for x in fold(b.sub).split()) and not any(same(x['sub'], b.sub) for x in b.out) and not b.alike() else None


def subtitle_genre_series(b):
    """F3610 (row_names; switch DECIDE_GENRE_SERIES): 'A LitRPG/GameLit Series' says only what kind of book it is."""
    R = __import__('row_names'); return ('subtitle', '', "only the kind of book and 'Series'") if R.genre_series3610(b.sub) and R.told('genre_series', b.t, repr(b.sub), "''", "only the kind of book and 'Series'") else None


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


RE_EDITOR = re.compile(r'(?i)\s*[(\[](?:hg|hrsg|herausgeber(?:in)?|eds?|editors?|autor(?:in)?|authors?)\.?[)\]]\.?$')


def author_mark(b):
    """F2703 ('Stevan Paul (Hg.)'): what a person did for the book is no part of the name."""
    new = [RE_EDITOR.sub('', a).strip() for a in b.au]
    return ('authors', list(dict.fromkeys(new)), 'the note behind the name is no part of it') if new != b.au and all(len(words(a)) > 1 for a, o in zip(new, b.au) if a != o) else None


def author_nobody(b):
    """F2930 ('Stunt City' by 'N.N.'): a placeholder for 'no name' is no author; F645 did it for audiobooks with Audible's product only. 'Anonymous', 'Various' are credits and stay. The folder's author when a source names him too, else nobody: ABS shows the book without an author."""
    nobody = lambda a: ''.join(words(a)) in __import__('abs_series').AUTHOR_NO_NAME
    rest = [a for a in b.au if not nobody(a)]
    if rest == b.au: return None
    f = b.folder.get('au') or ''
    return 'authors', rest or [a for a in dict.fromkeys(a for x in b.out for a in x['au']) if words(a) and words(a) == words(f) and not nobody(a)][:1], 'a placeholder for no name is no author'


def author_twice(b):
    """F2707 ('Fyodor Fyodor Dostoyevsky', Audible): a word of the name doubled. Only when the single form is somebody: an author here or at a source, or a writer at Wikidata who does not have the doubled form there. 'Yuen Yuen Ang', 'Jay Jay French', 'Edwin Abbott Abbott', 'Alexander Roda Roda' are names."""
    def one(a):
        w = a.split(' '); x = ' '.join(y for i, y in enumerate(w) if not i or fold(y) != fold(w[i - 1]))
        return x if x != a and len(x.split()) > 1 and (b.people(x) or any(words(x) == words(y) for z in b.out for y in z['au']) or b.writer(a) is False and b.writer(x)) else a
    new = list(map(one, b.au)); return ('authors', list(dict.fromkeys(new)), 'a word of the name stood there twice') if new != b.au else None


def author_draws(b):
    """F2709 (Cliff Nielsen on 'The Mortal Instruments Boxed Set', Sal Murdocca on 'Vacation Under the Volcano'): Hardcover credits the cover artist without a role. He is no author when three things hold: two other books of the series or more are here, all of one author of this book and none of his;
    he has no other book here; and he is known as one who draws (the role in Hardcover's kept records, else Wikidata, asked only for such a name and kept). No answer: he stays."""
    if len(b.au) < 2: return None
    for n, _ in b.ser:
        cast = b.cast(n); main = [a for a in b.au if cast and all(words(a) in c for c in cast)]
        if len(cast) < 2 or not main: continue
        off = [a for a in b.au if a not in main and not any(words(a) in c for c in cast) and not b.people(a) and words(a) != words(b.folder.get('au')) and b.draws(a)]
        if off: return 'authors', [a for a in b.au if a not in off], f"{', '.join(off)} drew for it, the other volumes are by {main[0]} alone"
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


# ---- F2690 - F2695 (coordinator 2026-12-27, control set 12)
RE_ADVERT = re.compile(r"(?i)\b(?:best ?sell\w*|award|prize|preis|nominated|shortlisted|soon to be|now a|motion picture|netflix|hbo|as seen on|podcast|bonus|exclusive|with a new|foreword|vorwort|introduction by|by the author|from the author|sequel to|prequel|\d+(?:st|nd|rd|th) (?:birthday|anniversary)|celebrating|liebt|lieben)\b")
RE_STORY = re.compile(r"(?i)\b(?:novels?|novellas?|romans?|krimis?|thrillers?|romances?|romantasy|fantasy|lit ?rpg|gamelit|isekai|cultivation|myster(?:y|ies)|sagas?|series|serie|reihe|trilog(?:y|ie)|adventures?|abenteuer|tales?|stor(?:y|ies)|geschichten?|erzählung(?:en)?|märchen|legends?|wars|chronicles?|collection|anthology|omnibus|"
                      r"editions?|ausgabe|abridged|unabridged|illustrated|annotated|version|translation|volume|vol|book|books|band|teil|part|dramati\w+|bbc|radio|lectures?|courses?|gesprochen|gelesen|hörspiel|hörbuch|read by|summary|zusammenfassung|workbook)\b")
FACTUAL = frozenset('biographies & memoirs|biography|memoir|autobiography|history|psychology|philosophy|business|economics|politics|political science|science|true crime|self-help|self help|personal development|personal success|health|religion|christianity|social science|sociology|nature|travel|education|military history|world war ii|mathematics|physics|technology|parenting|relationships|money & finance|cooking|journalism|essays|law|medicine'.split('|'))
RE_INVENTED = re.compile(r"(?i)fiction|novel|fantasy|romance|thriller|mystery|horror|lit ?rpg|adventure|short stories|children|young adult|humorous|crime(?<!true crime)|classics|poetry|drama|manga|comic|erotic|dystop|apocalyp|sleuth|detective|space opera|paranormal|fairy|mytholog")


def contents_(t):
    """(head, list) of a title that is a list of three works and more: 'The Cat Who...: Could Read Backwards; Ate Danish Modern; Turned On and Off'"""
    m = re.match(r'([^:]+?):\s+(.+)$', str(t or '')); head, rest = (m[1].strip(), m[2].strip()) if m else ('', str(t or '').strip())
    parts = [y for y in re.split(r'\s*;\s*|\s+/\s+', rest) if words(y)]
    return (head, rest, parts) if len(parts) >= 3 else None


def set_lost(b):
    """F2690 (the three-in-one edition of The Cat Who... became its first novel, as Hardcover files it under that): the file's title lists three works and more, ours names only the first of them. The file is the set: its own title comes back,
    the list as subtitle."""
    c = contents_(b.raw.get('title')); t = words(b.t)
    if not c or contents_(b.t) or RE_LIST.search(b.t) or not t: return None
    head, rest, parts = c
    if t not in {words(parts[0]), (*words(head), *words(parts[0]))} and not (len(t) > 2 and ' '.join(t).endswith(' '.join(words(parts[0])))) or any(f" {' '.join(words(y))} " in f" {' '.join(t)} " for y in parts[1:]): return None
    return ('title+subtitle', (head, rest), 'the file is a set of several works, only the first was left') if head else ('title', rest, 'the file is a set of several works, only the first was left')


def series_named(b):
    """F2691 ('Fallen' by Lauren Kate, 'Fallen' #1 of five at Hardcover, taken off as "single novel is no series"): the import had a series called like the book, and the source that names it counts three volumes or more, or other books here are in it.
    Its number only when the source gives #1 to a book that is no set."""
    if b.ser: return None
    for n, q in b.raw.get('series') or []:
        if key(n) != key(re.split(r':\s', b.t)[0]) or b.line(n): continue
        src = [(m, number(z)) for x in b.out for m, z in x['ser'] if key(m) == key(n) and (x.get('volumes') or 0) >= 3]
        # F2836 ('Die Unausstehlichen und ich'): the e-book's own file has the row, and Audible files this very title by this author as number 1 of it: two who say it is a series. The file alone ('Blackout' #1, 'Dracula' #1) or Audible alone is not enough
        if not src and b.ebook and number(b.folder.get('no')) in ('', '1') and number(q) in ('', '1'): src = [(m, '1') for x in b.out if x['by'] == 'audible' and same(x['t'], b.t) and {words(a) for a in b.au} & {words(a) for a in x['au']} for m, z in x['ser'] if key(m) == key(n) and number(z) == '1']
        if not src and not b.shelf(n): continue
        no = '1' if any(z == '1' for _, z in src) and number(q) in ('', '1') and number(b.folder.get('no')) in ('', '1') and not contents_(b.raw.get('title')) and not RE_BOX.search(f"{b.t} {b.raw.get('title')}") and not _taken(b, n, '1') else ''
        return 'series', [(n, no)], 'a series of several volumes, called like its first one'
    return None


def number_twice(b):
    """F2692 ('Virgin River Books 1-4 1-4'): the same number or range twice at the end, and a source or the folder has the title with it once."""
    m = re.fullmatch(r'(.*?\S\s+)(\d+(?:\.\d+)?(?:\s?[-–]\s?\d+)?)[\s,(#]+(\d+(?:\.\d+)?(?:\s?[-–]\s?\d+)?)\)?', b.t); bare_ = lambda y: re.sub(r'\s', '', y.replace('–', '-'))
    if not m or bare_(m[2]) != bare_(m[3]): return None
    t = (m[1] + m[2]).strip()
    return ('title', t, 'the number stood there twice') if any(words(y) == words(t) for y in (*(x['t'] for x in b.out), b.folder.get('t'))) else None


def series_in_subtitle(b):
    """F2693 ('Mord unterm Reetdach', Audible's subtitle: 'Kristan Dennermann 1', no series there): the line below Audible's German title is the name of a series and a number. Of 6,642 such lines beside a series row 93 % give that row's name and number, 5 % its number under a longer or shorter name, 1.2 % another number.
    English lines ('Natural Health Beyond 50', 'The Old Testament 19') are no such label."""
    if b.ser or b.lang != 'german' or b.raw.get('series') or b.nf or b.genres and factual(b, ''): return None
    for x in b.out:
        m = re.fullmatch(r"([^\W\d_][^:;,()\[\]|/!?–—]*?)\s+0*(\d{1,2})", str(x['sub'] or '').strip()) if x['by'] == 'audible' and not x['ser'] and same(x['t'], b.t) else None
        if not m or m[2] == '0' or not {words(a) for a in b.au} & {words(a) for a in x['au']}: continue
        n = m[1].strip(); w_ = words(n)
        if len(w_) > 6 or w_[0] in ('ein', 'eine', 'der', 'die', 'das') and re.search(rf'(?i)(?:{KINDS}|krimi|fall)$', n) and w_[0].startswith('ein') or not n[0].isupper() or key(n) == key(b.t) or w_[-1] in (*KIND, 'staffel', 'nummer', 'episode', 'ab', 'von', 'bis', 'um', 'mit', 'in', 'und', 'novelle', 'level', 'season', 'wolke', 'route', 'area', 'zimmer', 'gleis', 'stunde', 'uhr', 'nr', 'sitzung', 'platz', 'tage', 'jahre') \
                or set(w_) & {'band', 'teil', 'folge', 'staffel', 'sammelband', 'hoerspiel', 'hoerspiele', 'hoerbuch', 'box', 'boxset', 'special', 'edition', 'zwischen', 'komplett', 'komplette', 'kapitel', 'lesung'} or b.line(n): continue
        n = b.known(n) or n
        if b.folder.get('no') and number(b.folder['no']) != m[2] or any(number(z) not in ('', m[2]) for y in b.out for o, z in y['ser'] if key(o) == key(n)): return 'series', None, f'{n} #{m[2]} stands below its title, others give another number'
        if any(y['ser'] and not any(key(o) == key(n) for o, _ in y['ser']) for y in b.out): return 'series', None, f'{n} #{m[2]} stands below its title, another source names another series'
        if _taken(b, n, m[2]): return 'series', None, f'{n} #{m[2]} stands below its title, but another book has that place'
        return 'series', [(n, m[2])], "the line below Audible's title names it"
    return None


def world_behind(b):
    """F2699 ('Blood Ties (World of Warcraft: Midnight)', no series at Audible): the brackets behind the title name a series of this library, alone or with more behind a colon ('Dragonflight', 'Midnight': the game's expansion).
    Such a name does not belong into a title; it is the book's series, without a number (nobody gave one). A shared world has three authors here; else the series must be this author's own ('Small Magics (Kate Daniels)', not 'What If?').
    Franchises with rules of their own (Star Wars) and known names that are no series here (Warhammer 40,000) only leave the title."""
    m = re.fullmatch(r'(\S.*?)\s*\(([^()]+)\)', b.t); g = m[2].strip() if m else ''
    if not m or not words(m[1]) or re.search(r'\d', g) and not b.brand(re.split(r':\s', g)[0]): return None
    for n in dict.fromkeys((g, re.split(r':\s', g)[0])):
        x = b.known(n); mine = bool(x) and bare(x) == bare(n) and not set(words(n)) <= set(NUMS) | KIND | SMALL
        if b.brand(n) or b.line(n) and mine: return 'title', m[1].strip(), f'{n} is a franchise, no part of the title'
        if not mine or b.shelf(x) < 3 or b.writers(x) < 3 and not any(b.writes(x, a) for a in b.au): continue
        if b.ser or b.raw.get('series') and any(key(o) != key(x) for o, _ in b.raw['series']): return 'title', m[1].strip(), f'{x} is a series, no part of the title'
        return 'title+series', (m[1].strip(), [(x, '')]), f'{x} is the series, no part of the title'
    return None


def set_places(b):
    """F2700 ('Dragonflight / Dragonquest', Hardcover: 'Pern (Chronological Order)' #16-17; here 'Pern' counts as published: #16-17 are two other books): the title names the works of the set, and each of them is a volume here. The set has their places."""
    if len(b.ser) != 1 or b.ser[0][1] and not re.search(r'\d\s?[-–]\s?\d', b.ser[0][1]) or not re.search(r'\s/\s|\s(?:and|und|&)\s|;\s', b.t): return None
    n, q = b.ser[0]; p = [b.places(n, x) for x in re.split(r'\s+/\s+|\s+(?:and|und|&)\s+|;\s+', b.t) if not same(x, n)]
    if len(p) < 2 or any(len(x) != 1 for x in p): return None
    v = sorted(int(y) for x in p for y in x if y.isdigit())
    if len(v) != len(p) or v != list(range(v[0], v[0] + len(v))) or (new := f'{v[0]}-{v[-1]}') == number(q): return None
    return 'series', [(n, new)], 'the works in its title have these places here'


RE_OTHERS = re.compile(r'(?i)(?:and|und|&)\s+(?:other|andere|weitere)\s+(?:(?:short|selected|classic|kurze)\s+)?(?:tales|stories|poems|essays|plays|novellas|erzählungen|geschichten|kurzgeschichten|märchen|gedichte)(?:\s+(?:of|from|about|by|von|aus|über)\s+\S+(?:\s+\S+){0,5})?')


def others_cut(t, new):
    """F2730: does the new title only lose the end '... and Other Stories'? (F879 did, with Hardcover and the folder as witnesses: 'The Adventure of the Christmas Pudding')"""
    t, new = words(t), words(new); return bool(new) and len(t) > len(new) and t[:len(new)] == new and bool(RE_OTHERS.fullmatch(' '.join(t[len(new):])))


def lone_title(b):
    """F3568 ('I Am Legend and Other Stories', 'Graveyard Shift and Other Stories from Night Shift'): the one story carries the collection's title, that came from a subtitle at Hardcover: the end goes."""
    m = re.fullmatch(rf'(\S.*?)[\s,:]+(?:{RE_OTHERS.pattern[4:]})', b.t, re.I)
    if not m or not (why := b.lone()) or not (same(b.raw.get('title'), m[1]) or same(b.folder.get('t'), m[1])): return None
    return 'title', m[1].strip(), why


def lone3568(A, E, k, it, at):
    """F3568: why this book is the one story and not the collection of its name, or None. An e-book by its words (kept from the look into the file): fewer than 15,000, or no more than its audiobook in the same folder has, that is the story alone;
    an audiobook when Audible writes this very product without the end and its cover does not name other stories, either. The folder with the collection's name speaks against both. Nothing is asked."""
    m = (it.get('media') or {}).get('metadata') or {}; l_ = k.split('_', 1)[0]; f = (E.folder_key739(it.get('path')), E.lang_of(m.get('language')) or language(m.get('title')))
    if RE_OTHERS.search(str(E.folder_title854(it) or '')): return None
    if l_ in A.LIBRARY_IDS:
        a = (A.SOURCE_STATE.get(k) or {}).get('aud') or {}
        if not a.get('title_raw') or not a.get('asin') or a['asin'] != m.get('asin') or (A.RESULTS.get(k) or {}).get('status') != 'ok' or RE_OTHERS.search(f"{a['title_raw']} {a.get('subtitle_raw') or ''}"): return None
        rows = __import__('cover_proofs').kept(A, E, it['id'])
        return 'Audible and the cover name no other stories' if rows and not re.search(r'(?i)\b(?:stories|tales|erz.hlungen|geschichten|other)\b', ' '.join(r[0] for r in rows)) else None
    n = (TEXTS2890.get(k) or {}).get('nw')
    if not isinstance(n, int) or n < 500 or (TEXTS2890.get(k) or {}).get('v') != 'right': return None
    if n < 15000: return f'{n} words are no collection'
    s = at.get(('lone', *f)); return f'{n} words, as many as its audiobook with this one story' if s and n <= s / 3600 * 9300 * 1.25 else None


def title_others(b):
    """F2730 (owner, 'The Foundling' - 'And Other Tales of Prydain'): '... and Other Tales / Stories' is the end of the book's title, not its subtitle. 'And Other Cosmic Quandaries', 'And Other True Tales of Madness, Love ...' are subtitles."""
    if not RE_OTHERS.fullmatch(b.sub.strip()) or RE_VOL.search(b.t) or RE_OTHERS.search(b.t): return None
    if why := b.lone(): return 'subtitle', '', why  # F3568
    s = b.sub.strip(); return 'title+subtitle', (f'{b.t.rstrip(" ,:")} {s[0].lower()}{s[1:]}', ''), 'the end of the title stood in the subtitle'


def own_front3557(h, rows, rest='', alone=False):
    """F3557 ('The Royal Ranger: The Red Fox Clan' in "Ranger's Apprentice: The Royal Ranger", owner's run of 2026-12-31): are the words in front of the title only a part of the name of the book's own row? The audiobook step takes exactly those away (F582: a part of two words or more);
    the long title of the other edition or of Audible is no witness against it. alone: a source has the title without them; then also the row's name without its 'Trilogy' ("The Farseer: Assassin's Apprentice" in 'The Farseer Trilogy').
    F3559: not when the rest is no title of its own ('Mountain Man: Origins', 'The High Republic: Tales', 'Die Zwerge: Die Trilogie'), and not for a side work ('Mistborn: Secret History', #3.5): it is no volume of the row, the world's name belongs to it. rows: [(name, number)]"""
    Q = __import__('abs_series'); g = str(rest or '').strip(' .!?')
    if not bare(h) or g and (Q.GENERIC574.fullmatch(g) or Q.GENERIC_REST663.match(g) or not Q._real_title810(g)): return False
    for n, q in rows:
        if re.search(r'\d\.\d', str(q or '')): continue
        ps = re.split(r'\s*:\s+|\s+[-–—]\s+', str(n or ''))
        if len(ps) > 1 and any(bare(h) == bare(p) for p in ps if len(p.split()) >= 2) or alone and bare(h) == tuple(y for y in bare(n) if y not in KIND): return True
    return False


def front_cut(b):
    """F3536 ('Secret History: Mistborn' of the import became 'Secret History'; it is 'Mistborn: Secret History', and its row 'The Mistborn Saga'): two witnesses - Audible, Hardcover, the other edition here - have the title with the same words in front. Those are part of it when they are
    neither the name of a row of the book nor a known franchise and no other book here is called so by both ('Life Reset: Salvation', 'Life Reset: Conquest': a label)."""
    has = [(x['by'], str(x['t']).strip()) for x in b.out if ': ' in str(x['t'] or '')] + [('here', t) for t in b.fuller()]
    for t in dict.fromkeys(t for _, t in has):
        h, _, r = t.partition(': ')
        if words(r) != words(b.t) or len({y for y, u in has if words(u) == words(t)}) < 2 or RE_VOL.search(h) or b.fronts(h) or b.brand(h) or RE_SHOP3542.fullmatch(h.strip()): continue  # F3542 ('AmazonClassics: Dracula'): a publisher or a shop
        if own_front3557(h, [*b.ser, *(y for x in b.out for y in x['ser'])], r, any(same(x['t'], b.t) for x in b.out)): continue
        rows = [bare(z) for n, _ in [*b.ser, *(y for x in b.out for y in x["ser"])] for z in (n, (RE_NOVEL3542.match(str(n)) or ['', ''])[1])]  # F3542: 'A Cormoran Strike Novel' is the row 'Cormoran Strike'  # not the folder: it is called 'Mistborn'
        if any(n and bare(h)[:len(n)] == n for n in rows) or re.search(r'\d|\b[IVX]+$', h): continue
        return 'title', t, 'two sources have these words in front, no label'
    return None


RE_SHOP3542 = re.compile(r"(?i)(?:audible|amazon|kindle)(?:\s*(?:originals?|classics|exclusive|studios|singles?|original\s+stories|edition))?|(?:e-?book|audio\s*book|hörbuch|hörspiel)|(?:\S+\s+){0,2}(?:\S*classics|press|publishing|publications|publishers?|verlag|library|bibliothek|originals?)")
RE_NOVEL3542 = re.compile(r"(?i)^(?:an?\s+)?(\S.*?)\s+(?:novels?|thrillers?|myster(?:y|ies)|romane?|krimis?)$")


RE_ED3537 = re.compile(r'(?i)[\s,:(\[–-]+(?:\d{1,2}(?:st|nd|rd|th)|first|second|third|fourth|fifth|revised|expanded|special|deluxe|new|\d{1,2}\.|zweite|dritte|vierte|neue|erweiterte|überarbeitete)\s+(?:edition|ausgabe|auflage)[)\]]?')


def edition_cut(b):
    """F3537 ('Heroes of Last Resort: 3rd Edition', volume 3 of 'The Other Guys', became 'Heroes of Last Resort' - the title of volume 1): the edition is no ornament when another number of the same row has the title without it."""
    if not any(number(q) and b.places(n, b.t) - {'', number(q)} for n, q in b.ser): return None
    for x in b.out:
        t = str(x['t'] or '').strip()
        if words(t)[:len(words(b.t))] == words(b.t) != words(t) and (m := RE_ED3537.search(t)) and m.end() == len(t) and words(t[:m.start()]) == words(b.t): return 'title', t, 'another volume of the row is called so without the edition'
    return None


def subtitle_cut(b):
    """F2708 ('The Brothers Karamazov, Great Expectations, Moby Dick, The Call of the Wild, The'): Audible cut a list off in the middle. The whole line of another source, else without the piece of a name."""
    m = re.fullmatch(r'(.+,.+?)\s*,\s*(?:the|an?|der|die|das|and|und|&)?', b.sub.strip(), re.I)
    if not m: return None
    whole = next((x['sub'] for x in b.out if words(x['sub'])[:len(words(b.sub))] == words(b.sub) and len(words(x['sub'])) > len(words(b.sub)) and not re.search(r'(?i),\s*(?:the|an?|der|die|das|and|und|&)?$', x['sub'].strip())), '')
    if not whole and m[1].count('(') > m[1].count(')'): m = [0, m[1][:m[1].rindex('(')].rstrip(' ,:-–')]
    if not words(whole or m[1]): return None
    return 'subtitle', whole or m[1], 'the list was cut off in the middle'


def subtitle_series(b):
    """F2702 ('A Mage Errant Anthology (Mage Errant)', no series; Hardcover has the row): the brackets behind the subtitle hold the series. They go; the series comes back when a source has it, too."""
    m = re.fullmatch(r'(\S.*?)\s*\(([^()]+)\)', b.sub)
    if not m or not words(m[2]): return None
    row = next(((n, q) for x in b.out for n, q in x['ser'] if bare(n) == bare(m[2]) and not b.line(n)), None)
    if not row and not any(bare(n) == bare(m[2]) for n, _ in b.ser): return None
    if b.ser or not row: return 'subtitle', m[1].strip(), 'the series stood in brackets behind it'
    return 'subtitle+series', (m[1].strip(), [(b.known(row[0]) or row[0], number(row[1]) if row[1] and not _taken(b, *row) else '')]), 'the brackets behind the subtitle and a source name the series'


def title_sentences(b):
    """F2694 ('Die Touristin. Diese Insel ist ein Traum. Und dein tödliches Verhängnis'): behind the title of a German novel hang two sentences of the cover. They go below it. 'Digital. Kriminell. Menschlich.' and 'Die Olchis. Das Original-Hörspiel' are titles."""
    m = re.fullmatch(r'([^.!?:–]{3,40})(?:\.|\s+[–-])\s+((?:[^.!?]+[.!?]\s+)+[^.!?]+[.!?]?)', b.t)
    if not m or b.lang != 'german' or b.sub or b.ser or not any(re.search(r'(?i)thriller|mystery|crime|suspense|romance', g) for g in b.genres) or len(words(m[1])) > 5 or RE_STORY.search(b.t) or re.search(r'\d|/', b.t): return None
    s_ = [y for y in re.split(r'(?<=[.!?])\s+', m[2]) if words(y)]
    if len(s_) < 2 or not m[2][0].isupper() or any(len(words(y)) < 2 for y in s_) or sum(len(words(y)) for y in s_) < 6 or not set(fold(m[2]).split()) & WORDS['german']: return None
    return 'title+subtitle', (m[1].strip(), m[2].strip()), 'two sentences of the cover hung on the title'


RE_LIFE = re.compile(r'(?i)\b(?:oral history|(?:auto)?biography|(?:auto)?biografie)\b')  # F2731 ('Die Hard: An Oral History')


def factual(b, line):
    """Is the book none of fiction? Its library or its genres say so; without any genre only a line of four words or more that no novel has."""
    if b.nf: return True
    if b.genres: return any(g.lower() in FACTUAL for g in b.genres) and not any(RE_INVENTED.search(g) for g in b.genres if g.lower() != 'true crime')
    return not b.ser and not b.raw.get('series') and (len(words(line)) >= 4 or bool(RE_LIFE.search(line)))


RE_FIELD2936 = re.compile(r'(?i)^adventures\s+(?:in|of|on|with|among|from)\s+')  # F2936 'Adventures in Math and Science': of a book whose genres say non-fiction it is no novel's word; without genres it can be a row ('Adventures of the Bailey School Kids')
RE_TRUE2936 = re.compile(r'(?i)\bnon[\s-]?fiction\b')


def told_true2936(b):
    """F2936: a book without genres here, but Hardcover's readers call it 'non-fiction' and nothing of a novel (177 of 177 such books of the library are none)."""
    g = [str(z) for x in b.out for z in x.get('gen') or ()]
    return any(RE_TRUE2936.search(z) for z in g) and not any(RE_INVENTED.search(RE_TRUE2936.sub('', z)) for z in g)


def subtitle_lost(b):
    """F2695 ('Economy and Society', 'Scale', 'Empire of Blue Water', 'Streams in the Desert'): non-fiction whose real subtitle was found and not written - the steps before trust the line only in the non-fiction library or with Hardcover's votes, and these books stand
    among the novels without votes; a line cut off the file's title went nowhere. Two places say the same line: the file's title, Hardcover's title, Hardcover's subtitle, Audible. The file's own line is enough alone, and so is Hardcover's field when the genres say non-fiction."""
    if b.sub or not b.ebook or b.lang not in ('english', 'german') or any(key(n) != key(b.t) for n, _ in b.ser): return None
    said = []; clean = lambda y: re.sub(r'\s*\([^()]*\s\d+\)$', '', re.sub(r'\s+', ' ', str(y or ''))).strip(' .,;:-–')  # '... zum Erfolg zu führen (Erfolgreiche Elternschaft 1)'
    if m := re.match(r'(.+?)(?:\s*[:|]|\s*[-–—])\s+(.{8,})$', str(b.raw.get('title') or '')):
        if same(m[1], b.t): said.append(('file', clean(m[2])))
    for x in b.out:
        h = x['t'].split(': ', 1)
        if len(h) == 2 and same(h[0], b.t): said.append((x['by'] + ' title', clean(h[1])))
        if x['sub'] and (same(x['t'], b.t) or len(h) == 2 and same(h[0], b.t)): said.append((x['by'], clean(x['sub'])))
    for who, line in said:
        n = sum(words(y) == words(line) for _, y in said); w_ = words(line)
        if len(w_) < 3 and not RE_LIFE.search(line) or any(words(y) != words(line) for _, y in said) or RE_STORY.search(RE_FIELD2936.sub('', line) if (b.genres or told_true2936(b)) and not b.ser and not b.raw.get('series') else line) or RE_ADVERT.search(line) or RE_LIST.search(line) or foreign(line, b.lang) or b.lang == 'german' and language(line) == 'english' or label(line, b) or same(line, b.t) or not factual(b, line): continue
        if any(words(a) and f" {' '.join(words(a))} " in f" {' '.join(w_)} " for a in b.au) or re.search(r'\s(?:\d{1,2}|\d+\s?[-–]\s?\d{1,2})$', line) or line == line.lower() or b.refused(line): continue
        if n >= 2 or who == 'file' or b.genres and who in ('hardcover', 'audible'): return 'subtitle', line, f"the book's own second line: {' and '.join(dict.fromkeys(z for z, y in said))}"
    return None


RE_BEFORE2753 = re.compile(r'(?i)[(\[]?\s*(?:originally|first|previously|formerly)\s+(?:published|released|titled|appeared)\s+(?:in|as|by|under|with)\b[^:;|]*')  # '(Originally published in the e-book anthology THREE WEDDINGS AND A MURDER)'
RE_ROMAN2754 = re.compile(r'(?i)(?:an?|eine?)\s+(?:[\w-]+\s+){0,3}?[\w-]*(?:roman|novel|krimi|thriller|liebesgeschichte|romance|erzählung|mystery)\b.*')


def title_behind(b):
    """F2754 ('Herbststürme | Ein bewegender Roman über Familie, ...'): the line behind '|' tells the kind of book. F2756 ('Sacred economics money, gift, & society in the age of transition'): the title ends with the book's own subtitle. F2757 ('Franz Kafka, Die Verwandlung'):
    the author's full name before the title; not when the book is about him ('Malcolm X, A Life')."""
    p = re.split(r'\s+\|\s+', b.t)
    if len(p) == 2 and b.says(p[0]) and RE_ROMAN2754.fullmatch(p[1]): return 'title', p[0], 'the line behind it tells the kind of book'
    s, w = words(b.sub), words(b.t)
    if len(s) > 3 and w[-len(s):] == s and len(w) > len(s):
        m = [x for x in re.finditer(r'[^\W_]+(?:[\'’][^\W_]+)*|&', b.t)]; head = b.t[:m[len(w) - len(s)].start()] if len(m) == len(w) else ''; head = head.strip() if re.search(r'\w\s+$', head) else ''  # only a blank between them: 'Sherlock Holmes: A Study in Scarlet' stays
        if head and words(head) == w[:-len(s)] and w[len(w) - len(s) - 1] not in SMALL and not re.search(r'(?i)\b(?:by|in|for|to|with|from|on|von|mit|für|zu|im|am|summary|guide)$', head): return 'title', head, 'its own subtitle hung on the title'
    if len(b.au) == 1 and len(words(b.au[0])) > 1 and (m := re.fullmatch(re.escape(b.au[0]) + r',\s+((?:Der|Die|Das|Ein|Eine|The|An)\s+\S.*)', b.t)) and not re.search(r'(?i)\b(?:life|story|biograph\w*|leben|man|woman|mann|frau|portr\w+|years|jahre|collection|essential|complete|best|works|novels|werk\w*|letters?|briefe?|diar(?:y|ies)|journals?|tagebuch|tagebücher|(?:auto)?biogra\w*|memoirs?|erinnerungen|interviews?|speeches|reden|poems?|poetry|gedichte|girl|boy|mädchen|junge|stories|erzählungen|legend|legende)\b', m[1]):
        return 'title', m[1], "the author's name stood before the title"
    return None


RE_SET2746 = re.compile(r'(?i)trilog|duolog|dilog|tetralog|quartet|collection|sammlung|omnibus|sammelband|gesamtausgabe')


def set_first(b):
    """F2746 ('Die New-York-Trilogie' - 'Stadt aus Glas / Schlagschatten / Hinter verschlossenen Türen', Hardcover: 'New York Trilogy' #1): the title is the series' own name, the line below lists its works: that is no volume 1. The works' own places here, '1-3' for a trilogy
    with three works, else no number."""
    works = [y for y in re.split(r'\s+/\s+|\s*;\s+', b.sub) if bare(y)]
    if len(works) < 2 or not RE_SET2746.search(b.t): return None
    for i, (n, q) in enumerate(b.ser):
        if number(q) != '1' or key(n) != key(b.t) or b.line(n): continue
        p = [b.places(n, y) for y in works]; v = sorted(int(y) for x in p if len(x) == 1 for y in x if y.isdigit())
        new = f'{v[0]}-{v[-1]}' if len(v) == len(works) and v == list(range(v[0], v[0] + len(v))) else '1-3' if re.search(r'(?i)trilog', b.t) and len(works) == 3 else ''
        if not new and RE_SET2746.search(n): continue  # review of 292: the row counts sets ('The Agatha Christie Collection' #1 with three novels)
        return 'series', [*b.ser[:i], (n, new), *b.ser[i + 1:]], 'all works of the series stand in it, that is no volume 1'
    return None


# F2751 ('Die Betrogene – Das ungekürzte Hörspiel'): what kind of recording it is, no part of the title
RE_FORM2751 = re.compile(r'(?i)\s+[-–—]\s+(?:(?:das|die|eine?)\s+)?(?:(?:(?:un)?gekürzte[sn]?|original)[\s-]*)+(?:hörspiel|hörbuch|lesung)$')
ROMAN2751 = re.compile(r'\s+[-–—]\s+(?=[IVX]+$)(X{0,2})(IX|IV|V?I{0,3})$')


def title_form(b):
    """F2751: the kind of recording behind the title; the season as a Roman numeral when a source's line names the season ('Verborgener Mond - IX' - 'Warrior Cats, Staffel 9: ...')."""
    if (m := RE_FORM2751.search(b.t)) and b.says(b.t[:m.start()]): return 'title', b.t[:m.start()], 'the kind of recording is no part of the title'
    if (m := ROMAN2751.search(b.t)) and b.says(b.t[:m.start()]):
        no = 10 * len(m[1]) + (ROMAN.get(m[2].lower(), 0) if m[2] else 0)
        if any(int(z) == no for y in [b.sub, *(x['sub'] for x in b.out)] for z in re.findall(r'(?i)\b(?:staffel|season)\s+(\d+)\b', str(y or ''))): return 'title', b.t[:m.start()], 'the number of the season stood behind the title'
    return None


LOW2747 = frozenset('with from into over upon than that when then your this like near until about after before behind between under without through against among around during beyond across onto till have been does them they'.split())


def title_case(b):
    """F2747 ('Atomic habits' - 'An Easy & Proven Way to Build Good Habits & Break Bad Ones'): an English title with a small main word; a source writes the same words large, or its own subtitle does and is written large throughout."""
    w = b.t.split()
    if b.lang != 'english' or len(w) < 2 or re.search(r'[:(\[]|\s[-–—]\s', b.t) or not w[0][:1].isupper() or w[0].isupper() and len(w[0]) > 3: return None
    at = [i for i, y in enumerate(w) if i and re.fullmatch(r"[a-z]{4,}[,!?.]?", y) and y.strip(',!?.') not in LOW2747]
    if not at or any(re.search(r'[^\x00-\x7f’–—]', y) for y in w): return None
    for x in b.out:
        o = _short(x).split()
        if len(o) == len(w) and words(' '.join(o)) == words(b.t) and all(o[i][:1].isupper() and not o[i].isupper() for i in at): return 'title', ' '.join(o[i] if i in at else y for i, y in enumerate(w)), f"{x['by']} writes its main words large"
    main = [y for y in re.findall(r"(?<![\w'’])[A-Za-z][A-Za-z'’]*", b.sub) if len(y) >= 4 and y.lower() not in LOW2747]; mixed = any(re.match(r'[a-z]', y) and i not in at and y.lower() not in SMALL2748 | LOW2747 for i, y in enumerate(w))  # 'dplyr', 'say', 'mini-guide'
    if len(main) >= 4 and not mixed and all(fold(w[i]) in {fold(y) for y in main} for i in at) and all(y[0].isupper() and not y.isupper() for y in main) and language(b.sub) == 'english': return 'title', ' '.join(y[0].upper() + y[1:] if i in at else y for i, y in enumerate(w)), 'its subtitle has every main word large'
    return None


SMALL2748 = frozenset('of the and to in an a for on at by or'.split())


def title_hyphen(b):
    """F2856 ('The Raven Haired Rogue'): Hardcover writes this very title with a hyphen between a noun and its '-ed' word in front of another word ('Raven-Haired Rogue', 'One-Eyed King'). Only there: 'Commander in Chief', 'Wolf-Speaker' are a matter of taste."""
    if b.lang != 'english' or '-' in b.t: return None
    for x in b.out:
        for t in (str(x['t']), str(x['t']).split(': ')[0]):
            if x['by'] == 'hardcover' and t.replace('-', ' ') == b.t and re.search(r'\b[A-Z][a-z]+-[A-Z][a-z]+ed [A-Z]', t) and all(re.fullmatch(r'[A-Z][a-z]+-[A-Z][a-z]+ed', w) for w in t.split() if '-' in w): return 'title', t, "the source writes the compound word with its hyphen"
    return None


def subtitle_small(b):
    """F2748 ('A Brief History Of The Twenty First Century'): an English subtitle with every small word large gets them small, as a title (F795). Not one that has a small word right, a name of its own ('and The Man Who Was Thursday') or an 'A' that begins a second line."""
    w = b.sub.split(' ')
    if b.lang != 'english' or len(w) < 4 or b.sub.isupper() or re.search(r'\s[-–—]\s|[:;|/(\[+]|\.\s', b.sub) or language(b.sub) != 'english': return None
    at = [i for i, y in enumerate(w) if 0 < i < len(w) - 1 and y.lower() in SMALL2748]
    if len(at) < 2 or any(w[i] == w[i].lower() for i in at): return None
    if any(y[:1].islower() for y in w) or any(re.search(r'[^\w\'’]$', w[i - 1]) and w[i] != 'And' or w[i] == 'The' and w[i - 1] == 'And' or w[i] in ('A', 'An') and w[i - 1].lower() not in SMALL2748 | LOW2747 or w[i] == 'A' and w[i + 1].lower() == 'to' for i in at) or sum(y.isupper() and len(y) > 3 for y in w) > 1: return None
    return 'subtitle', ' '.join(y.lower() if i in at else y for i, y in enumerate(w)), 'the small words of an English line are small'


def subtitle_start(b):
    """F2838 ('the Women of Genghis Khan', as Hardcover has it): a line below the title begins large. 'or The Skeleton in the Cupboard', 'and Other Disturbances' go on from the title; 'iPhone ...' is a name."""
    m = re.match(r"([a-zäöü]+)(?=[\s,'’-]|$)", b.sub)
    if not m or b.lang not in ('english', 'german') or m[1] in ('or', 'and', 'oder', 'und', 'aka', 'alias', 'by', 'von', 'e'): return None
    if any(re.match(re.escape(w_) + r"(?![\w])", b.sub) for a in b.au for w_ in (str(a), str(a).split(' ')[0]) if w_[:1].islower()): return None  # 'bell hooks' writes her name so
    return 'subtitle', b.sub[0].upper() + b.sub[1:], 'a line begins with a large letter'


RE_EBOOK3313 = re.compile(r'(?i)(?:\s*[,;:–-]\s+|\s+[(\[])with\s+(?:free\s+|bonus\s+)?e-?book[)\]]?$')


def title_product(b):
    """F3313 ('The Princess and the Goblin, with eBook'): what the shop sells beside it is no part of a title."""
    t = RE_EBOOK3313.sub('', b.t).strip(); return ('title', t, "a note on the product, no part of the title") if t != b.t and words(t) else None


def series_of_folder(b):
    """F3314 ('Princess Irene and Curdie' #1, file title 'Princess Irene and Curdie', folder 'Princess Irene and Curdie/01 - The Princess and the Goblin'): the file named the row where the title belongs, so the book looked like a single novel and its row went. Now that the title is the folder's, the file and
    the folder say the same row and the same number."""
    n, q = b.folder.get('ser') or '', number(b.folder.get('no'))
    if b.ser or not q or q == '0' or not key(n) or b.line(n) or not same(b.t, RE_EBOOK3313.sub('', b.folder.get('t') or '')) or key(n) == key(b.t) or key(RE_VOL.sub('', str(b.raw.get('title') or ''))) != key(n): return None
    if not any(key(m) == key(n) and number(z) == q for m, z in b.raw.get('series') or []) or _taken(b, n, q): return None
    return 'series', [(b.known(n) or n, q)], 'so the file and the folder, the title had only named the series'


def title_label(b):
    """F3315 ('The Princess Diaries, Volume III: Princess in Love', #3 there; Hardcover: 'Princess in Love'): in front of the title stand the name of its own row and its own number, and a source has the book without them. Light novels keep the label, their sources have it, too."""
    m = re.fullmatch(r'(?i)(.+?)\s*[,:–-]?\s+(?:book|volume|vol\.?|part|band|buch|teil)\s*#?(\d+|[ivx]+|' + '|'.join(NUMS[1:]) + r')\s*[:–-]\s+(\S.*)', b.t)
    if not m or any(key(g) == key('Light Novel') for g in b.genres or ()) or not any(key(m[1]) == key(n) and number(ROMAN.get(m[2].lower(), m[2])) == number(q) for n, q in b.ser): return None
    x = next((x for x in b.out if same(_short(x), m[3])), None); return ('title', m[3], f"{x['by']} has the title without the row and its number") if x else None


def title_words3312(sub, title):
    """F3312 ('hall Dragon King' below 'In the Hall of the Dragon King'): two words or more, all out of the title and in its order, with some left out between them: they say nothing the title does not.
    A piece of the title as it stands there ('Sagen und die Mythen') is no such line: F2662 and F2754 judge which of the two is cut."""
    s, w = words(sub), words(title); t = iter(w); return len(s) > 1 and all(y in t for y in s) and not any(w[i:i + len(s)] == s for i in range(len(w)))


def subtitle_repeats(b): return ('subtitle', '', 'only words of the title itself') if title_words3312(b.sub, b.t) else None


def title_person(b):
    """F3317 ('H.P. Lovecraft' by H. P. Lovecraft; Hardcover: 'H.P. Lovecraft: The Complete Fiction'): the title is only the author's name, so the line behind it is what names the book, whatever other steps think of 'Complete'."""
    w = lambda x: ''.join(words(x))
    if b.sub or not any(w(b.t) == w(a) for a in b.au): return None
    for x in b.out:
        h = x['t'].split(': ', 1); s = h[1] if len(h) == 2 and w(h[0]) == w(b.t) else x['sub'] if w(x['t']) == w(b.t) else ''
        if s.strip() and w(s) != w(b.t) and not foreign(s, b.lang): return 'subtitle', s.strip(), f"the title is only the author's name, {x['by']} has the line behind it"
    return None


def subtitle_doubled(b):
    """F3318 (Audible: "Murder and Mystery in Greenwich, America's Wealthiest Communiity"): one word has a letter twice that no word has twice, and another source has the same line with it once."""
    if not b.sub: return None
    for x in b.out:
        a, c = b.sub.split(), x['sub'].split(); d = [(y, z) for y, z in zip(a, c) if y != z]
        if len(a) == len(c) and len(d) == 1 and words(d[0][0]) != words(d[0][1]) and re.sub(r'(?i)(i|u|y|a)\1|(\w)\2(?=\2)', lambda m: m[1] or m[2], d[0][0], count=1) == d[0][1]: return 'subtitle', x['sub'], f"a letter stood there twice, {x['by']} has the word right"
    return None


CAPS3319 = frozenset('the complete entire full series saga trilogy collection omnibus box boxed set edition books die komplette gesamte ganze serie reihe trilogie sammlung sammelband gesamtausgabe'.split())


def title_shouts(b):
    """F3319 ('Stars, Steel, Sin: THE COMPLETE SERIES'): the label behind a title that is not in capitals itself. Only words that tell a set, never a name ('Artemis: NASA')."""
    m = re.fullmatch(r'(.*[a-zäöüß].*:\s+)([A-ZÄÖÜ]+(?:\s+[A-ZÄÖÜ]+)+)', b.t)
    if not m or not set(m[2].lower().split()) <= CAPS3319: return None
    return 'title', m[1] + ' '.join(y.capitalize() if not i or b.lang == 'english' or y.lower() not in ('komplette', 'gesamte', 'ganze') else y.lower() for i, y in enumerate(m[2].split())), 'the label behind it stood in capitals'


def subtitle_editions(b):
    """F2839 ('Much Ado about Nothing' - 'Arden Performance Editions'): the name of a publisher's row of editions is no line about the book. 'Dunkle Edition', 'The Complete Illustrated Edition' tell this edition from another and stay."""
    return ('subtitle', '', "only the name of a publisher's row of editions") if re.fullmatch(r"(?:[A-Z][\w'’.&-]*\s+){1,4}Editions", b.sub.strip()) else None


def several(t): return [y for y in re.split(r'\s+/\s+|\s*;\s+', str(t or '')) if bare(y)]


def set_single(b):
    """F2841 ("The Magician's Nephew / The Lion, The Witch and the Wardrobe / The Horse and His Boy", Hardcover: #1): the title lists three works or more, so it is not one volume of the row. The places its works have here, else no number."""
    works = several(b.t)
    if len(works) < 3 or len(b.ser) != 1: return None
    n, q = b.ser[0]
    if not re.fullmatch(r'\d+(?:\.0)?', str(q or '')) or b.line(n) or RE_BOX.search(n): return None
    p = [b.places(n, y) for y in works]; v = sorted(int(y) for x in p if len(x) == 1 for y in x if y.isdigit())
    return 'series', [(n, f'{v[0]}-{v[-1]}' if len(v) == len(works) and v == list(range(v[0], v[0] + len(v))) else '')], 'a set of several works has not the place of one volume'


def own_edition3258(e):
    e = e or {}; yr = e.get('yr') or {}; return e.get('v') == 'right' and e.get('nv') is not None and bool(yr.get('c') or yr.get('p')) and not yr.get('t') and not yr.get('o') and not e.get('np') and not e.get('ni')


def spelled3258(b):
    """F3258 ('Judgement Day', the folder's name; the e-book's file and Hardcover: 'Judgment Day'): an e-book, one word is one letter off, the file's own record and Hardcover write it the same way, and no source writes it like us -> theirs."""
    if not b.ebook or not b.filed: return None
    t = re.sub(r'\s*[(\[][^()\[\]]*[)\]]\s*$', '', b.filed).strip(); a, c = words(b.t), words(t)
    if len(a) != len(c) or len(d := [(x, y) for x, y in zip(a, c) if x != y]) != 1 or min(map(len, d[0])) < 6 or any(z.isdigit() for z in d[0]) or t.isupper() or t.islower(): return None
    x, y = d[0]
    if sum(max(i2 - i1, j2 - j1) for o, i1, i2, j1, j2 in difflib.SequenceMatcher(None, x, y, autojunk=False).get_opcodes() if o != 'equal') != 1 or x + 's' == y or y + 's' == x: return None
    # a British original and its American edition differ just so, and Hardcover's record is that of the same edition: no second witness. Only the author's own edition is the original: its copyright page names no house and no number ('Judgment Day' 2014)
    way = lambda w: ''.join(__import__('functools').reduce(lambda s, r: re.sub(r[0], r[1], s), __import__('ebook_content')._WAYS2890, w).split())
    if way(x) == way(y) and not b.own_edition: return None
    if any(words(z['t']) == a for z in b.out) or not (h := next((z['t'] for z in b.out if z['by'] == 'hardcover' and words(z['t']) == c), '')): return None
    return 'title', h, "the file's own record and Hardcover write it so"


def row_form3262(b):
    """F3262 ('The Perfect Planet', the folder's name; the file: 'Astronuts Mission Three: The Perfect Planet', volume 2 here: 'AstroNuts Mission Two: The Water Planet'): the file's record has our title behind the row's name, one word and this very number, and a volume next to it stands here in that form -> the
    same form, the row's name written as it is here."""
    if not b.ebook or ':' in b.t: return None
    for n, q in b.ser:
        m = re.match(rf'(?i)\s*{re.escape(n)}\s+([^\W\d_]+)\s+(\w+)\s*:\s+(\S.*)$', b.filed or '')
        if not m or not str(q).isdigit() or number(m[2]) != number(q) or words(re.sub(r'\s*\([^()]*\)\s*$', '', m[3])) != words(b.t): continue
        near_ = [t for z in (int(q) - 1, int(q) + 1) for t, _ in b.held(n, str(z)) if (y := re.match(rf'{re.escape(n)}\s+{re.escape(m[1])}\s+(\w+)\s*:\s+\S', t)) and number(y[1]) == str(z)]
        if near_: return 'title', f'{n} {m[1]} {m[2]}: {b.t}', "the file's own title, in the form of the volume next to it"
    return None


def form3559(title, series, filed, others):
    """F3559 ('AstroNuts Mission Three: The Perfect Planet'): the title says '<row> <word> <its number>: ...', the file says it, too, and the volume before or behind it stands here so: the form F3262 gives. No step cuts it."""
    for n, q in series or ():
        m = re.match(rf'(?i){re.escape(str(n))}\s+([^\W\d_]+)\s+(\w+)\s*:\s+\S', str(title or ''))
        if not m or m[1].lower() in KIND or not str(q or '').isdigit() or number(m[2]) != number(q) or words(filed) != words(title): continue
        if any((y := re.match(rf'(?i){re.escape(str(n))}\s+{re.escape(m[1])}\s+(\w+)\s*:\s+\S', str(t))) and number(y[1]) in (str(int(q) - 1), str(int(q) + 1)) for t in others): return True
    return False


def pair_title3343(b):
    """F3343 ('Unfinished Tales', no series: 'the title only named the series' made the e-book 'Unfinished Tales of Númenor and Middle-Earth', the audiobook kept its name; 'Throne Hunters', 'The Heroic Villain 1'): the e-book has no word of Audible about it, its audiobook has. What this check took off the e-book although its audiobook is called so,
    here and at Audible, comes back. The volume's own name (F3019) is asked for both of them and stays."""
    if b.pair and words(b.pair) != words(b.t) and b.taken_off(b.pair) and not file_named(b): return 'title', b.pair, 'its audiobook here is called so, and Audible writes it so'
    return None


QUESTIONS = (  # rule, field asked, question, function. The order counts: a later question sees what an earlier one repaired
    ('F2690', 'title', 'is it a set, and only its first work is left?', set_lost),
    ('F2692', 'title', 'does a number stand there twice?', number_twice),
    ('F2706', 'title', 'do the brackets behind it only repeat the series row?', own_brackets),
    ('F2699', 'title', 'does a franchise or the series stand in brackets behind it?', world_behind),
    ('F2694', 'title', 'do sentences of the cover hang on it?', title_sentences),
    ('F2850', 'title', 'is it only a franchise, and the book stands in the subtitle?', bare_brand2850),
    ('F2890', 'title', 'is it a misprint of the title in the file?', misprinted),
    ('F3258', 'title', 'do the file and Hardcover write one word otherwise?', spelled3258),
    ('F3262', 'title', 'does the volume next to it carry the name of the row and its number?', row_form3262),
    ('F2892', 'title', 'is it only the label of a part?', label_only),
    ('F2660', 'title', 'does the title say more than its series?', title_names_nothing),
    ('F3313', 'title', 'does a note on the product hang on it?', title_product),
    ('F3315', 'title', "does the row's name with its own number stand in front of it?", title_label),
    ('F2931', 'title', "does the record count the first volume behind the row's name?", first_named),
    ('F2932', 'title', 'is it only the whole row and its number there?', other_count),
    ('F3019', 'title', "is it only the row's name, and the e-book's file has the volume's?", file_named),
    ('F3343', 'title', 'did this check take a title off that its audiobook has here and at Audible?', pair_title3343),
    ('F2661', 'title', 'does any source, the file or the folder have this title?', title_known),
    ('F2662', 'title', 'does a subtitle or a list of contents hang on it?', title_tail),
    ('F2667', 'title', "does the title name a series the book's row lacks?", series_in_title),
    ('F2671', 'title', 'does anything of the series hang on it?', title_extra),
    ('F3568', 'title', 'is it the one story and not the collection of its name?', lone_title),
    ('F2730', 'title', "does the end of the title ('and Other Tales') stand in the subtitle?", title_others),
    ('F2708', 'subtitle', 'was a list cut off in the middle?', subtitle_cut),
    ('F2702', 'subtitle', 'does the series stand in brackets behind it?', subtitle_series),
    ('F2668', 'series', 'has a series gone that the import and a source had?', series_lost),
    ('F3314', 'series', 'has the row gone that the file had for a title?', series_of_folder),
    ('F2691', 'series', 'has a real series gone because its first volume is called like it?', series_named),
    ('F2693', 'series', "does the line below the source's title name a series?", series_in_subtitle),
    ('F2672', 'series', 'does anybody but the file know the series?', series_known),
    ('F2678', 'series', 'does the kind of edition stand in the name of a series?', series_name),
    ('F2717', 'series', 'has an abbreviation lost its last dot?', series_dot),
    ('F2674', 'series', 'does one series stand there twice?', series_twice),
    ('F3611', 'series', 'does one row stand there under a name no other volume here has?', one_row3611),
    ('F2675', 'series', "is the row's number nobody's, and two agree on another?", number_against_all),
    ('F2676', 'series', 'does the title name the volume the row lacks?', number_in_title),
    ('F2700', 'series', 'do the works in its title stand here at other places?', set_places),
    ('F2746', 'series', 'does a set of all its works stand there as volume 1?', set_first),
    ('F2841', 'series', 'does a set of three works stand there as one volume?', set_single),
    ('F2665', 'series', 'has a number gone that two witnesses had?', number_lost),
    ('F2666', 'title', 'has the number of the volume gone everywhere?', volume_lost),
    ('F2663', 'subtitle', "is the subtitle in the book's language?", subtitle_language),
    ('F2664', 'subtitle', "is it more than the label of the book's own series?", subtitle_label),
    ('F2718', 'subtitle', 'is it more than the name of the franchise?', subtitle_world),
    ('F2677', 'subtitle', 'is the kind of recording left in it?', subtitle_edition),
    ('F2673', 'subtitle', 'does it say more than the kind of book?', subtitle_kind),
    ('F3610', 'subtitle', 'does it say more than the kind of series?', subtitle_genre_series),
    ('F3312', 'subtitle', 'does it only repeat words of the title?', subtitle_repeats),
    ('F3317', 'subtitle', "is the title only the author's name?", title_person),
    ('F3318', 'subtitle', 'does a letter stand there twice?', subtitle_doubled),
    ('F2695', 'subtitle', 'was a real subtitle found and not written?', subtitle_lost),
    ('F2669', 'authors', 'is an author the name of the series?', author_is_series),
    ('F2930', 'authors', "is one of them only a placeholder for 'no name'?", author_nobody),
    ('F2707', 'authors', 'does a word stand twice in a name?', author_twice),
    ('F2709', 'authors', 'is one of them the artist?', author_draws),
    ('F2703', 'authors', 'does a note stand behind a name?', author_mark),
    ('F2670', 'authors', 'is a name the wrong way round?', author_turned),
    ('F2751', 'title', 'does the kind of recording or the season stand behind it?', title_form),
    ('F2754', 'title', 'does a line, its own subtitle or the author hang on it?', title_behind),
    ('F2747', 'title', 'is a main word of an English title small?', title_case),
    ('F3319', 'title', 'does the label behind it stand in capitals?', title_shouts),
    ('F2856', 'title', 'does a compound word lack its hyphen?', title_hyphen),
    ('F2748', 'subtitle', 'are the small words of an English line large?', subtitle_small),
    ('F2839', 'subtitle', "is it only the name of a publisher's row of editions?", subtitle_editions),
    ('F2838', 'subtitle', 'does the line begin small?', subtitle_start),
    ('F3536', 'title', 'have two sources more words in front, which are no label?', front_cut),
    ('F3537', 'title', 'is another volume called so, because the edition was cut off?', edition_cut),
)


def look(b, closed=()):
    """-> ([(rule, field, old, new, why)], [(rule, field, why)]): the repairs, the doubts. closed: fields that are not ours to write. b is changed on the way."""
    done, doubt = [], []; Q_ = __import__('abs_series'); at = {'title': 't', 'subtitle': 'sub', 'authors': 'au', 'series': 'ser'}
    for rule, field, _, ask in QUESTIONS:
        r = ask(b)
        if not r: continue
        if rule == 'F2660' and b.pair and same(b.pair, b.t) and 'title' in r[0]: continue  # F3343: the audiobook of this very book is called so at Audible and here: one title in both
        new = {r[0]: r[1]} if '+' not in r[0] else dict(zip(r[0].split('+'), r[1])); new = {f: v for f, v in new.items() if v != getattr(b, at[f])}
        if new.get('title') and Q_.bad_cut3523(new['title'], b.t, b.ser, [x['t'] for x in b.out], b.lang == 'german'): continue  # F3523: also for title_extra and title_label, which label_only undid in every run ('Mountain Man: Epilogue')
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


_ROM2802 = {str(v): k.upper() for k, v in ROMAN.items()}
def plain2802(t):
    """F2802: a title with the number at its end in digits: 'Dead Tired I' = 'Dead Tired 1' = 'Dead Tired, Book One'."""
    m = re.fullmatch(r'(?i)(.*?\S)(?:\s*[:,–-]?\s+(?:book|volume|vol\.?|part|band|buch|teil))?\s*[:,#–-]?\s*(?<![\w.])(\d+|[ivx]+|' + '|'.join(NUMS[1:]) + ')', str(t or '').strip())
    n = m and (str(int(m[2])) if m[2].isdigit() else ROMAN.get(m[2].lower()) or NUMS.index(m[2].lower()) if m[2].lower() in (*ROMAN, *NUMS) else '')
    return (' '.join(words(m[1])), str(n)) if n else None


def refused2660(A, k, updates, source, meta=None):
    """The fields of a write that would bring back what this check took away. meta: the book's present fields."""
    if str(source).startswith(OWN) or source == SOURCE: return []
    if 'title' in updates and (k, 'title') in NO:  # F3557: this check had put the name of the own row in front (F3536) - taking that off again is right
        m = meta or {}; h, _, r = str(m.get('title') or '').partition(': '); rows = [(x.get('name'), x.get('sequence')) for x in updates.get('series') or m.get('series') or [] if isinstance(x, dict)]
        if r and words(r) == words(updates['title']) and own_front3557(h, rows or re.findall(r'(\S.*?)(?:\s+#([\d.–-]+))?(?:,\s+|$)', str(m.get('seriesName') or '')), r): updates = {f: v for f, v in updates.items() if f != 'title'}
    return [f for f, v in updates.items() if f in FIELDS and (A.listing_value(f, v) in (no := NO.get((k, f), ())) or f == 'title' and (p := plain2802(v)) and p in map(plain2802, no))]  # F2802: the number written in another way is the same title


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
        out.append({'by': 'hardcover', 'short': bool(ser) and not (b and len(b) > 1 and b[1]), 'volumes': h.get('sn') if isinstance(h.get('sn'), int) else 0, 't': str(h['t']), 'sub': str(h.get('su') or ''), 'gen': [str(z[0]) for z in h.get('gva') or () if z], 'au': [n for n, r in kept[1] or () if r in ('author', '', None)], 'ser': [(E.clean_series818(RE_EDITION.sub('', n)), q) for n, q in ser]})
    return out


def shelf(A, E, books):
    """What the other books here say: held(series, number, without) and people(name, without)."""
    at, who = {('keys',): [f"{l_}_{it['id']}" for l_, it in books]}, {}
    for l_, it in books:
        m = (it.get('media') or {}).get('metadata') or {}; k = f"{l_}_{it['id']}"
        for n, q in A.split_series_name(m.get('seriesName') or '', E.lib_series_names732(l_)) if m.get('seriesName') else ():
            if l_ in A.LIBRARY_IDS and (e_ := E.folder_key739(it.get('path'))): at.setdefault(('heard', e_), set()).add(key(n))
            at.setdefault(('titles', key(n)), set()).add(bare(m.get('title'))); at.setdefault(key(n), []).append((k, number(q))); at.setdefault(('name', key(n)), collections.Counter())[n] += 1; au_ = [words(a) for a in E.author_list732(m.get('authorName'))]
            for a in au_: at.setdefault(('by', key(n)), []).append((k, a))
            at.setdefault(('lead', key(n)), set()).update(au_[:1])  # F2718
            if number(q) not in ('', '1') and (RE_VOL.search(str(m.get('title') or '')) or re.search(rf"\s(?:#?0*{re.escape(number(q))}|{_ROM2802.get(number(q), '(?!)')})$", str(m.get('title') or ''))): at.setdefault(('label', key(n)), []).append(k); at.setdefault(('labels', key(n)), []).append(str(m.get('title') or ''))
            if number(q) == '1' and (a_ := (A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('title_raw') and a_.get('asin') == m.get('asin') and (A.RESULTS.get(k) or {}).get('status') == 'ok':  # F3338
                v = str(a_['title_raw']).strip(); f_ = first2802(v)
                if words(v[:f_.start()] if f_ else v) == words(n): at.setdefault(('voice', key(n)), []).append((v, E.lang_of(m.get('language')), frozenset(au_)))
            if number(q): at.setdefault(('at', key(n), bare(m.get('title'))), []).append((k, number(q))); at.setdefault((key(n), number(q)), []).append((k, str(m.get('title') or ''), E.lang_of(m.get('language'))))
        if l_ in A.LIBRARY_IDS and (a_ := (A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('title_raw') and a_.get('asin') == m.get('asin') and (A.RESULTS.get(k) or {}).get('status') == 'ok' and words(a_['title_raw']) == words(m.get('title')) and (f_ := E.folder_key739(it.get('path'))):  # F3343
            at.setdefault(('pair', f_, E.lang_of(m.get('language'))), []).append((str(m['title']), frozenset(words(a) for a in E.author_list732(m.get('authorName')))))
        if l_ in A.LIBRARY_IDS and (RE_OTHERS.search(f"{m.get('title') or ''} {m.get('subtitle') or ''}") or RE_OTHERS.search(str((A.hc_facts(k) or {}).get('su') or ''))) and lone3568(A, E, k, it, at): at[('lone', E.folder_key739(it.get('path')), E.lang_of(m.get('language')) or language(m.get('title')))] = float((it.get('media') or {}).get('duration') or 0)  # F3568
        if ': ' in str(m.get('title') or ''):
            at.setdefault(('begins', words(m['title'].split(': ', 1)[0])), []).append(k)
            for a in E.author_list732(m.get('authorName')): at.setdefault(('fuller', words(m['title'].split(': ', 1)[1]), words(a)), []).append((k, str(m['title'])))
        if (a_ := (A.SOURCE_STATE.get(k) or {}).get('aud') or {}).get('title_raw') and ': ' in str(a_['title_raw']) and words(a_['title_raw']) == words((A.hc_facts(k) or {}).get('t')): at.setdefault(('front', words(str(a_['title_raw']).split(': ', 1)[0])), set()).add(words(str(a_['title_raw']).split(': ', 1)[1]))
        if m.get('subtitle'): at.setdefault(('alike', words(m.get('title')), words(m['subtitle'])), []).append(k)
        for a in E.author_list732(m.get('authorName')): who.setdefault(words(a), set()).add((k, words(m.get('title'))))
    return at, who


def files3019(A, E, books):
    """{library_item, and (folder, language): the title inside that e-book's file} from what the e-book steps have read; two different e-books of one folder: none."""
    kept, out = A.rw_json(os.path.join(A.SCRIPT_DIR, E.OPF_FILE871), track=False), {}
    for l_, it in books if isinstance(kept, dict) else ():
        k = f"{l_}_{it['id']}"; t = str(kept[it['id']].get('t') or '') if isinstance(kept.get(it['id']), dict) and l_ not in A.LIBRARY_IDS else ''
        if t: m = it['media']['metadata']; f = (E.folder_key739(it.get('path')), E.lang_of(m.get('language')) or language(m.get('title'))); out[k] = t; out[f] = t if f[0] and out.get(f, t) == t else ''
    return out


PEOPLE = 'artists2709.json'  # name -> Wikidata's descriptions of the people of that name
RE_WRITES = re.compile(r'(?i)playwright|cartoonist|creator|storyteller|essayist|film ?maker')
RE_DRAWS = re.compile(r'(?i)illustrat|\bcover|\bart(?:ist|work)?\b|mangaka|colou?rist|letterer|\binker')


def drawer(A, E, k, n, at):
    """F2709: True = he draws and nobody of the name writes; False; None = no answer. Hardcover's kept records of all books here first (read once, only when somebody asks)."""
    if ('roles',) not in at:
        got = at[('roles',)] = {}
        for z in at[('keys',)]:
            if h := A.hc_facts(z):
                for a, r in (E.kept_roles1351(h.get('id')) or ((), ()))[1] or (): got.setdefault(words(a), []).append((z, str(r or '').lower()))
    r = [x for z, x in at[('roles',)].get(words(n), ()) if z != k]; drew = any(RE_DRAWS.search(x) for x in r)
    if drew and any(x in ('', 'author') for x in r): return False
    G = __import__('graphic_audio'); p = os.path.join(A.SCRIPT_DIR, PEOPLE); st = {'people': A.rw_json(p, track=False) or {}}; had = len(st['people'])
    if r and not drew: return False  # credited elsewhere, never as an artist
    x = G.artist(A, st, n)  # review: also with Hardcover's roles - Shaun Tan, Chris Riddell drew the other books here and write, too
    if drew and x is False: x = not any(G.RE_PEN.search(y) or RE_WRITES.search(y) for y in st['people'].get(G.name(n)) or [])
    elif x and any(RE_WRITES.search(y) for y in st['people'].get(G.name(n)) or []): x = False
    if len(st['people']) != had and not A.DRY_RUN: A.rw_json(p, st['people'])
    return x


def writer_known(A, n):
    """F2707: does Wikidata have a person who writes under this very name, also as a second spelling ('Fyodor Dostoyevsky' of 'Fyodor Dostoevsky')? Asked only for a name with a doubled word, the answer is kept. None = no answer."""
    G = __import__('graphic_audio'); p = os.path.join(A.SCRIPT_DIR, PEOPLE); kept = A.rw_json(p, track=False) or {}; q = 'called:' + ' '.join(words(n))
    if q not in kept:
        try: d = json.loads(G.fetch(A, 'https://www.wikidata.org/w/api.php', params={'action': 'wbsearchentities', 'search': n, 'language': 'en', 'format': 'json', 'limit': 7}) or '{}')['search']
        except (G.Outage, ValueError, KeyError): return None
        kept[q] = [str(x.get('description') or '') for x in d if words(n) in (words(x.get('label')), words((x.get('match') or {}).get('text')))]
        if not A.DRY_RUN: A.rw_json(p, kept)
    return any(G.RE_PEN.search(x) for x in kept[q])


TEXTS2890 = {}  # ebook_content.json's books, for this run


def book(A, E, Q, k, it, at, who):
    m = (it.get('media') or {}).get('metadata') or {}; l_ = k.split('_', 1)[0]; me = words(m.get('title')); lang = E.lang_of(m.get('language')) or language(m.get('title'))
    p = str(it.get('path') or it.get('relPath') or '').rstrip('/').split('/'); f = E.folder_series736(it) if l_ not in A.LIBRARY_IDS else (None, None); no = re.match(r'0*(\d+(?:\.\d+)?(?:-\d+(?:\.\d+)?)?)\s+-\s', p[-1])
    r = {x: FIRST.get((k, x)) for x in FIELDS}
    now = {'title': str(m.get('title') or ''), 'subtitle': str(m.get('subtitle') or ''), 'authors': E.author_list732(m.get('authorName')), 'series': [(n, str(q or '')) for n, q in (A.split_series_name(m['seriesName'], E.lib_series_names732(l_)) if m.get('seriesName') else ())]}
    raw = {'title': r['title'] or now['title'], 'subtitle': r['subtitle'] or '', 'authors': names_(r['authors']) or now['authors'], 'series': rows_(r['series']) or ([] if (k, 'series') in FIRST else now['series'])}
    p_ = {t for t, a in at.get(('pair', E.folder_key739(it.get('path')), lang), ()) if a & {words(x) for x in now['authors']}} if l_ not in A.LIBRARY_IDS else ()
    return Book(key=k, filed=(at.get(('files',)) or {}).get(k) or (at.get(('files',)) or {}).get((E.folder_key739(it.get('path')), lang)) or '', printed=str((TEXTS2890.get(k) or {}).get('tt') or ''), own_edition=own_edition3258(TEXTS2890.get(k)), lone=lambda: lone3568(A, E, k, it, at), lang=lang, t=now['title'], sub=now['subtitle'], au=now['authors'], ser=now['series'], raw=raw, out=facts(A, E, k, it),
                folder={'au': p[-3] if len(p) > 3 and (f[0] or no) else p[-2] if len(p) > 2 else '', 't': E.folder_title854(it), 'no': no[1] if no else '', 'ser': f[0] or (p[-2] if no and len(p) > 2 else '')},
                held=lambda n, q: [(t, x) for z, t, x in at.get((key(n), number(q)), ()) if z != k], people=lambda n: len({t for z, t in who.get(words(n), ()) if z != k and t != me}),
                shelf=lambda n: sum(z != k for z, _ in at.get(key(n), ())), counted=lambda n: 2 * sum(bool(q) for z, q in at.get(key(n), ()) if z != k) >= sum(z != k for z, _ in at.get(key(n), ())),
                alike=lambda: any(z != k for z in at.get(('alike', me, words(m.get('subtitle'))), ())),
                genres=[str(g) for g in m.get('genres') or []], nf=A.library_nonfiction1103(l_), ebook=l_ not in A.LIBRARY_IDS, known=lambda n: next((x for x, _ in at.get(('name', key(n)), collections.Counter()).most_common(1)), ''), refused=lambda line: bool(A.sub_dropped672(k, line)),
                brand=lambda n: bool(A.franchise_head677(n) or brand2850(n)) and words(n) != words('sherlock holmes'), writers=lambda n: len({a for z, a in at.get(('by', key(n)), ()) if z != k}), writes=lambda n, x: any(z != k and a == words(x) for z, a in at.get(('by', key(n)), ())),
                heard=lambda n: l_ not in A.LIBRARY_IDS and key(n) in at.get(('heard', E.folder_key739(it.get('path'))), ()),
                others=lambda n: bool(at.get(('titles', key(n)), set()) - {bare(m.get('title'))}),
                places=lambda n, x: {q for z, q in at.get(('at', key(n), bare(x)), ()) if z != k},
                cast=lambda n: list({z: {a for y, a in at.get(('by', key(n)), ()) if y == z} for z, _ in at.get(('by', key(n)), ()) if z != k}.values()), draws=lambda n: drawer(A, E, k, n, at), writer=lambda n: writer_known(A, n),
                pair=p_.pop() if len(p_) == 1 else '', taken_off=lambda t: A.listing_value('title', t) in NO.get((k, 'title'), ()),
                voice=lambda n: v.pop() if len(v := {t for t, l, a in at.get(('voice', key(n)), ()) if l == lang and a & {words(x) for x in now['authors']}}) == 1 else '',
                fuller=lambda: list(dict.fromkeys(t for a in now['authors'] for z, t in at.get(('fuller', me, words(a)), ()) if z != k and z.split('_', 1)[0] != l_)), fronts=lambda h: len(at.get(('front', words(h)), set()) - {me, words(m.get('title'))}),
                begins=lambda t: any(z != k for z in at.get(('begins', words(t)), ())),
                labelled=lambda n: len(at.get(('label', key(n)), ())), labels=lambda n: at.get(('labels', key(n)), []), world=lambda n: bool(Q.franchise_series692(n) or Q.umbrella_series692(n)) or len(at.get(('lead', key(n)), ())) >= 3,
                line=lambda n: bool(Q.franchise_series692(n) or Q.umbrella_series692(n) or Q.genre_row2323(n) or E.house_row2213(n, None) or A.foreign_series2445(k, [{'name': n}], m.get('language'))))


def run(A, E, books, dry, st, only=None, faulty=()):
    """books: every book of the audiobook and e-book libraries (the shelf); only: the ids that are looked at and may be written, None = all. faulty: item keys with another book's file or metadata, never written."""
    A.journal_last('', 'title'); Q = __import__('abs_series'); MF = __import__('main_fields'); path = os.path.join(A.SCRIPT_DIR, FILE); at, who = shelf(A, E, books); at[('files',)] = files3019(A, E, books); TEXTS2890.clear(); TEXTS2890.update((A.rw_json(os.path.join(A.SCRIPT_DIR, 'ebook_content.json'), track=False) or {}).get('books') or {})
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
            norm_ = lambda f, v: [tuple(x) for x in v] if f == 'series' else v
            if all(norm_(f, last[f]) == norm_(f, first[f]) for f in last): continue  # F3541: two questions took each other's answer back
            last = {f: v for f, v in last.items() if norm_(f, v) != norm_(f, first[f])}; done = [x for x in done if x[1] in last]
            if any(cur[f] != (o if f != 'series' else [tuple(x) for x in o]) for f, o in first.items()) or any(MF.held_(A, Q, k, it, f, tags) for f in last): continue  # the listing is older than the book
            up = {f: [{'name': n, 'sequence': q or None} for n, q in v] if f == 'series' else [{'name': n} for n in v] if f == 'authors' else v for f, v in last.items()}
            up = {f: v for f, v in up.items() if A.listing_value(f, v) not in A._UNDONE_VAL.get((k, f), ())}
            if len(up) != len(last): continue
            if up.get('subtitle') == '' and (tag := A.file_tag_subtitle(f_)) and fold(tag) == fold(cur['subtitle']) and A.listing_value('subtitle', cur['subtitle']) in NO.get((k, 'subtitle'), ()) and not A.embed_clears_subtitle(k, f_, em.get('asin')):
                if len(up) == 1: continue  # as F973: the file has it as tag, a scan put it back - cleared once, not in every run
                up.pop('subtitle')
            w_ = {}
            if dry and not A.DRY_RUN or A.abs_update(it['id'], k, em.get('title'), up, em, SOURCE, written=w_) or w_.get('_undone'):  # (refused by a rule: settled as well, below)
                kept = [f for f in up if not dry and not A.DRY_RUN and A.listing_value(f, [{'name': n, 'sequence': q} for n, q in first[f]] if f == 'series' else first[f]) not in NO.get((k, f), ())]  # settled by a rule with proof (guard867, SP.guard): nothing was written
                if kept: new[k] = {'t': b.t, 'doubt': [*(new.get(k) or {}).get('doubt', []), *([r, f, f'{o!r} -> {v!r} refused, the value is settled'] for r, f, o, v, _ in done if f in kept)]}
                if len(kept) == len(up): continue
                st['final_check'] = st.get('final_check', 0) + 1
                for r, f, o, v, why in [x for x in done if x[1] in up and x[1] not in kept]: logging.info(f"   🔎 '{em.get('title')}': {f} {o!r} -> {v!r} ({r}: {why})")
        except Exception as e: logging.warning(f"   🔎 Final check of '{k}' failed ({type(e).__name__}: {e})")
    if new != old and not dry and not A.DRY_RUN: A.rw_json(path, new)
