"""F2304 (reading of 300 books, 2026-12-26): Goodreads lines that are not the book's: 'Packing for Mars' showed 'Packing for Mars for Kids', '86, Vol. 3' the manga, 'Jarka Ruus' the box of its trilogy, 'Black Coffee' two typescripts
of the play, 'Thinner' a record with 2 votes. Goodreads adds up the votes of all editions of a work; a record that was never joined to its work has a handful.

why() is asked where a record is accepted (abs_ratings._gr_book_pages, _search_goodreads: the next candidate gets its turn), where an e-book copies its audiobook's line (ebook_meta.twin_goodreads772) and over the finished
books (main_fields.run -> goodreads_step779: the line goes, the tool's own Goodreads turn asks again). Pure rules, no request."""
import re

MIN_HC, TIMES = 20, 10   # stock 2026-12-26, 7,573 Goodreads lines: with 20 and more votes at Hardcover every right record has 16 times as many or more, the 47 below 10 times are strays (but the halves of translations, see below)
MAX_GR, MIN_AUD, TIMES_AUD = 30, 60, 25   # F2455, stock 2026-12-26: beside so many votes at Audible the English records with fewer than 30 votes of their own are strays ('Last Ride' 2 / 1,291, 'Mythos' 10 / 16,996, 'War of Secrets' 13 / 627); every other one has a fifth as many or more
RE_KIND = re.compile(r'(?i)\b(?:for (?:kids|children)|young readers?(?: edition)?|manga|comics?(?! novels?\b)|graphic novel|box(?:ed)? ?set|typescripts?|screenplay|play ?script|study guide|workbook|coloring book)\b')
RE_SET = re.compile(r'\b(?:omnibus|collection|collected|complete|bundle|pack|sammelband|gesamtausgabe|books? \d+ (?:(?:to|and|through) )?\d+)\b')  # our book is a set itself, by another word: 'Books 1-3' and Goodreads' 'Box Set'
RE_READ = re.compile(r'(?i)\b(?:gesprochen|gelesen|vorgelesen|read|narrated|performed) (?:von|by) (.+)$')


def words(t): return re.sub(r'[^a-z0-9]+', ' ', str(t or '').lower()).strip()   # as Goodreads writes a link: every other letter is a hyphen ('sph-ren-der-macht')


def votes(v):
    """The number of votes in a line of the rating block ('Goodreads (1,234):<br>...') or of a record."""
    m = re.search(r'\(([\d.,]+)\)', str(v or '')) if isinstance(v, str) and '(' in v else None
    return int(re.sub(r'\D', '', m[1] if m else str(v or '')) or 0)


def thin2645(blk, lang=''):
    """F2645 ('Sovereign' 1 vote, 'Heir to the Empire' 1, 'The Remaining' with the 2 votes of its volume 'Allegiance', 'The Wind in the Willows' 6 of a retelling): Hardcover's line comes from a stray record - of another edition, volume or adaptation -
    when Goodreads has 2,000 times as many votes and Hardcover five at most, or 20,000 times as many. Such a line says nothing about the book: it is not shown. Not for translations (Goodreads counts the original's votes). blk: {source: line}"""
    g, h = votes((blk or {}).get('Goodreads')), votes((blk or {}).get('Hardcover'))
    return str(lang or '').strip().lower() in ('', 'english', 'en', 'eng') and 0 < h and (h <= 5 and g >= 2000 * h or g >= 20000 * h)


def link(desc):
    m = re.search(r'https?://www\.goodreads\.com/book/show/[^"\'\s<>]+', str(desc or '')); return m[0] if m else ''


def why(url, name, count, w):
    """The reason why this Goodreads record is not the book's, or ''. w: 'title', 'sub', 'series' (names), 'lang', 'readers' (audiobook), 'hc' (Hardcover's votes)."""
    m = re.search(r'/book/show/\d+[-.]([^/?#]+)', str(url or '')); slug = words(m[1]) if m else ''; rec = [x for x in (slug, words(name)) if x]
    if not w or not w.get('title'): return ''
    ours = f" {words(w['title'])} {words(w.get('sub'))} {' '.join(words(s) for s in w.get('series') or ())} "
    for r in rec:
        if (x := RE_READ.search(r)) and not re.search(r'\bread by', ours):
            hit = [n for n in w.get('readers') or () if words(n) and f' {words(n)}' in f' {x[1]}']
            if hit: return ''   # the record of this very recording ('... - Gesprochen von Rufus Beck')
            if len(x[1].split()) <= 4 and not words(w['title']).endswith(r[x.start():]): return f"the recording read by '{x[1]}'"
        if (x := RE_KIND.search(r)) and not RE_KIND.search(ours) and not (x[0].startswith('box') and RE_SET.search(f"{words(w['title'])} {words(w.get('sub'))}")): return f"another kind of book ('{x[0]}')"
    n, h, a = votes(count), votes(w.get('hc')), votes(w.get('aud')); english = str(w.get('lang') or '').strip().lower() in ('', 'english', 'en', 'eng')
    # F2455: not a translation (Goodreads has few German readers) and not a set (its record is a seldom one)
    if 0 < n < MAX_GR and a >= max(MIN_AUD, TIMES_AUD * n) and english and not RE_SET.search(f"{words(w['title'])} {words(w.get('sub'))}"): return f"{n} votes, Audible has {a}: a record that was never joined to its work"
    if not n or h < MIN_HC or n >= TIMES * h: return ''
    # one half of a translation ('Schattenblender' and 'Sphären der Macht' = 'The Broken Eye'): Hardcover counts the whole work, the record with exactly our title is the half's
    if not english and words(w['title']) in rec: return ''
    return f"{n} votes, Hardcover has {h}: a record that was never joined to its work"


def of_book(A, m, desc=None, audio=False, hc=None, aud=None):
    """'w' for why() from the metadata of a book as ABS or its listing gives it. hc: Hardcover's record of this run, else the number in the rating block; aud: Audible's of this run, or the rating line of an e-book's audiobook (F2455)."""
    ser = [s.get('name') for s in m.get('series') or [] if isinstance(s, dict)] or [n for n, _ in A.split_series_name(m.get('seriesName') or '')]
    rd = m.get('narrators') if isinstance(m.get('narrators'), list) else re.split(r',\s*', str(m.get('narratorName') or ''))
    blk = A.parse_rating_block(m.get('description') if desc is None else desc or '')
    return {'title': m.get('title'), 'sub': m.get('subtitle'), 'series': ser, 'lang': m.get('language'), 'readers': [r for r in rd or [] if r] if audio else [],
            'hc': (hc or {}).get('count') or blk.get('Hardcover'), 'aud': (aud.get('count') if isinstance(aud, dict) else aud) or blk.get('Audible')}


def line(A, m, audio=False, aud=None):
    """The same for the line a book shows now."""
    d = m.get('description') or ''; g = A.parse_rating_block(d).get('Goodreads'); return why(link(g) or link(d), '', g, of_book(A, m, d, audio, aud=aud)) if g else ''
