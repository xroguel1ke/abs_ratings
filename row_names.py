"""F3598 / F3599 (2027-01-01): one series under two names, and the number that is lost with it. Judged from the library's own folders and rows; no request.

F3598 ('Among the Burning Flowers', the file: 'The Priory of the Orange Tree' #3, in the folder 'The Roots of Chaos/03 - ...'; 'Conspirata', the file: 'Cicero' #2, in 'Imperium/02 - ...'): the folder rule put the row of the
folder beside the file's name, without its number, and the book stood in two rows. The file's name goes and the folder's row takes its place with the number when
 - the book stands in this one row only, and its number is the folder's number,
 - no other title here stands in the row of that name (a row other books have is a row of its own: 'Shannara' beside 'The Original Shannara Trilogy', 'Dimension Space' beside 'Multiverse Space'),
 - no other title has the number in the folder's row,
 - Hardcover's list of rows for this book is there and names one row only, one of these two. No answer = nothing changes: the first volume of a real sub-series has no neighbour of its name yet ('The First Law Trilogy' in
   'First Law World', 'Discworld: Rincewind', 'Mistborn, Era 1': volume by volume each lost its row, and refused2660 kept it away),
 - one of the two names is the title of another book in the folder's row ('The Priory of the Orange Tree', 'Off to Be the Wizard', 'Imperium': a row called after its first volume), and they share no word:
   Hardcover knows many a sub-series without the umbrella this library has ('The Black Magician' in 'Kyralia Universe').
In the stock of 2026-12-31 no book stands in the row of its folder and, with the same number, in a second one that no other title has: 67 books of 479 have two rows with one number, all with other volumes in both.

F3599 ('The Hunt for Red October', 'Commander-in-Chief'): 'Jack Ryan' #1 of the file is Patriot Games here, so the number went and nothing took its place, though the folder is '.../A Jack Ryan Novel (chronological order)/03 - ...':
that name leads to 'Jack Ryan' (series_aliases.json), and the volumes here stand there under their numbers. The folder's number counts when it is the row's folder, also under an older name, three other titles or more
have the same number in the folder and in the row and none another one, and no other title has it.

F3601 ('Skyward Flight' #2 with 'Janci Patterson, Brandon Sanderson' in the file): the hole in a series is looked for under the first author only, and the row stands here under the second one. For this look alone the
author with the hole goes first; the book's author field is not touched, and Hardcover's list has to name the row with the missing number as before.

F3610 ('A Science fiction fantasy LitRPG Series' on Emerilia 1-11, 'A LitRPG/GameLit Series' on World of Magic): a subtitle that is only kinds of books and 'Series' says nothing about the book. final_check takes it away, decide358 refuses
it from every step (F586 / F589 fill it from Audible on purpose). Every word has to be a kind: 'A Divine Dungeon Series' names a world and stays, as does everything that ends otherwise ('A LitRPG Adventure', 'A LitRPG Saga': F1143).

F3611 ('Shaman': 'The Cole Trilogy (Gordon)' #2 beside 'Cole Family Trilogy' #2): final_check.one_row3611 asks the same of every finished book, without a folder that names the row. Off (only told): it cannot tell a second name from the first volume of a sub-series.

Switches (decide358.mode): DECIDE_TWO_NAMES, DECIDE_FOLDER_PLACE, DECIDE_SECOND_AUTHOR, DECIDE_GENRE_SERIES, DECIDE_ONE_ROW (F3611) = off / report / on. On from the start: two_names (decide358.ON)."""
import logging, re

KINDS3610 = frozenset('litrpg gamelit fantasy science fiction sci fi scifi cozy cosy epic dark urban military portal progression cultivation xianxia wuxia isekai space opera paranormal supernatural romance romantic historical '
                      'mystery thriller horror crime adventure apocalyptic post apocalypse dystopian steampunk cyberpunk superhero contemporary high heroic young adult ya western comedy humorous'.split())
REAL3610 = frozenset('litrpg gamelit fantasy fiction sci scifi cultivation xianxia wuxia isekai romance mystery thriller horror steampunk cyberpunk western'.split())
RE_FOLDER = re.compile(r'^0*(\d+)\s+-\s+\S')


def whole(q):
    m = re.fullmatch(r'0*([1-9]\d*)(?:\.0+)?', str(q if q is not None else '').strip()); return m[1] if m else ''


def folder(path):
    """'Author/Row/03 - Title' -> ('Row', '3'), else ('', '')."""
    p = [x for x in str(path or '').replace('\\', '/').split('/') if x.strip()]; m = RE_FOLDER.match(p[-1]) if len(p) >= 3 else None
    return (p[-2], whole(m[1])) if m else ('', '')


def two_names3598(row, others, name, key, listed=None):
    """row / others: {'t': title key, 'path', 'ser': [(series, number)]}; others: every other book of the library. name: the folder's row as the library writes it, listed() -> the rows Hardcover names, None = no answer; asked last. -> the book's new series or None"""
    if len(row['ser']) != 1: return None
    (x, q), (_, no) = row['ser'][0], folder(row['path']); q = whole(q); a, b = key(x), key(name)
    if not q or q != no or not a or a == b: return None
    if any(o['t'] != row['t'] and any(key(n) == a or key(n) == b and whole(p) == q for n, p in o['ser']) for o in others): return None
    w = lambda n: {x for x in re.findall(r'\w+', key(n)) if x not in ('the', 'of', 'and', 'a', 'an', 'der', 'die', 'das', 'und')}
    if w(x) & w(name) or not any(o['t'] != row['t'] and key(o['t']) in (a, b) and any(key(n) == b for n, _ in o['ser']) for o in others): return None
    return [(name, q)] if {key(n) for n in (listed() if listed else None) or ()} in ({a}, {b}) else None


def place3599(row, others, name, key, aliases):
    """The number of the book's own folder in the row `name`, or ''. aliases: {older name: the library's name}."""
    leads = lambda f: bool(f) and (key(f) == key(name) or key(aliases.get(f) or '') == key(name)); f, no = folder(row['path'])
    if not no or not leads(f): return ''
    same = set()
    for o in others:
        if o['t'] == row['t']: continue
        q = next((whole(p) for n, p in o['ser'] if key(n) == key(name)), ''); g, m = folder(o['path'])
        if q == no: return ''
        if q and m and g.lower() == f.lower():
            if q != m: return ''
            same.add(o['t'])
    return no if len(same) >= 3 else ''


def first3601(books, gaps, key, surname, only=None):
    """books [(key, title, authors, [(series, number)], language)], gaps {(series key, surname)} -> books, with the author first who has a hole in a series here when the first one has none"""
    if __import__('decide358').mode('second_author') == 'off': return books
    who, out = {a for _, a in gaps}, []
    for b in books:
        au = b[2]; x = next((a for a in au[1:] if surname(a) in who), None) if len(au) > 1 and surname(au[0]) not in who and (only is None or b[0] in only) else None
        out.append((*b[:2], [x, *[a for a in au if a != x]], *b[3:]) if x and told('second_author', b[1], au[0], x, 'the hole in a series is looked for under this author') else b)
    return out


def genre_series3610(sub):
    """Is this subtitle only 'A <kinds of books> (Book) Series'?"""
    m = re.fullmatch(r"(?i)\s*an?\s+(.+?)(?:\s+book)?\s+series\s*[.!]?\s*", str(sub or '')); w = re.findall(r"[^\W_]+(?:['’][^\W_]+)?", m[1].lower()) if m else []
    return any(x in REAL3610 for x in w) and all(x in KINDS3610 for x in w)  # 'A Dark Series' may be the name of one


def refuse3610(A, p):
    """Rule for decide358: such a subtitle is not written; the other fields of the proposal are."""
    u = p['updates']
    if p['way'] != 'book' or not genre_series3610(u.get('subtitle')): return None
    return f"the subtitle {u['subtitle']!r} only names the kind of book", {f: v for f, v in u.items() if f != 'subtitle'}


def told(name, title, old, new, why):
    """The rule's switch: True = do it."""
    D = __import__('decide358'); m = D.mode(name)
    if m != 'off': D._count(f'{name} {m}'); logging.info(f"        ⚖️ {'' if m == 'on' else '(only told) '}'{title}': {old} -> {new}: {why} (rule {name})")
    return m == 'on'
