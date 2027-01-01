"""F3597 (2027-01-01): the one decision about title, subtitle, authors and series.

Every step proposes; `decide` is asked right before the value is sent (abs_update -> send357, abs_author_order) and may take the proposal, refuse it or put another value in its place. What it lets through is written at
once, as before. A rule in RULES is (name, function(A, p) -> None | (reason, new updates)), p = the proposal below; it has a switch of its own (`mode`): report = only told,
on = done. Your own values and what you apply, undo or moved with a book (swings.NOT_OURS) are never judged.

`rename`: a series or an author gets another name on every book of a library. Asked once, before the first write, for the whole operation, with the books it reaches; what it lets through is not judged book by book
again. A name one of these books has from your hand stays, whatever the rules say.

Refused: abs_update answers False, nothing was written and nobody goes on with that value. A caller with `written` finds '_undone' there: no failure of Audiobookshelf, no second try for that."""
import logging, os, threading
from collections import Counter
import swings

FIELDS = ('title', 'subtitle', 'authors', 'series')
RULES = [('genre_series', lambda A, p: __import__('row_names').refuse3610(A, p))]  # F3610
ON = ('two_names',)  # measured: two books better, none worse (F3598)
N = Counter()
_L = threading.Lock()


def mode(name):
    """DECIDE_<NAME>=off / report / on; without it: report, on for those in ON."""
    m = os.getenv('DECIDE_' + name.upper(), '').strip().lower(); return m if m in ('off', 'on', 'report') else 'on' if name in ON else 'report'


def yours(source): return str(source).startswith(swings.NOT_OURS) or 'undo' in str(source)


def _count(k, n=1):
    with _L: N[k] += n; return N[k]


def decide(A, key, title, updates, old, source, way='book', books=()):
    """-> the updates to write (the same object when nothing is changed). way: book, order (only the order of the authors), series / author (a rename on every book in `books`, their keys)."""
    mine = [f for f in FIELDS if f in (updates or {})]
    if not mine: return updates
    _count('asked'); _count('way ' + way)
    if yours(source): _count('yours'); return updates
    for name, fn in RULES:
        if (m := mode(name)) == 'off': continue
        try: got = fn(A, {'key': key, 'title': title, 'updates': updates, 'old': old or {}, 'source': str(source), 'way': way, 'books': list(books)})
        except Exception as e:
            if _count('faults') <= 3: logging.warning(f"        One decision: rule {name}: {type(e).__name__}: {e} - the proposal is taken as it is")
            continue
        if not got: continue
        why, new = got; _count(f'{name} {m}')
        logging.info(f"        ⚖️ {'Not taken' if m == 'on' else 'Would not be taken'} ({source}, rule {name}) '{title}': {why}")
        if m == 'on': updates = new
        if not any(f in (updates or {}) for f in FIELDS): break
    return updates


def by_hand(A, field, names, books):
    """The names among these that one of the books has from your hand (manual_fields.json)."""
    out = set()
    for k in books:
        v = (A.MANUAL_FIELDS.get(k) or {}).get(field); v = v.get('value') if isinstance(v, dict) else v
        if not v: continue
        got = {n for n, _ in A.split_series_name(v, set(names))} if field == 'series' else {x.strip() for x in str(v).split(', ')}
        out |= got & set(names)
    return out


def rename(A, field, names, new, books, source):
    """May these spellings become `new` on all these books? field: series / authors."""
    names = [n for n in names if n != new]
    if not names: return True
    if mine := by_hand(A, field, names, books): logging.info(f"   📚 {field}: {sorted(mine)} is your own spelling, it stays (not '{new}')"); return False
    up = {field: [{'name': new}]}
    return decide(A, '', new, up, {field: [{'name': n} for n in names]}, source, 'series' if field == 'series' else 'author', books) == up


def close():
    """The end of a run."""
    with _L: n = dict(N); N.clear()
    if not n.get('asked'): return
    ways = ', '.join(f"{v} {k[4:]}" for k, v in sorted(n.items()) if k.startswith('way ')); rules = ', '.join(f'{k}: {v}' for k, v in sorted(n.items()) if any(k.startswith(r + ' ') for r, _ in RULES))
    logging.info(f"⚖️ One decision: {n['asked']} proposals for title / subtitle / authors / series ({ways}); {n.get('yours', 0)} yours" + (f' | {rules}' if rules else '') + (f" | {n['faults']} FAULTS" if n.get('faults') else ''))
