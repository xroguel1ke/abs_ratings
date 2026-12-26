"""F2621 (owner 2026-12-26, he watches the live log: nothing for ten minutes while the author step asked its further sources): a run says at least every 30 seconds where it is.

`each(items, what, unit)` goes round a loop and knows its place, `at(what)` names the step that follows. A thread writes a line when nothing else was written for SILENCE seconds:
'Authors, further sources: 12 of 40 people, about 3 min left' - the time only from what this very loop has measured, never a guess."""
import logging, os, sys, threading, time

SILENCE, TICK = 25, 2   # seconds without a line; how often the thread looks. Together under 30
# F2579 (2026-12-26: 'Empty entries: still at work (1:09)' while the rules and the series task ran): what the main thread is really doing, by the function it is in. The innermost one counts
STEPS = {('empty_entries', 'run'): 'Empty entries', ('audio_rules', 'run'): 'Audiobooks: the rules of this version', ('abs_ratings', 'year_backfill690'): 'Audiobooks: years of the first publication', ('abs_series', 'run'): 'Series and authors of the audiobooks',
         ('abs_ratings', 'ebook_series_task754'): 'Series and authors of the e-books', ('abs_ratings', 'genres_late1332'): 'Genres of the audiobooks', ('spoken_narrators', 'run'): 'Narrators from the recordings', ('spoken_check', 'run'): 'Narrators from the recordings: compared',
         ('cover_text', 'look'): 'Lettering on the covers', ('ebook_meta', 'audio_covers853'): 'Audiobook covers', ('abs_ratings', 'refresh_own_fingerprints'): 'Remembering our own writes', ('abs_ratings', 'missing_in_series_task'): 'Missing volumes', ('ebook_meta', 'verify_matches771'): "E-books: Hardcover's books checked",
         ('recording_isbns', 'pages'): 'E-books: copyright pages', ('recording_isbns', 'own_numbers'): 'E-books: ISBNs of the files', ('ebook_meta', 'small_covers2362'): 'E-books: small covers', ('ebook_meta', 'rules_pass1565'): 'E-books: the rules of this version',
         ('main_fields', 'run'): 'E-books and audiobooks: main fields', ('series_proofs', 'run'): 'E-books and audiobooks: series', ('text_owner', 'run'): 'E-books and audiobooks: descriptions', ('ebook_meta', 'clean_titles_pass879'): 'E-books and audiobooks: titles',
         ('ebook_meta', 'series_pass858'): 'E-books: series', ('ebook_meta', 'people_pass871'): 'E-books and audiobooks: titles and authors', ('ebook_meta', 'twin_pass1092'): 'E-books beside their audiobooks', ('ebook_meta', 'origin_task851'): 'Years of the originals',
         ('abs_ratings', 'manga_step1950'): 'Manga', ('authors_meta', 'run_task'): 'Authors'}
_S = {'last': time.monotonic(), 'at': '', 'since': time.monotonic(), 'loops': [], 'on': None, 'off': False}


def said():
    """A line was written (called by the log router of abs_ratings.py)."""
    _S['last'] = time.monotonic()


def at(what):
    """The step that begins now."""
    _S.update(at=what, since=time.monotonic())


def each(items, what, unit=''):
    """Goes round the items like a plain loop and keeps the place."""
    items = list(items); me = {'what': what, 'unit': unit, 'n': 0, 'of': len(items), 't': time.monotonic()}; _S['loops'].append(me)
    try:
        for x in items: yield x; me['n'] += 1
    finally: _S['loops'][:] = [x for x in _S['loops'] if x is not me]


def left(me, now):
    """', about 3 min left' as measured, or '' (fewer than three done, or under ten seconds)."""
    gone = now - me['t']
    if me['n'] < 3 or gone < 10 or me['n'] >= me['of']: return ''
    s = gone / me['n'] * (me['of'] - me['n']); return f', about {max(1, round(s / 60))} min left' if s >= 60 else ', less than a minute left'


def step():
    """The label of the innermost named function the main thread is in, '' = none."""
    f = sys._current_frames().get(threading.main_thread().ident)
    while f:
        if (l := STEPS.get((os.path.basename(f.f_code.co_filename)[:-3], f.f_code.co_name))): return l
        f = f.f_back
    return ''


def line(now=None):
    now = now or time.monotonic(); me = next((x for x in reversed(_S['loops']) if x['of'] > 1), None)
    if me: return f"   ⏳ {me['what']}: {me['n']} of {me['of']}{' ' + me['unit'] if me['unit'] else ''}{left(me, now)}"
    if (l := step()) != _S.get('step', ''): _S.update(step=l, step_since=now)
    return f"   ⏳ {l or _S['at'] or 'The run'}: still at work ({(s := int(now - (_S['step_since'] if l else _S['since']))) // 60}:{s % 60:02d} min)"


def look(now=None):
    """Writes the line when it is time. -> True when it did"""
    if (l := step()) != _S.get('step', ''): _S.update(step=l, step_since=now or time.monotonic())   # every tick: since when
    if _S['off'] or (now or time.monotonic()) - _S['last'] < SILENCE: return False
    said(); logging.info(line(now)); return True


def stop():
    """The run is over: no line after its summary."""
    _S['off'] = True


def start():
    if _S['on'] and _S['on'].is_alive(): return
    def go():
        while not _S['off']:
            time.sleep(TICK)
            try: look()
            except Exception: pass   # a line in the log never stops a run
    said(); _S['off'] = False; _S['since'] = time.monotonic(); _S['on'] = threading.Thread(target=go, name='pulse', daemon=True); _S['on'].start()
