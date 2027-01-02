"""Chapters on the file's own pauses (user 2026-11-25: as few books as possible where the chapters have to be set by hand).

Audible's chapter list (Audnexus) fits a file exactly only when it IS Audible's file. Other releases of the same recording are cut a
little differently (intro/outro, a few seconds of drift), so the marks land in the middle of a sentence. Here the audio is analysed:
ffmpeg's silencedetect lists the pauses of the file, and Audible's chapter starts are moved onto them. A chapter break is a long
pause (typically 2-5 s, the next chapter's first word ~0.8 s after its end); sentence pauses are shorter and far more frequent.

Safety: an alignment is only accepted when it is practically impossible by chance (binomial tail of the pause density < 1e-12),
>= 80 % of the inner chapter starts hit a pause, and no clearly different offset (> 10 s away) explains them as well. Checked on real
books (2026-11-25): files with verified marks max error 0.3 s, a synthetic +47 s shift found again, 0 false alignments in 156 pairs of
one book's chapters against another book's pauses.

The audio is only READ (read-only mount, same paths as audiobookshelf: /data/media/books/...). Pauses are cached per file
(size + mtime), a file is decoded once."""
import bisect, hashlib, json, logging, math, os, re, shutil, subprocess, threading, unicodedata
from concurrent.futures import ThreadPoolExecutor

FFMPEG = shutil.which('ffmpeg')
SILENCE_ARGS = 'aresample=8000,silencedetect=noise=-40dB:d=0.6'  # 8 kHz mono is enough for pauses and halves the work
CACHE_ONLY = os.getenv('CHAPTER_CACHE_ONLY', '').lower() == 'true'  # loop 2026-11-29: checks by day read no audio (array sleeps)
NIGHT_ONLY = os.getenv('CHAPTER_NIGHT_ONLY', '').lower() == 'true'  # F541: a run started in the window reads audio only while it lasts


AUDIO_ANYTIME = os.getenv('AUDIO_READ_ANYTIME', '').lower() == 'true'  # F631: one run that may read audio outside AUDIO_WINDOW (user's own start)
AUDIO_WINDOW = (2, 4)  # user rule: audio files on the array are read only 02:00-04:00 (F3612, 2027-01-01; before 02:00-06:00), the hour when the disks are awake anyway


def audio_window_open(now=None):
    """F631: True inside the audio-read window (AUDIO_WINDOW, local time)."""
    from datetime import datetime as _dt
    h = (now or _dt.now()).hour
    return AUDIO_WINDOW[0] <= h < AUDIO_WINDOW[1]


def cache_only(now=None):
    """F541 (round 77): no audio read now - by day (CHAPTER_CACHE_ONLY) or, for a run started inside AUDIO_WINDOW (a scheduled scan
    delayed by a busy run, F539), once the clock has left that window. F631: AUDIO_READ_ANYTIME=true (a run the user starts on purpose)
    reads at any time."""
    if AUDIO_ANYTIME: return False
    if CACHE_ONLY: return True
    if NIGHT_ONLY: return not audio_window_open(now)
    return False
# F671 (user 2026-12-13): fresh imports sit on the cache pool until the mover (02:00) - reading them by day spins up no array disk.
# The host's cache copy of the library (/mnt/dl_cache/data/media/books, mounted read-only at CACHE_BOOKS_ROOT) is read at ANY time for a
# file that is there under the same relative path; every other file keeps the AUDIO_WINDOW rule. The /data path is never touched for it.
CACHE_BOOKS_ROOT = os.getenv('CACHE_BOOKS_ROOT', '/cache_books') or '/cache_books'
DATA_BOOKS_ROOT = os.getenv('DATA_BOOKS_ROOT', '/data/media/books') or '/data/media/books'


def cache_path(path):
    """F671: the cache-pool copy of an ABS audio path (/data/media/books/<rel> -> CACHE_BOOKS_ROOT/<rel>) when it exists, else None
    (mount missing, file already moved to the array, path outside the library root)."""
    p_, root_ = str(path or ''), DATA_BOOKS_ROOT.rstrip('/') + '/'
    if not p_.startswith(root_) or not os.path.isdir(CACHE_BOOKS_ROOT): return None
    rel_ = os.path.normpath(p_[len(root_):])
    if rel_.startswith('..') or os.path.isabs(rel_): return None
    c_ = os.path.join(CACHE_BOOKS_ROOT, rel_)
    return c_ if os.path.isfile(c_) else None


def audio_blocked(item_data, now=None):
    """F671: True when the book's audio may NOT be read now - outside the window (cache_only) and not every playable file is on the
    cache pool. Per file: a book whose files all sit on the cache is read at any time."""
    if not cache_only(now): return False
    afs = [a for a in ((item_data or {}).get('media') or {}).get('audioFiles') or [] if not a.get('exclude')]
    return not afs or not all(cache_path((a.get('metadata') or {}).get('path')) for a in afs)


FILE_TIMEOUT = int(os.getenv('CHAPTER_AUDIO_TIMEOUT', 1800) or 1800)  # seconds per audio file (a 40 h m4b takes ~2 min)
RE_GENERIC = re.compile(r'(?i)^\s*(?:(?:chapter|kapitel|track|part|teil|cd|disc|section|file|titel)\s*)?[\divxlc]+(?:\s*[-:.]\s*\d+)?\s*$|^\s*$')
# F378 (2nd pre-deploy review): Audible front-matter sections - never the name of a book's first real chapter
# F384: Audible credits entries and spelled-out chapter numbers carry no chapter name either
RE_CREDITS = re.compile(r'(?i)^\s*(?:(?:opening|intro|end|closing)\s+credits|vorspann|abspann)\s*$')
_NW_ = r'(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|' \
       r'(?:twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety)(?:[- ](?:one|two|three|four|five|six|seven|eight|nine))?)'
_NW_ = rf'(?:(?:one[- ])?hundred(?:[- ](?:and[- ])?{_NW_})?|{_NW_})'  # review: never 'Hundred <words>' ('Chapter One Hundred One: Close Enough to Touch')
RE_WORD_NUMBER = re.compile(rf'(?i)^\s*(?:chapter|kapitel|part|teil)\s+{_NW_}\s*$')
RE_FRONT_MATTER = re.compile(r"(?i)^(?:dedication|epigraphs?|foreword|preface|introduction|(?:author|editor|translator)['’]?s?['’]? notes?|editorial notes?|"
                             r"acknowledge?ments?|dramatis personae|(?:list of |cast of )?characters|recap|(?:a )?(?:brief )?refresher|(?:the )?story so far|"
                             r"previously(?: in| on)?\b.*|what (?:has gone|came|happened) before|summary|synopsis|content warnings?|contents|table of contents|maps?|"
                             r"(?:introduction|foreword|preface)(?: by\b.*|\s*:.*| and acknowledge?ments?)|(?:summary|synopsis|recap) of\b.*|"
                             r"(?:book|volume) \S+ recap|character (?:profiles|introductions)|a note on\b.*)\W*$")  # no 'Part N' / 'Book N': real parts (review)


def few_there3626(aud):
    """F3626 ('The Guernsey Literary and Potato Peel Pie Society': Audible has 'Part One' and 'Part Two' for eight hours): Audible's own list has fewer than four marks, or marks hours apart. No other file would have better chapters by that list: no order to the chain."""
    a = [c for c in (aud or [None])[0] or [] if len(c) > 1]
    return bool(a) and (len(a) < 4 or sum(float(c[1] or 0) for c in a) / len(a) > 3 * 3600)


def numbered_parts(chs):
    """Marks that differ only by their numbers: file parts of a merged download ('And Another Thing 1-9', 'And Another Thing 2-9' ...,
    2026-11-26), no chapter names. At least 3 marks; the shared text must not be empty."""
    ts = [str(c.get('title') or '') for c in chs or []]
    if len(ts) < 3: return False
    stripped = {re.sub(r'\s+', ' ', re.sub(r'\d+', '#', t)).strip().lower() for t in ts}
    # F338 (parallel review round 8): also every mark with the SAME title ('Slewfoot' x 20: never poor, Audible's names never came)
    return len(stripped) == 1 and bool(re.sub(r'[#\W]', '', next(iter(stripped))))


def coarse_parts(abs_chs, n_new, dur):
    """The file's numbered marks are download parts, not chapters: at least 30 min each on average and Audible lists at least twice as
    many chapters (2026-11-27 Wings of Fire 1 + 7: 8 / 7 parts of ~1 h, Audible 'Chapter 1-40' / '1-28') - Audible's numbered list is
    the better one although it has no names either."""
    n = len(abs_chs or [])
    return n >= 2 and bool(dur) and dur / n >= 1800 and n_new >= 2 * n


RE_EXTRA3136 = re.compile(r"(?i)credits|^\W*(?:intro|outro|opening|closing|vorspann|abspann|copyright|dedication|widmung|epigraph)\b")
RE_PLAIN3136 = re.compile(r"(?i)^\W*(?:(?:chapter|kapitel|track|part|teil|section|cd|disc)?\W*(?:\d+|[ivxlc]+))\b[\W\d]*$")


def tracks3136(chs):
    """F3136: the marks are the tracks of a CD, no chapters: twenty or more, short (median up to ten minutes), at least 60 % of them within a fifth of the median, and none with a name of its own (numbers, or the same words on each).
    'When Breath Becomes Air': 60 marks, median 4.8 min, 75 % near it. 'The Institute' (196, 4.9 min): 22 %, 'End of Watch' (114, 4.6 min): 18 %, 'The Bazaar of Bad Dreams' (87, 6.6 min): 7 % - those follow the text."""
    if len(chs) < 20: return False
    l = [float(c.get('end') or 0) - float(c.get('start') or 0) for c in chs]; m = sorted(l)[len(l) // 2]; ts = [str(c.get('title') or '').strip().lower() for c in chs]
    return m <= 600 and sum(abs(x - m) <= 0.2 * m for x in l) >= 0.6 * len(l) and (len(set(ts)) == 1 or all(not t or RE_PLAIN3136.match(t) for t in ts) or numbered_parts(chs))


def finer3136(old, new):
    """F3136 ('The Wonderful Wizard of Oz': four marks gave way to Audible's credits and one chapter of 4.5 hours; 'The Institute': 196 to 11, 'Elfenkönig': 23 to 11, one of five hours): what is written instead of Audible's list `new` over the book's own marks `old`.
    None = `new` as it is; `old` itself = nothing is gained, the book keeps its marks; else both together: every mark of the book, Audible's names on Audible's starts, 'Escape (2)', 'Escape (3)' ... on those between.
    Only a division that follows the book counts: ALL of Audible's story chapters (three or more) start at a mark of the book (4 s), the book has more marks, Audible's longest chapter has 90 minutes or more ('Small Steps': tracks of five minutes in chapters of 17 help nobody) and one and a half times the book's, and the marks are not cut evenly (file parts, tracks of a
    CD: 'Cleopatra' 01 - 12 of 75 min each). Audible's single chapter is no division at all: it never takes the place of two or more marks that are not cut evenly."""
    f = lambda c, k: float(c.get(k) or 0); o = [c for c in old or [] if isinstance(c, dict)]; n = [c for c in new or [] if isinstance(c, dict)]
    if len(o) < 2 or not n: return None
    real = [c for c in n if not RE_EXTRA3136.search(str(c.get('title') or ''))]; ol = [f(c, 'end') - f(c, 'start') for c in o]; nl = [f(c, 'end') - f(c, 'start') for c in real]
    if min(ol) < 0 or any(f(b, 'start') < f(a, 'start') for a, b in zip(o, o[1:])) or abs(f(o[-1], 'end') - f(n[-1], 'end')) > 30: return None  # broken, or the marks of another file
    inner = ol[:-1]; mean = sum(inner) / len(inner); cv = (sum((x - mean) ** 2 for x in inner) / len(inner)) ** 0.5 / mean if mean else 0
    if len(real) <= 1: return old if len(o) >= 3 and cv >= 0.15 and max(nl, default=0) > 1.5 * max(ol) else None
    if tracks3136(o) or len(real) < 3 or len(o) <= len(n) or cv < 0.3 or max(nl) < max(5400, 1.5 * max(ol)) or not all(min(abs(f(c, 'start') - f(q, 'start')) for q in o) <= 4 for c in real[1:]): return None
    out = [dict(c) for c in n]; times = [f(c, 'start') for c in n]; k = {}
    for q in o:
        s = f(q, 'start')
        if min(abs(s - t) for t in times) <= 10: continue
        i = max(j for j, t in enumerate(times) if t < s); own = str(q.get('title') or '').strip(); k[i] = k.get(i, 1) + 1
        out.append({'start': s, 'title': own if own and not RE_PLAIN3136.match(own) and not numbered_parts(o) else f"{str(n[i].get('title') or '').strip()} ({k[i]})"})
    out.sort(key=lambda c: f(c, 'start')); end = f(n[-1], 'end')
    return [{'id': i, 'start': f(c, 'start'), 'end': f(out[i + 1], 'start') if i + 1 < len(out) else end, 'title': c['title']} for i, c in enumerate(out)]


def finer_due3191(data_dir, listed=None, per=10, tries=3):
    """F3191 (2026-12-28): the books that still have a list of Audible's which F3136 would not write today, from the journal alone: the last chapters written are Audible's and coarser than the marks before them.
    The nightly check gave them their chapters back only when Audible's list was asked again (30 days): 11 of 20 in 5 - 7 nights, the others in four weeks. chapter_check looks at each once more (finer_back3136).
    Ten a night, as many as it takes; the journal does not know what the check refuses (locked, changed since, no ASIN), so each write is offered three times at most (cache/chapter_finer.json), those offered least first."""
    last, undone = {}, set(); path = os.path.join(data_dir, 'cache', 'chapter_finer.json')
    try:
        for line in open(os.path.join(data_dir, 'undone.jsonl'), encoding='utf-8', errors='replace'):
            try: undone.add(json.loads(line).get('id'))
            except (ValueError, AttributeError): continue
    except OSError: pass
    try:
        with open(os.path.join(data_dir, 'changes.jsonl'), encoding='utf-8', errors='replace') as fh:
            for line in fh:
                if '"field": "chapters"' not in line: continue
                try:
                    e = json.loads(line)
                    if e.get('dry_run') or not e.get('key') or f"{e.get('run')}|{e.get('item')}|{e.get('field')}|{e.get('ts')}" in undone: continue
                    last[e['key']] = str(e.get('ts')) if e.get('source') in ('audible_chapters', 'audible_chapters_audio') and finer3136(e.get('old'), e.get('new')) else ''
                except (ValueError, AttributeError, TypeError, IndexError): continue
    except OSError: return []
    try: seen = json.load(open(path, encoding='utf-8')); seen = seen if isinstance(seen, dict) else {}
    except (OSError, ValueError): seen = {}
    n = {k: seen[k][1] if (seen.get(k) or [''])[0] == ts else 0 for k, ts in last.items() if ts and (listed is None or k in listed)}
    out = sorted((k for k in n if n[k] < tries), key=lambda k: n[k])[:per]
    if out:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + '.tmp', 'w', encoding='utf-8') as fh: json.dump({**{k: v for k, v in seen.items() if k in n}, **{k: [last[k], n[k] + 1] for k in out}}, fh)
        os.replace(path + '.tmp', path)
    return out


def duplicate_audio(item):
    """F168 (2026-12-02, 'Seventh Realm Part 1' after a folder rename + library scan): ABS listed the SAME audio file (same inode) twice -
    duration and size doubled, the chapters 'ended long before the file', the book went to the chain for a redownload. Returns the
    duplicated file names (empty = fine)."""
    seen, dup = set(), []
    for a in ((item or {}).get('media') or {}).get('audioFiles') or []:
        k = a.get('ino') or ((a.get('metadata') or {}).get('path'))
        if not k: continue
        if k in seen: dup.append((a.get('metadata') or {}).get('filename') or str(k))
        seen.add(k)
    return dup


def file_print(item):
    """Fingerprint of a book's audio (size of its audio files + length) from an ABS item, listing or full: another value = the file was
    replaced since its chapters were checked (2026-11-26: the chain's in-place swaps left the OLD chapter times in ABS, up to 6 min off
    the new file). None while ABS has not scanned the file yet. F1140: with the file time, one function for all (embed_new.file_print)."""
    import embed_new as EN
    return EN.file_print(item)


def available():
    return bool(FFMPEG)


def audio_files(item_data):
    """[(path, duration)] of the book's playable audio files in play order, or None when one of them cannot be read here."""
    # F168: a file ABS lists twice would be laid out twice on the timeline (every pause shifted after it) - no pause evidence then
    if duplicate_audio(item_data): return None
    afs = [a for a in ((item_data or {}).get('media') or {}).get('audioFiles') or [] if not a.get('exclude')]
    afs.sort(key=lambda a: a.get('index') or 0)
    out = []
    for a in afs:
        p = (a.get('metadata') or {}).get('path')
        if not p or not (cache_path(p) or os.path.isfile(p)): return None  # F671: a cache copy is checked there, never on /data
        out.append((p, float(a.get('duration') or 0)))
    return out or None


def parse_silences(lines):
    out, st = [], None
    for ln in lines:
        m = re.search(r'silence_(start|end): (-?[\d.]+)', ln)
        if not m: continue
        if m.group(1) == 'start': st = float(m.group(2))
        elif st is not None: out.append((max(0.0, st), float(m.group(2)))); st = None
    return out


def file_silences(path):
    """Pauses of ONE file via ffmpeg (low priority, audio only)."""
    cmd = [FFMPEG, '-nostdin', '-hide_banner', '-nostats', '-vn', '-sn', '-dn', '-i', path, '-af', SILENCE_ARGS, '-f', 'null', '-']
    try:
        p = subprocess.run(['nice', '-n', '15'] + cmd if shutil.which('nice') else cmd, capture_output=True, timeout=FILE_TIMEOUT)
    except (subprocess.TimeoutExpired, OSError) as e:
        logging.warning(f"        ⚠️ Pause analysis failed for {os.path.basename(path)}: {e}"); return None
    # bytes: ffmpeg prints the file's tags, which are not always UTF-8 (2026-11-26: one book stopped the whole library check)
    out = parse_silences(p.stderr.decode('utf-8', errors='replace').splitlines())
    if getattr(p, 'returncode', 0) != 0 and not out:
        # code loop 2026-12-01 (F114): ffmpeg could not read the file at all (broken / being replaced) - that is 'not readable', not
        # 'a file without pauses': an empty list was cached for good and the book never looked at again
        logging.warning(f"        ⚠️ Pause analysis failed for {os.path.basename(path)}: ffmpeg exit {p.returncode}"); return None
    return out


# F807 (user 2026-12-22 'why does this run take so long': 800 of 950 s were spent waiting for this): one mp4 file is measured in SPLIT807 parts
# at once - 4x faster, the same chapter starts to 0.00 s on 7 books. mp4 only: other formats have no exact seek. Parts overlap by 30 s and
# a pause belongs to the part in which it ends; anything odd (a part fails, a pause runs over the overlap) = the whole file as before.
SPLIT807 = int(os.getenv('CHAPTER_SPLIT', '6') or 1)
_SEM807 = threading.BoundedSemaphore(int(os.getenv('CHAPTER_PROCS', '9') or 9))


def split_silences807(path, dur, n=None):
    """The pauses of one long mp4 file measured in n parts, or None (not suitable / a part failed)."""
    n = n or SPLIT807
    if n < 2 or not FFMPEG or not dur or dur < 3600 or not str(path).lower().endswith(('.m4b', '.m4a', '.mp4')): return None
    try:
        if os.path.getsize(path) < 5_000_000: return None
    except OSError: return None
    edge = [float(math.floor(dur * i / n)) for i in range(n)] + [dur + 60.0]

    def part(i):
        a = max(0.0, edge[i] - 30.0)
        cmd = [FFMPEG, '-nostdin', '-hide_banner', '-nostats', '-vn', '-sn', '-dn', '-ss', f'{a:.3f}', '-t', f'{edge[i + 1] + 30.0 - a:.3f}', '-i', path, '-af', SILENCE_ARGS, '-f', 'null', '-']
        with _SEM807: p = subprocess.run((['nice', '-n', '15'] if shutil.which('nice') else []) + cmd, capture_output=True, timeout=FILE_TIMEOUT)
        if p.returncode != 0: raise OSError(f'part {i + 1}: ffmpeg exit {p.returncode}')
        got = parse_silences(p.stderr.decode('utf-8', errors='replace').splitlines())
        if a and got and got[0][0] < 0.05 and got[0][1] > 30.0: raise OSError(f'part {i + 1}: a pause over the overlap')
        out_ = [(x + a, y + a) for x, y in got if edge[i] <= y + a < edge[i + 1]]
        if not out_: raise OSError(f'part {i + 1}: no pause in {(min(edge[i + 1], dur) - edge[i]) / 60:.0f} min')  # 10+ min of speech without one: a failed seek (exit 0) looks the same
        return out_
    try:
        with ThreadPoolExecutor(n) as ex: return sorted(x for p in ex.map(part, range(n)) for x in p)
    except (subprocess.TimeoutExpired, OSError, ValueError, RuntimeError) as e:  # RuntimeError: no new thread
        logging.info(f"        ℹ️ Pause analysis in parts not possible for {os.path.basename(str(path))} ({e}) - the whole file is read"); return None


# F3614: the measured pauses outlive a rename and our own embed. Their file was named after path + size + time; now a second name without the path stands beside it, and cache/silences/books/<item>.json keeps for each
# audio file of a book what was measured under which name and how the sound is stored. After OUR embed (time in embedded.json) a file with the same sound takes the old pauses; every other new size or time is measured anew:
# the chain may put a file's parts in another order at the same length and bit rate ('Wolves of the Calla').
TAGS3614 = 16_000_000  # bytes an embed may add or take away (cover, tags, marks), as proven_editions.MAX_TAGS


def _name3614(size, mtime, dur): return hashlib.sha1(f"3614|{int(size)}|{int(mtime)}|{float(dur or 0):.1f}".encode()).hexdigest() + '.json'
def _old3614(path, size, mtime): return hashlib.sha1(f"{path}|{int(size)}|{int(mtime)}".encode()).hexdigest() + '.json'


def _pauses3614(p):
    try:
        with open(p, encoding='utf-8') as f: return [tuple(x) for x in json.load(f)]
    except (OSError, ValueError, TypeError): return None


def _book3614(item, cache_dir):
    try:
        with open(os.path.join(cache_dir, 'books', f"{item['id']}.json"), encoding='utf-8') as f: d = json.load(f)
        return [x if isinstance(x, dict) else {} for x in d] if isinstance(d, list) else []
    except (OSError, ValueError, TypeError, KeyError): return []


def _afs3614(item): return sorted((a for a in ((item or {}).get('media') or {}).get('audioFiles') or [] if not a.get('exclude')), key=lambda a: a.get('index') or 0)


def _sound3614(a):
    """How the sound of this file is stored, from ABS's own reading; None when ABS does not say."""
    x = [a.get('codec'), a.get('bitRate'), a.get('channels')]; return [*x, round(float(a.get('duration') or 0), 2)] if all(x) else None


def _ours3614(item, mtime, cache_dir):
    """The file of this time was written by our embed."""
    import embed_new as EN
    ts = EN.load(EN.embedded_file(os.path.dirname(os.path.dirname(cache_dir)))).get(f"{item.get('libraryId')}_{item.get('id')}")
    return bool(ts) and EN.embed_time1140(f'0|0|{int(mtime)}', ts)


def kept3614(item, i, a, size, mtime, cache_dir, n):
    """The pauses measured before for the i-th of n files of this item, whose file has this size and time now, or None. Found under another name they get the new one as well."""
    path, dur = (a.get('metadata') or {}).get('path'), float(a.get('duration') or 0); new = os.path.join(cache_dir, _name3614(size, mtime, dur))
    if (s := _pauses3614(new)) is not None: return s
    old = os.path.join(cache_dir, _old3614(path, size, mtime)); s = _pauses3614(old)
    if s is None and len(b := _book3614(item, cache_dir)) == n and (x := _sound3614(a)) and (y := b[i].get('x')) and x[:3] == y[:3] and abs(x[3] - y[3]) <= 0.1 and abs(size - (b[i].get('s') or 0)) <= TAGS3614 and _ours3614(item, mtime, cache_dir):
        old = os.path.join(cache_dir, str(b[i].get('c') or '-')); s = _pauses3614(old)
    if s is None: return None
    try: os.link(old, new)
    except FileExistsError: pass
    except OSError:
        try: shutil.copyfile(old, new + '.tmp'); os.replace(new + '.tmp', new)
        except OSError: pass
    return s


def note3614(item, sizes, cache_dir):
    """sizes [(size, time)] of the book's files in play order, all of them measured."""
    afs = _afs3614(item)
    if not (item or {}).get('id') or len(afs) != len(sizes): return
    new = [{'c': _name3614(s, t, a.get('duration')), 's': int(s), 'm': int(t), 'x': _sound3614(a)} for a, (s, t) in zip(afs, sizes)]
    if new == _book3614(item, cache_dir): return
    p = os.path.join(cache_dir, 'books', f"{item['id']}.json")
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p + '.tmp', 'w', encoding='utf-8') as f: json.dump(new, f)
        os.replace(p + '.tmp', p)
    except OSError: pass


PLAYED3618 = 'not measurable (audio drama)'


def played3618(item):
    """F3618 (owner's Harry Potter full-cast editions): a production with music and sounds between the scenes - its pauses say nothing about the chapters. Told by what the book itself says: title, folder, series, genres, narrator, or the
    description naming THIS edition one. Five narrators alone are no drama (collections of stories are read with plain pauses)."""
    S = __import__('abs_series'); m = ((item or {}).get('media') or {}).get('metadata') or {}; l_ = lambda v: v if isinstance(v, list) else [v]
    names = [x.get('name') if isinstance(x, dict) else x for k in ('title', 'subtitle', 'genres', 'narrators', 'narratorName', 'series', 'seriesName') for x in l_(m.get(k)) if x]
    return bool(S.FULL_CAST_RE.search(unicodedata.normalize('NFC', ' '.join(map(str, [*names, (item or {}).get('path') or '']))))) or bool(S.RE_DESC_FULL_CAST703.search(str(m.get('description') or '')))


def known3614(item, cache_dir):
    """book_silences from what was measured before, by the sizes and times ABS has of the files: no disk of the library is touched. None = not (all) measured."""
    afs, out, off, sizes = _afs3614(item), [], 0.0, []
    for i, a in enumerate(afs):
        try: size, mtime = int(a['metadata']['size']), int(float(a['metadata']['mtimeMs']) // 1000)
        except (KeyError, TypeError, ValueError): return None
        if (s := kept3614(item, i, a, size, mtime, cache_dir, len(afs))) is None: return None
        out += [(x + off, y + off) for x, y in s]; off += float(a.get('duration') or 0); sizes.append((size, mtime))
    if afs: note3614(item, sizes, cache_dir)
    return out if afs else None


def book_silences(item_data, cache_dir):
    """Pauses of the whole book on its play timeline (several files: offset by the earlier files' durations). Cached per file."""
    files = audio_files(item_data)
    if not files or not FFMPEG: return None
    os.makedirs(cache_dir, exist_ok=True)
    out, off, afs_, sizes_ = [], 0.0, _afs3614(item_data), []
    for i_, (path, dur) in enumerate(files):
        # code loop 2026-12-01 (F140): a file moved away under the run (in-place swap by the chain, nightly m4b conversion: ABS still lists
        # the old parts) raised here - a book error + strike instead of 'no pause evidence now' (asked again next time)
        rp = cache_path(path)  # F671: the cache-pool copy (read at any time); F3614: the names of the pause cache
        try: st = os.stat(rp or path)
        except OSError: return None
        ck = os.path.join(cache_dir, _name3614(st.st_size, st.st_mtime, dur)); sizes_.append((st.st_size, st.st_mtime))
        sil = kept3614(item_data, i_, afs_[i_] if len(afs_) == len(files) else {'metadata': {'path': path}, 'duration': dur}, st.st_size, st.st_mtime, cache_dir, len(files))
        if sil is None and cache_only() and not rp: return None  # (daytime checks: no audio is read, only the pauses measured before)
        if sil is None:
            sil = split_silences807(rp or path, dur)
            if sil is None: sil = file_silences(rp or path)
            if sil is None: return None
            if len(sil) < 3 and dur > 1800:
                # audit 2026-11-28 ('White Wolf': 17 h, 0 pauses cached): no measurable pauses in a long file (noise floor above the
                # threshold, music bed, or a failed read) - not cached, it is measured again next time; the book has no pause evidence
                out += [(a + off, b + off) for a, b in sil]; off += dur; sizes_.append(None)  # (not noted)
                continue
            try:
                with open(ck + '.tmp', 'w', encoding='utf-8') as f: json.dump([[round(a, 3), round(b, 3)] for a, b in sil], f)
                os.replace(ck + '.tmp', ck)
            except OSError: pass
        out += [(a + off, b + off) for a, b in sil]
        off += dur
    note3614(item_data, sizes_, cache_dir)
    return out


def repeated_span(sil, min_shift=30.0, tol=0.2, len_tol=0.15, min_run=20, min_span=120.0):
    """F638 (chain 2026-12-10, 'Bog Standard Isekai 1 - Scarred': chapter 34 twice in the file, 22.6 min longer than Audible): the
    longest stretch of CONSECUTIVE pauses that recurs at one constant shift D with the same spacing and the same pause lengths =
    the same audio twice. Candidate shifts come from pauses whose next three gaps look alike (0.1 s), each is then checked pause by
    pause. Scarred: 199 pauses over 1202 s again 1512 s later. Speech does not repeat its pause pattern by chance (20 pauses in a row
    within 0.2 s). Returns (pauses, first_start_s, last_start_s, shift_s) for a run of >= min_run pauses over >= min_span, else None."""
    st = [float(a) for a, b in sil or []]; ln = [float(b) - float(a) for a, b in sil or []]; n = len(st)
    if n < 2 * min_run: return None
    g = [st[i + 1] - st[i] for i in range(n - 1)]
    idx = {}
    for i in range(n - 3): idx.setdefault((round(g[i] * 10), round(g[i + 1] * 10), round(g[i + 2] * 10)), []).append(i)
    hist = {}
    for v in idx.values():
        if len(v) > 50: continue  # a gap pattern that common (music, regular beats) says nothing
        for x in range(len(v)):
            for y in range(x + 1, len(v)):
                if (d := st[v[y]] - st[v[x]]) >= min_shift: hist[round(d * 10)] = hist.get(round(d * 10), 0) + 1
    best = None
    for b, c in sorted(hist.items(), key=lambda z: -z[1])[:8]:
        if c < 5: break
        d0, run, i0 = b / 10, 0, 0
        for i in range(n):
            j = bisect.bisect_left(st, st[i] + d0 - tol)
            if j < n and abs(st[j] - st[i] - d0) <= tol and abs(ln[j] - ln[i]) <= len_tol:
                if not run: i0 = i
                run += 1
                if best is None or run > best[0]: best = (run, st[i0], st[i], d0)
            else: run = 0
    return best if best and best[0] >= min_run and best[2] - best[1] >= min_span else None


def _tail(n, k, p):
    """P(X >= k) for X ~ Binomial(n, p): how likely k chapter starts hit a pause by chance."""
    if k <= 0: return 1.0
    p = min(max(p, 1e-9), 1 - 1e-9)
    return min(1.0, sum(math.exp(math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1) + i * math.log(p) + (n - i) * math.log(1 - p))
                        for i in range(k, n + 1)))


def _marks(sil, min_pause):
    # where in the pause Audible's mark sits varies by book (near the end / the middle); the middle, at most 1.5 s before the end, was
    # the best compromise on 16 books with known marks (2026-11-26: mean error 1.0 s, marks > 3 s off 25 instead of 52 with 'end - 0.8')
    return sorted(max((s + e) / 2, e - 1.5) for s, e in sil if e - s >= min_pause)


def silence_align(chs, dur, sil, need=0.8, max_chance=1e-12):
    """Audible's chapter starts moved onto the file's pauses. chs = [(start, length, title)], dur = file length, sil = [(start, end)].
    Model: file time = s * (1 + r) + o (o = intro cut differently, r = a slow drift). Tried for several pause classes (all pauses /
    only the long ones) and tolerances. A second pass starts from the rate that the length difference implies (2026-11-26: The Wisdom of
    Crowds, Assassin's Apprentice, The Strength of the Few run 0.04-0.12 % faster than Audible's list - 15-60 s by the end, too much for
    one offset). Returns {'starts', 'hit', 'total', 'offset', 'rate', 'chance', 'tol', 'min_pause'} or None."""
    inner = [c[0] for c in chs[1:]]
    n = len(inner)
    if n < 3 or not sil or not dur: return None
    total = chs[-1][0] + chs[-1][1]
    lens = sorted(e - s for s, e in sil)
    q = lambda f: lens[min(len(lens) - 1, int(len(lens) * f))]
    best = None
    for min_pause in sorted({0.5, 1.0, q(0.95), q(0.98), q(0.99)}):
        marks = _marks(sil, min_pause)
        if len(marks) < n * need: continue
        density = len(marks) / dur

        def score(o, r, tol):
            hit, pos, pairs = 0, [], []
            for s in inner:
                t = s * (1 + r) + o
                i = bisect.bisect_left(marks, t)
                d, j = min(((abs(marks[j] - t), j) for j in (i - 1, i) if 0 <= j < len(marks)), default=(1e9, -1))
                if d <= tol: hit += 1; pos.append(marks[j]); pairs.append((s, marks[j]))
                else: pos.append(None)
            return hit, pos, pairs

        f0 = dur / total - 1 if total else 0.0
        for r0, tol in [(r0, tol) for r0 in ([0.0] + ([f0] if 0.0002 < abs(f0) <= 0.005 else [])) for tol in (0.5, 1.0, 2.0)]:
            window = abs(dur - total * (1 + r0)) + 90
            cands = set()
            for jj in sorted(set(list(range(min(4, n))) + [n // 2, n - 1])):
                x = inner[jj] * (1 + r0)
                lo, hi = bisect.bisect_left(marks, x - window), bisect.bisect_right(marks, x + window)
                for m in marks[lo:hi]: cands.add(round(m - x, 1))
            scored = []
            for o in cands:
                hit, pos, pairs = score(o, r0, tol)
                r = r0
                if len(pairs) >= 3:  # slow drift: least-squares line through the matched pairs, then count again
                    mx = sum(a for a, _ in pairs) / len(pairs); my = sum(b for _, b in pairs) / len(pairs)
                    vx = sum((a - mx) ** 2 for a, _ in pairs)
                    if vx > 0:
                        sl = sum((a - mx) * (b - my) for a, b in pairs) / vx
                        if abs(sl - 1 - r0) <= 0.002:
                            r2, o2 = sl - 1, my - sl * mx
                            h2, p2, _ = score(o2, r2, tol)
                            if h2 > hit: hit, pos, o, r = h2, p2, o2, r2
                scored.append((hit, o, r, pos))
            if not scored: continue
            scored.sort(key=lambda z: -z[0])
            hit, o, r, pos = scored[0]
            p_rand = min(1.0, density * 2 * tol)
            chance = _tail(n, hit, p_rand)
            if hit < need * n or chance > max_chance: continue
            # another offset > 10 s away that is ALSO far beyond chance: the pauses do not pin the chapters down
            # (3-7 s apart = the two pauses around a spoken chapter title - both put the mark at the chapter)
            if any(abs(o2 - o) > 10 and h2 >= 0.5 * hit and _tail(n, h2, p_rand) <= 1e-6 for h2, o2, _, _ in scored[1:]): continue
            if best is None or chance < best['chance']:
                starts = [0.0]
                for p, s in zip(pos, inner):
                    x = p if p is not None and p > starts[-1] + 0.5 else s * (1 + r) + o  # two close Audible marks on ONE pause: model
                    starts.append(x)
                if any(b <= a for a, b in zip(starts, starts[1:])): continue
                best = {'starts': [round(x, 3) for x in starts], 'hit': hit, 'total': n, 'offset': round(o, 2), 'rate': round(r, 6),
                        'chance': chance, 'tol': tol, 'min_pause': round(min_pause, 2)}
    return best


def piecewise_align(chs, dur, sil, max_seg=4, min_seg=4, tol=1.0, need=0.8, max_chance=1e-12):
    """Like silence_align, but the offset may JUMP a few times: a release that lacks or adds a minute somewhere in the middle (The White
    Song 2026-11-25: offset 0 for 13 chapters, -112 s for 12, -100 s for 15). Dynamic programming over the chapters, one offset per
    stretch, a jump costs 4 hits. Every stretch (>= min_seg chapters) must on its own be far beyond chance - counted with the number of
    offsets it could have picked from - and all of them together < max_chance. Returns the silence_align dict (+ 'segments') or None."""
    inner = [c[0] for c in chs[1:]]
    n = len(inner)
    if n < 2 * min_seg or not sil or not dur: return None
    total = chs[-1][0] + chs[-1][1]
    lens = sorted(e - s for s, e in sil)
    q = lambda f: lens[min(len(lens) - 1, int(len(lens) * f))]
    window = abs(dur - total) + 150
    best = None
    for min_pause in sorted({1.0, q(0.98), q(0.99)}):
        marks = _marks(sil, min_pause)
        if len(marks) < n * need: continue
        density = len(marks) / dur
        p_rand = min(1.0, density * 2 * tol)
        offs = sorted({round(round((m - s) * 2) / 2, 1) for s in inner
                       for m in marks[bisect.bisect_left(marks, s - window):bisect.bisect_right(marks, s + window)]})
        if not offs: continue
        def near(t):
            i = bisect.bisect_left(marks, t)
            d, j = min(((abs(marks[j] - t), j) for j in (i - 1, i) if 0 <= j < len(marks)), default=(1e9, -1))
            return marks[j] if d <= tol else None
        hit = [[near(s + o) is not None for o in offs] for s in inner]
        PEN = 4
        dp = [[0] * len(offs) for _ in inner]; back = [[0] * len(offs) for _ in inner]
        for b in range(len(offs)): dp[0][b] = int(hit[0][b])
        for i in range(1, n):
            pb = max(range(len(offs)), key=lambda b: dp[i - 1][b])
            for b in range(len(offs)):
                stay, jump = dp[i - 1][b], dp[i - 1][pb] - PEN
                dp[i][b], back[i][b] = (stay, b) if stay >= jump else (jump, pb)
                dp[i][b] += int(hit[i][b])
        b = max(range(len(offs)), key=lambda x: dp[n - 1][x]); path = [0] * n
        for i in range(n - 1, -1, -1): path[i] = b; b = back[i][b]
        segs, st_ = [], 0
        for i in range(1, n + 1):
            if i == n or path[i] != path[st_]: segs.append((st_, i, offs[path[st_]])); st_ = i
        if len(segs) < 2 or len(segs) > max_seg or any(e - s < min_seg for s, e, _ in segs): continue
        if any(abs(o2 - o1) > abs(dur - total) + 60 for (_, _, o1), (_, _, o2) in zip(segs, segs[1:])): continue
        hits_ = sum(sum(hit[i][path[i]] for i in range(s, e)) for s, e, _ in segs)
        if hits_ < need * n: continue
        chances = [len(offs) * _tail(e - s, sum(hit[i][path[i]] for i in range(s, e)), p_rand) for s, e, _ in segs]
        prod = math.prod(min(1.0, c) for c in chances)
        if max(chances) > 1e-6 or prod > max_chance: continue
        starts = [0.0]
        for i, s in enumerate(inner):
            m = near(s + offs[path[i]])
            starts.append(m if m is not None and m > starts[-1] + 0.5 else s + offs[path[i]])
        if any(b2 <= a2 for a2, b2 in zip(starts, starts[1:])): continue
        if best is None or prod < best['chance']:
            best = {'starts': [round(x, 3) for x in starts], 'hit': hits_, 'total': n, 'offset': segs[0][2], 'rate': 0.0, 'chance': prod,
                    'tol': tol, 'min_pause': round(min_pause, 2), 'segments': [(s, e, o) for s, e, o in segs]}
    return best


def _pb_tail(ps, k):
    """P(X >= k) for X = a sum of independent Bernoulli(ps): k hits by chance when every chapter has its own window."""
    dp = [1.0] + [0.0] * len(ps)
    for p in ps:
        for j in range(len(dp) - 1, 0, -1): dp[j] = dp[j] * (1 - p) + dp[j - 1] * p
        dp[0] *= (1 - p)
    return min(1.0, sum(dp[k:]))


def prop_rival(hits, marks, dur, w_max, tol=2.0, min_off=10.0):
    """F631: True when the accepted chapter hits fit as well at ONE other offset d (|d| > 10 s, within the search window): >= half of
    them have a long pause at hit + d (+-2 s) and that is far beyond chance (binomial tail <= 1e-6) - the pattern is there twice and
    the pauses do not pin the chapters down (silence_align's rival rule; 3-7 s = the pauses around a spoken chapter title, allowed)."""
    if len(hits) < 3 or not marks or not dur: return False
    p = min(1.0, len(marks) / dur * 2 * tol)
    cands = set()
    for h in hits:
        lo, hi = bisect.bisect_left(marks, h - w_max), bisect.bisect_right(marks, h + w_max)
        cands.update(round(m - h) for m in marks[lo:hi] if abs(m - h) > min_off)
    def near(t):
        i = bisect.bisect_left(marks, t)
        return any(0 <= j < len(marks) and abs(marks[j] - t) <= tol for j in (i - 1, i))
    for d in cands:
        h2 = sum(1 for h in hits if near(h + d))
        if h2 >= 0.5 * len(hits) and _tail(len(hits), h2, p) <= 1e-6: return True
    return False


def prop_align(chs, dur, sil, tolf=0.06, need=0.85, max_chance=1e-12, min_win=20.0, dev_f=0.04, dev_min=15.0):
    """Audible's chapters on the file's LONGEST pauses, chapter by chapter (2026-11-26 library check: 290 books without a fit). For a
    file that runs at another speed (Charon's Claw: 0.908 x Audible's times throughout), lacks the end (Archmage: 28 min shorter, the
    chapters identical) or drifts a little in every chapter (Thud!: 3.1 s scene pauses, 0.2-0.3 % off). The chapter breaks are the
    file's longest pauses (top n..3n): each next chapter is looked for around the previous hit + Audible's chapter length x
    (file length / Audible length), +-6 % of that stretch (>= 20 s). A hit far off the line between its neighbouring hits is dropped
    again. Accepted only with >= 85 % hits and a chance (every window on its own) < 1e-12; misses go on the line between their hits.
    F631 (user 2026-12-08: 'only when the chapters are assigned correctly WITH CERTAINTY'): rejected as ambiguous when the same hits
    also fit at a rival offset > 10 s away (prop_rival) - like silence_align, never the one nearest the length ratio.
    Returns the silence_align dict ('rate' = the overall length ratio - 1) or None."""
    inner = [c[0] for c in chs[1:]]
    n = len(inner)
    if n < 6 or not sil or not dur: return None
    total = chs[-1][0] + chs[-1][1]
    if not total: return None
    f = dur / total
    bylen = sorted(sil, key=lambda p: p[0] - p[1])
    rtop = sorted(max((a + b) / 2, b - 1.5) for a, b in bylen[:min(len(bylen), 3 * n + 2)])  # F631: rivals among all long pauses tried
    best = None
    for kf in (1.0, 1.5, 2.0, 3.0):
        k = min(len(bylen), int(n * kf) + 2)
        top = sorted(max((a + b) / 2, b - 1.5) for a, b in bylen[:k])
        density = len(top) / dur
        ps, pick, il, la, last = [], [None] * n, None, 0.0, 0.0
        for i, s in enumerate(inner):
            pred = (pick[il] if il is not None else 0.0) + (s - la) * f
            w = max(min_win, tolf * (s - la) * f)
            lo, hi = bisect.bisect_left(top, pred - w), bisect.bisect_right(top, pred + w)
            ps.append(min(1.0, density * 2 * w))
            c = [x for x in top[lo:hi] if x > last + 0.5]
            if c:
                m = min(c, key=lambda x: abs(x - pred))
                pick[i], last, la, il = m, m, s, i
        while True:  # leave-one-out: the worst hit off the line through its neighbours goes, until none is off
            hs = [i for i in range(n) if pick[i] is not None]
            worst, wi = 1.0, None
            for j, b in enumerate(hs):
                if j + 1 < len(hs): pa, pc = ((0.0, 0.0) if j == 0 else (inner[hs[j - 1]], pick[hs[j - 1]])), (inner[hs[j + 1]], pick[hs[j + 1]])
                elif j >= 2: pa, pc = (inner[hs[j - 2]], pick[hs[j - 2]]), (inner[hs[j - 1]], pick[hs[j - 1]])  # the last hit (the file may lack the end)
                else: continue
                if pc[0] <= pa[0]: continue
                pr = pa[1] + (inner[b] - pa[0]) * (pc[1] - pa[1]) / (pc[0] - pa[0])
                lim = max(dev_min, dev_f * min(abs(inner[b] - pa[0]), abs(pc[0] - inner[b])) * f)
                if abs(pick[b] - pr) / lim > worst: worst, wi = abs(pick[b] - pr) / lim, b
            if wi is None: break
            pick[wi] = None
        hs = [i for i in range(n) if pick[i] is not None]
        hit = len(hs)
        if hit < need * n: continue
        chance = min(1.0, _pb_tail(ps, hit) * 4)  # 4 pause classes tried
        if chance > max_chance: continue
        starts = [0.0]
        for i, s in enumerate(inner):
            if pick[i] is not None: starts.append(pick[i]); continue
            before, after = [h for h in hs if h < i], [h for h in hs if h > i]
            if after: pa, pc = ((inner[before[-1]], pick[before[-1]]) if before else (0.0, 0.0)), (inner[after[0]], pick[after[0]])
            elif len(before) >= 2: pa, pc = (inner[before[-2]], pick[before[-2]]), (inner[before[-1]], pick[before[-1]])
            else: pa, pc = (0.0, 0.0), (total, dur)
            starts.append(pa[1] + (s - pa[0]) * (pc[1] - pa[1]) / (pc[0] - pa[0]))
        if any(b <= a for a, b in zip(starts, starts[1:])): continue
        if prop_rival([pick[i] for i in hs], rtop, dur, w_max=max(min_win, tolf * max(b - a for a, b in zip([0.0] + inner, inner)) * f)):
            continue  # F631: the pattern fits at another offset as well - ambiguous
        if best is None or chance < best['chance']:
            best = {'starts': [round(x, 3) for x in starts], 'hit': hit, 'total': n, 'offset': 0.0, 'rate': round(f - 1, 6), 'chance': chance,
                    'tol': None, 'min_pause': None, 'proportional': True}
    return best


def drift_align(chs, dur, sil, need=0.8, max_chance=1e-12, max_rate=0.003):
    """Audible's starts on the pauses with a free slow drift (file time = s * (1 + r) + o, |r| <= 0.3 %): lines through a pause near one
    of the first 3 chapters and one near one of the last 3, refit by least squares. Every line tried counts against the chance (Bonferroni).
    For files whose length says nothing about the drift (other intro/outro cut, 2026-11-27: 30 of 145 books the other aligners missed -
    Drizzt books, Wizard and Glass, Illuminae, The Pillars of the Earth; 0 false fits in 10979 pairs of other books within 3 % length)."""
    inner = [c[0] for c in chs[1:]]
    n = len(inner)
    if n < 6 or not sil or not dur: return None
    total = chs[-1][0] + chs[-1][1]
    lens = sorted(e - s for s, e in sil)
    q = lambda f: lens[min(len(lens) - 1, int(len(lens) * f))]
    best = None
    for min_pause in sorted({1.0, q(0.95), q(0.98), q(0.99)}):
        marks = _marks(sil, min_pause)
        if len(marks) < n * need: continue
        density = len(marks) / dur
        def near(x, w):
            lo, hi = bisect.bisect_left(marks, x - w), bisect.bisect_right(marks, x + w)
            return marks[lo:hi]
        def score(o, r, tol):
            hit, pos, pairs = 0, [], []
            for s in inner:
                t = s * (1 + r) + o
                i = bisect.bisect_left(marks, t)
                d, j = min(((abs(marks[j] - t), j) for j in (i - 1, i) if 0 <= j < len(marks)), default=(1e9, -1))
                if d <= tol: hit += 1; pos.append(marks[j]); pairs.append((s, marks[j]))
                else: pos.append(None)
            return hit, pos, pairs
        w0 = 120.0
        w1 = abs(dur - total) + max_rate * total + 120
        lines = set()
        for a in inner[:3]:
            for ma in near(a, w0):
                for b in inner[-3:]:
                    if b - a < 0.5 * total: continue
                    for mb in near(b, w1):
                        r = (mb - ma) / (b - a) - 1
                        if abs(r) <= max_rate: lines.add((round(r, 7), round(ma - a * (1 + r), 1)))
        if not lines: continue
        for tol in (1.0, 2.0):
            p_rand = min(1.0, density * 2 * tol)
            scored = []
            for r, o in lines:
                hit, pos, pairs = score(o, r, tol)
                for _ in range(3):
                    if len(pairs) < 3: break
                    mx = sum(a for a, _ in pairs) / len(pairs); my = sum(b for _, b in pairs) / len(pairs)
                    vx = sum((a - mx) ** 2 for a, _ in pairs)
                    if vx <= 0: break
                    sl = sum((a - mx) * (b - my) for a, b in pairs) / vx
                    if abs(sl - 1) > max_rate: break
                    r2, o2 = sl - 1, my - sl * mx
                    h2, p2, pr2 = score(o2, r2, tol)
                    if h2 <= hit: break
                    hit, pos, pairs, o, r = h2, p2, pr2, o2, r2
                scored.append((hit, o, r, pos))
            scored.sort(key=lambda z: -z[0])
            hit, o, r, pos = scored[0]
            chance = min(1.0, _tail(n, hit, p_rand)) * len(lines)
            if hit < need * n or chance > max_chance: continue
            mid = inner[n // 2]
            if any(abs((mid * (1 + r2) + o2) - (mid * (1 + r) + o)) > 10 and h2 >= 0.5 * hit and _tail(n, h2, p_rand) * len(lines) <= 1e-6
                   for h2, o2, r2, _ in scored[1:]): continue
            if best is None or chance < best['chance']:
                starts = [0.0]
                for p, s in zip(pos, inner):
                    starts.append(p if p is not None and p > starts[-1] + 0.5 else s * (1 + r) + o)
                if any(b <= a for a, b in zip(starts, starts[1:])): continue
                best = {'starts': [round(x, 3) for x in starts], 'hit': hit, 'total': n, 'offset': round(o, 2), 'rate': round(r, 6),
                        'chance': chance, 'tol': tol, 'min_pause': round(min_pause, 2), 'lines': len(lines)}
    return best




def pause_test(sil, tol=1.0):
    """-> ok(t): sits this time at a pause (>= 1 s)? The pauses are sorted once, for many questions about one file."""
    marks = _marks(sil, 1.0); spans = sorted((s, e) for s, e in sil if e - s >= 1.0); starts_ = [s for s, _ in spans]
    def ok(t):
        i = bisect.bisect_left(marks, t)
        if any(0 <= j < len(marks) and abs(marks[j] - t) <= tol for j in (i - 1, i)): return True
        k = bisect.bisect_right(starts_, t) - 1
        return k >= 0 and spans[k][0] - tol <= t <= spans[k][1] + tol  # a mark anywhere inside the pause
    return ok


def on_pause_share(abs_chs, sil, tol=1.0):
    """Share of the file's own inner chapter marks that sit at a pause (>= 1 s): real chapter marks do, split points of a
    download (every 30 min, per file) mostly do not."""
    inner = [float(c.get('start') or 0) for c in (abs_chs or [])[1:]]
    if not inner or not sil: return 0.0
    ok = pause_test(sil, tol); return sum(1 for t in inner if ok(t)) / len(inner)


def build(chs, starts, dur):
    """ABS chapter list from Audible's titles on the aligned starts (marks past the end of the file are dropped)."""
    keep = [i for i, st in enumerate(starts) if st < dur - 1]
    starts = [starts[i] for i in keep]; titles = [chs[i][2] for i in keep]
    return [{'id': i, 'start': round(max(0.0, st), 3), 'end': round(starts[i + 1] if i + 1 < len(starts) else dur, 3), 'title': t or f"Chapter {i + 1}"}
            for i, (st, t) in enumerate(zip(starts, titles))]


def realign_own(abs_chs, dur, sil):
    """(new list or None, reason): the book's OWN chapter list (names + lengths, set for the file it had before) laid on the pauses of a
    replaced file, as strictly as Audible's list (2026-11-26 'Snow Crash': the chain's better file starts 23 s later, the old 73 chapters
    sat at 12 % of its pauses; Audible's list fits neither)."""
    ref = [(float(c.get('start') or 0), max(0.0, float(c.get('end') or 0) - float(c.get('start') or 0)), c.get('title')) for c in abs_chs or []]
    if len(ref) < 4: return None, 'too few own chapters'
    al = silence_align(ref, dur, sil) or piecewise_align(ref, dur, sil) or prop_align(ref, dur, sil) or drift_align(ref, dur, sil)
    if not al: return None, "the old chapters do not line up with the new file's pauses either"
    return build(ref, al['starts'], dur), f"the old chapters moved onto the new file's pauses ({al['hit']}/{al['total']}, chance {al['chance']:.0e})"


def realign_on_marks(abs_chs, file_chs, dur, spread=5.0, max_off=120.0, need=0.9):
    """(new list or None, reason): the book's OWN chapter list moved onto a replaced file by the NEW file's embedded marks - when nearly
    every one of them (>= 90 %, >= 8) sits at an old chapter start with the offset of its neighbours (+-5 s around the median of the 7
    marks around it - it may drift or jump; |offset| <= 2 min). For a
    file whose chapter breaks are hard cuts without a pause (2026-11-26 'Snow Crash': 71 file parts, 23-27 s after the old chapters).
    Every old chapter moves by the offset of its nearest matched mark (by position in the list)."""
    old = [float(c.get('start') or 0) for c in abs_chs or []]
    marks = [float(c.get('start') or 0) for c in (file_chs or [])[1:]]
    if len(old) < 4 or len(marks) < 8: return None, 'too few marks'
    pairs = [(min(range(len(old)), key=lambda k: abs(old[k] - m)), m) for m in marks]
    offs = [m - old[j] for j, m in pairs]
    def local(i): w = sorted(offs[max(0, i - 3):i + 4]); return w[len(w) // 2]  # the offset may drift / jump between releases
    good = {}
    for i, (j, m) in enumerate(pairs):
        if abs(offs[i] - local(i)) <= spread and abs(offs[i]) <= max_off and j not in good: good[j] = offs[i]
    if len(good) < need * len(marks) or len(good) < 8: return None, f"the new file's marks do not follow the old chapters ({len(good)}/{len(marks)})"
    med = sorted(good.values())[len(good) // 2]
    idx = sorted(good)
    def off(i): return good[min(idx, key=lambda j: abs(j - i))]
    starts = [0.0] + [old[i] + off(i) for i in range(1, len(old))]
    if any(b <= a for a, b in zip(starts, starts[1:])): return None, 'the moved chapters would overlap'
    ref = [(old[i], 0, c.get('title')) for i, c in enumerate(abs_chs)]
    return build(ref, starts, dur), f"the old chapters moved by the new file's own marks ({len(good)}/{len(marks)} at a steady offset, median {med:+.0f} s)"


LOOSE_SECONDS = 60.0  # = abs_ratings.CH_LOOSE_SECONDS (user rule 2026-11-10: a file within 60 s of Audible's list takes it as it is)


def trailing_silence(sil, dur, gap=8.0, edge=2.0):
    """F692 (B0145UL4MI 'The Force Awakens': 256 s of silence after the outro made the file +249 s - 'another recording', 0 chapters):
    seconds of silence at the END of the file - pauses reaching the end (within edge s), chained across sounds of <= gap s."""
    end, tail = dur, 0.0
    for a, b in sorted(sil or [], reverse=True):
        if b < end - (edge if end == dur else gap): break
        tail = dur - a; end = a
    return tail


def loose_chapters(abs_chs, dur, aud, sil, max_diff=LOOSE_SECONDS):
    """Last resort for a VERIFIED recording (the caller checked narrator + runtime) whose own chapters are unusable (none, one, or file
    parts hours apart) and whose pauses prove nothing (chapter breaks without long pauses - Snow Crash, Foxglove Summer, Death of Kings
    2026-11-26): a file as long as Audible's chapter list (+-max_diff s) is the same master, so Audible's chapters are taken as listed;
    each start moves onto a pause within 3 s when there is one. (new or None, reason)"""
    chs = aud[0] if aud else None
    if chs and len(core_ := [c for c in chs if float(c[1]) >= 0.5]) >= 4: chs = core_  # F338: 0-s part markers made the list 'not in order'
    if not chs or len(chs) < 4: return None, "Audible lists too few chapters"
    if len(abs_chs or []) > 1 and dur / len(abs_chs) <= 3 * 3600: return None, "the file has chapters of its own"
    diff = dur - sum(float(c[1]) for c in chs)
    if diff > max_diff and abs(diff - (tail_ := trailing_silence(sil, dur))) <= max_diff: diff -= tail_  # F692: silence padding at the end
    if abs(diff) > max_diff: return None, f"length differs from Audible's chapter list by {diff:+.0f} s"
    marks = _marks(sil or [], 0.5)
    starts, moved = [], 0
    for i, c in enumerate(chs):
        s = float(c[0])
        if i:
            j = bisect.bisect_left(marks, s - 3)
            near = [m for m in marks[j:j + 8] if abs(m - s) <= 3]
            if near: s = min(near, key=lambda m: abs(m - float(c[0]))); moved += 1
        if starts and s <= starts[-1] + 1: s = float(c[0])  # never out of order
        starts.append(s)
    if any(b <= a for a, b in zip(starts, starts[1:])): return None, "Audible's chapter list is not in order"
    return build(chs, starts, dur), (f"same recording (narrator and runtime), the file {diff:+.0f} s against Audible's chapter list: "
                                     f"Audible's chapters as listed, {moved}/{len(chs) - 1} moved onto a pause within 3 s")


def decide(abs_chs, dur, aud, sil):
    """decide_named() + F3649: every numbered chapter of Audible's list is in it (a mark that holds "Part Two" and chapter 17 had the name of the part only)."""
    new, why = decide_named(abs_chs, dur, aud, sil)
    if not new: return new, why
    new, put = __import__('missing_chapters').whole(new, aud, dur, sil); return new, why + (f"; put in: {', '.join(put[:4])}" if put else '')


def decide_named(abs_chs, dur, aud, sil):
    """decide_lists() + the file's chapter NAMES (night run 2026-12-01, F121: 'He Who Fights With Monsters 9' / 'The Hobbit' - Audible's
    list had only 'Chapter 1..N', the file's named chapters ('Chapter I - An Unexpected Party') were replaced and the names lost).
    Audible's numbered list on the pauses takes the file's names when both have the same count and the offsets between them change
    smoothly (one recording, slow drift); otherwise the named chapters are kept - unless they belong to another edition (marks past
    the file's end) or are file parts."""
    new, why = decide_lists(abs_chs, dur, aud, sil)
    if not new or len(abs_chs or []) <= 1: return new, why
    own_named = not all(RE_GENERIC.match(str(c.get('title') or '')) for c in abs_chs) and not numbered_parts(abs_chs)
    # F384 (review round 28): Audible's 'Opening Credits, Chapter 1..N, End Credits' and 'Chapter One..' lists have no names either
    # (416 + 99 cached lists were 'named' - the file's names were replaced); credits entries keep Audible's title
    if not own_named or not all(RE_GENERIC.match(str(c.get('title') or '')) or RE_CREDITS.match(str(c.get('title') or ''))
                                or RE_WORD_NUMBER.match(str(c.get('title') or '')) for c in new): return new, why
    for core in (list(range(len(new))), [i for i, c in enumerate(new) if not RE_CREDITS.match(str(c.get('title') or ''))]):
        if len(abs_chs) != len(core): continue
        d = [float(a.get('start') or 0) - float(new[i]['start']) for a, i in zip(abs_chs, core)]
        # (pre-deploy review: mark 0 sits at 0 s in both lists - its offset is no drift; judged from mark 1 on, mark 0 within the credits)
        lead_ = sum(float(c['end']) - float(c['start']) for c in new[:core[0]]) if core and core[0] > 0 else 0.0
        if abs(d[0]) <= lead_ + 120 and (len(d) < 2 or (max(abs(x) for x in d[1:]) <= 120 and all(abs(y - x) <= 10 for x, y in zip(d[1:], d[2:])))):
            nm = {i: str(a.get('title') or new[i]['title']) for a, i in zip(abs_chs, core)}
            return [dict(c, title=nm.get(i, c['title'])) for i, c in enumerate(new)], why + "; the file's own chapter names kept"
    if 'start after its end' in why or 'file parts' in why: return new, why
    if 'at a pause' in why:  # F338: own marks off the pauses - no 'kept' (it blocked the realign / replaced-file review of a swapped file)
        return None, "Audible has only numbered chapters and the file's own names do not map one to one onto them; the named chapters stay, but their marks sit at few pauses"
    return None, "Audible has only numbered chapters and the file's own names do not map one to one onto them: the named chapters are kept"


def decide_lists(abs_chs, dur, aud, sil):
    """(new chapter list or None, reason). aud = (chs, intro, outro) from Audible. Books WITHOUT usable chapters get Audible's chapters
    on the pauses. A book WITH chapters keeps them unless they do not sit at pauses (download split points) or only carry numbers -
    then Audible's (aligned) chapters are better."""
    chs = aud[0] if aud else None
    if not chs or len(chs) < 4: return None, "Audible lists too few chapters"
    if dur and len(sil or []) < max(4, dur / 1800):  # fewer than one pause per 30 min: nothing to align on (no evidence either way)
        return None, f"the file has too few measurable pauses ({len(sil or [])} in {dur / 3600:.1f} h)"
    # F214 (parallel review round 2): Audnexus lists part markers of length 0 ('Part I', 'Contents') at the next chapter's start - both
    # starts landed on one pause and the whole alignment was thrown away (21 of 3306 cached lists). Aligned without them
    core_ = [c for c in chs if float(c[1] or 0) >= 0.5]
    if len(core_) >= 4 and len(core_) < len(chs): chs = core_
    al = silence_align(chs, dur, sil) or piecewise_align(chs, dur, sil) or prop_align(chs, dur, sil) or drift_align(chs, dur, sil)
    relaxed716_ = False
    if not al:
        # F716 (user 2026-12-18, 78 books 'do not line up': Redwall / Narnia full casts, The Opal Deception 33/39 at -10.8 s, The Moon Is a
        # Harsh Mistress 28/32 at +72 s): chapters that start on music or without a long pause - one offset (intro / outro cut differently) or
        # one slow drift that puts >= 60 % of the starts on a pause far beyond chance (< 1e-12, no rival offset) pins the whole list; the
        # starts without a pause follow the same offset / drift
        al = silence_align(chs, dur, sil, need=0.6) or drift_align(chs, dur, sil, need=0.6)
        relaxed716_ = bool(al)
    if not al: return None, "Audible's chapters do not line up with the pauses of the file"
    new = build(chs, al['starts'], dur)
    seg = (', offsets ' + ' / '.join(f"{o:+.0f} s" for _, _, o in al['segments'])) if al.get('segments') else \
        (f", chapter by chapter on the longest pauses, file {1 + al['rate']:.3f} x Audible's length" if al.get('proportional') else
         f", offset {al['offset']:+.1f} s, drift {al['rate'] * 100:+.3f} %" if al.get('lines') else f", offset {al['offset']:+.1f} s")
    why = f"{al['hit']}/{al['total']} chapter starts on the file's pauses ({seg[2:]}, chance {al['chance']:.0e})" + (
        "; the other starts follow the same offset (F716)" if relaxed716_ else '')
    if len(abs_chs or []) <= 1: return new, why
    past = sum(float(c.get('start') or 0) >= dur - 1 for c in abs_chs)
    if past:  # own marks past the end of the file: a list for a longer edition, wrong long before the end (2026-11-26: 64 books)
        return new, why + f"; {past} of the file's own marks start after its end"
    if dur / len(abs_chs) > 3 * 3600 and len(new) >= 3 * len(abs_chs):  # file parts hours apart, not chapters (Reality Dysfunction 2 marks in 41 h)
        return new, why + f"; the file's own {len(abs_chs)} marks are file parts, {dur / len(abs_chs) / 3600:.0f} h apart"
    share = on_pause_share(abs_chs, sil)
    generic = all(RE_GENERIC.match(str(c.get('title') or '')) for c in abs_chs) or numbered_parts(abs_chs)
    # import 2026-11-28 (Erak's Ransom 'Erak's Ransom 001-202', The Kill Society 'The Kill Society - Part 01-08'): the book's own name with
    # a running number are the parts of the download (tracks / CDs), not chapters - their count does not fit Audible's list, which sits
    # on the file's pauses (accepted alignment above): Audible's chapters, named or 'Chapter N'
    title_parts = numbered_parts(abs_chs) and not all(RE_GENERIC.match(str(c.get('title') or '')) for c in abs_chs) \
        and abs(len(abs_chs) - len(new)) > max(1, len(new) // 10)
    parts_why = f"; the file's own {len(abs_chs)} marks are numbered download parts ('{abs_chs[0].get('title')}' ...), not its chapters"
    if share < 0.6:  # the own marks are split points, not chapters: Audible's chapters on the pauses are better
        return new, why + f"; the file's own {len(abs_chs)} marks: only {share:.0%} at a pause"
    if generic and all(RE_GENERIC.match(c['title'] or '') for c in new):
        if coarse_parts(abs_chs, len(new), dur):  # 'The Dragonet Prophecy - Part 1-8' (1 h each) vs Audible's 'Chapter 1-40'
            return new, why + f"; the file's own {len(abs_chs)} marks are file parts ({dur / len(abs_chs) / 60:.0f} min each): Audible's finer numbered list"
        if title_parts: return new, why + parts_why
        return None, "the file's own marks sit at pauses and Audible's chapters have no names either"
    if title_parts: return new, why + parts_why  # Audible's named list (fewer or more chapters than the parts)
    if generic and abs(len(abs_chs) - len(new)) <= max(1, len(new) // 10):
        # the same marks, only numbered: Audible's names on the file's OWN times (they already sit at the pauses)
        own = [float(c.get('start') or 0) for c in abs_chs]
        # audit 2026-11-28 ('Fairy Tale': 36 marks '01-36 Fairy Tale' all on pauses, Audible 36 named chapters, 34/35 aligned): one
        # Audible start without a mark must not throw the names away - all but one (or 10 %) of the starts at an own mark are enough
        near_ = sum(1 for s in al['starts'][1:] if any(abs(o - s) <= 3 for o in own))
        if near_ >= (len(al['starts']) - 1) - max(1, (len(al['starts']) - 1) // 10):  # one miss, or 10 %
            idx_ = [min(range(len(new)), key=lambda k: abs(new[k]['start'] - float(c.get('start') or 0))) for c in abs_chs]
            # review round 26 (Mavericks, The Ibarra Sanction, The Remaining: Allegiance): the file's FIRST mark holds Audible's short
            # 'Opening Credits' (15-19 s) AND chapter one (0-1564 s) - the nearest start named it 'Opening Credits', 'Chapter One' was
            # lost. A first mark whose nearest Audible chapter is that short (< 60 s) takes the name of the Audible chapter that fills
            # most of it, among those starting inside it that no other mark names (only mark 0: inner marks keep their nearest name)
            k0, end0 = idx_[0], float(abs_chs[1].get('start') or 0)
            if (new[k0]['end'] - new[k0]['start'] < 60 or RE_CREDITS.match(str(new[k0].get('title') or ''))) and idx_.count(k0) == 1:  # F385: long credits too
                fill_ = [j for j in range(k0 + 1, len(new)) if new[j]['start'] < end0 - 60 and j not in idx_]
                # (pre-deploy review: the FIRST chapter of >= 60 s, not the longest - with 2+ hidden chapters the longest named the book
                # one chapter late; a short Dedication is still skipped)
                # (2nd review: front matter - Recap, The Story So Far, Epigraph, Acknowledgments ... - is no first chapter either)
                if fill_: idx_[0] = next((j for j in fill_ if min(end0, new[j]['end']) - new[j]['start'] >= 60 and not RE_FRONT_MATTER.match(str(new[j].get('title') or '').strip())),
                                         max(fill_, key=lambda j: min(end0, new[j]['end']) - new[j]['start']))
            if len(set(idx_)) < len(idx_):
                # loop 2026-11-29 ('Steel Gods': an extra file mark 16 s into chapter 19 got 'Chapter 19' a second time, Audible's last
                # chapter had no mark and went): the marks are not one per chapter - Audible's list on the pauses instead
                return new, why + "; the file's own marks are not one per chapter: Audible's list on the pauses"
            out = [dict(c, title=new[k]['title']) for c, k in zip(abs_chs, idx_)]
            return [{'id': i, 'start': float(c.get('start') or 0), 'end': float(c.get('end') or 0), 'title': c['title']} for i, c in enumerate(out)], \
                   why + "; names only (the file's own marks are kept)"
    if generic and share < 0.85 and len(new) >= len(abs_chs):
        return new, why + f"; the file's own marks are only numbered ({share:.0%} at a pause)"
    if numbered_parts(abs_chs) and len(new) > len(abs_chs):
        # 'And Another Thing 1-9' ... (2026-11-26): parts of a merged download, cut at pauses but not at chapters - Audible's named list
        return new, why + f"; the file's own {len(abs_chs)} marks are numbered download parts"
    if generic and len(new) > len(abs_chs) and all(any(abs(float(c.get('start') or 0) - x) <= 5 for x in al['starts']) for c in abs_chs[1:]):
        # numbered marks at some of Audible's chapter starts (file parts at chapter ends, 2026-11-26 'And Another Thing' 9 of 15): Audible's
        # finer, named list keeps every own mark
        return new, why + f"; the file's own {len(abs_chs)} numbered marks sit at Audible's chapter starts: Audible's finer list with names"
    if generic and not all(RE_GENERIC.match(str(c.get('title') or '')) for c in new) and not numbered_parts(new):
        # F717 (user 2026-12-18 'die kapitel so gut wie moeglich': Poirot's Early Cases 18/18, Truman 84 marks '002' vs Audible's 26 named,
        # Life 3.0, Murtagh - same recording, Audible's starts at the own marks at -2.5 s): own marks that are only numbers lose to
        # Audible's NAMED list once it sits on the file's pauses (accepted alignment above) - the names are the better chapters
        return new, why + f"; the file's own {len(abs_chs)} marks are only numbers: Audible's named chapters on the pauses (F717)"
    return None, f"the file's own {len(abs_chs)} chapters sit at its pauses ({share:.0%}): kept"
