"""Chapter check of the library (web UI scan task 'Chapters', user 2026-11-25): every book with an ASIN is compared with Audible's
chapter list; books without usable chapters - and books whose own marks are download split points - get Audible's chapters aligned on
the file's own pauses (chapter_audio.py). Only the audio is READ; chapters are written through abs_ratings.abs_set_chapters
(journaled, undo; a test run only plans them and can be applied afterwards).

Fast path: a book whose chapters already sit at Audible's chapter starts (abs_ratings.anchor_align) is done without touching the
audio. Audible's lists are cached for 30 days, the pauses per file for good (until the file changes).

Environment like abs_ratings.py (ABS_URL, API_TOKEN, LIBRARY_IDS, DRY_RUN, RUN_ID, ONLY_ITEMS); CHAPTER_WORKERS (3) = audio analyses at
the same time."""
import json, logging, os, re, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import abs_ratings as A
import chapter_audio as CA
import chapter_ends as CE
import chapter_marks as CM
import embed_new as EN
import settle as RL
import text_chapters as TC
import track_lists as TL
from abs_series import load_full_items, expand_locks

AUD_CACHE_FILE = os.path.join(A.SCRIPT_DIR, 'cache', 'audible_chapters.json')
AUD_CACHE_DAYS = 30
# Audible chapters a file may lack without being incomplete (bonus material, credits; 2026-11-26: Witch King, Holly, Ascendant ...)
RE_EXTRA = A.RE_CHAPTER_EXTRA  # F337: defined in abs_ratings (core_runtime needs it without importing chapter_check)
WORKERS = max(1, int(os.getenv('CHAPTER_WORKERS', 3) or 3))
# audio fingerprint per book at its last chapter check (CA.file_print): a replaced file is checked against its own pauses again, also when its
# (old) chapters still match Audible's list; CHAPTER_RECHECK=true does that for every book of the run
FILES_FILE = os.path.join(A.SCRIPT_DIR, 'cache', 'chapter_files.json')
CHANGED = 'the audio file was replaced since its chapters were checked'
EMBEDDED_FILE = EN.embedded_file(A.SCRIPT_DIR)  # F633: books abs_ratings embedded (a size-only print change of these is the embed)
# F631 (user decision 2026-12-08: 'if it can assign the chapters correctly with certainty, it should always happen automatically'): every
# book with an open 'chapters' review entry gets an alignment attempt in every chapter check that includes it (the nightly follow-up of the
# scheduled scan, webui.core.chapter_auto_keys); a 'replaced_file' entry is handled as a replaced file each time (was: only in the run that
# saw the swap - afterwards the fast path called its old chapters 'ok' (marks at Audible's starts) and never read the pauses again).
# CHAPTER_AUTO_ALIGN=false switches it off
AUTO_ALIGN = os.getenv('CHAPTER_AUTO_ALIGN', 'true').lower() == 'true'
SETTLED = {}  # F631: key -> review candidates this run closed (or would close, test run): 'replaced_file' / 'no chapters'


def open_chapter_entries():
    """F631: {key: {candidate, ...}} of the OPEN 'chapters' review entries."""
    q = A.rw_json(A.REVIEW_FILE) or []
    out = {}
    for x in q if isinstance(q, list) else []:
        if isinstance(x, dict) and x.get('kind') == 'chapters' and x.get('status', 'open') == 'open' and x.get('key'):
            out.setdefault(x['key'], set()).add(str(x.get('candidate') or ''))
    return out


CM_WHY = 'the list does not fit the file'


MARKS_FILE = os.path.join(A.SCRIPT_DIR, 'cache', 'chapter_marks3391.json')  # {key: print of the file whose own marks were compared}: only for books without a list at Audible, the others have FILES_FILE
MARKS3391, YOURS3391 = {}, {}


def theirs3391(key):
    """F3391: the list is yours (written by hand, from a book page): no rule of ours moves it while it fits about as well (F3628)."""
    return 'chapters' in (YOURS3391.get(key) or {}) or str(A.chapter_source1251(key)).startswith(('manual', 'review', 'book_page'))


def marks3391(key, d, chs, dur, aud, changed):
    """F3391-F3394: the pauses decide which list fits this file. Without a list at Audible nobody else compares it: once per file."""
    if 'lock_chapters' in tags_of(d) or CA.duplicate_audio(d): return False
    if not aud and (p_ := MARKS3391.get(key)): return not EN.same_audio(p_, d) and CM.due(d, chs, dur, aud, True)
    return CM.due(d, chs, dur, aud, changed or not aud)


def own_named(chs):
    """F631: the book's own list carries chapter NAMES (not only 'Chapter N', not numbered download parts) - then a replaced file keeps
    them when they line up with its pauses."""
    return len(chs or []) >= 4 and not all(CA.RE_GENERIC.match(str(c.get('title') or '')) for c in chs) and not CA.numbered_parts(chs)


def file_own721(fch, chs0, dur, sil, numbers_ok=False, lang=None):
    """F721 (chain swaps 2026-12-19 'The God Delusion' / 'Dawn': the new m4b brought 69 / 4 named chapters, the book kept the old file's
    'Part 001 of 233' list that ran past the new file's end - and was handed back to the chain): a replaced file's OWN embedded chapter
    list is the book's list when it is named (own_named), starts at the file's start, ends at its end (±30 s) and its marks sit at the
    file's pauses (>= 60 %). numbers_ok: also a list of numbers only (then 'Chapter N') - numbers at the right places beat names at
    the wrong ones (user 2026-12-18). -> the list (start / end / title) or None."""
    f = [c for c in fch or [] if isinstance(c, dict)]
    if not f or not dur or not (own_named(f) or (numbers_ok and len(f) >= 2)): return None
    if float(f[0].get('start') or 0) > 1.0 or abs(float(f[-1].get('end') or 0) - float(dur)) > 30: return None
    if CA.on_pause_share(f, sil) < 0.6: return None
    out = [{'start': float(c.get('start') or 0), 'end': float(c.get('end') or 0), 'title': str(c.get('title') or '')} for c in f]
    out[-1]['end'] = min(out[-1]['end'], float(dur))
    if numbers_ok and not own_named(f):
        # numbers only ('001 Hoofdstuk 1', 'The Skies of Pern_01'): plain 'Chapter N' / 'Kapitel N' in the book's language
        w_ = 'Kapitel' if str(lang or '').lower().startswith(('german', 'de')) else 'Chapter'
        out = [dict(c, title=f"{w_} {i + 1}") for i, c in enumerate(out)]
    return out


def tags_of(d):
    md = (d.get('media') or {}).get('metadata') or {}
    raw = (d.get('tags') or []) + ((d.get('media') or {}).get('tags') or []) + (md.get('tags') or [])
    return expand_locks({t.strip() for t in raw if isinstance(t, str)})


FINER3136 = 10  # books per check that get their finer chapters back (each one is embedded again)


def finer_back3136(key, chs):
    """F3136: the book still has the list of Audible's we wrote last, and it was coarser than the marks it replaced -> what stands there with the rule of today, or None."""
    j = A.journal_last(key, 'chapters') or {}
    if j.get('source') not in ('audible_chapters', 'audible_chapters_audio') or not A.same_chapters(j.get('new'), chs, tol=1.0): return None
    new = CA.finer3136(j.get('old'), chs); return new if new and not A.same_chapters(new, chs, tol=4.0) else None


def classify(abs_chs, dur, aud):
    """What a book needs: ('ok', why) = its marks already sit at Audible's chapter starts / nothing to compare; ('audio', why) = only the
    file's pauses can decide."""
    chs = aud[0]
    poor = A.chapters_poor(abs_chs, dur)
    if not poor:
        an = A.anchor_align(abs_chs, chs, dur)
        if an and abs(len(abs_chs) - len(chs)) <= max(1, len(chs) // 10):
            # loop 2026-11-30 (F81): fewer own marks than Audible's STORY chapters (credits / excerpts not counted) - two chapters can sit
            # in one ('Shorefall': 49 marks, Audible 52, its Chapter 9 and 16 merged into 8 and 15): the pauses decide (decide() / F62)
            story_ = [c for c in chs if not RE_EXTRA.search(c[2] or '')]
            own_ = [c for c in abs_chs if not RE_EXTRA.search(str(c.get('title') or ''))]
            if len(own_) < len(story_):
                return 'audio', f"{len(own_)} own chapters, Audible {len(story_)} story chapters: marks at Audible's starts, some missing"
            return 'ok', f"the file's chapters sit at Audible's chapter starts ({an[1]}/{an[2]})"
        if len(chs) < 4: return 'ok', 'Audible lists (almost) no chapters'
        return 'audio', f"{len(abs_chs)} own chapters, Audible {len(chs)}, marks not at Audible's starts"
    return 'audio', poor


def close_tail(chs, dur, aud=None, min_gap=5.0):
    """loop 2026-11-30 (F75): the last chapter ends before the file does (Threshold, Unbound 5: a run of 2026-11-26 dropped 'End Credits',
    the last 6 min sat in no chapter): Audible's one extra last chapter is added when its length fits the gap (+-15 s). No start moves.
    Any other tail stays as it is (user 2026-11-29: audio after the end credits can be a preview of the next book - Heaven's River,
    American Gods: the file runs 15-25 min past Audible's list). Gaps beyond max(5 min, 3 %) are chapters_poor's case. New list or None."""
    if not chs or not dur: return None
    a = ((aud or [None])[0]) or []
    # loop 2026-11-30 (F76): a last chapter of length 0 ('The Last Druid': 'End Credits' 54305.9-54305.9, 34 s after it; Demon in White
    # 'Outro - Ending Credits') gets the rest of the file when Audible's last chapter (the same name, or both credits) is that long (+-15 s).
    # Other chapters of length 0 stay: they are part markers ('Part 17', 'Fünftes Buch' - user 2026-11-29)
    lz = chs[-1]
    nm_ = lambda x: str(x or '').strip().lower()
    if a and float(lz.get('end') or 0) - float(lz.get('start') or 0) < 0.001 \
            and (nm_(lz.get('title')) == nm_(a[-1][2]) or ('credit' in nm_(lz.get('title')) and 'credit' in nm_(a[-1][2]))) \
            and 0.5 <= float(dur) - float(lz.get('start') or 0) and abs(float(dur) - float(lz.get('start') or 0) - float(a[-1][1])) <= 15:
        return [dict(c) for c in chs[:-1]] + [dict(lz, end=float(dur))]
    end = max(float(c.get('end') or 0) for c in chs)
    gap = float(dur) - end
    if gap < min_gap or gap > max(300, 0.03 * float(dur)) or float(chs[-1].get('end') or 0) < end: return None
    out = [dict(c) for c in chs]
    if a and len(a) >= 2 and len(a) == len(chs) + 1 and str(a[-1][2] or '').strip():
        l_last, l_prev = float(a[-1][1]), float(a[-2][1])
        own_prev = end - float(chs[-1].get('start') or 0)
        # our last chapter + the gap = Audible's last two chapters (the run of 2026-11-26 also cut Threshold's 'Chapter 80' 348 s short)
        if abs(own_prev + gap - (l_prev + l_last)) <= 15 and l_last <= gap + 15:
            cut_ = max(end, float(dur) - l_last)
            out[-1]['end'] = cut_
            out.append({'id': len(out), 'start': cut_, 'end': float(dur), 'title': str(a[-1][2]).strip()})
            return out
    return None

def fix_tail(d, key, title, chs, dur, aud, pre, st):
    """close_tail written (journaled as chapter_check); True when written / planned."""
    tl = close_tail(chs, dur, aud)
    if not tl or not A.abs_set_chapters(d['id'], key, title, tl, chs, 'chapter_check'): return False
    st['written'] += 1
    how = (f"Audible's last chapter '{tl[-1]['title']}' added" if len(tl) > len(chs) else f"'{tl[-1]['title']}' had length 0")
    how += f", the {dur - max(float(c.get('end') or 0) for c in chs):.0f} s at the file's end are in it now"
    logging.info(f"{pre}: 📑 {'would fix' if A.DRY_RUN else 'fixed'} the chapter list ({how})")
    return True

def parts_out_of_order(chs, aud):
    """loop 2026-11-30 (F83): the chapters are the merged files of a part-numbered release ('The Demon Wars Saga [05] Ascendance [01-01]',
    [02-01], [01-02] ...) in another order than their numbers, and Audible's chapter lengths fit the SORTED order clearly better: the audio
    itself plays its parts in the wrong order (all 7 DemonWars dramatized books). Returns (fit_now, fit_sorted, n) or None."""
    segs = [(tuple(map(int, m.groups())), float(c.get('end') or 0) - float(c.get('start') or 0))
            for c in chs or [] for m in [re.search(r'\[(\d+)-(\d+)\]', str(c.get('title') or ''))] if m]
    if len(segs) < 3 or len(segs) < 0.8 * len(chs or []) or [k for k, _ in segs] == sorted(k for k, _ in segs): return None
    al = [float(c[1]) for c in ((aud or [None])[0] or []) if not RE_EXTRA.search(c[2] or '')]
    if len(al) < len(segs) - 1: return None
    fit = lambda seq: sum(1 for x, y in zip(seq, al) if abs(x - y) <= 40)
    now, srt = fit([l for _, l in segs]), fit([l for _, l in sorted(segs)])
    return (now, srt, len(segs)) if srt >= 0.7 * len(segs) and now <= 0.4 * len(segs) else None

def core_len(aud):
    """F294 (parallel review round 6): Audible's length WITHOUT extra chapters (a preview of another book, end credits) - 'Servant of the
    Shard' (30 min preview) and 'Legends & Lattes' (57 min credits) were 'incomplete' orders for complete files that could never clear."""
    return sum(float(c[1]) for c in (aud[0] if aud else None) or [] if not RE_EXTRA.search(c[2] or ''))


def clear_ok(key, dur, aud):
    """The chapters fit: the book's redownload entry goes - 'incomplete' only when the file is as long as Audible's edition too (5 min,
    loop 2026-11-29: a chapter check would have dropped the chain's download order for 10 files 25-150 min short with fitting chapters)."""
    full = bool(aud and aud[0] and dur and core_len(aud) - dur <= 300)  # F294
    A.redownload_clear(key, None if full else {'chapters'})


def complete(key, dur, aud):
    """The file is as long as Audible's edition (at most 5 min shorter, the limit of abs_ratings' 'incomplete' check): an open 'incomplete'
    entry of the review list is obsolete (2026-11-26: books whose file the chain replaced stayed on the list - and in review.json for the chain)."""
    if aud and aud[0] and dur and core_len(aud) - dur <= 300: A.review_sweep(key, {'incomplete'})  # F294


def chapters_present(key, n):
    """F478 (round 39, The Martian): a book that HAS chapters now (written here or by hand) - its 'no chapters' / 'a single chapter' entry
    is obsolete (export_review kept sending it to the chain as a download order). 'replaced_file' is not touched (F122)."""
    if (n or 0) > 1: SETTLED.setdefault(key, set()).update({'no chapters', 'a single chapter'})  # F631 summary (test run: would close)
    if A.DRY_RUN or (n or 0) <= 1: return
    with A.IO_LOCK:
        q = A.rw_json(A.REVIEW_FILE) or []
        hit = [x for x in q if isinstance(x, dict) and x.get('key') == key and x.get('kind') == 'chapters'
               and x.get('candidate') in ('no chapters', 'a single chapter') and x.get('status', 'open') == 'open']
        for x in hit: x['status'], x['obsolete_run'] = 'obsolete', A.RUN_ID
        if hit: A.rw_json(A.REVIEW_FILE, q)


def settled(key):
    """The chapters fit the file (again): an open 'replaced_file' review entry is obsolete (2026-11-26 'Forever Peace': the chain put the old
    file back - the entry stayed). Only that entry: other chapter entries are abs_ratings' own."""
    SETTLED.setdefault(key, set()).add('replaced_file')  # F631 summary (test run: would close)
    if A.DRY_RUN: return
    with A.IO_LOCK:
        q = A.rw_json(A.REVIEW_FILE) or []
        hit = [x for x in q if isinstance(x, dict) and x.get('key') == key and x.get('kind') == 'chapters' and x.get('candidate') == 'replaced_file'
               and x.get('status', 'open') == 'open']
        for x in hit: x['status'], x['obsolete_run'] = 'obsolete', A.RUN_ID
        if hit:
            A.rw_json(A.REVIEW_FILE, q); logging.info("      -> 🧹 the chapters fit the file again (removed from the review list)")


def past_settled1140(key, only=None):
    """F1140: the chapters end with the file now, or another file came (only = the candidate that still holds): the 'past the end' entries go."""
    SETTLED.setdefault(key, set()).add(RL.PAST_END)
    if A.DRY_RUN: return
    with A.IO_LOCK:
        q = A.rw_json(A.REVIEW_FILE) or []
        hit = [x for x in q if isinstance(x, dict) and x.get('key') == key and x.get('kind') == 'chapters' and str(x.get('candidate') or '').startswith(RL.PAST_END)
               and x.get('candidate') != only and x.get('status', 'open') == 'open']
        for x in hit: x['status'], x['obsolete_run'] = 'obsolete', A.RUN_ID
        if hit: A.rw_json(A.REVIEW_FILE, q)


def proved1140(key, dur):
    """The chain has read the whole text of the book in this very file (F1120): its length is the book's, whatever Audible's edition has."""
    st_ = (A.rw_json(A.REDOWNLOAD_STATUS_FILE, track=False) or {}).get(key)
    return any(isinstance(x, dict) and x.get('key') == key and RL.proven_complete(x, dur, st_, [x.get('proved')]) for x in A.rw_json(A.REVIEW_FILE) or [])


def cut_end1140(chs, dur, sil):
    """The own marks sit at the file's pauses, all start inside it, only the last one ends after it: it ends with the file. None = no such case."""
    if len(chs or []) < 4 or CA.on_pause_share(chs, sil) < 0.6 or any(float(c.get('start') or 0) >= dur - 1 for c in chs): return None
    return [dict(c, end=min(float(c.get('end') or 0), dur)) for c in chs]


def past_list1140(d, chs0, dur, sil):
    """F1140: chapters that run past the end of their file, without a list of Audible's: (new list or None, reason). Only what the file's pauses prove: the
    file's own named list (F721), the book's list moved onto the pauses (as strict as Audible's; 'Heir of Fire': 64 % at the pauses as it is, 69 of 70 moved), or
    the list as it is with its last chapter cut."""
    afs = (d.get('media') or {}).get('audioFiles') or []
    if len(afs) == 1 and (own := file_own721(afs[0].get('chapters'), chs0, dur, sil)): return own, f"the file's own {len(own)} named chapters, on its pauses"
    new, why = CA.realign_own(chs0, dur, sil)
    if not new and (cut := cut_end1140(chs0, dur, sil)): return cut, "they sit at the file's pauses, only the last one ended after it: cut there"
    return new, why


def past_decide1140(d, key, title, chs0, dur, ordered=False):
    """F1140 ('Wolves of the Calla': 29 chapters up to 94,837 s on a file of 92,884 s): nothing could be written. A standing order for another file is a decision
    (the chain goes on looking), unless the chain has proved this very file complete; else the book stands on the review list. The entry carries the time of the file, so
    an old 'discarded' about the file before it (review_decisions.json hides it, also from add_review) counts for that file only."""
    if (ordered or key in (A.rw_json(A.REDOWNLOAD_FILE) or {})) and not proved1140(key, dur): return
    cand = CE.cand1140(CA.file_print(d))
    if 'replaced_file' in open_chapter_entries().get(key, ()) and not decided1140(key, 'replaced_file'): return  # asked already
    over = round(max(float(c.get('end') or 0) for c in chs0) - dur)
    logging.info(f"{title}: ⚠️ its chapters run {over} s past the end of the file and nothing fits it for certain - review list (F1140)")
    past_settled1140(key, only=cand)
    A.add_review(key, title, 'chapters', cand, f"the {len(chs0)} chapters run {over} s past the end of the audio file, they were made for another one - neither Audible's list nor the file's own marks fit its pauses for certain")


def decided1140(key, cand): return f"chapters|{key}|{cand}" in (A.rw_json(os.path.join(A.SCRIPT_DIR, 'review_decisions.json'), track=False) or {})


def loose(d, chs0, dur, aud, sil, key):
    """CA.loose_chapters for a recording verified like abs_ratings verifies a cover (narrator + runtime +-2 min, abs_ratings.same_recording);
    the Audible product is only asked when the length already fits (a handful of books). (new, why) or None."""
    if abs(dur - sum(float(c[1]) for c in aud[0])) > CA.LOOSE_SECONDS: return None
    if len(chs0 or []) > 1 and dur / len(chs0) <= 3 * 3600: return None
    md = (d.get('media') or {}).get('metadata') or {}
    dom = ((A.rw_json(A.RESULTS_FILE) or {}).get(key) or {}).get('domain') or 'www.audible.com'
    p = A.get_audible_api(md.get('asin'), dom)
    if not isinstance(p, dict) or not A.same_recording(dur, md.get('narrators') or [], p):
        logging.info(f"   {md.get('title')}: the file is as long as Audible's chapter list, but the recording is not verified (narrator/runtime)")
        return None
    new, why = CA.loose_chapters(chs0, dur, aud, sil)
    return (new, why) if new else None


SECOND3620 = []


def second3620():
    """F3620 (owner 2027-01-01: done today, not in the night after next): the books whose better list the sweep has just found are written in this run. No audio is read for it, their pauses are known. Once."""
    keys = sorted(__import__('chapter_verdict').FIXED3620)
    if not keys or SECOND3620 or A.DRY_RUN: return
    was = os.environ.get('ONLY_ITEMS'); SECOND3620.append(1); logging.info(f"Second pass: {len(keys)} books get the list that fits their pauses")
    try: os.environ['ONLY_ITEMS'] = ','.join(keys); main()
    finally:
        SECOND3620.clear(); os.environ.pop('ONLY_ITEMS', None)
        if was is not None: os.environ['ONLY_ITEMS'] = was


def main():
    if not SECOND3620: A.setup_logging()
    A.bind3386()  # F3386
    A.LAST_WRITTEN.update(A.rw_json(A.LAST_WRITTEN_FILE) or {})
    t0 = time.time()
    logging.info('=' * 60)
    logging.info(f"Chapter check {A.RUN_ID}{' (test run - nothing is written)' if A.DRY_RUN else ''}")
    if not CA.available():
        logging.error("ffmpeg is missing in this container - the chapter check needs it"); return 2
    if not A.ABS_URL or not A.API_TOKEN or not A.LIBRARY_IDS:
        logging.error("ABS_URL, API_TOKEN or LIBRARY_IDS missing"); return 2
    results = A.rw_json(A.RESULTS_FILE) or {}
    cache = A.rw_json(AUD_CACHE_FILE) or {}
    only = {k for k in (os.getenv('ONLY_ITEMS') or '').split(',') if k}
    books, whole_ = [], True
    for lib in A.LIBRARY_IDS:
        try: items = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items").json()['results']
        except Exception as e: whole_ = False; logging.error(f"Library {lib} not loaded: {e}"); continue
        for m_ in ((it.get('media') or {}).get('metadata') or {} for it in items if isinstance(it, dict)):  # F1251: the narrators' languages as in the scan (note_listing_item), else both decide differently
            for n_ in {A.name_key(x) for x in str(m_.get('narratorName') or '').split(', ') if x.strip()} if m_.get('language') else ():
                c_ = A.NARR_LANG801.setdefault(n_, {}); l_ = A.map_language(m_['language']); c_[l_] = c_.get(l_, 0) + 1
        if only: items = [it for it in items if f"{lib}_{it['id']}" in only]
        for it, d, err in load_full_items(A.abs_session, A.ABS_URL, items):
            if isinstance(d, dict): books.append((lib, d))
    if not whole_: A.NARR_LANG801.clear()  # a reader's other language may stand in the missing library
    logging.info(f"{len(books)} books loaded")
    CV_ = __import__('chapter_verdict'); ordered = set()  # keys handed to the chain in this run (a test run writes no order)
    short_, fresh = set(), set()  # F1340: noted as too short / the file is new or changed since its last check
    def flag(key, d, kind, reason, pre, **kw):
        if kind == 'chapters' and CV_.stock3640() and CV_.ORDER3640 not in reason:  # F3640: one place decides whether another file can help
            e_ = CV_.verdict(A, key, d, (cache.get(str(((d.get('media') or {}).get('metadata') or {}).get('asin') or '')) or {}).get('aud'), before=CV_.load(A).get(key))
            if not CV_.wanted3640(e_): A.redownload_clear(key, {'chapters'}, verdict=True); logging.info(f"{pre}: ℹ️ {reason}, but no other file is wanted: {e_['v']}, {e_['why']}"); return
        ordered.add(key)
        logging.info(f"{pre}: 🔁 {'would be handed' if A.DRY_RUN else 'handed'} to the audiobook chain for a redownload ({kind}: {reason})")
        A.redownload_flag(key, d, kind, reason, **kw)

    def fits(key, d, dur, aud, pre, chs=None):
        """F1340: the book's own chapters (chs) are right on this file now - its order goes (clear_ok) and, when the file is really shorter than Audible's edition of this
        recording, one for a complete file comes ('Transcendence': 38 of 45 chapters set, 3 h missing, and the check called it settled)."""
        clear_ok(key, dur, aud); complete(key, dur, aud); return short(key, d, dur, aud, pre, chs)
    def short(key, d, dur, aud, pre, chs=None):
        """Noted, not ordered: the next runs give the order when ABS still measures this length (abs_ratings.shrunk_files1340)."""
        miss = A.missing1340(dur, core_len(aud))
        if not miss or key in ordered or not A.same_edition1340(key, d, (srcs.get(key) or {}).get('aud'), results.get(key) or {}) or A.order_open1340(key, dur, miss): return key in short_
        if A.pace1340(chs, aud, dur, core_len(aud), (d.get('media') or {}).get('chapters')): logging.info(f"{pre}: ℹ️ the file plays faster than Audible's edition, nothing is missing (F1340)"); return False
        if key not in short_ and A.note_short1340(key, d, miss, f"the file is about {miss} min shorter than Audible's edition of this recording", old=key not in fresh): short_.add(key)
        return key in short_
    def lacks(key, d, dur, aud, miss, why, pre):
        """F1360: the 'incomplete' order for unusable chapters or for Audible's last chapters: at the second reading of the length as well, an order that stands is renewed.
        False = none (you discarded the shortage, or the chain has read the whole text in this file)."""
        r = A.short_order1360(key, d, miss, why, core_len(aud), old=key not in fresh)
        if r == 'ordered': ordered.add(key); st['redownload'] += 1
        elif r: short_.add(key)
        logging.info(f"{pre}: " + (f"🔁 the redownload order {'would be' if A.DRY_RUN else 'is'} renewed (incomplete: {why})" if r == 'ordered' else f"⏳ {why}: ordered when a later run reads the same length (F1360)" if r else
                                   f"ℹ️ {why}, but you discarded that or the whole text was read in this file: no order"))
        return bool(r)

    st = {'redownload': 0, 'checked': 0, 'no_asin': 0, 'locked': 0, 'no_audible': 0, 'ok': 0, 'written': 0, 'kept': 0, 'not_aligned': 0, 'unreadable': 0}
    todo, past = [], set()  # past (F1140): books whose chapters run past the end of the file
    prints, seen = A.rw_json(FILES_FILE) or {}, {}
    embedded = EN.load(EMBEDDED_FILE)  # F633
    for m_, f_ in ((MARKS3391, MARKS_FILE), (YOURS3391, A.MANUAL_FIELDS_FILE)): m_.clear(); m_.update(A.rw_json(f_, track=False) or {})  # F3391
    replaced = set()  # keys of this run whose audio file changed
    srcs = A.rw_json(A.SOURCE_STATE_FILE, track=False) or {}; A.FILLED_NARR.update(A.rw_json(A.FILLED_NARR_FILE, track=False) or [])  # F1251: the proof of the language
    def names(key, d, title, chs0):
        """F1251 / F1252: the chapters stay, names without any information become 'Chapter N' / 'Part N'."""
        if not chs0 or key in A.CH_WRITTEN1251 or 'lock_chapters' in tags_of(d) or CA.duplicate_audio(d) or EN.past_end(d): return
        if A.clean_chapters1251(d['id'], key, title, chs0) is not chs0: st['names'] = st.get('names', 0) + 1; logging.info(f"{title}: 🏷️ chapter names only (F1251)")
    force = os.getenv('CHAPTER_RECHECK', '').lower() == 'true'
    open_ch = open_chapter_entries() if AUTO_ALIGN else {}  # F631
    auto = set()  # F631: keys with an open chapter entry that this run compared
    verdicts_ = __import__('chapter_verdict').load(A)  # F3614
    refine_ = A.refine_load712()  # F712: books with Audible's list as listed (a few seconds off) - laid on the file's pauses here
    SETTLED.clear()
    tfiles = TC.load(A.SCRIPT_DIR)  # F1150: marks the chain found with the text of the e-book
    tst, tkeys = (A.rw_json(os.path.join(A.SCRIPT_DIR, TC.STATE)) or {}) if tfiles else {}, {}
    for n_, e_ in tfiles.items():
        if e_.get('bad') and (tst.get(n_) or {}).get('f') != e_['f']: logging.info(f"Chapters from the text: {n_} refused - {e_['bad']}"); tst[n_] = {'f': e_['f'], 'v': 'refused', 'why': e_['bad'], 'ts': int(time.time())}
    if tfiles:
        who_ = {f"{l_}_{d_['id']}": d_ for l_, d_ in books}
        for k_, n_ in TC.assign(tfiles, [(k_, d_.get('path'), ((d_.get('media') or {}).get('metadata') or {}).get('asin')) for k_, d_ in who_.items()]).items():
            if TC.lists3624(who_[k_]) and TC.due(tst, n_, tfiles[n_]['f'], CA.file_print(who_[k_])): tkeys[k_] = n_
    def tdone(key, d, title, v, why, chs=None):
        """F1150: one line and the decision; the file is not looked at again until it or the audio changes."""
        n_ = tkeys.pop(key, None)
        if not n_: return
        st['text'] = st.get('text', 0) + (v == 'taken')
        logging.info(f"{title}: 📖 chapters from the text of the e-book ({n_}) {('would be taken' if A.DRY_RUN else 'taken') if v == 'taken' else 'refused'}: {why}")
        old_ = tst.get(n_) or {}
        if v != 'taken' and old_.get('v') == 'taken' and EN.same_audio(old_.get('p'), d): tst[n_] = {**old_, 'f': tfiles[n_]['f']}; return  # F3625: the list taken before stays protected
        tst[n_] = {'f': tfiles[n_]['f'], 'p': CA.file_print(d), 'v': v, 'why': str(why)[:300], 'ts': int(time.time()), 'key': key, **({'m': TC.mark3625(chs)} if v == 'taken' and chs else {})}
    logging.info(f"Audio reads: {'allowed now (AUDIO_READ_ANYTIME - this run only)' if CA.AUDIO_ANYTIME else ('files on the cache disk and cached pauses only (outside 02:00-04:00)' if CA.cache_only() else 'allowed (02:00-04:00 window)')}"
                 + (f"; {len(open_ch)} book(s) with an open chapter review entry get an alignment attempt (F631)" if open_ch else ''))
    for n_, (lib, d) in enumerate(books, 1):
        if n_ % 250 == 0:
            logging.info(f"   {n_}/{len(books)} books compared with Audible's chapter list"); A.rw_json(AUD_CACHE_FILE, cache)  # progress + cache kept
        try:  # code loop 2026-11-30 (F101): one book (a broken Audnexus answer ...) must never stop the check of all others - so far only
            # the audio step had this guard; the comparison step stopped the whole run
            key, md, media = f"{lib}_{d['id']}", (d.get('media') or {}).get('metadata') or {}, d.get('media') or {}
            asin, dur, chs0 = md.get('asin'), float(media.get('duration') or 0), media.get('chapters') or []
            title = md.get('title') or '?'
            fp = CA.file_print(d); A.chapter_book1251(key, d, (srcs.get(key) or {}).get('aud'))  # F1251
            changed = force or bool(fp and prints.get(key) and not EN.same_audio(prints[key], d))
            over_ = EN.past_end(d) and 'lock_chapters' not in tags_of(d)
            if not over_ and any(c.startswith(RL.PAST_END) for c in open_ch.get(key, ())):  # F3384: only what lay behind the end went, whose list it is stays open for this file
                past_settled1140(key, only=CE.cand1140(fp) if A.chapter_source1251(key) == CE.SOURCE else None)
            if over_ and dur and not asin:  # F1140: nobody else looks at it; no print is stored (F538)
                past.add(key); st['checked'] += 1; todo.append((key, d, title, chs0, dur, None, 'no ASIN; ' + A.chapters_poor(chs0, dur))); continue
            if not asin and dur and key in tkeys and 'lock_chapters' not in tags_of(d) and not CA.duplicate_audio(d):  # F1150
                st['checked'] += 1; todo.append((key, d, title, chs0, dur, None, 'no ASIN')); continue
            if not asin and dur and marks3391(key, d, chs0, dur, None, changed): st['checked'] += 1; todo.append((key, d, title, chs0, dur, None, 'no ASIN; ' + CM_WHY)); continue
            if not asin and dur and fp: MARKS3391[key] = fp  # F3391: looked at, the web UI sends it again when the file is another one
            if not asin or not dur: st['no_asin'] += 1; names(key, d, title, chs0); continue  # F538: no print - with an ASIN later, a file swapped meanwhile is still 'changed'
            if 'lock_chapters' in tags_of(d):
                # F538 (round 74): a locked book keeps the print of its current file - the check never acts on it, so a missing print would make
                # quick mode start a chapter run for it again and again (and F503 hold its embed for good); the user's chapters are the decision
                if fp: seen[key] = fp
                if key in tkeys: logging.info(f"{title}: 📖 chapters from the text of the e-book refused: the chapters are locked")  # not noted: decided when the lock is gone
                st['locked'] += 1; continue
            if (dup_ := CA.duplicate_audio(d)):
                # F168: ABS counts a file twice (doubled duration) - no chapter decision and no redownload on that; review list
                logging.info(f"{title}: ⚠️ ABS lists the same audio file twice ({', '.join(dup_)}) - not checked, review list")
                if not A.DRY_RUN: A.add_review(key, title, 'duplicate_file', ', '.join(dup_), "ABS lists the same audio file twice (doubled length) - "
                                               "a known ABS scan glitch after a folder move; the file itself is fine")
                st['dup'] = st.get('dup', 0) + 1; continue  # F538: no print for a doubled listing (its duration is not the file's)
            # F538 (round 74): the print is stored only for books really checked (was before the no-ASIN / lock / duplicate skips: a file swapped
            # while the book had no ASIN or a doubled listing was never checked as replaced). Stored at the end of a real run: once, not every check
            if fp: seen[key] = fp
            st['checked'] += 1
            if prints.get(key) and not EN.same_audio(prints[key], d) or time.time() - float(d.get('addedAt') or 0) / 1000 < 14 * 86400: fresh.add(key)
            if A.order_shrunk1340(key, d, srcs, results.get(key) or {}): short_.add(key)  # F1340: ABS measured less than the file claimed before; no audio is needed for that
            if over_: past.add(key); replaced.add(key)  # F1140: whatever the print says, the chapters are another file's
            elif changed and not force and EN.embed_only_change(key, prints.get(key), fp, embedded):
                # F633 (2026-12-08): ABS's embed changed only the size - the same recording; its chapters are never moved for that (165 books
                # had them shifted by seconds up to 25 min). An open chapter entry still gets its F631 attempt as an unchanged book
                changed = False
                if key not in open_ch:
                    st['kept'] += 1; logging.info(f"{title}: ℹ️ same recording (only the embedded tags changed): chapters kept"); names(key, d, title, chs0); continue
            c = cache.get(asin)
            if not c or (time.time() - c.get('ts', 0)) > AUD_CACHE_DAYS * 86400:
                dom = (results.get(key) or {}).get('domain') or 'www.audible.com'
                aud = A.audible_chapters(asin, dom)
                # F181 (parallel review 2026-12-02): no list (or an Audnexus error / rate limit) was cached for 30 days - asked again after 1 day
                c = cache[asin] = {'ts': int(time.time()) if aud else int(time.time() - (AUD_CACHE_DAYS - 1) * 86400), 'aud': aud}
            aud = c.get('aud')
            if not aud or not aud[0]:
                st['no_audible'] += 1
                if over_: todo.append((key, d, title, chs0, dur, None, 'no list at Audible; ' + A.chapters_poor(chs0, dur))); continue  # F1140
                if key in tkeys: todo.append((key, d, title, chs0, dur, None, 'no list at Audible')); continue  # F1150
                if marks3391(key, d, chs0, dur, None, changed): todo.append((key, d, title, chs0, dur, None, 'no list at Audible; ' + CM_WHY)); continue
                if changed: seen.pop(key, None)  # F180: a replaced file that was not checked keeps its old print (checked again)
                names(key, d, title, chs0); continue
            if (po := parts_out_of_order(chs0, aud)):
                # F83: no chapter list can fix audio whose parts play in the wrong order - the chain gets a new copy
                st['redownload'] += 1
                flag(key, d, 'chapters', f"the file plays its parts in the wrong order (chapters = merged part files out of order; Audible's "
                     f"lengths fit the sorted order {po[1]}/{po[2]}, the current one {po[0]}/{po[2]})", f"{title} [{len(chs0)} chapters]")
                continue
            if key not in tkeys and (not changed or force) and not over_ and key not in replaced and TC.kept3624(A.SCRIPT_DIR, key, d, chs0):  # F3624
                st['kept'] += 1; logging.info(f"{title}: ℹ️ its chapters are those from the text of the e-book, proven on this file: kept"); A.refine_update712(drop=[key]); settled(key); chapters_present(key, len(chs0)); names(key, d, title, chs0); continue
            if not changed and key not in replaced and (b3136_ := finer_back3136(key, chs0)) and st.get('finer', 0) < FINER3136:  # F3136
                w_ = A.abs_set_chapters(d['id'], key, title, b3136_, chs0, 'chapters_finer3136')
                if w_: st['finer'] = st.get('finer', 0) + 1; logging.info(f"{title}: 📑 {'would get' if A.DRY_RUN else 'got'} the finer chapters back: {len(chs0)} -> {len(b3136_)}"); continue
            what, why = classify(chs0, dur, aud)
            # F536 (round 74): a file only re-tagged (embed, m4b conversion) has another size but the same length - 'replaced' (realign of
            # the old chapters, 'replaced_file' review entry) only when the old chapters did fit before (marks at Audible's starts) or the
            # length in the print moved > 2 s (a chain swap). Old chapters that never fit the pauses on a re-tagged file ('The Book of Three':
            # 14 % in the 11-29/11-30 logs too) are checked like an unchanged book
            fit0 = what == 'ok' or "marks at Audible's starts, some missing" in why
            p0_, p1_ = str(prints.get(key) or '').split('|'), str(fp or '').split('|')
            try: dmv = len(p0_) > 1 and len(p1_) > 1 and abs(float(p0_[1]) - float(p1_[1])) > 2
            except ValueError: dmv = False
            if what == 'ok' and changed: what, why = 'audio', f"{CHANGED} ({why})"
            new_order_ = changed and p0_[:2] == p1_[:2] and len(p0_) > 2 and len(p1_) > 2 and p0_[2] != p1_[2]  # F1140: written anew at the same size and length, not by the embed
            if changed and (fit0 or dmv): replaced.add(key)
            if new_order_: replaced.add(key)
            if 'replaced_file' in open_ch.get(key, ()):
                # F631: the entry's file is still the replaced one - its old chapters are laid on its pauses in every check (King of Duels,
                # the Redwall books: compared once at the swap, then 'ok' by the fast path for good)
                replaced.add(key)
                if what == 'ok': what, why = 'audio', f"open review entry: {CHANGED} ({why})"
            if key in open_ch: auto.add(key)
            if what == 'ok' and marks3391(key, d, chs0, dur, aud, changed): what, why = 'audio', f'{CM_WHY} ({why})'
            if what == 'ok' and key in refine_:
                what, why = 'audio', f"Audible's chapters as listed ({str((refine_[key] or {}).get('why') or '')[:70]}): laid on the file's pauses (F712)"
            if what == 'ok' and key in tkeys: what, why = 'audio', f'chapters from the text of the e-book wait ({why})'  # F3621
            if what == 'ok':  # (a file without Audible's bonus excerpt / end credits is no redownload: Witch King, Holly ... 2026-11-26)
                if fix_tail(d, key, title, chs0, dur, aud, f"{title} [{len(chs0)} chapters, {why}]", st): st['ok'] -= 1  # (counted as written)
                # night 2026-12-01 (F122): no settled() here - 'marks at Audible's starts' says nothing about the REPLACED file's audio. The
                # night run closed 15 'replaced_file' entries this way (the chain dropped their jobs at 02:25), the audio recheck reopened
                # them at 02:56 (old chapters at 7-30 % of the new file's pauses). Only an audio check closes that entry
                tdone(key, d, title, 'refused', f"the book's chapters are fine as they are: {why}")  # F1150
                st['ok'] += 1; fits(key, d, dur, aud, f"{title} [{len(chs0)} chapters, {why}]", chs0); chapters_present(key, len(chs0)); names(key, d, title, chs0); continue
            todo.append((key, d, title, chs0, dur, aud, why))
        except Exception:
            seen.pop(f"{lib}_{d.get('id')}", None)  # F180
            st['failed'] = st.get('failed', 0) + 1
            logging.exception(f"   {(((d.get('media') or {}).get('metadata') or {}).get('title') or d.get('id'))}: chapter comparison failed")
    A.rw_json(AUD_CACHE_FILE, cache)
    logging.info(f"{st['ok']} books already have Audible's chapters; {len(todo)} are checked against their audio ({WORKERS} at a time)")
    if os.getenv('CHAPTER_CHECK_PLAN_ONLY', '').lower() == 'true':  # count only (no audio is read)
        from collections import Counter
        for why, n_ in Counter(re.sub(r'\d+', 'N', w) for *_, w in todo).most_common(): logging.info(f"   {n_:5} {why}")
        return 0

    texts = {}  # F1150: key -> (list or None, reason)
    def from_text(job, sil):
        key, d, title, chs0, dur, aud, _ = job
        if key not in tkeys: return
        try: texts[key] = TC.judge(tfiles[tkeys[key]]['d'], d, dur, chs0, sil, aud, last=lambda: A.journal_last(key, 'chapters'))
        except Exception: tkeys.pop(key, None); logging.exception(f"   {title}: chapters from the text not checked, next time again")

    def work(job):
        key, d, title, chs0, dur, aud, why0 = job
        try:
            sil = CA.book_silences(d, A.SILENCE_CACHE_DIR)
            if sil is None: return job, None, None, 'the audio cannot be read here'
            if key in tkeys:  # F3621: a list from the text of the e-book that is made for this file and judged sound goes before Audible's on the pauses
                from_text(job, sil)
                if (texts.get(key) or (None,))[0]: return job, sil, None, 'the chapters from the text of the e-book'
                if key not in replaced and TC.kept3624(A.SCRIPT_DIR, key, d, chs0): return job, sil, None, 'its chapters are those from the text of the e-book, proven on this file: kept'  # F3625: the new list was refused, the one taken before stays
            if TL.WHY in str(TC.kept3624(A.SCRIPT_DIR, key, d, chs0)): return job, sil, None, 'its chapters are those of the e-book, no tracks: kept'  # F3629: also when everything is checked again (kept3624 asks itself whether it is the same audio)
            if CA.played3618(d): return job, sil, None, CA.PLAYED3618  # F3618
            if (r_ := CM.decide(d, chs0, dur, aud, sil, title, ((d.get('media') or {}).get('metadata') or {}).get('language')))[0] and (not theirs3391(key) or TC.outdone3628(chs0, r_[0], dur, sil)):  # F3391: before Audible's list; F3628
                ruled.add(key); return job, sil, A.chapter_names1251(key, r_[0]), r_[1]
            if aud is None:
                new, why = past_list1140(d, chs0, dur, sil) if key in past else (None, 'no list of Audible to compare with')  # F1140
                return job, sil, new, why
            raw = A.chapter_raw1252(key, chs0)  # F1252: 'Part 1 - 26' were the file's parts, that counts here
            new, why = CA.decide(raw, dur, aud, sil)
            if not new and ('do not line up' in why or 'too few measurable pauses' in why) and (lc := loose(d, raw, dur, aud, sil, key)):
                new, why = lc  # 2026-11-26: same master without telling pauses - Audible's chapters as listed (verified recording only)
            if not new and 'do not line up' in why and (pm := A.positional_marks(chs0, aud[0], dur)):
                new, why = pm  # loop 2026-11-29 Insurgent: numbered marks that pair one by one with Audible's named chapters
            return job, sil, new and A.chapter_names1251(key, new), why
        except Exception as e:  # one book must never stop the check of all others
            logging.exception(f"   {title}: chapter check failed")
            return job, None, None, f'error: {type(e).__name__}: {e}'[:200]

    done, ruled = 0, set()  # ruled: F3391
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for job, sil, new, why in ex.map(work, todo):
            try:  # code loop 2026-12-01 (F141): one ABS timeout while writing (chapters, review list) stopped the whole check - fingerprints unsaved
                key, d, title, chs0, dur, aud, why0 = job
                done += 1; was_ = st['written'], st['unreadable'], st.get('failed', 0)
                pre = f"({done}/{len(todo)}) {title} [{len(chs0)} chapters, {why0}]"
                if sil is None:
                    # F180 (parallel review 2026-12-02): the new file's print was saved although its audio was never read - never checked again
                    st['unreadable'] += 1; seen.pop(key, None); logging.info(f"{pre}: ⚠️ {why}"); continue
                if not (aud and aud[0]) and CA.file_print(d): MARKS3391[key] = CA.file_print(d)  # F3391
                if key in tkeys:  # F1150
                    t_new, t_why = texts.get(key) or (None, f"another list fits the file ({why})")
                    if t_new:
                        t_new = A.chapter_names1251(key, t_new)  # F1251: compared with, and written as, the list the book gets
                        t_new = t_new if key in past or not A.same_chapters(t_new, chs0) else None  # the book has this very list: only its order goes
                        w_ = A.abs_set_chapters(d['id'], key, title, t_new, chs0, 'text_chapters') if t_new else True
                        if w_:
                            st['written' if t_new else 'ok'] += 1; tdone(key, d, title, 'taken', f"{len(t_new or chs0)} chapters ({t_why}; before: {why0})", t_new or chs0)
                            chapters_present(key, len(t_new or chs0)); settled(key); A.redownload_clear(key, {'chapters'}); complete(key, dur, aud); continue
                        if w_ is False: seen.pop(key, None); st['failed'] = st.get('failed', 0) + 1; continue  # ABS did not take it: next time again
                        t_why = 'you undid this list before'
                    tdone(key, d, title, 'refused', t_why)
                    if aud is None and key not in past: st['no_audible'] += 1; continue
                if aud is None:  # F1140: no list of Audible's to compare with
                    w_ = A.abs_set_chapters(d['id'], key, title, new, chs0, 'chapter_check') if new else None
                    if w_: st['written'] += 1; chapters_present(key, len(new)); settled(key)
                    else: st['not_aligned'] += 1
                    if w_ is False: seen.pop(key, None); st['failed'] = st.get('failed', 0) + 1  # F537
                    if w_ is False: MARKS3391.pop(key, None)
                    logging.info(f"{pre}: " + (f"📑 {'would set' if A.DRY_RUN else 'set'} {len(new)} chapters ({why})" if w_ else f"ℹ️ {why}")); continue
                if key in refine_: A.refine_update712(drop=[key])  # F712: the pauses were read - decided (aligned, or Audible's list stays)
                # (0.5 s, not 3 s - loop 2026-11-29: The Bare Hunt's list 1.3 s off the pauses was kept; a start 1-3 s late cuts the chapter's
                # first words. Only the 'moved' list below uses 3 s: it moves the old chapters by the file's own marks, which sit at no pause)
                own_first = key in ruled  # F3391: no list of Audible's, no chapter of it is 'lost'
                if new and not own_first and AUTO_ALIGN and key in replaced and own_named(chs0) and CA.on_pause_share(chs0, sil) < 0.6:
                    # F631: a replaced file takes the book's OWN chapter list (its names) moved onto the new pauses when that passes the same
                    # acceptance as Audible's list (>= 80 % hits, chance < 1e-12, no rival offset / piecewise / prop / drift); else Audible's
                    o_new, o_why = CA.realign_own(chs0, dur, sil)
                    if o_new: new, why, own_first = o_new, o_why, True
                if new and key not in past and A.same_chapters(new, chs0):  # (same_chapters compares no ends: F1140)
                    # night run 2026-11-29 (Excalibur, Eulalia!): the aligned list is the book's list already - fine, nothing written
                    st['ok'] += 1; logging.info(f"{pre}: ℹ️ the book's chapters are Audible's on the file's pauses already")
                    clear_ok(key, dur, aud); complete(key, dur, aud); settled(key); continue  # F215: also an 'incomplete' order when the file is full length
                if not new:
                    st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] += 1
                    logging.info(f"{pre}: ℹ️ {why}")
                    poor = A.chapters_poor(chs0, dur)
                    tot, sh = sum(float(c[1]) for c in aud[0]), CA.on_pause_share(chs0, sil)
                    if key in replaced and 'kept' not in why and sh < 0.6:
                        fch = [c for f in sorted((d.get('media') or {}).get('audioFiles') or [], key=lambda f: f.get('index') or 0)[:1]
                               for c in f.get('chapters') or []] if len((d.get('media') or {}).get('audioFiles') or []) == 1 else []
                        f721_ = file_own721(fch, chs0, dur, sil)
                        w721_ = f"the new file's own {len(f721_ or [])} named chapters, on its pauses (F721)"
                        # F721: old marks without names ('Part 001 of 233') give way to the new file's named list at once
                        moved, mwhy = (f721_, w721_) if f721_ and not own_named(chs0) else CA.realign_own(chs0, dur, sil)  # the old chapters are good, only at the old file's times
                        if not moved:
                            own_why_ = mwhy
                            moved, mwhy = CA.realign_on_marks(chs0, fch, dur)
                            if not moved and f721_: moved, mwhy = f721_, w721_
                            if not moved: logging.info(f"{pre}: ℹ️ own chapters not moved: {own_why_}; {mwhy}")  # F631: the reason was not logged
                        # F721: nothing fits but the new file's own marks are numbers at its pauses: they replace the old list at the wrong places
                        # (no review entry); the chain still looks for a file with Audible's chapters
                        if not moved and (n721_ := file_own721(fch, chs0, dur, sil, numbers_ok=True, lang=((d.get('media') or {}).get('metadata') or {}).get('language'))) \
                                and CA.on_pause_share(n721_, sil) > sh and (w_ := A.abs_set_chapters(d['id'], key, title, n721_, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                            chapters_present(key, len(n721_)); settled(key)
                            logging.info(f"{pre}: 📑 {'would take' if A.DRY_RUN else 'took'} the new file's own {len(n721_)} marks (numbers, on its pauses - the old chapters sat at only {sh:.0%}) (F721)")
                            if not short(key, d, dur, aud, pre):  # F1340: a file that lacks its end is no 'chapters' case
                                flag(key, d, 'chapters', "the new file's marks are only numbers; Audible's chapters do not line up with its pauses", pre, full=core_len(aud) - dur <= 300); st['redownload'] += 1
                            continue
                        if moved and key not in past and A.same_chapters(moved, chs0, tol=3.0):
                            # 564 dry run 2026-11-29 (Catching Fire, Mockingjay, Syl: Catalysis): the old chapters moved by a steady 0-3 s are the
                            # book's list - nothing to write (settled like a write: the replaced file's check is done)
                            st['ok'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1  # (counted as fine)
                            fits(key, d, dur, aud, pre, moved); settled(key); chapters_present(key, len(chs0))
                            logging.info(f"{pre}: ℹ️ the chapters moved onto the new file are the book's chapters already (within 3 s): kept"); continue
                        moved = (close_tail(moved, dur, aud) or moved) if moved else moved  # F75: never a list that stops before the file's end
                        if moved and (w_ := A.abs_set_chapters(d['id'], key, title, moved, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                            fits(key, d, dur, aud, pre, moved); settled(key); chapters_present(key, len(chs0))
                            logging.info(f"{pre}: 📑 {'would move' if A.DRY_RUN else 'moved'} the {len(moved)} chapters onto the new file ({mwhy})"); continue
                        if moved and w_ is False: seen.pop(key, None)  # F537: a failed write keeps the old print (checked again; None = rule skip)
                    # F338 (parallel review round 8): also when only Audible's EXTRA chapters (preview, credits) make the difference - Servant of the
                    # Shard / Legends & Lattes fell through to a download order for complete files
                    own_, owhy_ = CA.realign_own(chs0, dur, sil) if key in past else (None, '')  # F1140: 'kept' says nothing about a list that runs past the end
                    if key in past and not own_ and proved1140(key, dur): own_, owhy_ = cut_end1140(chs0, dur, sil), "only the last one ended after the file, which is complete: cut there"
                    if own_:
                        if (w_ := A.abs_set_chapters(d['id'], key, title, own_, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1; fits(key, d, dur, aud, pre, own_); settled(key); chapters_present(key, len(own_))
                            logging.info(f"{pre}: 📑 {'would set' if A.DRY_RUN else 'set'} the book's own {len(own_)} chapters on this file ({owhy_})")
                        elif w_ is False: seen.pop(key, None); st['failed'] = st.get('failed', 0) + 1
                        continue
                    if poor == 'chapters run past the end of the file' and ('kept' in why or sh >= 0.6 or ('few pauses' in why and key not in replaced)) and (abs(tot - dur) <= 300 or abs(core_len(aud) - dur) <= 300):  # F340: F338's new wording
                        # the own marks sit at the file's pauses, only the last one ends after the (complete) file: its end is cut to the file's
                        # end (2026-11-26 'Stardust': the chain's better file is 1.6 min shorter than the old one - no redownload for that)
                        cut = [dict(c, end=min(float(c.get('end') or 0), dur)) for c in chs0 if float(c.get('start') or 0) < dur - 1]
                        if (w_ := A.abs_set_chapters(d['id'], key, title, cut, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                            fits(key, d, dur, aud, pre, cut); settled(key); chapters_present(key, len(cut))
                            logging.info(f"{pre}: 📑 {'would cut' if A.DRY_RUN else 'cut'} the last chapter at the file's end ({len(cut)} chapters kept, they sit at its pauses)")
                        elif w_ is False: seen.pop(key, None)  # F537
                        continue
                    # F362 (parallel review round 16): old chapters that stop early on a COMPLETE file ('The Goblin Emperor': 38 marks of the earlier
                    # 59,114 s file on the 64,410 s one) are no file problem - the scan lays Audible's list on it (27 min later); no download order
                    stale_ = poor == 'chapters end long before the file does' and aud and aud[0] and abs(core_len(aud) - dur) <= 300
                    if poor and poor != 'only numbered chapters without names' and 'too few chapters' not in why and not stale_:  # ('Guns': one chapter is all there is)
                        # user 2026-11-26: unusable chapters that no Audible list fits - the FILE is the problem: handed to the chain
                        miss = round((core_len(aud) - dur) / 60)  # F294
                        if core_len(aud) - dur > 300:  # (F1360: not from 4.5 min on - such a file counts as whole everywhere else) the file is shorter than Audible's edition: content is missing - the chain must check the runtime, not only chapters
                            # (2026-11-26 'Legends & Lattes': listed as 'chapters', the chain swapped in another 382-min file of a 439-min book)
                            lacks(key, d, dur, aud, miss, f"the file is about {miss} min shorter than Audible's edition ({poor})", pre)
                        elif A.short_single698(dur, len(chs0)):
                            # F698 (4, Guns 48 min / The Road Virus Heads North 63 min): a short single story - one chapter is fine
                            logging.info(f"{pre}: ℹ️ short story ({round(dur / 60)} min): one chapter is fine - no download order (F698)")
                            clear_ok(key, dur, aud); complete(key, dur, aud); continue
                        elif why == CA.PLAYED3618 or CA.few_there3626(aud): logging.info(f"{pre}: ℹ️ {'an audio drama' if why == CA.PLAYED3618 else 'Audible has no more chapters'}: no download order (F3626)"); clear_ok(key, dur, aud); complete(key, dur, aud)
                        else: flag(key, d, 'chapters', f"{poor}; {why}", pre, full=True); st['redownload'] += 1  # F295: within 5 min of Audible's length
                    elif 'kept' in why or sh >= 0.6: fits(key, d, dur, aud, pre, chs0)  # F215
                    else: clear_ok(key, dur, aud); complete(key, dur, aud)  # F1340: no chapter fits: nothing says it is this recording ('1984')
                    if 'kept' in why or sh >= 0.6:  # the own marks sit at the file's pauses
                        if not poor and fix_tail(d, key, title, chs0, dur, aud, pre, st): st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                        settled(key); chapters_present(key, len(chs0))
                    if key in replaced and 'kept' not in why and sh < 0.6 and A.short_single698(dur, len(chs0)):
                        logging.info(f"{pre}: ℹ️ short story ({round(dur / 60)} min): its one chapter is fine on the new file - no review entry (F698)")
                    elif key in replaced and 'kept' not in why and sh < 0.6 and RL.audible_list(chs0, aud, dur):
                        settled(key); logging.info(f"{pre}: ℹ️ the chapters are Audible's own and the file is as long as its list: at most some seconds off, nothing to decide - no review entry (F1113)")
                    elif key in replaced and 'kept' not in why and sh < 0.6:
                        # the old chapter times do not fit the new file and Audible's list cannot be laid on it: the user is told
                        logging.info(f"{pre}: ⚠️ the old chapters sit at only {sh:.0%} of the new file's pauses - review list")
                        if not A.DRY_RUN: A.add_review(key, title, 'chapters', 'replaced_file', f"the audio file was replaced and its {len(chs0)} chapters sit at only {sh:.0%} of "
                                     f"its pauses (shifted?) - Audible's chapter list does not fit the new file either; check them in ABS (Edit > Chapters)")
                    continue
                new = close_tail(new, dur, aud) or new  # F75
                if (w_ := A.abs_set_chapters(d['id'], key, title, new, chs0, 'chapter_check')) is False:
                    seen.pop(key, None)  # F537 (round 74): a failed write saved the new print - never checked again (None = a rule skip: kept)
                elif w_ and own_first:  # F631: the book's own chapters on the replaced file - no Audible chapter is 'lost'
                    st['written'] += 1; chapters_present(key, len(new))
                    fits(key, d, dur, aud, pre, new); settled(key)
                    logging.info(f"{pre}: 📑 {'would move' if A.DRY_RUN else 'moved'} the {len(new)} chapters onto the new file ({why})")
                elif w_:
                    st['written'] += 1; chapters_present(key, len(new))  # F478
                    logging.info(f"{pre}: 📑 {'would take' if A.DRY_RUN else 'took'} {len(new)} chapters from Audible ({why})")
                    # F182 (parallel review 2026-12-02): by POSITION - with the file's own chapter names kept, no Audible title was 'kept'
                    lost = [c[2] for c in [x for x in aud[0] if float(x[1] or 0) >= 0.5][len(new):] if not RE_EXTRA.search(c[2] or '')]  # story chapters the file lacks (F214: 0-s part markers are not aligned)
                    gone = len(lost); miss = round((core_len(aud) - dur) / 60)  # F294
                    if not (gone > 0 and core_len(aud) - dur > 300 and lacks(key, d, dur, aud, miss, f"Audible's last {gone} chapter(s) are not in the file, about {miss} min shorter than Audible's edition", pre)):  # it lacks its end
                        clear_ok(key, dur, aud); complete(key, dur, aud); settled(key)
            except Exception as e_:
                seen.pop(job[0], None)  # F180
                st['failed'] = st.get('failed', 0) + 1; logging.exception(f"   {job[2]}: chapter check failed while writing ({type(e_).__name__})")
            finally:  # F1140: read, but nothing written: never without a decision
                try: names(job[0], job[1], job[2], job[3])
                except Exception as e_: logging.warning(f"   {job[2]}: chapter names not cleaned ({type(e_).__name__}: {e_})")
                if job[0] in past:
                    try:
                        if st['written'] > was_[0]: past_settled1140(job[0])
                        elif (st['unreadable'], st.get('failed', 0)) == was_[1:]: past_decide1140(job[1], job[0], job[2], job[3], job[4], job[0] in ordered or job[0] in short_)
                    except Exception as e_: logging.warning(f"   {job[2]}: not noted on the review list ({type(e_).__name__}: {e_})")
    for lib, d in books:  # F3614: on the night list or never measured, and nothing above has read it (no list of Audible's, no ASIN, marks at Audible's starts)
        k_ = f"{lib}_{d['id']}"; night_ = (refine_.get(k_) or {}).get('why') == EN.NIGHT3612
        e_ = verdicts_.get(k_) or {}
        if not night_ and (e_.get('v') != 'open' or (e_.get('miss') or 0) > 2) or CA.duplicate_audio(d) or CA.audio_blocked(d): continue
        try:
            CV = __import__('chapter_verdict'); got_ = {} if CA.known3614(d, A.SILENCE_CACHE_DIR) is not None else CV.measure(A, d)
            if got_.get('miss'): got_ = {'miss': (e_.get('miss') or 0) + 1}
            if got_: CV.store(A, {k_: {**e_, 'v': 'open', **got_}})  # (sweep makes the verdict)
            if night_ and not got_.get('miss'): A.refine_update712(drop=[k_])
        except Exception as e: logging.warning(f"   {d.get('id')}: not measured ({type(e).__name__}: {e})")
    if not A.DRY_RUN and seen:
        cur = A.rw_json(FILES_FILE) or {}; cur.update(seen); A.rw_json(FILES_FILE, cur)
    if not A.DRY_RUN and MARKS3391: A.rw_json(MARKS_FILE, dict(MARKS3391))
    if not A.DRY_RUN and tfiles: A.rw_json(os.path.join(A.SCRIPT_DIR, TC.STATE), {n_: x_ for n_, x_ in tst.items() if n_ in tfiles})  # F1150
    logging.info('-' * 60)
    logging.info(f"Checked {st['checked']} books: {st['ok']} already fine, {st['written']} chapters {'planned' if A.DRY_RUN else 'written'}, "
                 f"{st['kept']} own chapters kept, {st['not_aligned']} not safely alignable, {st['unreadable']} audio not readable, "
                 f"{st['no_audible']} without Audible chapters, {st['locked']} locked, {st['no_asin']} without ASIN, "
                 f"{st['redownload']} for a redownload (redownload.json)" + (f", {len(short_)} files too short: ordered by a later run when ABS still measures the same (F1340)" if short_ else '') + (f", {st['text']} lists from the text of the e-book {'would be ' if A.DRY_RUN else ''}taken (F1150)" if st.get('text') else '') + (f", {st['names']} with cleaned chapter names (F1251)" if st.get('names') else '') + (f", {st['failed']} failed (see the log)" if st.get('failed') else ''))
    if open_ch:  # F631: what the automatic alignment did with the review list
        done_ = sorted(k for k in auto if {RL.PAST_END if c.startswith(RL.PAST_END) else c for c in open_ch[k]} & SETTLED.get(k, set()))
        logging.info(f"Automatic chapter alignment (F631): {len(open_ch)} open chapter review entr{'y' if len(open_ch) == 1 else 'ies'}, {len(auto)} checked, "
                     f"{len(done_)} {'would be ' if A.DRY_RUN else ''}aligned and closed, {len(auto) - len(done_)} stay on the review list"
                     + (f", {len(open_ch) - len(auto)} not checked (not in this run / no ASIN / locked)" if len(open_ch) > len(auto) else ''))
    if whole_:  # F3614 / F3615
        CV = __import__('chapter_verdict')
        try: CV.sweep(A, load_full_items, full=not only)
        except Exception as e: logging.warning(f"Verdicts on the chapters not renewed ({type(e).__name__}: {e})")
        try: n_ = __import__('chapter_titles').run(A, books, cache, CV.load(A), load=load_full_items); logging.info(f"Better names for chapters: {n_} books") if n_ else None
        except Exception as e: logging.warning(f"Chapter names not looked for ({type(e).__name__}: {e})")
    second3620()
    try: A.export_review()
    except Exception as e: logging.warning(f"review.json not written ({type(e).__name__}: {e})")
    logging.info(f"Duration: {A.format_time(time.time() - t0)}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
