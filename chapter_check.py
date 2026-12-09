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
import embed_new as EN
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


def own_named(chs):
    """F631: the book's own list carries chapter NAMES (not only 'Chapter N', not numbered download parts) - then a replaced file keeps
    them when they line up with its pauses."""
    return len(chs or []) >= 4 and not all(CA.RE_GENERIC.match(str(c.get('title') or '')) for c in chs) and not CA.numbered_parts(chs)


def tags_of(d):
    md = (d.get('media') or {}).get('metadata') or {}
    raw = (d.get('tags') or []) + ((d.get('media') or {}).get('tags') or []) + (md.get('tags') or [])
    return expand_locks({t.strip() for t in raw if isinstance(t, str)})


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


def main():
    A.setup_logging()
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
    books = []
    for lib in A.LIBRARY_IDS:
        try: items = A.abs_session.get(f"{A.ABS_URL}/api/libraries/{lib}/items").json()['results']
        except Exception as e: logging.error(f"Library {lib} not loaded: {e}"); continue
        if only: items = [it for it in items if f"{lib}_{it['id']}" in only]
        for it, d, err in load_full_items(A.abs_session, A.ABS_URL, items):
            if isinstance(d, dict): books.append((lib, d))
    logging.info(f"{len(books)} books loaded")
    def flag(key, d, kind, reason, pre, **kw):
        logging.info(f"{pre}: 🔁 {'would be handed' if A.DRY_RUN else 'handed'} to the audiobook chain for a redownload ({kind}: {reason})")
        A.redownload_flag(key, d, kind, reason, **kw)

    st = {'redownload': 0, 'checked': 0, 'no_asin': 0, 'locked': 0, 'no_audible': 0, 'ok': 0, 'written': 0, 'kept': 0, 'not_aligned': 0, 'unreadable': 0}
    todo = []
    prints, seen = A.rw_json(FILES_FILE) or {}, {}
    embedded = EN.load(EMBEDDED_FILE)  # F633
    replaced = set()  # keys of this run whose audio file changed
    force = os.getenv('CHAPTER_RECHECK', '').lower() == 'true'
    open_ch = open_chapter_entries() if AUTO_ALIGN else {}  # F631
    auto = set()  # F631: keys with an open chapter entry that this run compared
    SETTLED.clear()
    logging.info(f"Audio reads: {'allowed now (AUDIO_READ_ANYTIME - this run only)' if CA.AUDIO_ANYTIME else ('cached pauses only (outside 02:00-06:00)' if CA.cache_only() else 'allowed (02:00-06:00 window)')}"
                 + (f"; {len(open_ch)} book(s) with an open chapter review entry get an alignment attempt (F631)" if open_ch else ''))
    for n_, (lib, d) in enumerate(books, 1):
        if n_ % 250 == 0:
            logging.info(f"   {n_}/{len(books)} books compared with Audible's chapter list"); A.rw_json(AUD_CACHE_FILE, cache)  # progress + cache kept
        try:  # code loop 2026-11-30 (F101): one book (a broken Audnexus answer ...) must never stop the check of all others - so far only
            # the audio step had this guard; the comparison step stopped the whole run
            key, md, media = f"{lib}_{d['id']}", (d.get('media') or {}).get('metadata') or {}, d.get('media') or {}
            asin, dur, chs0 = md.get('asin'), float(media.get('duration') or 0), media.get('chapters') or []
            title = md.get('title') or '?'
            fp = CA.file_print(d)
            changed = force or bool(fp and prints.get(key) and prints[key] != fp)
            if not asin or not dur: st['no_asin'] += 1; continue  # F538: no print - with an ASIN later, a file swapped meanwhile is still 'changed'
            if 'lock_chapters' in tags_of(d):
                # F538 (round 74): a locked book keeps the print of its current file - the check never acts on it, so a missing print would make
                # quick mode start a chapter run for it again and again (and F503 hold its embed for good); the user's chapters are the decision
                if fp: seen[key] = fp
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
            if changed and not force and EN.embed_only_change(key, prints.get(key), fp, embedded):
                # F633 (2026-12-08): ABS's embed changed only the size - the same recording; its chapters are never moved for that (165 books
                # had them shifted by seconds up to 25 min). An open chapter entry still gets its F631 attempt as an unchanged book
                changed = False
                if key not in open_ch:
                    st['kept'] += 1; logging.info(f"{title}: ℹ️ same recording (only the embedded tags changed): chapters kept"); continue
            c = cache.get(asin)
            if not c or (time.time() - c.get('ts', 0)) > AUD_CACHE_DAYS * 86400:
                dom = (results.get(key) or {}).get('domain') or 'www.audible.com'
                aud = A.audible_chapters(asin, dom)
                # F181 (parallel review 2026-12-02): no list (or an Audnexus error / rate limit) was cached for 30 days - asked again after 1 day
                c = cache[asin] = {'ts': int(time.time()) if aud else int(time.time() - (AUD_CACHE_DAYS - 1) * 86400), 'aud': aud}
            aud = c.get('aud')
            if not aud or not aud[0]:
                st['no_audible'] += 1
                if changed: seen.pop(key, None)  # F180: a replaced file that was not checked keeps its old print (checked again)
                continue
            if (po := parts_out_of_order(chs0, aud)):
                # F83: no chapter list can fix audio whose parts play in the wrong order - the chain gets a new copy
                st['redownload'] += 1
                flag(key, d, 'chapters', f"the file plays its parts in the wrong order (chapters = merged part files out of order; Audible's "
                     f"lengths fit the sorted order {po[1]}/{po[2]}, the current one {po[0]}/{po[2]})", f"{title} [{len(chs0)} chapters]")
                continue
            what, why = classify(chs0, dur, aud)
            # F536 (round 74): a file only re-tagged (embed, m4b conversion) has another size but the same length - 'replaced' (realign of
            # the old chapters, 'replaced_file' review entry) only when the old chapters did fit before (marks at Audible's starts) or the
            # length in the print moved > 2 s (a chain swap). Old chapters that never fit the pauses on a re-tagged file ('The Book of Three':
            # 14 % in the 11-29/11-30 logs too) are checked like an unchanged book
            fit0 = what == 'ok' or "marks at Audible's starts, some missing" in why
            p0_, p1_ = str(prints.get(key) or '').split('|'), str(fp or '').split('|')
            try: dmv = len(p0_) == 2 and len(p1_) == 2 and abs(float(p0_[1]) - float(p1_[1])) > 2
            except ValueError: dmv = False
            if what == 'ok' and changed: what, why = 'audio', f"{CHANGED} ({why})"
            if changed and (fit0 or dmv): replaced.add(key)
            if 'replaced_file' in open_ch.get(key, ()):
                # F631: the entry's file is still the replaced one - its old chapters are laid on its pauses in every check (King of Duels,
                # the Redwall books: compared once at the swap, then 'ok' by the fast path for good)
                replaced.add(key)
                if what == 'ok': what, why = 'audio', f"open review entry: {CHANGED} ({why})"
            if key in open_ch: auto.add(key)
            if what == 'ok':  # (a file without Audible's bonus excerpt / end credits is no redownload: Witch King, Holly ... 2026-11-26)
                if fix_tail(d, key, title, chs0, dur, aud, f"{title} [{len(chs0)} chapters, {why}]", st): st['ok'] -= 1  # (counted as written)
                # night 2026-12-01 (F122): no settled() here - 'marks at Audible's starts' says nothing about the REPLACED file's audio. The
                # night run closed 15 'replaced_file' entries this way (the chain dropped their jobs at 02:25), the audio recheck reopened
                # them at 02:56 (old chapters at 7-30 % of the new file's pauses). Only an audio check closes that entry
                st['ok'] += 1; clear_ok(key, dur, aud); complete(key, dur, aud); chapters_present(key, len(chs0)); continue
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

    def work(job):
        key, d, title, chs0, dur, aud, why0 = job
        try:
            sil = CA.book_silences(d, A.SILENCE_CACHE_DIR)
            if sil is None: return job, None, None, 'the audio cannot be read here'
            new, why = CA.decide(chs0, dur, aud, sil)
            if not new and ('do not line up' in why or 'too few measurable pauses' in why) and (lc := loose(d, chs0, dur, aud, sil, key)):
                new, why = lc  # 2026-11-26: same master without telling pauses - Audible's chapters as listed (verified recording only)
            if not new and 'do not line up' in why and (pm := A.positional_marks(chs0, aud[0], dur)):
                new, why = pm  # loop 2026-11-29 Insurgent: numbered marks that pair one by one with Audible's named chapters
            return job, sil, new, why
        except Exception as e:  # one book must never stop the check of all others
            logging.exception(f"   {title}: chapter check failed")
            return job, None, None, f'error: {type(e).__name__}: {e}'[:200]

    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for job, sil, new, why in ex.map(work, todo):
            try:  # code loop 2026-12-01 (F141): one ABS timeout while writing (chapters, review list) stopped the whole check - fingerprints unsaved
                key, d, title, chs0, dur, aud, why0 = job
                done += 1
                pre = f"({done}/{len(todo)}) {title} [{len(chs0)} chapters, {why0}]"
                if sil is None:
                    # F180 (parallel review 2026-12-02): the new file's print was saved although its audio was never read - never checked again
                    st['unreadable'] += 1; seen.pop(key, None); logging.info(f"{pre}: ⚠️ {why}"); continue
                # (0.5 s, not 3 s - loop 2026-11-29: The Bare Hunt's list 1.3 s off the pauses was kept; a start 1-3 s late cuts the chapter's
                # first words. Only the 'moved' list below uses 3 s: it moves the old chapters by the file's own marks, which sit at no pause)
                own_first = False
                if new and AUTO_ALIGN and key in replaced and own_named(chs0) and CA.on_pause_share(chs0, sil) < 0.6:
                    # F631: a replaced file takes the book's OWN chapter list (its names) moved onto the new pauses when that passes the same
                    # acceptance as Audible's list (>= 80 % hits, chance < 1e-12, no rival offset / piecewise / prop / drift); else Audible's
                    o_new, o_why = CA.realign_own(chs0, dur, sil)
                    if o_new: new, why, own_first = o_new, o_why, True
                if new and A.same_chapters(new, chs0):
                    # night run 2026-11-29 (Excalibur, Eulalia!): the aligned list is the book's list already - fine, nothing written
                    st['ok'] += 1; logging.info(f"{pre}: ℹ️ the book's chapters are Audible's on the file's pauses already")
                    clear_ok(key, dur, aud); complete(key, dur, aud); settled(key); continue  # F215: also an 'incomplete' order when the file is full length
                if not new:
                    st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] += 1
                    logging.info(f"{pre}: ℹ️ {why}")
                    poor = A.chapters_poor(chs0, dur)
                    tot, sh = sum(float(c[1]) for c in aud[0]), CA.on_pause_share(chs0, sil)
                    if key in replaced and 'kept' not in why and sh < 0.6:
                        moved, mwhy = CA.realign_own(chs0, dur, sil)  # the old chapters are good, only at the old file's times
                        if not moved:
                            fch = [c for f in sorted((d.get('media') or {}).get('audioFiles') or [], key=lambda f: f.get('index') or 0)[:1]
                                   for c in f.get('chapters') or []] if len((d.get('media') or {}).get('audioFiles') or []) == 1 else []
                            own_why_ = mwhy
                            moved, mwhy = CA.realign_on_marks(chs0, fch, dur)
                            if not moved: logging.info(f"{pre}: ℹ️ own chapters not moved: {own_why_}; {mwhy}")  # F631: the reason was not logged
                        if moved and A.same_chapters(moved, chs0, tol=3.0):
                            # 564 dry run 2026-11-29 (Catching Fire, Mockingjay, Syl: Catalysis): the old chapters moved by a steady 0-3 s are the
                            # book's list - nothing to write (settled like a write: the replaced file's check is done)
                            st['ok'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1  # (counted as fine)
                            clear_ok(key, dur, aud); complete(key, dur, aud); settled(key); chapters_present(key, len(chs0))
                            logging.info(f"{pre}: ℹ️ the chapters moved onto the new file are the book's chapters already (within 3 s): kept"); continue
                        moved = (close_tail(moved, dur, aud) or moved) if moved else moved  # F75: never a list that stops before the file's end
                        if moved and (w_ := A.abs_set_chapters(d['id'], key, title, moved, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                            clear_ok(key, dur, aud); complete(key, dur, aud); settled(key); chapters_present(key, len(chs0))
                            logging.info(f"{pre}: 📑 {'would move' if A.DRY_RUN else 'moved'} the {len(moved)} chapters onto the new file ({mwhy})"); continue
                        if moved and w_ is False: seen.pop(key, None)  # F537: a failed write keeps the old print (checked again; None = rule skip)
                    # F338 (parallel review round 8): also when only Audible's EXTRA chapters (preview, credits) make the difference - Servant of the
                    # Shard / Legends & Lattes fell through to a download order for complete files
                    if poor == 'chapters run past the end of the file' and ('kept' in why or sh >= 0.6 or ('few pauses' in why and key not in replaced)) and (abs(tot - dur) <= 300 or abs(core_len(aud) - dur) <= 300):  # F340: F338's new wording
                        # the own marks sit at the file's pauses, only the last one ends after the (complete) file: its end is cut to the file's
                        # end (2026-11-26 'Stardust': the chain's better file is 1.6 min shorter than the old one - no redownload for that)
                        cut = [dict(c, end=min(float(c.get('end') or 0), dur)) for c in chs0 if float(c.get('start') or 0) < dur - 1]
                        if (w_ := A.abs_set_chapters(d['id'], key, title, cut, chs0, 'chapter_check')):
                            st['written'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                            clear_ok(key, dur, aud); complete(key, dur, aud); settled(key); chapters_present(key, len(cut))
                            logging.info(f"{pre}: 📑 {'would cut' if A.DRY_RUN else 'cut'} the last chapter at the file's end ({len(cut)} chapters kept, they sit at its pauses)")
                        elif w_ is False: seen.pop(key, None)  # F537
                        continue
                    # F362 (parallel review round 16): old chapters that stop early on a COMPLETE file ('The Goblin Emperor': 38 marks of the earlier
                    # 59,114 s file on the 64,410 s one) are no file problem - the scan lays Audible's list on it (27 min later); no download order
                    stale_ = poor == 'chapters end long before the file does' and aud and aud[0] and abs(core_len(aud) - dur) <= 300
                    if poor and poor != 'only numbered chapters without names' and 'too few chapters' not in why and not stale_:  # ('Guns': one chapter is all there is)
                        # user 2026-11-26: unusable chapters that no Audible list fits - the FILE is the problem: handed to the chain
                        miss = round((core_len(aud) - dur) / 60)  # F294
                        if miss >= 5:  # the file is shorter than Audible's edition: content is missing - the chain must check the runtime, not only chapters
                            # (2026-11-26 'Legends & Lattes': listed as 'chapters', the chain swapped in another 382-min file of a 439-min book)
                            flag(key, d, 'incomplete', f"the file is about {miss} min shorter than Audible's edition ({poor})", pre, missing_min=miss)
                        else: flag(key, d, 'chapters', f"{poor}; {why}", pre, full=True)  # F295: within 5 min of Audible's length
                        st['redownload'] += 1
                    else: clear_ok(key, dur, aud); complete(key, dur, aud)  # F215
                    if 'kept' in why or sh >= 0.6:  # the own marks sit at the file's pauses
                        if not poor and fix_tail(d, key, title, chs0, dur, aud, pre, st): st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1
                        settled(key); chapters_present(key, len(chs0))
                    if key in replaced and 'kept' not in why and sh < 0.6:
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
                    clear_ok(key, dur, aud); complete(key, dur, aud); settled(key)
                    logging.info(f"{pre}: 📑 {'would move' if A.DRY_RUN else 'moved'} the {len(new)} chapters onto the new file ({why})")
                elif w_:
                    st['written'] += 1; chapters_present(key, len(new))  # F478
                    logging.info(f"{pre}: 📑 {'would take' if A.DRY_RUN else 'took'} {len(new)} chapters from Audible ({why})")
                    # F182 (parallel review 2026-12-02): by POSITION - with the file's own chapter names kept, no Audible title was 'kept'
                    lost = [c[2] for c in [x for x in aud[0] if float(x[1] or 0) >= 0.5][len(new):] if not RE_EXTRA.search(c[2] or '')]  # story chapters the file lacks (F214: 0-s part markers are not aligned)
                    gone = len(lost); miss = round((core_len(aud) - dur) / 60)  # F294
                    if gone > 0 and miss >= 5:  # Audible's last chapters are not in the file: it lacks its end
                        flag(key, d, 'incomplete', f"Audible's last {gone} chapter(s) are not in the file, about {miss} min shorter than Audible's edition", pre, missing_min=miss)
                        st['redownload'] += 1
                    else: clear_ok(key, dur, aud); complete(key, dur, aud); settled(key)
            except Exception as e_:
                seen.pop(job[0], None)  # F180
                st['failed'] = st.get('failed', 0) + 1; logging.exception(f"   {job[2]}: chapter check failed while writing ({type(e_).__name__})")
    if not A.DRY_RUN and seen:
        cur = A.rw_json(FILES_FILE) or {}; cur.update(seen); A.rw_json(FILES_FILE, cur)
    logging.info('-' * 60)
    logging.info(f"Checked {st['checked']} books: {st['ok']} already fine, {st['written']} chapters {'planned' if A.DRY_RUN else 'written'}, "
                 f"{st['kept']} own chapters kept, {st['not_aligned']} not safely alignable, {st['unreadable']} audio not readable, "
                 f"{st['no_audible']} without Audible chapters, {st['locked']} locked, {st['no_asin']} without ASIN, "
                 f"{st['redownload']} for a redownload (redownload.json)" + (f", {st['failed']} failed (see the log)" if st.get('failed') else ''))
    if open_ch:  # F631: what the automatic alignment did with the review list
        done_ = sorted(k for k in auto if open_ch[k] & SETTLED.get(k, set()))
        logging.info(f"Automatic chapter alignment (F631): {len(open_ch)} open chapter review entr{'y' if len(open_ch) == 1 else 'ies'}, {len(auto)} checked, "
                     f"{len(done_)} {'would be ' if A.DRY_RUN else ''}aligned and closed, {len(auto) - len(done_)} stay on the review list"
                     + (f", {len(open_ch) - len(auto)} not checked (not in this run / no ASIN / locked)" if len(open_ch) > len(auto) else ''))
    try: A.export_review()
    except Exception as e: logging.warning(f"review.json not written ({type(e).__name__}: {e})")
    logging.info(f"Duration: {A.format_time(time.time() - t0)}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
