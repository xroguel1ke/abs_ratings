"""Guard for the thread-safety rule (CLAUDE.md, "Parallel books"): with WORKERS=3 every per-book value must be thread-local.
A shared module-level dict produced wrong ASINs / ratings twice (2026-11-04/05). This test lists every module-level
dict / set / list of abs_ratings.py and fails when a NEW one appears that is not on the reviewed allowlist below.

A new name here means: make it thread-local (_TLDict / _TL) if it holds per-book values, or - when it is really run-wide
(caches, owner maps, file state guarded by IO_LOCK) - add it to KNOWN with the reason. Run: python -m pytest tests/test_global_state.py
"""
import ast, os

SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py')
CONTAINER_CALLS = {'ManualFields', 'HcCache3281', 'dict', 'set', 'list', 'defaultdict', 'OrderedDict', 'Counter', 'deque'}

# State of 2026-11-17, taken over as it was (run-wide caches, owner maps, file state, report lists, constants); per-book values are _TLDict.
KNOWN = {
    'ALIASES_READ3596',  # F3596: series_aliases.json as last read or written (IO_LOCK), beside SERIES_ALIASES
    'FAILED3414',  # F3414: run-wide (shop, list) without an answer, emptied at the start of the missing volumes task
    '_SAID3018',  # F3018: the ignored books the log has named in this run (a set of keys, only added to)
    'PAGE_YEARS2072', 'YEAR_IMPRINT1107', 'YEAR_PAIR877', 'SERIES_TEXT1210', 'CO_AUTHORS889', 'TYPO1403', 'CARRY1398', 'NUMBER880', 'CLEAN_TITLE879', 'SAME_TITLE867', 'SIDE_CREDIT868',  # F867 / F868: what the passes after a run settled (loaded in main, written by the e-book task only)
    'GENRES_LATE',  # F1332: run-wide: books whose genres were written after the genre clean-up (IO_LOCK), emptied by it
    '_ASIN_AUTHOR2771',  # F2771: run-wide (host, asin) -> authors of a volume from the kept series lists, filled beside _ASIN_TITLE (IO_LOCK)
    'AUTHOR_FORMS1420',  # F1420: run-wide author spelling -> books of the library listing (IO_LOCK), like SOLO_AUTHORS
    'WROTE1471', 'READ1471',  # F1471: run-wide person -> audiobooks written / read of the library listing (IO_LOCK), like AUTHOR_FORMS1420
    'NUM_TAKEN915',  # F915: run-wide (library, series, number) -> the book that got it in this run (IO_LOCK)
    '_AUTHORS_OFF917',  # F917: filled with _JOURNAL_LAST (IO_LOCK), read once per run
    '_GENRES_SRC1092',  # F1092: the same
    '_GENRES_EB1092',  # F1092: filled with _JOURNAL_LAST (IO_LOCK), read once per run
    'USER_ALIAS870',  # F870: constant
    'HC_ISBN_FAILED',  # F490: run-wide set of ASINs whose print-ISBN query failed
    'HC_WRONG849', 'SIB849',  # F849: hc_wrong849.json (IO_LOCK) / run-wide listing rows per series (filled before the e-book task, read only)
    '_EY840', '_LITRPG846',  # F840: run-wide index Hardcover id -> edition years (read only)
    'UNCLEAR840',  # F840: keys whose year sources contradict each other in this run (IO_LOCK)
    '_LIB_NF756',  # F756: run-wide cache library id -> non-fiction (from /api/libraries, read once)
    'NARR_LANG801',  # F801: run-wide narrator -> languages of the library listing
    '_SPELL790',  # F790: run-wide copy of spellings790.json (publisher / narrator spellings, reloaded when the file changes)
    'ALL_MARKETS', 'ASIN_OWNERS', 'AUDIBLE_API_HOSTS', 'AUDIBLE_MARKETS', 'AUD_GENRES', 'AUD_PREFETCH',
    'AUTHOR_LINKS', 'AUTHOR_NOTES', 'BOOKS_DONE', 'BOOK_LANGUAGES', 'CHAPTER_REGION', 'COVER_STATE', 'COVER_RETRY', 'COVERS_SET',  # COVERS_SET: items with a URL cover this run (IO_LOCK, 2026-11-19)
    'DEBUG_ENV_KEYS', 'FILLED_NARR', 'GENRE_DROPS', 'GENRE_HC', 'GENRE_LADDERS', 'GENRE_MAP_DE',
    'GENRE_SERIES_DROPS', 'GERMAN_LANG_CODES', 'GR_CACHE', 'GR_STATE', 'HC_CACHE', 'HC_PREFETCH',
    'HC_STATE', 'HC_USAGE', 'HEADERS_ABS', 'HEADERS_BASE', 'IDENTITY_DESC', 'IDENTITY_META',
    'ISBN_GROUPS', 'ISBN_OWNERS', 'KEY_ASIN', 'KEY_DUR', 'KEY_LANG', 'LABELS',
    'LANGUAGE_MAP', 'LAST_WRITTEN', 'LIBRARY_IDS', 'EBOOK_LIBRARY_IDS', 'MANGA_LIBRARY_IDS', 'GRAPHIC_AUDIO_LIBRARY_IDS', 'LIB_SERIES_NAMES', 'LIB_SERIES_CASE', 'MANUAL_FIELDS', 'MARKETING_WORDS',
    'MARKET_BY_LANG', 'MIN_INTERVAL', 'NARR_SPELL', 'NEW_PENDING', 'NEW_VOLUMES', 'NUMBER_MAP',
    'ONLY_ITEMS', 'OUR_WRITTEN', 'OVERRIDES', 'PREFERRED_STORE', 'PROMO_SENTENCES', 'RATING_ORDER',
    'RATING_SOURCES', 'RATING_SYMBOL_SETS', 'REMOVE_RATINGS', 'RESULTS', 'ROLE_NAMES', 'RUN_T0',
    'SECOND_PASS', 'SEQ_TITLES', 'SEQ_WORKS', 'SERIES_ALIASES', 'SERIES_ASINS', 'SERIES_BOOKS', 'LANG_TAG723',
    'SERIES_FACTS', 'SERIES_AUTHORS', 'FOLDER_SERIES', 'SERIES_INDEX', 'SHARED_DESC', 'SIBLING_CACHE', 'SOLO_AUTHORS', 'SOURCE_DOWN',
    'SOURCE_STATE', 'SUMMARY_INDEX', 'TITLE_OWNERS', 'UNMAPPED_GENRES', '_ASIN_TITLE', '_AUD_ISBN',
    '_BLOCK_KEYS', '_CORRUPT_KEPT', '_GUARD_STOP', '_HOST_LOCKS', '_JOURNAL_LAST', 'RUN_ISBN1646', '_YEAR_WRITES666', '_LOADED', '_LANG_WORDS', '_LANG_MORE945',  # RUN_ISBN1646 (F1646): who wrote an ISBN in this run, beside _JOURNAL_LAST
    '_MEMBERS_CACHE', '_OWN_TS', '_SCAN_GATE', '_SUM_HEAD', 'DRY_REVIEW', 'USER_DROPS', 'LISTING_FAILED', '_SERIES_REL_PREFETCH', '_SERIES_PROD_PREFETCH', '_SRC_SAVE_N', '_NAME_SUFFIX_TOK', '_RW_BLOCKED', 'ASIAN_ORIGINAL_LANGS', '_SERIES_CHILDREN', '_SERIES_SEQ', '_SERIES_SORT692', '_THROTTLE_LOCKS',
    'RUN_YEAR1866',  # F1866: run-wide item key -> who wrote its year in this run, beside _JOURNAL_LAST, like RUN_ISBN1646 (a key belongs to one thread, single operations)
    '_SWAPPED1780',  # F1780: whose record a repair took off the book, the same as F672: filled with _JOURNAL_LAST (IO_LOCK), read once per run
    '_UNDONE_VAL', '_UNDONE_TAGS', '_LINE1440', '_TITLES1740', '_SUB_DROPPED672',  # _LINE1440: F1440, the same as F672: filled with _JOURNAL_LAST (IO_LOCK), read once per run
    '_TEXT_OURS2622',  # F2622: filled with _JOURNAL_LAST (IO_LOCK), read once per run
    '_TEXT_EB1574', '_SUM_SH', '_HC_REJ', 'SERIES_AUTHOR_N', 'AUTHOR_LANG', '_VOL_WORDS', 'TASK_FAILED', '_gr_sample_saved', '_last_request', 'reports',
    'EMBED_MOVED1795',  # F1795: run-wide keys of books whose file fields this run wrote (added by journal_change, one operation; read at the run's end)
    'EMBED_JOBS',  # 2026-12-06: run-wide 'subtitle cleared for the embed' marks, written under IO_LOCK, read at the run's end
    'PENDING_MANUAL', 'MANUAL_QUEUED', 'BOOK_DONE',  # F519: run-wide manual-update bookkeeping (IO_LOCK), pending_manual.json
    'HAND2243',  # F2243: hand_years2243.json, written under IO_LOCK (a book belongs to one thread)
    'LISTING690', 'DONE690',  # F690: run-wide listing facts for the library year pass / keys the per-book year step did (IO_LOCK)
    '_LISTS951',  # F951: the library listings of this process (own lock _LISTS951_LOCK, forgotten at every write)
    '_EB_AUTHORS2580',  # F2580: the e-books' authors by title, read once per run, never changed
    '_STALE1045', '_KNOWN1044', '_DOWN1049',  # F1049: ABS did not come back (a run's own state) / F1045: the listings our own writes made old (same lock) / F1044: the genre keys of AUD_GENRES as it was (IO_LOCK, compared at every call)
    'CH_BOOK1251', 'CH_WRITTEN1251', '_CHW1251',  # F1251: item key -> its language + own words / keys whose chapters this run wrote (a key belongs to one thread, single operations) / constant
    'AUD3384',  # F3384: run-wide ASIN -> Audible's chapter list asked in this run (the ASIN's own fact; single operations)
    'AUD_COUNT1852',  # F1852: run-wide ASIN -> number of chapters of Audible's list asked in this run (the ASIN's own fact, the same for every book; single operations)
    'REVAL698', '_AUDCH698',  # F698: run-wide review re-check counts (queue build, one thread) / the chapter-list cache read once per process
}


def module_containers():
    tree = ast.parse(open(SRC, encoding='utf-8').read())
    found = {}
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)): continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for tg in targets:
            names = [tg] if isinstance(tg, ast.Name) else list(tg.elts) if isinstance(tg, ast.Tuple) else []
            values = [node.value] if isinstance(tg, ast.Name) else list(node.value.elts) if isinstance(node.value, ast.Tuple) else []
            for nm, val in zip(names, values):
                if not isinstance(nm, ast.Name): continue
                mutable = isinstance(val, (ast.Dict, ast.Set, ast.List, ast.DictComp, ast.SetComp, ast.ListComp)) or (
                    isinstance(val, ast.Call) and isinstance(val.func, ast.Name) and val.func.id in CONTAINER_CALLS)
                if mutable: found[nm.id] = node.lineno
    return found


def test_no_new_module_level_containers():
    new = {n: l for n, l in module_containers().items() if n not in KNOWN}
    assert not new, ("New module-level dict/set/list in abs_ratings.py: "
                     + ", ".join(f"{n} (line {l})" for n, l in sorted(new.items(), key=lambda x: x[1]))
                     + ". Per-book values must be thread-local (_TLDict / _TL); run-wide state goes on KNOWN in this test.")


def test_allowlist_has_no_stale_names():
    gone = KNOWN - set(module_containers())
    assert not gone, f"Remove from KNOWN (no longer in abs_ratings.py): {sorted(gone)}"


if __name__ == '__main__':
    test_no_new_module_level_containers(); test_allowlist_has_no_stale_names(); print('global state: ok')
