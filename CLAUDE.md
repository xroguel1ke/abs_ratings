# ABS Ratings – project notes for Claude

Maintenance tool for **Audiobookshelf (ABS)**: writes Audible/Goodreads ratings into book descriptions and keeps
metadata clean (ASIN repair, titles, series, authors, genres, language, covers). Owner: German-speaking user
(answer in German, code/comments/commits in English). Runs on **Unraid**.

## Layout
| File | Role |
|---|---|
| `abs_ratings.py` | Main script (CLI, env-configured). Queue → per book: Audible API → metadata sync → Goodreads → rating block → journal. |
| `abs_series.py` | ABS-only task at the end: series merge, author normalization, library report, merge history/review files. |
| `abs_undo.py` | Undo from `changes.jsonl` (`--run`, `--item`, `--field`, `--merge-id`, `--apply`). |
| `abs_verify.py` | Stand-alone verifier (2026-11-22): "is this downloaded file really book X?" for the Unraid Shelfmark auto import. Only CALLS the identification functions (search_audible_api, audible_chapters, match_chapters, volume_conflict); never writes, needs its own DATA_DIR. Changing those functions changes its verdicts: re-run the server test loop (/mnt/user/appdata/abs_verify/verify_loop.py, 0 FALSE_OK). |
| `audio_year.py` | F1990 - F1998 (2026-12-25): the year of an AUDIOBOOK in ABS by the switch AUDIOBOOK_YEAR (first publication / release of the recording): the border to ABS (`inward`, `outward`), the store year_both.json, the proof of the audio year (`proof`, `offer`), the pass (`run`) and 'Change now' (`switch`). |
| `rating_block.py` | F1620 (2026-12-25): everything about WHERE the rating block stands: the ONE pattern of the block (`RE_BLOCK`), `cut` / `side` / `without` / `join` / `same` / `move`, the closing line (`END`). No imports of the tool; abs_ratings, abs_series, ebook_meta and webui/core use it. |
| `embed_new.py` | EMBED_NEW_BOOKS (2026-12-06): checks + ABS embed-metadata call for new books (abs_ratings end of quick runs, web UI quick_poll retries). |
| `new_books.py` | F900 (2026-12-22): self-check of new books. new_books.json = `since` (first real run; older books are stock) + per book the result of its FIRST complete processing, never overwritten, 90 days. `note()` takes the listings a run loads anyway, `wrote()` (journal_change) the writes after them, `finish()` runs last in main(): records, compares (tool or you = journal from the book's `pos` on), puts title / author / narrator / cover / language still empty after 24 h on review_queue.json / ebook_review.json (kind 'missing'). No requests, no metadata writes; a dry run notes nothing; a book first processed by an incomplete or single-book run is taken in by the next complete one with the values that run had left (`_earlier`, journal from `pos` on). F974: the subtitle is a side field like year / publisher (outside the figure, empty is no gap; entries from before without it are not compared). Processed = history or a strike. A series only renamed, joined or added = 'joined', no error (`series_kept`: new steps that only rename series belong in MERGES, new per-book steps in BOOK_STEPS). Entries of kind 'missing' send no message and are not in review.json. `summary()` = overview block. A new step that writes metadata belongs before `NB.finish` and must journal under the book's key. F1350: see the paragraph; `_late` counts your changes, too. |
| `anthologies.py` | F1351 (2026-12-24): an e-book anthology whose only author is one of its contributors -> the editor(s) or up to 5 contributors from Hardcover's record, in the form the other volumes of the series show. `decide()` = the rule (pure), `ask()` = the bulk question (100 books, one request per run, kept), `run()` = pass behind people_pass871. |
| `main_fields.py` | F924-F938 (2026-12-23): title, authors, series, narrators, ASIN against what the library and the stored answers prove. `run()` = one listing pass at the head of ebook_meta's stock passes, no request outside (quick mode: `only` the new e-books; new audiobooks: `new_audio()` after the library task, before the embed, F-numbers in the function docstrings); `main_fields924.json` = what it settled per book + the series without an order (F930), kept by `guard()` inside guard867. Journal source `main_fields924`. F924 editors named first at Audible stay authors (`lead_editors` in remove_role_credits' ctx, by title: e-books too); F925 `credited()` in twin_step + twin_fits886 (both, else ping-pong); F926 `twin_differs926`: an e-book whose folder twin changed goes through twin_step once per difference; F934 the audiobook's Star Wars umbrella counts for the e-book; F935 `omnibus935` feeds number_pass880; F938 hc_twin834: the e-book's title is the audiobook's subtitle. Review limits: F926 only for an audiobook a source confirmed (ok / other_edition, in the same folder no_ratings_yet); F930 / F931 never for a series Audible (F931: or Hardcover) numbers (`numbered_at_source`); F932 only towards the more frequent spelling, a full middle name is never taken off; F929 once per Goodreads page (`gr` in the state file); F937 not with two editions in one library. F972 (2026-12-23) a subtitle only Hardcover has (`hardcover_subtitle`) needs a word of its own (`sub_backed`) in the book's text without rating block and links, genres, series, folder name or its e-book (`partners972`: same folder, title or Hardcover book); an e-book's subtitle WE wrote is a copy and proves nothing. Without one it is cleared, the e-book's copy with it (`wrong_sub972`); the three ways in (hc_sub_ok697, the F669 replacement, the e-book Hardcover step) ask the same and never write a dropped one again. F973 (2026-12-23, 'Freakonomics: Revised Edition'): a subtitle that is only 'Revised / Updated / Expanded Edition' is none (`RE_ED_ONLY`). ABS fills an EMPTY subtitle from the file's tag at every scan, so the lasting repair is the real one: `stored_subtitle` takes it from the stored Hardcover title, and in the book step such a tag no longer keeps Hardcover's out (`tag_sub973`; `embed_sub973` lifts the embed's clear flag). Without one: cleared for the embed, else once - a value the scan has put back stays (no write in every run). The e-book never copies it, and `twin_differs926` also looks at an e-book whose audiobook has lost its series. In process_queue `title` follows the title just written: compare with it, not with the import's.. `publishers()` (F1010-F1014) = the empty publisher / year, with a few bundled Hardcover requests; `publisher1010.json` |
| `series_proofs.py` | F1610-F1616, F1781-F1783 (2026-12-25): series, numbers and anthology authors that EVERY source repeats and the library proves wrong, one rule per kind of error. `run()` right after `main_fields.run()` (new audiobooks: in `new_audio()`), no request outside; pure `plan()`; `series_proofs1610.json` = was -> now per book, kept by `guard()` in abs_update, proved again in every run. Journal source `series_proofs1610`. |
| `series_places.py` | F2410 - F2414: a sub-series beside its main series, a number the publisher counts on, 'X, Volume 2' in the title, omnibus numbers, the report line of a partly filled umbrella. Pure `plan2410()` over the rows of `series_proofs.rows_of()`; `series_proofs.run()` writes, keeps and guards (full run, `new_audio()`, new e-books) |
| `first_run.py` | F1320 - F1326, F1380 - F1407, F1430 - F1432 (`people1430`: author and narrator before the searches) (2026-12-24): a new book is right after its first run. Pure rules (`title1320`: tails of e-book titles, `folder1380` / `lead1381`: the folder's title and labels in front, `forms1382`: one form per series, `typo1383` / `people1396`: the author field, `series_plan`: series against the other volumes, `unfinished` / `own_count`, `same_book_1pct`); the callers are abs_ratings, abs_series (`first_series1323`) and ebook_meta (`tail1320`, `first_series_pass1323`). |
| `first_run.py` | F1320 - F1326, F1380 - F1407, F1410 - F1420 (2026-12-24): a new book is right after its first run. Pure rules (`title1320`: tails of e-book titles, `folder1380` / `lead1381`: the folder's title and labels in front, `forms1382`: one form per series, `typo1383` / `people1396`: the author field, `series_plan`: series against the other volumes, `unfinished` / `own_count`, `same_book_1pct`); the callers are abs_ratings, abs_series (`first_series1323`) and ebook_meta (`tail1320`, `first_series_pass1323`). |
| (F1520 - F1527) | `major1520` in `first_run.py`; `two_people1521`, `own_first1524`, `subtitle_series1522`, `label1526`, `library_name1527` in `ebook_meta.py`; `era1523` in `abs_series.py` (2026-12-25) |
| `first_proofs.py` | F2110 - F2113 (2026-12-26): a series' or world's name in front of the colon proves no book (`other_book2110`, `rest2111`). F1470 - F1482, F1485 (2026-12-25): proofs a first run had in its hands and did not use. Pure rules (`swapped1471`: author / narrator, `series_title1474`, `own_no1475`, `article1476`, `sister_sub1477`: titles, `misspelt1478`, `more_series`: what `first_run.series_plan` leaves, `co_proof1480`); the callers are abs_ratings (`first_people1430`), abs_series (`first_series1323`) and ebook_meta (`tail1320`, `title_rules743`, `series_fix732`, `first_series_pass1323`, `co_pass889`). |
| `first_run.py` | F1320 - F1326, F1380 - F1407, F1410 - F1420, F1430 - F1432 (`people1430`: author and narrator before the searches), F1440 - F1449, F1455 (`forms1444`, `unwrap1445`, `once1443`) (2026-12-24): a new book is right after its first run. Pure rules (`title1320`: tails of e-book titles, `folder1380` / `lead1381`: the folder's title and labels in front, `forms1382`: one form per series, `typo1383` / `people1396`: the author field, `series_plan`: series against the other volumes, `unfinished` / `own_count`, `same_book_1pct`); the callers are abs_ratings, abs_series (`first_series1323`) and ebook_meta (`tail1320`, `first_series_pass1323`). |
| `series_watch.py`, `vsi_numbers.py` | F2470 - F2476: the standing watch over the numbers of the series (weekly check and first run of a new book), log and weekly_check.json only; spine numbers of the Very Short Introductions; numbers only the folder carries, asked again in turn |
| `final_check.py` | F2660 - F2678, F2690 - F2695, F2699, F2700, F2702, F2703, F2706 - F2709, F2730, F2731, F2744 - F2748, F2751 - F2754, F2756, F2757: the final check, one table of general questions to the finished book (title, subtitle, series + number, authors), last step of the first import and of the pass over the stock; source `final_check2660`, doubts in final_check2660.json |
| `franchise_place.py` | F2380 - F2384, F2386 - F2388, F2520 - F2522: the publisher's line of books in title / subtitle, the number of a sub-series on its umbrella, a book in another counted series of its franchise, one number on two books. Pure functions; callers: end of the book step (`place2380`), `audio_rules.place`, `ebook_meta.place_pass2383` |
| `audio_rules.py` | F1570, F1585 (2026-12-25): the rules of the book step that ask nobody, once more over the finished audiobooks after a program change (`run()` in main, full runs only, before the library task). `RULES` = one function per field group; a new such rule goes into the function it calls or into the list. State audio_rules1570.json, journal source `audio_rules1570`. |
| `kept_answers.py` | F1660-F1663 (2026-12-25): what the ordinary e-book step takes from Hardcover's KEPT answers (subtitle, tags, ISBN / publisher / text, year) for the finished e-books after a program change, inside `ebook_meta.rules_pass1565`. Asks nobody (`HC_STATE['quiet1660']`), reads no file. `book()` = one book, `wanted()` = what would change, `record()` = the kept record in the form of `hc_result` |
| `folder_covers.py` | F1741 (2026-12-25): covers of e-books that ABS shows from the book folder on the disks are uploaded once, unchanged (`abs_ratings.cover_to_metadata`), so that they lie in /metadata on the SSD. `run()` = last step of the e-book task (new books at once from the SSD), `night()` = in the web UI's night job, `open_work()` tells the web UI that some wait. State `folder_covers1741.json`. |
| `hand_covers.py` | F2620 (2026-12-26): covers the owner put into ABS itself. `look()` at the start of a run (HEAD of the covers ABS changed since), `refuses()` in front of every replacement (abs_set_cover, set_cover_bytes750), `yours()` in the steps. State hand_covers.json. `chosen(A, key, ent)` = the ONE question of every step: set in ABS (`yours`) or chosen in the web UI / review list (journal, F2568); a step never asks `yours` alone. A new writer of covers must journal field 'cover', ask `chosen` in its step and `refuses` at the write. |
| `pulse.py` | F2621 (2026-12-26): a line in the log at least every 30 seconds. `for x in PU.each(items, what, unit)` in a slow loop, `PU.at(step)` before a step; the thread writes only when nothing else did. |
| `first_kinds.py` | F1590 - F1599 (2026-12-25): the kinds of error of 243 fresh books: language without a readable text, wider series, two names of one series, glued title, years. Pure rules; callers: abs_ratings (book step, extract_volume), year_source.decide, ebook_meta (hc_step, _fields_all733, year_step766, first_series_pass1323). |
| `first_credits.py` | F1640 - F1645 (2026-12-25): contributors who are no authors, a series name cut short, the count of a file that is not the library's. Pure rules; callers: `ebook_meta.credits_pass1640` (in `people_pass871`, before the co-authors), `series_fix732`, `first_proofs.more_series`, the series step of the book step. |
| `spoken_narrators.py` | F957 (2026-12-23): narrators named in the recording. The import chain writes its transcripts of books without a narrator to `spoken_narrators.json` (read only here); `run()` (main, before the embed; quick mode: only its books) writes a name only when the credit is this book's own (`credits`) and the name is proven: library / stored Audible answers (`pick`), else ONE catalogue question by narrator (`ask`, at most MAX_ASK names per run, answers kept in `spoken957.json`). `plain()` = the whitelist of what may stand between title and credit: extend it, never loosen it to "anything". `guard()` in abs_update: only Audible's own list replaces it; the books stand in FILLED_NARR, `mark()` turns the list into `Heard` for the book step (no proof in same_recording, only a veto). Journal source `spoken_narrator957`. F1200: see 'F1200' below. F1280: an entry with 'o' / 'x' replaced a wrong narrator / ASIN; `guard()`, `refuted()`, `replaced()` keep them away. |
| `spoken_check.py` | F1280 (2026-12-24): the same transcripts for books that HAVE a narrator (`run()` directly behind spoken_narrators.run()). `judge()` = same / other / asin / review / unsure / none; writes only 'other' and 'asin'. State spoken1280.json, journal source `spoken_narrator1280`, review kind `narrators`. A new exception belongs into a test first: a wrong replacement is worse than ten missed ones. Second names of a reader: `PSEUDONYMS`. |
| `apple_text.py` | F1310 (2026-12-24): Apple Books as the last source of an empty e-book description (`run()` at the end of ebook_meta.run_task, import runs too). `fits` / `text` / `alien` = is it the book / clean text / not another volume's. State apple_text1310.json. |
| `stray_records.py` | F2304 (2026-12-26): is this Goodreads record the book's? (`why`: another reader's recording, children's edition / manga / box / script, votes below 10x Hardcover's) - pure rules, no request |
| `recording_isbns.py` | F2310 / F2311 (2026-12-26): is this ISBN a recording's, a play script's or another book's (`why`, `other`); `ask`: Audible's own numbers, 50 products per request, kept in `audible_isbns.json` |
| `text_owner.py` | F2630, F2631, F2633 (2026-12-26): a description that is another book's (web series with volume 1's text, another novel's text, a catalogue line, an advert for one edition); `run()` in the e-book task, `guard()` in `abs_update` keeps the refused text out (text_owner2630.json) |
| `text_ends.py` | F2450 - F2454 (2026-12-26): what stands at the end of a description and is no text of the book (rights and credit lines, 'Follow the author on ...', lists of the author's books), and the words of the recording in an e-book's text. Pure rules; callers: `desc_tidy940`, `strip_audio_notes2056` |
| `genre_order.py` | F2457 / F2458 (2026-12-26): 'Literary Fiction' / 'Thriller' behind Epic Fantasy, LitRPG, Military SF and Space Opera; Warhammer 40,000 is Science Fiction. Callers: `normalize_genres`, `rebuild_genres`, `ebook_meta.genre_pass985` |
| `graphic_audio.py` | F1970 - F1986 (2026-12-25): the library of dramatized audiobooks (GRAPHIC_AUDIO_LIBRARY_IDS), a step of its own at the end of the full run and in quick mode; publisher + Audible for the production, the other libraries (read only) for the work. |
| `brake.py` | F922 (2026-12-23): mass-change brake. `hold()` is asked by every writer (abs_update, abs_set_cover, abs_author_order, ebook_meta.set_cover_bytes750) - a new writer must ask it too. A rule = journal source + field; counted = different books in 24 h whose existing value is overwritten / cleared (`loses`), not books added < 48 h ago, not YOURS / WHOLE sources; RESTORE sources count only over the tool's own last value (`source|*`). Over `limit()` the write is held back as a whole (abs_update False; `BR.held(key, source)` tells it from an ABS error), kept in brake.json, one entry of kind 'brake' in review_queue.json, one message (`core.brake_notify`). Accept = 7 days free, `reopen()` makes the left-out books due again (rating recheck / ebook_state) unless the source is in EVERY_RUN (passes over the whole library: list a new one there, else its release costs a Hardcover look-up per book); reject = held for 30 days, then counted anew; no answer = dropped after 7 days (F1142; one warning, `dropped` in brake.json counts it): its books keep their values for 30 days as after a discard (`frozen`), the rule is free for all others, then they are counted anew; another spelling of the same publishing house is never held, only spread over days (`later`) - unless it takes back the last write of that field (two rules flip it: counted like any change). A step that SEARCHES (requests) before it writes and is due again when the write fails asks `BR.waits()` first. Counting goes on across runs by `counted: true` in changes.jsonl. An error inside the brake is logged and the write goes through. Always on for scheduled, quick and queue runs. After a deploy with a new rule for the whole library start the first full run without it, else the wave waits for a release: untick it in the start dialog, or in pending_items.json `[{"kind":"full","kw":{"label":"...","trigger":"manual","run_settings":{"BRAKE":false}}}]`, or `-e BRAKE=false`. A dry run only reports; its plan is complete. Not covered: renames of a whole ABS author / series entry (merge_case_variant_authors, series_spelling788). |
| `authors_meta.py` | F773 ff.: photo + biography of the authors in ABS, only for people our books prove; F1670: witnesses, asking again, numbers for the web UI; F2120: Manga and Graphic Audio (`beside`). |
| `author_sources.py` | F1680 - F1682: Wikidata / Wikipedia behind the book's own entry, the e-book's page 'About the author'; F2481, F2482: works without a date, Open Library. No writes; authors_meta decides. |
| `settle.py` | F1111 - F1122 (2026-12-23): which review entries are no question for the user (pure rules, no request). Audiobooks: status 'noted' in review_queue.json; e-books: `ebook_review_settled.json`; 'Other': attested_series / attested_audience. |
| `ebook_match.py` | F1095 (2026-12-23): an audiobook without a Hardcover book takes the one of its e-book when its own values prove it. `plan()` (pairing, no request) -> get_hardcover_data(twin=) -> `take()` / `again()` / `fits()` |
| `weekly_check.py` | F2244 / F2245: once a week, end of a run over the library: main fields against last week's, every change explained by its journal line, a warning only for changes without one and for values that go back and forth; the proof files packed into `proof_backup/`, a lost one comes back at the start of a run. |
| `stock_check.py` | F795 ff.: the measuring check over all books (writes nothing but its own json). F952: a run after an import (ONLY_ITEMS) makes it only when the last one is STOCK_CHECK_HOURS (6) old, a run over the library always. |
| `ebook_content.py` | F1000-F1006 (2026-12-23), F1290: does the TEXT of an e-book belong to the book? `Check(...).new()` + `orders()` in ebook_meta.run_task beside file_faults (new and replaced files), `stock()` at its end (whole-library runs, 02:00-05:00) and in the night job of the web UI (run kind 'texts', EBOOK_TEXT_ONLY). State ebook_content.json. Writes nothing to ABS; result = order 'ebook_wrong_file' + ebook_review.json. EBOOK_TEXT_CHECK=off = off. F1630-F1637: `proof()` looks at every 'unclear' once more, `rival()` / `stranger()` at every 'right'. |
| `empty_entries.py` | F1130 (2026-12-23): removes the ABS entries of books whose folder is gone (`run(A)` in main(), before the library tasks). State empty_entries.json, the entries as they were in empty_entries/<item>.json, review kind `empty_entry`. |
| `text_chapters.py` | F1150 (2026-12-23): chapter marks the chain found with the text of the e-book (`<config>/text_chapters/*.json`): load, assign, judge; called by chapter_check.py and webui.core.chapter_auto_keys. State cache/text_chapters.json |
| `proven_editions.py` | F1250 (2026-12-24): files the chain has proven to be a certain Audible edition (`<config>/proven_editions.json`, read only here). `take()` = first thing of the book step (abs_ratings.process_queue), `due()` = queues undecided entries in a full run, `proven()` = asked by folder_narrators. State proven1250.json |
| `ebook_replaced.py` | F1131 (2026-12-23): what is left to do when the chain has replaced a wrong e-book file (`Replaced(...).begin()` / `end()` around the text check in ebook_meta.run_task). State ebook_replaced.json. |
| `year_source.py` | F690 (2026-12-15): first-publication year - Wikidata (earliest P577 of the work) + Open Library agreement check, disk cache year_cache.json, per-run cap YEAR_LOOKUPS_PER_RUN, YEAR_WD_LIBRARY gate for library books; `tools/year_estimate690.py` = offline dry list. |
| `year_origin.py` | F851 (2026-12-22): the original's first book year of translated light novels from the volume lists of the English Wikipedia; store origin_years.json (lists + decisions), one request per run at most, `ebook_meta.origin_task851` = the pass, `origin_year851` = the gate in abs_update / year690. YEAR_ORIGIN=false = off. |
| `year_imprint.py` | F1107 (2026-12-23): the years of an e-book's imprint page and what each one is (`collect` / `years`, called by ebook_content.py in its one pass), and whether they settle a disagreement of the sources (`answer` / `settle`). `ebook_meta.imprint_pass1107` = the pass, `abs_ratings.imprint_year1107` = the gate, state year_imprint1107.json. |
| `year_order.py` | F1270 / F1271 (2026-12-24): the order of the volumes of a series as a second witness for a year (`plan`, `page_years`, `first_year`); rows and writing: ebook_meta.order_plan1270, kept in year_imprint1107.json ('ord') |
| `webui/` | Flask web UI (`python -m webui.app`, port 47823). `core.py` = settings, RunManager (starts the script as subprocess), scheduler, Apprise, file readers. |
| `Dockerfile`, `.github/workflows/docker.yml`, `unraid/abs-ratings.xml` | Container: image `ghcr.io/xroguel1ke/abs_ratings:<tag>` (only `main` is built → `:latest`; since 2026-11-09 all work happens on main, the claude/* branches were merged and deleted). |

Data folder (`DATA_DIR`, container `/config` = `/mnt/user/appdata/audiobookshelf/abs_scripts` on the server):
`rating_history.json`, `failed_history.json`, `recheck_history.json`, `goodreads_cache.json`, `hardcover_cache.json`, `series_aliases.json`,
`series_index.json`, `changes.jsonl` (journal), `undone.jsonl`, `results.json` (per-book status for the UI),
`overrides.json` (manual ASIN/Goodreads/ignore), `merges.json`, `merge_review.json`, `merge_decisions.json`,
`settings.json` + `webui_runs.json` (UI), `logs/` (`run_<id>.log`, `debug_latest.log`, `console_<id>.log`),
`reports/` (`planned_changes_<run>.jsonl`, `library_report.html/json`).

## Hard rules (learned from real dry runs on ~2000 books – don't loosen without data)
- **Every ABS write goes through `abs_update()` / `abs_set_cover()`** → journaled (old → new), DRY_RUN only plans.
- **Fill only when empty:** publisher, year, narrators, authors, ISBN (Goodreads ISBN is the print edition), cover, description base.
  Exception DESCRIPTION (user 2026-11-16, replaces the rule of 2026-11-03): Audible's summary of the verified recording wins when it has
  >= DESC_MIN_LEN (200) characters in the book's language; else Hardcover's description (sure match: ASIN/ISBN/manual or title >= 0.85,
  >= 200 characters, book's language); else the existing text stays - emptied only when it is no description at all (only reviews,
  only a link, only a credit: description_junk). A foreign-language text with no replacement goes to the review list. lock_description
  keeps any text; journaled. Text comparison is text-only (_sum_norm: Audible's <p> vs ABS's <br> is no difference).
  GENRES (rework + 14 check loops 2026-11-16, user: Adventure everywhere, Science Fiction on fantasy, too few genres): with a verified
  Audible product the book step rebuilds the genres from Audible's category LADDERS (abs_series.rebuild_genres): a ladder's main genre is
  its first real level (umbrella nodes skipped, weighted), leaves get context (GENRE_CTX: Fantasy>Epic = Epic Fantasy, Fantasy>Action &
  Adventure = nothing), existing specific genres stay, generic ones only from Audible. Fantasy vs Science Fiction (Fantasy library):
  Fantasy is never dropped when Audible names it; an off-genre SF goes (generic/bare/single ladder next to strong Fantasy; Steampunk and
  Alternate History are no SF evidence; Cyberpunk/Dystopian/Post-Apocalyptic are LitRPG stand-ins on LitRPG books); an old Fantasy only
  goes for REAL Audible science fiction; Hardcover readers decide when clear (>= 5 votes, twice the other: Children of Dune).
  The series task (series_genre_fill) then, in rounds until nothing moves (ONE run): the series check (a volume off its series' big genre
  on weak evidence loses it - judged from Audible's static data, remembered in genre_series_drops.json; 'Classics' off the series goes),
  the fill from the series' majority (never generic, sub-genres only with their main, Fantasy/SF only for books with neither), and the
  book step's rules again (genre_ladders, genre_hc). Origin/format names (German literature, Novella ...) are no genres.
  Check loop tools: tests/private/loop + scratchpad genre_loop.sh (simulation from the pre-rework state, 3 passes, all checks).
  NEW BOOKS WITH BAD METADATA (test 2026-11-16, tests/private/newbooks: 18 real books reset to 'just imported' with file-name titles, no
  ASIN/narrator/tags; make_adv.py: 52 adversarial variants - wrong runtime / author / volume title - must get NO ASIN): file junk
  ([Audiobook], [2022], 64kbps, mp3, '_') is stripped from the search title (format labels like '(ungekürzt)' stay: recordings);
  a candidate's own author / narrator names are taken out of the ABS title when comparing (a narrator in the title is narrator
  evidence); a book WITHOUT ASIN and WITHOUT narrator is confirmed by title >= 0.95 + author + runtime +-2 min of a 2 h+ recording;
  the Hardcover edition ASIN path needs +-2 min too without a narrator (it took 'Caliban's War' on another volume's file); an ASIN
  found via Hardcover gets a second pass in the same run; a new book keeps the new-book rules until matched (new_pending.json);
  Hardcover description / series / genres need a matching author for a title-only search hit. Result: 3/18 -> 14/18 complete in one
  run, 0/52 false positives; books without any author are left alone on purpose.
  REALISTIC NEW BOOKS (2026-11-17, tests/private/newbooks/make_real.py: 100 library books reset to what ABS makes of the real file tags +
  folder 'Author/Series/N - Title - Narrator'; eval_real.py): 87 -> 92/100 the library's ASIN, the other 5 the same recording as another
  .com publisher listing, 0 wrong books. Fixes: (1) a book WITHOUT an ASIN may take a hit with the same narrator and the runtime off by
  <= 20 min AND <= 3 % only with narrator + series/volume number + title >= 0.95 (near_only; a long title is no evidence - regress had
  'Homestead Recipe Book' for '... Garden'; 'Homeland' 30 min off stays unmatched as in golden); (2) preferred_twin: INTO the preferred
  store one rating is enough (the 'at least as many ratings' guard of 2026-11-04 applies within a store); when audible.com's API search
  does not list the edition (region-locked US editions: Golden Fool, Blood of Dragons, Titanchild) ONE web search of that store with a
  plain UA + overrideBaseCountry (the script's full browser headers get another result list!), a miss is remembered 180 days in
  twin_web_misses.json (user: web search only as the last resort, another store is fine then); (3) 'ABS number provably wrong' is not
  applied when Audible's number belongs to another library book of that series (own reading order: The Heroes = First Law World #5);
  (4) an unnumbered Audible series that the library numbers gets no number borrowed from the folder series (Witchwood Crown was MS&T #1).
  DESCRIPTION ADS (user 2026-11-17, 'very carefully'): strip_promo_lead() on Audible's summary - a first paragraph or a bold lead whose
  EVERY sentence matches PROMO_SENTENCES (Brought to you by X / NYT-WSJ bestseller / now an original series / over N million sold /
  inspiration for the Netflix series), <= 250 chars, >= DESC_MIN_LEN left. Dry run on the library: 58 of 2043 texts, all pure ads, 0 texts
  altered after the lead. Quotes, taglines and mixed sentences are never touched (tests/test_desc.py). Since F2050 for every text of both kinds, at both ends.
  FOLDER RENAME (2026-11-17, user): 2101 book folders of Audiobooks + Non-Fiction renamed to 'NN - Title {Narrator, Narrator}' (> 3 narrators:
  {Full Cast}; ABS number unless checked otherwise; Graphic Audio untouched). ABS kept every item id (same inode). meta_fingerprint now
  uses only the cover's FILE NAME (a renamed folder changed coverPath -> 'manual update'); stored legacy fingerprints still match.
  Series numbers: ABS #x is replaced by Audible's #y only when Hardcover's featured series names the same #y and no other library book
  of the series holds it (hc_agrees_number) - Fractal Noise stays 0.5 (Hardcover 0.5 = in-world order, Audible 2 = publication order).
  GENRE PING-PONG (log check 2026-11-17): the series step checks ALL books but knew Audible's ladders only for the books of the
  current run - every scheduled 25-book run removed Classics / Fantasy / SF that the last full run had set (16 books flipped). Now:
  ladders persist in genre_ladders.json; without ladders a book loses nothing in the series check; when Audible names BOTH Fantasy and
  SF and the series says the other one, the series check swaps (only if rebuild_genres keeps the swapped genre - SAO's 'SF' is a LitRPG
  stand-in). Simulation full/partial/full/partial: 0 changes after the first full run (scratchpad genre_sim_runs.py).
  FULL CAST (user 2026-11-17): 5+ narrators (3 or 4 are no full cast); folder names follow the same rule.
  HARDCOVER METADATA (user 2026-11-16): fewer than GENRE_MAX genres / 6 tags (rating + lock_* tags do not count) -> filled up from
  Hardcover's reader-voted genres (top genre >= 10 votes, genre >= 5 votes and >= 30 % of the top; cleaned like Audible's: GENRE_RULES, canonical names, no
  duplicates, themes -> tags, Epic rule; only names the script knows; at most ONE main genre and only if the book has none; no
  'Graphic Novel'; no foreign names on English books). Hardcover's 'Tag'/'Mood' categories are opinions: not used. Added genres join
  AUD_GENRES (never 'rare'). An EMPTY series is filled from Hardcover's featured series when Audible has none (not when it is named
  like the book). Publisher/cover never from Hardcover (print edition).
  Exception COVER (user decision 2026-11-04): for a VERIFIED ASIN (same recording: runtime ±2 min + narrator, or ASIN confirmed by this run's search + runtime ±2 min) the Audible cover is set even if ABS has one (UPDATE_COVERS). The old cover is backed up first (cover_backup/), undo uploads it again; lock_cover respected; cover_state.json prevents re-uploading. Without verification no cover at all (also not for empty covers).
  ISBN = the PRINT edition (user decision 2026-11-04: the audiobook is identified by the ASIN). Order: print ISBN-13 of the verified book (Hardcover, same language) -> print ISBN from Goodreads (empty field only) -> LAST fallback the audio-edition ISBN from Audible (same recording, checksum, never the ASIN itself). A wrong ISBN (e.g. an ASIN in the field) with no better value stays as it is (review list).
  Exception ISBN (user decision 2026-11-03): an existing ISBN may be replaced only if it is provably wrong (invalid checksum, e.g. an ASIN in the ISBN field, or it resolves to a DIFFERENT work with title and author contradicting), the book is verified, and a verified replacement exists; otherwise review list. Journaled, lock_isbn respected.
- **Series:** Audible series only if the book has *no* series in ABS; otherwise only fill missing numbers. Never add
  full-cast/dramatized/GraphicAudio/abridged/manga series to a normal edition. Names go through aliases + series index.
- **Titles:** only replaced for messy file-name titles (`The Book of the New Sun 05 Title`, zero-padded numbers only;
  `X: X: Subtitle`; `01 Title`). A new ASIN alone never changes a title (Audible titles carry marketing suffixes).
  Glued subtitle (library 2026-11-09, 49 books checked by hand): ABS title = Audible title + ': ' + Audible subtitle AND the ABS subtitle
  field is Audible's (shown twice), a series label of a series the book is not in, or empty with the subtitle twice in the title
  -> Audible's title (`glued_subtitle`). 'Mistborn: The Final Empire' without subtitle field stays.
  NEW books (not in history yet, user 2026-11-15 - file-tag titles like 'Book 20 - Volume 07 - Part 06 - Memory's Flame - The Wandering
  Inn Series'): the verified recording's Audible title (`verified_recording`: runtime ±2 min + narrator, or without an ABS narrator the
  author; or ASIN found by search + narrator + runtime in tolerance). Format labels '(Unabridged)'/'(Light Novel)' go; title + Audible
  subtitle glued stays unless the subtitle is a series label ('Book N'); Audible's marketing tail without a number is never added;
  a missing subtitle comes from Audible. Authors of a new verified book in another script / with swapped name order -> Audible's spelling.
- **ASIN search:** different volume numbers = always reject (also an ABS series number: same title + runtime ±2 min + narrator is NOT
  enough to ignore it - The Hunter's Code 1 and 2 share title and narrator and differ by 2 min, regress reg_syn_21).
  ONLY exception (user wish 2026-11-08): the ABS number is PROVABLY wrong - same recording (identical title, runtime ±2 min, a shared
  narrator) AND Audible's own series list (relationships) has no other VOLUME with this title (same title + same number = another
  edition, fine) AND the ABS number belongs to another title there or does not exist. Then the ASIN is taken and the ABS number is
  replaced by Audible's (Discworld #11 -> The Light Fantastic #2, Heritage of Shannara #15 -> #2). No series list -> no proof. Subtitle never adds containment points. A longer Audible
  title only counts if the ABS title has the number or the extra words are a marketing suffix (`MARKETING_WORDS`).
  Replacing an *existing* ASIN is strict: title ≥0.85, author, runtime (±10 min) and narrator (if known) must match.
- **Marketplaces** (user rule 2026-11-08): English books ask audible.com FIRST, German books audible.de (1 request). Not there -> strict
  search in that store first; only if it finds nothing are the other stores asked for the current ASIN (in parallel) - kept as fallback
  (after the usual plausibility/runtime checks); dead in every store -> search all stores. A product every store answers as 'not
  available' is gone (no page scraping). The Audible API throttle is per marketplace host (AUDIBLE_API_INTERVAL, default 0.5 s).
- **Group confirmation** (`group_confirm`, user idea 2026-11-04): >= 3 ABS books with the SAME title whose candidates each match runtime (to the minute) + narrator and are DIFFERENT volumes of ONE Audible series (distinct numbers, agreeing with ABS numbers of the same series) confirm each other: the shared title is a collection name, the books get ASIN + Audible title (lock_asin/lock_title respected, journaled). Regress round 08 (Realms of War = War of the Spider Queen 1-6).
- **Other edition:** ASIN gone but same title/author exists as another recording → use its ratings, change nothing else.
- **Language mismatch:** title + narrator + series decide whether ABS language or the ASIN is wrong; if nothing decides → change nothing.
- **Only real authors** (user rule 2026-11-04): role credits ("X - illustrator/translator/editor/introduction/foreword/Übersetzer/Herausgeber …", `abs_series.ROLE_CREDIT_RE`) are never taken from Audible as authors and are removed in ABS when a real author remains (REMOVE_ROLE_CREDITS). A plain name counts as role credit when it was seen WITH a suffix somewhere (role_credits.json, learned from Audible) and it is nowhere the first author. lock_authors respected. Import check 2026-11-29 (F43, gated): an EDITOR credit named FIRST is the
  anthology's main credit and stays as the plain name (Unfettered III: 'Shawn Speakman - editor' first); a second one still goes
  (Unfinished Tales); the co-author order keeps such an editor first (editor_lead). The book's narrators (ABS narrators = Audible's)
  that Audible does not credit as author leave the author field (Fevered Star: file artist tag = author + 5 narrators).
  F44: ABS does not keep the author order (a re-added author lands last), so the anthology rule goes by AUDIBLE's order: Audible's
  FIRST credit 'X - editor' = an edited volume, X is its main author (anthology_editor): never learned as role name (discarded from
  role_credits.json), not removed as 'Audible lists X with a role', first in Audible's real authors (co-author order).
  F48 (user 2026-11-29 'main author first'): ABS orders a book's authors by bookAuthors.createdAt, so a write can never put a later
  author in front. main_author_first: Audible's FIRST credit (an editor by name; any other role = no main author), spelled the same as
  exactly one ABS author who is not first -> abs_author_order unlinks the CO-authors and links them again (two PATCHes; the main author
  is never unlinked; ABS deletes only empty author entries - no ASIN/description/photo - which come back by name), journaled as ONE
  change. Only lib_ok_, trusted Audible match, no other author write in the run, no lock_authors.
  An 'X - author/editor' first credit leads by its name (Datlow). F49: an ABS author that is the book's PUBLISHER (a company name -
  Books/Press/Publishing/... - spelled like Audible's publisher: 'Portal Books') goes when another author remains (publisher_credit);
  the co-author step never adds such names, so it does not come back. A self-publisher's own name never counts.
- **Loop 2026-11-29 F51-F53**: positional_marks - numbered own marks ('Kapitel N') that pair one by one with Audible's NAMED chapters
  (same count, each within 60 s of Audible's scaled start and nearer to its own than to the neighbours) get Audible's names on their
  own times (match_chapters + chapter_check; Insurgent, Tower Lord - an equal count alone never pairs: Song of Susannah 1600 s off).
  F52: Audible's publisher HTML-unescaped (and an existing 'B&uuml;cher' repaired); title 'X Series' = Audible's 'X' with the series
  'X Series' -> Audible's title; series 'Standalone (Novels)' / 'Einzelband' (PSEUDO_SERIES_RE) removed when Audible does not list it.
  F53: Hardcover's release_year already in ABS but fitting none of its editions (The Traitor 1998, editions 2023) -> hc_plausible_year
  (earliest year >= 2 editions share, else Audible's release); the HC year is also taken for a title that search_match_score >= 0.85.
  F57 (loop 2026-11-29, the full dry run caught F41/F53 before any write): F41's earlier year needs MORE editions than Hardcover's own
  year (Grave Peril 3 x 1995 vs 12 x 2001 stays 2001; Prince Caspian 25 x 1951 vs 1 x 1956 -> 1951); F53 repairs only with a clear
  majority (>= 10 editions and 80 % in one year, the stray year at most once) - How Do You Live? 1937 and Heir to the Empire 1991 stay.
  F54: genres that are only placeholders ('Audiobook', 'General') take Audible's category names when no fiction genre maps (On Writing) - only names canonical_genre keeps (F58).
  F55: a partial narrator list is completed with Audible's same recording when the book folder names every missing narrator ('Full Cast'
  is never added). F56: a co-author is also added for the same narrator + title within 5 min (Lucifer's Hammer: Pournelle, 3.5 min).
  F59: Audible's list within 30 s of a list the CHAPTER CHECK wrote (same chapters) is not written over it (Excalibur ping-pong, 3.3 s);
  CHAPTER_CACHE_ONLY=true: chapter_check reads no audio, only cached pauses (daytime checks).
  F61: 'names only' (Audible's names on the file's own marks) needs one mark per chapter - two marks nearest one Audible chapter
  (Steel Gods: an extra mark 16 s into chapter 19 got its name twice) -> Audible's list on the pauses instead.
  F62: numbered own marks that are all at Audible's chapter starts, Audible listing more: Audible's finer list even with generic names
  (Tanya 2: 13 of 16, the numbering was shifted).
  F63: a Hardcover hit that the cross-check names 'other number of the same series' (author ✓) is another book - no review entry.
  F64: author spellings that differ only by a middle initial and share a series are one person (find_author_fixes Proof 3, new rules
  only): 'Michael Anderle' -> 'Michael T Anderle' (Animus, all co-written - Proof 1 never saw one Audible author record).
  F65: a plain ABS number (#3) where Audible says #1.3, the number is free and >= 2 other volumes of the series use #1.x: Audible's
  (Ascendance of a Bookworm P1V3; own reading orders without such siblings stay).
  F66: a subtitle that is exactly the book's own series name (no number) goes too - clean_series_label_subtitle (Thunderhead 'Arc of a
  Scythe', 23 books); 'A Divine Cities Novel' is no exact name and stays.
  F67: a book's ONLY series, named like the book, its only book, Audible lists none (verified recording): removed (Piranesi #1, Addie LaRue).
  F68: hc_year_language_ok without an answer from Hardcover takes NO year (was: taken) - The Crown Tower 2011 (one Polish edition) came
  back in a full dry run when the request failed.
  F69: chapter_check clears a redownload entry's 'incomplete' only when the file is as long as Audible's edition (5 min) - clear_ok;
  fitting chapters alone no longer drop the chain's download order (the redownload.json twin of F50).
  F70: genre cleanup also splits comma lists WITHOUT spaces ('Audiobooks,fantasy,paranormal' from a file tag); junk words count as parts.
  F71: glued_subtitle - no ABS subtitle and the title is Audible's title + ': ' + Audible's subtitle, Audible's title ending in 'Vol./Volume/Book N' -> split like the siblings (Tanya 4-7/11, Konosuba 12); a format label subtitle ('Light Novel', Evangelion ANIMA 2/4) is only cut off. Without a volume number ('Mistborn: The Final Empire') the title stays. Library-wide 8 books.
  F72: Audible placeholder products ('ZZZ – Series Advisor Placeholder', release 2200, sku PL_HLDR_; Dragonsblood B075DPX7B6 on .de) count as not on Audible (audible_placeholder in get_audible_api); a placeholder publisher in ABS is cleared even without Audible (placeholder_publisher). Hardcover title search: a hit that fits only via an ALTERNATIVE title is rejected when the hits hold a book of exactly our title by ANOTHER author of the same family name (hc_exact_title_kin: Dragon's Kin lists 'Dragonsblood'; Todd vs Anne McCaffrey). The same author's exact-title book proves nothing (Hidden Kingdom / Third Kingdom golden). The title alone is searched once more for that proof (the author query hides the other person's book); the edition-title fallback cannot bring a rejected book back; its old Hardcover rating line is removed (HC_CTX['kin']).
  F73: clean_series_label_subtitle also drops 'Series N' without a word between ('Licht-Saga 6', 'Eragon 2', 'Wayfarers 4' - Audible.de's subtitles, 47 books) when the name is the book's own series and N its own number (series_label non-strict); another number or series stays. The old 'Apollo 13' guard (my own, 11-15) now only protects another series/number.
  F74: a co-author Audible lists who is a role name elsewhere (role_credits.json: Stephen King's forewords, Joe Hill) is added when THIS book's Hardcover entry credits them as 'Author' (co_late[2]); library-wide exactly Road Rage (+ Stephen King) and In the Tall Grass (+ Joe Hill); Introduction / Contributor roles (Nightmare at 20,000 Feet, King Noir) stay out. Only an explicit 'Author' contribution counts (replay answers without roles added illustrators); role names are kept apart in aud_auth_r_ and never reach the direct co_ path.
  F75: chapter_check close_tail - a chapter list that stops 5 s .. max(5 min, 3 %) before the file's end gets Audible's ONE extra last chapter when our last chapter + the gap = Audible's last two lengths (+-15 s): Threshold (Unbound 5, a run of 11-26 dropped 'End Credits' and cut 'Chapter 80' 348 s short), Alchemy and a Cup of Tea ('Additional Information'). Any other tail stays (Heaven's River, American Gods: 15-25 min after Audible's end credits = possibly a preview, user 2026-11-29). Also applied to every list chapter_check writes.
  F76: a LAST chapter of length 0 with audio after it ('End Credits' on The Last Druid, 'Outro - Ending Credits' on Demon in White) gets the rest of the file when Audible's last chapter (same name, or both credits) is that long (+-15 s). Other chapters of length 0 stay - they are part markers ('Part 17', 'Fünftes Buch'); dropping them was tried and rejected (user 2026-11-29: part markers stay).
  F77: hc_majority_year - Hardcover's release_year resting on <= 2 editions while a LATER year has >= 10 editions, >= 60 % and >= 5x -> the window's most common year (Royal Assassin 1992 -> 1996, Illuminae 2013 -> 2015, Children of Hurin 2001 -> 2007, Dreams of Gods & Monsters -> 2014, Fall of Hyperion -> 1990); never after Audible's release. Plus: an ABS year that is only Audible's release of the recording (Lockwood 1: 2026, Robots of Dawn: 2024) with an implausible HC year -> hc_plausible_year majority. Library simulation: 19 books, all right; Heir to the Empire / How Do You Live? / Assassin's Apprentice unchanged.
  F78: series_cleanup - an unnumbered series named exactly like one of the book's authors that Audible does not list goes ('Stephen King' on 11-22-63, 'Steven R. Boyett' on Fata Morgana: ABS took the file's grouping tag; the user removed 'Alastair Reynolds' from Eversion the same way 11-25 and ABS never re-added it). Library-wide those 2.
  F79: hc_audible_crosscheck - Hardcover's title equal to the part after Audible's series prefix counts as contained, also ONE word ('Straken' = 'High Druid of Shannara: Straken': the rating had been dropped as another book of the author). Author / number / volume checks unchanged.
  F80: subtitles - one naming the title's own label with ANOTHER number ('Publisher's Pack 3' + 'Publisher's Pack 1') -> Audible's subtitle of this recording, else none; marketing words 'explosive new' / 'new novel in the' (Iron Gold). Library-wide exactly those 2. Log reason per case (sub_why_).
  F81: chapter_check classify - marks at Audible's starts but FEWER own story chapters than Audible's (credits / excerpts not counted) go to the pause check instead of 'ok' (Shorefall: Chapter 9 and 16 merged into 8 and 15); decide() / F62 decide there. 71 books, 62 need their pauses read (night window).
  F82: 'tmpfile' review entries are swept once the temporary copy is gone (review_sweep kind 'tmpfile'); an already excluded temporary copy still in the folder keeps the entry (re-added each run). The Hyena and the Hawk: file gone, entry was stale.
  F83: chapter_check parts_out_of_order - chapters that are merged part files '[NN-MM]' out of their sorted order, with Audible's lengths fitting the SORTED order (>= 70 %) and not the current one (<= 40 %): the audio plays its parts in the wrong order -> redownload flag (kind chapters), no write. All 7 DemonWars dramatized books (chain told 2026-11-30 10:35 with the cut points); GraphicAudio Stormlight not on Audible = unchecked.
  F84: the subtitle cleaner (clean_series_label_subtitle) also runs for books without a usable Audible product (no ASIN / other edition / skip_meta): Malice 'Le Livre des Terres Bannies 1', The Great Cleric 5 'The Great Cleric, Book 5'. File-tag guard and locks respected. Library-wide those 2.
  F85: clean_series_label_subtitle checks the rest once more after a trailing bracket label was cut ('Multiverse Space, Book 1 (Dimension Space, Book 4)' on Multiverse Space #1 + Dimension Space #4 -> ''; Infinitude, Magnitude, Fortitude). Sub-series labels stay.
  F86 (code loop): abs_author_order - the first call (main author only) is guarded; on an error / timeout the full old author list is linked again before giving up (a timeout after ABS took the call left the co-authors off the book, unjournaled).
  F87 (user 2026-11-30): 'Classics' only on books first published before 2000 (abs_series.modern_book / CLASSICS_CUTOFF): dropped in the series genre task (final pass, kept in the series drops) and never re-added by the book step (rebuild extra_drop + added genres).
  F88 (code loop): series_cleanup folder rule - the folder series is not added again when the book holds it under its canonical name ('Drenai' via the alias list for Audible's 'Drenai [publication order]').
  F89 (user 2026-11-30): Audible's summary does not win when it is the summary of ANOTHER library ASIN too (summary_of_other_asin: Rise of Endymion = Fall of Hyperion's blurb, Bookworm P1V2 = V3's) and the book has an own text of minimum length.
  F90 (code loop): add_review in a TEST run writes nothing to review_queue.json (rule of 2026-11-26, so far only in chapter_check); a test run's entries live in DRY_REVIEW (memory) so group_confirm still previews (Realms of War golden); group_confirm writes the review file only in a real run.
  F91 (code loop): extract_volume / series_key accept None (fuzz over every title, subtitle, series and author name of the library + odd inputs: these two raised on None).
  F92 (code loop): normalize_title_text / series_key normalize to NFC first - a decomposed umlaut ('Gefa\u0308hrten', file tags / macOS names) compared unequal to the composed one.
  F93 (code loop): lock_metadata ('only ratings', README) keeps the description TEXT - no Audible / Hardcover summary replaces it, no junk text is emptied; the rating block is still renewed (body_lock_).
  F94 (code loop): expand_locks(lock_all) = every lock (+ description / tags / subtitle) - lock_all ('skip completely') was honored by the scan only; chapter_check, merges, author fixes and the rating passes check single locks.
  F95 (code loop, cleanup): dead code removed - series_number_loose, process_library (no caller since batch A3), chapter_audio.refine (2026-11-26 experiment, never called; the 'middle of the pause' rule is what runs).
  F96 (code loop): name keys never empty - a name in another script ('花澤香菜', 'Иван') folded to '' and two different such narrators / authors 'matched' (same_recording, review_drop_applied and 13 more name-set comparisons); unused leftovers (norm_n, start, ids_k) removed.
  F97 (code loop): abs_series.name_key = THE person key (letters with folded accents; a name in another script keeps its own characters) for every narrator / author comparison and dict key (31 places: narr_fold, _first_author, joined-narrator dedupe, language_verdict, co-author / SOLO_AUTHORS / SERIES_AUTHORS ...). Different such names no longer collapse to '' (narrator_canonical could give one narrator another's spelling).
  F98 (code loop): genre_key keeps a genre in another script ('歴史', '軍事' from file tags) as its own characters - all such genres had the key '' (punctuation-only names stay '').
  F99 (code loop): abs_series.plain_key (letters + digits, accents folded; another script keeps its characters) for the 3 publisher comparisons of the match evidence - two Japanese publishers were 'the same publisher'; genre_key = plain_key.
  F100 (code loop): map_language - 'und' / 'mul' / 'zxx' = no language (None), region forms ('en_GB', 'English (US)', 'de-AT') map by their base code.
  F101 (code loop): chapter_check's comparison step has a per-book guard (one broken book / Audnexus answer stopped the whole run; only the audio step had one); audible_chapters returns None for a malformed answer.
  F102 (code loop): a timed-out ABS write inside the library task is skipped with a warning (lib_update) - it raised and stopped every later step of the task.
  F103 (code loop): remove-ratings / rating-symbol passes skip a timed-out write (ex.map re-raised it and the pass stopped).
  F104 (code loop): abs_apply guards every book - one timed-out request stopped the apply, the rest stayed unapplied and last_written.json unsaved.
  F105 (code loop): web UI background loops (scheduler, Goodreads mode) log each distinct error once (_loop_error) instead of swallowing it.
  F106 (code loop): settings import checks types like the form (numbers / yes-no converted, choices only from their list, wrong types skipped) - an imported 'abc' in a number field made every run fail at its start.
  F107 (code loop): redownload_flag never replaces an 'incomplete' order with another kind - clear_ok (chapters fit, file still short) used to remove the whole order then.
  F108 (code loop): settings import checks the schedule like the form (cron that never fires -> old schedule kept; time HH:MM, days 0-6).
  F109 (code loop): web UI log / progress offset parsed safely (_offset: 'offset=abc' gave HTTP 500); schedule days from the form only 0-6.
  F110 (code loop): results of a library that became EMPTY are pruned when ABS answers total 0 (6 deleted 'Non-Fiction Books' entries stayed in the web UI; a transiently empty answer without total 0 removes nothing).
  F111 (code loop): other_script_pids counts chapter_check.py - a chapter check started outside the web UI did not block the scheduled scan / quick mode.
  F112 (code loop): the library task writes only ITS changes onto merge_decisions.json as it is now - writing back the copy loaded at its start lost a merge / keep decision made in the web UI during the scan.
  F113 (code loop): merge_review.json written by the library task leaves out entries decided in the web UI while the task ran (they came back until the next run).
  F114 (code loop): file_silences returns None (not readable) when ffmpeg fails with nothing parsed - [] was cached as 'a file without pauses'.
  F115 (code loop): moon_rating clamps to 0-5 and treats a non-number as 0 (always five places).
  F116 (code loop): review-list accepts (ASIN / Hardcover) that meet a running scan wait in pending_items.json; the scheduler starts one real single-book run for them once no scan runs (the next normal scan only takes due books).
  F117 (code loop): every review-list job whose decision is saved before its start (title / ISBN / authors apply, series removal, bulk selection) waits in pending_items.json when a scan runs (pend_job) - the entry left the list and nothing was written.
  F118 (code loop): a merge undo whose decision is saved waits as a job when a scan runs (was lost).
  F119 (code loop): when the next job of a chain cannot start (another script runs), the rest of the chain waits in pending_items.json instead of being dropped.
  F120 (code loop): calendar sync needs a readable missing-volumes report (series list) - without it every future release event was deleted.
  F121 (night run 2026-12-01): chapter_audio.decide keeps the file's chapter NAMES when Audible's list is only 'Chapter 1..N' - carried over onto Audible's positions when both have the same count and the offsets drift smoothly (HWFM 9), else the named chapters are kept (The Hobbit); another edition's list / file parts still take Audible's.
  F122 (night 2026-12-01): chapter_check's non-audio 'ok' branch no longer closes 'replaced_file' entries (settled) - only an audio check does (the night run closed 15, the chain dropped their jobs, the audio recheck reopened them).
  F123 (import check 2026-12-01): a Hardcover search hit (search-index document) gets the book's release_year + editions by one extra request - without them every edition check of the year was blind on the first import ('The Invisible Library' 2005 instead of 2014).
  F124 (code loop): start_pending starts the waiting jobs outside _lock (RUNNER.start takes RUNNER.lock -> _lock; holding _lock first could deadlock against a web-request start).
  F125 (code loop): asin_plausibility's narrator check and _author_lane use name_key - a name in another script folded to '' and matched every other such name (wrong ASIN kept as asin_ok_metadata_differs) / gave no author lane.
  F126 (code loop): abs_apply skips journaled empty-author removals (item author:<id>, no key - their library '' broke the ASIN-owner listing and stopped the whole apply), stops cleanly when the owner listing fails, compares tags as a set.
  F127 (user 2026-12-01): strip_series_format / series_key cut a marketing tail of a series name ('The Ten Realms: A Military Portal Fantasy LitRPG Series' -> 'The Ten Realms'; needs A/An + a genre marketing word + Series/Saga/Adventure/Novel - only that one of 829 names) - it blocked the series-label subtitle rule.
  F128 (user 2026-12-01): review list Other "Genre or tag only this volume has" (series_outliers: Young Adult / Children / Tie-In on ONE volume while >= 3 others never have it); Remove writes via abs_apply and stores user_drops.json - never added again (Audible rebuild, theme tags, Hardcover fill, series fill). abs_apply writes tags as tags (inside metadata ABS ignored them).
  F129 (code loop): the dashboard tile "Other" counts F128's outlier list too.
  F130 (code loop): Audible theme tags respect lock_tags (Hardcover themes and the tag cleanup already did); lock_tags in the README.
  F131 (user 2026-12-01): translated light novels keep the ORIGINAL (Japanese) year - no majority correction to the English editions, a Japanese/Korean/Chinese edition year counts for an English light novel, the year never moves later for a light novel (Hardcover often only lists the English translation).
  F132 (code loop): web UI (_save_json) and series task (_save) write merge_decisions.json / merge_review.json through their own temp file (pid/thread) - a shared "<file>.tmp" could mix two half-written files.
  F133 (code loop): an unreadable settings.json is never replaced by the defaults - copy kept as settings.json.broken-<date>, a temporary secret in memory, background saves (scan form, weekly summary) skipped; your own saves (settings page, import, password) still write.
  F134 (code loop): web UI read-modify-write saves (decisions, overrides, user drops, hidden groups, pending jobs, runs) never wipe a file that could not be read - a broken JSON file is copied aside first, an unreadable one is not written until it can be read again.
  F135 (code loop): rw_json - a state file that could not be read AND not be copied aside (I/O error) is not written in that process until a read works again (review.json / redownload.json were replaced by the few entries of one run).
  F136 (code loop): audible_series.json / audible_authors.json that could not be read at the start are not saved over at exit (they held only this run's few names then).
  F137 (code loop): planned-changes files of web UI actions (book page, review list, series page) are named to the microsecond - two clicks in one second shared one file.
  F138 (code loop): the scheduler plans the next scan first and runs its helpers (waiting jobs, quick mode, weekly summary, log cleanup) each on its own - one that kept failing stopped every scheduled scan.
  F139 (code loop): a failing weekly summary is retried at most hourly (it re-read the whole 100+ MB journal every 20 s all Monday).
  F140 (code loop): book_silences - a file that vanished between the listing and the measurement (swap / m4b conversion) gives no pause evidence instead of an error.
  F141 (code loop): chapter_check - the write step per book (chapters, review list, redownload) has its own try: one ABS timeout stopped the whole check and its fingerprints were not saved.
  F142 (code loop): export_review (review.json = the chain's order list) is not written when redownload.json or review_queue.json came back empty although the file has content (unreadable) - the chain would drop all orders.
  F143 (code loop): side effects of F134 closed - the run end always clears the current run (a refused runs.json save left the runner busy for good), calendar_sync never raises on its state file.
  F144 (code loop): page views never break on a save F134 refuses (coverage trend, stale-run cleanup in _reconcile).
  F145 (code loop): match_author - empty parts / empty tokens never count, titles and generational suffixes (Jr, Sr, Dr ...) are no shared name word ("Robert Downey Jr." matched "Harry Connick Jr."). Library: only one author with such a suffix.
  F146 (code loop): the Goodreads ISBN fill has the checks of the Hardcover path (check digit, never an ISBN another book owns).
  F147 (code loop): certainty score - the 10 number points need the SAME series with the same number (any equal number of two different series counted).
  I1 (improvement): the debug bundle parses only journal lines of its own run (substring filter first) - 0.3 s -> 0.13 s per run end at today's 100 MB journal.
  I2 (improvement): web UI results() read once per page view (flask.g) - the dashboard read the 10 MB results.json 5 times.
  I3 (improvement): history() kept while changes.jsonl / undone.jsonl are unchanged (size + mtime) - the history page parsed 70 000 journal lines per view (1.2 s).
  I4 (improvement): source_state.json + Hardcover/Goodreads caches saved every 20 books and at the end of the run instead of after every book (188 ms under IO_LOCK per book, ~1.6 GB writes per 300-book run); history / strikes stay per book.
  I5 (improvement): stale Audible series lists are asked in bulk (50 series products per request, same relationships) before the missing-volumes loop; a product the bulk answer lacks is asked singly as before.
  F148 (code loop): audible_chapters returns None when no entry has a length (an empty list made match_chapters fail).
  I6 (improvement): plain_key / genre_key cached (lru_cache on the string form) - the series task called it 6.7 million times for a few hundred names; series task 32 s -> 18 s, identical result.
  F149 (code loop): book page - Audible's series names go through strip_series_format like the scan (format labels, F127 marketing tail); "Take Audible" wrote the raw name back.
  I7 (improvement): loosely_similar checks the upper bounds real_quick_ratio / quick_ratio before ratio() (218 000 pairs per series task) - identical answers; series task 18 s -> 15.5 s.
  F150 (code loop): the series task stops (writes nothing) when a library cannot be loaded - it rewrote series index, review lists and report without that library.
  F151 (code loop): LISTING_FAILED - a single-book run stops when the library listing (duplicate-guard owners) cannot be loaded, and the missing-volumes report is not rebuilt without a library (the calendar would delete its future events).
  I8 (improvement): pure caches (audible_chapters.json, series_members.json, summary_index.json) written compact - 22 MB -> 6.4 MB for the chapter cache that a chapter run writes ~14 times.
  F152 (code loop): abs_undo skips (and counts) unreadable journal lines - one cut-off line stopped every undo.
  F153 (code loop): jsonl readers skip broken lines one by one (web UI undone ids / book changes, the FILLED_NARR journal scan) - one broken line emptied the whole result.
  I9 (improvement): /api/whatsnew reads the time stamp from the journal line before parsing it - only newer lines are parsed (0.7 s per dashboard view).
  F154 (code loop): scan dialog list - a bare item id gets the library of its known result (always the first library before).
  F155 (code loop): api_status reads the newest run logs by modification time (by name the schemes mixed and old / test logs came first).
  I10 (improvement): run_progress parses the run log incrementally (only new complete lines; all patterns line-local) - 0.35 s -> 0.015 s per poll on a 4 MB log, identical numbers (checked on 6 real logs).
  F156 (code loop): RunManager.start - a refused runs.json save no longer keeps the waiter thread from starting (the run end went unrecorded).
  F157 (code loop): the book page's Audible cache and quick mode's fingerprint save also catch RuntimeError (F134) - niceties never break the page / the new-book scan.
  I11 (user 2026-12-01): failed cover download of a book without a cover -> cover_retry.json; quick mode retries it after 10 min / 1 h / 6 h (once per failed try, stops when the book has a cover).
  F158 (code loop): series task collect_records - one book that failed to load stops the task like a failed library (F150), no work on a partial library.
  F159 (code loop): is_boxset_title - a number chain (11-22-63) is no volume range / box set.
  F160 (code loop): cover retry (I11) - a retry run that ended before the cover step is started again after the next wait step (max 3 starts per try).
  F161 (code loop): locks - abs_apply checks lock_tags (tags) and lock_subtitle (subtitle); lock_metadata (only ratings) now also locks tags in the scan (theme tags).
  F162 (code loop): abs_apply - any per-book error (not only request errors) skips only that book; last_written.json is still saved.
  F163 (code loop): abs_update - tags a tags write YOU undid had added are not added again by scans (_UNDONE_TAGS); your own actions still write.
  F164 (code loop): listing_value(genres) order-free - undone genres in another order are not written again.
  F165 (code loop): missing volumes - a series whose Audible list could not be loaded (error, not 404) keeps its last report entry (gaps / calendar events no longer vanish for a run).
  F166 (code loop): group_confirm journals the ASIN the book had before (ctx abs_asin) - undo restores it instead of clearing.
  F167 (import check): joined_authors_split - author names joined in one field (Cressida Cowell/David Tennant) are split on new/recent books; narrator parts dropped, the rest must be Audible's authors.
  F168 (night task): duplicate_audio - ABS listing the same file (inode) twice after a folder move: abs_ratings counts it once + review (duplicate_file), chapter_check skips the book (no redownload).
  F169 (code loop): chapter_audio.audio_files returns None for a duplicated file (no doubled pause timeline).
  I12 (improvement): quick mode writes the outcome of every due poll (busy + which processes / listing failed / checked + counts) to cache/quick_state.json.
  I13 (improvement): redownload_flag never hands on a book whose file ABS lists twice (after F168).
  F170 (import check): marketing_subtitle - a subtitle that is only a series marketing tail (A Military Portal Fantasy LitRPG Series) goes like a generic one (new/recent books).
  Parallel review 2026-12-02 (6 reviewer agents, every finding verified; F188 dropped - the stale owner helps a golden case):
  F171 rw_json(track=False) for incidental reads (export_review) - the merge base no longer moves, other processes' books are kept.
  F172 match_author substring only on whole words ('Ian Banks' != 'Brian Banks').  F173 two-digit release years: pre-orders are 20xx.
  F174 F135 block also when an OLD .corrupt copy exists (only copies of this process count).  F175 learned Audible series/author caches unioned with the file at exit.
  F176 series_genre_fill rebuild respects lock_genres/lock_all/lock_metadata; never an empty genre list.  F177 apply_merges updates the in-memory series (no flip-back).
  F178 kept_apart(): keep/undone decisions hold in both directions (series + authors).  F179 '(Abridged)' stays in series names (edition).
  F180 chapter_check keeps a file print only for books really checked.  F181 no Audnexus list cached 1 day, not 30.  F182 lost chapters counted by position.
  F183 abs_undo skips when the current value cannot be read.  F184 a refused ASIN write (undone ASIN, ABS error) is not used for the book.
  F185 old Audible rating line of a rejected product is removed.  F186 only written theme tags count for the Hardcover theme step.
  F187 queued manual updates keep their old fingerprint until processed.  F189 'check again without override' drops the ASIN/link override.
  F190 review list 'apply' on kinds nothing writes keeps them open.  F191 ABS read failure keeps the entries open.  F192 whatsnew banner time zone.
  F193 language entry leaves the review list when set.  F194 undo runs never labelled test run.  F195 Goodreads mode back-off + LIBRARY_IDS.
  F196 progress parse under a lock.  F197 Stop of a run started outside the web UI.  F198 run end clears only its own record.  F199 history page reads the journal once.
  F200 follow-up jobs wait in pending_items.json (survive a restart), started one by one.
  Parallel review round 2 (5 reviewers; 1 finding rejected: tag_cleanup removes Audible category copies by design):
  F201 meta follows the written values after the main Audible write (abs_update(written=)) - later writes journal the right old value, undone genres stay away.
  F202 NEW_PENDING only ends after a written sync.  F203 FILLED_NARR only after narrators were written.  F204 lock_subtitle net before the main write.
  F205 rating-only pass: a deleted book is skipped, not a strike.  F206 author proofs 1-3 use kept_apart.  F207 'merge' decisions hold in both directions.
  F208 fold_accents folds ø ł ß æ œ đ þ.  F209 clean_title_sim: a shared 'Series:' prefix with different rest is no title match.
  F210 sibling series: a failed request is not cached.  F211 a 429 of a minor store does not discard the preferred store's product.
  F212 match_chapters copies names by position only when the marks pair.  F213 opening credits missing: chapter 1 keeps its name.
  F214 Audible entries of 0 s are left out of the alignment.  F215 chapter_check clears an 'incomplete' order when the file is fine.
  F216 redownload orders of deleted books removed.  F217 duplicate_file entries swept.  F218 apply of an author ORDER change uses abs_author_order.
  F219 quick mode: lock_all books are never 'new'.  F220 an emptied number setting keeps its value.  F221 book page: newest test-run plan by time.
  F222 settings import keeps notify_events.  F223 quick mode marks replaced files 'tried' only when the chapter run started.
  Parallel review round 3 (ping-pong, concurrency/restarts, input shapes, user flows, performance):
  F224 Stop drops the follow-up chain again; a pending job leaves the file at its run END (restart-safe); running() covers the run-end window.
  F225 last_written.json merged between processes; the GR process no longer writes it back; abs_undo forgets each undone field at once.
  F226 journal_last skips undone writes.  F227 reapply: a refused / skipped re-apply accepts the current value (no re-check every run).
  F228 new_pending.json saved per book.  F229 GR mode skips lock_all books.  F230 match_author: same name in another script matches.
  F231 podcast items left out.  F232 a library deleted in ABS is no load failure.  F233 tidy: one entry per series name.  F234 Hardcover null authors.
  F235 web series page number anchored.  F236 undone description texts / chapter lists are not written again.  F237 'remove ratings' holds until due.
  F238 test-run override never used by real runs.  F239 undoing a manual / review ASIN drops its override.  F240 an undone merge's alias is not written back.
  F241 apply/undo with skipped changes -> warning (exit 2); review title 'old' read from ABS.  F242 subtitle lock button = lock_subtitle.
  F243 list-mode label.  F244 hidden volumes / series not in 'new volumes'.  F245 'take Audible' description keeps the rating block.
  F246 a write that timed out after ABS took it is journaled.  F247 temp file removed after a failed write.
  I14 Hardcover without random extra wait (user OK 2026-12-02; ~12 min per full run).  I15 summary phrase sets cached (146 ms -> ~11 ms per call).
  I16 series_key lru_cache, name_relation / loosely_similar length bound first.  I17 journal offset index (book page 258 ms -> 1.6 ms, run history page too).
  I18 search box: cached row list instead of reading results.json per keystroke.
  Parallel review round 4 (ASIN matching, per-field rules, series task, web UI, review of today's own diff):
  F248 folder number that is part of the title ('1636 - ...') is no series number.  F249 language consensus: a series agreeing with the current language keeps it; 'Full Cast' no narrator evidence.
  F250 sub-series continuation only for a real sub-series.  F251 case-variant author rename skips spellings held by locked books.  F252 rebuild_genres idempotent (implicit Fantasy).
  F253 role-credit removal updates the in-memory authors.  F254 French elision does not make English names foreign.  F255 test-run values kept apart (ov['test']; replaces F238's test_only).
  F256 narrators copied from Audible stay out of meta (no self-evidence).  F257 pend_job never merges into the running entry.  F258 F227 accepts only an undo refusal (ABS errors retried).
  F209 taken back (no effect on its case, lower scores elsewhere).  F259 search uses the folder narrator when ABS has none.  F260 an unconfirmed hit never ends the search / beats a confirmed one.
  F261 initials are no shared name words.  F262 other-edition ratings fallback: same language, kept across later searches.  F263 alternate-store link not for a product judged wrong.
  F264 Stop sends no error push.  F265 schedule time validated, next_run_time never raises.  F266 header pill for outside runs.  F267 German field names in history search.
  F268 dashboard review count like the review list.  F269 Hardcover cross-check: titles equal up to their numbers = another volume.  F270 series-label subtitles dropped on new books.
  F271 ISBN groups: English books only 978-0/1, 979-8.  F272 Goodreads ISBN group check.  F273 late co-authors start from the written authors.
  Parallel review round 5 (Hardcover/Goodreads, description logic, two data audits, own diff):
  F274 Goodreads: another volume is never the book's page (page + list path); a cached page that no longer verifies is dropped with its old line.  F275 Goodreads redirect hit checked like a page.
  F276 a Hardcover candidate you discarded on the review list is never used.  F277 a dropped Hardcover hit is no 'found' (re-checked), rating-only pass drops cache + old line.
  F278 a CACHED Hardcover id waives only the title, not the number / volume checks (German books).  F279 one half-up rounding for number and symbols (89 blocks showed 4 1/2 stars at 4.2).
  F280 no 'Goodreads (0):' header.  F281 recycled lines follow current labels / symbols; below the minimum count no old line.  F282 legacy '**Audible**' remover anchored.
  F283 rewrite-symbols rebuilds the symbols from the number (5 places).  F284 remove-ratings replaces only the block.  F285 block_lost uses the block regex.
  F286 F170 / F270 subtitle rules only for RECENTLY ADDED books (lib_ok_ included NEW_RULES_LIBRARY: ~305 library subtitles would have been cleared at the next full scan).
  F287 hidden series 'lib|name' in 'new volumes'.  F288 subtitle lock display with lock_title.  F289 locked case-only author spellings leave the per-book fixes too.
  F290 Hardcover other volume / discarded: no review question.  F291 Goodreads line without cache goes after 2 misses.  F292 single-book runs only in configured libraries.
  Round 6 (2026-12-02): F293 chapters/replaced_file is fix=user in review.json (the chain loaded books again after its own swap).  F294 core_len: Audible extra chapters (preview, credits) are no missing time.  F295 full-length file: incomplete order becomes chapters.  F296 chain_split: skipped / not_better / replaced re-flagged = gave up.  F297 NARR_PLACEHOLDERS (Full Cast, Various) no narrator evidence.  F298 decimal volumes (Vol. 4.5).  F299 other-edition fallback without runtime: most rated, never a split part.  F300 ISO date keeps its year.  F301 Historical next to Historical X dropped; Military Sci-Fi synonym.  F302 single-book filter never empties ONLY_ITEMS (main took it for a full run).  F303 gr_volume_conflict: only volume WORDS (Metro 2033).  F304 gr_gone_ only when the cached page was loaded and rejected.  F305 rating-only pass drops a line without a new rating.  F306 remove-ratings splice top/bottom.  F307 marketing subtitle the run ADDS to a library book is cleared.  F308 absent counts as miss.
  Round 6b: F309 folder series not added next to a longer spelling of it (Unsouled: Unwind Dystology + Unwind -> #5); continuation skips a sub-series named umbrella + words.  F310 offset rule only when S sits inside U (Stolen Heir FotA #4).  F311 gap report expands packs 1-2.  F312 new-book author cleanup keeps a co-author of > half the series (Galactic Breach).  F313 split part (Part N of M) never scores 1.0 against the whole book.  F314 roman numerals / number words / Band-Teil-Tome volumes.  F315 bundle series named like the book (Cujo / Rattlesnakes).  F316 topic leaves and non-fiction roots are no genres; bare Children ladder no audience; Ghosts = theme.
  Round 7 (2026-12-02 night): F317 DRY_RUN quick mode tries a new book once.  F318 quick mode: another folder behind an entry is no in-place swap (no chapter check).  F319 word/roman volumes only without a digit volume and never from a subtitle (Side Colors II).  F320 gr_volume_conflict: bare numbers count, a number anywhere in the other title is shared.  F321 core_runtime: abs_ratings incomplete check without extra chapters.  F322 cache_rejected reset per lookup.  F323 review.json fix from all entries.  F324 Young Adult from bare ladders stays; Mythology no topic.
  Round 7b: F325 confirm dialog: Enter follows the focused button.  F326 NUM_MIN / num_ok for settings form + import (BATCH_SIZE >= 1, ABS_TIMEOUT >= 1).  F327 invalid cron keeps the old schedule, the rest of the section is saved.  F328 Ignore acts at once on the problem list / start dialog.  F329 reopen_failed_review: a review-list apply with rc 1/3 reopens the entries it did not journal.  F330 series rename stops when ABS could not read a book.  F331 title_series_tail named(): series_key of the label (Roar (Stormheart #1)).  F332 promo: soon to be a major motion picture, preorder your copy, Audible Plus sentence.  F333 leading <p></p> dropped.
  Round 8 (2026-12-03 night): F334 abs_apply: only 404 is missing, cover_move via cover_to_metadata, failed cover/chapter writes count.  F335 abs_undo: newest first by ts + journal position (same-second pairs), author ORDER undo in two steps, cover undo skips a newer cover, deleted book / empty-author entries settle.  F336 missing volumes: title owner must share the series author; Audible list with no overlap only as fallback; manga no light-novel volume; NEW_VOLUMES once per ASIN.  F337 round-7b regressions: only Mythology passes the Fairy Tales parent; export kind/reason from the download entry; gr_volume_conflict tok() main title without comma-grouped numbers; RE_CHAPTER_EXTRA in abs_ratings; dry_new only for a started run; reopen only books whose write failed (.failed.json).  F338 chapters: Stardust cut also within 5 min of core_len; same-title marks are poor; off-pause named marks not "kept"; loose_chapters drops 0-s markers.
  Round 9: F339 calendar keeps today's release event; Goodreads mode: lock_all on an existing entry + a pass that records nothing / DRY_RUN = book once per process; TASK_FAILED + LISTING_FAILED = error summary; quick-mode follow-up reloads all libraries for the missing-volumes report; test-run subject.  F340 round-8 regressions: 5xx books in failed_keys, cover_move conflict check, chapter undo-rule skip = conflict (abs_set_chapters None), author-order undo retries + relinks, F338 cut reachable with the new wording, title-owner author check only for one-author series.  F341 merges: decisions against every series of the group, alias cycles removed, case step + merge journal old=case result.
  Round 10: F342 missing-volumes reload skips a 404 library (no error every run); author-order undo pauses between tries and says if the book may be left with its first author.  F343 language_verdict(abs_dur): same series name decides only for the same recording (+-2 min), > 10 min off = other language edition.  F344 the hreflang link is no unchecked ASIN (only the search decides).  F345 recorder: a REUSE run sends nothing live without RECORD_ALLOW_LIVE=1 (audnexus went live from 25 test containers); _misses.jsonl per run.  F346 one Audible thread pool (connection reuse).  F347 LIBRARY_IDS with ; and spaces everywhere.  F348 bool coercion case-insensitive.  F349 BATCH_SIZE minimum in start dialog / scan form.
  Round 11: F350 round-10 regressions: run_round.sh passes LIVE=1 as RECORD_ALLOW_LIVE (live batches: REUSE=1 LIVE=1); language_verdict runtime rule only with series evidence, <= 10 min = same recording.  F351 covers/tags: an undone cover is not filled again (cover_undone); 1215 px fallback token <asin>@small:<date>, original size retried after 30 days (cover_due); abs_apply updates cover_state (read first, merge-safe); rating tags never blocked by undone tags; user tag drops respected by manage_tags; Audible ladder names are known categories.  F352 descriptions: SUMMARY_INDEX only from the used store answer (publisher text); _SUM_HEAD rebuilt when the index grows; b_lang falls back to Audible language (6 books imported without language never got Audible text); series label in Audible title no difference (Changes); F89-kept text not replaced by Hardcover/junk rule; keep_rating_block without empty line.
  F353 (round 12 own diff): index_summary() also for the preferred-store answer (F89 was off for most new books); b_lang = own text language before Audible language; _SUM_HEAD lookup under the lock; manage_tags strips a ladder name only for the book whose ladder has it.
  Round 12: F354 ratings: volume conflict after a failed search takes nothing from the other volume (review entry); recycled lines below RATING_MIN_COUNT dropped; the cached Goodreads id is no list confirmation, a rejected cache row is not taken; a failed preferred Audible store -> its web page, not another store.  F355 UI: series rename keeps the target entry number; remove_series decision reopens on a failed apply (mid in plan); hidden volumes can be shown again; discarded books not on the chain gave-up card, no double count; _reconcile ignores the UI own child.
  Round 13: F356 round-12 regressions: F89 only against other LIBRARY ASINs with another title, index_summary only for the own product; volume-conflict drop not with lock_asin / an ASIN override, no review entry for a related edition; preferred store 429 raises, web fallback only .com/.de; manual Goodreads link confirms list rows (GR_CTX manual); b_lang = same recording Audible language first; gave-up books stay in the queue (discard button), badges count books once; day chapter checks CHAPTER_CACHE_ONLY.  F357 Hardcover: cross-check without clean_title when both tails differ; a rejected ASIN is not passed; ASIN/ISBN sure match needs title >= 0.85 or a passed cross-check; your discard holds without the cross-check; search hits get cached_tags, a failed editions request = no year; translation-year language check also for 2 editions.  m4b catch-up (outside repo, 2026-12-03 02:25): 02:00-05:30 window + end estimate, 15 min busy wait, ABS chapters saved with the originals, scan / setchapters failures logged.
  Round 14: F358 own-diff regressions: review badges (a comment had swallowed the keys); cross-check keeps the head score, only the other-number gate uses t_gate_; quick-mode chapter checks read the swapped file by day; only an ASIN proven another book (aud_other_book_) is hidden from Hardcover; GR manual from ov; rebuild_genres drops Historical next to Historical X and topic leaves of the book ladders.  F359 abs_series: number_shared_titles one rename per book from original titles; rarity counts locked books; a dry run writes no series_index.json; foreign_series_books skips locked series and honours decisions under an older series spelling; outliers once per book.
  Round 15: F360 aud_other_book_ reset per book (it stayed True for every later book of a worker); the topic filter never empties the genres and the book step never writes an empty genre list (King Noir, Danse Macabre); rebuild_genres dedupes by canonical name (Sci-Fi next to Science Fiction).  tests/test_behaviour_r15.py: 11 behaviour tests (undo order, failed review reopen, chain_split, export fix/kind, remove-ratings splice, settings import, review badges, rating block round trip, summary index + F89, volume/genre tables) - checked against 27 deliberate breaks.
  Round 16: F361 topic fallback only when Audible gives no genres (idempotent); tests/test_behaviour_apply.py (7 abs_apply behaviour tests); tests set CONFIG_DIR unconditionally (the image sets /config).  F362 chapter check: stale old chapters on a complete file are no download order (Goblin Emperor); an intro-shifted Audible list only after the pause check ran; big_evidence counts SF sub-genres without a canonical name (First Contact, Space Exploration); genre_series writes no order-only change; tests/test_lint_comments.py flags trailing comments that swallow code.
  Round 17: F363 round-16 regressions: the shifted-list deferral only when the audio was not read (a real pause mismatch writes as before); the SF evidence only for First Contact, never on LitRPG.  F364 Hardcover special / anniversary / deluxe editions are no main book, a cached 0-rating special edition is searched again (The Hidden Kingdom; hc_golden updated); descriptions: links unwrapped, hard-wrapped lines joined; Historical Fiction > Exploration & Discoveries is no genre.  F365 LOOKUP_HITS audible -1 until a counting search starts (no 90-day not-on-Audible after failed lookups); rate limits also counted per book; abs_updates / th_ok_ reset per attempt.
  Round 18: F366 round-17 regressions: edition labels in their own RE_HC_EDITION (an ABS anniversary-edition title no longer switches off the format checks); a pause verdict "kept" is no raw Audible write. Fresh eyes: an audience genre (Young Adult / Children) is no series majority unless the book's own ladders name it (188 adult books got Young Adult via genre_series - data reset needs the user); glued sentences in descriptions get their space (39 books).
  Round 19: F367 round-18 regressions: the "kept" pause verdict only for the names case (poor length lists still get Audible), the log names the real verdict; German audience roots for the fill rule. Fresh eyes: a numberless title is its series number for the Goodreads volume check (Heretical Fishing 1 had book 6 page, 4 more); Audible PDF shop notes removed (46 books); real line breaks / U+2028 in descriptions become <br>.
  Round 20: F368 Goodreads series fallback only against the MAIN title (Goodreads numbers some series differently: Passage to Dawn = Legacy of the Drow #4), x.0 numbers = integers; Military next to Military Fantasy / Military SF goes (rebuild + normalize).
  Round 21: F369 the Goodreads parenthesis number counts when it names one of the book's OWN series (The Remaining: Trust #7 vs "The Remaining (The Remaining, #1)").
  F370 authors/narrators: role credits on this product match by word set (Mitz Mitz Vah = Mitz Vah - illustrator); narr_fold collapses a doubled word (Patricia Rodriguez Rodriguez); narrator writes: Various & co. never next to real names and alone become Full Cast (Full Cast itself stays, also next to names).
  Round 22: F371 a name without own books credited on a minority (< half, series >= 4) of the series is not added as co-author (Yusuke Shiba on Slime 3) unless Hardcover credits them.  F372 round-21 regressions: narrator_canonical prefers the spelling without a doubled word; the Goodreads parenthesis number only for whole numbers >= 1 (Witcher prequels 0.1/0.5); narrator placeholder normalisation only for cast placeholders (Various -> Full Cast), single-reader placeholders write nothing, your own sources (applied/review/manual/book_page) untouched.
  Round 23: F371 taken back (it refused real co-authors on their first shared volume: Janci Patterson, Sarah A. Hoyt ... to catch one illustrator).  F373 the recent-book series-label subtitle rule only clears a label of the book's OWN series (Duchy of Terra #8 lost its sub-series subtitle "Shadow of Terra, Book 2").
  Round 24: F374 label_names_other_volume(): the recent-book series-label subtitle goes unless its NUMBER is none of the book's series numbers (sub-series / other series stay: Shadow of Terra 2 on Duchy of Terra 8; own labels go: Safehold, Peter Grant 2 on Rivers of London 2) - F373 had kept ~55 own labels.
  F375 (round 24 fresh eyes): Short Stories / Anthologies never from the series fill (8 novels); no further fantasy sub-genre from the series when the own Audible ladders name one (Epic Fantasy on 20 Urban Fantasy books); "The X" folder = Audible's "X Series" (Book of the Long Sun). Data: City of Illusions omnibus subtitle cleared; Green Bone Saga 0.5/0.75 from the folders; Duchy of Terra 8 subtitle restored.
  Round 25: F376 label_names_other_volume = any label number that is none of the own (Chainfire Trilogy, Part 2 ... Book 10 stays); the fantasy sub-genre block only for a real "Fantasy > X" ladder (not Zeitgenössische Fantasy / Fairy Tales).  F377 fill_one never adds Historical next to Historical X or Military next to Military X (the flip went on in every run); CSV-doubled quotes in description text (not in attributes).
  Round 26: F378 chapter_audio names-only branch: mark 0 takes the name of the chapter that fills most of it when the nearest Audible chapter is a short (< 60 s) intro no other mark uses (Mavericks / Ibarra / Remaining: Allegiance lost "Chapter One"; 67 books simulated, only mark 0 changes).  F379 user_drops "authors": an author you removed is never added again by the co-author rule (Shiba on Slime 3, Nergiz on Casual Farming 3).
  F378 final: first chapter of >= 60 s that is no front matter (RE_FRONT_MATTER, no Part/Book N); 3 pre-deploy reviews.
  F381 (round 27): the series genre fill's 'own fantasy sub-genre' block reads the ladder leaf in context (ladder_leaf_genre: Fantasy > Epic = Epic Fantasy).
  F381b: narrowed after pre-deploy review - only Epic/High from the series is blocked by an own in-context sub-genre (not by 'Fantasy > Epic' / 'Romance > Fantasy').
  F382 (round 27): subtitle rules of a new import also judge with Audible's numbered series when the folder series has no number. F383: own-series label with a Roman number ('Dark Tower V') goes.
  F384/F385 (round 28): credits / 'Chapter One' Audible lists count as unnamed (own names kept); long Opening Credits in mark 0. F386: new-book author cleanup keeps an author Audible names plainly (Faithful / Stephen King). F387: co_close_ also for co-authors with own books.
  F388 (round 29): year of a date in any form ('December 28, 2016 (05-16-23)'). F389: Hardcover-confirmed current ISBN kept (no audio fallback), ISBN_OWNERS follow replacements.
  F390 (round 29): a book without language (no file tags) is searched in its first author's library language (>= 2 books, 90 %). F391: web-scraper ASIN hits are unconfirmed (review list).
  F392 (round 30): rejected Hardcover line goes also when the right book has 0 ratings. F393: drop_duplicate_series log no StopIteration.
  F394 (round 31): watch_changes notes the new reference on the item; LAST_WRITTEN 'ours' only when one() processes it; reverted items keep the old fingerprint.
  F395 (round 31): Audible data from the web page (no 'summary' key, API down) - no Hardcover description and no junk emptying in that run.
  F396-F398 (round 32): cover apply with 1215 px fallback; remove_outlier plan has mid; GENRE_CTX Fantasy/Romance > Contemporary, Romance/Mystery/Thriller > Historical.
  F399: Historical Thriller in the 'bare Historical goes' sets; a cover backup of the run is never overwritten (retry after timeout).
  F400 (round 33): abs_link_order - apply / undo / abs_author_order use the two-step write also for a renamed / added first author. F401: store-preference fallback judges the other store's language (lang_conflict_pre / language_verdict).
  F402 (round 33 review): abs_update writes a new / renamed FIRST author in two steps (first alone, then all) and restores the old list on failure.
  F403 (round 34): review_sweep keeps 'chapters / replaced_file' unless chapters were written. F404: abs_ratings scans by day CHAPTER_CACHE_ONLY (not quick-mode new books).
  F405-F409 (round 34 sample): AudioBB junk genre; bare Fantasy + bare SF keep the book's OWN SF (never added); description lead (stray ']', foreword-PDF / re-recorded notes); ('(Narrated by X)' title rule reverted: edition labels are wanted); no day-time 'no chapters' review entry when pauses are cache-only.
  F410-F417 (shadow test, titles): folder spelling -> Audible's title (folder_title_spelling, strict), ' - ' taglines, folder number prefix (folder_prefix_title), ' - ' label tails, own_volume_conflict (Konosuba / Mynoghra), folder number never 'disproved', subtitle from a sure Hardcover title tail, harmonize never takes 'X - Volume N'.
  F420-F426 (shadow test, genres): LitRPG / Light Novel from Audible text, publisher, Hardcover votes (>= 2, or 1 + a second hint) and the series (genre_hints, hint_votes); single-step Audible leaves (Satire); no-genre fallback + German audience roots; theme tag Magic removed for good (user 2026-12-03).
  F430-F437 (shadow test, people / search): Full Cast as narrator evidence + Audible's narrator list for placeholder-only books (user 2026-12-03); umlaut transliteration in match_author; ' - ' folder titles in search / co-author checks; id_aut role names; author as narrator; author language written (>= 3 books, 100 %, user 2026-12-03); exact listing first.
  F427/F428/F438 (round 35): every hint genre survives the cut (LitRPG + Light Novel); hc_other_work 'joined' rule on full titles only (Percy Jackson and the ...); author language not written when the book's own text is another language.
  F440-F448 (shadow test 2026-12-03, folder-only library = ABS without file tags): F440 a sure Hardcover match fills an EMPTY year
  without the Audible cross-check (no ASIN / other edition; hc_fill_year: same checks). F441 its print ISBN without an ASIN (hc_isbn_sure:
  known language, not ISBN-tied). F442 hc_replacement_isbn: non-audio editions by readers, ISBN-10 'asin' = print, no-language editions
  whose group fits. F443 hc_other_work: spin-off (Ex), numbered volume of our unnumbered title (Casual Farming 2, Weathering manga),
  joined title (Tom Sawyer und Huckleberry Finn). F444 an ASIN hit with 0 ratings: the title search's rated book wins. F445 details
  (narrators/publisher/year/abridged) also within 2 % + shared narrator (same_rec_rt unchanged). F446 editions earliest-first; F447 the
  language check asks the year's editions. F448 year from an edition-title hit / alternative title + author (translations), not collections.
  F450-F457 (shadow test P5 2026-12-03, first 400 folder-only books): F450 a new book's Audible subtitle is judged with Audible's series of
  the verified recording too (new_book_subtitle: 'Discworld, Book 4' on Mort in the folder series 'Death', 'Harry Potter 4') - only an
  Audible series that is the book's own label under another name (number of the folder series, 'Discworld: Death', an edition of it);
  sub-series labels stay (F373: 'Forgotten Realms: Transitions, Book 2' on The Pirate King, Homecoming on Maestro / Hero); F451 the
  identity switch keeps this run's publisher / year / subtitle, its subtitle passes the label / marketing checks (identity_subtitle) and its
  genres come from the rebuild (hints, ladders, Classics cutoff) - The Two Week Curse, Tanya 10 / 14; F452 series_cleanup replaces the
  folder series by Audible's longer name of it instead of adding it ('Expert System' -> "Expert System's Brother", folder_series_of);
  F453 Hardcover's featured series is not filled when it is Hardcover's own title or another language's work (hc_series_foreign: Alice im
  Wunderland); F454 a new book never takes Audible's bare series name as title when that drops its volume ('Hell Mode - Volume 1'); F455
  Audible's appended ': <series label>' is cut for new books ('Sea of Swords'); F456 every skip of the Hardcover year is logged
  (hc_year_skip_reason); F457 a light novel's Hardcover year before all (translation) editions is plausible (Tanya the Evil 3-6).
  F460-F465 (shadow test P6 2026-12-03, folder-only imports): F460 a new book keeps its (folder) title when Audible's title is a series
  name (+ own number, also Roman) + ':' / '.' / ' - ' + that title ("Ajax's Ascension: The Baron", 'The Dark Tower VI: Song of Susannah',
  'Drachenelfen - Die letzten Eiskrieger'), or only an own series label ('Dark Tower IV' + subtitle 'Wizard and Glass': no subtitle then;
  'The Dark Tower III' stays) - series_prefix_title / label_title_keeps; F461 title_drops_volume also for the first words of a series name
  (Audible's 'Mushoku Tensei' of 'Mushoku Tensei: Jobless Reincarnation' #20); F462 one word Audible cut short takes the folder's spelling
  ('Reincarnatio'); F463 clean_series_label_subtitle: a dangling ' -' ('Das Geheimnis der großen Schwerter 2 -'), own labels joined by
  ', ' (joined_label_parts; new books: one own label + labels of Audible's series of the recording - Confessor 'Chainfire Trilogy, Part 3,
  Sword of Truth, Book 11'), own label + ': Parts N and M' (The Wandering Inn); F464 a new book's only Audible main genre that Hardcover's
  readers contradict (Steelheart 'Romance', Outcast of Redwall 'Contemporary Fiction') -> Hardcover's Fantasy / SF (hc_main_genre_fix);
  F465 Hardcover search without an audio edition label ('Booktrack Edition'), the top hit's rejection reason in the INFO line.
  F466 F460 keeps Audible's 'Series: Title' when the series' other library volumes mostly (>= half, >= 1) carry that prefix
  (series_prefix_siblings over SERIES_BOOKS: The Remaining, Syl, Space Team ...; Ajax's Ascension / Drachenelfen stay stripped).
  F470-F476 (main-library dry run 2026-12-03, 3338 books, 13 wrong writes): F470 single-step leaves (single_step_ok, book step + series
  fill): never Women's Fiction / Medical / Scary Stories; Sagas / Contemporary Fiction / Psychological / Political not on fantasy / SF /
  LitRPG books, Magical Realism not on LitRPG / light novels (Satire, Animal Fiction, Religious Fiction, Sagas on Follett stay); a leaf the
  book has stays. F471 Audible's 'Fantasy > Epic' is not ADDED to a book with an own other fantasy sub-genre / Cozy, nor next to humour
  (EPIC_BLOCKERS / EPIC_HUMOUR: Shepherd's Crown, Bookshops & Bonedust; LitRPG / light novels keep it). F472 label-shaped subtitles with a real head stay (label_subtitle_keep: edition
  note '(20th Anniversary Edition), ...', 'An Illustrated History of ..., Volume One'; Tai-Pan keeps 'The Epic Novel of the Founding of
  Hong Kong'). F473 the hint cut never drops an audience genre. F474 no Children's Audiobooks shelf next to Young Adult (Mockingjay).
  F475 a last paragraph of Audible's summary that is only a reading / running-time note goes (Lichtbringer, Schattenblender).
  F476 F464's dropped genre is a series drop + 'hcfix|<key>' mark in genre_series_drops.json (the series task keeps the mark) - both
  rebuilds no longer add it back. The Wandering Inn (Rewrite) 2017 -> 2018: Hardcover changed its record (same id, slug -2017 -> -2018),
  no code flip; tests/test_shadow_p7.py.
  F477 (import 2026-12-04, Murtagh): German shop lines ('Deutsche Ausgabe', 'Das große neue ...abenteuer', Spiegel-Bestseller) are marketing subtitles; German 'Roman' generic like 'A Novel'.
  F478 (round 39): chapter_check closes 'no chapters'/'a single chapter' entries once the book has chapters (chain download order); 'few pauses' cut only for files not replaced. F479: single 'accept' of a title proposal uses the current ABS title.
  F480 (round 40): rating_only_pass ignores the stored Audible product of a removed / replaced ASIN (other_edition keeps it).
  F481 (round 41): find_author_fixes follows a target that is itself fixed to the final spelling ('By:' credit chain).
  F482-F484 (round 42): late-answer check compares descriptions via normalize_desc; abs_apply writes a 2-step series merge in 2 PATCHes; abs_apply waits for ABS scans.
  F485 (import check 2026-12-06): series-label title cut also for '(Vol.5)' / '(Book 5)' (Teresa). F486: an unnumbered Audible series that is only the plain form of an edition-marker series of the book is not added (The Cosmere / [Dramatized Adaptation]).
  F487-F489 (round 44): joined author who also narrates stays if Audible lists him as author; language after an ASIN replacement only from the new product; language_verdict ignores placeholder narrators.
  F490/F491 (round 45): failed Hardcover print-ISBN query -> no audio-ISBN fallback in that run; LN evidence (F457) also in the year majority correction and hc_fill_year. EMBED_NEW_BOOKS (2026-12-06, user): quick mode embeds the final metadata into new books' files (embed_new.py).
  F492/F493 (round 46): subtitle locks win before the embed subtitle clear (book step + end-of-run re-clear); abs_undo settles 'file_tags' entries. Embed review fixes: every open review kind except 'hardcover' blocks, kept guard subtitle never embedded in that run, failed rescan after an OK embed = embedded.
  F494-F496 (round 47): ISBN-field ASIN hint rejects other volumes / languages; only a written hint ASIN is used; identity markers (IDENTITY_META/DESC) saved only after the write succeeded.
  F497/F498 (round 48): series_cleanup's ADD respects covered_by_series (Warbreaker / The Cosmere came back); covered_by_series compares full words in order (prefix / suffix phrase), not a word subset (First Law Trilogy / First Law World stay apart).
  F499 (round 49): French foreign-genre words; a glued comma-list genre that could not be split is dropped next to real genres (any language).
  F500/F501 (round 50): the identity switch clears the old book's subtitle when the confirmed book has none; identity_subtitle runs new_book_subtitle's own-series label checks first.
  F502/F503 (round 51): covered_by_series accepts the short name as whole words anywhere (Witness ping-pong); no embed while the file differs from its chapter fingerprint (quick_poll + embed_why_not).
  F504 (round 52): covered_by_series blocks a shorter Audible name only when the library has no books under it (Unwind / Unwind Dystology stayed split).
  F505/F506 (round 53): verified book without chapters by day (pauses not cached) -> no 'no chapters' entry (F409 rule); embed without ABS rescan drops the chapter print (next print = first sight, no false file swap).
  F507/F508 (round 54): group_confirm errors (rate limit) never skip the end-of-run saves; a sibling the verifier cannot load is no proof (series listing chunks stay partial: the book search needs them).
  F509-F511 (round 56): scan page without metadata: the chapter follow-up gets the own selection (was the whole library); history 'undo all shown' posts the shown entry ids (no re-search at click time); an 'authors' review entry stores ctx['authors'] and accept uses it (old entries: comma split, a bare Jr./Sr./II/III/IV/PhD/MD joins the name before it: core.review_authors). tests/test_behaviour_r56.py.
  F512 (pre-deploy review): the F504 exemption only for NUMBERED short names (unnumbered edition match F486 still blocks); embed_why_not checks 'already embedded' first.
  F513-F515 (round 57): source_state.json merged per book AND source (a removed-rating mark survived another process); a removed, not-due Audible rating is not recorded as found; a manual ASIN switch drops the old product's Audible line.
  F516 (user 2026-12-06, A Time of Courage): a failed cover replacement (ABS timed out on Amazon) goes to cover_retry.json with 'replace' and quick mode retries it although the book has a cover.
  F516 (user 2026-12-06, A Time of Courage): a failed cover replacement (ABS timed out on Amazon) goes to cover_retry.json with 'replace' and quick mode retries it although the book has a cover.
  F517/F518 (round 58): source_state merge per source also for a book new to this process; a cover-replacement retry only within 24 h and only while the book still has the cover of the failed try (a cover you set since is never replaced).
  F519 (round 59): a manual update queued but not processed (canary / abort / batch full) stays due - left out of the library task's history stamp and fingerprint refresh, kept in pending_manual.json until processed.
  F520 (round 60): 'ungekürzt' (unabridged) is no abridged edition marker in series names.
  F521 (round 61): abs_verify - a chapter proof does not cover a runtime outside the tolerance (only extra material up to +3 %): cut-off file / bundle -> unsure. Reported to the chain chat for its live copy.
  F522 (round 62): Hardcover cache writes keep the stored genre votes ('gv') of the same book id (rating-only passes dropped them).
  F523/F524 (round 63): a chapter list or tags write that ABS took despite a timeout is read back and journaled (undo possible).
  F525 (round 64): the new-book series-prefix rule also when the current title still carries its own series label ('Divine Creation: Ultimate Level 1, Book 10').
  F526/F527 (round 65): an applied 'Test run first' ASIN becomes the book's real override (abs_apply); an author 'merge as <canon>' decision survives swapped book counts.
  F528 (round 66): an embed only counts when the audio files changed (ABS drops a failed task from /api/tasks at once - it was recorded as done).
  F529 (round 68): series_variant NFC-normalizes (a decomposed 'Hörspiel' merged into the plain series). Improvement (round 67): folder_book_title keeps '11-22-63'.
  F530 (round 69): NFC also in missing_series norm_title / EDITION_RE and the Full Cast tag marker.
  F531 (round 70): results.json / compare view store the title ABS has after the run's writes (web UI lookups by title).
  F532/F533 (round 71): F514 only skips the 'found' mark (the book still completes - it got 5 strikes); a rejected product's 'aud' snapshot is dropped and Audible set not_found, rating_only_pass never uses it.
  F534 (round 72): cover_to_metadata marks a pending replacement retry 'moved' (F518 took the move for a new cover); F533's rating-only status check removed again (ignored books lost Hardcover) - process_queue already drops a rejected snapshot.
  F535 (round 73): F534's 'moved' mark sits in the real move path (was only in the dry-run branch); abs_apply promotes a test ASIN only when it really wrote it (not on conflict / lock skips).
  F536-F538 (round 74): chapter_check treats a changed file as REPLACED only when the old chapters fit before or the length changed > 2 s (a re-tag / embed is no swap); a failed chapter write drops the new fingerprint (rechecked); no fingerprint without ASIN / for a doubled listing (lock_chapters keeps it on purpose).
  F539/F540 (round 76): a scheduled scan blocked by a running job starts as soon as it is free (given up 4 h after the slot - it was lost for 24 h); torn changes.jsonl lines are skipped in every history reader (HTTP 500 before).
  F541/F542 (round 77): a run started in 02:00-06:00 reads audio only while the window lasts (CHAPTER_NIGHT_ONLY + chapter_audio.cache_only() checks the clock - F539 could start a scan at 05:55); journal_change starts a fresh line after a torn last line.
  F543 (round 78): torn jsonl lines - every changes/undone/planned reader opens with errors='replace' and skips bad / non-dict lines; one shared appender abs_series.append_jsonl (fresh line after a torn one) for the journal and undone.jsonl.
  F544 (round 80): fill_from_subseries extrapolates an umbrella number only over an unbroken run of sub-series volumes and when no other book holds an umbrella number in that span (Discworld/Tiffany Aching, Pern got wrong numbers).
  F545 (round 81): F544's foreign-number check counts only whole umbrella numbers (a .5 novella blocked 7 right fills: Osten Ard, Osreth).
  F546/F547 (round 84): a decided review entry (reject/keep/remove) no longer blocks the embed, an accepted one blocks until its change is written (journal) or ABS holds it; a book-page override saved while a scan runs is queued (pending_items) instead of waiting ~100 days.
  F548 (round 85): no embed while a saved change waits (pending_items.json) or the book's override changed after the run loaded it (book-page ASIN during a quick run).
  F549/F550 (round 86): an undecided merge_review.json entry of the book (its key; series merge of one of its series; author spelling variant of one of its authors) blocks the embed (not final, merge_decisions.json = decided); no embed when the due series task failed or stopped early (abs_series 'skipped').
  F551 (round 87): genre/tag outlier and language entries of the series task do not block the embed (63 undecided outliers would have cost new books the embed for good); series/author questions still block.
  F552 (round 88): after waiting for an ABS scan the embed re-reads the subtitle it cleared - a restored file-tag subtitle is never embedded (next poll).
  F553 (round 89): abs_series.LANG_NAMES knows 'Deutsch', 'Englisch', 'en-US', 'en-GB', 'de-DE' like LANGUAGE_MAP (a 'Deutsch' book counted as wrong language).
  Improvement (round 90): missing_series.EDITION_RE knows audio drama / abridged / gekürzt / comic / graphic novel like VARIANT_MARKERS (the report feeds the chain's download jobs).
  F554 (round 91): no Hardcover description fallback while only a related edition matched (the recording's own Audible text would be replaced and come back later).
  F555/F556: a product without ratings yet keeps its facts (release date -> new-release interval); cover retries 10 min, 30 min, 1/2/4/8/8 h, then daily while a book has no cover (user 2026-12-06: bad internet for hours).
  F557 (user 2026-12-06, import check): title_series_tail also cuts ': <series name> <own number>' without a label word ('A Time of Blood: Of Blood and Bone 2'),
  a label naming a PART of the series name at the end or in the MIDDLE after another part of it ('Star Wars: Dark Force Rising: The Thrawn Trilogy, Book 2' ->
  'Star Wars: Dark Force Rising', 'Star Wars: The Thrawn Trilogy, Book 3: The Last Command' -> 'Star Wars: The Last Command'; not 'Vol. N', not before a format label /
  tagline) and a SHORT series-name part + own number in front when the rest is Audible's title ('Prydain 03 - The Castle of Llyr'; the full series name in front stays:
  F460/F466). Library-wide last title step (also no_ratings_yet books); library impact 6 titles. tests/test_behaviour_r93.py.
  F558-F562 (field loop titles round 1, user decisions 2026-12-06; library-wide last title / subtitle step, locks + undo rule as before):
  F558 a subtitle that only names an OWN series without a number goes ('A Discworld Novel', 'Ein Scheibenwelt-Roman', 'Drenai Series', 'Green Bone';
  series_tagline558) - genre taglines ('A LitRPG Adventure') and collections ('The Cosmere Collection', '... Novellas') stay. F559 a title that is only
  the own label ('Chrysalis 6', '12 Miles Below II') -> Audible's volume name of the same recording ('Antvance into the Unknown'; label_title_volume),
  not when the series' other library volumes mostly keep the bare label (Sword Art Online; label_title_siblings). F560 zero-padded own volume number
  after Vol./Volume/Book ('Ishura, Vol. 05' -> 'Vol. 5'; unpad_title_number). F561 own label under another spelling of the series ('Dragonriders of Pern,
  Book 18' on Pern #18, 'Book Six in the Dune Chronicles', 'The First Book of X', '(Book of the Dead 5)' / '(The System Apocalypse)' in brackets;
  own_alias_label561) - sub-series / other numbers stay (Drizzt, Light of Terra, Moreta). F562 a subtitle the title already ends with goes (Faraway
  Paladin). F557 guard: the bare '<series> N' tail needs a 2+ word head or Audible's title ('Mission: Apollo 13' stays). Library impact: 13 titles,
  93 subtitles. tests/test_behaviour_r94.py.
  F563-F569 (field loop titles round 2, user decisions 2026-12-06; same library-wide last title / subtitle step, locks as before):
  F563 a series with a volume that already carries only the volume name of Audible's '<label N>: <name>' (F559) takes only the name for
  ALL its volumes ('12 Miles Below VI: The Icon of Stars' -> 'The Icon of Stars', bare 'Chrysalis 4' + subtitle 'Between a Rock and a
  Carapace: A LitRPG Adventure' -> that name + 'A LitRPG Adventure'; volume_name_series563 / label_prefix_volume563); uniform series stay
  (Hell Divers, Artemis Fowl 8). F564 F559's sibling case: the volume name goes into the EMPTY subtitle (Sword Art Online 1-5 'Aincrad' ...).
  F565 an empty subtitle takes Audible's volume subtitle of the same recording when the series' other volumes (2+, >= half) carry theirs
  (Overlord 1, 86 Vol. 10; subtitle_siblings565, SERIES_BOOKS holds the subtitle) - never a tagline / label / digit / series name.
  F566 F561 aliases: other word order, without generic words ('Black Company Series' = 'Chronicles of the Black Company'), the first 2+
  words before 'and' / 'of' ('Percy Jackson', 'Harper Hall Trilogy'), each part of an 'X/Y' name. F567 tagline + own number: genre tagline
  stays without the label ('A LitRPG Adventure, Book 1', 'Book 6: A Deck-Building LitRPG', 'The Ripple System, Book 1 (A Fantasy LitRPG
  Series)'), the own series' tagline goes whole ('An Amina al-Sirafi Adventure, Book Two'; only with THAT series' number - Shannara stays);
  tagline_label567. F568 own label after ': ' -> the real subtitle ('Dragonlady of Pern'), after another own series name -> '' (Companions
  Codex 1-3); one-word heads ('Warformed: Stormweaver, Book 2') and Drizzt sub-series labels stay. F569 title tails: own label under an
  alias ('Dragonsong: Harper Hall Trilogy, Volume 1'), own series tagline after ':' ('Antimatter Blues: A Mickey7 Novel'; a digit of the
  series name is no number in series_tagline558). Library impact 7 titles, 26 subtitles; one-offs (Shield Hero form, Lux, Macindaw,
  Elfenkönigin, Shannara, Outcast, Magos, Life Reset 2/3, Merchant Crab, House Witch 3, Camp Half-Blood) are no rules: a write list for the user. tests/test_behaviour_r95.py.
  F570-F573 (field loop titles round 3, user decisions 2026-12-06; same last title / subtitle step, locks + file-tag guard as before):
  F570 a subtitle that is an OWN-series label (name or F561 spelling, with a label word) with ANOTHER number than the series field goes,
  also behind a bare 'A Novel' ('Awaken Online, Book 12' on #8 - the label counts the universe incl. Tarot; 'Dragonriders of Pern, Book 3'
  on Pern #5; 'A Novel (Kingsbridge, Book 5)'; other_number_label570); sub-series / other series' labels, 'Eragon 3' without a label word
  and bracket parts ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)') stay; only in the last step (clean_series_label_subtitle - imports,
  identity, Hardcover tails - keeps another number as before). F571 subtitle = bare own label + the title ('Book 11 -
  The Titan of Baleros'; label_title_sub571). F572 a real subtitle + ' - Book N' with the own number -> without it (Heretical Fishing 1).
  F573 own series name + (genre tagline, own number) -> the tagline ('This Trilogy Is Broken (A Comedy LitRPG Adventure, Book 3)').
  Library impact 10 subtitles (rules); one-offs (Dark Tower 1-3 names, Faraway Paladin / Black Summoner / Haunted Bookstore /
  Overlord 1 / Ishura 5 / Artemis Fowl 8 / Jake's 3 / Heretical Fishing 5 majority form, Thrawn / Word and Void / Life Reset Neo /
  Villains' Code labels, Crucible (file tag), Elfenkönigin Die Elfen #4) are a write list. tests/test_behaviour_r96.py.
  F574-F576 (field loop titles round 4, user decision 2026-12-07 + confirmation round 1; same last title / subtitle step, locks as before):
  F574 a title '<own series name>: <volume name>' WITHOUT number -> only the volume name, for ALL volumes, library-wide and for new books
  ('A Thousand Li: The Third Cut', 'Lockwood & Co.: The Hollow Boy', 'Syl: Nucleus'; own_prefix_title574) - reverses F466's sibling keep for
  number-less prefixes (series_prefix_siblings: numbered 'Book of the Dead 2: ...' as before). Only the FULL own series name (normalized,
  reading-order note dropped; also an Audible series name of the product); franchise prefixes stay ('Star Wars: Dark Force Rising',
  'BuyMort: ...'), only ': ' (Audible.de 'Eragon - Das Erbe der Macht' stays); never an empty / one-word generic rest ('Mission', 'Final'),
  a digit, a tagline, packs / collections or 'Volume N' names (Black Summoner, Faraway Paladin, Mynoghra, Bookworm keep their form).
  F575 subtitles naming the own series only by its place: 'The Final Book of The 5th Wave', 'The Fifth Chronicle of the Black Company'
  (series_place575; an ordinal must be the own number, 'final' / 'last' need none; sub-series stay). 'A Raven's Shadow Novella' / 'A Sorcerer
  Royal Novel' (series 'Sorcerer Royal') were F558 already. tools/field_audit_titles.py: error groups title_own_series_prefix, sub_own_series_tagline,
  sub_own_label_other_number, sub_own_label_plus_title, sub_own_number_tail (F558/F570-F575). F576: Starsight's 'Here There Be Dragonflies'
  has no source (Audible, folder, file tags, Hardcover/Goodreads, journal) - set outside the tool before 2026-11-10: one-off ''.
  Library impact 70 titles, 3 subtitles. tests/test_behaviour_r97.py.
  Regress fix (2026-12-07): F574 keeps a title whose rest is itself split by ':' / ' - ' ('Die Queen: Elizabeth II. - Als Monarchin ... -
  Romanbiografie'); 9 golden expect_title entries (synthetic batches 75-108: Final Days, The Colony, The Tyr, Empire, Fit Me Up, Ostseeinsel,
  Solomon Kane) follow the new rule. User 2026-12-07: '<own series> Prequel / Sequel' subtitles go (F575: Maze Runner, New Spring). tests/test_behaviour_r98.py.
  F577-F580 (field loop titles round 5, confirmation round 2, 2026-12-07; same last title / subtitle step, locks as before):
  F577 an own-series label with the RANGE the series field holds goes ('Legend of the Arch Magus, Book 11-12' / 'Books 13 and 14' /
  'Book 1, 2' / bare 'Books 7-8' on #11-12 ...; range_label577 in clean_series_label_subtitle) - packs keep their title prefix; a range on a
  single number ('Book 3, 4' on Discworld #3) stays. F578 '<one-word universe>: <own series>, Book N' ('Warformed: Stormweaver, Book 2' on
  Stormweaver Series #2) -> '' (only Audible's ', Book N' form; 'Dragonlady: Of Pern - Book 7' stays; 2+ word heads = F568). F579 a genre
  tagline in the TITLE (abs_series._GENRE567, after ': ' / ' - ' or in brackets at the end) -> the subtitle when that is empty / an own
  label / the tagline, library-wide (title_tagline579: 'Stars Awoken (A LitRPG Apocalypse)', 'The House Witch: A Humorous Romantic
  Fantasy', 'Axiom: A Divine Dungeon Series'); lock_subtitle keeps both. F580 a narrator / edition marker in brackets at the END of the
  title goes (title_edition580: '(Narrated by X)', '(Full-Cast Edition)', '(Dramatized Adaptation)' / '[...]', '(Unabridged)', '(Binaural)',
  '(HBO Tie-in Edition)'; series field untouched; '(Abridged)', '(Rewrite)', alternate titles stay) - reverses round 34's F408 revert.
  Audit error groups sub_own_label_range, sub_universe_own_label, title_genre_tagline, title_edition_marker. 5 golden expect_title
  entries follow (batches 74/90/93/104/108). Library impact 23 titles, 14 subtitles. tests/test_behaviour_r99.py.
  F581-F587 (field loop titles round 6, series-by-series review 2026-12-07; locks as before):
  F581 ONE label form per series (series task, harmonize_series_titles): form = separator + label word + number style (digit / number
  word / roman); the form 2+ volumes share and more than any other wins (was 4+ labels, 3 of 4; a tie changes nothing); a label word after
  a bare space ('Cinnamon Bun Volume 6', 'ANIMA Vol. 3') never wins while a ',' / ':' form qualifies; the series part takes the spelling
  most labels use ('Primal Hunter 4', 'Anima', '86--EIGHTY-SIX'; curly vs straight apostrophes are no other spelling). F582 (last title
  step) a ':'-part of the own series name in front ('Fate of the Jedi: Omen', 'Ciaphas Cain: Duty Calls') when most other volumes are
  bare; the full name WITHOUT ':' ('Lockwood & Co. The Creeping Shadow') only when another volume is Audible's '<name> <its title>' and
  titled bare ('Dune Messiah' stays). F580b tie-in marker without brackets ('Artemis Fowl Movie Tie-In Edition'). F583 own-series taglines:
  'A Novel of / Tale from <series>', 'A Discworld Fable', plural ('An Accidental Alchemist Mystery'), "Anne McCaffrey's Dragonriders of
  Pern", 'A Drizzt Novel' (name after 'of'), '<series>, Prequel', 'Novella N' = own label (Skyward Flight); 'Dragonlady of Pern' / 'The
  Story of a Season' stay. F584 a joined chain keeps the other series' label ('Chainfire Trilogy, Part 1, Sword of Truth, Book 9' -> 'Chainfire
  Trilogy, Part 1'; also new books, F463). F585 '<own tagline>: <real subtitle>' -> the subtitle (Black Company 10), '<own series>, <genre
  tagline>' -> the tagline (Adenashire 1). F586 an empty subtitle takes Audible's genre tagline (subtitle or the title's tail) when the
  series' other volumes (2+, >= half) carry that tagline (Primal Hunter 7 / 15). F587 the 'number of another volume' subtitle rule reads
  word / roman numbers ('Transitions, Book I' on Drizzt #20) and skips a subtitle that IS Audible's after the subtitle step (no ping-pong).
  Audit error groups series_form_inconsistent, title_own_part_prefix, sub_own_label_in_chain, sub_missing_genre_tagline. Library impact
  88 books (23 F581 titles, 5 F580b/F582 titles, 32 F586 + 19 F583-F585 subtitles) + 11 one-offs (Ten Realms 6-8, Villains' Vignettes 1,
  Bookworm 1.1, Faraway Paladin 3.1/3.2, Orc King, Runes of the Earth, Light Fantastic, Confessor). tests/test_behaviour_r100.py.
  F588 (run fl1-r6-20261207: F586 applied to 14 books, 19 logged 'No metadata updates necessary' - Primal Hunter 7, Mage Tank 3): the F170
  marketing drop for a subtitle this run adds (marketing_subtitle: '... LitRPG Adventure', '... Cultivation Novel') took back what F586 had
  just set; the offline simulation had re-implemented F586 without that later step. Now F170 keeps a genre tagline the series' other
  volumes carry (keep586_; also on recent imports - 4 had theirs dropped by the old code), and the F586 decision is ONE function
  genre_tagline586 used by the book step AND tools/field_audit_titles.py (+ same_recording there: Beware of Chicken 3, 13 min off, stays).
  LESSON: library impact = the real book step (process_queue DRY_RUN, listing through note_listing_item, Audible product from
  source_state) old vs new, never a re-implemented rule. Library impact 18 subtitles. tests/test_behaviour_r101.py.
  F589-F591 (field loop titles round 8, confirmation round 6, 2026-12-07; locks as before): F589 F586 also fills an empty subtitle when
  AUDIBLE carries a genre tagline on most (>= half) of the series' other library volumes (2+; series_aud_taglines589) - no library volume
  had to carry it (Dungeon Tour Guide, Dungeon Crafting 'A Dungeon Core Novel', Wraithwood Botanist, The Ten Realms). Each volume takes
  its OWN Audible tagline (aud_genre_tagline589: subtitle, or title tail when the rest is the book's title; an own-series label in brackets
  cut - '(The Ten Realms, Book 6)', '(Book of the Dead 5)', '(The Fantasy World of Nordan)'), one spelling per series (the library
  volumes', else the most capitalized: 'A litRPG Adventure' -> 'A LitRPG Adventure'). A genre phrase with 'Series' ('A LitRPG Fantasy
  Series', 'A Divine Dungeon Series') is a tagline; one naming the own series is none (F558). F170 keeps it (keep586_ also = this
  volume's genre_tagline586 result; Ten Realms 1-3 'A Military Portal Fantasy LitRPG Series' reverses F170's Second Realm case).
  F590 title_tagline579 reads the tagline before a bracketed own label ('System Origin: A LitRPG Adventure (System Universe Book 9)').
  F591 'Omnibus / Special / (10th) Anniversary Edition' at the title end without brackets ('Shift Omnibus Edition' -> 'Shift'; 'World
  Tour Edition', '2nd Edition' stay). Dungeon Tour Guide 1 stays empty (file 24 min off Audible: not the same recording). Library impact
  (real book step, 2 passes = stable) 49 subtitles + 1 title + Nordan 4 keeps its tagline. tests/test_behaviour_r102.py.
  F592-F597 (field loop titles round 9, confirmation round 8, 2026-12-07; locks as before): F592 a title prefix naming AUDIBLE's own name
  of the series counts as the own series (F574): read from Audible's subtitle labels with the volume's own number, this volume's and its
  library siblings' ('New Era Online: Life Reset, Book 2' -> 'Life Reset'; aud_series_aliases592) - 'Life Reset: Hobnobbing' ->
  'Hobnobbing'; a name + its bracketed expansion is one volume name ('EvP: (Environment vs. Player)'); sub-series numbers / a ':' head
  that is not the own series ('Forgotten Realms: The Sellswords') give no alias. F593 own_label_bracket589 also cuts a bracket label with
  a label word + the OWN number under another name ('(Farmer Mage, Book 2)' on Battle Mage Farmer #2). F594 an empty subtitle takes the
  sub-series label Audible gives the volume (subtitle, or the title tail the title step cut: 'The Spine of the World: Legend of Drizzt:
  Paths of Darkness, Book 2') when most (>= half, 2+) of the series' other library volumes carry '<that series>: <sub-series>, Book N'
  (subseries_label594 / subseries_form594; Audible files the product under the own series with the SAME number; no runtime check -
  Homeland 31 min off like #2/#3); the F170 label drop and the 'number of another volume' rule keep it (no ping-pong). F595 a genre
  tagline without its article ('Slow Living LitRPG') = the series' 'A Slow Living LitRPG' (compared without article, never written
  without one). F596 'A Short Story from the World of <own series> [and Y]' = own-series tagline (F583). F597 a title that is only the
  series name ('Vigor Mortis' #1) -> Audible's label title of the same product ('Vigor Mortis: Volume 1') when most other library
  volumes carry that label form (label_title597). Not changed: Sowing Season 1 (file 3 min off Audible: not the same recording, like
  Beware of Chicken 3 / Dungeon Tour Guide 1), Sowing Season 4 (no tagline on Audible). Imaginary Friends: the wrong ASIN went
  2026-11-26 (manual fix + Audible ratings removed, F480 ignores the stale product) - nothing of it is left; tools/field_audit_titles.py
  read the stale source_state product: now ignored like F480. Audit groups sub_missing_subseries_label, title_bare_series_name (+ F592 in
  title_own_series_prefix). Library impact (real book step, 2 passes = stable) 3 titles + 6 subtitles. tests/test_behaviour_r103.py.
  F598 (field loop titles round 10, 2026-12-07; locks as before): F578 for ANY universe head - '<universe>: <own series>, Book N' -> ''
  when the head is a name of 1-4 words (2+ words: each capitalized, '&' / '40,000' allowed, no function word, no ', ' label inside) and
  the rest is Audible's ', Book N' label of the book's OWN ABS series with its own number; the series name without an author's possessive
  counts ('Forgotten Realms: War of the Spider Queen, Book 2' on "R.A. Salvatore's War of the Spider Queen" #2; also 'Star Wars: Thrawn,
  Book 2', 'Warhammer 40,000: Gaunt's Ghosts, Book 5'). Was: 2+ word heads gave the head alone ('Forgotten Realms'). Stay: sub-series of
  another series (Drizzt 'Forgotten Realms: Transitions, Book 1' / 'The Sundering, Book 1', 'Legend of Drizzt: Paths of Darkness, Book 2'),
  real subtitles ('Dragonlady of Pern', 'The Epic Novel of Modern Hong Kong'), 'Warrior Cats, Staffel 9: Wolken im Wandel, Band 2'.
  universe_own_label598 (abs_series) is used by the step and the audit group sub_universe_own_label (now on the ABS series, like the step).
  Synthetic goldens: no expect_subtitle; 3 fixture subtitles 'Forgotten Realms: The Avatar / The Cities, Book N' now '' (was 'Forgotten
  Realms'). Library impact (real book step, 2 passes = stable) 5 subtitles (War of the Spider Queen 2-6). tests/test_behaviour_r104.py.
  F599-F607 (field loop titles round 11, confirmation round 10, 2026-12-07; locks as before, all in the library-wide last title / subtitle
  step): F599 a narrator tail WITHOUT brackets at the title end goes (' - Gesprochen von Rufus Beck', ' - Gelesen von X', ' - Narrated by X';
  title_edition580 / abs_series._NARR_TAIL599), and the label checks read a series name without such a tail too (edition_free_series599 in
  clean_series_label_subtitle: 'Harry Potter 1' on 'Harry Potter - Gesprochen von Rufus Beck' #1 -> ''). F600 own-series taglines: "The
  sequel / prequel to '<own series>'" (series_place575) and a tagline naming the series without a 'World' / 'Universe' suffix ('A First Law
  Novel' on First Law World; series_base600); 'A Companion to Seraphina' and 'Stories from the World of The First Law' (a collection) stay.
  F601 the title is only the own series' name, the volume's name is the subtitle and the series' other library volumes are all bare
  names (Infinity Blade 2 'Infinity Blade' + 'Redemption' -> 'Redemption', no subtitle; series_name_title601) - no tagline / description
  ('From the World of ...', 'The Official Movie Novelization'), series titled '<series>: Volume N' stay. F602 a subtitle repeating the title
  before ': ' -> the rest ('I Had That Same Dream Again: The Complete Manga Collection'). F604 broken quoting (abs_series.fix_quotes604:
  doubled marks collapse, mismatched pairs take the opening mark, one style per text: "Includes 'Duel' and 'Throttle'"). F605 '<name>:
  <subtitle>' with an empty subtitle is split when a split sibling's subtitle ends with the same 2 words and no sibling keeps a ':' title
  (Nevermoor 3 'Hollowpox' + 'The Hunt for Morrigan Crow' like 'The Calling of Morrigan Crow'; split_title605) - Clariel: The Lost Abhorsen
  stays (subtitle loop 2026-11-15). F606 a label title '<series> N / roman' in another letter case -> the series field's spelling when at
  least as many other volumes use it ('A Practical Guide To Evil II' -> 'to'; title_case606). F607 F594 for the bare '<sub-series>, Book N':
  an empty subtitle takes Audible's when another library volume carries that sub-series' label, Audible files the product under the
  sub-series with N and under the own series with the book's number (Thomas Covenant 8; #7 'The Last Chronicles of Thomas Convenant' has no
  number, #10 none: stay; subseries_label607). F603 Ender Saga 19 'Other Tales from the Ender Universe': no source anywhere (not Audible, not
  the file tags, never written by this script - came with the import 2026-11-24) -> one-off ''. Audit groups sub_own_label_edition_series,
  title_series_name_volume_sub, sub_repeats_title_prefix, quotes_broken, title_split_like_series, title_series_spelling (+ F599 in
  title_edition_marker, F600 in sub_own_series_tagline, F607 in sub_missing_subseries_label). Synthetic goldens: no expect_title conflict;
  one fixture subtitle 'The Prequel to Practical Magic' on Practical Magic Series #0.1 now '' (own-series prequel, like F575). Library
  impact (real book step, 2 passes = stable) 15 books + 1 one-off. tests/test_behaviour_r105.py.
  F608-F609 (field loop titles round 12, 2026-12-07; locks as before, last subtitle step): F608 F577 for a pack whose own series entry has
  NO number - a range label naming that series goes ('Die Chroniken von Waldsee Trilogie 1-3', '..., Band 1-3', 'Bände 1 bis 3', '<series>
  Saga, Books 1 to 3', bare '<series> 1-3'; own_range_label608 in clean_series_label_subtitle). The name is required and must be the own
  series (another series' range, a bare 'Books 1-3', a reversed range stay; a numbered entry stays F577's case) - reverses the round-5
  guard in tests/test_behaviour_r99.py (adapted). F609 the genre words' own
  spelling inside a genre tagline (_GENRE567): 'litRPG' / 'LITRPG' -> 'LitRPG', 'Gamelit' -> 'GameLit' (abs_series.tagline_case609; also the
  F586 / F589 fill). Beastborne 1 'A litRPG Saga': the F170 series-marketing drop for a recent book (its other volumes carry no tagline)
  still gives '' (baseline proposal since round 9, unchanged); Dungeon Crawler Carl 1 'A LitRPG/GameLit Adventure'. Audit groups
  sub_own_label_range (+F608), sub_tagline_case. Synthetic goldens: no expect_subtitle conflict; 2 fixture subtitles 'A Gamelit ...' now
  'A GameLit ...'. Library impact (real book step, 2 passes = stable) 2 subtitles. tests/test_behaviour_r106.py.
  F610-F611 (field loop titles round 13, 2026-12-07; locks as before): F610 the kind-of-book drop (RE_GENERIC_SUBTITLE: 'A Novel',
  'A Thriller', 'Roman', 'Ein Roman', user 2026-11-28) also in the F84 branch (no usable Audible product this run: runtime off, other
  book / language) - that branch only ran clean_series_label_subtitle, so 'A Novel' could stay on Never Flinch while the Audible branch
  dropped it on The Outsider (both '' in the library now; file-tag guard unchanged). Not processed: E-Books library ('A Novel' / 'Roman'
  on 2 e-books stay; LIBRARY_IDS). F611 '<other series' label> (<own series' label>)' -> the label in front when the bracket names an own
  ABS series (name / F561 spelling, label word + number), the front names ANOTHER series and one of the two numbers is the own one
  (Audible's swapped 'Light of Terra, Book 4 (The Duchy of Terra, Book 1)' on Duchy of Terra #4 -> 'Light of Terra, Book 4', like the
  Shadow of Terra volumes; abs_series.bracket_own_label611 in the last subtitle step) - the recent-book label drop (F170 / F374) keeps
  that front label while Audible's or the old subtitle has the bracket form (no ping-pong); reverses F570's 'bracket parts stay'.
  Audit groups sub_generic, sub_bracket_own_label. Synthetic goldens: no expect_subtitle conflict; 4 fixture subtitles (Adrian's March,
  Multiverse Space, Harrier 1/3) would lose their bracket. Library impact (real book step, 2 passes = stable) 3 subtitles (Duchy of
  Terra 4-6). tests/test_behaviour_r107.py.
  F612 (field loop titles round 14, 2026-12-07; locks as before): Chrysalis 5 'Enemy A[n]t the Gates' vs Audible B0D4W3331P / Hardcover
  'Enemy A(n)t the Gates'. Cause (not abs_ratings): the download folder '5 - Enemy A[n]t the Gates - Annie Ellicott + Jeff Hays' (file
  'Enemy A[n]t the Gates.m4b'; the downloader swaps () for []) - ABS's first scan (2026-08-08, folderStructure first in the precedence, the
  folder metadata.json kept it) took that as the title; the file tag says '(n)'; abs_ratings never wrote the title (journal since 2026-11-05)
  and the 2026-11-17 rename only carried the ABS title into '05 - Enemy A[n]t the Gates {...}'. F410's folder_title_spelling did not
  count '[]' as '()'. Now: the comparison maps '[' / ']' to '(' / ')' and also accepts the rename's own safe() form (folder_safe612: ': '
  -> ' - ', a glued ':' -> '-', '\ / * ? " < > |' -> '_'; 'Re-Born' -> 'Re:Born', 'AC_DC - The Story' -> 'AC/DC: The Story'); a title that
  differs from Audible's ONLY by '[]' for '()' needs no folder evidence (renamed folder). Same recording only (the F410 branch's
  verified_recording / the new-book path), lock_title respected; case and words still count. Audit group title_folder_sanitised.
  Synthetic goldens (17990 fixture items, Audible titles from the recordings): 0 changes, no expect_title conflict. Library impact (real
  book step, 2 passes = stable) 1 title (Chrysalis 5). tests/test_behaviour_r108.py.
  F637 (user 2026-12-09): the line icons of the rating block link to the source's page of the SHOWN rating - '<a href="URL"
  target="_blank">🏆</a> ⭐... 4.7 / 5 - Overall' (ABS's sanitizer keeps href / target only; name + count stay plain). Audible: all three
  icons (🏆 🎙️ 📖) -> https://<store>/pd/<ASIN> of the product whose ratings are used ('ratings_from' / 'ratings_domain' of the F262
  released edition), '?ipRedirectOverride=true' on every store but .de; Goodreads: the book page found (query dropped); Hardcover:
  hardcover.app/books/<slug> (rating_url, link_icon). No / unsafe URL -> plain icon. Web UI switch RATING_LINKS (Metadata, default on):
  off = every block written plain. Recycled lines (relink_line in _refresh_line): a link the line has stays, a line without one takes the
  cached page (cached_rating_urls: source_state 'aud' only for the book's ASIN or an other_edition result, goodreads_cache, hardcover_cache
  slug) - so switching on / off converges in one write, never ping-pong. Every reader accepts both forms: RATING_ICON_PAT in _refresh_line
  and rewrite_block, abs_series manage_tags' rating-tag regex (a hand-linked 🏆 made the tags step plan to drop 'Audible 4.7+' /
  'Hardcover 4.2+'), parse_rating_block / RE_RATING_BLOCK unchanged (lines split on <br>). normalize_desc and abs_undo.norm compare a link
  by its href only (ABS may drop / reorder attributes - else an endless rewrite / 'changed since' undo refusal). One-time pass from the
  caches (no source request): tools/block_links.py --dry | --apply (relink_description = the run's helpers; only the icons change; locks
  respected; journal source 'block_links', own run id for abs_undo; fingerprints refreshed; refuses while a script runs, re-reads each
  book before the write; webui other_script_pids counts it as a running script). tests/test_f637_block_links.py.
  F638 (chain 2026-12-10, 'Bog Standard Isekai 1 - Scarred' +22.6 min: chapter 34 twice, the >1.5x too-long check missed it): a file
  > DUP_MIN_EXCESS (120 s) longer than Audible's edition has its pauses searched for audio twice (chapter_audio.repeated_span: >= 20
  consecutive pauses over >= 120 s recur at one shift with equal spacing and lengths; by day only cached pauses). repeated_audio counts
  it only when the shift explains the extra length (0.8-1.25 x excess) -> review 'too_long' + redownload_flag kind 'too_long' (chain
  repair_ok: within 120 s of Audible). Not cleared by the chapters-fit clear in the same run (ch_dup_); the 'too_long' entry is swept
  when the pauses were read and repeat nothing or the file is no longer > 120 s longer. Library scan 2026-12-10 (2666 cached files): 12
  repeats, 4 explain the extra length (Book That Wouldn't Burn, Heaven's River, Shadow Scale, House of Sky and Breath); repeats with ~0
  extra (LitRPG re-used screens: Guardian Guild, Columbus Day, Awakener ...) and Cujo / Runebound Professor (opening again later) not flagged.
  F639 (import check 2026-12-11, 169 new books): (1) new-book title: normalize_title_text drops [..] / (..), so '[Cormoran Strike 08] -
  The Hallmarked Man' counted as Audible's 'The Hallmarked Man' and stayed - bracket_junk639: the current title carries bracketed text
  Audible's title does not have ('[n]' / '(n)' = the same, F612) -> Audible's title (same_lbl still first). (2)+(3) the new-book fmt_ also
  cuts title_edition_cut639: a trailing marketing parenthesis (RE_TITLE_PROMO639: '(Winner 2020 Pulitzer Prize for Fiction)', '(... Prize
  Winner)', "(Oprah's Book Club)", '(... Pick)'; '(Rewrite)' / a series bracket stay) and Audible's ': A Signature Performance by <name>'
  (A Christmas Carol). (4) RE_GENERIC_SUBTITLE also matches a book-club / pick note (CLUB_NOTE639) with an optional '(A Novel)': "Reese's
  Book Club (A Novel)", 'A Read with Jenna Pick (A Novel)', 'A GMA Book Club Pick (A Novel)' (The Midnight Library) - cleared by the
  'only says what kind of book it is' step (new books and, lib_ok_, existing ones). (5) own-series taglines: abs_series.tagline_words639
  in series_tagline558 - the tagline's distinctive words sit in one of the book's series names ('A Maid Novel' on Molly the Maid) or the
  name ends the tagline after at most two capitalised words ('A Matthew Shardlake Mystery' on Shardlake; not a plural name: 'A Texas
  Reckoners Novel' on Reckoners stays, F558); a genre word ('A Fantasy Novel')
  never. _same_series_name: '-ies' = '-y' ('Hercule Poirot Mysteries' = 'A Hercule Poirot Mystery': Poirot Investigates -> 'A Hercule
  Poirot Collection', F558 keeps collections) and the series' reading-order note is no part of the name ('A Jack Ryan Novel, Book 21' on
  '... (chronological order)' #22: own_label617 for new books, F570 other_number_label570 in the subtitle loop). Library check (all
  subtitles): only the 7 import books + The Midnight Library ('A GMA Book Club Pick (A Novel)') change.
  (6) genres: GENRE_MAP_DE + _GENRE_SYN 'Psychologie' -> Psychological, 'Literatur des Absurden' -> Absurdist, 'Großstadtleben' -> City
  Life, 'Übernatürliches' -> Supernatural (the library's names; rebuild_genres writes them English, F626_CANON); Audible mood tags
  ('Emotionally Gripping', 'Heartfelt' from ABS's own match on The Lion Women of Tehran ...) are '-' (no genre; MOOD639, also dropped in
  rebuild_genres). (7) series number: an Audible range ('1-5') is kept when the book folder names the same range (folder_range639:
  '01-05 - The Once and Future King') - like a pack word; the existing 'first volume of the range' replacement then writes it (same
  recording only). (8) new-book title: brand_prefix_cut639 - Audible's '<Name> ' / '<Name>: ' / "<Name>'s " in front ('Tom Clancy Chain of
  Command' by Marc Cameron) goes when <Name> is in BRAND_AUTHORS639 (Tom Clancy, Robert Ludlum, Clive Cussler, Vince Flynn) or an author
  of the book's series in the library (SERIES_AUTHORS) and not one of the book's own authors (user: one title form per series, like 'Locked
  On'). (9) author order 'Grant Blackwood, Tom Clancy' (Dead or Alive) / 'Mark Greaney, Tom Clancy': no code bug - the co-author step
  wrote [Tom Clancy, co-author]; bookAuthors.createdAt and libraryItems.authorNamesFirstLast read 'Tom Clancy, ...'; an ABS read without
  ORDER BY returns the link rows in index order. Not changed. Titles (1)(2)(3)(8) apply to NEW books only (key not in history /
  NEW_PENDING); subtitles, genres and the range reach books already imported too. tests/test_f639_import_titles.py.
  F640 (import check 2026-12-11 afternoon, 26 new books): (1) cover: ABS answered 'Failed to download image from url' (HTTP 400) for
  Amazon covers that loaded fine from abs_ratings (Henkerstochter 8, Der nasse Fisch, Marlow, Three Men in a Boat - the last two kept NO
  cover) -> abs_set_cover fetches the image itself (cover_upload_self640: real jpg/png/webp of 5 kB+) and uploads it as a file before it
  gives up. (2) title: Audible.de's shop series bracket 'Der nasse Fisch (Die Gereon-Rath-Romane 1)' on Gereon Rath #1, '(Die
  Henkerstochter-Saga 8)' -> paren_series640 in title_series_tail: the bracket minus article and kind words (_SER_WORD640: Saga, Reihe,
  Romane, Series ...) is the own series name + the own number. (3) subtitles: marketing_subtitle also takes sub_junk640 - every part
  (split at ' | ' / ' - ') an imprint ('Penguin Classics'), a series count ('Der siebte Rath-Roman'), a tie-in ('Vom Autor der
  Romanvorlage zu ...', 'Das Hörspiel zur Prime Video Serie ...'), a fan pitch ('Wer Blaubär mag, wird Qwert lieben!') or 'Roman'.
  (4) Hardcover's series fill skips publisher / format lines (RE_PUBLISHER_SERIES640: 'Marvel Classics Comics' on The Moonstone and
  Gullivers Reisen - both cleared by hand, run f640-manual-20261211). (5) genres: GENRE_MAP_DE + _GENRE_SYN 'Historische Krimis' ->
  Historical Mystery, 'Für Hartgesottene' -> Hard-Boiled, 'Hörspiele & Dramatisierungen' / 'Dramatisierungen' -> Dramatized,
  'Mittelalter' -> Medieval, 'Action & Abenteuer' -> Adventure. Library check before the change: only the new imports match (2)-(3).
  F645 (corpus test 2026-12-11, runs t4 -> b2a2; authors / narrators): (1) ROLE_CREDIT_RE also takes a degree / rank after the role
  ('John Stracks — Introduction MD', '— Editor Ph.D.', 'Foreword USA (Ret.)', case-sensitive abbreviations only), 'by' after it ('foreword
  by', 'adapted by'), two roles ('editor and translator'), 'series editor', director / essay / prologue / epilogue / Einleitung; 'X - with'
  is an AUTHOR_NOTE (co-writer, the note goes). (2) co-editors named FIRST are all main credits (leading_editors / anthology_editors: Tel
  Aviv Noir kept only Gavron - per-book step and library task disagreed); an editor after another credit still goes (Unfinished Tales).
  (3) new books (lib_ok_): Audible's author list without credits that are no person (nonperson_credit / real_author_filter) when a real
  author remains - the publisher spelled the same and not person_like ('The Great Courses', 'von Morgen Verlag', 'Marvel'; a
  self-publisher 'Wolfe Locke' stays), a 2+-word non-person series name or its start ('Greater Than a Tourist', 'Die drei !!!'; one word
  like 'Loriot' stays), 'Various' / 'Unknown'; the 'names Audible does not list' step then drops them. 'N.N.' / 'Unknown' alone with
  Audible naming nobody either -> no author. (4) new books: a 2+-word name in capitals -> normal case (caps_name_fix; name keys ignore
  case). Not done (no general rule / library has no convention): degrees and honorifics (Dr., PhD, MD - name_key would change and break
  narrator matching), letter-spaced names, '/'-joined narrator strings, a foreword writer Audible lists as plain author (Coppola).
  Library check (snapshots 11-03 + 11-16): no library book changes. tests/test_f645_batch2_authors.py.
  F642 (corpus test 2026-12-11, run t2: 20,000 Audible books replayed as new imports; titles / subtitles): (1) own-series labels in more
  spellings (clean_series_label_subtitle, new books AND library): a bare range 'Tee? Kaffee? Mord! 4-6' on #4-6 (range_label577), the
  tagline nouns standalone / romance / western / krimi with the FULL own name ('An Unlucky 13 Standalone', 'A Moo U Hockey Romance';
  'A Hockey Romance' on Moonshot Hockey stays), an occasion word next to the full name ('A Stephanie Plum Holiday Novel', 'A Sigma Force
  Short Story': tagline_words639 _OCCASION642), ' by <Name>' after an own tagline ('A Mitch Rapp Novel by Don Bentley'), own_label642
  ('Ein Fall für Sebastian Bergman 6' / 'Ein Fall für Cormoran Strike', 'Dr. Siri ermittelt 5', 'Ein Nina-Portland-Thriller 1',
  'Rabenschatten (3)', 'China Bayles Mysteries'); edition_free_series599 also tries the series name without Audible.de's English
  translation / '[German Edition]' ('Weiße Nächte 2' on 'Weiße Nächte [White Nights]'). Library check (snapshot, all subtitles): only
  Engineer's Odyssey 'An Apocalypse Parenting Standalone' changes. (2) NEW books only - abs_series.shop_cut642 in new_book_subtitle and
  on a new book's existing subtitle: ' | ' / ' · ' keyword lines keep the first part ('' when it is a kind word or pitch: 'Roman |
  Österreichischer Buchpreis 2022'), ' - ' parts that are a kind word / quoted blurb / prize / pitch go ('Familienchaos ahoi - Roman',
  'Thriller - »Einfach unvergesslich.« Karin Slaughter'), edition notes ('(Second Edition)', ', 4th Edition', '20th Anniversary Edition',
  'Deutsche Ausgabe') and, on a German book, Audible.de's English translation in [..] (en_bracket642: not a German bracket, not one with
  numbers of its own). A line the old rules dropped whole stays dropped (uncut check first). (3) new-book title (title_edition_cut639,
  now with the book language): an edition bracket ('(Second Edition)', '(10th Anniversary Edition)', '(German Edition)', '(Revised and
  Expanded)'; '(Annotated)' stays) and the English translation bracket of a German title ('Hunters Entscheidung [Hunter's Decision]').
  (4) own_prefix_title574: no cut when the rest is no volume name (rest_desc642: brackets left open, only genre words - 'Power of Five:
  Reverse Harem Fantasy' -, a sentence - 'The Lost Stories: Based on true holiday events ...'). (5) a title written twice ('Between the
  Lines: Between the Lines') -> once (dup642, title loop). (6) tools/plaus_rules.py (also imp3): genre taglines ('A Historical Regency
  Romance Novel', 'A Novel of Abigail Adams') and English 'Roman' / 'pick' / 'prime' / 'prize' / 'autor' content are no shop line;
  'subtitle names the series' needs no 2+ other content words; volume words in the series' own form ('Bibi Blocksberg, Folge 2: ...',
  '<series>, Vol. 9' on #9, 'Volume 2 of 2'), Audible's split / pack / date brackets and brackets of the series name are fine; an author
  in the title only in folder / tag forms ('Author - Title', 'Title (Author)'). tests/test_f642_corpus_titles.py.
  F685 (batch 38, new popular set corpus_pop4 1000 EN + 300 DE, messy seed 5 + clean): (1) series_label_glued685: a NEW book's title =
  Audible's title + Audible's subtitle glued, Audible's title is the name of an own series and the subtitle a '<name>, Book N' label with
  the own number N -> Audible's title, like a clean start (messy 'A Vengeful Realm: The Scales of Balance, Book 1' became 'The Scales of
  Balance', 'Your Golden Ears: First Piano Lessons ..., Book 1'). (2) narr_as_author685: when Audible's co-authors are added to a NEW book,
  a current author who is none of Audible's authors but one of its narrators goes (narrator-as-author import 'Adapt': Samara Naeymi stayed
  beside Jay Boyce). (3) --auto scorer (tools/corpus_mess.py / corpus_eval.py) accepts deliberate forms it flagged as errors:
  '<title> N' when Audible's subtitle is only 'Book N' (F651 / F656), the subtitle's volume name as the title when Audible's title is the
  own series' name (title_is_series_name), F639's franchise owner's name cut ('Tom Clancy Code of Honor' by Marc Cameron), a series-label
  subtitle whose number is none of the RESULT's series numbers (F373 / F374 sub-series), 'Various' / 'a full cast' = 'Full Cast', degree
  chains ('MD MPH'); numbered truth series pair first ('Star Wars' #56 beside 'Star Wars: The Last Jedi'). Base runs re-scored: pop4 clean
  18 -> 0, messy 30 -> 12 errors. Open (not script): messy ASIN 'other product' = German books whose .de search is unrecorded (replay
  falls back to the .com twin) -> fill-misses; B094DWTT1C matched another volume (0.85 title) after a missed .com search.
  tests/test_f685_batch38.py.
  F687 (batch 39, live imports 2026-12-14): (1) joined_authors_split: a copyright line glued into the author tag ('#169;2003 HarperCollins
  Publishers Ltd', RE_COPYRIGHT687) is no author part, and slash_split_ok673 ignores empty sides ('Agatha Christie/Hugh Fraser/' - the
  trailing '/' refused the split; the narrator part goes, Audible's author stays). (2) No change: a series-label subtitle kept by the
  file-tag guard is cleared by the next quick run that embeds the book (embed_clears_subtitle; quick_poll re-runs a waiting book) -
  clearing without the embed comes back at every ABS scan (audit 2026-11-16 ping-pong). (3)/(4) abs_series.sf_xlist687 in audible_result:
  next to the book's own 'Science Fiction & Fantasy > Science Fiction' shelf, the only Romance ladder 'Romance > Science Fiction' goes when
  the summary names no love story (One Word Kill / Dispel Illusion), the only Mystery/Thriller ladder '... > Technothrillers' goes when the
  summary names no thriller sign (Second Foundation; library: Children of Time); their leaves leave the categories too. 'Literary Fiction'
  on Curtain is Audible's own ladder (kept). (5) A NEW book (NEW_BOOK_DAYS) whose Hardcover was blocked (source check / 429) gets a full
  re-check after HC_BLOCKED_RECHECK_H (6) hours instead of 'complete' - the rating-only pass never ran the year cross-check, so the
  audiobook's year stayed. tests/test_f687_batch39.py.
  F688 (batch 40, live rerun 2026-12-15). (1) Stale cross-listing genres: the series task's rebuild had written genres from Audible shelves
  that a later filter drops (Second Foundation 'Thriller' / 'Technothrillers' before F687, One Word Kill / Dispel Illusion 'Romance'); both
  steps then kept them as 'existing' genres (main genres stay unless Audible contradicts them, specific ones always; the book step keeps
  the series task's genres). Now audible_result stores meta_raw['xl688'] = abs_series.xlist_gone688(Audible's ORIGINAL ladders incl. bare
  roots, the final ladders): the genres no final ladder names at all. The book step (NEW books, 'xl688' present) marks them minus the
  ones Hardcover's readers vote (hc_voted_genres / hc_confirmed_genres666b) under genre_series_drops 'xl688|<key>' (kept like 'hcfix|');
  the series task turns a mark into a series drop (blocks fill + rebuild) unless >= half (2+) of the series' other volumes carry the genre
  WITHOUT a mark of their own (xl688_effective - One Word Kill / Dispel share the same misfiling). The book step only marks, the series
  task decides -> the book step's series_set_ branch / extra_drop agree (no ping-pong; Hard SF / Space Opera of the siblings stay).
  (2) abs_series.story_xlist688: 'Anthologies & Short Stories' / 'Anthologies' shelves on a book Audible numbers in a series (whole
  number) whose title / subtitle / summary names no collection (stories, tales, anthology, Erzählungen ...) are cut before that node
  (The Lost World = Jurassic Park #2: 'Short Stories' came from Audible's own two anthology shelves via the series task's REBUILD, not
  from fill_one). (3) abs_series.bare_romance_xl688: F646's bare Romance root next to a fiction ladder needs a love story in the title /
  summary (EN RE_ROM_WORDS687, DE RE_LOVE_DE688; summary < 15 words -> as before) - Prinzessin Insomnia's Audible.de 'Liebesromane' root.
  (4) genres_from_audible HC_SF_ZERO688: ONE real Fantasy ladder against Science Fiction that Hardcover's readers vote >= 4 times and
  Fantasy 0 times -> the Fantasy is the cross-listing (Parable of the Talents: 'Fantasy > Paranormal & Urban > Contemporary' + bare SF;
  rule (a) dropped the SF before the readers were asked). Library check: 1 of 4200 books changes (Parable). Its 'Thriller' is Audible's own
  'Thriller & Suspense > Suspense' shelf (kept). (5) F666's 'Audible gives it' set holds the hint genres of the book's own evidence also when the
  book has them already (Dual Class 2 / 3: summary 'this LitRPG Adventure' - hint_g_ leaves present genres out, so LitRPG counted as an
  import genre). (6) stale_coauthor688: a co-author OUR earlier audible_meta write added that narrator_coauthor665 refuses now goes on a
  new book with a cross-checked Hardcover entry (Tesla + Cassandra Campbell, Long Walk to Freedom + Sharon Gelman: F665 only stopped new
  adds; Audible still credits them, so F666 A / F674 never touched them). (7) series_label_write688: a new book does not TAKE a series-label
  subtitle of a series it is listed in neither in ABS nor on Audible ('The Karla Trilogy, Book 1' on Tinker, Tailor = George Smiley #5,
  written in 3 runs); labels of an Audible-listed sub-series stay F463 / F584 (Confessor 'Chainfire Trilogy, Part 3', test_shadow_p6 -
  a full 'never' needs the user's decision), F472 real subtitles in label form and F594's library form are no labels; a label the book
  has already stays (F373 / F374). (8) amp_case_only688: Audible's title that
  only differs by '&' / 'und' / 'and' or a small word it capitalises mid-title ('Rumo und Die Wunder im Dunkeln') is not taken; lower-
  casing a small word ('And The' -> 'and the') still is. Not changed: One Word Kill / Dispel 'Young Adult' (F626, the ladders name no teen
  audience - user rule F626). tests/test_f688_batch40.py.
  F689 (batch 41, realimp replay b39_rn2 + user decision 2026-12-15 'publishedYear is ALWAYS the first book publication, Hardcover's
  cross-checked year is the trusted source, no new network sources'). (1) Year: the 9 wrong replay years came from Hardcover's own
  release_year (Fall of Giants 2005, Lamentation 2000, Livewired 2014, Our Mathematical Universe 2012, The Year of the Locust 2018) or
  from Audible's recording year where F665 / F668 refused Hardcover (The Last Full Measure 1998: one edition; Jungle Book 1895; Thirty-Nine
  Steps 1915: unrated stub). hc_early_year665 now (a) no longer refuses an early year with too few editions either way (Hardcover taken),
  (b) weighs the editions near Hardcover's year against the recording-time ones (>= 3 there, >= 3x, <= max(2, n/4) in between, within 20
  years; was: exactly one stray edition) -> the recording-time year on a NEW book, a library book only keeps its year (F666). A stub's year
  20+ years before the recording is the original's (stub_old_year689, no edition check). hc_cache_entry keeps 'y' / 'ey' (Hardcover year +
  dated editions; data only, for offline library counts). 'Set by hand' (user_year666) unchanged: only journal 'manual...' entries (hand
  fixes the user ordered on review lists, most with lock tags) or a change outside the script count - no tool write ever blocks. No
  copyright / print-ISBN year signal exists in the code (fallback stays Audible's release). (2) Subtitles: Audible's subtitle that IS the
  name of an Audible series of the product other than the folder series, written like a subtitle (subtitle_series_name689: Unfettered
  'Tales By Masters of Fantasy'); own_asin_close689 (import ASIN = product, shared narrator incl. 'PhD' form, Audible's title, runtime
  within 1 % / 2 min) opens the new-book TITLE rule (Tom Clancy True Faith and Allegiance) but Audible's subtitle then waits for the
  cross-checked Hardcover entry (sub689_pending_ + hc_has_subtitle666; no kind line RE_KIND_ONLY689, no marketing line) and no ': tail' of
  the title is cut - as plain 'verified' it wrote ad lines (Jack Ryan 'INSPIRATION FOR ...', 1984 'New Classic Edition', 'The Play').
  foreign_title_case689: Hardcover's subtitle FIELD with 2+ capitalised function words ('Death And The King's Horseman' on War of the
  Worlds) is not filled. (3) narr_case689: a new book's narrator that differs from Audible's same recording only by odd letter case
  ('Chris HadField'; Mc/Mac/Van names kept). (4) own_write_refused689: on a new book our own last journal write of subtitle / title (tool
  source; journal_last now reads 'subtitle') that today's rule refuses (series_label_write688 / amp_case_only688) goes back to the value
  before it (source self_fix689, never judged again; a title only when our write took an '&' away - 'The Mirror & the Light' stays):
  Tinker, Tailor 'The Karla Trilogy, Book 1', Rumo & die Wunder im Dunkeln. Live journal check: 13 own subtitle / title writes match
  without Audible's series list (only NEW books are touched; the run also passes the product's Audible series, so listed sub-series labels stay).
  (5) RE_STORIES688 + cases / casebook / omnibus / short works / sketches / Fälle / Erzählband / Kurzkrimis ("Poirot's Early Cases").
  Replay (630 books, max-chunk-misses 1): gold diffs 20 -> 11. Open: Livewired / Our Mathematical Universe (Hardcover's year has a real
  share of editions; trusted), Book of Humans 2016 (Hardcover), Last Full Measure / Jungle Book need one recorded Hardcover editions-by-year
  request each (hc_year_language_ok), 1984 'Classics' needs Audible ladders (its product had no ratings in the recording).
  tests/test_f689_batch41.py.
  F690 (batch 42; NOTE: commit 3b8c4b1 is batch 41 = F689 - its message wrongly says F688). User decision 2026-12-15: publishedYear =
  ALWAYS the year of the first BOOK publication; Hardcover's own year proved to be edition years -> Wikidata first (supersedes F689's
  'no new network sources'). New module year_source.py (in Dockerfile / CI compile / namecheck). Order (YS.decide): (1) Wikidata: ONE
  SPARQL request per book (title + 'before the colon' + apostrophe variants as en/de/mul label or alias, hint:Query optimizer None -
  without it the query timed out), earliest P577 of the WORK: no P629 entity (edition / translation), no film / series / audiobook /
  play / book-series class (NOT_BOOK), an author (P50) label holding the book author's surname, precision >= year, not deprecated,
  1450 .. Audible's release of this recording; label matches before alias matches; a P577 qualified 'published in' (P1433) /
  'distribution format' (P437) = serialisation, only used without another date (Im Westen nichts Neues: Wikidata has 1928 AND 1929
  unqualified -> 1928 accepted, gold 1929). Exception: Hardcover and Open Library AGREE on a year before Wikidata's -> that one (The Last
  Full Measure: Wikidata 2000, book 1998). (2) else Hardcover's own year (hc_data 'year'; library pass: hardcover_cache 'y') when Open
  Library's top match (same title, author surname) has the same first_publish_year. (3) else the F689 Hardcover steps, (4) Audible's
  year - unchanged. year690() runs in the per-book part (with the cross-checked Hardcover book before stub689 / edition weighting; a
  decision sets hy_ = None so no Hardcover year step moves it; without a cross-checked book after the Hardcover block, Wikidata only) and
  year_backfill690() as a library pass before the series task (all listed books the per-book part did not do; LISTING690 from
  note_listing_item). lock_year and user_year666 (hand-set years) block both. Journal sources 'year_wikidata' / 'year_hc_ol' (abs_undo
  --field publishedYear; an undone value is never written again - abs_update rule). WRITES: books added in the last NEW_BOOK_DAYS
  always; library books ONLY with YEAR_WD_LIBRARY=true (F693: default TRUE since the user OK of 2026-12-15; false = new books only). Cache DATA_DIR/year_cache.json
  (key -> sig = ABS title + surnames, 'wd' candidates [{q, l, y, s}], 'ol', timestamps; merged with the file on save, saved in dry runs
  too): a positive answer is kept 365 days, a negative one re-asked after 60; a failed request (network, HTTP error, timeout) caches
  NOTHING and changes nothing (no notification); 403 / 429 or 3 failures in a row pause the lookups for the run. YEAR_LOOKUPS_PER_RUN
  (default 150 live requests, WD + OL each count), >= 1.1 s apart, one at a time; net_guard.OPTIONAL: these hosts never trigger the
  outage wait / GAVE_UP. Record / replay runs: the step is OFF unless YEAR_REPLAY=1 (old recordings have no Wikidata / Open Library
  answers - every book would be an HTTP-599 miss - and a copied year_cache.json would change replay years); with YEAR_REPLAY=1 it uses
  the test DATA_DIR's cache + recordings (RECORD_DIR records them; recorder _GAP 1.1 s for both hosts). To replay F690 in realimp /
  regress, record the year requests once (RECORD_DIR + RECORD_REUSE=1 + RECORD_ALLOW_LIVE=1 + YEAR_REPLAY=1, <= 2 requests per book).
  DRY list: tools/year_estimate690.py --data /config [--listing items.json] (offline: cached answers + hardcover_cache 'y' + results.json
  or a saved ABS listing; hand-set years skipped) and every full run writes reports/year_plan690.tsv (title, author, old, new, source,
  why). Evaluation gold.tsv (30 books, 37 live requests in total incl. 3 query trials): full chain 25/30 right, 27 with a year (Wikidata
  23 right of 24 taken, hc+ol 2/2); wrong: Im Westen 1928 (serial, see above), The Book of Humans 2016 (no Wikidata date, Open Library no
  match -> F689 Hardcover); no year from (1)/(2): Tesla: Man Out of Time, Endurance (Lansing), Dual Class (F689 / Audible decide; the
  library has 1981 / 1959 already). The five earlier Wikidata misses of the eval run were transient errors (answered on retry).
  tests/test_f690_year_wikidata.py (fixtures/f690/rec: 5 recorded answers for the offline replay test).
  F960-F971 (2026-12-23; the rules with an example and the measured counts each: docstring of ebook_meta.year_pair_plan960): the last part of year_pair_pass877 for an audiobook and
  an e-book of one book whose years the plans F877 / F892 / F898 / F912 / F919 leave different or empty. Only stored evidence, no request. It needs an answer of Wikidata ('wd' in the
  cache, also an empty one), writes as 'year_pair877' and never moves locked, undone, reviewed or hand-set years; the year you set at an audiobook goes to its e-book (F969, 'Trust').
  year_pair877.json: 'also' = the other years weighed and refused; guard867 keeps the books' own steps from writing one of them ('The Romanovs' 2012 <-> 2016); 'adv' = Wikidata may
  still correct it. F971 is in year_source.decide: Hardcover's own year and Open Library agree on a year between Hardcover's main edition year and Wikidata's ('The Secret Garden').
  Review: the edition of a pair that was right already gets an entry, too ('bad' empty), else its own step undid the pair ('Johannes Cabal'); F962 / F965-F968 / F970 tightened after
  spoiling known years (docstring, last paragraph). Translations carry the ORIGINAL's year (all German copies whose original is here do).
  Left open on purpose: Open Library, a lone edition and the file against the recording ('World Unbound'), one description's year at Wikidata ('Der nasse Fisch'), translations without
  their original here, light novels (F851). tests/test_f960_open_pairs.py
  F980-F985 (2026-12-23, user request; all 927 publishers and 307 genres of the four libraries read; dry run over 10,031 books: 609 publishers, 100 genre lists, 2nd and 3rd run 0).
  F980: `abs_series._HOUSES980` = the publisher's own name + the other names of the SAME house; `house980()` runs before the learned map of F790 in `apply_spellings790`, so in abs_update (every source but
  yours: applied: / review / manual / book_page) and in `spelling_pass790`. A new pair goes into the table, never into publisher_clean755 (tests there: a series name alone is 'ok'). Imprint and parent house,
  audio label and print house, two countries stay apart; 'X; parent house' loses the parent (RE_PARENT980). F982: `AUDIO_HOUSES982`, on recordings only: Yen On / Yen Press -> Yen Audio, Podium Publishing ->
  Podium Audio (Audible names it so on all 10). There is NO general rule 'Audible's publisher replaces another one': tests/test_behaviour_r126.py (Blackwing, Baptism of Fire) decides the opposite.
  F981: `pub_none981()` = the book's own series, title, narrators or (book before 1950) its author as publisher; never a known house, an imprint's line ('SF Masterworks') or a name two authors here have as publisher (spellings790.json 'houses'); RE_PUB_NONE921 = no publisher anywhere (+ Smashwords, Draft2Digital, PublishDrive, '[place]').
  abs_update never writes either (`publisher_none981`); an audiobook's is cleared by spelling_pass790, an e-book gets its ISBN edition's (loop F824, once per value). An author on his own newer book stays.
  Review: your own choice (`yours981`: journal source manual / review / applied:book-...) is not respelled by the stock pass; new_books counts the other name of the same house as spelling, not as a correction.
  F983: `_GENRE_SYN` + `RENAMED983`: Military & Wars, Crime -> Crime Fiction, Biological Sciences -> Biology, Education & Learning -> Education ('education' is in the F756 list like its old name). The F756
  filter in abs_update no longer empties a book ('On Writing': every genre it has is on the list).
  F984: `lone_genres984()`: Thriller / Romance (+ the sub-genres of those categories) goes when Audible files only THIS volume there: 2+ other volumes of series + author with categories, none has it, 5+ votes at
  Hardcover with a main genre among them and none names it ('The Ruby Knight'); 'Romance > Fantasy' alone takes 'Fantasy' along ('The Hollow', a Poirot); never a book's only genre. Worked out anew in every run from the stored categories, kept in genre_series_drops ('lone984|key'). Not for Mystery, Horror, Crime Fiction (hits were wrong).
  'Classics' on the Elenium stays: Audible names it on all three volumes, F87 allows it before 2000.
  F985: `ebook_meta.genre_pass985()`, source 'ebook_genres985' (brake EVERY_RUN): e-books without a genre: folder twin, series (two volumes with genres or more; '(Web)' then counts like the books), Hardcover's stored votes with the thresholds of hc_genres
  (3+ votes, 20 % of the top, 10+ in all: `votes_genres985`); renames + F984 for the others. Twin
  with only F756 names = stays empty. First full run after the deploy without the brake (609 + 56 books are over its limit), else spelling790|publisher is held for your release.
  tests/test_f980_publishers.py, tests/test_f983_genres.py
  F990-F994 (2026-12-23, errors of the day's imports; all 133 first results of new_books.json read; dry run over 10,000 books: 12 books + the omnibus, 2nd and 3rd run 0, no Hardcover request).
  F990: `ebook_meta.file_author990()` + `series_ours990()` in hc_step, source 'file_author990': Hardcover's book has our title (or ISBN) and only other authors, the e-book file's own OPF names them and none of
  ours, AND Hardcover's book stands in OUR series with our number while another volume of it is our author's at Hardcover ('Thunderbolt from Navarone': Sam Llewellyn, 'Alistair MacLean' was the series folder) ->
  Hardcover's authors (at most 2 requests). Without the series it is as likely a WRONG FILE under the same title ('Eclipses'): the folder's author stays, the review entry says that the file names the other one. A pen name
  (whole series under it at Hardcover) never changes. Never a lock, your own choice, an audiobook with our author, a handle ('JKSManga'). Stock: `author_due990`, once per title + author (state 'a990').
  F991: `numbers991()` in MF.run ('Dead Moon', '14' in Threshold Universe, Hardcover's Threshold #3, #1) - only where the NAMES differ (the same name: hc_number915 / number_pass859): the BOOKS of all libraries prove that
  both series count alike: two other volumes with the same number, none with another, and the neighbours #n+1 and #n-1 are among them (behind the last common volume a sub-series or a prequel counts otherwise: 'Rincewind' #3 = Discworld
  #5, 'The Ballad of Songbirds and Snakes' #4 = #0); or one + the other edition's number; or nobody has a number, the series is called like Hardcover's #1 and Hardcover numbers all of them 1..n ('Sapiens', 'Homo Deus').
  Then number_doubt915 / left_alone915; never a book of several volumes. Kept in main_fields924.json ('num'): guard() does not let Audible's list without a number take it off. Measured by hiding every number of the stock, also with
  only 1-3 other volumes: 0 wrong (the first version: up to 19 of 5,400). Stays open: Elric Saga (counts otherwise), The Goblin Emperor (#1 is taken), Solar Cycle / Riyria Universe / Great Lives.
  F992: `omnibus992()` in number_pass880: a title made of volume titles of its series ('A/B', 'A, B and C') = their range; with a gap between them only a #0 goes. A real prequel #0 stays.
  F993: `MF.blurb993()` in clean_subtitle (= every write), new_book_subtitle and the stock: a subtitle that is only a quoted line of praise ("'An excellent short study'") or a quote + its paper is none; '"The Music
  Room"' and '"Dead End" - BOOK ONE' stay. A file tag: cleared once, as F973.
  F994: `mc_name994` / `plain_names994`: 'Mcenroe' -> 'McEnroe' (narrators only: ABS finds AUTHORS case-blind, the write would come back in every run; never a first name, 'Mchunu'), 'Dr' goes when the person stands without
  it on the book or its other edition, a reader one letter away from the book's author is that author; kept by guard(). NOT solved: the year of 'I Am Malala' (2012 at Hardcover and Open Library, 2013 is right): Wikidata +
  the recording's release say 2013, but for 'The Radium Girls' the same two say 2017 and 2016 is right - only the copyright page tells them apart.
  tests/test_f990_new_book_fields.py
  F1000-F1006 (2026-12-23, import 'The Guns of Navarone/Force 10 from Navarone': title and author of the file right, text and cover 'Air Force One Is Down'; the trial found a second one,
  'Fight Club 3' by Chuck Palahniuk = 'Hard Justice: The Asylum Fight Club Book 3' by Bianca Sommerland): `ebook_content.py`. EPUB only.
  F1000 `read()`: pages in reading order, one pass; HTML titles, lines of the first pages (lists 'Also by ...' cut), headings, ISBNs, word counts. Limits per page / file / time; > 6 MB through HTTP ranges. The OPF is not
  evidence: in both cases it was right and the text wrong.
  F1001 `judge()`: 'wrong' needs BOTH: nothing of this book (title at the beginning, own ISBN, own words of the title, title in the text, names of the description incl. the twin's) AND another book (running HTML title, title page
  beside 'by' / author / year, a title + author of the library, or another author at the copyright line while ours is nowhere in the text). Names = capitalised words few descriptions of the library have (`Library`; German: only
  words no second author's description has, every noun is written like a name). The author in the text and fewer than 4 names known = 'unclear': another title of the same book is possible (translation, UK / US title).
  F1002 other volume of the series: series + number titles by the number beside the series name ('label' needed), others by the titles of the author's / series' books on the title page; not when that name is the name of the
  series ('Space Team'), a collection, the same number, or (no two numbers of one series) the names fit. A page title of an excerpt ('page') is no title page.
  F1003 'omnibus' (parts of 'A/B' or #1-3 that no page names; numbered parts: also none of their own names), F1004 'unreadable' (DRM, broken): review list only, no order.
  F1005 state per book: s = listing size + time, p = size + time of the file itself (the mover touches only the folder: not read again; no inode, the mover changes it), v, why, dg = digest of open books: a new book is judged
  again from it when its title / description comes in a later run (14 days; the file is read again only when that says 'wrong'). A changed file has no finding until it is read. VERSION up = every book that is not 'right' is read again.
  F1006 EBOOK_TEXT_CHECK = auto (default) / new (only new files) / all (stock in the next whole-library run, any hour) / off; EBOOK_TEXT_PER_NIGHT 1500, 30 min per run (a pass for new rules: F1290, SEVERAL_NIGHT, night job). New: added or changed < 48 h ago, 40 files / 60 s per run.
  False alarm: tag lock_all or 'ignore' on the book takes order and entry away. A volume whose file names no title and has only the names of the series = 'unclear' (counted, no order).
  Review of package 62 (79 other e-books: 0 false alarms, 77 right, 2 unclear; 1429 wrong pairs: 975 found, 424 unclear, 30 'right'; hard cases: own title there but pen name + useless description was 'wrong' for 29 of 125):
  - no 'wrong' when the title stands at the beginning; same title by somebody else = 'unclear'. The other person must not be a cover artist / translator / editor / foreword / excerpt (`RE_CREDIT`), and without 4 known names of the
    description the copyright line is not enough ('Delemhach' = 'Copyright © Emilie Nikota'): a title page of the other person's book is needed (`page_of`). An author spelt otherwise ('Dostoyevsky', 'Stower') is found (`author_seen`).
  - a digest asks only the question: before an order the file itself is read again (an author named once is not in the digest). Lines 'excerpt from / coming soon / Originaltitel' name no title page (`RE_AD`).
  - UK / US titles: half of the description's names there = 'unclear'. An omnibus part counts as missing only when 3 names of its own are missing too ('Northern Lights' = 'The Golden Compass').
  - `tries` (by folder, a new file may be a new ABS item): after MAX_TRIES 3 wrong files the 4th gives no order, only the review entry 'no further download'; the first right file resets it.
  tests/test_f1000_ebook_content.py
  F1010-F1017 (2026-12-23, the gaps of the stock; dry run over 10,000 books: 25 publishers, 2 years, 3 narrators, 9 audiobooks' + 9 e-books' genres; 2nd and 3rd run 0, also after a scan has put the old values back). `MF.publishers()` in ebook_meta's stock passes, before
  spelling_pass790; only EMPTY fields, never a replacement. Quick runs: `only` = the new books (e-books after MF.run, audiobooks in `new_audio()` before the embed).
  F1010: `audible_house1010()`, source 'publisher_audible1010', no request: Audible's stored publisher (results.json compare 'Verlag') when the narrators are the same and the length fits to 1 % (a product the book does not carry: 0.5 %).
  Beyond that (up to 10 %) only with two or more other volumes read by the same people, nine of ten this house. Why so narrow: the British and the American edition of one recording differ by 1-4 % in length ('Song of Susannah' 49,186 s
  Hodder, 50,940 s Simon & Schuster). 300 of 318 books "agreed" at 5 %, but most of these had the publisher from this very record; of those with another origin and no volumes to compare about a third had the British house. With these limits 247 of the 318 are judged, 246 the same, the other is parent / imprint ('The Killer Inside Me'). An ASIN we
  replaced (`journal_last` asin, `moved`) = the file is another edition: volumes only. So 'Holly', "Lisey's Story", 'Rules of Civility', 'The Silent Patient', 'Inkheart', 'The 7 1/2 Deaths', 'Tom Gordon' stay empty here.
  F1011: `block_house1011()`, source 'publisher_isbn1011', no request: an e-book's ISBN lies in the number block (9-12 digits) of ONE house (two other books: stock + kept edition lists `kept_editions1011`) AND that house has most of the series (else
  of the author). Hidden and guessed anew: 766 of 819 the same; the other 53 read one by one: imprint / parent or a wrong entry of the stock, one sister imprint in Random House's shared e-book block ('The Crossing'). An author's own name
  is right when the block is his ('Ryan Cahill', 'Michael G. Manning'). Not from print shops' customers (by name: Independently published, CreateSpace, Ingram), not a series' name as publisher. Without an ISBN: no guess.
  F1012 / F1013: source 'publisher_hc1012': what is left asks Hardcover, 25 audiobooks per request (`HC_AUDIO1012`: same ASIN / ISBN, or all narrators; the length within 1 % in both cases, one house only) or 100 ISBNs per request (`HC_ISBN1013`; an answer of
  400 editions is cut off -> asked again in halves); 300 books per run, publisher1010.json = question + answers without a publisher (again after 30 / 90 / 180 days; a write held back: next day; a new ASIN, ISBN or match asks at once; no answer from
  Hardcover = nothing noted). First run about 6 requests, a normal day 0-2. Stops with hc_backlog_used like the other repeated checks.
  F1014: `strong_year1014()`: an English e-book (no light novel) without a year takes Hardcover's first year when 5+ and half of its dated editions carry it and nothing but one stray date is earlier; twin and Wikidata must not contradict.
  F1015: name_typos909 also corrects two swapped neighbours in the first name when the right full name stands here, its first name has 10+ people and nobody else carries the other form ('Micheal Maloney'). Not 'Micheál', Jon / John, Kristin / Kirstin.
  F1016: `abs_series.hist_fantasy1016()` beside F984 ('lone984|key'): Fantasy / Epic / Historical / Military Fantasy goes from the books of an author of historical novels (4+ books with Audible categories, at most a third under Fantasy, Hardcover's votes over
  all of them 10+ and 3 : 1 for history) when the book's own readers name history more often and most of its series is no fantasy at Audible. Only Conn Iggulden (6 audiobooks, 6 e-books). By the votes of ONE book it was wrong ('Musashi', 'Cloud Atlas').
  Mystery / Thriller / Crime Fiction / Suspense and their historical forms (`MYS1016`) go when the readers name history 20+ times and 10 : 1 over all his books, at most once on this one: Iggulden's five Emperor novels, Cornwell's 'Death of Kings', 'The Lords
  of the North', 'War Lord' - every hit read. 'Historical Thriller' / 'Historical Mystery' becomes 'Historical Fiction' when nothing else says history.
  F1017: `MF.nobody1017()`, source 'narrator_nobody1017': a narrator that names nobody (`NOBODY1017`: 'Library of Congress recording', 'Unknown', 'uncredited') is cleared, then F957 may write who is named in the recording. Casts stay ('Full Cast',
  'the Full Cast Family', 'Words Take Wing Repertory Co', 'Various').
  F1200 (2026-12-23, 17 audiobooks without a narrator, nine name the reader; 7 written in the dry run): `framed()`: a credit in the closing announcement counts though the title is misheard ('the end of the one by Stephen Donaldson, and read by John Chancer'): the author is
  named, no advert, no word foreign to title and series, AND the recording opened with title + author, or the formula 'in the studios of ... for the Library of Congress' follows, or these narrators read another volume here. A title of another book of the author here never without the formula.
  `settled()`: 'Part II' = 'part two', no series name between title and number. `find_title`: misheard across the words by its sound ('The Back to War'). `catalogue()`: the SPELLING comes from the catalogue record of this very book (title, author, spoken recording, length within 5 %, same number of readers):
  recordings of the Library of Congress from its talking book catalogue (SRU, http://lx2.loc.gov:210/NLSBPH) BEFORE Audible, which may know another 'Patrick Hogan' (he is Patrick Horgan; 'Brian Khan' = Brian Conn, 'Doug Ramsdale' = Doug Ramsdell) - a record that names somebody else forbids the name;
  German ones Audible does not know from the German National Library (SRU, https://services.dnb.de/sru/dnb; 'Talbach' = Katharina Thalbach). Both without registration. MAX_CAT = 3 questions a run, answers in spoken957.json ('cat'), without a proof again after 180 days; no answer is never a no (`fetch`: a thread, 40 s, 4 MB, no redirect; that question again after 3 days, 'bad' in the state file). The interface of the Library of Congress is plain http: `parsed` refuses a
  document type, `valid_name` lets only Latin names through, and a name counts only when it is the heard one. A reader the record names without listing him = '' (one more). Review 2026-12-23: `RE_TALKING` (recording for the blind): that Audible has somebody of the heard name proves nothing - he needs a
  book of the same series / author, or entry `model` (better speech model) + a narrator of Audible's STORED answers. `reads()`: '<Name> liest / reads <title> von / by <author>' at the start: name from a catalogue record only ('Gerhard Dongus'). `own_title`: a place that names another book of the author here is not ours.
  Another file under the entry (length > 2 min off): `other_file` = its transcript proves nothing, `drop_old` clears the name this rule wrote for the old file (the chain listens only to books without a narrator, then it is proven anew). A new transcript of the same file changes no written name.
  Still empty: The Willows and Beyond (RNIB, heard 'David Ford' and 'David Fulton', no open catalogue; the better model hears 'David Thorpe', whom Audible's stored answers know: written once that transcript is there), Die Verwandlung ('Martin Schliederer' is in no catalogue), and eight that name nobody. NOT built: a narrator from length + publisher alone ('Carrie': Hardcover has Sissy Spacek at 26,668 s, ours 26,820 s). tests/test_f1200_spoken_proof.py
  Left empty on purpose: 313 e-books without an ISBN, self-published ones; descriptions Hardcover does not have; series numbers of umbrellas, anthologies and companions.
  tests/test_f1010_publishers.py
  F692 (batch 43, user decisions 2026-12-15, Star Wars import review). FRANCHISE SERIES (abs_series franchise_*692): Audible's
  catch-all series of a franchise ('Star Wars' #55 on The Force Awakens, #10 Master & Apprentice, #4 Light of the Jedi - also from chain
  folders 'Author/Star Wars/04 - Title' -; 'Star Wars: Legends', 'Star Wars (Zahn)', 'Star Wars: Disney Canon Novels') is no real
  series. A book gets its real sub-series FIRST, named '<Franchise>: <Sub-series>' with its number ('Star Wars - The Thrawn Trilogy -
  Legends' -> 'Star Wars: The Thrawn Trilogy', 'The Hand of Thrawn Duology' -> 'The Hand of Thrawn', 'Darth Bane Trilogy' -> 'Darth
  Bane', 'A Clone Wars Novel' -> 'Clone Wars', '... Series' suffix off), then ONE UNNUMBERED umbrella LAST (ABS shows the first series
  on the card): 'Star Wars' for canon, 'Star Wars Legends' for Legends books; a standalone gets only the umbrella; 'Star Wars (Zahn)'
  goes. Canon / Legends (franchise_kind692): 'Legends' in a series name (own / Audible: 'Star Wars: Legends', '... - Legends') or in title /
  subtitle (the 'Star Wars Legends' banner) -> Legends; Audible's NUMBERED catch-all 'Star Wars' #N (Disney's list) -> canon; else the
  first-publication year <= 2013 -> Legends, >= 2014 -> canon; nothing -> canon ('default'). FRANCHISE_UMBRELLA_MODE: 'split' (default),
  'single' (both 'Star Wars'), 'none' (no umbrella). HARD RULE (user): an umbrella NEVER carries a number - abs_update strips it for
  every write (strip_umbrella_numbers692; a write that would only number it is dropped), fill_folder_numbers / fill_from_subseries /
  fill_folder_series skip umbrellas, find_merges ignores franchise names (franchise_books692 owns them - no merge ping-pong with
  Audible's 'Star Wars: Legends'), write_series_index / the report's gaps / SERIES_BOOKS (missing volumes) leave umbrellas out
  (umbrella_series692). An ABS rescan that reads 'Star Wars/55 - ...' from a folder again is corrected by the next run.
  Scope (user): ONLY the franchises of FRANCHISE_UMBRELLAS (env, '|'-separated, default 'Star Wars|Star Wars: Legends|Star Wars
  Legends|Star Wars (Zahn)'; '' = off) - Discworld 1-41, Horus Heresy etc. stay. Titles lose franchise decorations ('Star Wars: The Old
  Republic: Revan' -> 'Revan', 'Shatterpoint: Star Wars Legends', 'Vision of the Future: Star Wars (The Hand of Thrawn)', 'The Rising
  Storm (The High Republic)', "Star Wars Queen's Peril", 'Life Debt - Aftermath, Book 2', '(Unabridged)' tail); a LEADING sub-series name
  only after the franchise name or with 'Book N' ('From a Certain Point of View: Return of the Jedi' stays; '... Series' names are never
  title labels); nothing is cut down to a bare franchise / sub-series name. Subtitles that are only labels ('Star Wars Legends (Darth
  Maul)', 'The High Republic', 'Book II', 'A Novel of the Old Republic', 'An Alphabet Squadron Novel', '20th Anniversary Edition') -> ''.
  A text-only match (no franchise series) needs a fiction genre ('Star Wars: The Essential Guide' stays). Numbers: Audible's; a list
  WITHOUT numbers ('Star Wars: The High Republic') or a volume after all numbered ones (Prequel Era: Battle of Jedha) takes Audible's list
  position 'sort' (franchise_seq692; series_members.json members now store 'sort' - old entries get it at their next refresh). Book step
  (after the series-label subtitle clean-up): catch-alls out, the verified product's sub-series in (renamed), umbrella last, title /
  subtitle cleaned (no write when the book has the value already), a NEW book's title = Audible's cleaned title when >= 0.8 similar
  ('Star Wars [Masters & Apprentice]'); locks respected. Library pass (series task, before the merge search, journal source
  'franchise692', abs_undo): the same for every listed franchise book from the cached series lists (a sub-series the cache does not know
  yet comes with the book step); a subtitle the files carry as tag is not cleared. Hardcover's featured series never fills a catch-all
  (a sub-series is renamed), the missing-volumes report maps '<Franchise>: <Sub-series>' to Audible's list, the Hardcover subtitle fill
  never re-adds a franchise label. canonical_genre: '<x> Audiobook(s)' shop shelves ('Star Wars Audiobook') and a listed franchise name
  are no genres (Audible's "Children's Audiobooks" stays). tools/plaus_rules: flags franchise labels / catch-all series. ROLLOUT on the
  existing library: an ONLY_ITEMS run of the Star Wars keys (book step) - offline plan of 2026-12-15 in the batch report (45 books).
  F692 also: (a) foreign_sub692 in hc_title_tail (= both Hardcover subtitle fills): a 2-6-word subtitle that shares no word with the
  title, has no English / German function word and is mostly Romance word shapes ('Third Girl' + Hardcover's 'Tercera Muchacha'), or a
  foreign_for_book line, is the title in another language - not taken. (b) trailing silence (B0145UL4MI 'The Force Awakens' 0 chapters:
  the m4b had no chapters, the file is +249 s = 256 s of silence after the outro, so same_recording failed and the pauses could not prove
  Audible's 19 long chapters): chapter_audio.trailing_silence(); audio_chapters(same_rec=) in the two 'not verified' chapter branches
  re-checks runtime +-2 min + narrator (not FILLED_NARR) on the file without its trailing silence (>= 60 s) and then takes Audible's list
  via loose_chapters, whose length check also leaves the trailing silence out. tests/test_f692_franchise.py, tests/test_f692_umbrella_e2e.py
  (book step twice + series-task passes twice on The Force Awakens / Darth Plagueis: umbrella unnumbered, no ping-pong, no index / missing-volume entry).
  F693 (user decisions 2026-12-15, Star Wars import review part 2; on top of F692). NAMING LAW: every sub-series is 'Star Wars: <Series>'
  with exactly ONE colon (franchise_series692: inner ' - ' / ':' become a space - 'The High Republic - Prequel Era' -> 'Star Wars: The High
  Republic Prequel Era', 'Thrawn: Ascendancy' -> 'Thrawn Ascendancy'); LEGENDS books (franchise_kind692) name it 'Star Wars Legends:
  <Series>' ('Star Wars Legends: The Thrawn Trilogy', '... Darth Bane'), canon 'Star Wars: <Series>'; umbrella last as F692. FIXED LISTS (abs_series FIXED_SERIES693,
  franchise_fixed_series693 after franchise_series_fix692; normalised title + author surname, no author known -> title alone): 'Star Wars:
  The High Republic Phase I' 1 Light of the Jedi / 2 The Rising Storm / 3 The Fallen Star, '... Phase II' 1 Convergence / 2 The Battle of
  Jedha / 3 Cataclysm, '... Phase III' 1 The Eye of Darkness / 2 Temptation of the Force / 3 Trials of the Jedi; 'Star Wars: Padmé' 1-3
  Queen's Shadow / Peril / Hope. Every OTHER High Republic sub-series goes (YA, middle grade, audio dramas, 'Prequel Era', '#0', also from
  Audible's product list and Hardcover's featured series) -> umbrella only; a book first published before 2020 is never High Republic (Lost
  Stars 2015 had 'The High Republic (Young Adult)'). Audible's unnumbered film tie-in lines ('Star Wars: The Last Jedi', 'Journey to Star
  Wars: ...') go (a numbered film-named series stays). 'Journey to Star Wars: <Film>' is a label: title 'Journey to Star Wars: The Last Jedi:
  The Legends of Luke Skywalker' -> 'The Legends of Luke Skywalker', subtitle 'Journey to Star Wars: The Last Jedi' -> ''. 'From a Certain
  Point of View: <Film>' keeps its full title (RE_TITLE_SERIES693: never a title label, also without '... Series'). Era labels in titles
  (LABELS693: 'Star Wars: Bloodline - New Republic' -> 'Bloodline'). RERUNS (known F692 gap): the confirmed product's title ('Star Wars
  [Masters & Apprentice]' -> 'Master & Apprentice') also on library books / reruns when the title is tool-made - it carried a franchise
  label now, or it is our own last journal write; never over manual_fields or your applied / review / book-page decisions (abs_update keeps
  your undo). Genres: genre_dups693 drops 'Western' next to 'Westerns' (audible.com's History > Europe > Western; Lonesome Dove) in
  _rebuild_genres_core, normalize_genres and every abs_update genre write. Names: inner double spaces collapse ('Daniel José  Older') in
  Audible's authors_raw / narrators_raw, every non-user abs_update authors / narrators write and find_author_fixes (library author rename).
  Authors: a NEW book whose every author credit is a company (company_name691, now also '... Library') gets Audible's authors of the verified
  recording ('Lost Stars': 'Listening Library' -> Claudia Gray; the co-author step had ADDED her next to the publisher). YEAR_WD_LIBRARY
  default true (F690, user OK). tools/plaus_rules: 'franchise sub-series with more than one colon'. tests/test_f693_star_wars_decisions.py
  (real import rows Phasma, Thrawn: Alliances, Path of Vengeance, Canto Bight, Bloodline, Lost Stars; book step on Phasma / From a Certain
  Point of View / Lost Stars / Master & Apprentice rerun).
  F694 (live rerun of 67 Star Wars books 2026-12-15, rerun43A; on top of F692/F693). TITLES: every title taken from Audible for a franchise
  book goes through the same franchise cleaning (abs_series franchise_title694 = franchise_title692 with franchise_subs694 - sub-series
  names + LABELS693; None when it still names the franchise -> the cleaned own title wins): the rerun path (F693) took Audible's raw
  'Journey to Star Wars: The Last Jedi The Legends of Luke Skywalker'; a title an EARLIER step took from Audible's raw title (its
  normalised text ends Audible's: 'Star Wars: The Last Jedi Cobalt Squadron' -> 'The Last Jedi Cobalt Squadron') is replaced by the
  cleaned form ('Cobalt Squadron'). 'Journey to <head>: <Film>' needs no colon after the film; a film name (_FILM693) right after the
  cut franchise head is a label ('Solo' only with a colon, never down to the bare film: 'Star Wars: The Force Awakens' -> 'The Force
  Awakens', nothing left that names the franchise). LEGENDS (franchise_kind692 via legends_banner694): only the banner counts - '<head>
  Legends' / '<head>: Legends' followed by end, ':', '(', ',' or a dash, or 'Legends' as a name SUFFIX ('... - Legends', ': Legends',
  '(Legends)'); 'The Legends of Luke Skywalker' (2017) is canon. SUBTITLE: 'A/An <1-5 words> Novel' of a franchise book is a label
  ('A Han and Lando Novel'). SUB-SERIES NAMES: small words (of/the/a/an/and/or/in/on/at/to/for/by/from/with) after the first word in lower
  case ('Star Wars: Reign Of The Empire' -> 'Reign of the Empire'). SERIES ORDER: ABS lists series in LINK order (like authors, F402) -
  a sub-series added to a book that has the umbrella already landed behind it (Light of the Jedi / The Rising Storm / The Battle of Jedha
  ['Star Wars', '... Phase I' #1], the library pass rewrote it every run). abs_update: when the wanted list ends with an umbrella, the
  old list has one and one PATCH would leave it out of place, the list WITHOUT the umbrella(s) is written first, then the whole list
  (journaled as one change; a failed second write restores the old series). tests/test_f694_star_wars_followup.py.
  F695 (live rerun44A, on top of F694). LEGENDS EVIDENCE: our own umbrella '<head> Legends' in the book's series list kept a wrong kind
  alive ('The Legends of Luke Skywalker' from F692's title-word bug). franchise_kind692(own_umbrella=False, aud_texts=) on the book step
  with a verified product (not unconfirmed / related edition): our umbrella is no evidence; Audible's series (also its 'Star Wars: Legends'
  catch-all), Audible's own title / subtitle banner (F692 cleared ours: Shadow Hunter 'Star Wars Legends (Darth Maul)'), our 'Star Wars
  Legends: X' sub-series, an ABS 'Star Wars: Legends' (Audible's spelling) and the year rule decide. The library pass (no Audible data)
  still counts our umbrella - it never flips a book, the book step corrects it. CASE RENAME: ABS matches series names case-blind, so a
  franchise sub-series renamed only in case ('Star Wars: Reign Of The Empire' -> 'Reign of the Empire', F694) landed on the old entry again.
  franchise_books692 (library pass) uses the merge step's case path: every book of the old spelling leaves it first (ABS drops the empty
  entry), then the normal write links the new spelling (journal 'old' = the list before the case step, as F341); not when a locked book
  holds the old spelling. SHORT NAMES: the short name of the book's OWN sub-series ('Aftermath' of 'Star Wars: The Aftermath Trilogy';
  'The' / Trilogy / Duology / Quartet / Saga / Cycle off, >= 4 letters, never '... Series' / From a Certain Point of View) as a title prefix /
  suffix is a label (cut_short695: "Empire's End: Aftermath" -> "Empire's End", 'Aftermath: Life Debt' -> 'Life Debt', 'Darth Bane:
  Path of Destruction' -> 'Path of Destruction'; 'Aftermath' itself stays; also in franchise_title694); a subtitle that is only the title +
  the own series name (short or full: Hardcover's "Aftermath: Empire's End") -> ''; franchise_subtitle692 also takes the bare short name
  as a label (blocks the Hardcover fill 'Aftermath'). tests/test_f695_star_wars_followup2.py.
  F696 (live import B0CF3QR7TC + rerun43A Lost Stars). BARE TITLE: a franchise book whose title has no own words - only a franchise /
  umbrella name, the franchise name + a sub-series / era label ('Star Wars: The High Republic') or an era label alone (abs_series
  franchise_bare_title696; a sub-series name WITHOUT the franchise name - 'Thrawn', 'Aftermath' - is a real title) - takes the verified
  product's franchise-cleaned title (franchise_title694: 'Tales of Light and Life') in the book step, new AND library books; never over
  manual_fields / lock_title. HARDCOVER SEARCH: hc_target_titles puts the franchise-cleaned Audible / ABS titles FIRST for a franchise book
  (search query + scoring; the raw titles stay as further targets): 'Tales of Light and Life' (was rejected 0.79), 'Lost Stars' (0.84).
  _hardcover_lookup's search author is the first credit that is no company (RE_COMPANY691: 'Listening Library', '... Audio'); only
  company credits -> the title alone. The cleaned-title queries never REPLACE the raw ones: when targets[0] is cleaned and a later target
  still names the franchise, its three queries run after the cleaned ones (hc_golden_check batch 51 Revan: cleaned 'Revan' 0 hits, raw
  'Star Wars: The Old Republic: Revan' accepted). tests/test_f696_franchise_bare_title_hc.py.
  F697 (user rules 2026-12-15; live imports Pines B09VNFV4XF / The Sum of All Fears B00IEIB2UC + rerun43A years). (1) HARDCOVER SUBTITLE
  FILL (hc_title_tail / hc_subtitle_fill666, new books) passes the same new-book subtitle check as Audible's (hc_sub_ok697 wraps the hs_
  expression = new_book_subtitle with the book's series + Audible's series / authors / publisher of the product; a line it drops or cuts
  is not taken, log '⏭️ Hardcover's subtitle ... (new-book subtitle check, F697)'): Pines had Audible's 'Wayward Pines: 1' refused, then
  Hardcover's 'Wayward Pines: 2' filled. (2) SERIES LABELS (series_label697, in new_book_subtitle): '<Name>, Book N' / '<Name> Book N' /
  '<Name>: N' / '<Name> #N' - <Name> one part (no comma / bracket) - whose words equal those of one of the book's OWN series (folder series
  + Audible's series with the folder number; all of Audible's without a numbered folder series) once brackets and a / an / the / novel(s) /
  series / chronological / publication / reading / order / book(s) are dropped, is a label, ANY number ('Jack Ryan, Book 6' under 'A Jack
  Ryan Novel (chronological order)' #7, 'Wayward Pines: 2' on #1). Equal word sets, not subset: the suite holds deliberate keeps with
  another number that a subset match cleared (F661B 'Sookie Stackhouse Southern Vampire Mystery #12' on #11, F662B 'An Edward Mead Legal
  Thriller, Book 2' on #1, F664 'Außenseiter Buch #9' on #8, F450 'Discworld, Book 5' on a Death book = Audible Discworld #4, F584 'Chainfire
  Trilogy, Part 3, ...', F472 '(20th Anniversary Edition), The Thrawn Trilogy, Book 1'). Real subtitles have no such form ('A Story of the
  French Revolution', 'Lockdown'). Only the new-book check (Audible + Hardcover fill); library subtitles unchanged. (3) YEAR: (a) a
  Hardcover ID (ASIN / ISBN) or cached hit whose title is in another language than the English / German book (hc_foreign697 =
  abs_series.foreign_for_book with HC_CTX lang: 'Il Sentiero della Distruzione') is no match while title + author can be searched - the
  search's accepted hit wins (any, rated or not); nothing found -> the foreign hit stays, but its year is never used (cross-check branch
  sets hy_ = None after year690, hc_fill_year branch skips it). (b) YS.decide(hc_weak=): without a Wikidata year, Open Library's EARLIER
  year beats a WEAK Hardcover match (hc_weak697: foreign-language edition, an edition / franchise label after the last ':' - RE_HC_EDITION
  or franchise_text692 ('Vision of the Future: Star Wars Legends') - or <= 3 ratings); journal source 'year_ol697'. Everything else keeps
  the F690 order (Rule of Two: Open Library 2008 later than Hardcover 2007 -> no change; no weakness -> no change). Library pass
  year_backfill690 unchanged (HC_CACHE has no title / count). Known gap: Shadow Hunter (Reaves) has neither a Wikidata year nor an Open
  Library match (cache ol null) - its year cannot reach 2001 from these sources; Vision of the Future has Wikidata 1998 cached now (F690
  decides it). tests/test_f697_subtitle_labels_year.py.
  F699 (live 2026-12-15 ping-pong after the Star Wars folder rename): drop_folder_only_series never removes a franchise series (franchise_series692) - those come from Audible via franchise_books692 - and a franchise umbrella does not count as the Audible-listed series that justifies a removal (Shatterpoint / The Force Unleashed II lost their Legends sub-series every run). tests/test_f699_folder_only_franchise.py.
  F700 (live imports 2026-12-15). (1) LABEL TITLE: Thrawn Ascendancy book 1 (0593215389, Audible 'Star Wars: Thrawn Ascendancy' + subtitle
  'Chaos Rising, Book 1') became 'Thrawn Ascendancy' + Hardcover's subtitle 'Chaos Rising'. abs_series franchise_label_title700 (book step,
  after F696 / the F693 similarity step, never over manual_fields / lock_title): a franchise title that is ONLY the line label / own
  sub-series name ('Thrawn Ascendancy', 'Star Wars: Thrawn Ascendancy', 'The Ascendancy Trilogy', the short name) or the whole raw form
  takes the real title of '<head>: <Label>: <Title>, Book N' / '<head>: <Label> (Book N: <Title>)' (_lbl700; sources: the title itself,
  Audible's title + ': ' + subtitle, Audible's title, the import title) -> 'Chaos Rising'; a subtitle that is that title (with / without
  'Book N') goes. Needs an OWN numbered franchise sub-series whose words all sit in <Label> and whose number is N - 'Thrawn' (Star Wars:
  Thrawn #1), 'Thrawn: Alliances', Aftermath / Life Debt, Revan, FACPOV, Specter of the Past, Dark Force Rising never match. (2) UNNUMBERED
  MEMBERS (user rule: real numbered sub-series only): 'Heir to the Empire: Behind the Scenes' (B005IZ9C5Q) is listed WITHOUT a number in
  Audible's numbered 'Star Wars: The Thrawn Trilogy - Legends' -> abs_ratings franchise_unnumbered700; the book step marks Audible's entry
  'no_num700', franchise_members692 (library pass) too; franchise_series_fix692 adds no sub-series for it and drops an unnumbered copy on the
  book (also our 'Star Wars Legends: ...' name) -> umbrella only. franchise_seq692 no longer gives an unnumbered volume of a numbered list its
  'sort' position (F692's Prequel Era rule - superseded; Battle of Jedha is on the F693 fixed list; test_f692 assertion updated); lists
  without any numbers (High Republic) keep 'sort'. (3) YEAR OF ANOTHER WORK: its year became 1991 = Wikidata Q2076844, the NOVEL, matched by
  year_source.title_variants' cut before ':'. year_source RE_COMPANION700 / other_work700(own, other): the own title holds companion words
  (behind the scenes, (the) making of, companion, official / essential / visual / reader's / study ... guide, guide to the novel/series/...,
  the art of, documentary, featurette, commentary, workbook, summary of, analysis of, ...) the other title lacks -> another work: no cut
  variant for Wikidata, Open Library's doc skipped (ol_parse), Hardcover's year not used (book step before year690, log "⏭️ Hardcover's year
  ... not used: '...' is the work '...' is about"). sig() gets ' | c700' for such titles (old cut-based cache answers are asked again).
  Ordinary subtitles ('Homo Deus: A Brief History of Tomorrow', 'The Body: A Guide for Occupants') keep the cut. tests/test_f700_star_wars_cases.py.
  F698 (user 2026-12-15 "speziell darauf achten dass nicht ständig schon erledigte sachen auf der prüfliste liegen bleiben"; live list
  of 47 open entries had 7 stale ones). (1) RE-VALIDATION: review_revalidate698(lib_id, items) in build_queue after review_drop_applied
  (and in single-book mode for the listed libraries) re-checks EVERY open review_queue.json entry of the library each run - listing +
  caches only (no network, no audio): Audible's length from chapter_check's cache/audible_chapters.json (exact; core = without extra
  chapters like core_len) or the result's 'Laufzeit' column. Closes: incomplete when the file is >= core - 300 s; too_long / wrong_file
  when it is <= runtime + DUP_MIN_EXCESS (and not short) - their redownload.json order of kind incomplete / too_long / wrong_file goes
  too (the chain drops record + job); duplicate_file when no inode is listed twice (or numAudioFiles <= 1); chapters 'no chapters' /
  'a single chapter' when numChapters > 1; series 'folder N / Audible #M' when the folder number is now one of Audible's / gone, or the
  book is a franchise book (franchise_fixed693 on title + authors + year, or a franchise_series692 series in the listing); asin when ABS
  has the candidate; authors when ABS has exactly the candidate, or the candidate plus names Audible credits too (cached result's
  'Autor' column of THIS ASIN, role credits by their person). Duplicates of one book + kind (MERGE698 kinds; series only the folder
  form): the newest (reopened / ts) stays, older -> 'merged'. Every close: status resolved | merged | accepted + closed_reason /
  closed_run / closed_ts / closed_by 'revalidate698' (review page: 'Closed automatically', last 7 days, webui core.auto_closed). One
  line per run (review_summary698 after all libraries): 'Review list: N re-checked, X closed (resolved), Y merged' (+ accepted / author
  writes / dropped orders). _add_review: an OPEN match first; resolved / merged / obsolete reopen (REOPEN698) when the book step raises
  the entry again; a new candidate of a MERGE698 kind merges the older open one ('32' -> '18' min); an 'accepted' chapter entry blocks
  every chapter entry of that book. Test runs: counted + logged, nothing written. (2) CHAIN REPAIR: export_review takes the repair kind
  from download_kind698 - incomplete / chapters as before (never replaced_file, F293); too_long / wrong_file only for a VERIFIED result
  (status ok, own ASIN): F638's proof ('in the file twice') -> too_long, a file >= 2.5 x Audible's (WRONG_FILE698_RATIO; The Great
  Cleric 5: 1203 / 359 min) -> wrong_file; a plain 'longer - content twice, a collection or another edition?' stays 'user'; an entry
  with 'fix': 'user' is never a download order. Fit again -> (1) closes it, the book leaves review.json. (3) NIGHTLY CHAPTER RETRY:
  already F631 - webui chapter_auto_keys puts every open 'chapters' entry into the scheduled scan's chapter follow-up; audio only
  02:00-06:00 (CHAPTER_NIGHT_ONLY / CACHE_ONLY), success closes via chapters_present / settled. Nothing new; (1) never closes a 'no
  chapters' entry without chapters. (4) SHORT SINGLE STORY (short_single698: <= 70 min, <= 1 chapter): an open chapters entry at least
  20 h old (one night's alignment attempt passed) -> 'accepted' "short story (N min): one chapter is fine" (+ its 'chapters'
  redownload order); chapter_check no longer flags such a book for a 'chapters' download nor raises 'replaced_file' (an incomplete
  one still goes to the chain). Guns 48 min / The Road Virus Heads North 63 min; A Change of Plans (44 min, 3 chapters) stays. (5)
  AUTHORS: Audible's authors of the same verified recording win (F691's rule for every book): the book step writes aud_auth instead of
  the 'authors' review entry when no ABS author is any credit of the product (role credit by its person), none is a near spelling of
  one of Audible's (near_names698, name keys >= 0.8 alike: F621's control 'Ann Smith' / 'Ann Smyth' = two people) and authors are not in
  manual_fields; else the entry as before. The re-validation writes an open entry's list (journal source 'audible_authors698') on a
  cached verified result (own ASIN, status ok, runtime +-2 min + shared narrator via same_recording), no lock_authors / manual value, no
  ABS author credited there or a near spelling. Live 'The End of the World As We Know It' is NOT rewritten: ABS has Golden, Keene, King since 12-12 and
  Audible credits 'Stephen King - introduction' + 'Stephen King' - the entry closes as resolved, King stays. (6) abs_verify.py: the
  chain's sibling hunk - a same-length sibling whose main title (before ':', _tw-normalised, >= 4 chars) equals ours is another edition
  of the same book, skipped (Homo Deus B01HH0PH6M / B075LQNR2D). (7) YEAR: year690 asks Open Library also when the Hardcover match is
  weak and there is no Wikidata year (Path of Destruction: 'Darth Bane, Path of Destruction: A Novel of the Old Republic', 2 ratings,
  no year - Open Library was never asked); YS.decide: weak match WITHOUT a year + Open Library year <= this recording's -> Open
  Library's (journal 'year_ol697'). The query stays the lookup's usual one (book title + author; cached sig unchanged).
  NO FOLDER QUESTION for franchise books: the F666 'folder N / Audible #M' entry is not raised when franchise_fixed693 hits or a book /
  Audible series is a franchise series (log 'ℹ️ ... a franchise book (F692 / F693 decide) - no review entry'). tests/test_f698_review_list.py.
  F691 (USER RULE 2026-12-15 'online values always win over file tags someone wrote'; overrides 'fill only when empty' for NEW imports
  = added within NEW_BOOK_DAYS; library books unchanged). Live triggers: 'Dual Class 3' (B0GST8G2VX, 2026) kept the tag year 2000 - no
  year branch compares a tag year EARLIER than Audible's release ('✅ No metadata updates necessary'); 'Star Wars [Masters & Apprentice]'
  (B07FTDBKGZ) kept author + title - its tags named only the publisher ('Random House Audiobooks' as author AND narrator), so F659 called
  the product unconfirmed and no new-book rule opened (own ASIN, runtime 703 / 702 min). (1) audible_verified691 = audible_verified666 OR
  the import's own ASIN + runtime +-2 min while every author / narrator credit is a placeholder or a company (names_no_person691 /
  company_name691: publisher_credit or a company word + the publisher's first word). ver691_ (recent_ only) opens the F416 new-book title
  rule (first run, new_book - a re-run of a processed book does NOT reopen it: the sibling title branches would be skipped) and lifts
  unconf659_. (2) ONE final pass online_over_tags691 before Goodreads (after Audible, Hardcover, ISBN, year steps): per field a value
  that still comes from the tags (tag_origin691: not written this run - _TL.w691 filled by abs_update -, not our / your last journal
  write (journal_last now also keeps publishedYear / publisher / language), not manual_fields, no lock_<field>) and that the verified
  edition does not confirm -> Audible's value, journal source 'online691', log '🌐 F691 <field>: <tag> (file tags, unconfirmed) -> <new>
  (<why>)'; the next run sees a tool value (no ping-pong). Year: confirmed by Audible's release, Hardcover year / edition years
  (hc_data + HC_CACHE y/ey), cached Wikidata / Open Library years; F690 decided (y690_dec_) / user_year666 / lock_year -> untouched;
  later than the recording -> Audible's; EARLIER: Hardcover's year when it is within a year before Audible's release, or Audible's
  release when the whole chain answered without a year (Wikidata asked: none; Hardcover cross-checked without year / not found); else
  kept + logged (Hardcover dates it earlier -> F689 decides; a source not asked; replay 'Lonesome Dove' 1985: Wikidata off, Hardcover
  rejected); light novels keep it. Publisher: Audible's (punctuation / case-insensitive compare); an AUDIO publisher in the tags vs a
  print house on Audible ('Simon & Schuster Audio' / 'Viper', 'HarperAudio' / 'William Morrow Paperbacks': ISBN-10 ASIN and UK
  listings) is kept (RE_AUDIO_PUB691). Language: Audible's (BOOK_LANGUAGES only). Authors: only when NO tag author is any credit of the
  product (a role credit by its person: anthology editor 'Shawn Speakman - editor' stays); partial lists stay F666 A3. Narrators: tag
  names Audible does not credit go when one is Audible's ('Full Cast' / spellings / degree forms stay), none -> Audible's list
  (narrator_canonical); missing co-narrators are not added (F435 / F629). Not repeated (same principle already): subtitle F666 A1 /
  F684, series F666 A2 (numbered conflict -> review list, library-sibling backing), genres F666 A4 / F666b, co-authors F666 A3.
  Kept on purpose: lock_*, manual_fields, user_year666, journaled values (also review / manual decisions), F690 decisions, light-novel
  years, audio publisher vs print house, folder-number / chain placement checks of F666 A2. Replay (630 real imports, keys_rec4 chunk
  30, HC_FULL_QUERY, max-chunk-misses 0 = 570 books; base b42_f691base = HEAD, new b42_f691n4): kept_original 20 -> 20, gold field diffs
  10 -> 10 (7 books), new diffs 4 - all publisher, all Audible's verified recording ('W. W. Norton & Company' -> 'Random House Audio',
  'Audible, Inc.' -> 'Audible Studios', '..., all rights reserved.' tails). tests/test_f691_online_over_tags.py.
  F686 (user 2026-12-14): a rating source that did not answer (SOURCE_DOWN) is 'normal' info (browser only, no phone push) with plain
  wording 'did not answer this run - skipped, retried automatically next run, nothing to do'. tests/test_f686_source_down_quiet.py.
  F684 (live fix 2026-12-14): the deferred F666 subtitle removal ('Audible's verified edition has none, Hardcover does not back it')
  needs a Hardcover ANSWER (hc_data or hc_status 'not_found'); blocked / disabled / fresh Hardcover keeps the subtitle for a later run. Cause:
  a rerun while the Hardcover source check was blocked removed 25 subtitles (13 real ones restored by hand, lock_subtitle).
  tests/test_f684_hc_blocked_sub.py.
  F683 (batch 37, new popular corpus pop3 (1000 EN + 300 DE), messy seed 4 23 / clean 15 books with an error). (1) author_typo683: in
  the ASIN search an ABS author ONE letter away from a candidate author (one word >= 5 letters, same first letter, every other word equal)
  is no contradiction when the title score is >= 0.95 and narrator + runtime (+-2 min) agree ('Ken Follettt' / A Column of Fire, 'Oliver
  Plaschkas' / Marco Polo stayed 'weak evidence'); F621 then takes Audible's spelling. (2) preferred_twin: the twin query in the
  preferred store drops the other store's market bracket (RE_MARKET_ED683: '(German edition)', '[Deutsche Ausgabe]'; .com 'Dark Angels
  (German edition)' was searched on .de under that title). Not changed (by design / scorer): series-label / series-name titles take
  the volume name or Audible's subtitle (Ghostsitter 11, Temptation, Der Traumpalast, Minen der Macht, Tom Clancy ...), label-title form
  '<Name> N' (Gifted Connections 1, The Hunter's Code 14), F373 sub-series label subtitle (Rage), 'Various' -> 'Full Cast', library series
  merge ('The After Series'), Audible series not added when ABS has one (Star Wars: The High Republic), XFM Vault title+author+runtime
  only stays weak. Replay limits: the other 3 'other product' ASINs (Bob der Streuner, Corpus delicti, Nothing more) and Dire Bound are
  unrecorded .de / .com API searches (need --fill-misses). tests/test_f683_batch37.py.
  F682 (batch 36, new popular messy corpus pop2 seed 3 (1000 EN + 300 DE), --auto 27 -> 23 books with an error). Audible's
  '<name> (abridged)' series of the SAME recording whose format is abridged (abridged_fmt682) counts as this edition (series_variant
  'abridged' was only read from the titles: the series was dropped as 'other edition'); only on a book without series (realimp:
  Erebos #1 must not become 'Erebos (gekürzt)'). The ASIN search store order of a book without
  language / ASIN: a clear title / description language (search_lang_hint680) beats the author's library language (F390; 'Die Gilde der
  schwarzen Magier 2 (Ungekürzt)' was searched as English); more German title words ('von', 'zu', 'vor', 'ohne', 'durch', 'gegen',
  'zwischen'). F436 author-language fill: not when the title's clear language differs. en_bracket642: 'Den' / 'Die' / 'Band' next to
  an English function word don't make the bracket German (de_bracket682: "Die Höhle des Teufels [The Devil's Den]"). Not changed
  (by design / scorer): another series' label as subtitle (F373/F374 keeps the only mention of a sub-series), Audible's series-label
  titles ('Fablehaven, Book 2', 'Tom Clancy …'), trademark / numeric author junk; tried and dropped: no future year into an empty year
  (corpus preorders 2027 lost their year). Replay limit: the .de-first searches are not recorded for pop2 / t2messy1 (3 books lose a
  .com-listing language in the replay). tests/test_f682_batch36.py.
  F681 (batch 35, real-import replay f680 -> b35 on the 630 fully recorded books; NEW books only, library unchanged). Replay validity:
  record run rec4 stopped at its Hardcover budget inside chunk_021 (chunks 022/023 never recorded) - those 70 books replayed on HTTP
  599 answers ('13th Paladin 05', Millennial Mage 'Book N', empty publishers were never-processed books). tools/realimp_eval.py
  --max-chunk-misses N leaves books of chunks with more missed requests out of every count; tools/realimp_run.sh seeds each chunk with
  the live genre_ladders.json ($RI/genre_ladders_live.json, LADDERS=, copied by hand read-only) minus the chunk's own books - the series
  genre steps judged siblings without ladders ('Fantasy' kept on One Second After / Honor Harrington as a replay artifact). (1)
  hc_sub_bad681 in hc_title_tail (Hardcover subtitle fill / tail): ad copy without a praise word ('The Brand New Blockbuster Lincoln
  Lawyer Thriller', '<x>-filled story ...'), quotation books, 'Nueva Traducción', a bare genre word ('Horrorthriller'), a series label
  with a genre tail ('Maarten S. Sneijder und Sabine Nemez 5 - Thriller'), a line holding the book's own title ('What Maisie Knew &
  Atonement', 'The Year Of The Flood - Little Brown'), a short foreign line on an English book ('In de aanval': foreign article before a
  lowercase word, <= 4 words). (2) classics_own681: F674's series-step block lets 'Classics' come back when the book's own ladders end in
  'Classics' and its year is known and before 2000 (Call of the Wild, Wind in the Willows, Kim, Jo's Boys, White Fang, The Outsiders,
  Cold Comfort Farm - the book step had judged them with the recording's year). (3) classics_standin681: when the series step brings
  'Classics' back, the book step's 'Literary Fiction' stand-in goes unless an own ladder names Literary Fiction (Treasure Island,
  Siddhartha, Schachnovelle, Little Women). Not changed: Hardcover-year cases are gold hand fixes (the replay does not carry the manual
  journal), 'The Karla Trilogy, Book 1' (F373 sub-series label), 'Death And The King's Horseman' on War of the Worlds. Messy t2messy1 /
  pop1 and clean fresh53-55 identical to b34; lib_check / libdiff22 / gchk / lt identical. tests/test_f681_batch35.py.
  F680 (batch 34, real-import replay + messy-start corpus pop1 seed 1; NEW books only, library unchanged). (1) blurb660a: a whole
  line '<the/an> <words> sensation / phenomenon / hit / blockbuster / bestseller' with a praise adjective is ad copy (RE_SENSATION680;
  replay B0FBSB7YMB Brimstone), and hc_title_tail (Hardcover subtitle fill / title tail) now rejects blurb660a lines too. (2)
  hc_sub_edition_tail680: a new book's subtitle Audible lacks that is the cross-checked Hardcover subtitle plus only an edition note
  ('... and Coping - Now Revised and Updated', B00ATSFD9G) -> the note is cut instead of the whole subtitle dropped (F666 path). (3)
  search_lang_hint680: a book without language AND ASIN (no author_language either) is SEARCHED in its description / title language
  (umlaut / 2+ German function words, no English one) - store order only, never written as the book language. (4)
  folder_style_same_title680: 'Ringworld 01 - Ringworld' (folder style, title part = Audible's title) is not 'only the series name'
  (F454 keep) -> Audible's title. Not changed (judged correct / single-run limits): B09JZPZQ78 author order = Audible's order; +Fantasy
  (On Basilisk Station) / +Romance (Prinzessin Insomnia) are Audible ladders, Hardcover's SF/Fantasy votes act on the NEXT run;
  Classics + classic original years need a later run / hand fix (Hardcover 1915 for Thirty-Nine Steps is an unrated 1-edition entry);
  Livewired 2014 is Hardcover's (wrong) release_year. Replay b34: 35 -> 33 books with a diff (subtitle 9 -> 7); pop1 messy --auto
  1.9 % -> 1.4 % (language 0.85 -> 0.54, year 0.62 -> 0.38, title 0.46 -> 0.23); t2messy1 messy 1.4 % = 1.4 % (+1 book: the .de
  search is not in the recordings); clean fresh53-55 identical; libdiff22 / lt / gchk / lib_check identical. tests/test_f680_batch34.py.
  F679 (batch 33, messy-start corpus t2messy1 seed 1, real-import robustness; NEW books only). (P1) lang679_: the
  language-gated title / subtitle cleanups (ALL-CAPS -> title case, '[English translation]' bracket of a German title, edition / shop
  cuts, series-label subtitles; all former 'meta.get('language') or lang' uses in the Audible title / subtitle block) get the language of
  the VERIFIED Audible product (not skip_meta / unconfirmed659 / related edition, book language allowed) when ABS has none (85 % of real
  imports); a set ABS language still wins. An 'unreleased ASIN -> released edition' search hit WITHOUT ratings never replaces the start
  ASIN (B0H1PKWB5T .de pre-order -> .com listing). (P3) an ISBN-13 (97[89] + 10 digits) in the ASIN field moves to the empty ISBN field
  ('asin_isbn679', new books, not lock_asin) and the book is searched like one without ASIN; ISBN-10 shapes stay (real Audible ASINs).
  '(Unabridged)' / '(Ungekürzt)' title tail also cut without Audible data. (P2) odd_series_core679: an import series 'X (English)' /
  'X [publication order]' / 'X Series|Reihe|Saga' whose core IS Audible's series name of the verified edition (same or no number) takes
  Audible's name; without an Audible series list the Audible subtitle label ('Lamb of God Trilogy, Book 2', 'Guido Brunetti 30') serves.
  (P4) an import author that came with a role text and that Audible's product names in no form (author or narrator) goes when a
  confirmed author remains. Not done: P5 (B0CB1T395J is a 3-novel collection - no number is right), ISBN/empty-ASIN searches that
  find same-title episodes (B002VEF4MC) or miss in the replay. t2messy1 --auto: 2.8 % -> 1.4 % books with an error (title 1.24 -> 0.40,
  subtitle 0.52 -> 0.08, series 0.52 -> 0.16, authors 0.16 -> 0.12 %); clean fresh53-55 + clean t2messy1: no change except 2 German
  series-label subtitles fixed; lib_check identical. tests/test_f679_batch33.py.
  F678 (batch 32, reviews review300_g53 / g54 / g55 + g50 leftovers; NEW books in practice). (P1 genres) nf_rescue676: an author's
  initials ('Orthodoxy by G.K. Chesterton is a book …') are no named-character sentence start (RE_INITIALS678); RE_NFSIG678 signals
  ('explores the reasoning', 'is a book from the', 'a short / practical guide', 'tips and advice', 'real advice', 'paranormal
  investigator', 'his / her true story', 'help you become familiar with', 'Welcome to the … realm of <lower-case topic>' - never 'realm
  of Eldoria', "One Man's Journey"); with one of them TWO equally deep non-fiction ladders drop the one fiction ladder (B01C3B6LNI,
  B0GL4ZM1TC). RE_NFTITLE678 in nf_title677 ('Mythology:' at the start, 'Folklore and', 'The Dark World of', 'The Mystery of … Revealed':
  B083F6CZ6C, B0F496YX94, B0H5KV47KZ - its Poetry > Epic shelf goes against 3 History ladders). genre_fix678 (after nf_title677): (a)
  'This is his / her true story' + 3+ non-fiction ladders (more than fiction) and no fiction word drops all fiction incl. Satire
  (B0881LXLPD); (b) a Comedy & Humor > Satire leaf as the only fiction vote on a tips / advice / 'a … guide' book goes - not with
  'satirical' / 'parody' / 'should not count' in title or summary, not on the bare 'Comedy & Humor > Literature & Fiction' shelf
  (B016QT40B8, B017JB8P5Y; 'Revelations' humour novel, 'Gaslighting for God: A Satirical Guide' keep it); (c) a book ABOUT theatre -
  Drama / World Literature shelves next to Theater / Acting, with a 'Biographies & Memoirs > Entertainment & Celebrities' ladder or an
  about-theatre word (theater studies, actress, actor, discusses, examines, On Tour) and no play cue (a play, plays, full-cast,
  dramatized, comedy, tragedy, 'is a story of', episode, script) - keeps Theater / biography (B0178NAQ8C, B00886RDV2; Sam Shepard 'True
  West' stays 'Drama'); (d) World Literature as the only fiction ladder + 'historical fiction' / an 'A … novel' opening -> + L&F >
  Historical Fiction (else Literary Fiction), stray RPPD ladders go (B0HSVCDQ8H); (e) 'this story is about' + a numbered series in the
  subtitle: of 2+ Biographies ladders only one (no True Crime) stays, so memoir_majority650 keeps the genre shelf (B01848OJ6A).
  kids_adult678 (after kids_adult660): Children's ladders go on an adult title cue ('for Women / Men / Adults', keto, weight loss,
  "Beginner's Guide", menopause) with as many adult non-fiction ladders, or a lone Children's > Animals & Nature shelf next to Home &
  Garden > Pets & Animal Care with no child word in title / summary (B07ZL217H3, B01NAO6P5G, B074KGT3SW; 'Puppy Training for Kids' stays).
  nf_rescue661 reads the summary: 'is a short story / novel' keeps the fiction shelves; 'a short story / novel by <Name>' (no language
  title / 'reader') drops the Education ladders and adds Literary Fiction (B01CIJ8FNE Verne); ONE Philosophy ladder beats a classical
  'Collections' shelf (+ Classics) when title / summary name Plato / Aristotle / Socrates / philosophy / dialogue (B075GZLNP2).
  (P1b) nf_rescue674 shape (A): a 'True Crime > Espionage' ladder is no crime case, and never on a series cue with a couple / 'characters'
  blurb (B0CSGBSRFS 'London Bridge Is Falling Down'). (P2 names) _EDQ678: a qualifier before the role ('poetry / series / general /
  consulting / contributing … editor') is a role credit; EDITOR_ROLE_RE / RE_EDITOR661 take only poetry / fiction / guest / volume /
  contributing (a series editor stays no book editor: F645 William Irwin) -> anthology editors kept (B00AU40QPU). AUTHOR_NOTE_RE + the
  reversed 'editor/author' note and 'revised by' / 'updated by' (co-author, B0D6X4KHT2); leading_editors takes an 'X - editor/author'
  credit after a leading editor (B003U7N26Y). slash_split_ok673 refuses a '/' after ' - ' and role words / short all-caps / bracketed
  parts (B0FHWSQNQ3, B003U7N26Y 'author'); author_names667 + a NEW book's folder credits drop a ' - AdvCD/BDT/PDT(DONA)' credential list
  (RE_CRED678); a NEW book whose credits are Audible's names + role / note suffixes gets Audible's cleaned names. (P3) own_prefix_title574:
  RE_LABELREST678 ('The First Five Episodes', 'The Early / Later Years') is no volume name (B0D63JFRBF, B0D9PFQQ67, B0D9PBRD6T);
  title_junk667 keeps 'by <Author>' after a bare form word (RE_FORMHEAD678 'Short Stories', 'Poems', 'Essays' …: B00ARKHPF6) and cuts
  '(Classic Reprint)'; _MARKETING 'riotous' only before romp / comedy / rom-com / read / tale / novel (1549161199); clean_series_label_subtitle
  cuts only a ': Winner / Finalist … Award' tail (1472976096); noser_label670: '| <Name> Book N' after a pipe -> series (B0H7TDVZSL,
  B0H7V9S586); without any series a 'Vol. N' / '<Name> Series' subtitle stays (RE_KEEPSUB678, not '… Editions Series': B0CSQBHLPZ /
  B0CSSP79XL / B0CXGYSSVT / B0CSR6BRYK, B0FQWNJGY9, B0CY8SMNSJ); bad_range678: '<Name> 1 & 2' (a name ending in a number, no Books /
  Volumes) builds no series (B0H9BQHYG6). Ladder-only check (45,527 books, sets 36-55, old vs new): 19 books change, all reviewed targets;
  library check (libdiff, gchk / series_genre_fill, lib_check snapshot + live, lt.py): no change. Corpus fresh50-55 vs own HEAD: 41 books
  change, all intended (Keener / Dozois suffixes in FAKE_WRITE=0 replays are start-value artifacts; FAKE_WRITE=1 gives the right
  credits). Not done: Telling Lies (B0F48LR35K, source), '(Book 3)' title tail, Kwabena OWUSU / Nuanxed. tests/test_f678_batch32.py.
  F677 (batch 31, reviews review300_g50 / g51 / g52; NEW books in practice). (P0 regressions of F675 / F676) nf_rescue676's no-signal
  branch (3+ non-fiction ladders / 2+ deeper) no longer fires on a series cue (RE_SERCUE677: series / saga / sequel / book N / volume N /
  part N - 'part 2 of this … series', B0CXD4GQJT 'The Elijah Mandate'), on a couple opening (RE_PAIR677 'Ethan and Daisy have …',
  B0DCGJFCRP 'Remember Beloved') or on a Romance shelf with fewer than 4 non-fiction ladders (_GENRE_ROOT677 = Romance only: Mystery /
  Thriller / SF&F shelves stay droppable - F676 targets 'Secret Military Bases Worldwide', 'How Star Wars Conquered the Universe' carry
  them); a form-shelf drop keeps the story shelves when the title says 'Stories' (RE_STORIES677, not 'true stories': 0655619984 'Salt:
  Selected Stories and Essays'). nf_rescue675's theme branch: 2+ theme shelves need as many deep non-fiction ladders unless the TITLE
  carries the signal ('Understanding a Theory of …' still drops), never on a told-story blurb (RE_STORY677 'A sweeping story', 'about a
  group of longtime friends': 1528856155 'Swallowtail Summer'). sex_instruction675 runs FIRST in audible_result (before nf_majority656,
  which dropped 'Erotica > Sex Instruction' as fiction: B00MQ5XO2S, B006ZC8MQ6, B015TALQ30 + 10 more keep 'Sex Instruction').
  (P1) nf_title677 (after nf_rescue676): a strong non-fiction title / subtitle (RE_NFTITLE677: 'The True Story of', 'The Case That',
  'Sacred Text', 'for Middle School Students', 'a <Language> Reader', 'Learn <Language>'; 'Translation of' only without a Classics /
  Poetry form shelf) + a non-fiction ladder of 2+ levels drops ANY number of fiction ladders - never with a novel word, 'based on' /
  'inspired by' / 'true documented' (Lazaris), a novel / thriller summary opening, a fiction word in the summary, 'editorial review' /
  'unputdownable', a series cue in the summary (B00FBPGE86, B00B2T3KAU, B0CJY8K9K6 Popol Vuh, B0HNZJPF52 Oni reader -> 'Japanese',
  B0H6BBG2YD Trojan War). nf_rescue676: a named person with a biographical past verb (RE_BIO677 'was born / married / raised', 'grew
  up') is no novel signal but a non-fiction signal against 4+ non-fiction ladders (B00FRILM70 'Pink Sari Revolution'); a summary that
  calls the book non-fiction (RE_DOCS677: 'General / Historical / Narrative / Creative Nonfiction', 'actual trial documents', 'news
  reports') drops the lone fiction ladder - not with a fiction / poems word in the summary (B0DP6CR4VX; poetry 'narrative nonfiction
  collection of poems' keeps Poetry); genre_fix674 never re-adds fiction on a RE_DOCS677 summary against 3+ non-fiction ladders
  (B00N4DDNNG 'Pirate Trials'). nf_majority656: a Poetry ladder stays on a 'Poems' title (B0BM1P3JX1 'Wild Currents: Poems on …').
  (P2) genre_fix676: + RE_NOVEL677 ('romantic comedy', 'rom-com', 'uplifting series / story', 'feel-good', 'debut novel', 'a … novel'),
  _THEME_G676 + Mash-Ups / Epistolary / Latino American, 'World Lit > … > Latino American' and 'Comedy & Humor > Literature & Fiction'
  count as theme shelves, an explicit '| A … Novel' subtitle outweighs a 'how to' in the blurb (B09T3T9MC9 / B0BTJ6QM2J / B0BL2L1FR2
  Carmen Reid, B0C59GTZYW, B0G7M8CPV1 'Off Menu', B0H8M96QP2, 3 more 'A Novel' epistolary books). (P3) franchise_head677: the own-series
  tail cut (title_series_tail) never leaves only a franchise name (_FRANCHISE677: Doctor Who / Star Wars / Star Trek / Warhammer …:
  B015QGV7B8 keeps 'Doctor Who: Time Lord Fairy Tales'); own_prefix_title574: 'Season / Episode N' is no volume name (B099HK7XBC keeps
  'Hitchhiker's Guide to Heaven and Hell: Compete Season One'); hash_room677: a '<Name> #N' title with N >= 10 and no series word in
  the summary builds no series (B0FXF1MKR5 'Unlucky Room #13'). Not done: '(Book 3)' title tail (B0HPDQMTS7), P4 names (Kwabena OWUSU,
  Nuanxed), g50 '/' in role / credential suffixes (B0FHWSQNQ3, B003U7N26Y), 'The Prophecy of Matthew 1 & 2' series (B0H9BQHYG6),
  B0HJ69K27H (the corpus summary has no 'Nonfiction' line), B09S1DSWWP / B09HY4YRND (source). Ladder-only check (39,527 books, sets
  36-52, old vs new): 37 books change, all listed in the batch-31 report; library check (libdiff, gchk / series_genre_fill, lib_check
  snapshot + live, lt.py): no change. tests/test_f677_batch31.py.
  F676 (batch 30, reviews review300_g47 / g48 / g49; NEW books in practice). (P1 genres, abs_series, audible_result after nf_rescue675)
  nf_rescue676: ONE fiction ladder against 3+ non-fiction ladders (2+ levels) or 2+ DEEPER ones goes without any signal; one equally deep
  non-fiction ladder is enough with a title signal (RE_NFSIG676: examines / explores / Unraveling / Investigations / lecture / presenter /
  essay / 'uncovers the … story of' / True Documented / 'Why You Should' / 'Learn <Language>' / Language Learning) or a first-person sighting
  opening (RE_ACCOUNT676 'I had seen'); fiction FORM shelves only (Poetry / Classics / Anthologies / World Literature) fall to 2+ non-fiction
  ladders with a signal (Poetry only to a language course); a Historical / Biographical Fiction ladder only with a signal + 2+ deeper ones.
  Never with a strong novel signal (novel_strong676: 'a novel', named character RE_NAMED674 / RE_NAMED676, RE_FOLLOWS674, 'In a (near)
  future', _FICSIG675, series note, fiction / poetry / satire / 'short stories' words RE_FICSUM676), never on a German summary (RE_DE676),
  never with an audience root; the weak words ('Tales', 'The Mystery') block only without a non-fiction signal. Lazaris 'True Documented
  Terror' set (31 books) unchanged (2 fiction ladders vs 1 stay). genre_fix673: one theme shelf against 3+ non-fiction ladders needs a
  strong novel signal ('A Story of Compassionate Divorce' no longer one). nf_rescue674: 'In a future city …' opening keeps the SF ladder
  (B0HKTZDF9J). (P1b) RE_NAMED676 (more verbs: loves / adores / wakes / must …, after ',' / 'In <Title>', possessive + 0-2 words + life /
  world / son …) in bare_romance674 ('Misti loves her life' keeps 'Romance'), genre_fix675 (tie / reader-question gates: 'In White Oblivion
  Netty wakes up') and genre_fix670 (d) ('…, Dani must now lead' keeps Venom of the Viper fiction). genre_fix676 (last ladder step): theme
  shelves that give only theme genres (City Life / Urban / Family Life / Small Town / Medical …) + 'novel' in title / subtitle or a named
  character, no nf_sign674 -> + Literary Fiction ('The Memory of You: An uplifting novel', 'blame: a novel'). (P2 names) remove_role_credits
  never drops a name THIS book's Audible record lists as a plain author (ctx 'aud_authors' from RESULTS compare 'Autor' column; David French
  on 'Rise of ISIS'); find_author_fixes Proof 1 (same Audible author record) never merges letter-level variants (letter_variant676: 1-2
  letters in the same words - 'Andersen' / 'Anderson'; dots / spacing / case / accents still merge); corp_join676 on Audible's authors_raw:
  a bare 'Ltd.' / 'Inc.' / 'LLC' / 'Co.' / 'GmbH' joins the name before it (B0D7M56G1L keeps 'Cottage Door Press'); caps_title654: a '"'
  typed as an apostrophe inside a word keeps '"s' lower case ('HEMINGWAY"S'). (P3 series) noseries_label644: no trailing 'Book' / 'Vol.' /
  'Part' word in a built name ('(Sweethearts Series Book #1)' -> 'Sweethearts Series' #1), a label bracket Audible left open at the end is
  read as closed ('… (Seasons of Sugar Creek: The Fletcher Family, Book 6' -> series #6); title_series_bracket649 builds no series named
  only 'Volume / Book / Part N' ('(Volume 1, Book 4)' stays in the title); strip_series_format drops a trailing ',' / ';'; own_prefix_sub676
  in new_book_subtitle: '<series>[ Series], Book N: <rest>' -> <rest> (3+ words, no 'Parts N' rest) on the own number, the whole label on a box-set range ('Star Legend
  Series, Book 2' on 'Star Legend' #4-6; 'Murderbot Diaries, Book 8' on #7 stays, F570); noseq_label664: a leading article + a kind
  descriptor between name and number (an article alone: no - 'The Foo 2' on 'Foo') ('A Will Cannon, Bounty Hunter, Western Adventure Novel, Book 60' -> #60); own_prefix_title574: a
  '<adjective> (True) Stories / Tales / Accounts / Cases of …' rest is no volume name (B072F79NSX keeps 'Vanished: Chilling True Stories …').
  Not done: B0H5D6S61M (Lazaris, 2 fiction vs 1 non-fiction - stays by design), B0D1P29LSB Terrorist Attack (1 deeper ladder only),
  B0D79T99J7 Dark Shadow of the Sea (genre_fix662 true-crime drop of a 'Swashbuckling Tale'), children's animal leaf (P4: the Children's
  'Animals & Nature' ladder counts as fiction in fiction_ladder646 - needs its own rule), batch-29 leftovers (long subtitle + ', Volume N',
  '(A <Name> Mystery)'). Library check (libdiff, gchk, lib_check snapshot + live, lt.py): no write change (libdiff: only noseq_label664 now also reads 'Discworld Novel 1 / 33' - numbers the books already hold). tests/test_f676_batch30.py.
  F675 (batch 29, reviews review300_g44 / g45 / g46 + batch-28 leftovers; NEW books in practice). (P1) Split parts of one volume keep
  Audible's number: SEQ_WORKS stores the title without a trailing split label (abs_series.split_part_raw675: 'Sie suchen Menschen, Teil 3',
  'Victory Conditions (1 of 2)'; distinct_works also folds the normalized form, split_part_stem675 - lib_check's junk_number too), so the
  22 Perry Rhodan Silber Edition 'X, Teil 1-4' parts are no 'number shared by 3+ books' junk; and junk_seq never clears / drops a number
  Audible's series of this ASIN confirms (aud_confirms_seq675, both junk places). (P4 genres, abs_series, audible_result after nf_rescue674)
  nf_rescue675: ONE fiction ladder (or only theme shelves; 'Comedy & Humor' is no fiction vote) vs 2+ equally deep non-fiction ladders (or
  one + a title signal / True Crime / 3+ ladders of 2 roots / 'Writer's Complete Guide') goes when there is a non-fiction signal (RE_NFSIG675:
  learn / implement / strategies / principles / essays / exploration / theory / understanding / eyewitness / investigations / rediscover /
  notorious …; a reader question only in the TITLE - novel blurbs open with questions) and no novel signal (F674 set + RE_FOLLOWS674 /
  RE_NAMED674 / series / sequel words / _FICSIG675: feel-good / uplifting / escapist read, unputdownable, horror, 'retired detective Beau');
  a Historical Fiction ladder only falls to a True Crime ladder. sex_instruction675: 'Erotica > Sex Instruction' next to a Relationships /
  Health / Religion ladder (no other fiction) -> 'Relationships, Parenting & Personal Development > Sex Instruction' last (no Erotica root).
  genre_fix675 (last step): fiction ladders that are ALL theme shelves (theme_shelf674 + 'L&F > African American / Latino American'), at
  least as many as the non-fiction ones (a tie needs a novel signal or told_story674), no nf_sign674 / non-fiction signal / reader
  question -> + 'Literature & Fiction > Literary Fiction' (Genre Fiction > Urban / War & Military / City Life no longer end on 'Audiobook'
  / a non-fiction leaf); novel_sig675 in genre_fix674 ('A warm, escapist, feel-good read'). (P2 series) _noseries_name657: lower-case
  '(<Name> series)' bracket, 'to' / 'in' / 'for' inside a name ('The Passport to Fluency Series', 'Keys to … Series'), 'The <Name>
  Collection' as written; sub_series_label671: '<series> - Two' (number words, _NUMW675) and 'Book standalone' are own labels; a title's
  '(<series> N)' bracket beats the 'Book N' count (Bedtime Bear 6); 'Volume X, Book Y' -> #Y; title_prefix675 (NEW books): '<series>
  Series # N, ' / '<series>: <series>, Book N' prefixes; no series named only 'Part / Volume / Book N' from a subtitle label;
  number_shared_titles never cuts a title that IS the full series name and no other volume's title ('Yours for the Holiday' #1 stays,
  'Reborn to Master the Blade' 1-4 / 'Vampire Hunter D, Vol. N' unchanged). (P3 titles) title_edition_cut639: '[ebook version]' /
  '[Audio Version]' and brackets of genre keywords only ('(BWWM, African American, Interracial, and Multicultural)'); own_prefix_title574
  keeps 'Vaiana: Das Original Hörbuch zum Disney Film' and never leaves a genre descriptor ('A Slow-Burn Horse Racing Drama') as title;
  the title_junk667 cut leaves no unclosed bracket; new_book_subtitle drops a review quote + CAPS name (RE_QUOTE_SUB675). (P5 names)
  find_author_fixes proof 2 (another script): the identical title must be ANOTHER book - a co-author of the same book is no second
  spelling (宮沢 賢治 + 2 more -> 'C.W.nicol' on one book). Not done: '(gekürzt)' series names (F179 keeps the abridged edition - needs a
  user decision), RJ Womack alias (Audible lists 'RJ Womack (Brother Nero)', dropped in the run but not reproduced offline), 'Farah. D'
  (not reproduced: the corpus library's spelling), long subtitle + ', Volume N' (B00MJCKD4U / B014PTMY9G / B0F4M8S85H), '(Book 1)' / 'Volume
  1' single-book series (F-rule: named like the book, its only book), '(A <Name> Mystery)', '| Book Four', 'Ari Cohen Series - Book1 -
  Part 1', tagline series g44 #63, children's animal leaf, 6-genre cap Religion > Islam, bare L&F root + 'follows <Name>'. Library check
  (libdiff, gchk, lib_check snapshot + live, b29 lt.py: shared titles / junk numbers / title cuts / series names / labels): no change.
  tests/test_f675_batch29.py.
  F674 (batch 28, reviews review300_g41 / g42 + live imports 2026-12-14; NEW books in practice). (P1 live) hc_sub_bad674 in hc_title_tail
  (both Hardcover subtitle fills): a subtitle in another language than the book (foreign function words / a '-se' clitic and none of the
  book language's own: Legend 'A Verdade Torna-se Lenda', 'Terre et Fondation') or an edition / shop line (RE_HC_SUB_JUNK674: 'The Classic
  of English Literature', 'Chapter 1', 'Illustrations by …', tie-in, dramatisation, graphic novel, translation) is never filled.
  narrator_author674: a NEW book's import author who is also its narrator and on neither Audible's nor the cross-checked Hardcover author
  list goes when every Audible author is matched by another import author - also when the edition is not VERIFIED (The Dawn of Everything:
  runtime 11 min off + 'Mark Williams DPhil' on Audible, so F666 A never ran). (P2 genres, abs_series) genre_fix674 (last ladder step): a
  novel whose fiction ladders are only theme shelves (theme_shelf674: Genre Fiction > *, Women's Fiction, Christian Fiction > *, LGBTQ+ >
  Literature & Fiction; a Classics ladder may stand next to them) - also ones nf_majority656 dropped (raw ladders) - and that has no
  fiction genre gets them back + Literary Fiction on a novel signal (novel_sig674: named character 'Elise Thornton's life', 'Donald had it
  all', 'follows the romantic misadventures of', prequel / 'Book Four' / 'Series fans' / volume / drama / saga; Classics + theme shelf =
  novel: Im Westen nichts Neues; the told-story summary only for the kept LGBTQ+ shelf; never with nf_sign674 or a first-person title
  ('I Am Enough')). bare_romance674: a bare 'Romance' root stays on a named character's story. nf_rescue674: (A) True Crime + 2 more
  non-fiction ladders beat one crime-fiction ladder; (B) 'A Field Guide to' / 'True … Stories' / 'Real … Exorcisms' / 'accounts of real'
  with 2+ three-level non-fiction ladders beat every fiction ladder; (C) one fiction ladder (sub-genre or Teen L&F too) vs History /
  Biographies / Religion / Health / Philosophy ladders + RE_VOICE674 (haunted locations, 'When I was', teachings, 'based on his 40 years')
  -> non-fiction; never with a novel / tale / saga word or a historical / biographical fiction ladder. series_genre_bad674 (series_genre_fill,
  NEW books only): no write that leaves only bare roots of the book's ladders where it had a deeper genre, or adds Classics / a fiction
  genre (not Poetry / Humorous) to a book without fiction. (P4) 'photograph…' in _ROLE_WORD645. Not done: P3 series / label parser
  items (B00MJCKD4U, B08L46SRJY, B07GQ1RYS1, label-only subtitles, 'Book standalone' strip, descriptor title B0953RT7KZ), RJ Womack
  alias (not reproduced), 'Farah D'. Library check (libdiff, gchk, lib_check): no change. tests/test_f674_batch28.py.
  F673 (batch 27, reviews review300_g38 / g39 / g40; NEW books in practice - Audible-answer ladders and new-book series / title /
  author steps). (P1, batch 26 regression) noseries_name657 wraps _noseries_name657 and rejects names of completeness / omnibus words
  only (omni_only673: Complete(d), Entire, Full, Whole, Box Set, Collected, Collection, Omnibus - 'The Complete Series' B0F5KK7XDX,
  'The Completed Series' B0F3KZLFKP, B0HL7G7H9F no longer become series 'The Complete(d)'). (P2 genres, abs_series) genre_fix670:
  (d) study words also from RE_STUDY_T673 in title / subtitle ('Explained', "Beginner's Guide", 'The <x> Story of', 'The History of',
  'Haunted Hotels / Places / Sites') and RE_STUDY_S673 in the summary opening ('invites you into the heart of'); study ladders
  (study_lad673) also Travel & Tourism and Home & Garden > Food & Wine; a 'historian' / 'archaeologist' in the summary opening with 3+
  study ladders counts even next to a Historical Fiction ladder (Pompeii B0FC87278M); 'terror' in the title blocks (d) (Ted Lazaris
  'Documented Terror' B0H79NHF6L stays Fantasy). (e) NEW: ONE fiction ladder without sub-genre (MTS > Mystery / Thriller & Suspense,
  SF&F > Fantasy / Science Fiction) vs 2+ non-fiction ladders of 2+ levels (one 3+ or 3 of them) + a non-fiction voice (RE_NFVOICE673:
  'Have you ever wondered', 'Discover the', myth / history / historian, 'my reality / life') + no novel / tale / saga / installment word
  -> non-fiction (B0FMQKLJ6B, B0F56L9YZL, B0FQK4FDDQ, B0H4WCNFNV, B0F7FGP74Y, B0H4WCBBVY). (a) forensic: 'serial killers' / 'psychology
  of' in the title with a Criminology / Forensic ladder (B0GHZ985ZJ). (b) memoir: 'my story' in the summary opening counts as a memoir
  word (B0FSSTLY51); 'Memoir' in the title / subtitle needs only ONE non-fiction ladder (B0H3W7GBV9). genre_fix673 (called after
  genre_fix670 in audible_result): fiction ladders that are ONLY 'Literature & Fiction > Genre Fiction > <theme>' shelves (Small Town &
  Rural, Family Life, Metaphysical & Visionary, Medical ...) and give no fiction genre + a novel signal ('a soulful, empowering novel' -
  commas allowed, 'installment', 'A Cozy Story of …' / 'A Mystical Tale' in title / subtitle, 'A cozy … story' summary opening), no
  memoir / how-to / true-story sign -> the fiction ladders + 'Literature & Fiction > Literary Fiction' (B0G9W9FM8Z, B0G9XYBT2Q,
  B0FJ4CXN9F, B0FX3172G3, B0F7XG39GJ; the Snowberry Quilters short-story siblings get Literary Fiction via the series fill).
  (P3 series / labels) '<words> N' ending in a place / unit / event word (Station 8, World War 2, Route, Flight ...) is no label
  (RE_NOSER_NBAD650); '<series> N <plural noun>' is a count, never a number of Audible's unnumbered series (B0H772K1R3); 'Volume N' read
  from the subtitle, also on a box-set title ('Luna Wilder Collections' #15 kept, B0DJDV2R9Y); U+2010/U+2011 read as '-' before label
  parsing (B0H96G8PKD); 'Book N of (the) X — <promo>' -> X #N (B0H4WDFD2C); a trailing '(<Name> Series)' bracket -> unnumbered series
  (B00RLWQTOQ, B0FW6N2BHK, B0FQ6M765N); 'of' / 'and' / 'for' / '&' inside a bare '<Name> Series' (B0DSCKB27S, B0DTW9NJPC); a NEW
  book's series named like its title is kept when its number is >= 2 (B0F7XH9Q8W '(Living With Thyroid Cancer - Book 2)'); '<Series> -
  <Title>' + bare 'Book N' (N > 1) -> series <Series> #N, title <Title> (B0D2N659TL); 'Book N - ' title prefix cut when N is the
  book's series number (book_prefix_cut673, B0GZ8BY9H7). (P4 authors) translator team credits ('LUST translators',
  RE_TEAM_TRANSLATORS673) removed on new books (B0DHCZ1TJ9); no split on '/' when a side is 1-2 letters or a bare title ('H/Dr',
  slash_split_ok673, B0GXP3SQRS). Not done: B0FWRLLSD7 'Broken Cowboy' / B0BK98R9DG 'Home Sweet Home' (no fiction ladder in the
  Audible answer at all). Library check + corpus compare: see the batch 27 report (fresh29-40 vs HEAD). tests/test_f673_batch27.py.
  F672 (live rerun f671 2026-12-14): the Hardcover subtitle fill wrote back subtitles an EARLIER run had removed ('Hannibal' 'Movie Tie In', 'The Miniaturist', 'Year One' 'Chapter 1', 'Todesmal' '<label> - Thriller') - ping-pong across runs that F669b (same run only) did not stop. sub_dropped672(key, sub, start_sub): journal_last's single pass also collects every subtitle our runs removed (old set, new empty, not undone) in _SUB_DROPPED672; the fill skips a subtitle that equals or contains one of them or the run's start subtitle. tests/test_f672_sub_pingpong.py.
  F671 (batch 26, live import 'Unfettered' 2026-12-13 + reviews review300_g35 / g36 / g37; NEW books in practice). (P1) runtime_title671:
  audible_verified666 (all five F666 sites), the new-book title step and the co-author add also accept the Audible edition WITHOUT a shared
  narrator when the runtime agrees to Audible's minute (<= 60 s; the API gives whole minutes), the title is Audible's (normalised, an
  '[anthology]' / '(audio)' tail and a ': subtitle' ignored) and the import came with exactly this ASIN (asin671_ = the item's ASIN before
  this run) or its narrator list is a cast / ' et al.' list (live 'Unfettered [anthology]' B00HJCEGKM: import narrators 'Scott Brick … Jonathan
  Davis et al.', Audible Peter Ganim / Marc Vietor …, +0.0 s - nothing was taken). Narrators with ' et al.' on a new book: Audible's cast when
  runtime_title671 holds, else the names without ' et al.' (RE_ETAL671). title_junk667 cuts ' [anthology]' / '(audio)' / '(Audio Edition)' /
  '(Unabridged)' tails, '… (Black and White) Variant Cover Edition', '- N Year Anniversary Edition' as one unit (also _ED_WORD642: B0F67QS6QS
  '… - 5 Year'). series_fix671 (new books, series step): a series without number + title '<series> <N / roman N>' -> N (Unfettered II / III);
  with 2+ series one whose name is the whole subtitle (a leading 'New' ignored) goes ('Tales by Masters of Fantasy' #3). punct_only671: a new
  book's title takes Audible's punctuation when Audible only ADDS ',;:!?'' to the same words (So Long, and Thanks for All the Fish; lock_title
  respected; '&' / case never). sub_series_label671 (series step): a subtitle that is only a series name of the book + label words / numbers
  goes, the numbers fill an EMPTY number ('Masked Men Novella', '… Universe 2.5 and 2.6' -> '2.5-2.6', 'The Eburosi Chronicles, 16', Todesmal
  'Maarten S. Sneijder und Sabine Nemez 5' on 'Sneijder & Nemez' #5 - 2+ name words + the own number). (P2) chapter_audio.cache_path /
  read_path / audio_blocked: CACHE_BOOKS_ROOT (default /cache_books = host /mnt/dl_cache/data/media/books, read-only) - a file under
  DATA_BOOKS_ROOT (/data/media/books) whose relative path exists there is read at ANY time from the cache path (the /data path is not touched
  for it); every other file keeps the 02:00-06:00 rule; no mount -> old behaviour. The pause cache key stays '<ABS path>|size|mtime' (size /
  mtime of the copy actually read - the mover keeps both). abs_ratings' 'pauses are read at night only' messages (F409 / F505) use the
  per-book audio_blocked(item_data). (P3) genre_fix670: (a) also a Criminology / Violence in Society / Forensic Science ladder when the text
  names real cases (RE_TC670 + 'unsolved homicides', "missing persons' cases"; B0HCDC3PVS, B0DSCJTF3F); (d) ONE fiction ladder, a 2+ level
  ladder of a study root (History, Religion & Spirituality, Politics & Social Sciences, Arts & Entertainment, Money & Finance, Computers,
  Science, Business), a study word (RE_STUDY671: 'Comprehensive Account / Investigation', 'an exploration', 'Investigation into', 'Unraveling
  the Legend', 'An Account of', 'study', '<X> explores / investigates one of / the history …', 'reflections', 'A Quick Read', 'Essay on',
  'Exploring', 'conspiracy theories', 'Top N Films', 'A History of') in the title / subtitle (or the summary opening - not for a
  historical / biographical fiction ladder), no novel / mystery / thriller / tale word, not Poetry / Essays / Drama / Classics / Comedy ->
  the fiction ladder goes (g36 B0GHS4YQMZ, B0H7XDMXYL, B0CY8JNVQ8; g37 Bell Witch, Enfield, Oxfordshire UFO, Ancient Egypt, Dyatlov,
  Tartaria, Pyramid 137, Deep State Real Estate, My Journey's End; 'Justifying the Means' stays Thriller). 'Literature & Fiction > African
  American / Latino American' as the only fiction ladder + a fiction / novel word, no biography / criticism / essays ladder -> 'Literary
  Fiction' added (B0GX7S2PKR). AUDIENCE_NF648 + 'Education & Learning' (Teen > Education & Learning is no fiction, B0GW7BKJX4). (P4)
  noseries_name657: 'The <Name> Series' (with 'of' / 'and' inside) -> series 'The <Name>' (The River, The Herbal Path, The Last
  Revolutionary, The Canon of Daoist Magic) and a '(<Name> Collection)' bracket -> that unnumbered series (B0GNN9QXWQ); kind / box-set /
  prequel names never. noseries_label644: no trailing '.' on a built name ('Pete & Tom Series.', 'Frederick Courteney Selous.'; 'Vol.' /
  'St.' / initials stay). (P5) RE_EDITION_ONLY642: '(annotated)' / 'Illustrated Edition' alone is an edition line (B0H72CRWLT subtitle
  goes). find_author_fixes: on a count tie a word like 'PAul' (two capitals + lower case) loses to the normal form (B0HHYQJGMT /
  B0HHYFK7TH 'Marlowe Paul').
  Not done: 'The Prequel to X' kept when nothing is built (B0H7K3B9LG), 'Book N' -> title-prefix series (B0F5B9JWKF), 'Vol. N' from the
  title as the number of a label series (B0H6RGZT7B gets the series, no number), '(Voices for Justice Series, Book 1)' (B0GJ79DXQF),
  Forensic Mysteries 2 (B0H5Q65ZZ4, no real-case word), 2-fiction-ladder study books (Pope Joan, An Account of Egypt), Songs of Ulster.
  Library check (snapshot 20261116e + live ABS DB copy 2026-12-13 23:37; libdiff22, gchk / series_genre_fill, lib_check snapshot + live):
  0 changes on live writes; libdiff: title_junk667 would cut '(Unabridged)' from 1 live title (The Antiquarian's Object of Desire) - the
  step runs on new books only. Corpus vs HEAD (g35b / g36b / g37b, b26_fresh32-34_base): fresh35 4 books changed, fresh36 11, fresh37 15,
  fresh32 2, fresh33 1, fresh34 0 - all targeted; fiction genres lost only on the study / true-crime books above. The runtime_title671 path
  changed no corpus book (narrators agree there). tests/test_f671_batch26.py.
  F670 (batch 25, reviews review300_g32 / g33 / g34; NEW books in practice - the paths act on Audible answers / new-book subtitle and
  title steps). (P1) abs_series.genre_fix670 (called after genre_fix668 in audible_result): a non-fiction book left with ONE fiction
  genre - Audible's bare 'Literature & Fiction' root counted as a 2nd fiction ladder, so F661B / F662B never fired. (a) a 'True Crime'
  ladder + at most 2 crime / mystery fiction ladders (bare L&F not counted) + a true-crime word in title / subtitle / summary ('True
  Stories', 'True Crime', 'Serial Killers', 'Unsolved and Unexplained', 'hypotheses') and no novel / '<a> … mystery' / cozy / thriller
  word -> the fiction ladders go (B0HH8TQ7CB, B0HH8JF6Z2, B0HH8WZNVW, B0HH8NT7XR, B0FH7MFQRV, B0H7XH2CKR, B0H9V48PC8, B0H9V6HVLC; 'All
  Killers Aboard' / 'Deadlocked' keep theirs: 4 fiction ladders / no true-crime word). (b) memoir: one fiction ladder, 2+ non-fiction
  ladders, a B&M ladder or 'the … memoir of' in title / subtitle / summary opening -> fiction goes, a bare B&M root is added back
  (B0H2CPRPWP). (c) one fiction ladder vs 3+ Relationships/Parenting/Personal Development or Health ladders and an essays / self-therapy /
  motivation / guide word, no story / novel word -> fiction goes (B0HJWFTJTB). (P2) abs_series.noser_label670 (first in
  _noseries_label644, books WITHOUT a series): '(Revised Edition)' cut before parsing (Supreme Martial Arts arcs), '(<Name> Series) : Book
  N', '<Name>: Book Two' (number words), '<Name>, Episode N', '<A>: <B>, Book N' like ' - ' (also in a label bracket), '(The) <ordinal>
  Novel in the <Name> series', a label behind a tagline ('<tagline> | Book One of <Name>', '<sentence>. <Name>: Book One'; no comma
  keyword lists). (P3) brand_title660a: a guide / how-to / audience line (RE_GUIDE670) never replaces a series-name title (B0GZLVT1RR,
  B0CZSZ1DNX); title_junk667 cut leaves no trailing ':' / ',' / '-' (B0GD8N8STP). (P4) promo_sub667: 'The Paperback / Hardcover / Kindle
  Edition', '(the) next instalment in the … series', '… from <credited author> for <year>' without BRAND NEW; _MARKETING: 'gripping' /
  'charming' only as praise ('a gripping thriller', 'charming cozy mystery'), not 'He’s not your Prince Charming'.
  Not done: 'H.U.W., Book 1' initials, 'First Series · Volume X' / keep-unparsed-label rule, 'Ein Fall für' ordinals, season.episode,
  'Chicago 45', '1X', title-punctuation on new books (So Long, and Thanks…), P5 names (escaped bytes, Verlag, caps), P6 F666 log, P7.
  Library check (snapshot 20261116e + live ABS DB copy 2026-12-13; libdiff22, gchk / series_genre_fill, lib_check snapshot + live): 0
  changes. Corpus vs HEAD: fresh32 15 books changed, fresh33 7, fresh34 13, fresh29 1, fresh30 0, fresh31 3 - all targeted, 0 new
  findings; lost fiction genres only on the true-crime / memoir / self-help books above.
  tests/test_f670_batch25.py.
  F669 (batch 24, reviews review300_g29 / g30 / g31 + the live run f668 of 2026-12-13). (P1) author_map669 (the three places that map
  Audible's credits onto the import spellings - F666 'names Audible does not list', the co-author add, the late Hardcover co-author add):
  the same name key first, then a loose match_author hit whose first name agrees (first_compat669: equal after accents / case / titles,
  or an initial), then an unused loose hit (old behaviour), else Audible's name; never two credits on one import name, no duplicates
  (B0HDJPCSHY 'London / Grace / Maria / Ari Gemach DAO' became 4 x 'London Gemach DAO'). Live journal (91k entries): no author change
  ever collapsed two people (the only first-name changes are pen-name splits 'JF Brink Thefirstdefier', 'By:' prefixes and the user's
  Dragonsblood fix); find_author_fixes works on author_key equality - not affected. (P2) series_genre_fill (fill + series_check): a
  volume counts for another one only when they share an author or carry the same series name up to case / punctuation (sib_ok669:
  'Destiny Series' (Jedlicka, alien romance) got 'LitRPG' from Yrsillar's 'Destiny Cycle', same series_key). GATED to books added within
  NEW_BOOK_DAYS (NEW_RULES_LIBRARY does not switch it on): on the live library (ABS DB copy 2026-12-13) it would remove ONE genre -
  'The Awakened Kingdom' (N.K. Jemisin, 'Inheritance Trilogy') 'Young Adult' that came from Paolini's 'The Inheritance Cycle'; other
  cross-author same-key groups (Jack Ryan, Pern, Cormoran Strike, Very Short Introductions, Vampire Hunter D) share the exact name and
  keep their fill. Open for the user: un-gate (1 book). (P3) bare_fic_root668: a first-person title (I / Me / My / Ich / Mein…) or a
  'Relationships, Parenting & Personal Development' ladder needs a genre / novel word in the text (no told-story guess; root words in a
  first-person title do not count) - B0HMTPHT38 'Familiarity VS Compatibility: The Patterns I Learned …' keeps Personal Development /
  Abuse instead of 'Romance'. (P4) live f668 'Sad Cypress' / 'The Exchange': the F666 subtitle step wrote '' at once when Audible HAS a
  subtitle that the cleaning drops, and the Hardcover subtitle fill (hc_subtitle_fill666) wrote it back in the same run - two journal
  entries per run (audible_meta '' + hardcover_subtitle back), the log only showed the removal. Now every F666 '' waits for Hardcover
  (sub666_pending_, log 'Audible's verified edition has only a label / ad line - decided after Hardcover'): kept when the cross-checked
  entry holds it or the fill would give it back (hs669_), replaced by a different Hardcover fill value in ONE write, else removed.
  Offline replays (Hardcover off) unchanged. (5) promo_sub667 + RE_PROMO669: '… Finalist', 'A <paper> Best Book of <year>', '(that|which)
  will (have|keep|leave) you', quoted phrase + '– The <Publication>', a subtitle wholly in quotes ending a sentence, 'BRAND NEW for
  <season> <year>', '(Your|The) Perfect Summer Beach Read', 'NNth Anniversary … Edition … Foreword by', '<praise> und <praise> – das
  Hörbuch zur …'; RE_PROMO_TAIL669 cuts 'Die Fortsetzung des Weltbestsellers'. (6) own_label667: 'Book #N in the <series> Series' and
  '(Band|Folge|Teil) N der|des <name>' with N = the series number (B0H2J9S3TC Dallin, B0HJ7YKP5R 'Band 4 der Asien-Saga').
  Not done (next batch): 'Ein Fall für' / ordinal labels, season.episode labels (Be My Match, Coffeeshop), name variants (Benny /
  Bennie), '(Revised Edition)' / 'Volume N | Part M' volume labels, 'Chicago 45' year labels, '1X', duplicate Audible series entries,
  title tagline promotion ('Tradwife for the Fae King'), '(US ONLY)', '[Dragon Riders of Lon]-', escaped bytes on unchanged lists,
  'Verlag' / 'e.K.' credits, caps majority, Erotica / Children's / theme-only genre rescues, 'Charming' in _MARKETING (library-wide).
  Library check (snapshot 20261116e + live ABS DB copy 2026-12-13; libdiff22 + am669 field, lib_check snapshot + live, series_genre_fill
  with authors): 0 changes (ungated P2: 1, listed above). Corpus fresh29 / 30 / 31 vs HEAD: 0 new findings, 22 books changed (all targeted;
  1 lost fiction genre = 'Romance' on B0HMTPHT38, intended). tests/test_f669_batch24.py.
  F668 (batch 23, reviews review300_g25 / g26 / g28 + live imports 2026-12-13 (scratchpad imp2b) + the f667 rerun). (0) LIVE REGRESSION
  f667 rerun 'The War of the Worlds' B002V0KHZA: the foreign import subtitle 'Death And The King's Horseman' became the title via
  series_name_title601 ('the volume name was the subtitle'). sub_to_title_blocked668: neither F601 nor F652 (series_num_title652) moves the
  subtitle into the title when Audible's title equals the current title, or when the subtitle is the import subtitle F666 is about to
  drop (sub666_pending_). Not changed (F666 as decided): real subtitles Audible lacks and Hardcover does not back still go ('After The Firm').
  (1) Hardcover duplicates (RECENT books only - get_hardcover_data(recent=recent_), HC_CTX['recent']): among accepted search hits an
  unrated entry never beats a rated one (hc_rated668: ratings_count or users_count); an unrated hit with <= 1 dated edition (hc_thin668)
  makes the lookup try the remaining queries for a rated entry and stays the fallback when none is found (a brand-new book has only
  that entry); a cached thin entry is searched again the same way. hc_stub668 (unrated, <= 1 edition, first-release year not that
  edition's: 'the-thirty-nine-steps-8a88f551…' 1915 / 2008): its year neither decides nor blocks ('fits none of its editions' gone).
  Library: 134 results.json books have an unrated Hardcover match, 69 of them added after 2026-11-05; only those still within
  NEW_BOOK_DAYS can change on a re-run, and only to a rated entry that passed every check (or no year step from a stub).
  (2) Genres (audible_result, every book): genre_fix668 - a title that IS a biography (RE_BIO_TITLE668: 'The Biography of …', 'The Life
  (and Times) of …', '… Die Biografie') with a B&M ladder loses its ONE fiction ladder (B0HL77GCG5 Stephen King -> 'Biographies & Memoirs;
  Authors', not 'Horror; Occult'); bare_fic_root668 - a bare fiction root (Romance / Mystery / Thriller / Horror / Fantasy / SF) on a book
  without a fiction ladder stays when title / subtitle / summary names it or calls it a novel, or the summary tells a story (no you / I /
  we, no author / memories / travel words, no how-to / memoir / true text or ladder) (B0HQDQ2VN6 Horsepower, B0HNNDM5P7, 'Touch My Soul',
  'Royal Race 2' -> Romance; 'Karibik mit Affe' travel memoir stays Caribbean); writing_ladders664: a 'Words, Language & Grammar' leaf
  next to as many Money & Finance / Business ladders is no writing book (B0HPHB8HXL TPT Marketing -> E-Commerce).
  (3) Labels / series: own_label668 in new_book_subtitle - '<series name> Book|Buch|Band|Teil <number word>' (German eins..zwölf too) on a
  series whose name ends with a kind word ('Dark Fae FBI Book') and the subtitle equal to a number-less '… Series / Tie-In / Collection'
  series name ('Encyclopocalypse Movie Tie-In Series', B0HG8J2DJ1); label_num659 fills the number from it (label_word668: Dark Fae FBI #1 /
  #2); RE_NOSER_OFQ668 (noser_label664) takes 'Book N of "The Great Nations" series' (a QUOTED name right after 'of', '#'
  optional - unquoted names keep the older F649 form). Not done: series from title-tail labels without an Audible series ('… Mystery - Book 5',
  'Trilogy (Book 1)', ', Book 5', '-Book One' - name guard too weak for K-9 / tagline names).
  (4) Names: unesc668 - an escaped byte '\xed' / 'í' that decodes to a letter is decoded in author_names667 (written value) AND in
  both fold_accents (every name key), so 'Javier Stac\xedo' and 'Javier Stacío' are one author. Not done: 'Capt. … (Retd.)' narrators (nit).
  Library check (snapshot + 20261116e, libdiff22, lib_check merges / authors, series_genre_fill with aud_products ladders): 0 changes.
  Corpus fresh25 / 26 / 28 vs HEAD: 0 new findings, 12 books changed (all targeted fixes; 1 lost fiction genre = Horror on the Stephen King biography, intended). tests/test_f668_batch23.py.
  F667 (batch 22, reviews review300_g25 / g26 / g28 + live imports 2026-12-13 (scratchpad imp2b); NEW books unless noted). (1) F666
  regression B0HSQSPP4Z: the Audible part '1&2' is a range like '1-2' (rng_ also takes '&' -> '#1-2' on a bundle) and the F666 authority
  step never narrows a range / list number to one number (seq_narrows667). (2) Titles - title_junk667, in the new-book title branch
  after the F466 / F617 / F454 keeps, before the caps fix: a CREDITED author at the end (' By X', ' - X', ' (X)', case / dots / 'Sir'
  ignored: 'Framley Parsonage By Anthony Trollope', 'A STUDY IN SCARLET - SIR ARTHUR CONAN DOYLE', 'martin eden by jack london' ->
  title-cased); an own-series bracket ending 'Book N' / '—Book Forty-Seven' (number words to 99) with the series number and a shared
  name word ('(Deadlines Hollywood Mystery Trilogy Book 3)' on 'Deadlines Mysteries' #3); a '(<series words> … Series [N])' bracket;
  a ': / , / — <series words> Book|# N' tail with the number (NOT a bare ', Book N' and not when the rest is the series name or its head: 'Lord of
  Darkness, Book 1', 'Ronin: The Minecraft Samurai, Book 5', 'Dragon Heart: Book 12' stay); a '<series words> Book N - ' head (+ a KDP ' : The … Thriller' tagline); '<N>th
  Anniversary Edition' + '(Illustrated …)'; German '<prefix>: <name> (Buch N): Eine … Serie' (only with a ':' prefix - 'Die Nullform
  (Buch 3): Eine RealRPG-Serie' keeps the F647 tagline split); an all-caps head before ':' with a mixed-case rest -> caps654 form.
  en_bracket642: a ':' bracket's numbers are compared before the ':' only ('Männer verstehen [Understand Men: 21 Ways …]').
  (3) promo_sub667 in new_book_subtitle: 'A/The BRAND NEW …', '(the|a) … new … <kind>' with a praise word or a word in capitals,
  'for fans of', 'perfect … gift', 'Discover … this stunning book', '… from <credited author>' with new / praise, 'Gesprochen /
  Gelesen von <Name>', a bare 'von <Name>', 'Für (die) Fans von', 'vom Feinsten' -> no subtitle; a '– Von der beliebten …' tail cut.
  'A New Life in the Country', 'A Brand New Day', 'Lessons from Jesus' stay. (4) Labels: noseries_label644 (wrapper over
  _noseries_label644): the label series name without a trailing ' -' / '&', no 'Books 1 &' name and no genre-words-only name
  (_genre_only667: 'Psychological Suspense Thriller') -> no series. own_label667 in new_book_subtitle with the book's OWN series
  (Audible's only when it has none - 'Der Herr der Ringe 1' on Middle Earth stays, F373): 'Book <N|word> of the <genre words>
  <name> Series' (label words minus genre words inside the series name), a bare number = the series number ('23'), a name VARIANT +
  the number (first two words: 'Bibi Blocksberg erzählt 8', 'Manne Nowak ermittelt 2'), '<name> S3' on the number-less series, box-set
  words on a range ('ANDRESEN! Fälle 1 - 3', 'Amerika fällt Sammelbände 1'), genre word + name joined by ' I ' / ' | '. Labels with
  ':' / ',' / a volume word and the exact name + number stay with the older rules. (5) Credits: real_author_filter runs
  author_names667 first (stray ' .' token, 'DR.' title, AI tools GPT-* / ChatGPT / Copilot / Claude / Gemini next to a person);
  caps_name_fix title-cases name particles (Di, El, De, Da, Le, La, Vu, Al) and 'DR.'; remove_role_credits (recent books,
  new_rule_ok): when only 'N.N.' / 'div.' would remain the placeholder goes too (B0BGM97MYW). Not done: '\xed' escapes in Audible's
  author string (decoding there kept the import's spelling as a second author). (6) Genres (every book): series_genre_fill never adds
  a genre that sits below a 'Language Learning' node of any ladder (lang_keys667: Czech / Slovak / Thai word lists, 'Hebrew' + 'Danish').
  Live (a): sub_repeats667 - Hardcover's subtitle (hc_title_tail / hc_subtitle_fill666) is never written when it equals / repeats the
  title ('The Lost Heir'). Live (b) 'Short Stories' on The Lost World and (d) 'Romance' on Prinzessin Insomnia come from AUDIBLE's own
  ladders ('Thriller & Suspense > Anthologies & Short Stories'; a bare .de 'Romance' ladder), not from the import / 'Komödie' map
  (Komödie -> Comedy) - not changed (a rule would touch library books). Not done: live (c) Hardcover 0-rating duplicate entries,
  biography + fiction ladder (B0HL77GCG5), bare fiction root (B0HQDQ2VN6), TPT writing genre, 'Dark Fae FBI Buch eins' number words
  into the series, title-tail series from labels ('… Mystery - Book 5'). Library check (snapshot + 20261116e, libdiff22 = libdiff20 +
  F667 fields, lib_check merges / authors, series_genre_fill with aud_products ladders): 0 changes. tests/test_f667_batch22.py.
  F666 (batch 21, USER DECISION 2026-12-13 for NEW imports; the existing library unchanged except the year guard C). A: once the Audible
  edition is VERIFIED (audible_verified666: runtime +-2 min AND a shared narrator - no narrator = not verified) Audible is authoritative
  for a NEW book (no lock_ tag, no manual-update trigger): (1) subtitle (audible_subtitle666, in the new-book title branch after the F644
  label checks): a file-tag / ABS-match subtitle that differs takes Audible's cleaned one (nb_s_ = new_book_subtitle), '' when Audible has
  none or the cleaning drops it; kept: the same text, a subtitle that is part of Audible's title ('Title: Subtitle' as one title), a genre
  tagline when Audible has none (F579 / F644: title_tagline579 / 647, RE_RETELLING644). NOTE: real subtitles Audible lacks go too (Audible
  has none for Tesla B00OZ8JMLG 'Man Out of Time', The End of Faith, Ensel und Krete): follow-up 2026-12-13 - when Audible has NO
  subtitle the removal waits for Hardcover (sub666_pending_, after the Hardcover step): kept when the CROSS-CHECKED Hardcover title /
  subtitle holds it (hc_has_subtitle666), else removed; Hardcover's subtitle FIELD also fills an empty new-book subtitle (hc_subtitle_fill666,
  hc_result 'subtitle', same checks as hc_title_tail, next to the F416 title-tail fill).
  (2) series (audible_series666, after unverified_series665): a series Audible does not list for the recording goes unless backed
  (hc_series_verified665: another library volume by the same author, or its words in the title - own umbrella / sub-series conventions);
  when none of Audible's series is on the book only an unnumbered one goes, a numbered one -> review list. A tag number against Audible's
  ('ABS kept' branch) -> Audible's when the book folder has no 'NN - ' number and the number is free in the library; the folder number is a
  cross-check only: not among Audible's numbers -> review list (no silent pick; folder_number666). (3) authors (audible_authors666, after
  the co-author step): an import author Audible does not credit goes - only next to one it does and when every Audible credit is matched
  (fresh24 The Sorcerer's Veil: Audible "Steve Berry" + "G B" = Grant Blackwood stays; a sole author / pen name is never
  touched). (4) genres: import genres the verified edition does not give (categories, ladder nodes) are no 'existing specific genres' for
  rebuild_genres. Title: the F416 new-book title rule already takes Audible's title; not changed. B: Hardcover only fills. A Hardcover-only
  series on a NEW book (fiction too, F665 had non-fiction only) needs hc_series_verified665, else not taken + review list (Godkiller =
  Fallen Gods #1 stays when its other volume is here). An earlier Hardcover year needs edition backing (hc_year_backed666 = F665's
  hc_early_year665) on a new book whatever its current year. C: the Hardcover year step (main / F623 relaxed / skip-reason branches via
  skip665_, the two 'fits none of its editions' repairs via uy666_) never overwrites a year written by hand: user_year666 = the latest
  journaled write of exactly the current value is a 'manual...' entry (changes.jsonl + changes_manual_*.jsonl, read once per run:
  year_writes666) or the change watch saw the year changed outside the script to a value that is not the one before our write
  (item['_user_year666']). And the edition backing runs on EVERY book (no new-book / 'still Audible's year' gate): a library book only loses the PLAIN step's move (main666_; F623's series-neighbour evidence, r124 'Secrets of the Deep', still decides) and
  never gets the recording-time year from it. Cached Hardcover answers WITH editions are normal live; a run without
  edition data takes no Hardcover year > 1 year before Audible's (2005+) on any book. Live: the f665 rerun's 5 reverts (Year of the Locust
  2023, Lamentation 2014, Fall of Giants 2010, Our Mathematical Universe 2014, The Book of Humans 2018) are all user_year666 = True;
  15 library books in all have a manual year now protected (Mirror Gate, Of Shadow and Sea, Baru Cormorant, Gemina, The Remaining: Trust,
  Shield Hero 15, Malice, The Last Ditch, For the Emperor + the 6 of 2026-12-13). Not done: genre_hc (Hardcover readers decide Fantasy vs
  SF) and F464 (Hardcover's main genre over Audible's only odd genre) still override Audible - existing deliberate rules. Tinker, Tailor:
  subtitle cleared by hand + lock_subtitle. tests/test_f666_batch21.py.
  F666b (USER DECISION 2026-12-13, refinement of F666 A4 - live rerun f666 dropped 'Crime'/'Thriller' on Erebos 2, 'High Fantasy', 'Epic
  Western' ...): an import genre F666 drops stays when Hardcover's readers CONFIRM it (hc_confirmed_genres666b; names through de_genre_en /
  GENRE_RULES / canonical_genre): the genre >= HC_CONFIRM666B_MIN = 3 votes AND >= HC_CONFIRM666B_SHARE = 20 % of the book's top genre, the
  book >= HC_CONFIRM666B_TOTAL = 10 votes in all (top-15 'gva' sum). Why (live hardcover_cache, 470 books with gva): one genre's count median
  1 / 75 % 2 / 90 % 3, book sum median 10 / 25 % 5, top genre median 2 - one or two readers or a thinly voted book are no confirmation.
  Where: at the F666 drop with the cached cross-checked votes (HC_CACHE[key]['gva'], refreshed in bulk at run start); what stays unconfirmed
  is remembered per thread (_TL.gone666b) and the SAME run's Hardcover step (cross-checked hc_data genre_votes, new_book, no lock_genres,
  not user-dropped, never beyond GENRE_MAX) adds it back when those votes confirm it (first run of a new book has no cache entry yet).
  Hardcover never adds genres beyond the existing rules (hc_fill_genres / genre_hc unchanged); 'gva' now has this one reader (F649 test).
  Live effect on the f666 rerun's 62 books with drops: 0 genres back (Erebos 2's Hardcover votes: YA/Fantasy/SF 1 each; most drops are
  compound sub-genres Hardcover does not vote: Historical Thriller, Crime Fiction, High Fantasy). Looser 2/20 %/5 would keep only The
  Alice Network 'Historical Fiction' (2 votes). Tests: tests/test_f666b_genres.py.
  F665 (batch 20, REAL live imports 2026-12-12/13 - review imp24: 288 imports, 23 clear errors; paths the Audible-only corpus never takes:
  Hardcover, import titles / series, ABS's own records). Rules act on NEW books, or (marked 'recent') on books added within NEW_BOOK_DAYS
  so a re-run repairs the first run; the whole live library (results.json, 4,169 books) has exactly the reviewed books as candidates.
  (1) Titles: RE_TITLE_PROMO639 also '(… Award / Prize Finalist | Nominee | Longlisted | Shortlisted)' ('Pachinko (National Book Award
  Finalist)'); RE_CLUB_TAIL665 - a book-club note as the title's tail after ':' / ' - ' ("Big Little Truths: Reese's Book Club"), both in
  title_edition_cut639 and (recent) as a repair when the cut title is Audible's cut title. other_edition_title665 (recent, the recording
  the same within 2 % + a shared narrator - verified_recording wants 2 min): import title = Audible's title + a kind / other-edition tail
  ('Parable of the Talents: A Graphic Novel Adaptation', 'The Likeness: A Novel', '- The Graphic Novel', movie tie-in, club note) ->
  Audible's title. sibling_head_split665 (recent): another volume's title of the same series (one WITH a subtitle) + this volume's name
  glued on ('Genghis Lords of The Bow', Audible's title too) -> 'Genghis' + 'Lords of the Bow'; never when the rest starts with a small
  word ('Artemis Fowl and the Time Paradox'). dup665_ (recent): a bare title equal to another volume's ('Genghis' #1 / #3) takes the
  subtitle of its cross-checked Hardcover title ('Genghis: Bones of the Hills') also without the strict new-book title rule (F416).
  (2) Subtitles (new_book_subtitle + recent repair): a version number alone ('2.0', 'v3.1') and a sequel / prequel / follow-up note,
  optionally after 'A Novel:' ('A Novel: The Sequel to Big Little Lies') are no subtitle. 'A Companion to the Hobbit' stays.
  (3) Series: unverified_series665 (recent, audible_meta series block) - an UNNUMBERED series Audible does not list for the recording,
  beside a numbered one it does, with no other library volume and not named by the title, goes ('Drama-Poirot 01', 'Genghis' next to
  'Conqueror' #5; The Cosmere / Solar Cycle / Riyria Universe have other volumes and stay). hc_series_verified665: a Hardcover-only
  series on a NEW book whose Audible product lists no series and files it under NON-FICTION only (fiction_ladder646) needs another library
  volume by the same author or its words in the title ('Ancestors' + 'ABC Death' #1 not taken; fiction keeps Hardcover's series - Godkiller
  = Fallen Gods #1, Blindsight = Firefall #1 are right and Audible lacks them). No removal of a series already written.
  (4) Credits: narrator_coauthor665 - an Audible co-author of a NEW book without an Audible author page, own books here or an 'Author'
  credit on the book's cross-checked Hardcover entry is not added when a narrator of the book, a narrator in the library, or not named at
  all on Hardcover's role-aware entry (Tesla + Cassandra Campbell, Long Walk to Freedom + Sharon Gelman; author-narrators credited on
  Hardcover such as Kelly + Zach Weinersmith stay). Authors already in ABS are never removed by it (a removal variant would have hit
  co-author couples - dropped). narr_degree665 (recent): 'Paul M. Sutter PhD' -> 'Paul M. Sutter' for Audible's narrator list and as a
  repair of an earlier write (corpus fresh24: 3 more new books, 'Tom Crawford PhD' ...). 'Chris HadField' (inner-capital typo of an
  existing ABS author record) is NOT renamed - needs the user's OK.
  (5) Years: hc_early_year665 (NEW books only, while the year is still Audible's or empty; also hc_fill_year(recent=new_book)): a
  Hardcover year more than a year before Audible's release (2005+) of this recording needs its editions: 2+ editions within a year of it,
  or 3+ editions before the recording's time; one stray early edition while 3+ (and 3x) editions sit at the recording's time -> their year
  (most editions, earlier on a tie); otherwise / no dated editions -> not taken, Audible's year stays (skip665_ blocks the main, the F623
  relaxed and the skip-reason branches). The 6 books (The Year of the Locust, Lamentation, Fall of Giants, Livewired, The Book of Humans,
  Our Mathematical Universe) keep the year an earlier run wrote: Hardcover's edition lists are not cached, so a repair could not be listed
  book by book - a one-off fix needs the user's OK.
  (6) Open: '1984' B004PLVY78 has NO product image on any Audible store - the cover needs a fallback source (not built).
  Not done: Tinker, Tailor, Soldier, Spy subtitle 'The Karla Trilogy, Book 1' (a sub-series mention F373 / F374 keep on purpose), Jo's Boys
  'Little Women #5', John le Carré as co-author via an afterword, The Exorcist narrator - notes only. tests/test_f665_live.py.
  F665b (1984: the Simon Prebble file, 686 min, was replaced IN PLACE by another recording, 738 min; folder + ABS still say Prebble, the
  ASIN B004PLVY78 = his listing, 0 ratings). (1) User rule: never the ratings of another narrator's recording. The other-edition ratings
  candidate (LAST_SEARCH 'related', search_audible_api) needs a SHARED narrator (a_narr & c_narr) - was: accepted when either side had
  none; the use site (no ASIN found, current ASIN without ratings -> 'Using ratings of another edition') checks the same against the
  searched narrators. (2) Swap guard: SOURCE_STATE[key]['file_min'] = the file length (min) of the last check (real runs, not on a
  network outage). Changed by > 2 min AND the current ASIN > 10 min off the new file -> strict search for THIS recording (need_exact_rt,
  runtime ±2 min), narrators from the file tags only (tag_narrators; none -> no narrator, never the stale folder / ABS one), and no
  other-edition ratings at all (SEARCH_CTX 'no_related' + use site). First check of a book (no file_min yet) = no guard. Placed before the
  unreleased / 'no ratings yet' branches. (3) The 'no ratings yet' log said 're-check in 7 days'; it is a recorded miss (next run, paused
  after MAX_FAIL_ATTEMPTS) - the text says so now. tests/test_f665b_swap.py.
  F664 (corpus batch 19, review review300_g24 = 2,814 never-seen imports, code 5a673f0; NEW books unless noted). (1) blurb660a: a nameless
  blurb 'from the <praise> author / writer / novelist / bestseller / queen | king | master of … / national treasure' at the END of a line
  that also says 'new', a year or a praise word (RE_FROM_THE664 + RE_NEW_YEAR664: 'The new 2027 crime thriller from the multi-million
  selling author', B0GM22SQMY / B0H4P2P5JT / B0H8YG24VS); 'Life Lessons from the Wilderness', 'Notes from the Author's Garden' stay.
  (2) Titles: bracket_bal664 - the F411 tagline split never cuts at a ':' inside an open bracket and no title rule may leave an
  unbalanced bracket in the title / tagline (B0HVSPBPSY 'Fantasy Princess Simulator: Book 1 (Royalty Isekai'); title_tagline579 takes a
  bracket tagline with a short genre head ('(Royalty Isekai: An Otome Romance LitRPG)' -> subtitle, every book); title_series_tail
  (new650): the own-series bracket compared without a leading The / A / An / Der / Die / Das ('(The Rosecraddick Chronicles)', '(An
  Officer of the Union Space Fleet)') and, article / plural free, after a ': <series> Book N' tail ('Murder by Malmsey: A Redmond and Haze
  Mystery Book 19 (Redmond and Haze Mysteries)' -> 'Murder by Malmsey'); series_num_title652 reads '<name> — <genre tagline>'
  (RE_TAGLINE664) as <name> and label_title_siblings(skip_new) ignores siblings added in the last NEW_BOOK_DAYS ('Heartache Rekindled
  Book 1 / 3 / 5' + 'The Collision — A Second Chance … Historical Romance Novel' -> 'The Collision', all three imported together);
  title_edition_cut639: a bare ordinal edition / ' - Unabridged' tail (RE_TITLE_EDTAIL664, 2+ words stay: 'Take the Slow Road: Scotland
  2nd edition', 'TV Writing Tool Kit: 2nd Edition'); subtitles: 'Encore Edition' (_ED_WORD642) and a '(reissued)' / '(Reissue)' tail
  (RE_EDITION_TAIL642: Omnivore's Dilemma 'The Search for a Perfect Meal in a Fast-Food World (reissued)'); caps_title654 keeps 'US'
  before an edition / state word or after 'THE' ('Ready in 30 Days US Edition'; 'SAVE US' -> 'Save Us'). (3) Labels / series:
  label_variants663 also without a one-word bracket and with 'Buch #N' / 'Buch N' / ' - Folgen N-M' as the label word ('FC Bayern Team
  Campus (Fußball) - Folgen 39-40', 'Außenseiter Buch #8'); an own label in such a form in a subtitle's end bracket goes ('Eine
  Dystopische LitRPG-Serie (Disgardium Buch #13)' -> the tagline); noseries_label644 -> noser_label664 (books WITHOUT any series): '<Name>
  – Book N', '<Name>: Book N', '<Name> — Volume 3-6', '<Name>, Folgen 96-100', '<Name> - Hörspiel 7', 'Book #16 of The Great Nations
  Series' (capitals title-cased, 'the' dropped) -> series + number, label dropped - only for a series-like name (a capitalised word that
  is no common time / kind word, _COMMON664: 'Present Day: Volume 3' on 'Strange Disappearances' makes no series); noseq_label664: Audible's series without a number +
  the subtitle label '<front of the series name> N' with N inside the name's range ('Perry Rhodan NEO 200' on 'Perry Rhodan NEO 151 -
  200', 'Perry Rhodan 3014' on 'Perry Rhodan 3000-3049', 'Perry Rhodan 1871' on 'Perry Rhodan - Thoregon-Zyklus') -> #N, label gone;
  swap_label664: an own label whose number another volume holds while that volume's label names THIS number (or that volume is new
  without a subtitle yet) is not dropped by F570 (B0F677MC93 / B0F676THTJ, Audible swapped the numbers - the g21 'conflicts stay'
  policy). '(gekürzt)' in series names stays (F179). (4) Source data: garbled_authors664 (no Audible author ASIN): initials only ('G B')
  beside another author -> the ONE full name with those initials in the summary ('Grant Blackwood', B0HN58H5RN), the surname doubled
  ('Singer Theresia Singer' -> 'Theresia Singer', B01N0QH2AO); foreign_series664: Audible's series with an empty / range number that
  names nothing of the title / subtitle / summary is dropped only when its other books are KNOWN (library volumes, Audible data of books
  already matched - no extra request), 2+ of them, all by ONE other author, none shared - B0HN791KWB's axolotl series is the author's own catch-all
  series (her highland-cow / hedgehog books carry it: kept), B0H8HWWF88 'The Nevermore Murder Club …' is unknown offline (kept); a
  publisher line of several authors ('MIT Press Essential Knowledge') stays. (5) Genres (every book): 'Writing & Publishing' / 'Words,
  Language & Grammar' are no '-' names any more; writing_ladders664 keeps them only on a book ABOUT writing (half its ladders, no
  fiction / Literature & Fiction / Klassiker ladder, no Language Learning, no History, no Biographies & Memoirs ladder except Authors /
  Journalists), elsewhere the leaf becomes the stand-in _SENT664 ('-', a how-to leaf: every rule sees it like the old '-' name - the
  German classics 'Der Untertan' / 'Die Panne' keep 'Education & Learning'; 'Make your Words Count' -> + both); glued_genres664 (rebuild_genres, before and after):
  a comma list with 2+ known genre parts that is no Audible category name (AUDIBLE_COMMA_CATS664 from categories_com / _de.json) and no
  ladder name of the book -> its parts when all are known, else dropped next to other genres ('Suspense, Family Life, Literature &
  Fiction' is no Audible category: the live book kept it beside the real genres); 'Adventurers, Explorers & Survival', 'Revolutions,
  Uprisings & Rebellions' stay. (6) tests/private/import_check/imp3.py (private, not in the repo): proposed patch
  /mnt/dl_cache/claude_work/abs_ratings/abs_corpus/patch_b19_imp3.diff - the 'glued genre' check whitelists the real Audible comma names. Not done: German
  '-Serie' / Virtual Voice regency taglines (F579 / F644: genre taglines are kept subtitles), B0HN791KWB 'Architecture' only ladder.
  Corpus / library numbers: see the F664 report (scratchpad b19). tests/test_f664_batch19.py.
  F663 (corpus batch 18, reviews review300_g21 / g22 / g23 = 900 never-seen imports, code 99e146f; NEW books unless noted). (1) series_merge
  (library task, every series): abs_series.word_diff663 - a 'similar' (name_relation) / loosely 'spelling' (loosely_similar) pair is NOT one
  series when the differing words are only numbers / volume words with another number ('KIBU – Staffel 2' vs 'KIBU – Staffel 1', B0HT9BCDBN /
  B0HT9MBZT7: merged into Staffel 1 and collided with its #5 / #8) or a whole content word was swapped for a word that is no spelling variant
  of it ('Die Abenteuer des jungen Sherlock Holmes' vs '… des alten …', B0H4H2LVGW: merged and the alias saved). Spelling variants stay
  ('Realm' / 'Realms of the Elderlings', 'Where the Hell Is Tesla_' / '?', Konosuba's '(Light Novel)' vs the Japanese + English name - all 63
  live merges.json series merges keep their relation). tools/lib_check.py (both snapshots) and the 15 merge batches: unchanged (batch 15
  'missed 1' as before). (2) caps_name_fix (F645): a name of only initialisms (<= 4 letters, no vowel: 'LCF NS') or with a brand / company
  word (_BRAND663: 'ZEIT SPRACHEN', 'BBC RADIO', 'GLOWSTONE BOOKS') stays as Audible writes it; an initialism token keeps its capitals ('JRR
  TOLKIEN' -> 'JRR Tolkien', 'PHD' -> 'PhD'); persons change as before ('RYAN HAYES' -> 'Ryan Hayes'). (3) Titles: own_prefix660a keeps '<series> N' when the
  rest is only a format / shop phrase (RE_FMT_REST663: 'Die Feenspiele 2 - Feen Hörbuch', 'Drachenschwestern 3 - Magisches Hörbuch', 'Toy
  Story 5. Das Original Hörbuch zum Disney/Pixar-Film'; 'Das Hörbuch der Drachen' is a name); brand_title660a never promotes a bare part
  label ('Teil III', RE_PARTONLY663, B0HLPRQT8F); after the own-label tail cut (title_series_tail) an edition bracket left at the end goes
  ('Remote Command (deutsche Ausgabe): Band 5' -> 'Remote Command'); title_edition_cut639 leaves no dangling ',' / ' -' / ':' ('SCA: A
  Program of Recovery - 3rd Edition, (Revised and Expanded)' -> 'SCA: A Program of Recovery'), and Audible's subtitle that is the title's
  head before ':' ('SCA') is not taken; own_prefix_title574 (every book): an article + plural kind noun rest is no volume name
  (RE_GENERIC_REST663: 'Patrick Melrose: The Novels'; 'The Lost Stories' still is); label_head_title663: '<own series>: Band N -
  (<alias>): <name> (German Edition) (<own series bracket>)' with the own number -> <name> (B0HTCJDXY4). (4) Series / labels: a subtitle
  label '<name> N' makes a series (and is dropped as a label) only when <name> is series-like (label_series_bad663: no book-kind word alone -
  'Die Autobiografie' -, no name a number completes - 'Das Geheimnis von Wolke 24', 'Haus Nr. 7' - when no volume word stands between);
  new_book_subtitle: two own labels joined by ' / ' (B0HJW3JRNS), label_variants663 - 'Der dritte Roman der Jarrow-Trilogie', a leading
  author / brand name ('Jules Verne, Die neuen Abenteuer des Phileas Fogg, Folge 51' - the rest must name a series, not a bare 'Book 1'),
  a kind bracket ('Götterdämmerung 4 (LitRPG Roman)'), a two-part range of a pack whose title names its parts ('… - Teil 4 & 5, Sammelband
  2'), 'Folge' / 'Episode' read as 'Band' - each only with the own series and number (label660 / _subtitle_label); strip_series_format: a
  German reader credit '(Gelesen von X)' goes from series names ('Harry Potter (Narrated by Stephen Fry)' stays, an edition). (5) Subtitles:
  sub_credit663 (end of new_book_subtitle, the rest judged once more): credit lines ('Herausgegeben und eingeleitet von X', 'Mit einem
  Beitrag von X', 'Neu-Übersetzung … von X', 'novelization by X') as the line or its last part, '<kind> von <the book's OWN author>' ('Ein
  englischer Landhauskrimi von Tobias Riedel', 'Hörspiel von O.Brandi'; a quoted work reference left in front goes too), ' - Inklusive /
  Exklusiv / Includes …' tails, prize lines / tails ('Lieblingsbuch des unabhängigen Buchhandels 2023', ' - Friedensnobelpreisträgerin
  2023'), a line without letters or digits ('+'; '1848-1875', 'B2+' stay), an unclosed ' [' / ' (' tail, an orphan '<words>): ' head,
  zero-width spaces; shop_cut642: a two-part ' - ' blurb line keeps its one short real part ('Mörderische Geheimnisse - Auftakt der …
  -Autorin', 'Fantasy-Abenteuer für Kinder ab 10 – Drei Geschwister und der Drache ohne Farben'; not an ad / debut / bestseller part).
  (6) Genres (audible_result ladders, every book): genre_fix662 (b) also with 'true crime' / '<a|this|her> … memoir' in the summary or
  'Serial Killers' / '<N> … Crimes / Murders' in the title (B01INL59R6, B0FKZKJZ15, B0HSXB8LYQ; 'The Edge of Guilt' stays); genre_fix663
  (a) a Biographies & Memoirs book whose ONE fiction ladder is only Poetry / Classics / Drama / Literary Fiction and whose title / subtitle
  says biography / memoir loses that ladder ('Ingeborg Bachmann. Die Biografie' was 'Poetry' only), (b) a named fiction shelf (Women's
  Fiction, Coming of Age) on a book whose genres came out non-fiction only, no memoir ladder / how-to / guide / second-person summary, as
  many fiction as non-fiction ladders or a narrative summary (no '?' opening, no 'How / Why …' subtitle) -> the fiction ladders + Literary
  Fiction ('Juliette', 'Dressage at Dawn', '22 Bahnen'). Not done: 'Safanarion Order, Book 1, 2, 3' on an Omnibus (F80: a pack keeps the
  parts it holds), B0H8FHVX7T (the label is a file tag - replay keeps it), B0BL1RVP2B (its fiction ladders are gone before the genre
  step), '(gekürzt)' in series names (F179 edition), Kira Kolumna prefixes, the nested own bracket left on B0HDQ2PCB1. Corpus (own
  99e146f base runs, scratchpad b18, books with a finding base -> new): fresh23 305 -> 302, fresh22 343 -> 342, fresh21 529 -> 521, fresh18
  410 -> 410, holdout 1340 -> 1340; series_merge differs only on B0H4H2LVGW, B0HT9BCDBN, B0HT9MBZT7. Library check (snapshot + 20261116e,
  old vs new, scratchpad b18/libdiff18.py - adds the F663 helpers - + libchk2.py, tools/lib_check.py, live merges.json): 0 changes.
  tests/test_f663_batch18.py.
  F662A (corpus batch 17 part A - titles / subtitles; reviews review300_g18 / g19 / g20 = 900 never-seen imports, code a4e43b5; part B =
  series labels / credits / genres / ASIN matching / HTML-entity names separately; NEW books unless noted). (1) brand_title660a regression
  B0G75X7LMT ('Jerry Bird' + 'The Making of a Skydiving Legend', the 2nd of 4 authors and the subject): the F661A no-series author-title
  promotion only for the ONLY / FIRST author and never on a biography-form subtitle ('The Making / Life / Story … of', '… Story / Legend /
  Memoir', 'A Life'); a Biographies & Memoirs ladder alone is no block (the autobiography 'Glenn McGrath' + 'Line and Strength' stays
  promoted). (2) abs_series.ad662a / first_part662a / RE_AD662A: ONE German / English ad / blurb / award / credit test, the form anywhere in
  the line or part (blurb660a: on a ' - ' line only a match at its start, the parts alone): 'Must-Listen', 'Suchtpotenzial', '<kind> … geht
  weiter!', 'Die … Antwort auf "X"', '<Nervenkitzel|Spannung…> garantiert', '… ist Kult!', 'die / das perfekte Sommerlektüre / -hörbuch /
  Thriller' ('ein perfekter Roman' stays), 'beste …-Unterhaltun[g]', '… des Sommers / Jahres', 'Das … Finale / Die Fortsetzung / Das Debüt
  / Das Prequel / Der Auftakt der|des … <kind / author word>' ('Die Fortsetzung der Geschichte', 'Das Finale des Zweiten Weltkriegs' stay),
  'Der / Die neue (große) …roman / Romance', author compounds with any prefix and typos ('von Bestellerautrin', 'vom Erfolgsautor von
  »X«', 'von »Zimt«-Autorin', 'der Autorin von »X«', 'Die deutsche Ausgabe der …'), awards / sales ('Nominiert für', 'Shortlist',
  '<…>Buchpreis 2026', '130 Auflagen', 'verkaufte Bücher', 'Buchereignis'), 'Volltextlesung / Gelesen von X', 'Foreword by X', 'Mit
  exklusivem Bonuskapitel', 'Includes bonus story', a German ad adjective + fiction kind ('Spannender Abenteuer-Roman', 'Fesselnde Dark
  Academia Fantasy', 'Eine hochemotionale YA'), an ad adjective list ('Witzig, spannend, very British', 'Herrlich humorvoll und wunderbar
  romantisch'), age lines only as their own sentence or after a fiction kind ('Für Kinder ab 10 Jahren', 'Fantasy-Abenteuer ab 10' - '55
  kreative Lernangebote für Kinder von 3 bis 10 Jahren' stays), quoted '»X«-Fans', 'Zum ersten Mal erscheinen', English 'Crime Grant
  Finalist', 'Read the … from the Queen of …', 'A gorgeously uplifting story of …!' and the book's OWN author at the end after von / by / des /
  der with a role word or on a kind line ('A tale of love … by Fenella J. Miller', '… des BookTok-Duos Elizabeth Sagan und James Trevino';
  'Die gesammelten Schriften von Jeff Bezos', 'And Other Poems by Maya Angelou', 'A New Translation by Caroline Alexander' stay; 'from' is
  no credit). A trailing bracket is judged alone ('… im Einsatz (Spannende U-Boot Romane von EK-2 Publishing)' -> the front; '(Pulitzer
  Prize Winner)' after 'A Life of Reinvention' goes, the subtitle stays). shop_cut642: a pipe with a space on one side only splits
  ('…stellen| Einzigartige …') after the whole line passed the blurb test (B0HT4YL3LM stays dropped); a real first sentence before the ad form stays ('Das Wikinger-Mysterium. Ein spannender Abenteuerroman
  für Jungen und Mädchen ab 10' -> 'Das Wikinger-Mysterium'; not a genre / ad / teaser-question / '!' sentence); after dropped ad parts a
  lower-case kept part goes too ('… – eine Mordserie zu Beginn …'); what a partial cut left is judged once more; a Title-Case keyword
  bracket (open with 3+ items, or closed with 4+ and a shelf word) goes. new_book_subtitle: a truncated ' ... <own series words> N)' tail
  with the own number ('… Lieblingsspeisen ... Menschen! 2)', also with its open '(<words>' head). (3) Titles: title_tail660a cuts the
  'blue panther books' format parts (' / Erotik (SM-)Audio Story / Erotisches (SM-)Hörbuch', ' / 11 geile erotische Geschichten', '! Erotische
  Geschichte' - only when EVERY part after the title is one; 'Endlich Schule! / Das Sportfest' stays) and ' - Nordseekrimi Küstenkrimi' (2+
  '<X>krimi' words); episode_head662a: '<own series>, Staffel S - Folge N: <name>' with the own number S or N (Nils Noir; no number = kept),
  'Folge N: Fall M: <a>/Fall M2: <b>' -> '<a> / <b>'; own_brackets662a: trailing '(OBO … Tag N)' promo + own-series brackets (2+ or with a
  promo); trope_tail661a: an article-led rest with 2+ tropes and a comma / 6+ words, a rest of only trope + tag words ('Enemies-to-Lovers
  Standalone Romance'), more tropes (athlete hero, second chance, new adult, German 'Rivalen, die zu Liebenden werden', 'Second-Chance-
  Romanze'); own_prefix_title574 (every book, library check 0): never leaves a pack / season tagline (RE_PACK_KIND662A: 'Die komplette
  apokalyptische Horrorsaga', 'The First Season'). Not done (part B / later): label forms 'Der vierte Fall für <hero>' / 'Der zweite Band der
  …-Reihe' after the ad cut (B0HR734R3V, B0GYPSGXX8, B0HR7LP9RL), the teaser 'Er bringt dich um den Schlaf!' left by sub_new647 on a pre-filled
  subtitle (B0HRNMNDPP, F661B hook), Nils Noir volumes without a sequence (B0HNZ5VSBV …: set it from 'Folge N', then episode_head662a cuts),
  'LEGENDS OF LI Staffel 1 · Episode 08 · …' (Audible series = publisher), '*** Charlotte Bell 2 ***' blocks, 'Vollständige Ausgabe: Die neue
  … Übersetzung - Timeless Lore', short remnants ('Skandinavische Spannung', teaser sentences). Corpus (9 splits vs own base runs of a4e43b5,
  scratchpad b17a): see the batch report. Library check (snapshot + 20261116e, old vs new, scratchpad b17a/libdiff.py + F662A fields): 0
  changes; tools/lib_check.py unchanged. tests/test_f662a_batch17.py.
  F661A (corpus batch 16 part A - titles / subtitles; reviews review300_g15 / g16 / g17 = 900 never-seen imports, code dfb2fdb; part B =
  series labels / credits / genres / the F660B pre-filled drop separately; NEW books unless noted). (1) brand_title660a regression
  B0FRS8YP5T ('Lederstrumpf' #4 + 'Der Romanzyklus' became the title): RE_KINDSUB660A + '…zyklus', cycle, Gesamtausgabe, Omnibus, Box
  Set, Sammelband, Trilogie / Trilogy …, and never '<article> <one kind word>' ('Die Romanreihe', 'The Collection' - 'The Aftermath',
  'Das Schiff', 'Dritter Teil: DER GEKOPPELTE' stay promotable, test_f660a). Title = the author's name (2+ words) now also WITHOUT a series
  ('City Surf' + 'Toronto: St. Lawrence Market Audio Walk', 'St. Maximus the Confessor' + 'The Ascetic Life, …'; corpus: 'Glenn McGrath' +
  'Line and Strength', 'David Sedaris' + 'Live at Carnegie Hall') - not when the subtitle starts with a digit or has a memoir / career /
  testimony word ('Andy Rooney' + '60 Years of Wisdom and Wit', 'My Life in Lyrics', 'Friedrich der Große' + 'In Selbstzeugnissen und
  Anekdoten'). (2) abs_series._MARKETING narrowed (used by clean_series_label_subtitle on every book - library check: 0 changes):
  'sensation' only as '<article / platform / hype word> sensation', '<X>-Sensation' or 'SENSATION', never before a capitalised name or in
  'Sensation Seeking' ('Advice & Inspiration from YouTube Sensation Chelsea Crockett', 'The High Sensation Seeking …' stay; 'The epic
  fantasy sensation – prepare for …' (library: The Devils), 'Die Thriller-Sensation aus Deutschland' go); 'Prepare for' only as an opening
  imperative (also after ' – '); a capitalised 'Heart-warming' only before a reading noun ('The Heart-warming Tale of a Life-saving
  Friendship' stays, the sentence-case 'a hilarious and heart-warming story of …' goes); 'groundbreaking' only before a book / news word
  ('The Groundbreaking Story of …', 'A Groundbreaking Approach …' stay); + 'million copy'. (3) blurb660a widened (RE_BLURB661A,
  RE_FROM_AUTHOR661A, RE_KINDLINE661A in shop_cut642): 'Translated (and Narrated) by X', 'Translated from the German by X', 'Read /
  Narrated by X', '<kind noun>, for fans of X', '… in the 25th Eagles of the Empire novel!', 'Collect them all!', 'Read to me book for the
  entire family to enjoy', 'From the familiar and much-loved face on our television screens …', '… BRAND NEW for 2026!', '…a … staycation
  treat of a read!', the shop line 'by <Name> (YYYY-MM-DD)', RE_FROM_NAME660A with initials ('Fenella J Miller') and ' for 2026', '<article>
  … <kind noun> <1-10 words> from <the BOOK's author> [for 20NN]' ('A laugh-out-loud getaway romance full of sunshine from Leonie Mack', '…
  in this witchy historical romance from Darcy McGuire for 2026'); German 'Die (große) Fortsetzung des Weltbestsellers »X«', 'Der Autor von
  "X" …', '… der Atlas-Six-Autorin' / '-Bestsellerautorin', '…-Fans' anywhere, '<adjectives> Vampirhörbuch ab 10'; 'A Crime Novel' / 'A
  Mystery' like 'A Novel' ('A Psychological Thriller' stays a tagline, test_f642). The anywhere forms never judge a whole ' | ' line (its
  parts are judged alone: 'Easy ans Ziel kommen ohne Selbstoptimierung | Der neue Anti-Ratgeber der SPIEGEL-Bestsellerautorin' keeps its
  first part) and on a ' - ' line only a match at its start counts. After the ' | ' split a bracket left open goes ('… of the Bible
  (Breaking Down the Bible' -> '… of the Bible'). (4) Titles: garbled_title660a '010/Gute-Nacht-Geschichten Folge 19+20 - X' (catalogue
  number + words of the own series + the own number(s)) -> X; own_tail661a ', <own series> Buch N' at the END with the own number
  ('Schleier der Erinnerung, Macht der Fünf Buch 5'); trope_tail661a ('Apollo: Enemies to more, a woman who refuses …' -> 'Apollo'; only
  trope words - 'Enemies to lovers', 'forced proximity', 'fake dating', 'who refuses to' …; an article-led genre tagline ('Crossing The
  Line: An MM Enemies To Lovers Romance') and SEO keyword rests ('Manipulation: The Most Powerful Techniques …') stay); title_tail660a: a
  full-width colon '：' -> ': ', a bracket of 4+ lower-case keywords ('(sex, adult, relationship counseling, …)'), RE_GENRE_BR660A + tag
  words dragon / shifter / BBW / BWWM / alien / monster / vampire / mafia / age-gap … ('(Dragon Shifter Scifi BBW BWWM Romance)'), but
  never when ':' would be left at the end ('Shifter Wolves of Pleasant Valley: (Paranormal Small Town Shifter Romance)' is F647's tagline);
  rest_desc642 _GENRE_W642 + extreme / splatter / gore / erotic(a) / supernatural / cosmic / psychological / suspense / crime ('Sick F*ck:
  Extreme Horror' keeps its title - every book, library check 0); the 'Book N: <name>' volume swap (every book) never promotes a rest
  without 3 letters ('The McCartney Legacy' + 'Volume 2: 1974 – 80'). Not done (part B / later): the F660B pre-filled drop hook (its two
  g17 regressions B07VB5V7QK / 0008353514 are fixed at the root: new_book_subtitle keeps those subtitles now); labels with kind words /
  word numbers (g16 #69 / #154); tagline-as-series rename (g15 #235); '(BOOK 5)' left in a tagline subtitle without a series
  ('Wage Slave to Archmage' + 'An Isekai LitRPG Adventure (BOOK 5)'); German genre taglines as the whole subtitle ('Fantasy Fae-Wandler
  Liebesroman'). Corpus (19 splits vs own base runs of dfb2fdb, scratchpad b16a): see the batch report. Library check (snapshot + 20261116e,
  old vs new, scratchpad b16a/libdiff.py + F661A fields): 0 changes; tools/lib_check.py unchanged. tests/test_f661a_batch16.py.
  F660A (corpus batch 15 part A - titles / subtitles; reviews review300_g12 / g13 / g14 = 900 never-seen imports, code e70ea5f; part B =
  series labels / credits / genres separately). (1) ONE bilingual blurb check (abs_series.blurb660a / blurb_cut660a, in shop_cut642 for the
  whole line, for each ' | ' / ' - ' part and once more after a tail cut; '│' U+2502 is a ' | ' separator, a first ' | ' part all in lower
  case (4+ words, no digit) is a keyword line): a press quote in any quote style + a credit in normal case as the whole line / part (RE_QUOTE_CREDIT660A:
  '»Ein unvergessliches Buch!« Cólm Toibín', '‘The Best I’ve Ever Read’ – Andy McNab', '»…« Mike Altwicker, WDR4', "… - 'The most honest
  …' Josh Widdicombe"; the quote 4+ words, with an end mark or the credit in brackets; a CAPITALS credit is a work - "'To be or not to
  be …' HAMLET" stays, F655; '"A Christmas Carol" Continues' and a quote + more text stay), RE_BLURB660A
  ('The highly acclaimed sequel to …', 'Fall in love with this …', 'The start of an … series', 'From The CWA … Winning Author', 'the
  shocking 5th novel in the … series', '… perfect for fans of', 'Für Minecraft-Fans …', 'Bridgerton-Fans werden …', 'Die … Reihe … geht
  weiter!', 'Nobelpreis für Literatur 2023', 'Der charmanteste … Roman 2024', 'Erstmals auf Deutsch', 'Neu übersetzt von X', 'Mit einer
  Einführung von X', 'With an introduction by X', 'Nach einer Figurenwelt von X'), RE_FROM_NAME660A ('<article> <adjectives> novel / read /
  series from <Name>' only with an ad adjective, ', author of <title>' or the book's author as the name - 'A True Story from Nazi Germany'
  stays), award parts (RE_AWARD_PART660A 'Non-Fiction Book of the Year 2025, An Post Irish Book Awards', 'Shortlisted for the HWA Gold
  Crown'); only the TAIL / head goes when a real subtitle stands with it (RE_AWARD_CAPS660A '… SHORTLISTED FOR THE IRISH BOOK AWARDS 2025',
  'as Seen on BookTok' / 'Featured on …', '… vom Autor der »X«' / 'from the author of X' (a short pitch in front goes with it: 'Wie Cosy
  Crime auf Urlaub', 'Roman - Das große Epos'), '. Überarbeitete und erweiterte Neuausgabe', 'Radio 4 Book of the Week, ', an edition head
  'Twenty-Fifth Anniversary Edition: '); _ED_WORD642 + '20th-Anniversary', 'Centenary', 'Fully Dramatized Audio'. new_book_subtitle:
  blurb_head660a - the FRONT of a ' - ' / ', ' / space ad tail line is judged alone like the first ' | ' part (F653; g12 #203 / #206 lost
  'England's 2003 Rugby World Cup Win, As Told By The Team' / 'My Life with Tourette’s'), not when the front names a series ('Lesson One of
  the Scholomance - A TikTok sensation …'). shop_cut642(authors=) from new_book_subtitle. (2) brand_title660a (NEW books, first title
  stage): Audible's title is the AUTHOR (only on a book with a series: #55 'Otfried Preussler' + 'Hotzeplotz, Folge 3' -> 'Hotzeplotz 3';
  'Andy Rooney' + '60 Years of …' stays), a series name with a number >= 2 ('Der Aufstieg des Verschlingers' #4 + 'Das Herz des Drachens:
  Ein LitRPG-Abenteuer' -> 'Das Herz des Drachens', 'Löwenzahn' #17 + '…, Episode 17', 'Mass Effect' #2 + 'Ascension') or '<Name>
  Biographies' without any series (#287 'Sterling Biographies' + 'Eleanor Roosevelt'; 'Japanese Classics', '… Collection' are titles) ->
  the subtitle is the title (also when the file tag holds it), the subtitle field empty. Never a credit / tagline / article line, a
  collection / season / novelization kind ('Prose and Poetry', 'Complete Radio Series Two', 'The Official Movie Novelization'), a list (2+
  ', ' / ' - '), > 70 chars, a bracket / 'Buch N' in it, a label ('<1-2 words> <own number>': 'Lektion 3', 'Step Four'; #115 'Todgeweiht 4'
  is part B), a volume 1; the subtitle's ' | ' keyword parts go first ('Das Schiff | Wissenschaftlich fundierte …').
  series_num_title652 never promotes a credit line (RE_CREDIT_SUB660A, 3837367487 'Nach einer Figurenwelt von Janosch'). (3) garbled_title660a
  (NEW books, second title stage): '(Band 1-3) - <series again>' tails (#129 'Zwischen Knödel und KTU - deftige Krimis aus der Pfalz: Paula
  Stern ermittelt (Band 1-3) - Paula Stern ermittelt' -> 'Zwischen Knödel und KTU'), '<name>. <series>. Das Hörspiel - Staffel 2, Band 6',
  '<name> - <series> N: <series>: <name> - <more>' (Maze Runner). title_tail660a (title_tail653, NEW-book Audible title): 'X 1: X 1: Y' ->
  'X 1: Y', ': Das Hörbuch zum Film' / 'Das Original-Hörspiel zur TV-Serie' rests, ': Eine Hörbuchserie von X', ' - Das Hörbuch', '.
  Hörspielklassiker', ': The Omnibus Edition' (F580 left 'Royal Blooded 1-3: The'), a bracket of 2+ genre words ('(Historical Regency
  Romance)'). (4)+(5) loose series names (_toks660a: words without articles / edition / radio-play / kind words, possessive 's'):
  own_prefix660a '<series> N - X' / 'N. X' / '#N:' / ', Book N:' with the own number, one word more on either side ('Pride High, Book 1: Red'
  on 'Pride', '… ermittelt 1:' on '… ermittelt Neuausgabe'), '. ' also on the unnumbered series; F649's rest checks, fiction only (F649b),
  not where siblings keep it, never an edition / volume-word rest ('Jubiläumsedition', 'Staffel'); own_bracket660a '(<X> N)' / '(<X> #N)' /
  '(<X>, Bd. N)' - same words + own number ('(Hectors Abenteuer 2)' on Hector, '(Der kleine Rabe Socke - Hörspiele zur TV Serie 3)', nested
  '(Jack Widow: (German Translations) 3)'), one word more ('(Jack Reilly 3)'), the PARENT series with any number ('(Ulldart 9)' on 'Ulldart.
  Zeit des Neuen' #3, '(Wide Land 1)' on 'Wide Land: Season One'), '<genre>-Trilogie, Bd. N' with the own number, or 1-3 words naming no
  series with the own number of a numbered series ('Neid (Opcop-Gruppe 3)' on Europol #3, '(S-Squad 3)'); a bare '(Book 3)' / '(Series 4)'
  stays F654's / a season. Corpus (all 16 splits vs own base runs of 13eaffc, scratchpad b15a): see the batch report. Library: all new rules
  run only for NEW books (recent_ / new_book / new-book subtitle path); libdiff (snapshot + 20261116e) shows only blurb lines the new-book
  subtitle step would now drop ('The second book in the Sunday Times bestselling Drowning Empire series', 'Shortlisted for the Hugo Award …',
  "The sequel to 'The Book of the New Sun'"); tools/lib_check.py unchanged. tests/test_f660a_batch15.py.
  F659 (corpus batch 14, review of 300 never-seen imports review300_g11 / run g11b on the split fresh11, 4 clear errors + ~16 outside the
  sample; plus the user's first run over the 'Non-Fiction Audiobooks' library, 73 books, review scratchpad nf/review_nf.md): (B, NEW books)
  label659: a series label whose NAME differs from the own series only by kind words is the own label - a genre-tag bracket after it
  ('Deepest Dungeon, Book 1 (LitRPG)', RE_TAG_BRACKET659), a leading article / trailing 'Series / Saga / Thriller / Mystery / Novel / Files /
  Case' (key659: 'In Darkness Series, Book 3' on 'In Darkness', 'A DC Ruth Hunter Murder Case Book 2' on '... Murder Files'), the own series
  again in a bracket ('A Jonathan Hunt Thriller, Book 8 (Jonathan Hunt Thriller Series)'), 'Vol N of M', the part after ': ' of the series
  name ('Guardians Book 4' on 'Wrecked: Guardians'); Audible's EMPTY sequence takes the label's number (label_num659, series step F653 block:
  'In Darkness' #3); '<own series> [English label bracket with the own number]' ('Die Allianz [The Alliance, Book 4]'). (C, NEW books)
  title_label659 / folge659 at the END of title_series_tail(new650) - only after every older rule declined: '<X> (<X> N)' when X IS the series
  name ('The Verdant Cage (The Verdant Cage 1)'), ': <label659 label>' / '(<label659 label>)' with title_form (no 'Vol. N', no plain '<series>,
  Book N' - library check: 'Casual Farming: Sowing Season, Book 1', 'Theft of Decks 3: Theft of Decks, Book 3', 'Forge of Destiny: Volume 2',
  'Reborn as a Space Mercenary: ... Vol. 6' stay), a bare ': Book N' with the own number after a 2+ word head that is no series name ('Girl
  out of Time: Book 3'); Audible.de's radio-play sub-series forms ('Bibi Blocksberg, Bibi erzählt, Folge 13: X' on 'Bibi Blocksberg erzählt -
  Kurzhörspiel' #13.1-3, 'Benjamin Blümchen, Benjamin Minis, Folge 1: X', '<head>: X (Folge 8)' with the own number). title_tail653:
  RE_DE_EDITION659 ('... DIE OFFIZIELLE DEUTSCHE AUSGABE – ein NETFLIX-Original', '(Hörbuch)'). (E, NEW books) series_name_fix659: 'The Die
  Allianz' -> 'Die Allianz', a name cut after an article / preposition -> the label's full name ('Die Besessenheit des [Fae's Captive]' +
  'Die Besessenheit des Fee 1' -> 'Die Besessenheit des Fee'), an internal id ('BK_EWUK_000022') -> no series. (D) shop_cut642: RE_BLURB659
  ('Der mitreißende Roman der Musiker Jan Müller (Tocotronic) und Rasmus Engler') and RE_BESTSELLER_TAIL659 ('Eine ... Liebesgeschichte in der
  Provence – der große Sommerbestseller'). (H) kids_xlist659 (audible_result): a children's FICTION shelf as the only fiction ladder next to
  3+ adult non-fiction ladders from 2+ roots (2 were not enough: the horse-school novel 'Septembersturm'; parenting / relationships / education roots do not count: children's books are cross-listed
  there - 'Wenn die Wut brüllt') and no child word in title / subtitle is left out ('Dog Training Book Bundle for Pack Leaders'); comedian
  memoirs: a bare 'Biographies & Memoirs' root next to the stand-up shelf as the only fiction ladder stays (audible_result) and 'Comedy & Humor >
  Biographies & Memoirs' is read as that root (comedy_memoir658: 'Sidesplitter', 'Lucky Loser'). (L) find_author_fixes: a CamelCase pen name
  wins over its flattened case twin ('TheFirstDefier' over 'Thefirstdefier'; 'deGrasse' / 'DeGrasse' unchanged), HONORIFIC659_RE drops 'Dr' /
  'Dr.' in front of a 2+ word name ('Dr. Nadine Burke Harris'; 'Dr. Seuss' stays). NON-FICTION RUN (more conservative, library):
  unconfirmed659: a matched product that names neither an author nor a narrator of the book (none at all: #40 'The World Is on Fire', certainty
  35) only FILLS cover / description / genres, never replaces them; other_rec659: the cover of another recording (runtime > EDITION_FILL_MIN
  off and not same_recording_loose: #45 'What If? 10th Anniversary', Nexus 24 min) only fills an empty cover (the audio-ISBN fallback already
  needed +-2 min); a DIFFERENT ASIN in the ISBN field is kept and goes to the review list as ASIN candidate when the product is unconfirmed
  (#40 'B0F7FJ8XLW' was deleted); folder_lead659: the author order never moves the book's author folder name off first place (#34 Origins);
  publisher_credit: 'The Great Courses' / 'The Teaching Company' are no person (#16, when a real author remains); manage_tags: a tag that is a
  category name of ANY book's ladders goes when it has 2+ words ('Machine Theory & Artificial Intelligence', 'Public Policy'), a one-word one
  ('Animals', 'Linguistics') only with another copied category of the book in the same pass; hc_acceptable: an English title-search hit of a
  matching author whose main title (before ': ') is exactly ours (no ': ' in ours, no '/' bundle after it) scores 0.9 (#53 'Nature's Last
  Dance'; the hand-checked Hardcover batches 49-51 replayed offline: unchanged - German hits like 'So dunkel der Wald: Thriller' would be new,
  left out); 'A Very Short Introduction' (RE_VSI_SUB659) as subtitle of a book without any series -> unnumbered series 'Very Short
  Introductions' (#41, #66; Hardcover's VSI number fills it later), the subtitle stays; publisher_collection659 (VSI, Penguin / Oxford classics,
  or 100+ numbers wide with < 1/10 held) has no gaps in the library report / missing volumes (~740 VSI 'gaps') and is no series for
  series_genre_fill (the corpus gave VSI 'Cosmology' 'Philosophy' from the collection's majority); the subtitle log says
  'the subtitle repeats the title' (#4). Not done: #11 'History' lost (F646 keeps History only under Audible's History root - by design), a sibling
  edition search for #45 (only the cover gate). Library check (snapshot + 20261116e, old vs new code, scratchpad b14/libdiff14.py +
  libchk2.py: audible_result ladders + rebuild_genres on the library products, find_author_fixes, manage_tags, report gaps; tools/lib_check.py):
  library paths 0 title / subtitle / series / author / genre changes; 1 tag ('Women's Fiction' on The Return of the King, old snapshot only);
  conservative only: the other-recording cover gate holds 76 books (70 in 20261116e) whose ASIN's runtime is > 10 min off, the folder-author
  guard keeps Casual Farming 1-3 in folder order; no library book has an unconfirmed product or a second ASIN in the ISBN field with one.
  tests/test_f659_batch14.py.
  F660B (corpus batch 15 part B, reviews review300_g12 / g13 / g14 - 900 never-seen imports, runs g12b / g13b / g14b; series labels,
  series numbers, credits, genres; NEW books unless noted): label660 (new_book_subtitle, after label659 - returns the rest of the subtitle,
  '' = only the own label; names compared by name_eq660: letters only, key659, or the same words with ONE word of 4+ letters differing by a
  1-2 letter ending): a box-set label next to the own RANGE ('Steamborn Box Set Series, Book 3' on 'Steamborn Series' #7-9, 'A Dark Lakes
  Collection, Book 1' on #1-3), the two ': ' parts of the series name swapped ('Carcharodons: Warhammer 40,000'), an alias bracket of the
  series name ('Aufgetaut, Band 4 (Unfrozen)'), two numbers = the own two-number / range sequence ('Die Hebamme von Berlin, Band 3 und 4' on
  #3-4, '... Gute-Nacht-Geschichten 9 & 10', 'Der Muffin-Club 1 & 2' on '1&2'), a typo / plural / punctuation variant + the own number
  ('Laura und die Portugal-Mord 7', 'PERRY RHODAN NEO: Hörbuch-Paket 8', '(D) Hate 2' on 'D(H)ate'), a label bracket with a bracket in the
  name ('Dark Romance (Pain(t) It Black, Book 2)' -> 'Dark Romance'), '<short name>, Staffel S, Episode N' ('H2O, Staffel 3, Episode 26' on
  'H2O - Plötzlich Meerjungfrau!' #26), a kind tagline + 'Buch N' with the own number ('Ein Fantasy-LitRPG-Roman, Buch 6'); a kind sentence
  before the own label goes with it ('Ein Ackerman-Thriller. Die HÜTER-Reihe 1'). A PRE-FILLED subtitle (file tag) that IS Audible's line
  goes when new_book_subtitle drops it whole ('Hanni und Nanni Klassiker 7 (1974)', 'The Women's Murder Club' on 7th Heaven). sub_new647:
  when the TITLE is the own series name, a '<words> N' subtitle sharing no word with it is the real title, no F647 Audible.de label
  ('Freiherr Walewski - Der Letzte seines Stamms' + 'Todgeweiht 4' kept; a volume word + N - 'Lektion 3', 'Book 1' - still goes; the
  title swap is not done here). Series numbers: junk_seq660 (series step F653 block) - Audible's sequence that starts with neither a digit,
  a roman numeral nor a volume word, or is a count ('z', 'default g5roup name', 'Minifälle', "Collector's Box 1", 'Pummeleinhorns Abenteuer
  6', '20 Hörspiele') -> the series stays without number ('Staffel I', 'Box Band 2', '9 & 10' stay); the series step's '<series name> N' scan
  of Audible's title + subtitle takes no number from a subtitle that starts with a count ('Short Stories for Seniors' + '30 Feel-Good True
  Stories ...' -> no #30); F651's bare 'Band N' makes no series from a sentence title (5+ words, 2+ lower-case words of 4+ letters: 'Fünf Freunde jagen den
  rätselhaften Einbrecher' + 'Band 59' keeps its title, no series); vol_title660: '<volume title> Volume <roman>' under a 'Main: Sub' title is
  no no-series label ('Waterloo: The Campaign of 1815' + 'From Elba to Ligny and Quatre Bras Volume I': subtitle kept, no series). Credits
  (ROLE_CREDIT_RE, every book): 'intro', 'foreward', 'dramati[sz]...', 'Regie...' ('— Other Regieassistenz') and a dash glued to the role
  ('Pia Jüngert -Übersetzer'); a NEW book whose ONLY author (here and on Audible) is a role credit keeps the person ('Ada Limon - editor
  introduction', 'Gertrude Bell - translator', 'Sebastian Lockwood - adaptation'; an anthology with several role credits - The Vampire
  Archives - keeps the older rules). Genres (audible_result ladders, every book): kids_adult660 - ONE children's ladder next to 4+ adult
  'Literature & Fiction' ladders and nothing else, no child word -> left out ('Ulysses'; F659's kids_xlist659 reads only non-fiction
  majorities); fic_rescue660 - 2+ and MORE fiction than non-fiction ladders, no audience root, no memoir ladder, and the ladders alone give only
  non-fiction / topic genres -> the fiction ladders + 'Literature & Fiction > Literary Fiction' ('Maja & Natascha' 'Parenting & Families', 'Der kleine Garten am
  Meer', 'Arapaho Revenge' 'History; Americas', 'The Reading List' 'United States' -> 'Literary Fiction'). Not done: the bare 'Biographies & Memoirs' root as
  genre of every non-fiction book (review300_g14 #23 / #50 / #116 / #268) - measured on fresh12-14: 30-33 books per set, incl. 'Laundromat
  Millionaire', 'American Bulk', 'Zero Waste Home', and test_f648 keeps 'Stop Drinking Now: A Practical Guide' without it on purpose (a bare
  root alone is often a cross-listing; the corpus has no summaries to confirm a memoir); a label of a DROPPED second Audible series ('Out of the Box, Book
  3' on Sienna Nealon #13 + Out of the Box #3) - the same shape as F373's 'Shadow of Terra, Book 2' / 'Forgotten Realms: Transitions, Book 2'
  that the tests keep on purpose (the only mention of the sub-series); a translated series name ('Odyssee im Weltraum, 1' on 'Space
  Odyssey'); 'Froschkuss' (1 fiction : 1 non-fiction ladder); the horse-owner guide (2 adult ladders, like F659's 'Septembersturm');
  #99 'Possessing Her' vs the label 'Vampirates, Book 6' (the replay never takes Audible's subtitle for that book - source); German compound
  kind subtitles ('Psychothriller', 'Nordseekrimi') - _KIND642 already matches them, the single-line cut is part A's.
  Library check (snapshot + 20261116e, old vs new code, scratchpad b15b/libdiff15.py: every label / subtitle / series rule on the library
  values and Audible products, role credits, audible_result ladders + rebuild_genres; libchk2.py: author fixes, category tags; tools/lib_check.py):
  0 changes (label660 matches 763 library subtitles, all already dropped by the older rules; no junk sequence in the library).
  tests/test_f660b_batch15.py.
  F661B (corpus batch 16 part B, reviews review300_g15 / g16 / g17 - code dfb2fdb; series labels / numbers, credits, genres; NEW books unless
  noted): (regression) the F660B pre-filled-subtitle drop only for a label / series / edition / kind reason - ad_line661 (abs_series._MARKETING,
  RE_DE_MARKETING, sub_ad644, blurb660a) leaves the file-tag subtitle to sub_new647 ('Thrill' + 'The High Sensation Seeking Highly Sensitive
  Person', 'Max the Miracle Dog' + 'The Heart-warming Tale of a Life-saving Friendship'; both are still cleared by the OLD every-book
  _MARKETING check of the subtitle step ('a marketing line') until part A narrows _MARKETING). label660: Audible's series name compared without
  '(abridged)' / '(N book series)' / '[... order]' (ser_clean661, compare only - F179 keeps '(Abridged)' in the field; strip_series_format drops
  '(N book series)' everywhere: 'Beasts of the Kindred (12 book series)'), English number words after a volume word ('Book Eleven',
  word_num661), '<own series> <1-4 kind words> #N / , Book N' ('Sookie Stackhouse Southern Vampire Mystery #11'; no ':' after the name -
  'Legend of the Five Rings: The Collected Novellas, Volume 2' stays), '<own series name> (<X> #N)' with the own number (not a tagline
  bracket 'A Comedy LitRPG Adventure, Book 3', F573). tagline_series661 (F647 genre-series step): Audible's series name = the subtitle head
  and the subtitle's '(<X> #N)' has the own number -> series X in the title tail's spelling ('The Classic Edition Reimagined Just-for-Kids!'
  #5 -> 'Kid Classics' #5; the title tail must name it - 'Hellbent' keeps 'An Orphan X Novel'). prefix_cut661: a series cut from the title head ('Ladybird Audio Adventures: Explorers' -> 'Explorers') is no
  publisher line - it is written (unnumbered). seq_garbled658: the whole text '<series> N' on a digit-less sequence ('Flüsterwald'
  #'Staffel II' + 'Flüsterwald 6' -> #6); RE_SEQ_FMT653 (every book): '2 (Dramatized Adaptation)'. An unnumbered other-recording series
  that is this product's series name without its bracket ('Star Wars: The High Republic' next to '... (Young Adult)') is no second
  series. Credits: 'abridg...' role word (every book: 'Mitch Horowitz - abridgement and introduction'); anthology_editors (every book):
  when EVERY credit is a role or a placeholder, its editors are the main credits, also with a glued '-edited by' (all_role_editors661 -
  before, co-editors were learned as role names and dropped behind the first); a new book whose every author credit (here and on Audible)
  is a role / placeholder keeps the editors without the role text ('Linda Goler Blount - foreword; Stephanie Y. Evans - editor; ...' ->
  the 3 editors, 'various; James Aquilone - editor' -> Aquilone; without an editor every role credit's person, not next to a placeholder: 'N.N.; X - Übersetzer' stays); 'uncredited' / 'not credited' are author placeholders (removed next to a
  real author), 'unknown' / 'not specified' no narrator (NARR_NONPERSON647; 0 in the library); credit_names656 (every book):
  'Editor C.H. Klotz (38 authors Canaries)' -> 'C.H. Klotz', '... and More....' goes. Genres (audible_result ladders, every book):
  nf_rescue661 - ONE fiction ladder (no Comedy stand-up shelf, no historical / biographical fiction) on a title / subtitle that says 'A /
  My ... Memoir' / autobiography / 'Based on True Events' / 'a true story' and no novel / fiction word, 2+ non-fiction ladders -> left out
  ('Chosen by a Horse: A Memoir', 'A Foster Care Story Based on True Events'; 'Memoirs of a Madman' - Gogol - is no memoir signal); fiction
  ladders that are only format shelves ('Drama & Plays', 'Anthologies & Short Stories', 'World Literature > X', 'Ancient ... > Collections')
  + at most 'Classics', 2+ non-fiction ladders with a how-to / course / philosophy leaf (HOWTO_LEAF661) -> all fiction ladders out
  ('Voiceover Narration', 'Kathleen Turner on Acting', Plato 'Phaedrus', Conversational Chinese / Japanese courses, Augustine's
  'Confessions', 'Meditations'); GENRE_CTX ('Philosophy', 'Greek & Roman') = no genre (was 'Mythology' on Plato / Diogenes / Seneca);
  fic_rescue660 also when the summary calls the book 'a / this <...> thriller' or opens with 'A <...> novel' ('this unparalleled novel' in 'The Guide to James Joyce's Ulysses' is no signal) ('Schreiber's Secret' -> Literary Fiction instead of
  'Politics & Social Sciences') and with 'Genre Fiction > Medical' as the only genre ('Valentinstag', 'Die Ruhe nach dem Sturm', 'The Queen of
  Hearts' -> Literary Fiction); kids_adult660 counts the adult genre-shelf roots (Mystery / Thriller, SF & Fantasy, Romance) too when the
  children's ladder names another kind (Connelly 'Fair Warning' loses 'Children's Audiobooks'; 'Blackmist' "Children's > SF & Fantasy" keeps
  it). Not done: the bare 'Biographies & Memoirs' root on memoirs (no new safe signal - a memoir word is already MEMOIR_TEXT648's), one stray
  Children's ladder on 'Raising Street Smart Kids' (kid word) / 'Ultrarunning for Normal People' (2 adult ladders of one root, like F659's
  'Septembersturm'), 'Women's Murder Club BookShots' (pre-set first series - replay only), B0CP69N457's co-editor Bryan Thomas Schmidt (no role
  on this product; learned as a role name from another product - neutral). Library check (snapshot + 20261116e, old vs new, scratchpad
  b16b/libdiff16.py + libchk2.py): 0 changes. tests/test_f661b_batch16.py (test_f660b_batch15 kids_adult660 case: the extra ladder is a
  non-fiction one now).
  F662B (corpus batch 17 part B, reviews review300_g18 / g19 / g20 - code a4e43b5; matching, series labels / numbers, credits, genres; NEW
  books unless noted): (matching, every book) the ASIN search (replacement and new-book search, search_audible_api) rejected no sibling part:
  B0HJFKHZVH 'New York Alpha (Part 18 - Epilog 2: Silvester)' took B0HJZ5ZVPX '... Silvester Teil 2' (#19, same runtime / cast, title 1.00) -
  part numbers must be the SAME set (an extra 'Teil 2' rejects; one shared number was enough), and series_seq_conflict compares the names also
  without format / edition labels when the plain compare finds no entry (ABS 'New York Alpha (German Edition)' #18 vs Audible 'New York
  Alpha' #19). Names (every book; 0 in the library): unescape662 in credit_names656 ('Mark O&#39;Neill' -> "Mark O'Neill", authors and
  narrators), strip_series_format; find_author_fixes: an HTML-escaped spelling never wins the vote (it was 3:2 behind one Audible author
  record) and becomes the plain one. Narrators (NARR_NONPERSON647): 'Harper Audio' on any publisher (HarperCollins' German imprints
  Dragonfly / Nagel & Kimche / Schneiderbuch / reverie; F651 only knew 'HarperCollins'), 'To Be Confirmed' / 'to be announced' / TBC / TBA.
  Series: no series from a format label (RE_FMT_SERIES662: 'Das Original-Hörspiel zur TV-Serie, Folge 39' -> was series of that name #39);
  no '<name> #N' title series (hash_title651) on a memoir (memoir_hash662: subtitle 'How I Survived ...' / no fiction ladder - 'Jane Doe #9');
  label660: a leading '#' ('#UofJ, Book 2- <tagline> (U of J)' -> the tagline; only this hashtag form - '<series>, Book 1 - Parts 1 and 2'
  stays the older rules' whole drop), '(German)' / '(English)' in the label, an article + kind words around the own name whole or as the
  bracket at the end ('A Legal Thriller (An Edward Mead Legal Thriller, Book 1)' -> the tagline stays, F643), '<own name> (Band N: <rest>)'
  -> the rest, '<name>, Staffel S[,-] Folge N' also with the own number S / none / 'Staffel S - N'; name_eq660 takes one replaced letter in
  one word of a 3+ word name ('DIe Hesen von Starry Hollow 13'); label659 (not in titles): '<name>, #N' / 'Folge N' and a series named
  '<case phrase> <name>' (case_series662: 'Kostas Charitos, Band 16' on 'Ein Fall für Kostas Charitos') -> label_num659 numbers an
  UNNUMBERED Audible series from them (only when Audible sent no sequence: a cleared garbled one - 'Pummeleinhorns Abenteuer 10' + 'Folge
  17' - is a second numbering; N >= 1). staffel_folge662: Nils Noir's 'Staffel S - Folge N' episodes (Audible #season, #episode, none or
  'Staffel 9 - 4') -> unnumbered (the episode restarts each season); range_label662: a range on a single book whose label names one other
  number ('Texas High' #1-3 + 'The Texas High Series: Abi Book 4' -> #4). Genres (audible_result ladders, every book): genre_fix662 after
  nf_rescue661 - (a) a fiction ladder whose leaves give no fiction genre + a novel / romance word in title / subtitle or 'a / this ...
  novel / romance' in the summary (no memoir ladder, no how-to / writing book) -> fiction + 'Romance > Contemporary' (not for a
  '<subject> Romance': 'An Economic Romance' -> Literary Fiction) or Literary Fiction; (b) a True Crime ladder, more non-fiction
  than fiction ladders, no novel / fiction word, no mystery / thriller / cozy / detective word in title / subtitle -> the fiction ladders go;
  a CRIME fiction shelf only with a non-fiction word (RE_TRUE661 / RE_NF662 / 'first-person account' / 'true crime story' - 'The Edge of
  Guilt' is a legal thriller filed under True Crime, 'A Murder of Crows' a cozy mystery); (c) only 'Classics' / 'Genre Fiction > Literary
  Fiction' next to 3+ (twice as many) non-fiction ladders, 2+ History / Politics & Social Sciences, no fiction word -> they go (Mayhew);
  (d) no fiction ladder and the subtitle 'A / An / Ein ... Novel(la) / Roman' (or only that word) -> Literary Fiction only ('A Short
  Christmas Novella'; 'Lives of the Twentieth-Century Novel' is no signal). nf_rescue661 also with RE_NF662 (handbook, 'N-in-1', 'true
  documented', 'the real case', 'true ... stories / adventures') and RE_NFSUB662 ('a / the ... guide to / for' in the SUBTITLE only - 'The
  Hitchhiker's Guide to the Galaxy'); these new signals never drop 'Erotica > Sex Instruction' (a non-fiction shelf) nor act on horror
  'true stories' ('True Scary Camping Horror Stories'); an entity escaped twice ('O&amp;#39;Farrell') is unescaped twice. kids_xlist659: 3+
  adult ladders of ONE root count too ('Buyer Personas' was 'Children's Audiobooks' only). Not done (part A / later): the title heads
  'Nils Noirs Sherlock Holmes, Staffel 8 - Folge 3: <title>' and the nested own bracket '(Nano Magier (DE))' (title rules), the taglines
  left after the label cuts ('A Second Chance Romantic Comedy Sports Romance', 'A Legal Thriller'), 'Sleight of Hand' / 'The Traveling Comfort
  Quilt' (no fiction word in the corpus' short merchandising summaries - the live publisher summary may give one), 'Wiseguy' / 'Kim Philby' /
  'Feine Risse' / 'Fatale Flora' (crime-fiction shelf or as many fiction as non-fiction ladders, no non-fiction word), 'A Caverns and
  Creatures Mini-Adventure Collection, Book 7' (a sub-collection number, not the series'). Library check (snapshot + 20261116e, old vs new,
  scratchpad b17b/libdiff17.py - adds series_seq_conflict / part sets on library title vs product, the new label / number / memoir / format
  helpers - + libchk2.py): 0 changes of final values (titles, subtitles, series, credits, narrators, ladders + rebuild_genres, author
  fixes, tags; only intermediate label660 / label_num659 values differ where older rules already decide). tests/test_f662b_batch17.py.
  F658 (corpus batch 13, review of 300 never-seen imports review300_g10 / run g10b on the split fresh10, 4 clear errors - all German - + ~17
  outside the sample; NEW books only unless noted): (C) title_series_tail(new650): '<own series> <own N>: <rest>' where the rest IS the own
  series name keeps the rest ('Was perfekt war 1: Was perfekt war' -> 'Was perfekt war'; only the bare '<series> N' head - 'X: Volume 1: X'
  keeps its label title, library check); '<own series>, <sub-series>, Folge N: <title>' ('Bibi Blocksberg, Elea Eluanda, Folge 162: ...'),
  a bare 'Folge N: <title>' with the own number, '<own series>: <A/Ein tagline>: Buch N – <title>', and '(N)' = the PART of an own decimal
  number ('Das Reich der Grasländer (1)' on #2.1). radio_split658: Audible.de's split radio-play title (lower-case 'und ' / 'and ' + a 1-4
  word brand subtitle: 'und die singende Schlange' + 'Die drei ???') -> '<brand> <title>', no subtitle, the brand as unnumbered series when
  there is none. kdp_krimi657 also without the caps bracket (two genre tails: 'SYLTKRIMI Hünengrab – Küstenkrimi: Nordseekrimi');
  own_vol_bracket653 also on a NUMBERED own series with the same number ('(Good Grief Series) (Volume 2)' on #2). (D) shop_cut642: a German
  blurb line as the whole subtitle (RE_BLURB658: '[adjectives:] Der (neue) Roman der Autorin / des Autors von »X«', 'Vom Autor von »X«') and
  a German prize line (RE_AWARD_LINE658: 'Longlist Deutscher Buchpreis 2026', 'Nominiert für den Deutschen Jugendliteraturpreis 2019',
  'Ausgezeichnet mit dem ...-Preis 2026'). (B) new_book_subtitle: a year bracket after the own label ('Hanni und Nanni Klassiker 2 (1972)'),
  '<own series> (N)' with N = the whole part of the own decimal number, a nested label bracket ('(Eden Black Archäologie-Thriller (Buch 2))'
  -> the tagline before it stays, F643), '<own series> Mega Collections / Box Set / Bundle ...' (a single 'Collection' needs a qualifier:
  'The Cosmere Collection' on Arcanum Unbounded stays - library check). (E/M) seq_garbled658 / series_fix658: Audible's sequence that is no
  number ('Pummeleinhorns Abenteuer 16', 'Staffel III') -> the number Audible's subtitle label '<series>, Band N' names (a sequence with
  digits must end with it), a pack word without digits ('America Falls Box Set', 'Bundle', 'Collection') -> unnumbered; used in the series
  step (F653 block) and in the new-book label checks, so the label subtitle goes too. vol_word_series658: a series named '<Band> der
  Gesammelten / Sämtlichen Werke' -> '<Author>s Gesammelte Werke' (one author; Karl May, 7 books in the corpus). radio_series658: a book
  without series whose Audible series are only UNNUMBERED radio-play names ('Benjamin Blümchen, Band Hörspiel zur TV-Serie', 'PJ MASKS. Das
  Original Hörspiel zur TV-Serie' - dropped as 'other edition') -> the title '<name>, Folge N: <title>' / the subtitle '<name> N(-M)' names
  series + number. No series anywhere: nosers_title_label658 ('Lydia of Sparrow Creek Book 10 of the Sparrow Creek Saga' -> title + series),
  noseries_label644 '<A ... Mystery Novel> - Book N (<Name>)' -> Name #N (KILLER SECRET); a label series named only 'Box Set' is not made.
  (N, library too) comedy_memoir658 in rebuild_genres: 'Comedy & Humor > Performing Arts' next to a 'Biographies & Memoirs' ladder and no
  other fiction ladder is read as 'Arts & Entertainment > Performing Arts' (comedian memoirs got 'Performing Arts' only; measured first as
  'never fiction': romance / short-story books lost Romance - so scoped). Library check (snapshot + 20261116e, old vs new code, scratchpad
  b13/libdiff13.py incl. rebuild_genres on the library products): 0 changes. tests/test_f658_batch13.py.
  F657 (corpus batch 12, review of 300 never-seen imports review300_g9 / run g9b on the split fresh9, 5 clear errors + 2 F656 regressions
  + outside-sample cases): (H, F656 regressions) nf_majority656 (abs_ratings.audible_result passes Audible's summary, the language and the
  subtitle now) never drops the fiction ladder when (a) the summary calls the book a novel (abs_series.novel_summary657: English 'a / an /
  this (<= 3 words) novel(la)' - 'Spring is a deeply moving novel'; 'Eco's first novel' is about another book; German '-roman' / 'Roman' /
  'Erzählung' / 'Novelle', German books only), (b) the fiction ladder is a 'Genre Fiction > <kind>' novel shelf on a book WITHOUT a subtitle
  whose non-fiction ladders are only topic roots History / Religion & Spirituality / Politics & Social Sciences (novel_shelf657: 'Ein neues
  Blau' 'Belletristik > Saga' + History x2 + Judentum; the reviewer's 'every Belletristik / Literary Fiction / Sagas shelf' was measured: it
  would bring back 'Literary Fiction' on ~30 self-help / memoir books F656 fixed - 'Master the Art of Critical Thinking', 'Hatemonger', 'The
  Eden Express: A Memoir of Insanity'); a BARE root ladder ('Biographies & Memoirs' alone) and the LGBTQ+ catch-all shelf are no non-fiction
  votes. (H, #133 / #139) LGBTQ+ is a THEME root (abs_series.THEME_ROOTS657): 'LGBTQ+ > Biographies & Memoirs / LGBTQ+ Studies / Parenting &
  Families / History' are non-fiction ladders in fiction_ladder646 ('Dating Guide for Gay Men' and Hilton Als' autobiography ended as
  'Parenting & Families' only, memoirs as a bare 'Biographies & Memoirs' - every other non-fiction leaf was a 'topic'); 'LGBTQ+ > Literature
  & Fiction / Romance / Mystery ... / SF & Fantasy' stay fiction; theme_last657 puts the 'LGBTQ+ > Parenting & Families' catch-all ladder
  behind the others (its leaf only fills free places). (C, NEW books) title_series_tail(new650) reads KDP label tails (vol_tail657: 'Vol N'
  without the dot, ' of M' after the own number, 'Book N <Name> Series' -> 'Book N of <Name> Series': 'Their Wicked Secrets: Untouched Vol
  5 of 6', "The Dirty Birds' Book Club: Book 3 The Carrington Series") and the own series without Audible.de's '(German Edition)' ('The
  Lost Squad: Band 3 - Invasion' -> 'Invasion'); kdp_krimi657: '<OWN SERIES IN CAPS> <title>: <genre>krimi (<CAPS GENRE>)' -> the title
  ('SYLTKRIMI Grablicht: Nordseekrimi (KÜSTENKRIMI)' -> 'Grablicht'; all three parts needed); RE_AWARD_TAIL657 in title_tail653: ':
  SHORTLISTED / WINNER / LONGLISTED ... AWARD / PRIZE / BOOK OF THE YEAR [year]' at the end of a title goes. (B, NEW books) own_label656:
  the whole-number part of an own DECIMAL number ('Die Zwerge Saga 1' on #1.2), the full own name + a short extra part with the exact own
  number ('Carl Mørck, Sonderdezernat Q - Band 2', 'Robin Hood 4, Folge 45' - a season number only before ', Folge', 'Dragons - Auf zu
  neuen Ufern 31' on 'Dragons. Das Original-Hörspiel zur Serie' #31, the radio-play tail of a series name is no part of it); 'X: Sub-series,
  Book N' (':') stays (F373). (B/M, books without any series) noseries_label644: 'Book One of the Red Storm Series' / 'Book 5 in the
  Durham Secrets series' name their series + number (before: a bare label) -> the series field; noseries_name657: a bare '<2-6 capitalised
  words> Series' subtitle -> that UNNUMBERED series ('Clean Sweep Cozy Mystery Series'; not a kind / imprint line: 'Cozy Mystery Series',
  'EMP Apocalyptic Fiction Series', 'New Classics Series'). (M, NEW books) seq_named657: Audible's sequence '<N>, <another series of the
  product with number N that contains this series' name>' ('Warhammer 40,000' #'2, Black Legion: Warhammer 40,000') -> that series + N
  ('Black Legion: Warhammer 40,000' #2; the bare leading number would have made three different books 'Warhammer 40,000 #2'); '1, The
  Stolen Heir' on The Folk of the Air stays without a number. (L) a 2-word title in capitals is cased when Audible's subtitle is in
  capitals too (3+ words: 'TWO FACE' + 'RAPE OF CASSANDRA'). Library check (snapshot + 20261116e, old vs new code, scratchpad
  b12/libdiff12.py incl. audible_result ladders + rebuild_genres on the library products of aud_products_20261115 and the new functions):
  0 changes - the library products have only 'LGBTQ+ > Literature & Fiction' ladders and no nf_majority case. tests/test_f657_batch12.py.
  F656 (corpus batch 11, review of 300 never-seen imports review300_g8 / run g8b on the split fresh8, 7 clear errors + 4 outside the
  sample): (B, NEW books) abs_series.own_label656 in new_book_subtitle and on a new book's existing (file-tag) subtitle: the subtitle is only the own label (a) under ANY of Audible's series
  names of the product, also an UNNUMBERED one, or its part after ': ' / ' - ' ('Eifel-Krimi - Ein Fall für Siggi Baumeister 20' on
  'Eifel-Krimi: Ein Fall für Siggi Baumeister' + 'Siggi-Baumeister-Krimi' #20; a numbered series' name only with ITS number), (b) with a
  plural label word and the own RANGE ('LEGO Ninjago - Folgen 241-242' on #241-242; 'Folgen 13, 14, 15' on #5 and 'Ring of Fire, Book 25'
  on #33 stay), (c) '<own series>: <1-6 words>, <own N>' ('Cirque du Freak: The Saga of Darren, 9'), (d) '<imprint> / <own label>' where
  the imprint names an author or ends in Library / Collection / Classics / Edition / Series ('Edgar Rice Burroughs Authorized Library /
  Barsoom Saga 3'). Not on a book in TWO numbered series (F373 library convention: 'Forgotten Realms: The Sellswords, Book 3' on Legend of
  Drizzt + Sellswords stays). (C, NEW books, title loop) dup_head656: the first 2-5 words written twice + ': <rest>' -> the head + the rest
  as the EMPTY subtitle ("The Cross The Cross: God's Way of Salvation"; one word - 'Bora Bora: ...' - never); pipe_title656 in
  title_tail653: a ' | ' keyword title keeps its first segment (3+ words / 8+ letters or 2 words / 12+ letters, not a shelf / age line:
  'Abenteuergeschichten für Kinder ab 5 Jahren | Goldi & Hubi ...' and 'Ancient Time | What Roman ...' stay), a bare 'Vol N' at its end gets
  ', Vol N' ("Truths Behind History's Greatest Myths Vol 1 | 2nd Edition | ..." -> "..., Vol 1"); own_prefix_rest656: '<own series ('&' =
  'and')>: <volume name>: <subtitle>' on a book with ONE series -> the name + the subtitle (4+ words or a genre tagline, no number; an edition
  line is dropped) ("Fortson's Lost Cities & Forgotten Civilizations: Cahokia: The Lost Mound City of North America" -> 'Cahokia', 'The Land
  of Stories: The Wishing Spell: Booktrack Edition' -> 'The Wishing Spell'; 'Star Wars: The High Republic: Seeds of Starlight', '...: Volume
  4', '...: Albion Book 1' stay); nosers_vol_bracket656 (book WITHOUT any series): '(Book N <Name>)' -> series <Name> #N ('The Surprise
  Wedding in Cape May (Book 3 Shipwreck Cove Mystery)'), a bare '(Volume N)' / '(Book N)' on a plain title -> F651's form '<title> N' + series
  ('Seriously Silly Jokes for Kids 3'; ':' / ' - ' / '--' titles stay); series_num_name656: a title that is only the own series' name, volume
  > 1 and Audible's subtitle only 'Book N' with that number -> '<series> N' (F655's choice: 'The Healer's Way 16', 'The Hunter's Code 14' / 16
  instead of the shared_title_number ', Vol. N'; without the label the name is the real title - 'The Magic Faraway Tree' #2 stays). (L) the
  title loop cases a NEW English title that is in capitals only after a cut ('THE FIX IS IN: A Frank Xavier Thriller Novella (...)' -> 'The
  Fix Is In'; caps_title654 now capitalises the last word too); Audible's all-caps subtitle of a new book is cased under a normal title as
  well (3+ words: 'Botched Executions' + '10 Executions That Went Horribly Wrong'). (D) RE_EDITION_TAIL642: '(Unabridged)' / '(Annotated)' /
  '(Illustrated)' / '(Ungekürzt)' at the end of a new book's subtitle. (H, product ladders, abs_ratings.audible_result) abs_series.
  nf_majority656: 3+ DIFFERENT non-fiction ladders from 2+ roots and ONE fiction ladder -> the fiction ladder goes (#83 'The Monk Who Sold
  His Ferrari': 'Poetry' -> Meditation; Personal Success; Stress Management; also 'Erotica > Sex Instruction' on sex-advice books, 'Short
  Stories' / 'Drama' on Herodotus / Nietzsche); the old reading stays for an audience root, a genre shelf (SF & Fantasy, Mystery / Thriller,
  Romance), Historical / Biographical Fiction (F650) and a fiction ladder whose words or a novel / romance / mystery / thriller word the
  title / subtitle names ('True Scary Cryptid Encounter Horror Stories', 'The Dream Haunters: A Metaphysical Mystery of Magick'); 2+ Poetry
  ladders drop ONE genre-shelf ladder (#56 Rumi: no 'Mystery; Private Investigators'). (F/G) credit_names656: a 6+ digit contributor id at
  the end of an author / narrator name goes (Audible's product in _unescape647, ABS names in the narrator loop / a new author step; 'Kim
  Stanley Robinson 84594072'; 'Agent 47' stays), narrator_canonical never picks such a spelling; '<A> & <B> an <X> Production' -> A; B.
  Library check (snapshot + 20261116e, old vs new code, scratchpad b11/libdiff11.py incl. audible_result ladders + rebuild_genres on the
  library products of aud_products_20261115): 0 applied changes - no library product / author / narrator has an id or production credit, no
  library product meets the ladder rules (0 with one fiction + 2+ non-fiction ladders), no caps title changes; own_label656 /
  own_prefix_rest656 / the ' | ' cut fire on library values only in the NEW-book paths (and identity_subtitle: 'Forgotten Realms: The
  Sellswords' stays by the two-series guard). tests/test_f656_batch11.py.
  F655 (corpus batch 10, review of 300 never-seen imports review300_g7 / run g7b on the split fresh7, 7 clear errors + 3 outside the
  sample): (B, #102 title replaced by the tagline) '<series tagline> (<own series> [-,] Serie / Reihe / Series / Saga N)' with the own number
  (abs_series.tag_serlabel655, RE_SERBR655) -> '' in own_label650's bracket path and in new_book_subtitle before the label cut ('Eine
  militärische Zombie-Survival-Thriller-Serie (Die Totengräber - Serie 1)'; also 'Der Selbstmordkönig' #2) - only a head that itself ends in
  Serie / Reihe / Series / Saga (a book tagline 'Ein Yorkshire-Krimi (Die Tom-Raven-Reihe 2)' and 'A LitRPG Adventure (Defiance of the
  Fall, Book 5)' stay, library convention); series_name_title601 never promotes a tagline / kind line (RE_TAGHEAD654, _genre_series651,
  RE_TAGREST655) to the title (library: those subtitles were never _real_subtitle, 0 changes). (K, F654 '(Buch N)' cut) own_num_bracket654:
  when only the own series' name is left, volume 1 keeps the bare name and a later volume gets '<series> N' ('Geist im System (Buch 2)' ->
  'Geist im System 2'; library form: 193 volumes > 1 titled '<series> N' - The Primal Hunter 2, Defiance of the Fall 5, Melody of Mana 4 -
  vs 3 bare ones; 'Vol. N' is the light-novel publishers' own title form) so two volumes never share a title; also '(Teil N)', and the own
  series' name after ' – ' / ': ' before the bracket goes ('Elfenkrone – Die Elfenkrone-Reihe (Teil 1)' -> 'Elfenkrone', 'Aquilon: Der
  Wassermagier (Buch 1)' -> 'Aquilon'; not when the whole head is the series name: 'Absolute Mastery: From Servant to Sovereign (BOOK 1)').
  own_vol_mid655: '<own series> (Volume / Book / Buch N): <genre tagline>' (RE_TAGREST655) -> '<series> N' (#1 bare) + the tagline as the
  EMPTY subtitle ('Ever Dark Academy (Volume 6): An M/M Vampire Romance'). (C) own_bracket651 (e) '(<own series> <one word> <own N>)'
  ('(Kat und Lock ermitteln 2)'); a NEW book's subtitle that only repeats the newly cut title goes ('Agricola: Invader' + 'Invader');
  RE_GENRE_TAIL655 in title_tail653: '. / - [Eine] <genre words>-Serie / -Reihe / Series / Saga' at the end ('Krieg der Clans. LitRPG-Serie',
  11 in the corpus, Magic Dome Books). (D) RE_ED_WORD654 combines any of annotated / illustrated / unabridged / ungekürzt / revised /
  updated / expanded with ',' / 'and' / '&' / 'und' ('(Annotated and illustrated)', '[Updated and Annotated]', 21 in the corpus). (J)
  shop_cut642: RE_PRESS_QUOTE655 a press quote glued to the end of a subtitle (quoted sentence + source in CAPITALS: "... 'Wooldridge is like
  the teacher you wish you'd had' GUARDIAN"; a short quoted name or a subtitle that is only the quote stays). (B/M, #294) _own_label650 (d):
  'Buch N der <rest>' whose rest names the WHOLE own series word by word (punctuation folded: 'Buch 2 Der Trilogie, Apokalypse USA' on
  Audible's "Der Trilogie,Apokalypse USA'" #2); the garbled series name itself stays (source data). (L) caps_title654: a small word after a
  hyphen stays lower case ('Coming-of-Age'); min_words=2 for an all-caps subtitle next to a title the new-book path just cased ('Rage
  Center: Second Wave' + 'The New Strain'). Not done: 'Die Wohlgesinnten (Folge 1): Gratisdownload' (free-sample label, no series, one
  book). Library check (snapshot + 20261116e, old vs new code, scratchpad b10/libdiff10.py): 0 applied changes - own_vol_mid655 /
  own_num_bracket654 fire on library titles only in the NEW-book path ('1% Lifesteal (Volume 3): ...' / '[Traveling] Merchant Crab (Book 2)'
  of the old snapshot), the label rule (d) on 'Book 3 of A Song of Ice and Fire' / 'Book 2 of Glass Kanin' (old snapshot, already removed by
  the loop in 20261116e) only in the new-book / identity subtitle checks. tests/test_f655_batch10.py.
  F654 (corpus batch 9, review of 300 never-seen imports review300_g6 / run g6b on the split fresh6, 9 clear errors + 1 lost title outside
  the sample): (title lost, older F574 path, NEW books) "The New Father: A Dad's Guide to the First Year (New Father Series)" on the
  UNNUMBERED 'New Father' became "A Dad's Guide to the First Year": own_title_series652 also takes the bracket '<series> Series' / 'The
  <series> [Series]' and a head with 'The'; unnum_desc_rest654 (RE_DESC_REST654: the rest is a subtitle shape 'A/An/The [1-2 words] Guide /
  Handbook / Companion / Treasury / Introduction / Primer / Manual / Workbook to/of/for/on ...') sends the title to unnum_prefix_split652 too
  -> '<name>' + '<rest>' as the EMPTY subtitle ('Wings of Fire' + 'A Guide to the Dragon World', 'The Land of Stories' + 'A Treasury of
  Classic Fairy Tales'); every other unnumbered prefix cut stays (F574: 'The Sleeping World: ...', 'Star Wars: ...', 'Guts & Glory: ...').
  (C, NEW-book titles) mojibake654 at the start of title_tail652: UTF-8 read as Latin-1 / cp1252 ('fÃ¼r AnfÃ¤nger', 'Donâ€™t') is decoded
  back when the whole text re-decodes cleanly ('SÃO PAULO' stays); the F652 code-page map no longer fires after 'Ã' / 'Â' (it made
  'AnfÃñnger'); own_num_bracket654: a bare '(Book / Buch / Band N)' at the end with the OWN number goes, also when the series name is
  left ('Die Reise des Wächters (Buch 1)' -> 'Die Reise des Wächters'; title_series_tail's older forms first: 'His Dark Materials: X (Book
  1)'; two such volumes in one library get F597's ', Vol. N' form); title_tail653: RE_ED_WORD654 a bracket of only edition adjectives
  ('(Annotated)', '(Illustrated)', '(Revised and Updated)', also after ' : ' - reverses F642 / F644's keep of '(Annotated)') and
  RE_HOERSPIEL_MID654 the radio-play label bracket in the MIDDLE before ', ' / ': ' / ' - ' ('Die Werkel-Ferkel (Das Original-Hörspiel zur
  TV-Serie), Folge 2' -> 'Die Werkel-Ferkel, Folge 2'); RE_TAGLINE_BR654 (title_tagline647): ': (<2-8 capitalised words + kind noun>)' goes
  to the empty subtitle ('Shifter Wolves of Pleasant Valley: (Paranormal Small Town Shifter Romance)'); caps_title654 (new-book path, after
  Audible's title): an ENGLISH title of 3+ words without any lower-case letter -> title case (acronym list _ACRONYMS654, vowel-less 2-5
  letter words, Roman numerals II-XX, 'U.S.' forms and words with digits stay; small words lower case inside; 'LinkedIn' & co.
  _MIXED654); 1-2 word titles ('CATCH-22', 'META') and German titles never. (B) own_label650: '<head>: <own series> -Serie / Reihe / Series
  N' with the own number (RE_SERTAIL654) -> '' when the head is a genre tagline (RE_TAGHEAD654) or names the series, else the head ('Eine
  militärische Zombie-Survival-Thriller-Serie: Die Totengräber -Serie 4' -> ''). (G / F) narrators: a name with Audible's ';' inside is split
  ('Will Damron; Tim Campbell' next to 'Tim Campbell'), narr_list_fix (i) and real_author_filter drop a repeated name (dedup_names654, first
  place kept); ROLE_CREDIT_RE 'creator' ('Jennifer Beals - creator'); AUTHOR_NO_NAME 'div.' (like 'N.N.': no author when it is the only
  credit); nonperson_credit: '<words> Series / Reihe' without an Audible author page ('Spencer 100 Quotes Series' - only when a real author
  remains; as the only credit it stays). (M) RE_MARKET_EDITION643: Audible's typo '(German Editon)' and an unbracketed ' German Edition' at the
  end of a series name. Not done: 'Lama The Fourteenth Dalai' (no safe general rule for a garbled name order). Library check (snapshot +
  20261116e, old vs new code, scratchpad b9/libdiff9.py): 0 applied changes - the new title rules fire on library titles only in
  NEW-book-only paths ('(Unabridged)' brackets the loop already cuts, His Dark Materials '(Book N)' = the older cut's result, 'Iron Gold''s
  ad subtitle in the new-book subtitle check); Audible's product author list of 'Die unendliche Geschichte' ('Michael Ende' twice) is
  deduplicated (ABS has him once). tests/test_f654_batch9.py.
  F653 (corpus batch 8, review of 300 never-seen imports review300_g5 / run g5b on the split fresh5, 10 clear errors + 1 lost title outside
  the sample): (title lost, older F574 path) 'Raw: Die Komplette Reihe [Raw: The Complete Series]' on the UNNUMBERED 'Raw (German Edition)'
  became 'Die Komplette Reihe': pack_only653 / RE_PACK_ONLY653 (a text that is only a pack word: 'Die komplette Reihe', 'The Complete
  Series', 'Gesamtausgabe', 'Box Set', 'Omnibus', 'Sammelband') is never the rest of own_prefix_title574 (so F582 neither) nor of
  unnum_prefix_split652 - the title keeps the name. (B, NEW books) new_book_subtitle: a ' | ' line whose uncut form failed only on an ad
  word (_MARKETING) of a dropped part keeps its first part when that part passes alone and is no kind line, genre-only line, word chain
  ('Überall. Unsichtbar. Tödlich'), pitch ('...!', 'Endlich: ...') or < 3 letters ('Zeilen aus Sturm und Stille | Der #1 New York
  Times-Bestseller auf Deutsch' -> the first part; 'Roman nach einer wahren Geschichte | ...' stays dropped; a '. Kriminalroman' after the
  last sentence goes); on an
  'English'-tagged book a 6+-word subtitle in another language stays when the title has no English word ('Mente Inquebrantable' / 'El
  método estoico ...'; 'La révolte' on Mockingjay still goes); sub_junk653: the START of Audible's own UNNUMBERED series name before ' - '
  / ': ' ('Compact SilverLine' on 'Compact SilverLine - Französisch'), '<author> Classics', a short '... Hörbuchedition' line; the log
  line no longer calls every drop 'a series label'. _MARKETING (every book): 'groundbreaking' only as the line's opening word ('... a
  Groundbreaking History' stays). _NUMLBL650: 'Buch / Band N einer ...' ('Buch 4 einer magischen Progression-Fantasy-Serie' with the own
  number). seq_fmt653: a format word after Audible's series number ('2, Dramatized Adaptation', GraphicAudio) is the number - aud_part,
  new_book_subtitle's folder series and the NEW book's series field ('Generations #2'). (C, NEW books, title_edition_cut639 ->
  title_tail653) an edition bracket of only edition words of any length ('(The Original Unabridged and Complete Edition)'), an audio-line
  tail after '.' / ':' ('. Hörbuchklassiker'), a trailing bracket that repeats the part before ': ' exactly and no digit goes (the volume
  name after ':' stays: 'Fortson's Signs ...: The All Seeing Eye'; only a '... Legends' brand goes with it: 'Rogue Squadron: Star Wars Legends
  (Rogue Squadron)' -> 'Rogue Squadron'), the library-sort article at the end of a 2+-word title without another comma
  ('Black Water, The' -> 'The Black Water', 'Der/Die/Das' too); own_vol_bracket653: '(<own UNNUMBERED series>) (Volume N)' at the end ->
  both brackets go (F651 (d) takes the series bracket), N fills the series number, the name before ':' stays (keep652: 'Dreamstate: A
  Conspiracy Theory', The Dreamstate Trilogy #2). (F) AUTHOR_NO_NAME 'not specified' (next to it the publisher's own name goes too:
  'not specified; Collins' on Collins -> no author); ROLE_CREDIT_RE 'Einführung' and 'from' between two
  roles ('- adaptation from translation'); real_author_filter, after the nonperson pass: brand_credit653 (BRAND_CREDIT653 'Who HQ',
  'Audible Sleep', 'Disney Press', 'Mumble Media'; '<X> Studios') goes only when a credit that is no brand remains. (M) strip_series_format: a bare '(German)' at the end ('A
  Study in Drowning (German)'). Library check (snapshot + 20261116e, old vs new code, scratchpad b8/libdiff8.py incl. Audible's product
  authors / subtitles / titles): 0 changes (one new-book-only subtitle value differs on a library book that already has its subtitle).
  Not done: genre-tagline / SEO subtitles (style nits), franchise lines without a series. tests/test_f653_batch8.py.
  F652 (corpus batch 7, review of 300 never-seen imports review300_g4 / run g4b on the split fresh4, 10 clear errors + the F651 regression
  'Leadership Alchemy'): (regression, NEW books) an UNNUMBERED own series named in Audible's title bracket ('Leadership Alchemy: Essential
  Truths ... (The Leadership Alchemy Series)' by Leadership Alchemy Publishing): own_title_series652 keeps that series (no F643 publisher line
  - the title starts with its name and closes with it) and unnum_prefix_split652 keeps the name: no F574 / F582 prefix cut, '<name>' +
  '<rest>' as the EMPTY subtitle (the whole title stays when a subtitle exists). (C, NEW books) series_num_title652: the title is exactly
  the own series + the own number ('Warhammer 40.000: Sabbat Worlds Crusade 1', 'Michael Vey 7', 'The 39 Clues, Book 7') and the subtitle
  is a volume name -> the name is the title, the subtitle goes; fiction ladders only (F649), not where the series' library volumes keep
  the bare label (label_title_siblings, SAO), not the light-novel 'Vol. N' form (F560: Overlord, Ishura), not a subtitle with an article,
  digit, 2+ commas, kind / pack word. title_tail652 (end of title_shop_cut644): DOS code-page letters between letters ('Folkl¢rico' ->
  'Folklórico'; ¡ ¢ £ ¤ = í ó ú ñ), a ':' at the end ('Seeing The Unseen Realm:'), a ' - <1-4 capitalised words that all stand in the
  title>' tail ('Bunny McGarrys letzte Runde - Bunny McGarry'). RE_TAGLINE647: 'Suspense', a comma between the tagline words and the
  article-less '<words> Cozy Mystery / Romantic Suspense' ('Chocolate Crinkle Cookie Murder: Paranormal Cozy Mystery'). (B) own_label650:
  'Band N der <adjective> <genre compound> [mit ...]' with the own number (_genre_line652: 'Band 3 der epischen Drachen-Romantasy mit
  magischem Academy-Setting'); shop_cut642: a bare pack count before ' | ' ('7 Books', '2 in 1 Buch') is no subtitle. _MARKETING (every
  book; library check 0): 'winner' not in the possessive ("Build Your Winner's Circle ..."), 'Netflix' only as a screen note ('Netflix-Original',
  'Netflix series / film / Verfilmung', 'on / now / auf / bei Netflix'; 'Warum Netflix so erfolgreich ist' stays). en_bracket652 (via
  en_bracket642 on a NON-German book): the English translation in square brackets after a title in another language ('Danza!: ... El
  Ballet Folklórico de México [Dance!: ... the Folkloric Ballet of Mexico]': 2+ Spanish / French / German function words before it, none
  in it, a capitalised name in both, no new number). (F) ROLE_CREDIT_RE also reads the role in
  brackets at the end ('Zoe Heller (Foreword By)'; 'Lintao (LT) Lu' stays) and mixed-case degrees after it ('- introduction MEd LPC');
  AUTHOR_PLACEHOLDER: a bare role word ('translator', 'editor', 'illustrator'); nonperson_credit: the publisher's audio label ('Crystal
  Lake Audio' on Crystal Lake Publishing, like narr_label651); NEW books: EXACTLY the name of an UNNUMBERED Audible series of the product
  (3+ words) also WITH an author page ('Matt & Tom Oldfield; Ultimate Football Heroes') - only when a real author remains. Library check
  (snapshot + 20261116e, old vs new code, scratchpad b7/libdiff7.py incl. Audible's product authors / subtitles / titles): 0 changes; the
  new-book-only rules match only library books of series that keep the label form (SAO, Jake's Magical Market: label_title_siblings).
  Not done: the genre_series / rebuild_genres 'Classics' replacement (#215 / #245: rebuild_genres itself puts Classics in place of the
  non-fiction leaf - the book step does the same for a real pre-2000 year; changing it moves every library classic), '[gekürzt]' /
  '(gekürzt)' in series names (F179 keeps the abridged edition in the series name), publisher lines
  ('Pixi Hören', '(Quick Start Your Business)', ': An AFK Book', '(Rhymeworks)': list items). tests/test_f652_batch7.py.
  F651 (corpus batch 6, review of 300 never-seen imports review300_g3 / run g3b on the split fresh3, 20 clear errors): (C, NEW books, title
  loop, own_bracket651 before title_series_tail) the own series in a title bracket of another form: the own label with the own number in a
  MIDDLE bracket + ': <rest>' ('Loremeister (Aufstieg eines Straßendiebs Buch 1): Eine Progression-Fantasy Abenteuer Serie' -> 'Loremeister';
  a series / keyword tagline rest goes, another rest stays after ': '), a bracket at the end that starts with the own series' full name +
  ': ' / ' - ' ('Pages of Dust: The Complete Tales of Terror (Pages of Dust: The Nightmare Collection)' -> the own prefix goes too unless
  series_prefix_siblings649), '(<other name> Book N)' with the OWN number after '<own series>: ' ('The Witches of Scotland Romance Series:
  The Enchanted Cup (The Gathering of the Seven Book 9)'; F574 then cuts the prefix) and '(<own series> [Series])' on a series WITHOUT a
  number. own_label_split650 also takes '<own series> (5 in 1): <ad copy>' (the pack bracket stays in the title) and drops a rest Audible cut
  off ('... Deep ... Night'). title_shop_cut644 (new-book title): an imprint tail after a full stop ('Blutgeboren. Warhammer Chronicles': 1-3
  capitalised words + Chronicles / Classics / Collection / Library / Reihe / Serie / Series / Edition; not after an abbreviation) and an
  umbrella prefix '<Name>, a <words> series: ' ('Once Upon a Contract, a spicy fairytale series: Prince of the Deep'). voltag651 (via
  title_tagline647, new books): '<own series> Vol. N - <genre line>' (no article, ends in Stories / Tales / Romance ...; not 'Light Novel')
  -> the label title + the line in the EMPTY subtitle. A book WITHOUT any series: the whole title '<Name> #N' (hash_title651) and a bare
  'Book N' / 'Volume N' subtitle (bare_volume651; the subtitle goes) fill the series ('Strategist from Nowhere' #1, 'Terror Time' #2) and
  the title takes the label-title form '<Name> N' (the bare name makes the series 'named like the book' - series_cleanup removes it; it sees the new title via _title_item651; an
  all-caps or digit title only loses the subtitle). title_series_tail(new650): the ': <own series>' tail stays after a pack-word head ('EMP
  Survival Box Set: Seven Cows, Ugly and Gaunt'). (B, NEW-book subtitles) shop_cut642: a part written twice ('Ein Fall für Hercule Poirot -
  Ein Fall für Hercule Poirot') is one, after a shop cut a part that stops on a function word ('... Romantasy von') or starts a dropped part
  goes; own_label650: the own label with one word misspelt by one letter and the own number ("Anne Rule's Crime Files, #2" on "Ann Rule's
  Crime Files" #2, _typo651) and 'Band N der <adjective> <genre>-Serie' with the own number and no name (_genre_series651: 'Band 1 der
  erfolgreichen LitRPG-Fantasy-Serie'; 'Band 1 der Harry-Potter-Serie' stays); no series anywhere: 'A <Brand> Title' (RE_NOSER_TITLE651,
  'A FranklinCovey Title'). (F, new books) nonperson_credit(noasin): EXACTLY the own series name (2+ words) credited without an Audible
  author page ('Erin Hunter; Warrior Cats', 'Dark Maine', 'Unser Sandmännchen'); the role-credit step drops such F645 non-person credits
  too (it ran first and blocked the F645 removal: 'The Staff of The Intercept'). (G) narr_label651 (narr_list_fix (h) + Audible's list,
  lib_ok_): the publisher's audio label as narrator ('Harper Audio' on HarperCollins, 'Airman Audio') names nobody - dropped like
  'uncredited', also when it is the only one; narr_role650 strips a 'featuring-' prefix. (H) nf_publisher651 (audible_result, every
  book): a publisher that names itself non-fiction ('argon Sachhörbuch' / Sachbuch / Nonfiction) - its SINGLE fiction ladder on a genre
  shelf (SF & Fantasy, Mystery & Thriller, Romance) next to a non-fiction ladder is a cross-listing ('Alien Earths': Science Fiction ->
  Science). Library check (snapshot + 20261116e, old vs new code, scratchpad b6/libdiff.py + gharness.py): genres 0 / 3619; titles,
  series, authors, narrators 0; the new-book-only subtitle rules match 2 library subtitles ('Memoir by Lady Trent, Book 2', 'Book of the
  Ancestor, Book 3') that new_book_subtitle already clears. Not done: publisher lines / brackets without a number (#97 'New Studies in
  Archaeology', #130 'Uni-Auditorium', #213 / #220 '(Deutsche Soldaten-Biografien)': no safe shape), the 'Literary Fiction' last resort on
  a non-fiction classic (#78 Sun Tzu: Audible's data has no safe signal - leaving out the 'Classics' leaf cost 8 fiction classics their
  only genre in fresh3). tests/test_f651_batch6.py.
  F650 (corpus batch 5, review of 300 never-seen imports review300_g2 / run g2b on the split fresh2, 29 clear errors): (B, own series)
  abs_series.own_label650 (via sub_new647: Audible's and the file tag's subtitle of a NEW book) also reads the own label with the own number
  INSIDE the name ('Perry Rhodan Silber Edition 26. Der 5. Zyklus. Die Meister der Insel' on '... Edition. Der 5. Zyklus. Die Meister der
  Insel' #26), a spaced range ('Perry Rhodan, Band 2960 - 2969'; NOT on a pack title - F80 keeps 'Wunderfrauen-Trilogie, Band 1 - 3' on
  'Die Wunderfrauen - Hörbuch-Bundle' like the library's Arch Magus packs), a kind word after it ('Die Origin-Trilogie Band 3. Roman'),
  'Band N der ... Reihe um <own name's last word>' ('... Krimi-Reihe um Kommissar Oppenheimer' on 'Ein Fall für Kommissar Oppenheimer' #9)
  and such a label in a bracket at the end ('Epic LitRPG Boxset (Die Welt aufleveln Boxset 1)': with a pack line before it all goes).
  (B, NEW books without any series) noseries_label644 -> _noser650: '<Name> N' alone (Audible.de's series slot, also with its English
  '[... N]'; 1-6 words, N 1-99, no age / measure word before N: 'Erotische Kurzgeschichten ab 18', 'After 50', 'Formula 1', 'Staffel 1'),
  '<Name> #N' (2+ words, not 'Bestseller #1') - both fill the empty series field - and ' - <Name> Serie' at the end of a real subtitle (only
  the line goes). desc_series650: a label 'name' that only describes the series ('Viktorianische Mystery-Krimireihe', 'Cozy Mystery
  Series') fills nothing. (C) titles: rest_not_name650 guards the own-series cuts in FRONT (title_series_tail's front patterns,
  own_num_prefix649): more than 12 words, a comma list, 'Aus der Welt von / from the world of', LitRPG / GameLit / Isekai / progression
  fantasy -> no cut; own_label_split650 then keeps '<series> <N>' as the title and moves the rest to the EMPTY subtitle ('Manifesting Money
  Hypnosis 4' + the ad copy, 'Zoe & Glico 1' + 'Aus der Welt von ...'). The F647 tagline move also runs when Audible's subtitle is only a
  label the new-book path drops ('Spark the Flames: A Romantasy' + 'Secret of the Syphon, Book 1'; Romantasy is a kind word now), and takes
  an article-less KDP tagline followed by the own series in brackets ('No Hard Contact: MM Rugby Sports Romance (Pacific Rugby Hearts)').
  title_series_tail(new650=recent_), NEW books only (library 5 titles would change, e.g. 'Homeland: Legend of Drizzt', 'Shifting Tides:
  Painting the Mists' - not applied): the own series' FULL name as a ': ' tail of 3+ words ("Prime Shot: Patricia Fisher: Ship's
  Detective"; not when the head is the series' bracket alias: 'Captured in Marriage: Gebunden an den Fae [Captured in Marriage]') and in
  a bracket without number at the end. title_shop_cut644: '. Eine <words> Serie / Reihe', '. Nach einer Idee von <name>' (' - Auris' of
  #155 stays: no rule knows a parent series), 'Revised Edition' after '? ' too. (E) strip_series_format: 'ARCHIVED / DELETED / DUPLICATE /
  DO NOT USE' in front, '®' / '™' before ':' leaves no space. (F) nonperson_credit: a degree alone ('MA', 'PhD', 'M.D.') is no author (only
  when a real author remains). (G) narrators: narr_role650 strips '-Contributor' / '(introduction)' / '(foreword)' (Audible's list and, with
  lib_ok_, the book's list); NARR_NONPERSON647 += 'div.' / 'Diverse' / 'Verschiedene' (+ ' Sprecher'); narrator_canonical never picks a
  spelling with words glued together ('GillMills' of 'Gill Mills'; letters-only parts of 3+: 'J.R.R.', 'DeVito', 'Zettelmeier-Jürga' stay
  a matter of the count). (H) memoir_majority650 (_rebuild_genres_core): 2+ Biographies & Memoirs ladders + ONE fiction ladder on a genre
  shelf (not Literature & Fiction - 'Becoming Benedict Arnold' is a novel - and not an audience root) -> the fiction ladder is a
  cross-listing ('Aschennutte': Thriller -> Biographies & Memoirs ...); keep_dropped_genre643's last resort: a 'Literature & Fiction'
  ladder that gave nothing else gives 'Literary Fiction' (#134 'Belletristik > Freundschaft', 'Literature & Fiction > Classics' with
  Classics dropped on purpose; not 'Genre Fiction > Urban', F423). Library check (snapshot +
  20261116e, old vs new code per rule, scratchpad b5/libdiff.py + gharness.py): 0 changes in every rule the library runs (genres 0 / 3619,
  titles, series names, authors, narrators); the new-book-only subtitle rule would match 61 library subtitles - all 61 get the same result
  from clean_series_label_subtitle (the library rule) - and the new-book title tails 5 titles (above). Not done: #36 / #239 bare
  brackets / lines without a number, #19 / #220 / #240 keyword brackets, #80 Part number, #89 '<series>: <name> Book N: <tail>'.
  tests/test_f650_batch5.py.
  F649 (corpus batch 4, review of 300 never-seen imports review300_f1 / run f2 on the split fresh1, 27 clear errors; all categories): (B, NEW
  books without any series) abs_series.noseries_label644 also takes 'Untouched Vol 4 of 6', 'Book 12 of the Nicholas Cruwys Naval Series'
  (RE_NOSER_OF649), 'A Beauregard the Monster Hunter Collection' (RE_NOSER_A649: article + 2+ capitalised words + Collection / Series, no
  'of' phrase - 'A History of the World Series' - and no genre tagline - 'A Historical Regency Romance Collection' stays, F644), a
  series pitch after a dash ('Global Basics 101 – Deine Serie für modernes Wissen') and a label bracket at the END of a real subtitle ('... (HBR
  20-Minute Manager Series)', '... (The Art & Business of Writing, Book 2)': only the bracket goes); a numbered label fills the empty series
  field as F644 did. Own series (sub_new647 -> own_part_label649): '<FULL own
  name> - <part name> <own N>' ('Die Krosann-Saga - Lehrjahre 1' - reverses F647's keep of that form) and '<own name or its part before ' - '>
  Sammelband / Box Set / Bundle N' on a book whose own number is a range. tagline_label567: the FULL own name inside a short 'A ... Series'
  tagline with the own number ('A DC Smith Investigation Series, Book 1' kept the label after ', Book 1' was cut). Not done: a bare name
  ('Windsong Ridge Brides') or an unmarked bracket ('(Mental Performance)') - corpus survey: 346 such brackets, most no series. (C) titles:
  paren_series640 takes the indefinite article ('(Ein Harry-Hole-Krimi 5)'), the own name's part before ' - ' and Audible.de's sub-numbers
  ('(Bibi Blocksberg erzählt 5)' on #5.1-3); own_num_prefix649 '<own series> <own N>: <name>' for every series name ('The Agency 2: The
  Body at the Tower'; '#N' / Book / Band; a franchise in front only when another own series starts with it: 'Star Wars: Jedi Quest #1: ...'
  + 'Star Wars: Legends'), not 'Vol. N: <name>' (light-novel form, F560), not a kind word / tagline / 'Part N' as the rest, and not where a
  library volume of the series carries the series name in front (series_prefix_siblings649: one title form per series); NEW books:
  title_shop_cut644 cuts a caps kind prefix ('NORDSEEKRIMI – '; not before 'Band 1–5'), ' | <X> Series' tails and a translator credit
  (': Translated by Julie Rose'); title_tagline647 also takes comedy / romcom / variation ('A Regency Romantic Comedy of Pride and
  Prejudice', 'A Pride and Prejudice Variation'); title_series_bracket649: a series bracket at the end of a no-series title ('(The Sleep
  Learning System)', '(The Biblical Roots Library)', "(Old Man's Adventure Book 2)" + series fill; packs / '2-in-1' and titles with an own
  volume number stay). (D) RE_KIDS_AGE_EN649: 'Soccer Books For Kids 8-12', 'For Ages 8-12' (a shelf word needed: 'Fun Facts for Kids 8-12'
  stays). (E) series_cleanup: a name written twice (doubled_name649) -> Audible's other series with the same number ('Food Heroes' #4),
  else the name once. (F) nonperson_credit: '... Press / Publishing / Publications / Publishers' and 'The Team at X' / '(The) Editors of X'
  / 'The Staff of X' (a co-author named 'X Press' would go too - none in library or corpus). (H) NF_SHELF648 += Essays, 'Memoirs, Diaries &
  Correspondence' (Zweig's memoir gets Biographies & Memoirs; essay books keep their non-fiction leaves). (6, data only) hc_cache_entry
  stores Hardcover's top-15 genre votes as 'gva' ([[name, count]]) on every fetch, kept on a vote-less answer for the same id - nothing
  reads it (for a later 'Hardcover must support single cross-listing genres' measurement). Not done: #87 cross-listing (F648's reason).
  tests/test_f649_batch4.py.
  F648 (corpus test 2026-12-11 batch 3, genres - reviews review300_h2 / _t4 cat. H + nits N): (1) a bare one-level NON-fiction main root
  ('History', 'Biographies & Memoirs', NF_MAIN646) joins the ladders of a book without fiction ladders only when the book confirms it
  (abs_series.bare_nf_main648: another ladder names History / Historical resp. a Biographies / Memoirs node, or - B&M only - the title /
  subtitle says memoir / autobiography / Erinnerungen / Tagebuch, MEMOIR_TEXT648): h2 #295 'A Brief History of Leather' 'Computers &
  Technology; History & Culture' -> 'History'. Unconfirmed bare roots are cross-listings as often as not (bare History on 'Talking to
  Strangers', bare B&M on self-help) and stay out. (2) fiction_ladder646: 'Literature & Fiction > Literary History & Criticism' (NF_SHELF648)
  and the audience roots' own non-fiction shelves (AUDIENCE_NF648: Biographies, Science & Technology, Geography & Cultures, Religions, Teen's
  History & Culture / Politics, Society & Current Events / Health, Lifestyle & Relationships / Religion & Spirituality) are no fiction
  ladders - as fiction they made every other non-fiction leaf a 'topic' (books ended with root names: 'Politics & Social Sciences; Social
  Sciences'). (3) "Children's Audiobooks > History > Asia" / '> Biographies > X' make History / Biographies & Memoirs the main genre of a
  non-fiction book (like F646's roots; h2 #119). (4) names: 'Biographies' (Islam / Teen / Children's / Biografien leaf) = 'Biographies &
  Memoirs' (h2 #99, #195; single_step_genre keeps 'Comedy & Humor > Biographies & Memoirs' as before - Humorous stays), 'Australia &
  Oceania' = 'Australia, New Zealand & Oceania' (h2 #216). (5) Westerns: Audible.de has no Western shelf for novels - genre_hints adds
  'Westerns' when the title / subtitle / series names say it (WESTERN_TEXT648: 'G. F. Unger Western 3', 'A Classic Western Adventure',
  'Western-Klassiker'; never 'Western Front / World / Europe / Shore / New York') on a book with a fiction ladder (h2 #237; Unger's
  Thriller / Historical Fiction ladders stay - source). NOT done - single cross-listing noise (H: Historical Fiction on a contemporary
  romance, Investing on The Toyota Way, Law on a gardening book ...): precision study on the whole corpus (both splits, 30,000 books),
  176 hand-labelled drops over 5 candidate rules - none near 95 %: category_ladders are sorted by category ID (96 %), the order says
  nothing; thesaurus_subject_keywords are internal flags (la_confidential, AI_edition_inclusion, tandem) on 39 %; fiction ladder alone
  on a non-fiction book ~55 %, minority non-fiction root ~30 % (with title/summary word support ~20 %), minority fiction root ~15 %,
  'Historical Fiction' vs a Contemporary ladder ~30 %, 'Biographical Fiction' on a biography ~70 % - Audible's cross-listings are mostly
  right (essays, letters, novels about real people). A second source (Hardcover votes) would be needed. Also not done: 'Education &
  Learning > Education' next to a personal-development ladder (121 corpus books, ~96 % noise - not clearly safe), Short Stories on box
  sets, thin YA 'Krimis & Thriller'. Corpus runs b3g_tr / b3g_ho vs b2m / h2: 341 + 202 books with other genres, no other field, no
  new finding (+Biographies & Memoirs 302, +History 132, -Biographies 90, -Historical 73, root names out). Library check (snapshots 11-03 + 11-16 with stored products): 0 genre changes; no library title says
  Western. tests/test_f648_batch3_genres.py.
  F646 [release-year Classics exception switched OFF before deploy: live check found 61 modern library books under Audible's Literature & Fiction > Classics (Circe, Foundryside, LitRPG) - classics_modern646 = Hardcover year when known, else F87 as before] (corpus test 2026-12-11 batch 2, genres - review of 300 imports of run t4): (1) F87 Classics cutoff by the FIRST-PUBLICATION year
  only (user decision): abs_series.classics_modern646(year, Audible release, Hardcover year) - a year that only repeats the recording's
  release keeps Audible's Classics (Tolstoy's Resurrection 2026 recording was 'Thriller; Psychological'); Hardcover's first release decides
  when known; no Audible release -> the year as before. All 5 call sites (book step x2, F451, Hardcover hint path, series task via ctx
  'classics_years646' = abs_ratings.classics_years646(): SOURCE_STATE aud.release + HC_CACHE year). (2) a bare main-genre root ('Romance',
  'Liebesromane') stays next to another FICTION ladder (was: only when nothing else - romances ended as 'Satire' / 'Sports'); a bare umbrella
  root ('Comedy & Humor') not. (3) non-fiction: History and Biographies & Memoirs are the main genre of a non-fiction book filed there
  (NF_MAIN646; 'Asia; Europe' -> 'History; Asia; Europe'); 'History' is no '-' name any more but only a genre where a ladder's first real
  node is History (history_ok646: rebuild drops an old one, genre cleanup / series fill / Hardcover fill never add it elsewhere); a vague
  non-fiction leaf takes its parent (VAGUE_LEAF646: 'Philosophy > Eastern' = Philosophy, 'Economics > Theory', 'United States > State &
  Local', 'History > World', 'Christianity > History' = Christianity; a '&' shelf parent = none); an audience root over a non-fiction shelf is
  no fiction ladder (fiction_ladder646: the football book kept only 'Young Adult'). (4) names: '<origin> literature' is no genre
  (ORIGIN_LIT646 in canonical_genre - 'Polish literature' came via the series fill; Classic / Juvenile / Erotic / Children's stay), GENRE_CTX
  Erotica > Romantic = Romance, Audible's Erotica root is a main genre, 'Drama & Plays' -> Drama, 'Mash-Ups' '-'. Not changed: single
  cross-listings (Law on a gardening book, Romance > Historical on a Viking novel) - no general rule without losing real genres; bare
  Fantasy next to 2+ SF ladders (user rule 2026-11-16; Hardcover arbitrates live). tests/test_f646_batch2_genres.py.
  F644 (corpus batch 2, manual review of 300 replayed imports, review300_t4.md cat. A-E): (A) file-tag subtitle guard: no code change
  live - embed_clears_subtitle already clears a wrong subtitle when the book is embedded in that run (EMBED_NEW_BOOKS; live test
  2026-12-06: ABS's embed drops the tag of an EMPTY field, the rescan keeps the subtitle empty); the corpus replay had the switch off, so
  every such subtitle stayed. EMBED_SIM=true (corpus_run.sh default, only with REPLAY_DIR) lets the replay decide like a live quick run
  (embed_why_not; nothing embedded). A book whose embed waits (open review entry) or misses the 24 h window keeps the old guard. (B) NEW
  books, only when the book has NO series (folder / ABS / Audible): a series / imprint label as subtitle goes (abs_series.noseries_label644:
  'Joyce McPherson Biographies', 'Made for Success Collection', 'The Neville Collection, Book 2'; the rest after '<label>: ' stays - 'The
  Pack Series Book Five Part II: The Trafficking Ring' -> 'The Trafficking Ring'); a numbered label fills the empty series field ('The
  Neville Collection' #2, 'Hard Case Crime' #65; not for a 'Part' split). other_labels644: a subtitle of only series labels where one
  carries the own number -> '' (The Reversal 'Harry Bosch, Book 16 (Mickey Haller, Book 3)' on A Lincoln Lawyer Novel #3; one label alone
  keeps F373). (C) new-book title (title_edition_cut639 -> title_shop_cut644): '. (Das Original-)Hörspiel zur/zum ...' tails, imprint
  brackets ('(Scholastic Gold)', '(Penguin Classics)'), ' - Second Edition (Nov 2024)' / ', 2nd Edition', ' | <web shop> (<sku>)', a
  dangling ' -', a KDP ad line after ': ' (title_ad644: 'An absolutely addictive FBI thriller with a jaw-dropping twist'); a retelling
  tagline after ': ' goes to the EMPTY subtitle (RE_RETELLING644, F579's way). title_series_tail (library + new; library check: 0 titles):
  '<own series> (Band N) - X', '<own series>, Folge/Teil N: X' (rest capitalised - 'Benjamin Blümchen, Folge 160: als Höhlenforscher'
  stays; '&' = 'und'), '<title> (N)' with the own number. own_prefix_title574 keeps a title whose rest is only the kind of book ('Ein
  Wochenendtrip: Kurzroman'). (D) shop_cut642 (new books): sub_ad644 whole-line ad copy (article + unputdownable / addictive / twisty /
  must-read / 'perfect for fans' ...; 'gripping' / 'thrilling' only with a genre noun - 'A Gripping Account of ...', 'The Thrilling Story
  of ...' stay), box-set counts ('Four-Book Series', '25 Book Box Set'; "X's Early Cases (Box Set)" -> the name), fan pitches, Audible.de
  age lines ('Für Kinder ab 5 Jahren', '... Hörbuch für Kinder ab 10 Jahren'); edition tails after ' / ' and 'Fully Revised and Updated
  Edition'. (E) strip_series_format: '®' / '™', an open range ('Bibi und Tina 101-'), ' - Reihe'; tidy_series_entries also drops Audible.de's
  English translation in [..] from a German book's series name (series_name_lang644; '[publication order]' stays). '(gekürzt)' /
  '(Abridged)' stay (F179). Hardcover's series fill skips '<own title> Collection/Series/...' (own_title_series644, The Kite Runner).
  Not done: ALL-CAPS titles (acronyms / German noun case not provable), 'Spice up the holidays ...' (imperative ad, no general form).
  F647 (corpus batch 3, manual review of 300 holdout imports run h2, review300_h2.md cat. B-G, M, O): (O) audible_result reads Audible's
  title / subtitle / author / narrator / series / publisher names HTML-unescaped (_unescape647: '&quot;Mush&quot;', 'R&amp;B'). (G) NARR_NONPERSON647
  ('uncredited', 'anonymous', 'Old Time Radio', 'Original Radio Broadcast', 'N.N.') is no narrator: never taken from Audible (aud_narr), dropped by
  narr_list_fix (g) even when nothing is left, part of NARR_PLACEHOLDERS (no matching evidence). (F) nonperson_credit: a company form at the end
  (_CORP_END647: 'Artful Doodlers Ltd.', 'DK Verlag', 'tonAtelier GmbH & Co KG', 'Audio Up INC.'; case-sensitive 'AG'/'KG') and the publisher
  without its company words ('Heart Eyes Press' of 'Heart Eyes Press LLC'); 'Original Radio Broadcast' / 'Old Time Radio' are AUTHOR_NO_NAME (alone
  -> no author). (C, NEW books, title_shop_cut644) a kind / format word after a full stop ('Nordsee Magd. Küstenkrimi', '. Erotisches Hörbuch' + the
  pitch sentence before it), ': An AFK Book' (Scholastic imprints), 'PREMIUM-BUNDLE - '; title_tagline647: a KDP genre tagline after ': ' ('eine
  Smalltown MM Romance mit ...', 'Ein Progression-Fantasy-Abenteuer', 'An Emotional Family Drama set in ...', 'A Novel') goes to the EMPTY
  subtitle like F644's retelling line ('A Short History', 'A Love Story', 'Ein Wintermärchen', 'A New Hope' stay); ' - Ein (neuer) Fall für X'
  goes when the book has a numbered series; bookword_title647 ('Jo and Riley Book Two The Weight of Light', no series anywhere, number in words
  only) -> title + series. title_series_tail (library + new; library check 0 titles): the FULL own series name after ' - ' ('Schleier aus Lügen
  - Bunburry: Ein Idyll zum Sterben'; not when only a pack word is left: 'Gesamtausgabe'), '<own series ending in a digit> <own N>: X' ('Conni
  15 1: ...'). (B/D, NEW books: new_book_subtitle and the new book's file-tag subtitle via sub_new647, only the OWN series - F373: a sub-series
  label of another Audible series stays, 'Steel Pack Alphas, Book 1' / 'Natchez 2') abs_series.sub_shop647 (Audible.de edition lines
  'Gekürzte Hörfassung', 'Ungekürztes Hörbuch', 'Die vollständige Lesung', '(Die) Komplette Reihe (in einem Buch)', 'Das ungekürzte Hörspiel',
  'Das Original-Hörspiel zum Kinofilm'; an 'Originally published as ...' tail; '(The MIT Press)' / '(... Publishing)' brackets),
  own_variant_label647 (the own series under a shorter / other spelling + the own number: 'Bibi und Tina 6' on 'Bibi und Tina 1-50', 'Robert
  Langdon 3' on '... (gekürzt)', 'Gezeitensternsaga 3', 'X, Buch 9' / 'X, Folge 7' / 'Staffel 1' - the label's words all in the series name;
  the bare Audible.de form '<Name> <N>' also with NO shared word: 'Taxi, Tod und Teufel 15' on 'Mord auf Friesisch' #15; a label naming more
  than the series, with ':' or a pack word stays: 'Star Trek Vanguard 1', 'Legend of Drizzt: Dark Elf Trilogy, Book 3', "Publisher's Pack 1"),
  author_sub647 ('A Leo Tolstoy Short Story', 'Ein Porträt von Simon Graf', a person-like author's name alone; 'A Portrait of X' stays), the
  publisher without company words ('Hypnosis & Subliminal'). (E, NEW books, after the series step) genre_series_label647: an Audible.de series
  'Ein/Eine ...-Krimi/-Roman/-Thriller' + Audible's subtitle '<Name>, Book/Band N' with the SAME number -> that name ('Ein
  Wolf-Gestaltwandler-Liebesroman' #2 -> 'Rune Moon Wolves', 'Ein Polarkreis-Krimi' #5 -> 'Die Åre-Morde'). (M, library-wide
  clean_series_label_subtitle; library check: 0 subtitles) own-series taglines under other spellings: a rank before the hero ('A Detective Hole
  Novel' on Harry Hole Series, 'A DS George Cross Mystery', _RANK647), genre words around the FULL own name ('A DJ Slaughter Action Adventure
  Thriller'; 'A Hockey Romance' on Moonshot Hockey stays), 'Ein (neuer) Fall für X' with X's words in a series name (_fall_words647: 'Tempe
  Brennan (gekürzt)', 'Thomas Andreasson ermittelt', 'Juncker & Kristiansen'), the own tagline + '(<other name>, Book <own N>)' ('An Orphan X
  Novel (Evan Smoak, Book 4)'). Not done: degrees / honorifics in names (cat. L: name_key would change and break narrator / author matching,
  'Dr. Block' pen names - F645's reason), 'A Harry Bosch Novel' as SERIES name (series naming, not a subtitle), 'Movers, Shakers, and History
  Makers' / '(Graphic History: Warriors)' (a series label without any signal), 'Terrifying Towns: Dead Man's Gulch Vol. 3 - ...' (judgement).
  tests/test_f647_batch3_titles.py.
  Library check (snapshot): no title / series name changes; the new-book-only subtitle cut would match 2 library subtitles (not applied).
  tests/test_f644_batch2_titles.py.
  F636 (user 2026-12-09, Hoid's Travails): a series you removed (user_drops.json 'series', per book) is never added again - helper
  without_user_dropped_series, applied right before the metadata write (the folder rule re-added 'Hoid's Travails' on The Fires of
  December from its folder name). A series the book still holds is not touched. tests/test_f636_user_dropped_series.py.
  F635 (import 2026-12-09, Zone War #1): title_drops_volume no longer keeps a title whose number sits only in a series label glued after
  Audible's title ('Zone War: Zone War Series, Book 1' -> Audible 'Zone War'): the volume IS named like the series (helper
  number_only_in_label, also in the existing-book glued-subtitle rule keeps_num). Real numbers
  ('Hell Mode - Volume 1', Mushoku Tensei Vol. 20) stay protected. tests/test_f635_title_label.py.
  F634 (user 2026-12-09): the automatic embed of new books (embed_new.embed_book) asks ABS for NO backup copy (backup=0): each copy
  (~1 GB/book) landed on the main cache disk (metadata/cache/items). The embed is still checked (wait for ABS's task, rescan); a
  broken file can be fetched again by the chain. Journal 'backup': False. tests/test_embed_new.py.
  F633 (embed taken for a replaced file, 2026-12-08): quick mode (webui quick_poll) detects a replaced audio file by its print 'size|round(length)'
  in cache/chapter_files.json; ABS's embed-metadata (EMBED_NEW_BOOKS, embed_new.py) rewrites the tags - only the SIZE changes. Prints the
  quick-mode embed had not refreshed (stored print of an earlier tag state, F506 pop before ABS's rescan, embeds outside quick mode) made
  quick mode start 'chapters' runs that moved the chapters of the SAME recording by seconds up to 25 min (165 books, reverted by hand).
  Now: EN.embed_only_change(key, old, new, embedded) = key in embedded.json + same rounded length + another size (embedded.json has only the
  embed time, chapter_files.json no time - so no time comparison). (1) abs_ratings embed_new_books stores the new print after the embed
  only when the length is unchanged (a length change stays visible as a swap), also over a stored print of the same recording with another
  size. (2) quick_poll and chapter_auto_keys store the new print of such a book instead of starting / listing a chapter run. (3)
  chapter_check: such a book is no replaced file - 'same recording (only the embedded tags changed): chapters kept', print stored, counted
  as kept; with an open chapter review entry it gets the F631 attempt as an unchanged book; CHAPTER_RECHECK unchanged. A chain swap
  (length differs) triggers the chapter check exactly as before. tests/test_behaviour_r135.py.
  F631 (automatic chapter alignment, user 2026-12-08): 'if it can assign the chapters correctly with certainty, it should always happen automatically'. Cause of the 17 open 'replaced_file' entries (King of Duels, Redwall, Pern ...): the own list was realigned (realign_own / realign_on_marks) ONLY in the run that saw the swap (print change) and was rejected by the thresholds there (reason not logged); every later chapter check stored the new print and the fast path called the old marks 'ok' (they sit at Audible's starts) - the pauses were never read again, and the scheduled scan never ran a chapter check at all (library-wide only by hand, swaps only via quick mode). Now: chapter_check.open_chapter_entries - every book with an OPEN 'chapters' review entry gets an alignment attempt in each check that includes it; an open 'replaced_file' entry counts as a replaced file every time (also with an unchanged print / 'ok' fast path). A replaced file with a NAMED own list (own_named: not only 'Chapter N', no numbered parts) whose marks sit at < 60 % of the pauses takes its OWN list moved onto the new pauses first (titles kept, CA.realign_own = the existing acceptance: >= 80 % hits, binomial < 1e-12, no rival offset, or the piecewise / prop / drift criteria), else Audible's aligned list; no-chapter books: Audible's list on the pauses as before (there is no safe pauses-only blank mode - they stay on the list when Audible does not fit). Success closes the entry (settled / chapters_present), failure leaves it open and logs 'own chapters not moved: <reasons>'; end of run: 'Automatic chapter alignment (F631): N open ..., X checked, Y aligned and closed, Z stay'. Audio window: CA.audio_window_open (02:00-06:00) + cache_only(now); AUDIO_READ_ANYTIME=true (run setting of one run the user starts, webui RunManager.start run_settings; never inherited from the container env) lifts it for that run. Nightly: the scheduled scan gets a chapter follow-up (webui.core.scheduled_after / chapter_auto_keys: open 'chapters' entries + books whose print changed since their last check, F318 folder moves excluded) - it reads audio only inside the window (CHAPTER_NIGHT_ONLY), else cached pauses only. Quick-mode in-place swaps run the same chapter_check path (F358 exemption unchanged). Switch: CHAPTER_AUTO_ALIGN=false. prop_align (follow-up 2026-12-08, 'only WITH CERTAINTY'): prop_rival rejects a fit whose hits also sit at ONE rival offset > 10 s away (>= half of them on a long pause at hit + d +-2 s, binomial <= 1e-6; rivals looked up among the 3n+2 longest pauses) - before, a pattern present twice 60 s apart was taken at the copy nearest the length ratio; 3-7 s (spoken chapter title) stays allowed. tests/test_behaviour_r134.py (synthetic pauses).
  F630 (review list, 2026-12-08): (1) webui explain_entry: a 'chapters' entry of a replaced audio file (candidate 'replaced_file' or reason 'chapters sit at only') reads 'The audio file was replaced; its N chapters no longer fit the new file (only X % sit on its pauses).' plus why/what to do (Edit > Chapters), German in i18n_de; 'no chapters' keeps its text (17 open entries, King of Duels 32 chapters / 23 %). (2) full pass Hardcover rejection: the m_cc regex 'author (\S+)' read 'author ✓,' (with the comma) whenever more followed, so 'other number of the same series' (Death: Genesis 1 and 12 -> #7, Five Ways -> Four Ways to Forgiveness, Arch Magus Publisher's Pack -> pack 2) went to the review list instead of the silent 'another book of the author' rejection; now 'author ([^\s,]+)' - no rating, no entry, logged, the open entries close via review_sweep('hardcover') on the book's next full run. Same number / book without number unchanged. tests/test_behaviour_r133.py.
  F629 (pre-embed check, 2026-12-08): (1) title_is_series_name also matches the series KEY ('Mistborn' = 'The Mistborn Saga' #1, Audible same number -> 'The Final Empire'). (2) hero_prefix_title629: '<hero> and the <name>' in a series named '<hero> and the <X>' -> 'The <name>' when most other library volumes are bare and Audible titles one of them '<series>: <name>' (Percy Jackson 1/2/5; Harry Potter stays). (3) range_clash629: a range number ('The Dresden Files #1-3' on Working for Bigfoot) on a book that is no box set / omnibus / pack while other library volumes hold numbers inside it -> Audible's number of the same recording (none). (4) sibling_casts629: ABS names a strict subset of Audible's same-recording cast (3+) and the series' other volumes carry their whole Audible cast -> Audible's list in library spellings + 'Full Cast' (Illuminae, like Gemina / Obsidio); SERIES_BOOKS keeps 'narr'. (5) abs_series.case_rename629: a series with no other library spelling that differs from exactly one Audible series name only in the case of minor words inside the name, Audible writing them lower-case, takes Audible's form via the merge step's case path ('Instrument Of Omens' -> 'Instrument of Omens'; 'The Bound and the Broken' does not become 'and The Broken'; lock_series blocks). (6) sibling_tagline629 in genre_tagline586: Audible gives the volume no tagline (subtitle empty / own label only, same title) and ALL other library volumes (3+) carry one genre tagline -> theirs (Battle Mage Farmer 6 + 11 more single holes); same_recording stays. Forge Master (Tower #1) unchanged by decision: only #2 of 9 carries 'A LitRPG Adventure', Audible tags only #1/#2 - the series' form is no tagline. tests/test_behaviour_r132.py.
  F628 (genres loop GC7, 2026-12-08): 'Ancient World' is a synonym of 'Ancient' (Anathem had both); 'Exploration & Discoveries' (an Audible topic, F364) is dropped on every ladder (How to Train Your Dragon, How to Speak Dragonese, How to Be a Pirate). tests/test_behaviour_r131.py.
  F627 (genres loop GC3, 2026-12-08): Audible's topic leaf 'Mice, Hamsters, Guinea Pigs & Squirrels' (Outcast of Redwall) is the theme tag 'Animals', no genre. tests/test_behaviour_r130.py.
  F626 (genres loop round 2, user decisions 2026-12-08): [changed 2026-12-24 for the children's genre only: F1451 / F1452] (1) an audience genre ('Young Adult', 'New adult', "Children's Audiobooks")
  stays ONLY where the book's own Audible ladders name that audience (its root, GENRE_TOP: 'Teen & Young Adult' / 'Jugendliche &
  Heranwachsende', "Children's Audiobooks" / 'Kinder-Hörbücher'; or a ladder step of that name) - elsewhere it goes (legacy series
  majority / old file tags, F366: the user said yes to the data reset). abs_series.audience_unnamed(ladders) + rebuild_genres (book step
  + the series task's rebuild loop, so the whole library is cleaned in one series-task run); covers F622 (a). No stored ladders -> nothing
  judged (11 such books keep it); lock_genres / lock_all / lock_metadata respected; F128 drops stay dropped (only removes; Audible's YA
  root re-adds nothing you removed). hc_fill_genres(ladders=) adds no audience genre the ladders do not name. (2) 'Role Playing Games' =
  LitRPG (_GENRE_SYN; duplicate dropped; rebuild_genres writes the canonical name, F626_CANON); Hardcover's 'Role Playing Games' vote
  adds nothing (no LitRPG evidence, F420). (3) 'Slice of life' -> 'Slice of Life' (_GENRE_SYN key). Source-driven genres stay, even
  when implausible (user decision 4). Dry impact (series task's genre passes over the DB copy + real book step with stored ladders /
  drops / Hardcover votes / journal): 434 books - 354 Young Adult, 2 New adult, 4 Children's (Robots and Empire, Metro 2035, Axiom,
  Dragonsong), 56 Role Playing Games, 39 Slice of life; 5 books at GENRE_MAX get one series-majority genre in the freed slot (existing
  fill); second series pass and book step afterwards: 0 changes. field_audit_genres: audience groups are errors now.
  tests/test_behaviour_r129.py (r121 / r122 expectations updated).
  F625 (description loop round 1, 2026-12-08): three description gaps of the audit (p129). (1) 'First Meetings' and 'The Great Cleric:
  Volume 5' kept an EMPTY text although their own ASIN has an Audible summary: the runtime differs (5 h 15 vs 6 h 20, 20 h vs 6 h),
  so skip_meta dropped the summary and nothing filled it. Now (rt_only_skip_ = skipped ONLY for the runtime) a text that is no
  description - empty, a series stub (description_stub) or junk - takes the summary of the book's OWN ASIN when Hardcover has no text
  and the product has the same title (>= 0.9, no other volume), author and narrator, >= DESC_MIN_LEN in the book's language and not
  another library book's blurb (F89). An existing real text is never touched by it. (2) description_stub(): 'X presents book seven
  in the Y series...' under DESC_MIN_LEN - replaceable, but kept when no source has a real text (Land of Demons / The Queen of the
  Dawn: Audible's own summary is the same stub; Hardcover's text is only known in a live run). (3) description_junk: a bare reading
  credit ('Read by X', 'Gelesen von X') or an internal note (two of: 'Read by' lead, 'not the Audible edition', an ASIN 'B0...',
  'wanted', 'stays searched'), under DESC_MIN_LEN, is no description -> replaced by a source, else emptied (The Naked God). Locks,
  F89 and the rating block are unchanged; the description audit keeps such
  texts in 'text:narrator_credit'. Test: tests/test_behaviour_r128.py.
  F624 (publisher loop round 1, 2026-12-08): four set publishers no repair caught (audit p126). (1) the foreign-edition repair (English
  book, Audible's SAME recording names another house) knew 'Panini España' / 'Hayabusa' (German manga imprint) not: word list now
  FOREIGN_EDITION_PUB_RE (+ hayabusa, panini, españa, ediciones, editora, editrice, uitgeverij, förlag; Egmont not - Egmont UK is English);
  Audible's value must not match FOREIGN_EDITION_NEW_RE. (2) a print / self-publishing placeholder ('Independently Published',
  'CreateSpace', 'Self-published', KDP; PRINT_PLACEHOLDER_PUB_RE) -> Audible's publisher of the same recording (Casual Farming 3 ->
  Wolfe Locke), like the Audible placeholder (F72); without Audible it stays. (3) a format tag at the end ('(CD)', '(MP3)', '(Audio)',
  '(Audiobook)'; PUB_FORMAT_TAG_RE): Audible's same recording names the publisher (The Inheritance: 'Oakhill Publishing (CD)' ->
  HarperCollins), else the tag is cut. A merely different house (UK imprint vs Audible's US one) still stays; German books keep German
  houses; lock_publisher respected; (2)+(3) behind NEW_RULES_LIBRARY like the HTML / spaces repairs. Library impact (real book step,
  publisher fed from the 2026-11-15 product snapshot): exactly the 4 books. Live: all 4 Audible products carry the publisher (API
  product_attrs) - no product page needed. tests/test_behaviour_r126.py.
  F623 (year loop round 1, 2026-12-08): Hardcover's EARLIER first release was dropped when ONE of its two year checks failed, so the book
  kept Audible's release of this recording (audit p123 'vs_hc:skipped_differs'). Causes: (1) the title check compared the title the run
  STARTED with - a title cleaned in the same run ('How to Train Your Dragon: How to Break a Dragon's Heart', 'Artemis Fowl Movie Tie-In
  Edition', 'Heaven's Laws: Monolith') failed it: the cleaned meta title counts too now; (2) a translation / Hardcover's long title (Die
  Furcht des Weisen 1 = The Wise Man's Fear, Brennende Spiegel = The Burning White, Part 1, Escape = 'Escape: The Love Story from
  Whirlwind'); (3) the edition check (one early edition, the rest = the recording's year: Secrets of the Deep 2016 vs 2023). New
  hc_year_relaxed + series_neighbour_years (SERIES_BOOKS now keeps the listing's publishedYear): Hardcover's year is still taken when the ABS
  year IS this recording's Audible release and Hardcover's is earlier (never after that release), author ✓, exactly one check failed, and
  - title check: the cross-check confirmed series AND number / tied the translation / Audible's title is Hardcover's alternative, no
  collection, neighbours (if any) within prev-1 .. next+1; - edition check: an edition of that year, series AND number confirmed, BOTH
  neighbouring whole-number volumes in the library and framing it. The language check (hc_year_language_ok), lock_year / lock_metadata /
  lock_all, skip_meta, lib_ok_ unchanged. Live only (needs Hardcover). Replay of the logged candidates (results.json + run logs, 30 books):
  7 changes, all earlier and <= Audible's release - Artemis Fowl 2004->2001, Brennende Spiegel 2020->2019, Die Furcht des Weisen 1
  2012->2011, Escape 2016->1995, How to Break a Dragon's Heart 2013->2009, Monolith 2024->2023, Secrets Of The Deep 2024->2016; rejected as
  before: Mission of Honor, BuyMort, Make Me King, The Last Shadow, The Rook, Hunger, Silence, Daughter of Chaos, Dragonwatch, Will Save the
  Galaxy for Food (stray early editions), The Shawshank Redemption / King Noir (no confirmation of the work), Perfect Blue / Extinction (ABS
  year not the recording's). Offline real book step (Hardcover off): identical to before. The audio-year volumes without any Hardcover year
  (Harry Potter und der Gefangene von Askaban, The Emperor's Finest, How a Realist Hero 1, I Want to Eat Your Pancreas, Reborn to Master the
  Blade 2, By the Grace of the Gods 3) stay: no offline source proves the first release (no guessing). tests/test_behaviour_r124.py.
  F622 (genres loop round 1, 2026-12-08): two genre gaps no helper fixed. (a) F474 for EXISTING data: rebuild_genres (book step +
  the series task's Audible rebuild) drops an old "Children's Audiobooks" when the book's own Audible ladders name a Teen & Young Adult
  root ('Teen & Young Adult' / 'Jugendliche & Heranwachsende', GENRE_TOP) and NO Children's root; 'Young Adult' comes from Audible's audience
  genre (spec) unless you removed it (F128). A Children's root anywhere keeps it; no other audience case is touched (the 356 'Young Adult
  without Audible evidence' stay your decision). (b) audible.de 'Polizei' / 'Spionage' / 'Politik' / 'Politik & Spionage' -> 'Police
  Procedurals' / 'Espionage' / 'Political' / 'Spies & Politics' (GENRE_MAP_DE, new data) and the same synonyms in _GENRE_SYN (existing
  genres + stored ladders: normalize_genres / rebuild_genres). Locks lock_genres / lock_all / lock_metadata respected. Eragon - Das
  Vermächtnis der Drachenreiter, Eragon - Der Auftrag des Ältesten, Die unendliche Geschichte, The Kill Order: -Children's Audiobooks;
  Dreifach: Polizei/Spionage/Politik -> Police Procedurals/Espionage/Political. Dry impact (series task's genre passes over the DB copy +
  real book step with stored ladders): exactly these 5 books. tests/test_behaviour_r122.py.
  F621 (authors loop round 1, 2026-12-08): three author gaps no helper fixed. (a)+(b) audible_author_spelling in the book step: on the
  book's OWN Audible product (aud_data asin == the book's ASIN, no related_edition), when the author folder (first path part of relPath)
  is spelled exactly like one of Audible's real authors and exactly ONE ABS author differs from that form only (a) by one letter in one
  word (replaced / added / dropped, or two neighbours swapped; word >= 4 letters, same first letter, same word count) or (b) by accents
  Audible has MORE of (accents are added, never dropped: 'Domagoj Kurmaić' stays) -> Audible's form, same position. Two people one letter
  apart stay apart unless the folder names Audible's form. (c) main_author_first: when no ABS author has Audible's first author's key, a
  key without single-letter MIDDLE initials (mid_initial_key: 'James A. Hunter' = 'James Hunter'; first/last name need >= 2 letters)
  finds him - still exactly one ABS author, his library spelling stays. Locks: lock_authors (also via lock_metadata / lock_all,
  expand_locks). Birth of the Witch 'Nora Roberst' -> 'Nora Roberts'; The Quantum Garden / The Quantum Magician 'Derek Kunsken' ->
  'Derek Künsken'; Celestial Citadel, Civil War, Dungeon Duel, Rogue Dungeon, Rogue Evolution, Troll Nation 'Eden Hudson, James A.
  Hunter' -> 'James A. Hunter, Eden Hudson'. Impact (whole library, real step incl. the author-order write): exactly these 9 books.
  tools/field_audit_authors.py names the helper ('book_step:author_spelling'). tests/test_behaviour_r120.py.
  F620 (narrators loop NC4, 2026-12-08): narr_list_fix (f): in a book whose Audible product is the SAME recording (same_recording) and
  lists a full-cast placeholder ('Full Cast' / 'A Full Cast' / 'full cast' / 'the full cast', any case; NOT 'the Full Cast Family' -
  Audible's own literal, it stays wherever it is), 'Full Cast' (the library form) joins the ABS list in Audible's position (else at the
  end) when ABS holds no placeholder at all (no full-cast entry in any case / form, no 'Various'), every ABS name is one of Audible's
  named narrators, and fewer than 5 are named in ABS and on Audible (FULL CAST rule, user 2026-11-17: 5+ named narrators ARE the full
  cast and keep no 'Full Cast'). Not for another recording; locks as F618. Redwall 'Martin the Warrior' / 'The Bellmaker' / 'Outcast
  of Redwall' ['Brian Jacques'] -> ['Brian Jacques', 'Full Cast'] (Audible 'Full Cast' / 'A Full Cast' / 'full cast', runtime within
  1 min; 10 sibling Redwall books already carry it). Impact (whole library, real step): exactly these 3 books.
  tests/test_behaviour_r118.py.
  F619 (narrators loop NC2, 2026-12-08): narr_list_fix (e) + _narr_short_of: in a book whose Audible product is the SAME recording
  (same_recording), an ABS narrator that is Audible's name for one of its narrators minus middle names / initials (first + last word
  match; the first word may be one letter off when both have 6+ letters, Katherine / Katharine) takes Audible's form (narrator_canonical)
  when exactly one Audible narrator fits, it is not in the list yet and the library has it at least as often as the ABS form
  (_narr_lib_n). Not for Full Cast / placeholders, not when ABS already equals Audible ('Will Watt', 'Justin James'), not for another
  middle name (two people), not for another recording; locks as F618. Stain + Jackson 'Laurie Winkel' -> 'Laurie Catherine Winkel'
  (9 vs 2 books), A Reaper at the Gates 'Katherine McEwan' -> 'Katharine Lee McEwan'. Impact (whole library, real step): exactly
  these 3 books. tests/test_behaviour_r117.py.
  F618 (narrators loop round 1, 2026-12-08): narr_list_fix in the book step's one-spelling pass (lib_ok_, lock_narrators / lock_metadata /
  lock_all respected, only when no other narrator rule wrote) fixes 4 audit GAPs no helper caught: (a) a name Audible's SAME recording
  (same_recording) spells one word off (narr_variant) takes the library's dominant form (>= 3 books, more than the ABS form) whatever the
  list lengths - narr_respell needs equal lists (Illuminae 'Jonathan' -> 'Johnathan McClain', Audible 11 names); (b) two spellings of one
  person in one list: the rare one (only this book) goes when the other has >= 3 books and the differing word >= 6 letters (Shadow of the
  Fox 'Joy Osmanksi' + 'Joy Osmanski' - Audible lists both); (c) 'Various' & co. (NARR_DROP_PH, not Full Cast) next to real names go also
  when ABS equals Audible - the F370 cleanup in abs_update only ran on a write (The Starless Sea); (d) a book AUTHOR goes when Audible's
  same recording names other narrators without him and one of them stays (Sharp Ends 'Steven Pacey, Joe Abercrombie' -> 'Steven Pacey');
  author-narrated books stay. Impact (whole library, real step): exactly these 4 books. tests/test_behaviour_r116.py.
  F617 (new-book path = loop rules, 2026-12-08): the first run on a fresh import proposed values the title / subtitle field loop had
  removed (impact tool, every recent book through the new-book path: 10 books). Causes: new_book_subtitle judged only the folder series +
  RELATED Audible series - (a) an F558 tagline of Audible's other series of the recording ('A Texas Reckoners Novel', Lux) and (b) labels
  with the own number ('Book Six' = Ranger's Apprentice published order #6, 'Eisenhorn: Warhammer 40,000 Book 4', Silverborn's 89-char
  'The Mystery of Morrigan Crow Book 4: Step boldly ...') passed; own_label617 drops them (sub-series labels naming another Audible
  series stay, F373). (c) The new-book title took Audible's 'Sixth Realm Part 1' for 'The Sixth Realm, Part 1' (Ten Realms 6-8, series
  form): a title that only loses its article is kept. (d) 'subtitle of another edition' replaced the volume name of a pure label title
  ('Black Summoner: Volume 2' + 'The False Champions', Faraway Paladin 2) with Audible's bare label, then cleared it - not when Audible's
  subtitle is only the label (F559 form; live, LAST_WRITTEN hid it on old books). (e) F170 dropped a recent book's OWN Audible genre
  tagline (Beastborne 1 'A litRPG Saga'); kept now (keep586_), F609 then proposes 'A LitRPG Saga' like the normal path.
  tests/test_behaviour_r114.py.
  F616 (series loop SC8, 2026-12-08): series_cleanup's 'held by a longer name' block (Witness / Tales of Witness) no longer keeps a
  book-only longer name against the series of its siblings: Audible's name that is the book's series folder and a library series of 2+
  books replaces the longer name when that one holds only this book and Audible does not list it (Unsouled 'Unwind Dystology' #3 ->
  'Unwind' #3 like Unwind #1 / Unwholly #2). tests/test_behaviour_r113.py.
  F615 (series loop SC5, 2026-12-08): drop_duplicate_series also drops the bare series name D next to 'D (<reading order>)' with ANOTHER
  number when Audible lists D under a different order note (Erak's Ransom: 'Ranger's Apprentice' #7 from the import = Audible's
  '(published order)' #7, next to '(chronological order)' #5; every sibling holds only the chronological series). Each book of D must
  hold K; K needs books of its own; locks respected. tests/test_behaviour_r112.py.
  F614 (series field loop round 1, 2026-12-08): drop_duplicate_series' name comparison counts 'vs' / 'vs.' as 'versus' - Alcatraz versus
  the Evil Librarians #1 also held 'Alcatraz vs. the Evil Librarians' #1 (the other name, 5 books, wins as before). Audit tool
  tools/field_audit_series.py (group dup_series:on_same_book). tests/test_behaviour_r111.py.
  F613 (2026-12-08, chain inbox 2026-12-07 20:12): unreadable audio the ABS scan reports (user script abs_scan_error_notify, after >= 1 h
  of failed scans) goes to abs_scripts/broken_audio.tsv (epoch, lib_item key from the ABS DB read-only, host path); export_review makes it
  a download order (kind 'incomplete', reason 'unreadable audio: <file>', fix 'download') - the chain's existing repair path, no separate
  request file. The script drops the line when the file is gone or newer than the request (swapped); push only if still failing after 3
  days. tests/test_behaviour_r109.py.
  Web UI (user 2026-12-06): theme switch with 3 modes light -> dark -> follow the system (icon 'theme-auto': half-filled circle with a small A; auto = no data-theme, CSS media query follows the system live).
  F380 (tag test): the Classics check of the book step uses the year this run writes (a book without file tags had no year yet).  Pre-deploy review of F378/F379: mark 0 takes the FIRST chapter of >= 60 s (not the longest); the user-drop filter also on the F74 Hardcover path and the direct co-author path.
  User decisions 2026-11-30 applied by hand (journal source manual:user-20261130, old values in appdata/.backup/abs_ratings_manual_20261130): Forgotten Realms Chronological removed (29), Dragonsblood author Todd McCaffrey + text, 9 years + lock_year, Drenai (alias added), Heroic Hearts subtitle, German LOTR -> 'Herr der Ringe' (Audible.de numbers), Endymion / Bookworm P1V2 Hardcover texts.
  F60: an EMPTY narrator field takes the file's comment tag 'Read by A & B' (whole tag, person names only - Dune, George Guidall).
  NOT built (loop 2026-11-29): dropping a learned role name that is 'first' only beside a real author - role_credits.json does not
  know the role, the library simulation would have removed Rhett C. Bruno (Dead Acre) and Joe Hill (Road Rage) as well as Tsukasa Kiryu.
- **Certainty** (F47, 2026-11-29 Howling Dark 55): a name the book carries in the other field (author <-> narrator swapped in the file
  tags) counts for author / narrator, a full date ('July 16, 2019') counts as its year. Audible's values are never copied into the score.
- **Empty authors** (user rule): ABS author objects with 0 books are deleted (REMOVE_EMPTY_AUTHORS), re-checked right before the delete; books are never touched.
- **lock_series protects the BOOK** (user rule 2026-11-08, was: lock on either side blocks): if all locked books sit in ONE series of a
  merge group, that series becomes the target and only unlocked books move; locked books in two or more series -> review list.
- **Interleaving numbers** (user rule 2026-11-04): two series with only LOOSELY similar names (ratio >= 0.8 or one name inside the other) merge when their numbers interleave into ONE gapless run (both sides >= 2 books, sides alternate >= 2 times, e.g. 1-3,7-8,10 | 4-6,9,11-13); same author, same edition, no lock_series still required. Loosely similar without interleaving -> review list.
- **Series merge** (`abs_series.merge_check`): names equal after normalization (articles, generic words like Series/Saga,
  format labels like Light Novel) or same word count + ratio ≥0.9; never a name contained in a longer one
  (`Dune` vs `Dune, les origines`), same edition, every book shares an author, no overlapping numbers, complementary
  numbers for non-identical names, no `lock_series`. Uncertain cases → `merge_review.json`; user decisions in
  `merge_decisions.json` (merge / keep / undone / confirmed) always win.
- **Hardcover** (ratings only): series numbers differ between ABS and Hardcover (reading order, part schemes) – a different
  number only rejects when the title is not clearly equal. Search hits need a pure title ratio ≥0.85 (no containment bonus).
- **Goodreads** blocks bots after ~40 requests in a few minutes: interval 10 s, cool-down 900 s ×2, max 300 searches/run,
  URL cache per book, 1 request per book when possible. Never try to bypass the bot protection.
- Respect lock tags: `lock_all`, `lock_metadata`, `lock_asin`, `lock_title`, `lock_series`, `lock_language`,
  `lock_genres`, `lock_publisher`, `lock_year`, `lock_narrators`, `lock_authors`, `lock_cover`, `lock_explicit`,
  `lock_abridged`, `lock_isbn`, `lock_description`.

- **Per-source search state** (user rule 2026-11-04, source_state.json): found -> REFRESH_DAYS; nothing found -> next day, 5 misses -> pause;
  surely not listed (0 hits) -> pause at once; blocked/deferred = no miss. Rating-only passes ask only the missing sources (no Audible request).
- **Parallel books** (WORKERS=3): every per-book global must be thread-local (_TLDict: LAST_MATCH, LAST_SEARCH, SEARCH_CTX, LOOKUP_HITS, GR_CTX,
  HC_CTX, stats per worker). A shared one produced wrong ASINs/ratings twice (2026-11-04/05) - never add a new module-level per-book dict.
  Max 1 request in flight per host; same author in one worker. Regress must be identical with 1 and 3 workers.
- **Hardcover:** a main-title hit beats an alternative-title hit; number rules (only numbers < 1000, Hardcover MAIN title, ABS title vs Hardcover
  title, Hardcover title = series name without number, 'Part N', alternative-title hit of another volume for English books). Hardcover counts
  every search FIELD of a request against its limits - never combine lookup steps in one request. Contributors with a role are learned as role names.
- **ISBN:** registration group must fit the book language (978-0/1, 979-8 English; 978-3 German ...).
- **Goodreads background mode** (user decision 2026-11-18, replaces the per-scan Goodreads settings below for the web UI): in Nov 2026
  Goodreads blocked after 2-7 requests of a scan's burst. Scans started by the web UI ALWAYS run with GOODREADS_ENABLED=false
  (core.script_env; existing Goodreads lines of a rating block stay). Goodreads is asked only by ONE long-running process
  (webui core.GoodreadsBackground -> abs_ratings.py with GR_BACKGROUND=1 -> goodreads_background()): one due book (never asked
  first, then the oldest) via rating_only_pass, then GR_MODE_MINUTES (+-20 %); at most GR_MODE_DAILY a day; a block pauses the
  mode GR_MODE_PAUSE_MIN, doubling per block in a row up to 6 h (goodreads_mode.json, survives restarts). RunManager.start()
  stops it (SIGTERM, the current book is finished) before ANY other script; it restarts when no script runs. Settings: Sources ->
  Goodreads (on/off, minutes, per day, pause); overview card '#grmode'; onboarding step 'Two separate modes'.
  In a scan, a block now pauses Goodreads for ALL workers (GR_STATE['cool_until']; log check 2026-11-18: the other workers kept
  asking into the block).
- **Goodreads** (user decision 2026-11-08): book page first (robots.txt allows /book/show, /book/isbn; disallows /search), max GOODREADS_PAGES_PER_RUN=3 pages
  (challenge after 3-7); a challenge on a book page only switches pages off for the run, the search list stays as FALLBACK (max 25 searches,
  block after ~100-150 in a row); series name + number + author confirm. AutoThrottle: jitter, slow answer widens the interval, Retry-After wins.
  No browser (image size). Browser signature via curl_cffi only as opt-in GR_IMPERSONATE (user decision 2026-11-08, default off).
- **Change monitoring** (user decision 2026-11-08, was: a NEW value is the user's and never overwritten): ONLY lock_<field> tags protect a
  field. A field the script wrote that shows any other value (ABS rescan or a manual edit - ABS cannot tell) makes the book due again and
  the normal rules decide. List fields compare as sets (ABS re-sorts the listing). manual_fields.json is no longer written or used.
- **Series names** (user rules 2026-11-08, same recording with both runtimes known): a non-Latin series name (English/German books) is
  replaced by Audible's series (none -> review list); a series that is only a folder of the book path ('Elolaivat') is replaced when
  Audible's series exists in the library; an Audible series that exists EXACTLY so in the library for this author is added even if the
  book has other series (Way of Kings back into The Stormlight Archive). A series number shared by two or more different books is no
  evidence: it never rejects an ASIN candidate and is replaced by Audible's number.
- **ABS forced rescan 2026-11-07** (precedence absMetadata last, storeMetadataWithItem=false -> stale August metadata.json in the book
  folders) reverted ~1900 books (1261 ASINs to dead ones, Japanese/folder series). No backup restore (user): the rules above fix it per
  book; every changed book is a 'manual update' in the queue.
- **After the first full run 2026-11-08** (user OK "so vorgehen wie sinnvoll"):
  - Shared title (another library book of the same author has it AND its runtime would also fit the candidate): only runtime ±2 min
    accepts (Mushoku Tensei 21/23 got the neighbour volume at 27-37 min off; 'Threshold' by two authors and Judicator Jane 1 vs 6 stay normal).
  - `folder_volume_conflict`: shared title + the book folder ('2 - Solo Leveling, Vol. 2 - ...') names another title with a number that
    neither the ABS title nor the ABS number has -> ABS holds another volume's data: strict search with the folder title (±2 min), ABS
    number ignored; a hit (or the same ASIN found again) replaces title (Audible's, or the folder's if Audible's is the same ambiguous one)
    and number (folder number when Audible counts parts and the title agrees).
  - Twin listings must not contradict the wanted volume (Vol. 21 is no twin of the bare-titled vol. 22).
  - Non-Latin series: the same TITLE is enough (not the same recording); Audible lists no series -> removed; Audible's series already in ABS -> removed.
  - A series number held by 3+ different books is junk: removed when Audible's series of the same recording is added.
  - Merge: a non-Latin name is never the target for English/German books (locked books in it -> review list); spellings that differ
    only in upper/lower case are ONE name for ABS: the apply step empties them first, then writes the target; another case-variant
    with locked books -> review list. '&' = 'and' in series keys.
  - Reverted values (exactly the value before our change, same ASIN, no lock): group confirmation / review decisions / title cleanup
    are written again (`reapply_reverted`); merges and author normalization redo themselves at the end.
  - An ABS number that equals the number of ANOTHER series of the same book (Fitz and the Fool #16 = Realm of the Elderlings #16) is
    replaced by Audible's (same recording). Audible's series number that contradicts its own title AND the ABS title ('Vol. 8' vs #2) loses.
  - Refresh 0 days = one complete pass also in maintenance mode. ETA = speed of the last 150 FINISHED books blended with the run average
    (was: elapsed / queue index at the start of a book -> jumped between 4 s and 40 h with parallel workers).
  - Foreign series names in LATIN script (French/Spanish/... function words, abs_series.foreign_series_name) on English/German books are
    replaced like non-Latin ones, but kept when Audible lists the same name for the book; Audible lists no series -> review list (only a
    non-Latin SCRIPT is removed automatically). A number held by 3+ different WORKS of one language (distinct_works: contained titles =
    one work) is junk: Audible's number, else the book folder number when the series is the folder, else removed.
- **Series cleanup** (series_cleanup, user findings 2026-11-08, same book = same title or same recording): with Audible's list of the SAME
  book an ABS series Audible does not list is removed when the book is in another Audible/folder series and it has <= 2 books or is foreign
  (replaced instead when it is spelled like an Audible series the book lacks; an own sub-series like 'Hoid's Travails' stays); an only
  series of <= 2 books is replaced by Audible's; a single-book series named like ANOTHER author's series goes; a variant spelling becomes
  the library's spelling of Audible's series; folder + Audible series is added. German books keep German-looking series names.
- Listing seriesName is split at ' #N' (names contain commas). listing_value() keeps strings (iterating gave '' -> every series write
  was 'changed outside' in the next run). Review entries a later run no longer raises are closed (review_sweep).
- Authors (same recording, runtime 2 min): swapped authors/narrators and several Audible authors glued into one ABS author are fixed.
- Round 6/7 (2026-11-08): an Audible sequence 'N, Subtitle' ('1, The Stolen Heir' in The Folk of the Air) is a sub-series position = no
  number. The listing seriesName glues an UNNUMBERED leading series to the next ('Elfhame, The Folk of the Air #1'): split via the ABS
  series list (LIB_SERIES_NAMES). A novella range ('0.1 - 0.5', span < 1) containing the ABS number is no conflict; box sets ('1-3') are.
  Audible '#P.V' for 'Part P, Volume V' is no conflict when both titles name that part + volume. Narrator/author keys fold accents.
- Round 7 (2026-11-09): an ABS narrator of ANOTHER recording is replaced when the book folder AND Audible's same recording (runtime
  2 min) name the same other narrator; a folder narrator contradicting ABS drives the ASIN search with runtime ±2 min (Fool's Errand
  flipped between two ASINs). Folder narrators = person names only ('09 - Volume 09 - The Town of Strife II' is a title). Title
  'YYYY - Title' = file-name title. ISO language codes ('eng') are spelled out for every book, also without Audible data.
- 2026-11-09 (user): BOOK_LANGUAGES = the library's languages (user: English, German): an Audible product in another language is never
  taken (neither metadata nor ratings), an ABS language outside it counts as unknown and is never spelled out; a series never mixes
  languages (non-English book -> Audible's series of its language); library task sets a book to its series' language (90 %, shared
  narrator); unresolved -> review list 'wrong language'. Source health (source_health.py): canary per source + breaker. Missing volumes
  (missing_series.py, reports/missing_in_series.json, page /missing). Test containers run with --cpuset-cpus=0-9,12-31 (core 20 defect).
- **Narrator = author** in ABS is replaced by Audible's narrators of the same recording (runtime 2 min) only.
- 2026-11-09 evening (bug hunt on the live library):
  - Rating block frame '─── Ratings & Infos ───' ... '───────────────' (the '⭐' frame looked like a rating with yellow stars; the old
    frame is still recognised, its END must be a line of its own - the old regex stopped at the first yellow star -> doubled blocks).
  - A rating block that vanished from the description (ABS rescan reloads the old text; description is not in last_written) makes
    the book due again (`block_lost`).
  - ASIN not released yet (release date in the future, re-release): strict search for the released edition, else its ratings.
  - Series number conflict only when NO candidate entry of the same series agrees ('Dune' #1 + 'The Dune Sequence' #12, both key 'dune').
  - Hardcover cross-check: both titles carry a volume number and share none -> another volume (rejected).
  - Unreleased re-release (2026-11-27 The Hanging Tree, Tantor 2027): when the strict search confirms the unreleased ASIN as this recording,
    its metadata stays and count/overall/performance/story come from the released edition with the same narrator (LAST_SEARCH related).
  - Chapters (2026-11-27 Moon Over Soho): drifting_marks in match_chapters - one own mark per Audible chapter (credits aside), all inner marks
    within 3 s of ONE line (slope 1 +- 0.3 %, a slow drift anchor_align misses) -> Audible's names on the file's own times; counts as proof
    of the recording (>= 8 marks). Library sweep: 0 false in 105750 cross pairs.
  - Chapters (2026-11-28 Erak's Ransom 'X 001-202', The Kill Society 'X - Part 01-08'): own marks = the book's name + a running number
    (numbered_parts, not 'Chapter N') and their count differs from Audible's by > 10 % -> download parts: Audible's aligned list (named
    or numbered). About as many as Audible's -> unchanged rules. Library: 93 such books, not re-run (needs the user's OK).
  - Title (2026-11-28 Shaman's Crossing): Audible's own title can carry the series label ('X, Book One of the Soldier Son Trilogy',
    'X: S, Book 1', 'X (S #1)', 'X - Book 1 of S'): title_series_tail() cuts it when the label names one of the book's OWN series + its
    own number (abs_series._subtitle_label); never when only the series name would be left. Recently added books only (recent_).
  - Cover (user 2026-11-28 '1922', file 3 min off Audible: metadata synced, old cover kept): "if the book is the right one, just change it"
    - a recently added book (recent_) takes the cover of its accepted ASIN (cover_ok_; not related_edition / lang_conflict). The library
    keeps the strict rule (runtime 2 min + narrator). No review entry for covers.
  - Series number (2026-11-28 The Fall of Neverdark): an ABS sequence 'Book 4' / 'Vol. 3' / '#2' with Audible's number -> Audible's (then the
    subtitle label 'The Echoes Saga, Book 4' goes too). Library: this was the only such book.
  - Library audit 2026-11-28 (tests/private/loop/audit2.py, L28/log.md): NEW_RULES_LIBRARY (default TRUE since 13:15, user: "so wie die
    Metadaten sauberer werden"; false = recent books only) - the audit's rules that
    change books (title series label, cover of the accepted ASIN, narrator/editor role suffixes, year after the recording's release) apply
    to recently added books only (lib_ok_ = recent_ or NEW_RULES_LIBRARY; abs_series.new_rule_ok) until the user decides for the library.
    Fixes: 'X - author/editor' is an AUTHOR credit (never dropped as a role - the first version did, the library task removed the
    editor of Best Horror of the Year 4; only the note goes, new_rule_ok); a sole 'X - editor' author keeps 'X'; narrator role suffixes go ('Robert J. Sawyer -
    introduction'); too_long review also when the metadata sync was skipped (The Great Cleric 5: 20 h vs 6 h); praise first + plot is no
    'only reader reviews' text (Death's End); review entries whose proposal ABS already has go (review_drop_applied, every listing);
    Hardcover: a part whose alternative title is 'Ours, Part N: ...' is rejected (hc_part_of_ours), a compilation with exactly our title
    and >= 100 ratings is our book (The Green Mile got part 5 'Night Journey'); year later than the same recording's release -> its year.
    A book with an open review entry (REVIEW_RECHECK_KINDS) is checked again after REVIEW_RECHECK_DAYS=7 (done entries go; REFRESH_DAYS is 100).
    Series names equal up to punctuation with other authors (shared world: 'Space Marine Conquests - / : Warhammer 40,000') -> merge review.
    Chapters: an intro/outro shift (match_chapters 'the file lacks Audible's ...') asks the pauses first (And Another Thing... 12.7 s off);
    a long file with < 3 pauses is not cached, decide() needs >= 1 pause per 30 min (White Wolf). Series: folder number + Audible agree ->
    Audible's (lib_ok_; The Emperor's Soul #0). New book whose title is only the series name -> Audible's (Nevermoor). 'Vol. 04: <Audible's
    subtitle>' -> 'Vol. 4: ...' (lib_ok_; Tanya the Evil).
    PROMO_SENTENCES: time-bound announcements ('Coming this summer, the sequel ...', 'Pre-order now') go from the front of Audible's
    summary (Wayward Galaxy 2 - 'Audible wins' would have replaced the clean text with it).
    A series number shared with another work stays when the book's folder of that series has the same number (Northern Lights / The
    Golden Compass). English books: Hardcover's first-release year from ONE edition only when that edition is not a translation
    (hc_year_language_ok, one lazy edition query; The Crown Tower 2011 = a Polish paperback).
    Audible values are stripped (publisher 'Brilliance Audio ', title, subtitle, authors, narrators); a recent book's publisher with
    surrounding spaces is cleaned (lib_ok_).
    Chapter titles are written without control characters (abs_set_chapters; one Audible list had tabs). 'length matches Audible'
    asks the pauses first too (Fairy Tale: up to 10.6 s off). Library: 255 + 64 books carry length-only chapters (decision list).
    decide(): numbered own marks on the pauses with Audible's count -> Audible's names on the own times when all but one (or 10 %) of
    Audible's aligned starts sit at an own mark (Fairy Tale '01-36 Fairy Tale', 34/35).
    Subtitles that only name the kind of book ('A Novel', 'A Thriller', RE_GENERIC_SUBTITLE) go; chapter titles with control characters
    are rewritten clean (same times, source chapter_titles_cleaned).
    Hardcover: role credits are no search authors (Relict Pyramid 'Andrew Schmitt - translator'); hc_target_titles adds the part after a
    series-name prefix ('The Royal Ranger: The Red Fox Clan' -> 'The Red Fox Clan'; hc golden: Monarch now 'a-prince-out-of-time',
    Knights -> 'the-eye-of-divinity' with ratings).
    Write loops (changes.jsonl audit): a single chapter is not rewritten with Audible's single chapter (Guns, no review entry); the book
    step leaves genres the series task (genre_series) set last (journal_last tracks genres); identity overrides keep an earlier year.
    Genres are written only when the set changes (not for the order). title_series_tail(t, series, aud_title): '<Audible's exact title>:
    <any name>, Book N' with the book's own number goes too (The Skies of Pern: Dragonriders of Pern, Book 15 with ABS series 'Pern').
    Own series name IN FRONT with the own 'Book N' (user's open question (a), decided 2026-11-28 by his OK): 'The Godling Chronicles: The
    Reborn King, Book 6' / 'The Prydain Chronicles Book One: The Book of Three' / 'Lockwood & Co., Book Five The Empty Grave' -> the title.
    'Vol. N' (light-novel style: Tanya, Konosuba, Ishura) stays; never a format word ('Light Novel') as result.
    Also '<series>: <title> (Book N)' and '<series> Part N: <title>' (His Dark Materials).
    same_chapters(): Audible's list equal to the book's (count, starts within 0.5 s, titles) is not written again (Excalibur: 6 file parts
    rewritten on every run); since the night chapter run 2026-11-29 (F42) within 3 s (the list on the file's pauses), audio_chapters and
    chapter_check never write the aligned list the book has already (SAME_CH_WHY; the caller then never writes Audible's raw list
    instead - Excalibur, Eulalia!, How to Break a Dragon's Heart were rewritten on every run); chapter_check: the aligned list within 0.5 s - a start 1-3 s late cuts first words, The Bare Hunt - the old chapters 'moved' onto a replaced file by its own marks within 3 s - Catching Fire, Mockingjay moved by 0 s, 2026-11-29). An 'incomplete' review entry goes only when the file is as long as Audible's edition (5 min), not because its chapters fit (F50: The Last Threshold, Charon's Claw 110 min short, file 10 % fast). series_cleanup: an ADDED series whose name an existing series of the book holds as words with the same
    number is dropped ('Witness' #1 next to 'Tales of Witness (Malazan Universe)' #1).
    match_chapters anchor path: same count as the file's marks -> Audible's NAMES on the file's own times (HWFM 10: the -42.6 s shift put
    'Opening Credits' at 0 -> -21.8 s); abs_set_chapters never writes a list with a time below 0, an end before its start or starts going back.
    A trailing 'Audiobook' / 'Hörbuch' word goes when the rest is exactly Audible's title of the same recording ('Invent Audiobook').
    Co-author of ANOTHER recording (lib_ok_, title ~ Audible >= 0.9): added when that person is already an author of another book of the
    same series in the library (SERIES_AUTHORS; Dragons of Autumn Twilight + Tracy Hickman); Hardcover's role check still applies (co_late).
    ASIN plausibility 'wrong' (title off + runtime >5 min) is re-checked with the BOOK FOLDER title when that equals Audible's title: then the
    ASIN stays (asin_by_folder_title), and a NEW book with a shared narrator and runtime within 10 % takes Audible's title (Shadow and Bone,
    tag title 'Alina Starkov Trilogy', 30 min extras); the box-set number check then looks at the new title.
    is_boxset_title: 'X Trilogy, Book/Volume N' (one volume, no range) is no box set when 'trilogy' is the only box-set word (Dragonsong).
    Zero-padded 'Vol./Volume/Book/Band 0N' -> 'N' when Audible's title has the number unpadded (same recording, lib_ok_): Nowhere Stars,
    Haunted Bookstore; Shield Hero 'Volume 05' stays (Audible pads too).
  - Per-book state files (results, source_state, history, failed, recheck, Goodreads/Hardcover cache, cover_state) are MERGED on write (rw_json,
    2026-11-27): only keys this process changed since it read the file; a second process (Goodreads background, a docker-exec run)
    no longer drops the other's books (Moon Over Soho + The Lost Plot lost their results).
  - Authors (2026-11-27 Space Team): file tags name the narrator as author AND narrator; same recording (runtime to 2 min), Audible lists
    him only as narrator -> authors = Audible's (no review entry). Same rule as the swap / Of Empires cases: any book, not only new ones.
  - Authors (2026-11-28 Guns of Tanith): title and author swapped in the tags (ABS author = Audible's title, ABS title = Audible's author,
    same recording) -> Audible's authors.
  - Store preference (2026-11-28 Stone and Sky): when the current ASIN matches the file to 2 min, the preferred-store edition must match to
    2 min too (need_exact_rt) - an .com master 11 min longer is another edition, the UK ASIN stays. Also for an ASIN missing on .com
    (pref_miss): its runtime comes from the other stores first (one lookup, reused by the fallback).
  - Hardcover cross-check (2026-11-27 The Remaining 3 + 7): Hardcover book = another number of the same Audible series and fits only via an
    alternative title (main title < 0.95, has words Audible lacks) -> rejected; merged records list other volumes as alternative titles.
    The Hardcover search compares with the ABS series, else Audible's (hc_series: new imports have none in ABS yet).
  - Our own later writes (apply, symbol rewrite, library task; journal ts) are no 'manual update' (the symbol rewrite would have
    re-queued all 1917 books). A value the user UNDID is never written again by the script (`_UNDONE_VAL`), unless the user applies it.
  - Undo skips a field that changed again since (newer run / by hand) - `abs_undo.py --force` to override. abs_apply: the same field
    twice in one test run applies the final value.
  - Web UI e2e tests against the fake ABS: tests/test_webui_e2e.py (rename + undo, lock, symbol rewrite, remove ratings, apply selection,
    undo conflict, no inherited alert).
- 2026-11-09/10 library audit rounds 1-10 (user: 'the first series I looked at was wrong'):
  - Packs: Audible's range is the number ('1-2', also replacing a first-volume number); the audio file's own tags naming another volume
    drive a strict search (Arch Magus 'Pack 1' file = Pack 3); a title that is only '<series> #N' / has the series name appended /
    '(Unabridged)' / zero-padded numbers / 'Library Edition' -> Audible's title (same recording); subtitle = title -> Audible's or none.
  - Same-title volumes with different ASINs count as different books for a shared number; '04' -> '4'; a future or non-year publishing
    year -> the recording's year; Audible's subtitle '<series>, Book N' fixes only an OUTLIER number (#100 next to #1, #2).
  - Audible series named like the book's folder (same edition) is added; an unnumbered series Audible does not list whose books all sit
    in that folder goes. Descriptions that are Audible's summary of ANOTHER book are replaced (summary_index.json).
  - One spelling per narrator (library's most used); swapped author/narrator match crosswise in the search; author-only narrator is no
    evidence. ISBN of another language group or shared with another book counts as wrong (only a verified one replaces it; the book whose
    language fits the group keeps it). Genres: glued lists split, 'Audiobook'/'General' removed.
  - Chapters (MATCH_CHAPTERS, lock_chapters): Audible's chapters (Audnexus) for poor chapters (none, one, only numbers on both sides is
    skipped, > 30 s past the end) when the file length matches to 5 s, the file's own marks match Audible's lengths, or Audible's intro/outro
    explain up to 2 min. User 2026-11-24: a file WITHOUT chapters (none or one) of a verified recording takes Audible's chapters as they
    are when the length differs by <= CH_LOOSE_SECONDS (60 s; starts past the end dropped). Journal keeps chapter start/end/title; undo/apply support it.
  - tools/regress.sh runs at most 10 test containers at a time (REGRESS_JOBS); ~100 parallel containers disturbed the server.
  - ABS_BACKUP: at most one ABS backup per ABS_BACKUP_HOURS (24); 6 run backups a day had pushed every older one out of ABS's keep-limit.
  - Search fallbacks for messy file tags (2026-11-15): ABS title = Audible SUBTITLE ('The Half-Elf Demigod Part I' = Overlord 15);
    the book folder's title ('13 - The King's Secret - Narrator') when nothing was found (runtime ±2 min without a narrator); the ABS
    author being the candidate's narrator (author/narrator swapped or narrator in the author field) counts as author + narrator.
    Cover of a new book is also replaced when verified by author + title + runtime without a narrator tag; a kept cover is logged.
  - Series task `drop_duplicate_series`: one series twice on a book under two names with the same number - punctuation only, or one
    name's full words start the other's AND every book of the dropped name holds the kept one AND the kept one has own books.
    (First Law Trilogy / Mistborn Era 1 / Irwin's Journey stay - a fake-write test caught the first, looser version.)
  - Dashboard selection runs ('only new') set FOLLOW_UP_TASKS: series task + missing volumes run afterwards (they were skipped).
  - tools/run_round.sh: FOLLOW_UP_TASKS, FAKE_WRITE=1 (writes ONLY into the fake ABS: tests the library task after per-book changes).
  - Series labels (user 2026-11-15): a subtitle that only names the book's OWN series + its own number goes ('Discworld, Book 1',
    'Book 18 of the Spellmonger Series', '... (Defiance of the Fall, Book 5)' -> the rest) - last step per book, so no rule sets it again.
    Kept: other number, a sub-series the book does not hold ('Legend of Drizzt: Dark Elf Trilogy'), ranges. Series task
    harmonize_series_titles: 'series + number' titles take the form 3 of 4 (min. 4) of their series use. Library check 2026-11-15:
    806 subtitles + 9 titles, a fake-write full run vs. the old code differed ONLY there; a second run changed nothing back.
    Also per book (verified recording): a subtitle with the number of ANOTHER volume (Mushoku 5 with 'Vol. 20', System Collapse #7 with
    'Book 8') -> Audible's subtitle (blurbs, 'Light Novel' -> none); kept when ABS = Audible (sub-series numbers: Legend of Drizzt).
    Title = series name + subtitle 'Book N: X' (Dragon Heart, also 'Dragon Heart: Book 14') -> title X; not for taglines/labels.
  - Field loop 2026-11-15 (title/subtitle/narrators): last title step strips '(Light Novel)' anywhere and moves a genre tagline
    (': A LitRPG Adventure') to the subtitle; glued-subtitle cut never leaves only the series name ('Mushoku Tensei'). Subtitles:
    word/roman numbers and '(Discworld Novel 7)' count as own-series labels, marketing lines / edition labels / foreign text on an
    English book / a subtitle repeating the title go. Series task split_joined_narrators: 'A + B' narrator entry -> A, B.
  - Field loop 2026-11-15 (series/publisher/genres/description/chapters): a per-book Audible series that is only a SHORTER name
    (or an edition-marker variant) of a same-numbered series of the book is not added (covered_by_series; Mynoghra / Wax and Wayne /
    Pern publication order / Witcher Full-Cast were added and removed every run); '(Unabridged)' cut from Audible series names;
    series task tidy_series_entries (trailing spaces, lone ')', '01' -> '1'). English recording with a foreign/comic edition's
    publisher -> Audible's. Genres: comma lists split only when every part is a library genre, 'Ebooks', 'place : publisher' and
    foreign genres on English books go. Literal '\\n' in descriptions -> line break. Chapters ending > max(5 min, 3%) before the file
    are poor; Audible's are taken only when they cover the file (+-5%).
  - User decisions 2026-11-15: co-authors from Audible are added (same recording, the person has own books in the library: no pen
    names); '(Light Novel)' / ' Light Novel' leave series names (strip_series_format: Audible parse, canonical_series, series task);
    an ASIN in the ISBN field is removed; publishedYear = the BOOK's first release (Hardcover release_year, cross-checked, never after
    Audible's release); GENRE_MAX (web UI, 10): Audible's genres first, then the library's most used, single-book genres go (stable in
    one run; full books get no Audible genre re-added); number_shared_titles: 2+ volumes titled like (part of) the series name ->
    'Title, Vol. N'; shared descriptions (series task -> shared_descriptions.json) and wrong-language texts take Audible's summary;
    a subtitle with no word in common with the book (title, series, authors, Audible, description) = another edition's -> Audible's.
  - Test tools pick a free fake-ABS port (run_round: FAKE_PORT unset = free one, set but busy = abort; watch/source-state tests) and
    refuse RECORD_NO_LIVE=1 (it is a host list).
  - Genres and tags (user 2026-11-15): GENRE_MAX 6; one name per genre without '&' (Action & Adventure -> Adventure, Thriller,
    Short Stories, Graphic Novel; Sword & Sorcery stays); umbrellas go (Science Fiction & Fantasy, Literature & Fiction, Fiction);
    'Epic' next to 'Epic Fantasy' goes, 'Epic' alone stays (per book: not re-added next to Epic Fantasy); themes are English TAGS
    (_THEME_TAG: Dragons, Magic, Time Travel, Tie-In ...); order: main genre, specific ones, audience, broad (Adventure) last.
    manage_tags: genre copies leave the tags, lock_* and own tags stay, rating tags: only the HIGHEST level per source (Audible 4.5+ / 4.7+ / 4.9+, Hardcover 4.0+ / 4.2+ / 4.4+, 50+ ratings each), 'Full Cast' only when marked (full cast / dramatized /
    Hörspiel / GraphicAudio) or 5+ narrators, 'Audible 4.5+' from the rating block (>= 4.5 with >= 50 ratings, removed when lower).
  - refresh_own_fingerprints (end of every real run): books this run wrote get the fingerprint of their new state - otherwise the
    next run took our own genre/tag writes for manual updates (1884, 77 min on 2026-11-15).
  - ABS cron scans (every 30 min) that overlap a run overwrite our writes from the audio tags (cleared subtitles came back):
    wait_for_abs_scan before the book step and the series task, scan_gate (every 30 s, all workers) before books and library writes.
    The local ABS host is no longer serialized (ABS_PARALLEL=3); the per-host lock stays for Audible / Hardcover / Goodreads.
  - Web UI time left 2026-11-16 (webui/core.py _tail_eta): includes the tasks after the books - the time the last finished run of
    the same kind spent between its last book and the missing-volumes step, plus missing volumes (30 s + 1.3 s per expired Audible
    series list; its '… n/m series checked' lines refine it). The bar shows the whole run; a phase label replaces the book title.
  - Subtitles 2026-11-16: ABS fills an EMPTY subtitle from the audio file's subtitle tag at EVERY library scan (not only when a scan
    overlaps our writes). A subtitle that the file has as tag is never cleared (file_tag_subtitle) - else the same 41 ping-pong forever.
    Removing a tag from the FILE is not enough: ABS's AudioMetaTags.isEqual only compares tags still present, so the DB keeps the old
    tag; and absMetadata (metadata.json in the book folder) is read first. Fixed 2026-11-16 for the 41 books: file tag removed (backup
    /mnt/cache/abs_subtitle_backup_20261116), DB tagSubtitle removed with ABS stopped (backup absdatabase.before-subtitle-20261116.sqlite),
    then subtitle cleared via the API (ABS rewrites metadata.json; rescan only after ~10 s or it reads the old file).
  - Genres 2026-11-16: a product whose leaves are all themes / no genres gets the nearest real genre above (audible_result); the
    genre cleanup never writes an empty list. More '&' categories mapped (Mystery, Paranormal, Espionage, Fairy Tales, dropped).
  - Descriptions 2026-11-16: Audible's FULL publisher summary is only in the response group product_extended_attrs (live runs only,
    recordings keep the old query). Before, every 'summary' was the short merchandising text, so short/junk ABS texts (OpenLibrary
    'Book 1 of [..](link)', 'MacLeod Andrews (Narrator)') were never replaced. First live run replaces about 273 descriptions.
  - Speed 2026-11-16 (dry run of the whole library): the book step is bound by the Audible throttle (0.5 s per request), not by ABS.
    Search candidates come in one bulk request (aud_prefetch_asins), series member lists from series_members.json, the series task
    loads items in parallel: book step 10.5 -> 8 min, planned changes identical. Schedule '5 */6 * * *' (ABS scans at :00 / :30).
  - Check of the first big real run 2026-11-15: Hardcover's release_year can come from ONE wrongly merged edition (HWFWM 7 = 2006,
    Fellowship = 1937) or from another book found by an alternative title (Dragonsblood -> Dragon's Kin): the year is only taken from
    an ASIN/ISBN match or a close title AND when hc_year_plausible (an edition within a year, not a lone edition > 5 years before the
    rest). Import check 2026-11-29 (F41): a release_year LATER than >= 3 editions of an earlier year (Prince Caspian 1956, 39 editions
    1951) gives way to that earliest edition year (hc_editions_first_year, gated by lib_ok_); editions only later than release_year
    stay hc_year_plausible's case (translations). Case-only author variants ('XKarnation'/'Xkarnation') are merged by renaming the ABS author entry (per-book writes were
    repeated every run). Role credits with an em dash ('— Translator', '— Other') count as roles.
  - Loop 2026-11-15 part 3: review kinds 'nested' (book folders inside a book folder) and 'too_long' (audio > 1.5x Audible, > 60 min);
    genre synonyms -> one name (_GENRE_SYN, Audible's names; 'adult'/'Amazon' go), also per book (no ping-pong); a series set in the
    same run cleans the subtitle label at once; co-authors without own books -> review list (authors kind, decision remembered;
    REPLACED 2026-11-24: they are added automatically, also pen names - only names with a role (is_role_name: role_credits.json,
    or this book's Hardcover contribution role) stay out; the write waits for the Hardcover cross-check; review_sweep drops old
    'authors' entries and 'chapters' entries once the book has chapters);
  - Review list leftovers 2026-11-24 (user: solve them without manual work): a replaced wrong ASIN kept its new data (the check
    'found != asin' ran after asin = found: data dropped, strike, false 'asin' entry - 'Secrets of the Deep'); asin_plausibility:
    same author + title < 0.45 + runtime > 5 min off = 'wrong' (another book of the author: 'Phantom Deadfall' had 'Black Labyrinth');
    RE_FILE_JUNK drops bracketed release ids ('[66vbrM4]': letters AND digits, 6-12); same_recording: ABS 'Full Cast' / 'Various'
    = Audible's cast of >= 3 narrators when the runtime matches (+-2 min); Hardcover ASIN/ISBN link to another book -> title search;
    a mismatch with title < 0.5 and the same author is another book (no review entry, no rating); a description entry only when
    no text replaced it; review_sweep also clears 'description' entries.
  - Review list UI 2026-11-24 (user idea): every book entry has Apply / Discard toggles (marks kept per browser, keys A/D/U),
    'Process marked entries' sends both lists as JSON to /queue-decide (_queue_process: discards, overrides + ONE item scan,
    title/ISBN/authors via abs_apply - RunManager.start(after=[...]) chains the jobs; nothing changes while a scan runs).
    'Other': same-ASIN groups and duplicates get 'Hide' (other_hidden.json, id = ASIN + its books / titles + runtime:
    a changed group shows again; ?hidden=1 lists them with 'Show again'). Web UI runner counts script processes started
    elsewhere (other_script_pids) and finishes stale 'running' entries from their log.
  - UI pass 2026-11-24 (user: shorter, tidier, settings less cluttered, dark theme calmer): settings in 6 sections (core.SECTIONS:
    Connection, Scans = Run + Schedule, Sources, Metadata = Metadata + Series & authors, Notifications = + Calendar, System = Logs +
    Interface + 'Account and data'; SECTION_ALIASES keep old posts, JS maps old #hashes), rows = name + help left / control right,
    switches (input.sw), reset icon only when the value differs (no dotted 'default' text), SUBHEADS inside cards, DEPENDS hides
    rows while their switch is off; ADVANCED rows (set-once / fine tuning) only with the 'Advanced settings' switch (Sonarr-style).
    Overview: short library-check labels, checks without findings in one line, no duplicate Hardcover numbers. Run names shown in
    the UI language (app.run_label), singular counts, 'quick mode' trigger, journal times converted from UTC (filter dt), header
    'Next scan' chip (filter when), search right of the tabs; dark tokens: darker bg, quieter hairlines. Preview without internet:
    copy of the config + internal docker network + headless chromium (zenika/alpine-chrome).
  - Speed 2026-11-24 (quick runs 2.5-5.5 min, books only 15-30 s): library tasks load the full items 500 at a time
    (abs_series.load_full_items, POST /api/items/batch/get; single GETs only as fallback; fake_abs has the endpoint) - 60 s -> ~3 s;
    missing volumes ask the series ASIN that answered before first (76 dead alternate ASINs were asked in every run, an answer
    without a list is not cached) - every series still checked every run; a passed source check is reused CANARY_REUSE_MIN (60) min
    (source_check.json, never in record/replay, removed on a failed check; the breaker's own checks always ask).
    run status 'warning' when every failed book was a network error (web UI badge + reason).
  - tools/run_round.sh RECORD_NO_LIVE is a HOST LIST, not a flag ('1' matched every URL with a 1, web pages went live and were
    recorded -> golden deviations). For library-wide comparisons use mode 'replay' (nothing recorded).
  - Book folders: new ones are named 'N - Title {Narrator}' (user 2026-11-15; several: '{A} {B}' or '{A, B}'); the old
    'N - Title - Narrator' is still read. folder_narrators reads braces without a folder number too.
  - Loop 2026-11-15: 'new book' = not in history AND ABS addedAt within NEW_BOOK_DAYS (30) - never a whole first run. Manual update =
    newer ABS time stamp AND changed metadata fingerprint (meta_fingerprints.json; inode/path rescans stamp items too). Covers in original
    size (no '._SL1215_'; cover_state token 'ASIN@orig' upgrades old ones once). Identity switch applies once (identity_meta.json).
    Box sets also 'A / B / C' and 'Trilogie 1-3' subtitles. Selection runs (ONLY_ITEMS) never wait for Goodreads; long pauses are logged
    at once (log_pause, extra={'now': True} bypasses the per-book log buffer). SERIES_LIST_DAYS (1) web UI setting.
  - Moved-item guard (item_paths.json): ABS 2.x's folder watcher gives a NEW folder an existing entry when the inode matches, without
    checking that the entry's own folder is gone; Unraid /mnt/user (shfs) inodes are not stable, so stale stored inodes collide (Ambassador's
    Mission got the 'Orb of Cairado' entry, 2026-11-10). An entry whose path changed while neither title nor author word is in the new path
    is held back (not processed), goes on the review list ('moved') and a library scan restores the other folder's entry. Released when it
    fits its folder, the review is decided, or an 'identity' override exists. A confirmed other-book ASIN (identity) now also replaces
    publisher, year, genres, ISBN and the cover.
  - Outside ABS matches (import check 2026-11-25): ReadMeABook's 'RecentlyAdded' job (every 5 min) lets ABS fuzzy-match every new book
    without an ASIN - 478 matches in 1.5 days, 10 wrong (other volume with the same runtime, German/French edition, other narrator).
    The ASIN then looks like 'ABS (confirmed)'. Guards: `title_number_conflict()` = both TITLES are the same series title with another
    number AND ABS's own series number is the one in the ABS title ('Death: Genesis 7' vs 'Death: Genesis 3', 'Vol. 14' vs 'Vol. 1') ->
    search, same_recording() does NOT excuse it; no product of that volume found -> nothing taken, review 'asin'. NEW books: folder
    narrators ({...}, written by the import chain) that share no name with the product's narrators -> strict search for this recording
    even with a close runtime (existing books keep the old > 10 min condition). Checked on the live data: number rule 2 hits in 3010
    results (both wrong), narrator rule 6 hits in 966 new books (all wrong editions). Also: '[03] - Necropolis' = number_prefix;
    author 'By: X' / 'Written by: X' / 'Von: X' -> 'X' (abs_series.CREDIT_PREFIX_RE, library-wide author fix). tests/test_import_guard.py.
  - Chapters on the file's pauses (chapter_audio.py, 2026-11-25, user: as few books as possible with hand-set chapters): ffmpeg
    silencedetect (8 kHz, -40 dB, >= 0.6 s; ~20-30 s per 10 h book, nice 15, cached per file in cache/silences/) + Audible's list.
    A chapter break = a long pause (2-5 s), the first word ~0.8 s after its end. silence_align(): model file_t = s*(1+r)+o, pause classes
    {0.5, 1.0, p95, p98, p99} x tol {0.5, 1, 2}; accepted only with >= 80 % hits, binomial chance < 1e-12 and no rival offset > 10 s away
    (3-7 s rivals = the pauses before/after a spoken chapter title). decide(): no/one chapter -> Audible's on the pauses; own marks
    < 60 % at a pause (download split points) -> replaced; own marks at pauses -> kept (names only if they are just numbered). Needs the
    read-only mount /mnt/user/data/media/books -> /data/media/books (same paths as ABS) and ffmpeg in the image; without them it is off.
    abs_ratings: automatic for books without usable chapters when match_chapters() fails, also for an unverified recording (the pauses are
    the proof). chapter_check.py = web UI scan task 'Chapters' (kind 'chapters'): whole library / selection, Audible lists cached 30 days,
    books whose marks already sit at Audible's starts skip the audio. Real data: 5/9 review-list books aligned, 4 books with good own
    chapters kept, truth files max error 0.3 s, 0 false alignments in 156 cross pairs. tests/test_chapter_audio.py.
    piecewise_align(): fallback when one offset cannot explain it - up to 4 stretches of >= 4 chapters, each far beyond chance on its own
    (counted with the number of offsets it could pick), jumps <= length difference + 60 s (The White Song: 0 / -112 / -100 s, 40/40).
    chapter_check.py with CHAPTER_CHECK_PLAN_ONLY=true only counts (no audio read). Review entries of books deleted in ABS are dropped
    (review_drop_missing, listing before the moved-item guard). tests/test_review_missing.py.
    2026-11-26 after the first library test run (3035 books: 2090 fine, 125 planned, 521 kept, 296 not alignable): silence_align
    also starts from the rate the length difference implies (|dur/total - 1| <= 0.5 %); prop_align() = last fallback, chapter by
    chapter on the file's LONGEST pauses (top n..3n), next chapter around previous hit + Audible length x (file/Audible length),
    +-6 % (>= 20 s), leave-one-out drop of hits off the line through their neighbours (the last hit: through the two before it - the
    file may lack its end), >= 85 % hits, Poisson-binomial chance < 1e-12. Finds other speed (Charon's Claw 0.908x), missing end
    (Archmage -28 min), drift (Thud!): 116 of 290 failed books, 0 false in ~10500 cross pairs; truth files worst ~4-9 s (Audible's
    mark after the spoken title, the longest pause before it). decide(): own marks starting after the file end -> replaced; own marks
    > 3 h apart (file parts 'pt.1/pt.2') -> replaced; chapters_poor() also flags marks > 3 h apart (Reality Dysfunction 2 in 41 h).
    2026-11-27 drift_align() = 4th step after prop_align (decide + realign_own): free slow drift |r| <= 0.3 % when the file length says
    nothing about it (other intro/outro) - lines through a pause near one of the first 3 and one of the last 3 chapters, least-squares
    refit, chance x number of lines tried (Bonferroni) <= 1e-12, ambiguity check at mid-book. 30 of 145 cascade failures gained
    (Drizzt, Wizard and Glass, Illuminae, Pillars of the Earth ...), 0 false in 10979 cross pairs (other book within 3 % length).
    2026-11-27 coarse_parts(): numbered own marks >= 30 min each on average and Audible lists >= 2x as many chapters = download parts -
    Audible's numbered list is taken although it has no names either (decide + abs_ratings 'only numbered' path; Wings of Fire 1 + 7:
    8 / 7 parts of ~1 h vs 'Chapter 1-40' / '1-28'). Own numbered chapters about as many as Audible's: still kept.
    2026-11-26 (user): a NEW book (new_book) with not-poor own marks that do not sit at Audible's starts (chapter_check.classify rule:
    anchor_align miss, Audible >= 4 chapters) gets audio_chapters() in the normal run - the scan task no longer needed for new imports.
    Scan page: ONE 'Authors' box = AUTHOR_NORMALIZE + REMOVE_ROLE_CREDITS + REMOVE_EMPTY_AUTHORS as set in the settings (all three if none).
    2026-11-26 (user: 'as little as possible on the review list'): CA.loose_chapters = last resort for a VERIFIED recording
    (same_recording) with no/one/file-part chapters and a file within 60 s of Audible's chapter list whose pauses prove nothing (Snow
    Crash, Death of Kings, Good Omens, Four Past Midnight): Audible's list as it is, starts moved onto a pause within 3 s. REDOWNLOAD
    list `redownload.json` (redownload_flag/redownload_clear, real runs only): books whose FILE is the problem - chapter check: poor
    chapters no Audible list fits (not 'only numbered', not 'too few'), or aligned but Audible's story chapters missing at the end
    (>= 5 min; bonus/credits/excerpt chapters RE_EXTRA do not count); normal run: the 'incomplete' check. Read by the audiobook chain
    (redownload). Stale 'incomplete' review entries are swept when the chapter checks ran and no longer raise them. Runtime mismatch
    + another author (match_author False) = another book: nothing taken, not even ratings ('Imaginary Friends' had the ratings of
    'Confessions of an Imaginary Friend').
    2026-11-26 numbered download parts: CA.numbered_parts() = >= 3 marks that differ only by numbers ('And Another Thing 1-9', 'Neuromancer -
    02', 'The Warded Man 02 of 16', '002-200 Billy Summers') = no chapter names (chapters_poor 'only numbered ...' too); decide(): such marks
    with Audible's (aligned, proven) longer list -> Audible's; generic own marks all at Audible's aligned starts (+-5 s) with a longer Audible
    list -> Audible's finer named list. Library dry run chapdry5: 138 planned (107 download parts), 39 for a redownload.
  - Title = only the series name (2026-11-26, 'Ends of Magic' #4 = 'Anarchist', file tags; runtime 8 min off = no same_recording):
    title_is_series_name() - the ABS title equals its own series name, Audible files the product under the same series AND number,
    Audible's title does NOT start with the series name ('Beware of Chicken: A Xianxia ...' = marketing, kept) -> Audible's title
    (author must match, runtime within the normal tolerance). Library check: 7 books (Ends of Magic 4/5, Completionist 4, Good Guys 13 ...).

  - F940 - F945 (2026-12-23, review of all 9,977 descriptions, funde.md section 5). Two places: `tidy940()` inside `build_description` (every write of a text, also a new import;
    `tidy=False` = the text is locked or only ratings are written) and `ebook_meta.texts_pass940` (every full run over the listings of both kinds, once more for the books of
    this run; no source requests, only an ABS read for a book that gets a write). Journal sources `desc_tidy940`, `desc_source942` (both in `brake.EVERY_RUN`).
    F940 escaped tags opened (`&lt;p&gt;`; only formatting tags, '<3' stays). F941 Open Library tails, `[x][1]`, stars, underscores, rules, 'EDITORIAL REVIEW:', jacket notes
    ('f***ing', footnote stars, '*****' behind a quote = five stars stay). F942 shop pages (`shop_parts942`: 'From Publishers WeeklyThe ...', glued headers): the first real blurb
    stays alone; without one the reviews stay, without header and rights line. F943 '\ufffd' only where it is certain (other edition / a word the library knows).
    F944 `cut944`: ends with a word no sentence stops with; '... make the choice for her...' is a cliffhanger, NOT cut (the first list with 'her', 'hat', 'was' hit 60 whole texts);
    `continues944`: the other text goes on inside the sentence; `limit944`: an e-book text of 880 - 1000 characters ending '...'. F945 more languages in `text_language`, asked only
    when the old answer is None. Sources: the other edition (same folder, else the only one of that title + author + language), then the kept Hardcover answer (F855).
    The candidate must be free of every fault itself, else both editions flip. `audible_broken944`: Audible's own cut / press summary never takes the whole text back.
    A text shared by volumes is replaced only when a source has another one, never cleared. Dry run: 192 books (146 tidied, 46 from a source / the own text), second run 0,
    the same result in reversed order. Review 2026-12-23: a good text is not exchanged for one that is no longer - `trim944` takes only the cut sentence off ('Talking to Strangers',
    'Into Thin Air'), `limit944` needs a version of the same text ('Daemon' stays); a blurb under 600 characters keeps the first trade review behind it ('UR', 'The Wizard Hunters');
    'listeners' as the only word about a recording becomes 'readers' in an e-book; star lines = bullets; texts over 20,000 characters are left alone (regular expressions).
    `descriptions_checked.json` (texts_memo940): fingerprints of the books with nothing to do, 25 s -> 2 s per run; new with every code change and every month; a held, refused or
    undone write is never in it.
- Speed of the run after an import (F950 - F956, 2026-12-23; up to 60 a day, 4 - 5 min each). Same results, less waiting - keep it so when adding a pass:
  - F950: pure text functions (fold, core_title, series_key732, author_key, fold_accents ...) answer from memory (`text_cache950`) - they must stay pure (no
    global table that changes during a run). `_quick950` = SequenceMatcher.quick_ratio. No scan "every book against every row" - build an index first.
  - F951: `TimeoutSession` answers a whole library listing from memory while this process wrote nothing to ABS and it is <= 45 s old. A listing with other
    params is always asked: load the stock with `{}` or `{'limit': 0}`. An empty or cut answer is not kept, a 404 of a single book ends the kept listing, the series task (collect_records) always loads afresh. Changes by others (you in ABS, a scan) show up to 45 s later; writes read the book itself.
  - F953: genres that abs_update refuses (genre_blocked756) are no change in series_genre_fill - they were reported in every run and never written.
  - F954: a cover on ebook_cover_check.json searched in vain is due after 1, 7, 30, 90 days (`cl` in ebook_state.json), at once when its entry, file size, audiobook twin or Hardcover book
    changes, and in the next run when a source did not answer. F955: the Audible series search of e-book-only series is kept SERIES_LIST_DAYS (`eb730|` in the
    series member cache), a new volume asks at once. F956: a scan of ABS is polled every 2 s in the first minute.
  - F1040 - F1048 (2026-12-23, offline 77 -> 47 s for an import run without its network part, same writes and state files):
    - F1040: read changes.jsonl (250 MB) with `journal_lines(path, '"cover"')`, never line by line; blocks, no mmap (a shortened file would end the process).
    - F1041: `_desc_cache1041` = F950 for long texts; only pure functions of ONE text. F1042: `tune_process1042` (room for 16,384 patterns, rarer garbage search).
    - F1043: `ebook_meta.items()` parses a kept listing once and gives every caller its own copy. F1044: Hardcover's kept answers are read once per run (`answers1044`),
      cheap tests before merge_check / the double-series check, `known_genre_keys` compares AUD_GENRES at every call.
    - F1045: a write to one book (`/items/<id>/media` or `/cover`) makes only its library's listing old; every other write, or an unknown book, all of them.
    - F1046: ebook_snapshot.json and hardcover_cache.json are written compact; state files (results.json ...) stay readable.
    - F1047: audiobook covers searched in vain before: REPEAT1047 = 3 per run by day, up to 25 at 00 - 06 h (night1047: the scheduled run of 00:05); first searches and the books of an import run as before.
    - F1048: a log line stands BEFORE every step of more than 10 s (cover search, new e-book texts, e-book passes, full check) - keep that for new passes.

- Web UI: keep texts short (help texts <= ~100 chars, user 2026-11-15: human readability first). Series and missing volumes are ONE page (series.html, two views). Screenshots: tools/ui_shots.sh <snapshot> <port> name=/path ... (FULL=0 = viewport only); never commit them (private data).

## Testing
- **Work copies** only with `tests/private/deploy/wk.sh new|check|done|list <name>` -> `/mnt/dl_cache/claude_work/abs_ratings/abs_work/<name>`, NEVER a folder directly in
  /mnt/dl_cache: Unraid makes a share of every top-level pool folder (2026-12-22: 66 `wk*` folders in the share list). `done` right after the package is
  live and verified; it refuses while code exists only there. Review agents get a path under abs_work too. Gate: `tests/private/deploy/gate.sh <name> <number>`
  (with `msg_n<number>.txt`), then `deploy.sh`; the old gateNN.sh are history.
- **pytest:** `tools/pytest_all.sh` (one process per test file; also step 2a of the gate).
- **Corpus cleanliness test (2026-12-11, offline):** real Audible books as fresh chain imports. `tools/corpus_fetch.py` (ONE sequential
  process, api.audible.de/.com only, >= 0.6 s; category tree -> min per leaf + proportional fill; `--split train|holdout` by ASIN hash 2:1,
  never overlapping; pool.jsonl + recordings in /mnt/dl_cache/claude_work/abs_ratings/abs_corpus/<name>; `--fill-misses <run>` fetches what a replay missed, e.g.
  series relationships + member lists) -> `tools/corpus_run.sh <corpus> <split> <run> [chunk] [jobs]` (tools/corpus_items.py builds the
  items; containers `--network none`, REPLAY_DIR, fake ABS + library snapshot; FAKE_WRITE=1 = writes only into the in-container fake ABS so
  the library task sees the per-book changes - DRY_RUN alone keeps 'Audiobook' etc.) -> `tools/corpus_eval.py <run>` (clusters by rule +
  pattern, `--json`, `--sample N`, `--compare old.json`, `--golden-out/--golden`). Plausibility rules: `tools/plaus_rules.py`, shared with
  the hourly import check (tests/private/import_check/imp3.py). Hardcover / Goodreads / chapters are off in the replay; EMBED_SIM=true (F644) = the file-tag
  subtitle guard decides like a live quick run with EMBED_NEW_BOOKS on.
- **Messy-start corpus (2026-12-14):** the clean corpus starts every fake import from CLEAN Audible data (~0.4 % errors), real chain
  imports start messy. `MESSY=normal|hard [MESSY_SEED=N] [MESSY_ONLY=a,b] tools/corpus_run.sh ...` -> tools/corpus_items.py --messy:
  tools/corpus_mess.py mutates the START values (metadata + file tags; folder + truth stay clean; rates measured on the live journal's
  first entries of the 1,223 chain imports 2026-11-26..12-14: language empty 85 %, year empty 55 % / full date 6 % / later year 5 %,
  genres raw shop root 10 % / glued tag string 5 % / empty 7 % / ladder leaves 6 % (else 'Audiobook'), title '(Unabridged)' 7 % /
  Audible series label 8 % / 'Series NN - Title' 2 % / subtitle glued on 3 %, subtitle = series label 1.5 %, role-credited extra author
  2 %, co-author missing 2.5 %, author / narrator respelled 2.5 %, narrator as / plus author 0.5 / 1 %, narrator missing 1 %, series
  only in the folder 3.5 %, odd series name 4 %, ASIN empty 5 % / ISBN in the ASIN field 1 %; 'hard' ~2-3x). Truth per item in
  chunk_NNN_truth.json (item ids 'corpus-m<hash>', never the ASIN). `tools/corpus_eval.py <run> --auto [--ref <clean run of the same
  corpus>] [--fail-list N] [--auto-json F]` scores every book against the true Audible product per field (title / subtitle / authors /
  narrators / series name + number / language / year / ASIN; genres gross only) with the accepted cleanups normalised (calibration on
  clean runs t2_c1 / t2_pc1: 0.6 % / 0.6 % books with an error; also flags ALL-CAPS kept, a translated-title bracket kept, a series
  label as subtitle); soft kinds (extra series, a 2nd Audible series or co-author missing)
  are listed, not counted. A messy run asks Audible far more (language empty -> other stores + searches; ASIN gone -> searches):
  `flock /mnt/dl_cache/claude_work/abs_ratings/abs_corpus/net.lock ... corpus_fetch.py --fill-misses <run>` (all api.audible.* stores since 2026-12-14; the
  www.audible.* HTML fallback is never recorded) and replay again until the misses stop shrinking (t2: 15.8k -> 2.8k -> 0.8k missed
  requests after 3,000 + 1,618 fills; error rate 23.8 % -> 5.7 % -> 2.8 %: score only a well-recorded run; --max-chunk-misses N). Popular sets: `corpus_fetch.py
  --select-only --split any --popular --name popN` (most-rated first, <= --per-leaf-cap per leaf, --classics-frac from titles with
  several editions in the pool). corpus_fetch.py refuses to write corpus_<split>.json without an explicit --name.
  tests/test_corpus_messy.py.
- **Real-import replay (2026-12-14, offline):** the corpus starts every book from CLEAN Audible data, real chain imports arrive messy (narrator
  in authors, ISBN as ASIN, raw genres, full dates, Hardcover fills). This test replays every REAL import (Audiobooks + Non-Fiction, added since
  2026-11-24) from its ORIGINAL state and compares with the current (known-good) state. Data in /mnt/dl_cache/claude_work/abs_ratings/abs_corpus/realimp.
  1. `tools/realimp_extract.py` (READ ONLY, inside absRatings, busy gate first, never 02:30-05:30; docker cp snapshot.json/journal.json out
     to snapshot_live.json/journal_live.json, then rm -rf /config/_realimp_tmp). 2. `tools/realimp_items.py --dir /r --dataset` -> dataset.json
     (original = per field the 'old' of the FIRST journal entry, else current; expected = current; gold = manual journal / lock_* / manual_fields /
     field changed outside the script; embedded books lose their raw file tags -> rebuilt from the original metadata). 3. `tools/realimp_run.sh
     <run> [chunk=30] [jobs<=6] [replay|record]` (KEYS=<file>; replay with the SAME chunk size + keys as the record run, else misses): fake ABS = the CURRENT library with the chunk's books replaced by their original state,
     FAKE_WRITE=1, Hardcover ON (replayed from the recordings like Audible; HC_FULL_QUERY=1 = the LIVE Hardcover queries with release_year /
     editions / tags / roles - the only hook in abs_ratings.py, the regress recordings keep the old query), Goodreads/chapters off, RUNS=1
     (tools/round_entry.sh RUNS=N runs the script N times on the same fake ABS; a record run needs the same N). `record` (HC_USED=<live hardcover_usage
     today> required, HC_BUDGET, DEADLINE) = ONE sequential container per chunk under flock /mnt/dl_cache/claude_work/abs_ratings/abs_corpus/net.lock, RECORD_REUSE,
     entry tools/realimp_record.py (Audible API 0.8 s, web 3 s, Hardcover 1.2 s per host, Hardcover 429 = stop; ENTRY_PY of round_entry.sh);
     newest imports first, continue later with a new run name (known answers are reused). 4. `tools/realimp_eval.py <run> --md --tsv --json [--max-chunk-misses 0 = only fully recorded chunks, F681]
     [--complete-keys]`: per book + field replay vs expected, directions kept_original / replay_changed / both_differ, clusters with examples,
     gold separated. Every diff NEEDS REVIEW (replay bug OR a still-wrong live value). Limits: raw chain file tags are gone for embedded books,
     chain edition swaps / folder renames / library moves are not undone, books without full recordings replay with HTTP 599 answers,
  Audible still uses the recording query (no product_extended_attrs: short descriptions), Goodreads (live background mode) is off,
  later live runs / hand reviews are ONE replay run, and the replayed code is newer than the code that imported the book.
- **Undefined names:** `tests/test_namecheck.py` runs `tools/namecheck.py` (symtable; XCHECK=1 = cross-module attributes / imports) over the main modules; a false positive goes to its WHITELIST with a reason.
- **Regression gate (mandatory):** every change to matching, series or author logic runs `tools/regress.sh` before it is kept (12 s: syntax, synthetic unit tests `tests/test_authors.py`/`tests/test_series.py`,
  whole-library series+author decisions vs hand-verified baseline `tools/lib_check.py`, all golden rounds replayed from recordings). A deviation is judged by hand:
  wrong -> fix the rule; better -> update golden/baseline with a note. Private data (snapshot, recordings, golden) lives in git-ignored `tests/private/` (repo is public).
- Live batches: always `REUSE=1 LIVE=1` (tools/run_round.sh; F345/F350: without LIVE=1 a REUSE run sends nothing live): without it live answers OVERWRITE existing recordings and the golden replays drift (2026-11-05: batch 13 broke because Audible changed a runtime).
- Always start with `DRY_RUN=true`. The single best debugging artefact is `logs/debug_latest.log`
  (settings, full log, all planned changes, report summary, state file sizes).
- Single book: `ONLY_ITEMS=<libraryId>_<itemId>` (web UI: problem page → "Erst als Testlauf").
- Full library dry run: `REFRESH_DAYS=0 BATCH_SIZE=2500 GOODREADS_ENABLED=false` (~3 h).
- Before a real run: ABS backup (`ABS_BACKUP=true`, done automatically by the web UI setting).
- Unit tests live in `tests/test_*.py` (pytest, mocked `requests`/ABS); the web UI is also tested end-to-end with a fake ABS (Flask) + Playwright.
- CI (`.github/workflows/docker.yml`): the tests that need no private data run on every push / pull request; the image is only built when
  they pass. `tests/test_global_state.py` fails when a new module-level dict/set/list appears in `abs_ratings.py` (thread safety, see
  "Parallel books") - make it thread-local (`_TLDict`) or, if it really is run-wide, add it to the test's allowlist with a reason.

## Running
- Container: `docker run -p 47823:47823 -v /mnt/user/appdata/audiobookshelf/abs_scripts:/config ghcr.io/xroguel1ke/abs_ratings:latest`
- Web UI without Docker: `pip install -r requirements.txt && CONFIG_DIR=/path/to/data python -m webui.app`
- Script without UI: env vars (ABS_URL, API_TOKEN, LIBRARY_IDS, DRY_RUN ...), `DATA_DIR=/path/to/data python abs_ratings.py`.

## Open work
All STATUS items are done. See docs/STATUS.md. Next: the user's first real
full run (test run first, apply selectively), done: merged into main 2026-11-09.

## Counting batches (user rule – do not weaken, do not change without the user's explicit OK)
- Every counting batch = **100 NEW library books** (never in an earlier counting batch) + **60 EN + 20 DE synthetic books** (real Audible products NOT in the library, fresh seed each batch). **When no new library books remain (since 2026-11-04): 100 EN + 80 DE synthetic books** (user decision; reusing library books is pointless). Hardcover batches use the same mix (Hardcover ON).
- Books that pass go into `tests/private/golden.json` / `tests/synthetic/` (regress gate). After every rule change the whole golden list is replayed (`tools/regress.sh`).
- Streaks: Audible 4 clean batches in a row, Hardcover 3 clean batches in a row. Any fix resets the streak. Never count a batch with a weaker mix.

## Open items
- **EMBED_NEW_BOOKS (user decision 2026-12-06, built p45, default ON):** at the end of a quick-mode run (QUICK_RUN, real run, no record/replay)
  abs_ratings.embed_new_books() lets ABS embed the metadata (POST /api/tools/item/<id>/embed-metadata?forceEmbedChapters=1&backup=1, wait for
  /api/tasks max 30 min, POST /api/items/<id>/scan) for books of the run added < 24 h ago (cache, before the mover) with ABS ASIN set, no OPEN
  review entry (any kind but 'hardcover', review p46), no subtitle KEPT by the file_tag_subtitle guard in this run, not in embedded.json, no m4b catch-up lock (EMBED_LOCK_FILE; not mounted
  in the container = check skipped), no unfinished ABS task. Journal field 'file_tags' source 'embed' (abs_undo skips it); failures in
  cache/embed_tries.json, max 3. quick_poll starts another quick run for a checked book once it is ready (ASIN came, entry closed). The
  file_tag_subtitle guard CLEARS the subtitle (embed_clears_subtitle) when the book is embedded in this run, else it keeps it as before.
  The embed's new file size goes into cache/chapter_files.json (no chapter run for a 'replaced' file). After ABS took the embed a failed
  rescan / the 30-min timeout counts as embedded + warning (a re-embed would overwrite the backup=1 original). One-off embeds outside
  quick mode: `python /app/embed_new.py --refresh-prints [--dry] --keys-file /config/keys.txt` (fingerprints only, no script running).
  Live 2026-12-06: ABS removes the subtitle tag when the ABS subtitle is empty; the item keeps id / ino; the rescan refreshes metaTags.
- **Embed metadata into files (user decision 2026-12-03, start ~2026-12-10..17):** ABS keeps reading file tags (audioMetatags ON - tags-off shadow test: ~equivalent, not clearly better; report in appdata/.backup/abs_shadow_test_20261203/report). Build a WebUI switch 'write metadata into the files of new books' (default OFF) that triggers ABS's own embed-metadata via the API with backup, only for new books with final verified metadata (on the cache, before the mover; journal; scan gate) + the ~41 conflict books (fields the script empties that ABS refills from tags, file_tag_subtitle guard). Test first on 1-2 books: emptied fields cleared in the file? item identity after the inode change (inode-takeover issue)? The chain copies new imports instead of moving them (agreed in hoerbuch_kette.md 2026-12-03 22:20/22:25 - coordinate go-live). The user embeds the rest of the library himself via ABS (~1.5-2.5 TB, 15-30 h array writes). Prepared: tag-ASIN fallback patch (scratchpad p8, F480+) for a later tags-off.
`docs/STATUS.md` is the single list of ALL open items (task + user requests) with state. Update it after every batch/chain and whenever an item changes; read it before choosing the next task.
- 2026-11-26 ONE list for the audiobook chain (its proposal): `review.json` (export_review, end of every real run / chapter check) = redownload
  entries (fix 'download') + open review entries ('download' for chapters/incomplete with ASIN, else 'user'). The chain writes
  `redownload_status.json` in /config ({key: {status: searching|not_better|replaced|no_asin|skipped, note, ts}}). Review page
  (core.chain_split): redownload books fold into 'the chain takes care of these'; no_asin ones are shown to the user (F1118: 'not_better' / 'skipped' no longer, the chain goes on looking).
  A normal run clears a redownload flag when the chapter checks ran and the chapters fit (incomplete only when as long as Audible's).
  title_is_series_name: 'The Remaining' + Audible 'The Remaining: Trust' (#7) = the real title (taglines 'A ... Novel' etc. still not).
  chapter_check.complete(): a file at most 5 min shorter than Audible's edition drops its open 'incomplete' review entry (chain-replaced
  books stayed on the list and in review.json: The Companions, Emily Wilde, Threshold).
  Replaced audio files (2026-11-26: the chain swaps files in place for quality / completeness; ABS keeps the OLD chapter times, up to 6 min
  off): cache/chapter_files.json = audio fingerprint (CA.file_print: size|length) per book at its last real chapter check. web UI quick_poll
  stores it on first sight and starts a 'chapters' run for books whose fingerprint changed (once per new file, not with DRY_RUN).
  chapter_check: changed file (or CHAPTER_RECHECK=true) -> no fast path, the pauses decide; old chapters at < 60 % of the pauses are moved (F536: only when they fit Audible's starts before or the length moved > 2 s - a re-tag is no swap)
  onto the new file (CA.realign_own: as strict as Audible's list; CA.realign_on_marks: the new file's own marks follow the old chapters with
  a locally steady offset, 'Snow Crash' +22 s) or go to the review list. Kept marks whose last chapter only ends after a complete file
  (Audible +-5 min): the end is cut ('Stardust'), no redownload.
  chapter_check.settled(): chapters that fit the file (again) drop the 'replaced_file' review entry ('Forever Peace': the chain restored the
  old file); a chapter TEST run adds no review entry (2026-11-26: a dry run's Snow Crash entry reached the chain via review.json).
  _add_review: an entry that was 'obsolete' (swept / book gone) and is raised again is reopened (Forever Peace' second swap stayed off the list);
  user decisions (accepted/rejected) stay as they are.
  narr_respell/narr_variant: the same recording's narrator spelled a little differently in ONE word (same first letter, <= 2 edits), also
  when the other narrators already match ('Rebel': 'Stephen Kaplan' -> Audible + folder 'Steven Kaplan'); library check: only Rebel.
  Genres 2026-11-27: 'Humor & Satire' is a synonym of 'Humorous' - so normalize_genres splits the file tag 'Literature & Fiction, Humor & Satire'
  (Space 1969; the only glued entry of that kind in the library) into umbrella (dropped) + Humorous.
  new_book_title_ok 2026-11-27: Audible's appended words without a number are the title (not marketing) when the folder names exactly
  them ('Space Team (Unabridged)' + folder '08 - The Time Titan of Tomorrow' -> 'Space Team: The Time Titan of Tomorrow').
  F1030 (2026-12-23, user: 'I, Claudius' has no / a bad cover): calibre 0.7's placeholder (brown, teal, sand, blue books; the EPUB's own "cover") passed as 'portrait' for audiobooks and as
  decent for e-books. `ebook_meta.calibre_old1030()` = 16 x 16 grey fingerprint of its middle (limit 14, nearest of 9,824 stock covers 46); `cover_verdict853` and `cover_bad750` both say
  'calibre placeholder' (also for the later drawing and small ones), so the wide search runs; `again1030()` looks once ('cp' in the e-book state) at every e-book cover whose format search waits (up to 90 days), a placeholder is due at once; `portrait_from_square750` makes no artwork of a WRONG853 picture; audiobook covers judged 'portrait'
  before ('cp' missing in audio_cover_state.json) are looked at once more. tests/test_f853_audiobook_cover.py
  F1031 (2026-12-23, false order: 'The Early Cases of Hercule Poirot' (#43) names itself 'Poirot's Early Cases', which the library has as #38): `ebook_content.same_title()` = one author and, without
  the words of the series, articles and genitive s, the same words in the same ORDER and the same numbers, never collection = part ('Of Dawn and Darkness' / 'Of Darkness and Dawn' and 'Nova Terra:
  Greymane' / 'Titan and Greymane' are different books; all 154,175 pairs of one author: only the Poirot pair is left). Such a title counts as the book's own. The recording label of a series
  ('Harry Potter (Full-Cast Editions)') does not count when volumes are compared. VERSION 2: 'wrong' and files < 48 h old are read again at once, older 'unclear' ones at night. tests/test_f1000_ebook_content.py
  F1032 (2026-12-23: 'I, Claudius', read by Nelson Runger, had the cover of the BBC radio play): `find_cover853` takes our reader's entry first, then one that names nobody; a radio play's cover never
  stands on a reading (`drama1032`); another reader's / an abridged one only when Apple Books, the e-book twin and Open Library all answered and have nothing - state 'another reader', searched
  again after 7 / 30 / 90 days, any fitting cover replaces it. ebook_cover_check.json, code 'READER' = the cover names another reader: searched at once, the present picture stays when there is
  nothing better (code 'WRONG': a third reader's cover may come). A picture rejected by an entry is remembered ('no' in audio_cover_state.json) and never taken again.
  `again1030()` looks at up to 1,500 waiting e-book covers, at most 90 s of a run. tests/test_f853_audiobook_cover.py
  F1049 (2026-12-23 09:20, ABS updated itself in the middle of an import run: 'Could not load the library ... books NOT processed'): `TimeoutSession` asks a library LISTING again after
  3 / 7 / 15 / 30 s when the connection is refused or cut or ABS answers 502 / 503 / 504; a time-out, every other request and every write are not repeated. After one minute in vain (_DOWN1049) the following listings are asked once only, for 10 minutes or until one answers. tests/test_f1049_abs_restart.py
  F1050 (2026-12-23, 'Dark Lord' got 1998 from Open Library, another book of this name, instead of 2005): an edition / franchise label ('...: Star Wars Legends') does not make Hardcover's
  year weak when it is the earliest AND the clear main year of its editions (`main840`: 3+ and half of all; 11 x 2005, 2006, 2025) - written as 'year_hc_ed840'. A reprint's entry (2011, 2012) stays
  weak. `year_backfill690` judges a year last written as 'year_ol697' against such an entry again (full runs), so the book corrects itself. tests/test_f1050_label_year.py
  F1060 (2026-12-23, 'Die Seiten der Welt': one e-book lay loose in its series folder, ABS then showed three other volumes as missing): stock_check.py counts `hidden` (a listed book
  inside the folder of another listed book: the files are there, NEVER delete the entry, move the loose file) and `missing` (entry without files). tests/test_f796_stock_check.py
  F1061 (2026-12-23, 'Kidnapped' read by Mark Smith got Jim Weiss's, then Nicholas Rowe's cover): `ours1061()` - an Apple audiobook that names no reader is ours only as the one recording
  that can be ours or the one of our publisher; with several it is another reader's (last resort, searched again). Ours as mere lettering comes after a real book cover. tests/test_f853_audiobook_cover.py
    Review: the publisher is compared with the ℗ part (the © part is the text's owner), never the author or a bare 'Audio'; up to 4 unnamed entries with one and the same real picture are one
    recording listed twice; a guess with a picture goes before lettering; `square_cover896` does not replace a real portrait cover by our lettering when there are other recordings.
    stock_check `hidden`: only below a book that is there itself (an entry left over after the loose file was moved hides nothing).
  F1070 (2026-12-23, 'Mostly Harmless' read by Douglas Adams got Martin Freeman's cover, 'Orphans of the Sky' Graham Halstead's, 'Red Rabbit' Dennis Boutsikaris's): before an Apple entry that
  names no reader counts as ours (`find_cover853`, `square_cover896`) `heard1070()` asks Audible who read this book: one search on .com / .de, .co.uk only when .com names no recording. Only our
  reader or nothing there = ours; other readers too = ours only when publisher + date (45 days) fit our recording better; only others = another reader's (last resort, F1061), unless the entry is
  our publisher's and not theirs, or the one other recording has our length to 0.5 % and is this entry's (Nadia May = Wanda McCaddon). Audible silent = nothing is written, the book is searched
  again in the next run; after two failures it is not asked again in the run. After three days of silence ('q0' in audio_cover_state.json) a book without a real cover no longer waits: 'cannot be told'. Answers are kept 60 days in audio_readers1070.json.
    'Red Rabbit': Audible has only our reader, the picture still names another: with only our reader there, no fitting publisher and dates more than 45 days apart it cannot be told = last resort. The
    45 days rest on two books (Taran Wanderer 33 days: right, Red Rabbit 66: wrong). Covers set before F1070 are not looked at again. tests/test_f853_audiobook_cover.py, tests/test_f896_side_bars.py
  F1080 (2026-12-23, e-book 'The Case-Book of Sherlock Holmes' stayed without a year): F1014 compared Wikidata's LIST of years with one year, so every stored entry was a contradiction.
  `wd_other1080()` takes each entry's earliest year. tests/test_f1010_publishers.py
  F1081 (2026-12-23, e-book 'Episode III: Revenge of the Sith' went 'Star Wars' -> 'Star Wars Legends' -> 'Star Wars' in every run): canon or Legends is decided once per work. Audible's numbered list
  makes the audiobook canon (franchise_kind692); the e-book has no Audible record, went by its year 2005, and the twin step wrote the audiobook's back. F934 gave the e-books' pass the audiobook's umbrella
  from the listing, but a run for one new book lists only that book's library - every run for a non-fiction book turned it round. Now the audiobooks' franchise pass writes down what they stand in
  (`kinds_out`), the e-books' pass takes it (`twin_kinds`: folder first, then title + author, sub-series too); None = the audiobooks could not be read, an e-book keeps its kind. MF.UMBRELLAS is gone.
  Stock: 128 franchise e-books, this was the only pair the two rules disagreed on. tests/test_f1081_one_kind_per_work.py
  F1082-F1088 (2026-12-23, the rest of the main fields; `main_fields.stock1082()` judges a work by what the stored answers of BOTH editions prove, so the editions never get two answers; guard() keeps
  it: 'was', 'so1', 'off', 'noau', 'worlds' in main_fields924.json; 25 books changed, a second pass of all steps writes nothing). tests/test_f1082_open_points.py
    F1082 non-fiction 'Collapse: How Societies ...' without a subtitle: apart as Audible's record says, the e-book as its audiobook has it, without one when Hardcover's address is the title alone. What
    Audible itself writes in one ('Cicero: The Life ...') stays in both editions. Never novels ('nova-terra' is whichever volume came first).
    F1083 'Soul of an Octopus', 'Making of the Atomic Bomb': the article only when Hardcover AND the book's own text write it, three words or more. Hardcover alone errs (First King of Shannara).
    F1084 a subtitle that is only a world (behind the colon of three or more series, two words or more: 'Warhammer 40,000') or the title of another volume, i.e. with another number ('Eragon').
    F1085 'Tigana' #1, 'Die unendliche Geschichte' #1: the series is only the book's name, Audible's verified record and Hardcover's entry both name none (F931 had those without a number) and it was first published 15 years ago or more.
    F1086 'The Maze Runner Files' beside 'The Maze Cutter' (both #6): the number goes when a source gives it to the other work and Hardcover lists this one in the series without a number.
    F1087 'Passagier 23' (radio play): a co-author only the recording names, who has no other book here and whom Hardcover's entry does not know, wrote the play, not the book - off in both editions.
    F1088 (`ebook_meta.omnibus1088`, in number_pass880) 'A / B / C' with Audible's subtitle '<series> Trilogie 1-3' gets that range.
  F1089 (import 2026-12-23 'The Force Unleashed', subtitle "[Tagged By 'Pamar']" from the file): who tagged / ripped / encoded / converted / uploaded / scanned / proofed / posted the file (English and
  German) is no subtitle: the bracket goes from title and subtitle, a subtitle that is nothing else goes whole (`main_fields.no_credit1089`, in clean_subtitle = every write and the stock pass; when a
  scan brings it back from the file it goes again). The import kept it because F666 wanted a shared narrator and the tags named only the publisher; it now takes F691's check of the same step (own
  ASIN + length), too. NOT for the stock: of 1012 audiobooks with a subtitle and Audible's record 9 have one that neither Audible nor Hardcover has, nearly all real ('Man Out of Time',
  'Opium-Caffeine-Mescaline', Jane Eyre 'An Autobiography').
  F1082-F1087 review (2026-12-23, counted over the stock and 159,578 Audible books): F1085 of the three audiobooks 'X' = series X #1 on which both sources are silent one is the first volume of a real series
  ('Even If This Love Disappears Tonight') - a young book keeps its series, and the series comes off the block as soon as a source names it for either edition (before: only when a second volume was here).
  F1082 by the name alone (another folder) the audiobook's subtitle has to begin like the e-book's ('Sapiens: A Graphic History' is not 'Sapiens'), Hardcover's bare address counts only for the one
  book of that name, never for a volume. F1084 'Legacy', 'Season One', 'Homecoming' stand behind two series each and are no worlds. F1087 not for '[Dramatized Adaptation]' / GraphicAudio.
  F1092 (2026-12-23, 134 genre lists, 27 subtitles, 5 years and some author orders of e-books behind their audiobook): the twin step ran only for an e-book that was due itself (new, changed in ABS, 90 days);
  a change of the audiobook made nobody due, F926 asks for title / authors / series only. `twin_pass1092()` compares every pair in every full run from the listings (after the steps that write audiobooks,
  before genre_pass985; 0.3 - 1 s, no book read when nothing differs) and lets `twin_step` write where it would; a run for single books does it for the e-books of its audiobooks (`twins_now1092`).
  One decision for both: `twin_of1092` + `twin_up1092` (title_rules755 is answered from memory). ebook_state 'tg' = the difference dealt with (old and new values), not after an ABS error and not while the
  brake holds it; 'ebook_twin725' is in EVERY_RUN. New guards, also for a due e-book: your own values (MANUAL_FIELDS); a name our run took off the audiobook (F917: Sharon Gelman); genres the audiobook
  has from this very e-book (F812, `genres_from_ebook1092`) never take one away - 'History' on 'D-Day', 'Stalingrad', 'The Right Stuff': normalize_genres drops it where Audible has no record (F646);
  the order of the same authors stays when Hardcover gave it (F889), or the series / their other books have it (`order_kept1092`: 'Threat Vector', 'Black Holes'); 'Star Wars Canon' is no genre.
  tests/test_f1092_editions_in_line.py
    Review: a right value of the e-book is not lost to a poorer one of the audiobook. `genres_kept1092()` keeps a main genre / 'LitRPG' the e-book's file names when half of the other volumes' audiobooks
    have it ('Invasion'), what Audible said about the e-book (F825: 'The Scarlet Pimpernel'; not 'Classics', not Fantasy against Science Fiction), in non-fiction History / Science / Humorous of the file
    ('Assassination Vacation') and what every other volume has ('Frederick Douglass'); never what the library's rules or you took off the audiobook. A shelf below Science Fiction that only the series
    lent an audiobook without Science Fiction is not taken ('Die Spur der Bücher': Dystopian). The provenance comes from the journal (`genre_history1092`). Order of the authors: the e-book's stays, too, when
    Audible's or Hardcover's list has it and neither has the audiobook's ('Why Nobody Understands Quantum Physics'). Years follow the audiobook, also 'Blood Song' 2012 and 'Der nasse Fisch' 2008: of the
    29 stock books whose Hardcover main year is 1 before Wikidata's, Wikidata is right in nearly all ('Treasure Island' 1882 with 60 of 60 editions), so Hardcover's many editions prove nothing there.
    `twins_waiting1092()`: a run with nothing due asks with the real year journal (a changed year alone was not seen). After 5 errors in a row the pass stops (ABS gone), the rest comes next run.
  F1093 (2026-12-23, audiobook 'Roots of Darkness' without a number, its e-book 'Ashen' #2.5): Hardcover's number between two volumes counted only when the folder says it. `twin_number1093()`: the other
  edition of the book (same folder, else the only one with title and author) holding exactly this number in the same series is as good - at the import and in number_pass859; all other guards stay (another
  number in the folder, another book of the library with it). Stock: this one book. tests/test_f1092_editions_in_line.py
  F1106 (2026-12-23): a year Hardcover gave the e-book stays when the audiobook's is exactly one later ('Blood Song', 'Der nasse Fisch': the imprint proves the e-book; 'The Hidden Kingdom':
  the audiobook is right) - to be settled by the imprint page later. Same test file.
  F1107 (2026-12-23, user: 'Blood Song' "Copyright © 2011", the audiobook had 2012): the year from the imprint, `year_imprint.py`. Reading: the content check (F1000) hands every page to `collect()`; `years()` takes the
  page with the most marks of an imprint (first 40 pages, else the last 12; never an excerpt's) -> ebook_content.json 'yr' {kind: years}: c author's copyright, p somebody else's, o the original's, f first published /
  Originalausgabe, r first in one country or a publisher's first edition, e edition, b e-book, t translation, s cover / pictures / foreword, n renewed / revised, x = several works. 'yv' = read. Books checked before: due() =
  'years', only at night, after the unread ones, inside EBOOK_TEXT_PER_NIGHT; a file ABS does not deliver keeps its verdict (3 tries).
  Review: `look_years()` never judges the text again; a cut-off file, a fault of the year reader or its 3 s limit change no verdict (`_imprint`).
  Decision `settle()`, in every full run without request or file: only a year a source names (either edition, Wikidata, Open Library, Hardcover or its editions), or an empty one. A copyright proves only that the text was
  there: a YOUNGER year needs Wikidata, or an advance entry one year before on at most two editions ('Daemon' © 2009 is 2006); an OLDER one by one year may be the registration ('The Darkling Child' © 2014, 2015): both
  editions agree = stays; else a second witness, against Wikidata also an edition two years after the copyright in the imprint. 'first published' beats the copyright; '© 1977, 1985, 1991', anthologies, collections, a page 20
  years younger than the book decide nothing. Hardcover's many editions of the year before are no proof (see F1092 review).
  Review: one year apart, the copyright line ALONE pulls nothing down: Wikidata, or Open Library / two editions of that year, and not against most dated editions ('Way to the North' © 2023, 2024; 'Roots of
  Darkness' © 2025, 2026: open; both files are dated 2023 / 2025, but dc:date is not read). Author's and translation's © of the same year say nothing about the original ('Countdown' 2018).
  Writing: `imprint_pass1107` at the head of year_pair_pass877 (source 'year_imprint1107'), both editions together; its books are taken out of the plans F877 - F971. No pendulum: abs_update lets no other step write another
  year (as F851, which goes before), year690 / year_step766 / twin_up1092 / series_years847 ask the gate, and a year the rule wrote is never its own witness ('bad' = the replaced one). F1106 holds only where the imprint
  decides nothing. Your years, locks, undone values, a year changed in ABS afterwards (also where the rule had nothing to write: 'own' in the state): left alone. A changed file waiting to be read keeps the decision, not for another title. Wikidata's answer is still asked for; a new one is weighed in the next run.
  Tried on 120 e-books (24 of them non-fiction): 24 years written at 19 books, runs 2 and 3 nothing. NOT solved: a year no source names ('Düsterer Ruhm' 2016, 'Tezcatlipoca' 2021); turn-of-the-year books ('Moon Rising' © 2015, Open Library 2014). tests/test_f1107_year_imprint.py
  F1094 (2026-12-23, 'Mile 81', 'Catch-22'): `hc_acceptable()` reads the number of Hardcover's MAIN title for audiobooks too when its subtitle hid it (F759 did so for e-books); only when each
  of our TITLES carries exactly that number (a number of our subtitle confirms nothing), so it adds matches and refuses none. tests/test_f1094_number_before_subtitle.py
  F1095 (2026-12-23, 93 of 4,852 audiobooks without a Hardcover book, 68 of them beside a matched e-book): `ebook_match.py` - the way back of twin_hc759. When the audiobook's own lookup finds nothing, it
  takes the Hardcover book of its e-book. `plan()` pairs them from ebook_snapshot.json (no request): same folder, else the only one of that title + author; sure812, no other number in the same series, no box
  set beside a volume, no GraphicAudio / 'Full Cast' / manga, the e-book's match neither proven wrong (F849) nor discarded. `fits()` then decides on Hardcover's answer with the AUDIOBOOK's own title, author, series,
  number and Audible product: hc_acceptable (what a title search has to pass) = a full match; only fit762 (author spelled otherwise, editor, other volume count) = its RATING only (`rating_only`,
  cache entry 'ro': no year, series, genres, subtitle, description, ISBN, ASIN, names - 'Passage to Dawn' 1996 would have become 1993, 'Flight or Fright' lost its co-editor). A title tail nobody knows
  without Hardcover's number is refused ('Sabbat War: Whose Voice is Heard No More'), so is '(Light Novel)' for a book that is none ('The Primal Hunter (Light Novel), Vol. 4' is divided otherwise).
  NO CIRCLE: the e-book gives an id, never a reason; the entry carries 'eb' (the e-book's key) and twin_hc759, sib_index762, index_hc833 pass over it; it is checked anew with the book's values at every
  lookup and goes when the e-book has another Hardcover book by now. The waiting time after a miss holds for the search, not for an id nobody has looked at: `hc_ebook1095` makes the book due once (all ids in
  one bulk request); a refused id is kept in source_state 'hc_eb' until title, author, series or id change, the miss count stays. A new book searches by itself first. Not in recordings / replays.
  Review: `hc_facts(key)` = the cache entry as a source of facts, {} for 'ro' - its id would lead to everything not taken (HC_PREFETCH, kept answers, the e-book's edition years). Every reader of the
  AUDIOBOOKS' entries that takes a value uses it, HC_CACHE directly only for the rating, the link and the id itself; a new reader does the same. An e-book whose check dropped its match, or a replaced e-book with
  another id, makes the entry due; an e-book gone from the library does not. A query without an answer is no 'not found' (`take` does nothing), a book the same lookup proved another one (HC_CTX 'kin') is
  not taken back through the e-book. 'The Adventure of the Christmas Pudding' (BBC, 'Full Cast', 44 minutes = one tale) had got the six-tale collection: a full cast is no candidate.
  Counted: 57 of the 68 matched (35 full, 22 rating only), refused: 'The Adventure of the Christmas Pudding', 'Lichtbringer', 'Foundation', 'Black Rust', 'Sabbat War', 'A Journey of Two Lifetimes', 'Nordwärts' and four right books nothing
  proves ('Little Men', 'Lonesome Dove', 'Tales of the Celestial Kingdom', 'The Howlers Rise'). Cross-check on the 4,692 audiobooks that have a match of their own and such an e-book: 122 e-books hold another id, always a duplicate entry of the
  same work. tests/test_f1095_ebook_match.py
  F1096 ('War of Secrets': Audible's 'Phill Kelly' = Hardcover's 'Phil Kelly'): `hc_doubled1096` - an author that differs by ONE doubled letter counts as ours under exactly the same title (two words) with the
  same series number or year. Counted over 106,896 recorded author names: 127 such pairs, 'John Man' / 'John Mann', 'Timothy Ferris' / 'Ferriss' among them, but the 12 pairs with a common title are one person each;
  of 359 author refusals in the logs it lifts this one. The author field is NOT corrected: folder and Audible say 'Phill'. Hardcover alone is no proof of a spelling (its 'Kate Elliot',
  'Griffin McEllroy', 'Cliff Cchiang' are the wrong ones of their pairs), and in the library the rule would reach this one book. A paused book is looked up by a manual run on it, not by a re-check. tests/test_f1096_doubled_letter.py
  F1100 (2026-12-23, import trial 'Leviathan1', ASIN of Audible's 'Leviathan'): `title_word_repair()` (F462) took the digit of the folder's name for the letter Audible had cut off and put it back; only a letter counts now.
  `main_fields.stock1082()` also asks `better_title875()` ('CATCH-22' -> 'Catch-22', 'Infernal Battalion' -> 'The Infernal Battalion'), so a new audiobook has the spelling BEFORE the embed; F875 did it only later and only when
  the e-book changed, too. The article needs Hardcover AND the other edition: Hardcover alone would have changed 10 books here ('The First King of Shannara', 'The Dragon Keeper');
  so an audiobook that comes before its e-book keeps 'Infernal Battalion' until the e-book is there (replay of the import).
  F1101 (2026-12-23, 'Threat Vector', 'Guernsey'): `main_fields.orders1101()` - the two editions of a book name the same authors in another order. (1) Two other volumes (numbers, not titles: a translation is the same volume) of the series with exactly these authors, all in one
  order that one of the two editions has; (2) else Hardcover's order when the e-book's own OPF (ebook_opf871.json) has the same and no volume of the series another one. Review: Hardcover + Audible are ONE source - 'Threat Vector' has the
  wrong author first in both (cover: 'Tom Clancy with Mark Greaney'). Where both editions agree nothing is touched: Hardcover's order alone contradicts ~90 books, most of them
  wrongly (Straub / King). The order is kept in main_fields924.json ('ord'); `order_kept1101()` stops author_order / author_order856, guard() every other write that only turns it round, or Audible's first name came back in every run.
  A snapshot sorted by bookAuthors.createdAt alone shows authors created in the same millisecond reversed (53 books, e.g. 'Black Holes') - ABS itself has them right: sort by createdAt, rowid.
  F1102 (2026-12-23, audiobooks without a Hardcover book): `ebook_meta.series_due1102()` - an unmatched translation is searched once more when the matched volumes beside it are others than at its searches so far (ebook_state.json 'nb', the last five), one before and
  one after it (5 - 7 Hardcover requests per book). 'Die Henkerstochter' 5 and 6 were last searched while volume 9 still held volume 2's Hardcover book, which blocked between762 (F762). 9 and 10 are not on Hardcover. `stories_title1102()`: 'Missives from the Deep: Stories from
  Fae & Alchemy' = Hardcover's 'Missives from the Deep' (the tail only says 'stories from <own series>'). The title stays whole: Audible writes it in one (F1082).
  F1103 (2026-12-23, genres of recordings without Audible's categories): `history_ok1103()` 'History' stays in a non-fiction library, and where ABS did not say which kind it is (F646 needs ladders and took it from 'Stalingrad'; unchanged wherever there are ladders);
  `lost_genres1103()` in fill_audio812 brings 'History' and "Children's Books" (as "Children's Audiobooks") over from the sure e-book, these two only; `series_as_genre1103()` 'Star Wars Canon' = own series + Series / Canon / Universe / Saga is
  no genre. Dry run over 10,000 books: F1101 2, F1102 2 e-books to search, F1103 9 changes + 'The Path to Power' keeps 'History'; second run 0. tests/test_f1100_four_small_rules.py
  F1108 (2026-12-23, 'My Bondage and My Freedom'): 'Biographical Fiction' is blocked in a library that is surely non-fiction (genre_blocked756); one book in the stock. tests/test_f1100_four_small_rules.py
  F1109 (2026-12-23, user: the content check by day as an exception): run setting EBOOK_TEXT_NOW = files, one full run only (webui/core.py): EBOOK_TEXT_CHECK=all, that many files for the day, what was read since 00:00 included
  (state 'night'), at most 30 minutes a run. Only trigger 'manual', without a selection; also from pending_items.json. tests/test_behaviour_r134.py
  F1105 (2026-12-23, trial of 99 new e-books: 20 differed after their first run from what the next full run made of them - titles, series, authors; of 196 new audiobooks 3): quick mode (EBOOK_ONLY) had only the
  book's own steps, the closing steps waited for the next full run. A new e-book (no 't' in ebook_state.json before) now gets all of them in the same run: own steps -> `closing_task1105()` = the series & author
  task on the e-book libraries (`ebook_series_task754`, the call that stood in main(); kinds canon / Legends from the audiobooks' listing, `abs_series.kinds_of1105`) -> Hardcover once more for a title cleaned
  there ('Shadows of the Empire') -> the passes over the stock in their order -> years of the originals -> F803 (state) -> author photos -> NB.finish. The full run does the same between the own steps and its
  passes: there the series task had seen the raw import.
  `A.ONLY1105` = the keys of the new e-books and their audiobooks. While it is set, `brake922()` (every write of a value asks it) keeps all other books out: the stock serves for comparison only. Exceptions:
  'series_merge' and BR.WHOLE - a series renamed for half of its books would be two; series_spelling788 passes over a series no new book stands in. `_ungated1105` opens the gate however run_task ends. A new
  pass in the block `if not new_only or fresh_:` runs in quick mode too: it must write through abs_update / abs_set_cover / abs_author_order and take a refused write for not done.
  Measured without a network: 20 -> 7 e-books, a full run right after changes no title, author, series of the 99, the closing steps of a quick run write nothing on the stock (fill_audio812 before them does, as ever); 14 to 27 s for 20 books, up to 7 requests.
  The 7 need the e-book's own file ('Escape from Valo', 'I Am Malala', 'Freakonomics', 'The Dragon's Blade' = 'The Last Guardian') or an audiobook that arrived later ('The Path to Power', 'Parting the Waters'); 'The Romanovs': below.
  Review (2026-12-23): while the gate is set, `ebook_meta.out1105(key)` also spares the stock every request and every opened file (own OPF, title pages, Wikidata / Hardcover of the two-witnesses check, the originals'
  series); the author task of a quick run gets only=`st['keys1105']` (it took every author that was due again: up to 40 minutes); an e-book of the stock that is newer than its state stays due (`later1105`: the end of
  a quick run noted it as done, your change in ABS was never looked at).
  'The Romanovs: The Final Chapter' (Massie, #4): in a non-fiction library (`library_nonfiction1103`) own_titles852 takes the series name in front of a colon for a label only when two volumes carry it; a volume above #1
  called only like its series ('The Romanovs' + 'The Final Chapter', Audible) gets title + subtitle in same_title_plan867 when Hardcover's own book is called by both. guard867 keeps it over Audible's.
  tests/test_f1105_new_ebook_complete.py
- **Review list = only what is very probably right but not proven (user 2026-12-23: 'da werde ich ehrlich gesagt nie reinschauen').** What the tool can decide it decides; what nobody can decide is noted, not asked. settle.py:
  F1111: status 'noted' (review_revalidate698 + `_noted1111`): off the list, reason in closed_reason, never deleted; raised again = stays noted; judged in every run, 'open' again when the rule no longer holds. Any NEW kind of entry: first ask what
  the user could do with it that the tool cannot - if nothing, note it.
  F1112: 'hardcover' entries close when the book has that Hardcover book now or the candidate is another volume; hc_audible_crosscheck reads the title behind '<series> - ' ('Die Phileasson-Saga - Nordwärts' = 'Nordwärts') when the head names a series
  of the same product; such an entry closes and Hardcover is asked in the next run.
  F1113: 'no chapters' without any ASIN (nobody has them) is noted; 'replaced_file' is no entry when the chapters are Audible's own list (at most 5 chapters, 3 s each) and the file is as long as it (15 s): chapter_check. F293 stays: 'replaced_file' is never a download order.
  F1114: noted: 'folder N / Audible #M' when folder, ABS and the stored Hardcover number agree; a series only Hardcover names; duplicate_file; a known wrong ASIN (it still blocks the embed: embed_new.open_blocks). An audiobook entry of an e-book library closes.
  F1115: e-books: save_review755 judges ALL entries on today's listing (gone / settled / open); author_due990 reads both files. 'The same description' compares the whole text (settle.same_text) and not two copies of one Hardcover book; own_text1115 cuts a
  closing block about the recording, 'A Note from Author ...' or 'Other ... books by ...'; again1115 sends such books through the step once per RULES1115 + title + text (state 'd1115').
  F1116: no sure Hardcover book / another audiobook / no better cover = settled (a cover 'WRONG' stays open); a changed title asks Hardcover again; '7 1/2' = '7 ½' is one number, not the volumes 1 and 2.
  F1117: tab 'Other': no question when Audible's product of this very ASIN names the series with this number, or its categories name the audience / the film tie-in (F626); two volumes of the same length are no copy when Audible lists each ASIN with that length (settle.two_volumes).
  F1118: review.json: `path` also for orders that live only in the review list (rel_path1118; the chain wrote 'path not found'); chain_split hides too_long / wrong_file entries of an order too, 'not_better' / 'skipped' are the chain's work.
  F1119: a weak ASIN entry says what agrees and what is not proven. Dry run on the stock: badges Books 79 -> 8 (after the next chapter check), Other 36 -> 3, e-books 129 -> 1, second pass 0. tests/test_f1111_settled_reviews.py
  F1120: second look. (a) The chain's status 'complete' (it read the whole e-book text in the file) answers incomplete / too_long: noted, the length of the proven file stays on the entry as
  `proved` (the chain dropped its status with the order until F1360), another length reopens. (b) chain_dead1120: 'failed', and 'replaced' whose order is newer than the swap or two days old = nobody works on it,
  shown. (c) Orders carry today's folder (item_paths.json). (d) Noted entries are listed under the closed ones without an age limit. (e) foreign_owner: a description carried by a book of ANOTHER
  author, naming that book and not its own (A Dream of Wings & Flame / Witches Abroad), is no 'text is fine': the book is taken up again, the text replaced or removed. (f) reader_tail: sentences
  naming the reader go with the closing lines. (g) series_tail refuses 'Saga - Band 5'.
  F1121: a WRONG entry of ebook_cover_check.json is done once cover_check763 has set a cover after it (`ts`, UTC; without one: any) - The Books of Earthsea was right already. A WRONG cover without
  a replacement is taken off once when ALL sources answered (cover_backup, undo works; `was` = the picture that must not come back) and searched again after 1/7/30/90 days. A cover the tool wrote after
  the complaint, or before it when the entry has no `ts`, is never removed: ALWAYS give a `ts` when adding an entry.
  F1122: a brake entry whose hold is over (released, discarded) is closed (brake.ended). Tests: tests/test_f1120_review_corrections.py
  F1130 (2026-12-23, user: 'du darfst leere Einträge selbst entfernen'): `empty_entries.py`. Moved or set aside folders leave their entry in ABS (11 of them, isMissing = 0 for 15 minutes). Candidates come from the listing and the state files, no walk and
  no library scan: isMissing, two entries of one book, an e-book ABS did not deliver, 'nicht gefunden' in redownload_status.json, books < 48 h old, a book found gone beside a candidate; at most 40 questions a run (POST /api/filesystem/pathexists,
  needs the upload right). NEVER `POST /api/items/<id>/scan` as the question: with the disk away it empties the entry's file list, length and chapters; it is only ABS's last word right before DELETE (never `?hard=1`).
  Guards: gone at two checks >= EMPTY_ENTRIES_WAIT_HOURS (6) apart; the 2 nearest books of each and 8 others of the library are all there; more than EMPTY_ENTRIES_MASS (25) books of a library without a folder and without another place = a disk is away, nothing goes;
  EMPTY_ENTRIES_PER_RUN 5, _PER_DAY 15 (counted before the DELETE); an answer that failed, an incomplete listing or a state file that cannot be read ends the step. DELETE also deletes the progress of EVERY user: `/api/users` + `/api/users/<id>` (admin only; no answer = unknown = no deletion,
  after three times on the review list) - progress, bookmarks, collections or own playlists keep the entry unless the moved copy has the same. Playlists of other users cannot be seen. Moved copy = same ASIN, else title + author + language + number (audiobooks: narrator and length, too).
  Carried over is only what is yours (`own_values`): lock tags and the values under them, values whose last journal entry is yours and still stands, cover / chapters of these two kinds, overrides, manual_fields, user_drops; never over something of yours there; not written = not deleted.
  An entry removed before its book is back gives them for 90 days. Its e-book entries stand in review_queue.json as well: whatever clears e-books out of that list (F1114) must leave `empty_entry` alone. To restore: empty_entries/<item>.json. Off: EMPTY_ENTRIES=false. NOT found: a folder set aside > 48 h ago that nothing points to, until ABS marks it itself. tests/test_f1130_empty_entries.py
  F1131 (2026-12-23): `ebook_replaced.py`. A changed file was already read again (F1000) and its book done like a new one; new: ABS did not notice the file (item scan, three runs), the file came as a new entry of the same folder, values of the WRONG file: ISBN, year, publisher,
  subtitle, description give way to the new file's own when no source, no audiobook, no lock and none of your entries brought them (a description whose names stand in the new text stays), the Hardcover match is searched anew, a cover that is not the new file's goes on the list of wrong covers
  (F763). Once per answer of the chain (its 'ts'). A second wrong file is a new order: 'since' starts anew, so the review page shows it (chain_dead1120); 'failed' and an order that outlives 'replaced' are shown there, too, nothing of it here. tests/test_f1131_ebook_replaced.py
  F1132 (2026-12-23): the pass over the stock (`_stock`) keeps its state every 100 files, the night's counter with it (`n % 100` was never true with portions of 20), and says every 100 files or 60 s how far it is. tests/test_f1000_ebook_content.py
  F1133 (2026-12-23): the first two 'wrong' of the stock pass (1,700 files) were false. '86—EIGHTY-SIX, Vol. 7' as volume 5: that stood only in the HTML <title> of 4 of 33 pages, a left-over of the publisher. 'Sabbat Martyr' as 'The Warmaster': a motto 'Warmaster Slaydo, to an aide'.
  The chain replaces such a file by itself, so 'wrong' now needs TWO independent proofs of the other book (`sure` in judge()): running title of >= 40 % of the pages, a real title page (`title_page`: the title alone on its line, its author on a line of his own beside it),
  the names of our description missing, another author while ours is nowhere. When anything speaks for ours (its title in the OPF, `d['opf']`, or in the text; 'volume 7 of ...') the missing names must be one of the two: a tool may have written our title into a wrong file. Else 'unclear'.
  Price: a wrong volume of the right series whose names are the same and which has only a title page OR only the running title is 'unclear' (no order). JUDGE (part of meta_sig): books with a digest are judged again without reading the file, order and review entry go.
  Old and new rule on the 57 kept digests with a listing: one difference, the false alarm. tests/test_f1000_ebook_content.py
  Second review of F1130 - F1133 (2026-12-23). F1130, each of these had deleted an entry wrongly in a test: the last question is asked again right before the DELETE (ABS calls an EMPTY folder missing, too: a book just being replaced);
  a folder of the same name in other letters (case, NFC / NFD, number, '{Narrator}') without an entry of its own = renamed, review list (`other_spelling`, lists only the lowest folder that is there); a book the chain has an order for (not skipped / failed) stays unless its new entry is there -
  the DELETE would drop the order; the sample is 40 books, not 8 (one of eight disks away was missed in 34 of 100 tries), one missing = no deletion in this library for 6 h; a clock that jumped (1970, more than 30 days) begins the waiting anew; what you set between the two checks counts;
  a run killed after the DELETE is written up by the next one (`note`); the picture is always kept; '{GraphicAudio}' in the path = never. The token needs an administrator with upload and delete; without: nothing, one log line a run. `review_revalidate698` (F1114) spares `empty_entry`.
  F1131: values are suspect only when the replaced file really held another book (`was_wrong`: an order of ours, not taken back by today's rule); an ordinary better copy or a false order loses nothing. review.json is written again after the e-book task (orders were one run late).
  F1133: 'Keith' three times in 100,000 words had made the Navarone file 'unclear' (`miss`: at most a fifth of the names and at most one in 5,000 words = missing). 'Aftermath' (Chuck Wendig) by William Frank Diedrich, the record ours: another writer beside our title on the title page (`by_line`, not the
  copyright line alone: pen names) + none of >= 6 names + our author nowhere = 'wrong'. `record()`: the OPF's title and author. Ours + the names of the series = 'right' (149 of 169 unclear ones), another volume = 'unclear' with its title, only the series / a file name / 'Untitled' = nothing.
  State 'o' = judged with the record; unclear ones without it are read once more (new ones at once, the others at night, in the limit). Tolkien 'Die Rueckkehr des Koenigs' as 'Der Hobbit': the line 'Hobbit Presse' of the imprint counted as a title page.
  NOT built: hashes of text pieces to find one text in two books - excerpts of the next volume, collections and second editions share pieces, and all right files would have to be read again; as a hint for the log it would cost about 70 bytes a book.
  F1140 (2026-12-23, 'Wolves of the Calla': the chain put the parts of the file in the right order without encoding, size and length stayed the same, the 29 chapters up to 94,837 s on 92,884 s were never checked again): the print in cache/chapter_files.json is
  'size|length|file time' (`embed_new.file_print`, the one function behind chapter_audio's and core's; mtimeMs of ABS's audio files in seconds, several files: a checksum). The mover keeps the mtime. A LISTING names no files, so its print has two parts: always compare with
  `EN.same_print()`, never with ==. An embed of the tool: another size at the same length (F633), or the same size and a file time within an hour before its entry in embedded.json. `core.look1140` (quick mode, 1,000 a time; nightly follow-up, all) loads the full items whose
  `updatedAt` is not the one in cache/chapter_files_seen.json: an old print gets its file time without a check, a swap starts one, and so do chapters that run > 30 s past the end of the file (`EN.past_end`), whatever the print says.
  Such a book is looked at until it is settled. chapter_check: Audible's list on the pauses, the book's own list moved onto them ('Heir of Fire' 69/70, 'Archmage' 28/28: a drift of 9 s, they had been 'kept'), the file's own names, or - the length proved by the chain (F1120) and all
  marks at the pauses - the last chapter cut at the end; also without an ASIN or a list of Audible's. Nothing fits and no download order stands: entry 'past the end <file time>', which a decision about an older file does not hide. same_chapters() compares no ends. tests/test_f1140_new_order.py
  Review of F1140: compare with a FULL item by `EN.same_audio()` (an e-book beside the audio changes ABS's size, not the audio: 15 books had been checked again after every start and in every night, 13 of them without an ASIN);
  another size at the same length on an embedded book is no embed when the file was written after the last one and both prints have a file time; more than 100 new file times at the same size in one look = a restore (`MASS1140`: kept, one warning);
  prints first, then chapter_files_seen.json, never over a print another process stored meanwhile (`save_prints1140`). A book tried in this process is not asked for again: a normal poll makes 0 or 1 batch request.
  F1141 (2026-12-23, 'Translation State': one file listed twice, 24.1 h): NOT built, ABS 3.0.1 cannot be repaired by its API alone (tried in a test container). PATCH /api/items/<id>/tracks with one entry takes the second one out, chapters and everybody's progress stay - but the book
  keeps the doubled `duration`: only a scan that finds a CHANGED audio file adds it up anew (item scan, forced library scan, PATCH media: nothing), and then `duplicate_audio` no longer sees why the length is wrong. `exclude: true` hits both entries (same ino): the book has no track left.
  By hand: the PATCH, then `chmod` with the same mode on the file (only its ctime changes), then the item scan: right length, chapters and progress kept. The tool cannot (its library is read-only).
  F1142: see brake.py. tests/test_f1142_brake_ends.py
  F1143 (2026-12-23): subtitles that only name the genre are NOT removed: F579 / F586 / F589 / F629 put them there on purpose ('A LitRPG Adventure', The Ten Realms 'A Military Portal Fantasy LitRPG Series'), 891 of 1,974 subtitles; a rule would fight them in every run and hit
  'A Saga of Churchill, Family, and Defiance During the Blitz', 'A Mystery Play in Three Acts', 'An Epic Novel of the Samurai Era'.
  F1160 - F1168 (2026-12-23, three independent readers of 300 random books). tests/test_f1160_reader_cases.py
  F1160 '11-22-63' -> '11/22/63' (audiobook + e-book, the only title of 10,095 with a sign between digits that another source writes differently): `better_title875` takes Hardcover's title when only the sign between digits differs and Hardcover has the slash. Never the other way; folders stay.
  F1161 `sub_series1161` (after ebook_numbers863, full runs only): a whole number missing in a series here (all authors, both editions together, `gaps1161`; no web version, no franchise) and a book of the same author AND language without that series. Hardcover's full series list (asked for 31 books,
  kept PER BOOK 20-34 days, `hc_lists1161`: at most 1 request a run, later only new books) must name the series with exactly the missing number (`same_counting915`) and count no neighbour otherwise. The series is added last (ABS appends anyway), for audiobook and e-book together or for none (a lock, your own series, one you took
  off); at most three series; one number, one book; no box set. `taken_off1161`: a series the last journalled write had and the book has no more is never added again (no to and fro). 'Bleak Seasons' = The Books of the Glittering Stone 1, 'Sailing to Sarantium' / 'Lord of Emperors' = Sarantine Universe 1 / 2 when Hardcover says so (not checked live).
  The other gaps are books that are not here. Two titles with one number: only Harry Potter 1 (UK / US copy) and The Wandering Inn (web version / rewrite), both on purpose.
  F1162 Ranger's Apprentice: nothing changed. Audible has 'The Royal Ranger: A New Beginning' as 11, 'The Red Fox Clan' as 12, 'Duel at Araluen' as 13 in both orders (published, chronological); Hardcover files them as 2 and 3 of the sub-series.
  F1163 `own_date1163` in decide(): Wikidata's year against Wikidata's own date, Open Library and Hardcover's most frequent edition year, no edition from the disputed year on up to that date ('In Enemy Hands' 1997, 'Extinction' 2004; 11 other books with such an entry fail one of these, rightly).
  `translated1163` in year_pair_pass877: a translation takes the year of the original with the same Hardcover series number, whose year Wikidata or Open Library names too (never a recording's alone), author writing English (Wikidata): 'Düsterer Ruhm' 2015 / 2017 -> 2016. Not built: 'Hitler' (1998; Wikidata mixes the two volumes with the one-volume edition), a single case without a pattern.
  F1164 `publishers()`: an e-book's publisher of another GROUP (`_FAMILIES1164`) than the block its ISBN lies in (3+ other books, 80 % one group) - ONLY when the ISBN is the file's own (`file_isbn1164`: no journalled write of it but ebook_opf731). 206 e-books differ, but 172 carry a number this tool took from the audiobook or from
  another edition at Hardcover, while the publisher is the file's: 'Sapiens' (Random House) or 'Perdido Street Station' (Pan) would have got the publisher of an edition that is not there. The new name comes from Hardcover's edition with exactly this ISBN and must be of the block's group (Simon & Schuster's numbers carry Baen's books).
  4 are proved by kept editions ('Insurrection' Random House -> Wizards of the Coast), 28 ask Hardcover once (1 request, state publisher1010.json, again after 30 / 90 / 180 days).
  F1165 `RE_ISBN_REC1165`: 14 more blocks that hold recordings only (Hachette, Macmillan, Simon & Schuster, Tantor, Brilliance ...), 39 e-books; as in F832 Hardcover is asked first, a number it knows as print or e-book stays; `edition_pick755` never picks a number of these blocks. Blackstone's 979-8-8748 is not among them: it numbers
  prints and Aethon's e-books too ('Marauder', 'Challenger', 'Germination' stay). Open: 'Casual Farming' 9781602399846 (no publisher to compare). `note1165`: a paragraph about the recording alone goes from an e-book's text ('READ BY SISSY SPACEK', 'If you are experiencing audio glitches ...'), 5 books.
  F1166 NOT built: 'Against All Things Ending' - 'The Last Chronicles of Thomas Covenant, Book 3' is a SUB-series with its own number, the only mention of it (F373 / F374 keep these on purpose: 46 audiobooks, Drizzt, Duchy of Terra, Lost Fleet).
  F1167 `no_shorts1167` in series_genre_fill: 'Short Stories' goes from a book of 10 h and more that Audible files under no shelf of stories, whose readers (5+ votes at Hardcover, `votes1167`: the fullest entry of the book) name none and whose text speaks of none: 10 of 114, e-books follow by the drops (F984).
  NOT built: 'Literary Fiction' / 'Fantasy' in front (an order alone is never written, F362), 'Fairy Tales' on LitRPG (32) and 'Historical Fiction' on Christie (13 of 40): Audible names them for this very book, F626 keeps them; 'One Day All This Will Be Yours' without Science Fiction: the same pattern hits 'Sabriel' and 'Tales from Earthsea'.
  F1168: 490 e-books without a publisher (178 with an ISBN, asked by F1013), what is stored for them is nearly always the audiobook's publisher; 15 without a year, 10 with a year at Hardcover, too few or too new editions for F827 / F1014 (a reprint's year looks the same: 'Tezcatlipoca' 2023 is the translation). Nothing built.
  F1150 (2026-12-23): chapters from the text. The chain writes one JSON per audiobook {asin, title, path, duration, audio_bytes, chapters: [{title, start}]} into /mnt/user/appdata/audiobookshelf/abs_scripts/text_chapters (= /config/text_chapters; the container does not see shelfhound/config; TEXT_CHAPTERS_DIR). Taken only for the very file (sum of the sizes exact, length +-1 s, path or a unique ASIN), starts rising, first at most 90 s in (TEXT_CHAPTERS_LEAD; the announcement, Audible's 'Opening Credits' are at most that in 94 %; it becomes 0), no gap in the chapter numbers, >= 80 % of the starts at a pause and not by chance. Audible's list that fits wins, locked / hand-set / own fitting named chapters stay. Each file is decided once (log: 'chapters from the text of the e-book ... taken / refused: reason'), again only when it - or, if refused, the audio - is another one. tests/test_f1150_text_chapters.py.
  F1151 (2026-12-23, 'Scarlett' with Hardcover's 'Scarlett, Part 2'): `part1151()`: a part / volume / disc number in Hardcover's title that our title, subtitle and folder do not carry = another product, unless our title stands behind the marker or the marker counts our series at our number. Equal numbers alone are no proof (Scarlett is #2 of 'Gone with the Wind'). Used by hc_other849, ebook_meta.bad849 and sibling_pass849 (stock: dropped and searched again). 1 of 10,724 matches was refused. tests/test_f1151_part_match.py.
  F1152 (2026-12-23, 'Legend of the Arch Magus' 14): `inside_numbers()`: 'VOLUME 14: CHAPTER 1' headings (>= 2 and >= 80 % one number) or 'Book Six' beside the name of the series. Our number = 'right', another one alone = 'unclear' with that reason, never 'wrong'. On that line only the series, the title and the author may stand ('Previously in X (Book 1)', excerpts). JUDGE = 4: kept digests are judged again.
  F1153 (2026-12-23, 'Mushoku Tensei' 4): `fan_sign()` over the first and last 5 pages and the OPF -> books[k]['fan'], ebook_fan.json, review.json kind 'ebook_fan_edition' (fix 'download'). The verdict stays 'right'. 'web' (EpubPress) and the bare words 'fan translation' count only in light novel series (translated()). An official imprint outweighs it. Books judged before have no mark: ebook_fan.json may be seeded with entries carrying 'p' = [size, time] of the e-book; they go when the size changes. tests/test_f1152_f1153_volume_and_fan.py.
  Review of F1150 - F1153 (2026-12-23, tests/test_f1150_review95.py): F1150 `late()`: 9 of 21 good lists also passed 5 s late (at the pause AFTER the heading) - refused when more marks have their longest pause one common distance before them than at them, or >= 80 % have another pause at one common
  distance before them; also refused: last chapter > 1 h, > 25 % of the book and > 4 x the median (half a list), one name for more than half, sentences as names, the chain's 'Opening' over 10 min. Two files for one folder: the newest. Locked books start no run. The scan does not put Audible's list as listed over it (text_list1150).
  F1151: a half behind nothing but our whole title is refused also at our number in Hardcover's series ('The Wise Man's Fear, Part 2' #2, 'Words of Radiance (2 of 5)'). F1152: 'Book One' ... in one file are parts, under the own title another number is no doubt. F1153: trademark / purchase lines of a house are an official imprint; more than MAX_TRIES different fan copies end the order (state 'fan_tries').
  F1150 'heading' / 'pause' (fields of the chain since 2026-12-23): `heard()`: below 80 % at the pauses a list is still taken when >= 90 % of the starts have a pause or heading = true AND our own pauses confirm the time line (the chain's named silences found, >= 2/3, not by chance; or one distance <= 10 s behind a pause: 'Lies Sleeping', music). heading alone is never enough.
  F1154 (2026-12-23, 'The Universe in a Nutshell' held 'The Theory of Everything'): only where judge() ends in 'names X, but that alone proves nothing': X heads >= 80 % of the pages, our title and its rare words are nowhere, author seen, no collection / series -> `Check.shelf()` asks Hardcover once for the author's books; X and our title are two different works there (`other_work()`) = 'wrong'. No answer = asked again on three days. A book judged 'right' is never touched by it. JUDGE = 5. 1 of the 56 unclear digests. tests/test_f1150_review95.py.
  F1170 (2026-12-23, 'Scarlett' showed the start picture of 'OverDrive ReaderWorks' from its EPUB): `default_picture1170()` = 12 x 16 RGB fingerprint, limit 14 (next of 9,866 covers: 36), verdict 'default picture' beside
  'calibre placeholder' (PLACEHOLDER1170) in cover_verdict853 / cover_bad750 / cover_good765 and WRONG853. It had passed as 'portrait', and for those only a square cover was searched: the e-book was never asked. Another default
  picture is added to DEFAULTS1170 after a look at the whole stock. The portraits without 'cp' = 2 are looked at first (LOOK853 = 80 a run). 'cp' = 2: judged pictures that wait are looked at once more (audio_cover_state.json, ebook_state.json).
  F1171: an audiobook whose book cover is narrower than SMALL1171 (500 px) and has no square one takes the cover of its e-book (same folder, else the one e-book of the same Hardcover book: twin_cover853): the SAME design only, from
  1.3 x the height. Another design never: size proves nothing ('The Happy Return': 245 x 400 clean, the e-book's 2870 x 4397 a skewed photo of a paperback). Stored portrait (ABS blurs the sides), a square one is searched again after 7 / 30 / 90 days. Never an
  e-book cover that is audiobook artwork itself, is on ebook_cover_check.json or belongs to a wrong file. `portrait_from_square750` refuses a portrait picture.
  F1172 `photo1172()`: photo of a book on an even ground (e-book 'Isaac Newton'): searched like a wrong format, stays when nothing is found; never a candidate. One hit in the stock.
  F1174 (4 e-books without any picture): ABS stored coverPath at the import but never wrote the file, it answers 404, and every step took that for a failed request. 404 = no cover now (cover_check763, cover_step742), but only ABS's own plain one (`gone1174`: a proxy's html page, 5xx, a timeout never), and > 10 and > 2 % lost at once = the folder is missing, nothing is marked;
  `lost_covers1174()` asks for every cover under /metadata once a week in full runs ('cf', at most 1,500 and LOST_SECS1174 = 15 s a run, audiobooks and e-books each; again1030: WAIT_SECS1174 = 25 s; 'cg' = lost, asked in every run), due at once; stock_check and new_books count it as 'no cover' (`no_cover1174`).
  A story without any picture ('The Library Policeman' #3) gets the cover of the one e-book whose numbers hold it ('Four Past Midnight' #1-4, `volume_of1174`), searched again like audiobook artwork. tests/test_f1170_default_covers.py, tests/test_f1174_lost_covers.py
  F1180 - F1183 (2026-12-23, readers of all covers found ~120 bad ones: wrong book, other language, audiobook artwork, proofs, photos, pirate marks). Own module `cover_text.py`, data `cover_refused.json`, tests/test_f1180_cover_text.py.
  F1180: the lettering is read on this machine: the two networks of PP-OCRv4 (from rapidocr-onnxruntime, only its model files; requirements-cover.txt, fixed versions + sha256, 168 MB in the image) run by our own code on onnxruntime. 240 covers: full title on 69 % (Tesseract 20 - 30 %),
  no title word on 7 %; ~0.3 - 0.4 s a cover. `judge()` speaks only on positive evidence (other book, foreign, audio, proof, program, adaptation, page); unreadable, misread, Greek / Korean / Cyrillic = no verdict. A bad one goes on ebook_cover_check.json ('by': 'F1180', 'h' = the picture it is
  about; another picture there = through), the normal search (F763 / F853) replaces it. Kept in cover_text.json: 'x' lettering by fingerprint, 'i' the last look by book. SECONDS = 25 a full run and kind of library (~40 ms a cover whose lettering is kept, 0.35 s to read one), books on the refused list and new ones first. Without the packages: one line in the
  log, F1182 goes on. New rules: raise RULES (judges again, reads nothing again). Before any new word or pattern: the whole stock, every hit looked at (9,866 covers: 0 good ones hit).
  Other works of the author: the library and Hardcover's kept answers (F871). A title that CONTAINS ours is another work only when the library holds it with another Hardcover id (`certain()`): 'Tom Clancy Power and Empire', 'Humble Pi: A Comedy of Maths Errors' are only longer names (24 good covers in the first dry run).
  F1181 sources of the wrong pictures: Apple Books ('Return of the Thief' for 'The Thief', three volumes with one shop title, stage play, foreign editions under the same name), Hardcover editions without any number or with a wrong language, the file's own cover. `front1181`, `foreign_art1181` (ISBN
  group in Apple's picture name), `another_work`, and `gate()`: every picture offered goes through F1182 + F1180 before it is taken; strict (a present cover is to be bettered): also not when it is read well and has nothing of the title on it (`nameless`).
  F1182 `cover_refused.json`: fingerprints only (file md5, picture dhash + distance, book as a hash). Refused on that book from every source; 'MARK', 'TECH', 'PROOF', 'PHOTO', 'BARS' = the right cover in a bad picture: the same design is welcome when clearly larger. The present one stays until a better one is
  found, WRONG / DEFAULT may take the audiobook artwork. More entries: same format in cover_refused.json of the data folder ({"refused": [{"f": md5[:16], "c": "WRONG"}]}).
  F1183 `mark()`: ePubLibre's 'ee' by its shape in one colour with another outline (31 hits in the stock, all real, next best 0.46 of 0.8). Photos of books: F1172 finds 1 of the 13, no other detector was tried: F1182 only.
  F1180 review (2026-12-23, second reader; tests/test_f1180_review.py): 1. F1121 took a WRONG cover off also when only the lettering said so: now only when this very picture (`confirmed()`: file, or dhash within 10 bits) stands on the refused list as WRONG for this book, or the entry
  of ebook_cover_check.json was written by hand (no 'by'). A verdict by lettering alone only starts the search; the file's own cover, the audiobook artwork and an audiobook's new cover need the title readable on them (`shows()`). 2. The networks run in a process of their own
  (`python cover_text.py --reader`, started on demand, ends after 60 s idle): illegal instruction, crash, hang or no memory ends that process, not the run (it is first in line for the OOM killer). 3. PER_RUN = 8 / PER_DAY = 36 listed e-books are searched (`portion()`), the others wait.
  4. A stopgap set by the tool ('cv' with 'artwork': also the volume a story stands in, F1174) is not judged by lettering: it went to and fro. An undone cover is left alone. 5. cover_text.json: written onto the file as it is (web UI and run side by side); a run for one audiobook made
  all other audiobooks count as gone. ebook_cover_check.json is written right after the look. 6. False hits on 1,274 old pictures of cover_backup (never used for the rules): ornaments read as one Chinese sign, covers made of bands ('drawn'); by thought: 'New York Times' on German covers,
  'die' + 'thriller', 'Complete and Unabridged', 'A TIME OF DREAD | BY'. 7. Audiobooks: for a bad picture of the right cover the same design is welcome, another reader's or a portrait in place of a square one is not. 8. A picture only like a refused WRONG / LANGUAGE one with our title on it (same series design, same art) is judged by its lettering.
  F1220 (2026-12-23, 'Die Seiten der Welt' got the picture of volume 2 from Apple Books): below the name of the series the title of another volume of the library counts from a fifth of the tallest lettering on (before: a third; 'Nachtland' 58 of 180), when it is the only other volume named and the book is no omnibus (#1-3) (`alone1220`). 9,851 stored letterings: 0 new hits; a tenth would hit 5 right covers. RULES + 1: the stock is judged again from the stored letterings.
  F1221 (2026-12-23): a film poster ('... PRESENTS' as a line of its own, our author not on it: a second picture of 'Gray Matter') = adaptation, e-books only; with 'based on a story by' + our author F1180 found it before, with another author there it is the novel to the film and stays. The empty form 'VINTAGE eBooks' (nothing on it taller than 75) out of the e-book file = page (e-books only).
- F1222 (2026-12-23, `abs_series.long_novel1222`, addition to F1167): long novels keep no 'Short Stories' although Hardcover has few readers, Audible no categories or only its cross-listing. Not when the text speaks of an omnibus, 'short fiction' or 'fourteen tales' (`RE_PIECES1222`). Dry run: 9 audiobooks, eight novels and 'Elric of Melniboné' (four of the first books in one volume); the e-books follow by the drops.
  F1210 (2026-12-23): the publisher's text for a whole series. `texts_pass940` replaced a text only when it was the SAME as another volume's; Audible also puts one block in front of and behind the own text of
  every volume. `ebook_meta.series_text1210()`: the other edition's clean text is taken when it is ours without the shared block ('Death's End', 'Of Kings and Killers', 'The Bands of Mourning'), or when 45 % of ours
  is the other volume's and it has 70 % as many words as the rest ('Shadows of Self', 'The Dark Forest', e-books 'A Hero's Choice', 'Crucible of Sundered Loyalties'). Left: only the opening shared (Gryphon Chronicles,
  Weirkey), a teaser ('The Queen of Attolia', 'The Thief'), a text that sells the production (Harry Potter Full-Cast), a bundle's text ('Legion'), the same volume in another edition ('Fae and Fare'), both twins with the
  series text (Dragon Heart). Volumes are compared as the run found them (else the second of a pair stays). series_text1210.json = fingerprint of the text an audiobook took: while it stands there the
  book step leaves Audible's away. Dry run: 7 texts, any order, second run 0. No kept Hardcover answer has a better text for the rest. tests/test_f1210_series_texts.py
  Review: the fingerprint is renewed when a later rule tidies such a text (else Audible's text came back), and the file is merged, not replaced. `lead1210` (in tidy940): an opening sentence that is only praise and
  begins with 'Read the' goes ('The Dark Forest', 'Read the novel that ignited the phenomenon!'); every word must be on the list. Dry run over all texts: 28 hits, all read, all right.
  F1211 (2026-12-23, 'The Romanovs' 2016, proposed as 2012 in every run): `year_source.lone1211()`: Hardcover's year is ONE lone early edition and Open Library repeats it: the main later year wins with 8+ editions,
  none between, and a recording of that very year. 90 stock books of this shape with a year at Wikidata: 88 the later one, 0 the lone one; without the recording 6 of 203 were the lone one's ('The Lords of
  the North'). Stock: this one book. Review: neither year is written
  ('unclear840', the standing year stays): a book its author published first has the same shape ('Spark of the Everflame' 2021: 1, 2023: 11). tests/test_f1211_lone_edition.py
  F1212 (2026-12-23), both in `year_imprint.settle`: `editions1212()` - a later edition's imprint ('Human Evolution' © 2019, first edition 2005, second 2019) gives the first edition when Hardcover's year and
  its oldest edition are the same (never the oldest 'edition' alone: 'Longitude' 1665); all Very Short Introductions compared, only this one was wrong. `stories1212()` - a collection: Wikidata's year stands on
  the page and in two editions, the earlier one nowhere on it ('First Meetings' 1999 -> 2002). F840 wrote the 1999 (13 editions at Hardcover), the twin step copied it.
  Review: `editions1212` never replaces an older year (a translation's page names its own first edition); `stories1212` needs two stories younger than the earlier year, one of Wikidata's year, no older copyright of
  the author and no older year at Open Library ('x' stands on novels with song lines too: 26 of the 27 pages with 'x' and a Wikidata year). tests/test_f1212_later_editions.py
  F1230 (2026-12-23, 'Swordheart' 2020 for 2018: the e-book's "Copyright © 2020" filled the empty year at 23:04, Hardcover's 2018 came a minute later and never got in). (a) `imprint_plan1107` writes a year no source has
  only when the e-book's own steps have run and Hardcover answered (`asked1230`: the run's ebook_state, 't' and 'hv' or a Hardcover id, no yp / mm; an empty state or a reopened book = not asked; a year that stands keeps its decision meanwhile) - except 'first published' (`early1230`); the pass at the end of the same run does it.
  (b) `again1230`: only the imprint has a year (nothing else at either edition) and a source has an older one (two years older against 'first published' / this year's first edition: Hardcover's dates often lie one too early, 'And the Mountains Echoed'), or all begin one year after a mere copyright line
  -> year_imprint1107.json {'y': '', 'open': year, 'top': the latest year a source may write}. `A.imprint_late1230` (abs_update, year_step766): never a later edition's year ('The Remaining' © 2012, Hardcover 2013 / 2014 x 4).
  `A.imprint_open1230`: the sweep (F827), year_step766 and the plans of year_pair_pass877 treat that year as empty; it stands until one of them is sure. An imprint older than all sources by more stays. Stock: of 13 years written
  into an empty field 12 stay, 'Swordheart' -> 2018, second run 0. tests/test_f1230_imprint_before_sources.py
  F1231 (2026-12-23, 'What Stalks the Deep': 'WHA' / 'STA' at the right edge, the rest is cut off): `cover_text.cut1231` -> 'cut' = code TECH (right book, bad picture: stays until a better one is found, never taken from a
  source). E-books only; two or more large lines, all beginnings of title words in the title's order, all reaching the right edge, no word whole, one of them two letters short or more (one letter off each line = misread: 20 right covers would look like that). One line proves nothing ('INKSPEL', 'CORALIN': misread), nor does the left edge
  (ornamented first letters). RULES = 3: all kept letterings are judged again. 10,015 letterings: 1 hit, looser limits no more. tests/test_f1231_cut_cover.py
  F1232 (2026-12-23, 'A Sorceress Comes to Call'): `make1232` (in tidy940): a whole sentence at the beginning or end about how the printed book is made (foil, endpapers, sprayed edges, ribbon marker ...) or an order for its
  deluxe edition goes; only with a word of advertising ('features', 'comes with', not 'has' / 'with': a novel about a book), no 'a / an' before it; not when it also speaks of the text ('... and the story that ...'), not in the middle. 10,097 texts: 5 hits (3 books), all read. tests/test_f1232_make_of_the_book.py
  F1240 (2026-12-24, 'His Dark Materials' 1-3: the file came with Hardcover's record of the German edition; language and ISBN had been put right, publisher, year and text not). (a) `main_fields.other_market1240` in publishers(): an English book with an
  English ISBN and a house whose three or more other books here are all German loses the publisher; the ISBN gives the right one later. Not the other way round (German 'Qwert' at Penguin is right). 1 hit. (b) `year_imprint.omnibus1240`: the imprint of a
  collection names its volumes' years; it only proves that the year here is a reprint's (nowhere on the page, while Hardcover's first year is on it, with 3+ editions and nothing older anywhere). 1 hit (2014 -> 2000). "Later than Hardcover's first year"
  alone is no rule: ~29 books, mostly Hardcover's year is wrong. (c) `ebook_meta.sibling_text1240` (with F830's text checks): the text says itself that it is another volume's ('this prequel episode', 'this second novel', 'complete e-book collection which
  includes'). 3 hits. Likeness alone is useless: volumes of a series look alike. tests/test_f1240_other_record.py
  F1241 (2026-12-24): `RE_EDITION1241` (title_edition580, title_edition_cut639, clean_title879): ', Revised and Updated (for the ...)' goes from the end of a title: two such words, or one with 'edition' behind a comma. 'The Last Jedi: Expanded Edition',
  'World Tour Edition' stay. 5 hits. settle(revised=True): where title or a source's record says 'revised', "first published 1989" on the page may name a year no source has ("Merlin's Tour" 2024 -> 1989, the only one of 6). tests/test_f1241_edition_title.py
  F1242 (2026-12-24, 'The Grand Game, Book 1'): clean_title879 left a title that is only the series and its number. Now volume 1 gets the series' name when Hardcover calls it so and no other volume (3+) is named that way (light novels, 'Best Horror of
  the Year, Volume 4' stay). 2 hits. tests/test_f1242_series_as_title.py
  F1243 (2026-12-24, 'Dr Paul Goldsmith', 'Dr. Elen Feuerriegel'): F994 needed the plain name on the book or its other edition; in the non-fiction libraries the academic title now always goes (`plain_names994(plain=True)`, authors and narrators, 2+ words must
  remain). One `RE_DR994` (abs_series, also 'Prof. Dr. med.'); name_key and person_key871 ignore the title, so Audible's spelling is the same name and is not written back. 2 books. In the fiction libraries F994 as before. tests/test_f1243_academic_title.py
  F1244 (2026-12-24, "Two's Company"): `main_fields.wider1244`: a book without a number in our series a goes to our series b when Hardcover names b and not a, b holds all numbered volumes of a (2+) and more, and Audible does not name a. 1 hit. Two series
  Audible itself gives ('Dangerous Damsels' #4 and "Love's Academic" #1) both stay. tests/test_f1244_wider_series.py
  F1245 (2026-12-24): `only_places1245`: a country or continent alone is no genre: rebuild_genres takes the next best ladder ('King Noir' -> 'Literary History & Criticism'), genre_pass985 treats the e-book as empty ('Flying Colours'). F984 judges an
  audiobook whose own Hardcover entry has no genre names by the fullest entry of the same book (votes1167; the top genre needs 2 votes): 'Thud!' was 'Romance' only because of that. 7 audiobooks. 'Ein ganzes Leben' stays: five single votes, no other source. tests/test_f1245_place_and_votes.py
  F1246 (2026-12-24, 'Effi Briest' 1894 -> 1895, 'The Door into Summer' 1956 -> 1957: serial and book): `year_source.book_date1246`: Wikidata's own date ('dy'), Hardcover's year and half of its editions (3+) name the year after Wikidata's, Open Library
  has none. Of 26 books whose two Wikidata dates differ by a year only these. A year apart without 'dy' stays undecided. tests/test_f1246_book_after_serial.py
  Review of F1240 - F1246 (2026-12-24): F1240 (c): the sweep has a note of its own ('sb' in the e-book state; 'The Lost Sisters' carried 'ib' already and would never have been looked at), the text goes only when Hardcover has answered (the right one
  comes in the same write), a prequel's own volume that names itself or shares less than half of the names stays. (a): `market_back1240` in guard(): the house taken off does not come back from a source. F1241: 'expanded' alone behind a comma
  stays ('The Last Jedi, Expanded Edition'). F1245: `places_last1245`: a place is never the first genre when another one is there ('Flying Colours'). F1246: 'The Door into Summer' would have gone 1957 / 1956 in turn: the audiobook's own
  Hardcover answer has no year (eds840 now gives 'hy', the year of the entry the editions come from), and the e-book's note in year_pair877 held 1957 for the wrong year; year_pair_pass877 sets both editions at once.
  F1190 (import 2026-12-23, 'White Wasteland': Jeff Kirkham alone, the file and 7 of 9 volumes name Jason Ross too, Hardcover knows one): co_pass889 adds a further author without Hardcover when (1) at least two other titles of the series, e-books or audiobooks, have him together with one of our authors (`wanted1190`, listing only), (2) the file's OPF names him (role aut or none) beside one of ours, at most four, and is not another volume's record (`file_names1190`), (3) the first pages name him as an author of THIS book (`title_page1190`: 1 = 'A and B' side by side, 2 = lines of their own, he below / behind ours - then only when he also stands somewhere without our author: 'Void Herald', 'Plum Parrot' are pen names -, 0 = everything else: a page without names or not readable, foreword / introduction, a brand in front). Hardcover's role for this very book or its audiobook (F783, `refused783`) refuses him too; no answer = asked again, from the third run on without. Both editions together, source 'co_author889' + co_authors889.json, so guard867 keeps him.
  Review of F1190 (real file 'Dragonheart' by Todd McCaffrey alone: record, copyright line and 'By Anne McCaffrey and Todd McCaffrey / DRAGON'S KIN' name his mother): a credit counts only beside our title (or 'Title Page'), never beside another volume, never a copyright line, running text or an excerpt; a line 'by <ours>' alone = 0. Siblings: two titles AND two numbers, no box set, not our own number under another title. A file whose text is 'wrong' (F1000) proves nothing.
  Disk rule: a book added in the last 48 h (`fresh1190` = ebook_content.NEW_H, addedAt only: mover and embed change the file time) is read at once, all others only in `ebook_content.night()` (02:00-05:00), STOCK1190 = 40 files a run, newest first; answers are kept in ebook_opf871.json ('tp' '<name>|1190') until the file changes. So the stock needs a FULL run that starts in the window (the scheduled scan). MORE1190 = 60 beyond OPF_MAX871, 25 title pages of its own; also in quick mode (EBOOK_ONLY). Known hits: 'White Wasteland', 'Resistance Above Magic 4' (both editions). tests/test_f1190_file_co_author.py.
  F1250 (2026-12-24, 'Daja's Book': the search refused B002UZN5S2 in every run, 'narrator differs', because a file tag said Trini Alvarado): proven editions. The chain finds Audible's public sample inside the file and writes proven_editions.json {ABS item id: {abs_id, path, asin,
  similarity >= 0.90 (F1281, was 0.95: 44 measured pairs of different recordings lie at 0.16 - 0.28, the same recording at 0.948 / 0.96; the importer uses 0.90), position (s), runtime_diff (share, <= 0.08), complete: true, duration (s), audio_bytes, date}}; every field is needed, an unsound entry / file does not exist. `take()`: same folder, length +-1 s, size exact (or written by our own embed since `date`); no other ASIN on the book, no other
  owner, not locked / hand-set / undone; Audible's record via get_audible_data has to fit title (0.7), author, volume, language and length (8 %), and a narrator heard in the recording (F957). Then asin + narrators (only when nobody is shared) in one write, source 'proven_edition1250'; publisher, year, cover come
  from the normal path as for any verified ASIN. While the length and the ASIN stay, it counts as lock_asin and folder_narrators says nothing (the folder still is '{Trini Alvarado}'). Decided once per entry (taken / refused); no answer, another file / folder (ABS may not have scanned it yet) or an ASIN another book has = open, again after a day (the last two for 14 days). An embed changes the size by at most 16 MB / 2 %. tests/test_f1250_proven_editions.py
  F1251 (2026-12-24, 'How to Train Your Dragon': 'Kapitel 1' - 'Kapitel 20' on an English recording): nobody looked at the word, both are 'only numbered' for chapters_poor / decide, and Audible's list did not fit the pauses. `other_words1251`: a mark that is only a number gets the word of the book's language
  ('Chapter' / 'Part', 'Kapitel' / 'Teil'), names with text stay; one name with text in the other language = nothing. Language only when proven (`chapter_lang1251`): the book's field AND Audible's product with a common narrator (copied from Audible: length +-2 min), or narrators who read only this language here,
  (not a narrator copied from Audible: FILLED_NARR), or the chain's transcript of the file; any contradiction = none. chapter_check counts the narrators' languages from its listing as the scan does. 4,859 audiobooks: 24 hits, 'Daja's Book' follows with F1250; no German one.
  F1252 (2026-12-24, 'Isaac Asimov, Foundation and Earth (01 of 26)', 'WWC01S01'): `file_marks1252`: all marks (3+) are one text with a number running 1..last, the text only the book's own title / series / author -> 'Part 1' / 'Teil 1', or the file's own word ('Chapter 01' -> 'Chapter 1', 'CD', 'Track'). Codes with the
  title's initials that count in two steps without a gap: the position, not 'Chapter 1' (White Wolf: 13 x 2 marks of 40 min, Audible has 24 chapters: C is a cassette, not a chapter). A gap, a start at 0, a foreign word ('HTTYD'), one mark that differs ('... Epilogue'), one word of a longer title ('Day 1' in 'The Day of the Jackal') = all stays. 106 hits, all read.
  Both: names only, never a time; source 'chapter_names1251'; at the end of the chapter part of the book step and in chapter_check (`names()`: every checked book whose list was not written), lock_chapters respected. abs_set_chapters cleans every list but yours the same way and writes nothing when only the
  names differed (Audible's own lists are called 'Erebos - 001'). `chapter_raw1252`: decide() still sees the file's names, 'title 01 - 26' = download parts is a reason for Audible's list. The journal entry says in 'of' whose list it was before ('' = none of ours): `chapter_source1251` for text_list1150, the scan's chapter_check rule and text_chapters.hand_set. A list you undid stays undone under its
  cleaned names (`undone_chapters1251`). tests/test_f1251_chapter_word_language.py, tests/test_f1252_file_mark_names.py
  F1260 (2026-12-24, 'Master of the Senate' read by Grover Gardner with 'READ BY STEPHEN LANG'): `cover_text.reader1260` -> judge 'reader' = code READER (the right book, another reader's recording), audiobooks only, RULES_AUDIO = 1 on
  top of RULES (every audiobook's kept lettering is judged once more, no e-book's). A line of its own that begins with read / narrated / performed by, the name on it or right below; nothing of our readers or author anywhere on the cover, not even roughly (Audible's
  corner hides half of the names); a first name two people of the library have (`begin`), or a clearly read name in separate words; no cast, no 'Introduction read by'. 4,901 covers: 7 hits, all looked at; with the
  readers swapped it understands 1,571 lines, none wrongly. Candidates that name another reader are refused; for a book without any cover they are taken last ('another reader', searched again). A square cover waits for another
  square one, a book cover gives way to one without the reader from 0.7 of its height (here the e-book's, 331 x 500). `hc_audio_house1012`: an ASIN / ISBN whose edition names other readers only proves no publisher. tests/test_f1260_other_reader.py
  F1261 (import 2026-12-24, 'Camelot'): `MF.pitch1261`, in blurb993 (every write and the stock) and behind the two cuts of new_book_subtitle: number + praise + 'tale / novel / instalment ...' in small letters is no subtitle. 3,444
  subtitles of the library, sources and journal: this one. 'The Last Castle Rock Story', 'The First Book of A Pitiless Rain' stay. tests/test_f1261_pitch_subtitle.py
  F1262 / F1263 ('The Willows in Winter'): nothing built. Year: only the e-book's file has it (1993); a file's year between the neighbour volumes is right in 422 of 451 books. Reader: a cover proves nothing about the recording
  (this one names the abridged edition's), nothing stored names a reader of the other recordings.
  F1264 (2026-12-24): kind 'file' in two_witnesses919: an e-book's year no step ever wrote (journal empty) with at most a fifth of the editions of Hardcover's first year gives way to it when more than half of the dated editions,
  the most of five or more, or the imprint's first edition ('yr' r) say so. 'Das Herz eines Zwerges' 2021 -> 2018, 'Das Lächeln der Fortuna' 1999 -> 1997, 'Tom Sawyer als Detektiv' 2009 -> 1896. One lone edition proves nothing
  ('The Willows at Christmas', 'Merle. Das Gläserne Wort' stay). tests/test_f1264_file_year.py
  F1265 (2026-12-24, 'Children of Blood and Bone', replaced): build_queue gives review_drop_missing the redownload orders of this library that are not in its listing, too, not only keys with an open review entry; the same guard (a failed
  or empty listing without total 0 clears nothing). tests/test_f1265_gone_orders.py
  Review of F1260 - F1265 (2026-12-24). F1260: the cover may be right and OUR reader wrong: 1. `reader_proven1260`: Audible's product with our ASIN and length (2 %) names him (5 of the 7: Audible's own picture of our edition shows the abridged one's or
  another reader); otherwise the entry and every log line say 'not confirmed by Audible: ours may be the wrong one' and `cover_is_right1260` asks Audible's recordings (kept 60 days): one by the reader on the cover with our length (1 %), none by ours = the cover stays.
  2. Before a cover is replaced it is judged with today's reader: put right (or taken off) meanwhile = the entry goes, the cover stays. 3. No reader known: nothing contradicts, the cover is taken; the write of a reader changes updatedAt, so it is looked at again ('The Eagle Has Landed').
  4. A default picture or another book's gives way to another reader's cover, too, not only 'no cover'. A READER entry made by hand (F1032: 'Orphans of the Sky') still takes the e-book's cover for a square one.
  F1261: the number may belong to the next word ('A gripping first contact novel', 'second world war thriller', 'second chance'): stays (`_PAIR1261`). F1264: 'no step ever wrote it' counts for every edition with that year (both move together), and an imprint only when the text is the book's
  (v 'right'). F1265: ABS' 'total' must be there and be reached; a part of the listing closes no review entry, removes no result and no order either.
  F1270 (2026-12-24, 'The Final Day' 2014 -> 2017): wrong years from weak Hardcover entries. All decisions go through imprint_plan1107 (both editions together, kept in year_imprint1107.json, no other step turns them back). Every rule counted against
  Wikidata's years. In `year_imprint.settle`: `later1270` (only when Wikidata was asked and has none): two early editions against 8+ of the imprint's year ('The Hanging Tree' 2015 -> 2016; 160 right / 4 wrong, those excluded), copyright AND edition of a year
  with 3+ editions ('Cosmology' 1995 -> 2001; 60 / 0), Hardcover's own year = recording = imprint ('Maul' 2012 -> 2014; 120 / 5, all known to Wikidata). `original1270`: a translation's page names the original, every source is later ('Yami-hara' -> 2021,
  'Solo Leveling' 1 -> 2017, 24 / 2; before F1270 'Tezcatlipoca' stayed). `edition1270`: only Open Library has the year and it is later than this edition ('Last of My Kind 4' 2024 -> 2022). `novelized1270`: 'A novelization of the play' ('Black Coffee' 1929
  -> 1998). In `year_source.decide`: `second1270`, two Wikidata entries of one title, the clear main year of Hardcover's editions names the other ('Murder in the Mews' 1936 -> 1937, 'Burning Chrome' 1982 -> 1986).
  `year_order.plan`: a year on the wrong side of a volume with a PROVEN year moves to the imprint's when that fits all volumes ('Darkblade' 1-3 -> 2018, 'Land of Magic' -> 2020; hold-out: 67 right, 5 beside a year that was wrong as well, no right one moved);
  a broken order alone changes nothing (story-time series: Chalion, Hannay ...). 'A Journey of Two Lifetimes' 2014 -> 2022: the entry it came from is gone at Wikidata. tests/test_f1270_weak_years.py
  F1271 (2026-12-24): books without a year. order_plan1270 asks Wikidata and Open Library for them at once (within the budget; not answered = nothing decided); `year_order.first_year` takes Hardcover's first year when the neighbour volumes frame it, also with one
  or two editions and for German originals (`author_lang723`): 'The Exiled Earthborn' 2013, 'Merle' 2001 / 2002, 'Serafin' 2020 (empty-year hold-out 724 right / 13 wrong, 12 of them one or two years). 'New Heights' stays empty (2017 is before volume 1).
  tests/test_f1271_empty_years.py
  F1272 (2026-12-24): titles. abs_update writes no blanks at the ends and no double ones in title, subtitle and publisher, clean_titles_pass879 takes them off the stock ('Terminus '). `hyphen1272`: Hardcover's hyphen when the book's own series writes the word so
  ('The Peoples of Middle-earth'). `same_work1272` in hc_twin834: the same Hardcover book, series and number with 'Khan: ' in front or its own number behind is the same work, the e-book takes the audiobook's title ('Empire of Silver' -> 'Khan: Empire of
  Silver', 'He Who Fights with Monsters 1' -> 'He Who Fights with Monsters'). tests/test_f1272_titles.py
  Review of F1270 - F1272 (2026-12-24), tests/test_f1270_review.py. 1. A page may be another volume's: `repeated1270` - four volumes or more of a translated series that all name ONE year of the original ('Solo Leveling' 1-8: 2017, the last was written in
  2018) prove it for the lowest number only, the others keep their year; a translation older than every source decides nothing ('Sphären der Macht' is the first half of 'The Broken Eye', 2014, with the page of volume 2: stays 2014).
  2. Counts against Wikidata say nothing about books their author published first (Wikidata does not know them; 'Spark of the Everflame' 2021: 1, 2023: 11): in `later1270` an announcement is at most three years old, 'another book in the same entry' needs three
  editions of the other year, too, and five years between. 3. `year_order.plan`: nothing moves in a series whose proven volumes contradict each other or where more than half of the volumes would be wrong (a new volume 1 told before the others).
  4. Not asked is not unknown: `edition1270` / `original1270` wait for Wikidata's answer; entries whose labels are still missing (vol840) count as not asked. Cost in the stock: 4 books and 3 authors asked once (about 10 requests), then kept.
  5. 'Challenger' 2025 -> 2024 in every dry run was no change in ABS (one write in the journal, 2026-12-23; the brake is guard867): year690 and year_step766 noted and logged the refused 2025 as written. They ask guard867 first now.
  6. `same_work1272`: 'Part One: X' is not X.
  F1280 (2026-12-24, 'White Wolf': Sean Barrett stood there, Audible's edition B072R6QKHW is his; the file says 'Clipper Audio presents ... narrated by Christopher Kay ... copyrighted 2003 by W.F. Howes'; 'Dragonsteel Prime': the author stood there, 'read for you by
  Kate Redding and Michael Kramer'): the chain now listens to books WITH a narrator. `spoken_check.judge()`: heard = shown, also misheard (`alike` 2) -> nothing. Another reader is written only when the credit names title AND author, the shown name is nowhere in the text, no cast (3+ shown / listed, 'Full Cast', an unnamed
  second one), transcript of this very file (path, length +-1.5 s), and the name is a reader of this series / author or known to the letter (Audible, or two books) with no similar known reader (`rival`). With an ASIN: Audible's edition names the heard one -> only the narrator goes; it names somebody else -> narrator and ASIN go in one
  write, but only when the length differs by more than 5 min AND 3 %, or by more than 3 min and the recording names its own maker and year (`clash`, `other_house`): one reader under two names (Nadia May = Wanda McCaddon, `PSEUDONYMS` for the known ones) has the same length. Without an ASIN: heard twice, or a known reader of the author; the author as shown narrator
  is a file tag and falls to one good credit. Shown one right, only the ASIN is another edition's -> 'asin'. Review kind 'narrators' (Accept writes the heard names, at most MAX_OPEN = 5 open) only for: a proven name, no ASIN and one credit / an edition without narrators; or an unknown name beside another maker and year. Everything else is counted, and logged once when a name was understood. Audible.co.uk is asked when .com knows nobody; the question limit is the one of F957.
  Afterwards: spoken957.json keeps the old names ('o') and the refuted ASIN ('x'). `SN.guard()` in abs_update takes neither back (abs_update returns False when only a refused ASIN was left, so nothing is taken from its product), the search skips it, folder_narrators is silent (the folder still is '{Sean Barrett}'), Audible's old rating
  block goes with the next full run (recheck entry). A rescan that reads the ASIN from the file again is corrected by the next run. A new file (length +-2 min) or your own value ends it. Publisher, year and cover of the refuted edition stay. Your locks, values, books with an undone narrator / ASIN and a proven edition (F1250) are never touched.
  Review of package 109: 1 % was too little: of 4,807 books whose reader is Audible's 117 differ by more than 5 min and 1 % (Travis Baldree, William Dufris ...), 42 by more than 3 %. A removed ASIN ends the download order and the length / chapter questions made against it (`drop_orders`: else the chain loads the refuted edition over a complete file).
  `SN.mark()` compares the file's length of today, not source_state's 'file_min' of the last pass; with another length `GONE` lets the reader of the new file in within the same book step. Audible's sample found in the file later (proven_editions) brings a refuted ASIN back, the heard name stays. The guard is saved after every book.
  Brake: more than 4 % (at least 5) of the books judged in 24 h -> nothing is written, one warning; the held ones are judged again once a day and written when the replaced books are no more than 4 % of ALL judged so far (BRAKE=false: at once). At most MAX_DAY = 30 a day (brake.py holds a rule at 40), the rest the next day. The chain's field 'listed' (what ABS showed when it listened) is not used: the book of today counts. text_chapters: a file whose size only our own embed changed is still the chain's file.
  Dry run over the 4,902 audiobooks: the transcripts of that day: only Dragonsteel Prime (White Wolf: the small model wrote 'Christopher K', nothing happens until a better transcript comes). Invented: 4,837 books with their own narrator, heard rightly or 1, 2, 4 letters wrong each: 0 written; ~3,800 with another reader: about 1,050 written, no wrong name; 42 kinds of text without proof (advertisement,
  foreword, cast, preview ...) x 40: 0 written. A second run writes nothing. 0.2 s when nothing is new, 13 - 40 s for 4,837 new ones. tests/test_f1280_spoken_check.py
  F1290 (2026-12-24, 'The Eagle Has Landed' was 'The Liam Devlin Novels', three novels, 1.5 million letters, verdict 'right'): `ebook_content.several()`: a SINGLE volume whose file holds this book and at least one other complete one.
  read() keeps 'map': table of contents (`toc_of`: toc.ncx or the nav page, the longer one) with positions in letters of text, headings, first lines and language of each page. A title counts where the table of contents, a title page
  (title + our author on lines of their own) or, for ours / a known one, a heading names it. Both books >= 100,000 letters (40,000: review list only), the other >= 0.6 x ours (from 240,000: 0.25), same language, its chapters do not go on from ours.
  Sure = chapters of both begin again at 1 AND title page with the author, or two pieces of front matter (title page, contents, copyright, cover, dedication), or another number of our series in the library, or both titles in the file's record; chapters without
  numbers: title page + one more piece. A label 'Book Two: ...' / 'Part Two: ...' needs the front matter. Only signs = 'unclear' + 'many', review kind 'several'. Sure = 'wrong', order 'ebook_wrong_file' ('file holds 3 books: A; B; C'), as F1000.
  Nothing for: collections by title, range or '/' (F1003 as before; only the subtitle says so = review list), a collection under a name of its own, titles that name both books, novels in parts ('Dune': 'Muad'Dib', 'The Prophet'; also counted from 1 again), excerpts, bonus books,
  commentary, a second language. NOT used as proof: another work of the author at Hardcover ('Low Men in Yellow Coats' is a part of 'Hearts in Atlantis').
  Such a file proves nothing: ISBN, names, imprint years do not count. Digest ('dg') now also of 'right' books with several runs of chapters, 14 days: an entry renamed from the collection to its first volume is judged again (`may_hold_several`).
  Review of package 110, no finding for: 'Bundle', 'Duet', '3-in-1', 'Drei Romane ...' in the title (`RE_TOGETHER`; only in the subtitle = question); a second novel the first pages announce as a bonus (`RE_BONUS`); another version or translation of the same title
  (`RE_TRANSLATED`); three volumes under the name of the whole ('The Lord of the Rings': ours must be >= 0.25 x the longest one). A volume of the series the library knows, without title page or front matter of its own, is only a question ('King of the Vagabonds' is also
  a part of 'Quicksilver'). 'Sure' needs our own title named in the file.
  Pass over the old books (F1290, F1154): 'mv' = SEVERAL (version of the rules that need the file); a book without it, collections too, is read ONCE more at night, newest first (`look_again`): imprint years and the whole verdict are made anew. A file cut off or not read keeps
  its verdict, three tries. Raise SEVERAL when such a rule changes. SEVERAL_NIGHT = 8000 a night beside PER_NIGHT; measured 1.05 s a file on the live disk, about 5,200 books = one night, at most two.
  Who reads: a full run at most RUN_SEC (30 min), the rest the web UI: `core.texts_poll` starts the run kind 'texts' (EBOOK_TEXT_ONLY) in slices of 10 min, only 02:00-05:00, only when nothing runs or waits and right after a quick-mode look, done 30 s before the scheduled scan.
  Between files the pass stops for: its time, the end of the night, a newer book in ABS or pending_items.json (asked every 30 s), 5 files in a row ABS did not deliver. State saved on the way, 'open' {v, n, full} says whether work is left (`open_work`). Stopped by hand = off for that
  night; failed = 15 min pause. The job writes ebook_content.json, its log, findings and the brake only; the orders for the chain (redownload.json) are written by the next run (import or full).
  Brake: at most STOCK_ORDERS = 8 orders in 24 h from old books, the others 'hold' = noted (review list, 'only noted'), one 'brake' entry for all; accept releases them, BRAKE=false does not (`brake.order` / `brake.released`). New and replaced files are ordered at once and do not count.
  Summary: log block and reports/ebook_text_findings.txt (14 days: title, author, books found, id, ORDERED / NOTED ONLY). The digest of 'right' books is kept only for books added <= 14 days ago (30-60 kB each).
  tests/test_f1290_several_books.py, tests/test_f1290_night_pass.py
  F1490-F1494 (2026-12-25, first night of that pass: 4 of the first 5 finds were false): what is no second book, and how false finds go away.
  F1490 A list of the author's books is no beginning ('Sparring Partners': 'ALSO BY JOHN GRISHAM / A Time to Kill / The Firm ...', then its own three novellas; 'The King's Traitor': 'BOOKS BY JEFF WHEELER / The Kingfountain Series / The Queen's Poisoner'): `is_list`: heading (RE_ALSO, RE_LIST) in
  the first three lines, or a short page with the titles of two different books on lines of their own. Its lines and headings, and table of contents entries made from them, name nothing. Before, the listed title 'reached' to the next place our title stood, over our own text, and the file's
  own front matter (title page, copyright) behind the list counted as its signs.
  F1491 Our own title page: 'The Violent / Stones / Otherworldly / Anarchist / Book Five / Dreamer's Riot' was read as the book 'Anarchist Book Five' (the series broken in two). A copyright page is no title page
  (`RE_RIGHTS`: 'Copyright © 2022 by Jack Hargrove / All rights reserved.'); the label 'Title' is none.
  F1492 A chapter called like the book ('CHAPTER TWENTY / The Thief's Daughter') is not where the book begins; when 'ours' begins with a chapter > 1, the text before it is ours. Chapter numbers in words up to 99.
  F1493 An order needs the other book in the table of contents or on a title page of its own; a line or heading alone is at most a question. A title with 'Novellas' is a collection (RE_TOGETHER); only in the subtitle = question.
  F1494 A repaired rule: raise JUDGE. The first run (import or full) judges every kept digest anew ('wrong' first, no file is read; one that stays wrong is read once). `withdraw`: the find is 'withdrawn' in 'finds' and in the summary, order and review entry go. `rebrake`: withdrawn orders do not count for STOCK_ORDERS;
  the brake's hold ends unless you have answered it, held finds that still stand are ordered up to the limit. Questions keep their digest now ('mj' = JUDGE they were made by); an old one without digest is read once at night (JUDGE is part of `work_sig`: the night job looks once).
  F1495 (review): a label such as 'A Sample of ...', 'Turn the page for ...', 'Vorschau' (RE_SAMPLE) before a title page without copyright / contents page = a question at most. 'Novel by' on a title page and the places of a publisher below the author are no list. 'The Slow Cleric / Volume 2' is another
  volume although it begins with our title. The text before ours is ours (F1492) only when its chapter numbers end before ours begin. Only a withdrawn ORDER of an older JUDGE opens the brake (`room`), not a find that goes because of new metadata: a faulty rule would get eight more orders every day.
  An order that is only a question now becomes 'question' in 'finds'; a kept digest of a 'right' book may become a question.
  tests/test_f1490_lists_are_no_books.py
  F1540 (2026-12-25: 23 of the 24 orders of the night were false, each by a new kind of line: 'An Hachette UK company', 'This book is for', a Pottermore advert, a series line of our own): the proof is turned round, no list of exceptions. An ORDER needs a second book KNOWN to be one (`book`): a title of our author / series in the
  library, the gap list (reports/missing_in_series.json) or the kept Hardcover answers (aut871; `Check.kept` -> `Library.more`, no request), another number of our series, or a title the file's record names beside ours; its chapters begin again at 1 as ours do, or both have a title page with the author, or the record says so. An
  unknown title: both have a title page with title and author AND numbered chapters from 1 in the table of contents. Lengths, language, samples (F1495) as before. A QUESTION for an unknown title only when both parts begin again at 1, it has a title page with the author (ours too) or an entry of the table of contents with two pieces of
  front matter, and is no sentence; chapters without numbers: both title pages with the author + one piece of front matter (F1542). Went as superfluous: eight title-like lines, `begins_ours`, series words + our number.
  F1541 Known, but at home here: a story numbered between the volumes of our series ('The Man Who Sought Infinity', #4.5, behind 'Warring Insanity', #5) is a bonus, no question. In a collection of stories a piece ends where the next entry of the table of contents counts from 1 again ('Everything's Eventual': 'The Road Virus Heads
  North' seemed to be 239,000 letters long). tests/test_f1540_known_to_be_a_book.py
  F1542 (review): real collections F1540 / F1541 missed without a question: novels in named parts in a flat table of contents (each seemed to end at its first part: the cut of F1541 holds only for a piece without a title page of its own and not within its front matter), a chapter called like another of the books (the rule for
  headings below a chapter heading is back), #2.1 + #2.2 of a German edition (the bonus story of F1541 belongs to a whole volume). No known title: a second half that names the kind ('A LitRPG Adventure', RE_GENRE), a first half with different second ones ('Star Wars: ...', `Library.labels`). One broken kept answer hides no other;
  expired answers count. tests/test_f1542_review.py
  F1291 (2026-12-24, 'Camelot' kept its advertising subtitle after a deploy): with no e-book due `run_task` ended before the passes over all books. A run over the library (not new_only, not ONLY_ITEMS) makes them all the same (`passes_due1291`) when the program changed since they last
  ran to their end (`program1291`: hash of *.py and cover_refused.json), once every night (last time > 4 h ago) or after 24 h by day. ebook_passes1291.json {fp, t} is written after the last pass (`passes_done1291`), not in a test run and not when a pass failed (`bad1291_`: a new pass in this
  block must count its exception there). Program not readable = unchanged, one warning. A new shipped rule list (*.json in the Dockerfile) belongs into `program1291`. tests/test_f1291_passes_after_an_update.py
- F1340 (2026-12-24, 'Transcendence': the download was cut off from the start, 71,729 s of audio under an mp3 header that claimed 83,011 s; the import's tag clean-up set the header right, and ABS measured the true length. The chain's nightly m4b catch-up did NOT shorten it: 71,729.4 s before and after, measured by the chain 2026-12-24 13:33; the chapter check moved the old chapters onto the pauses, called the book settled and hid
  3 missing hours): a file really shorter than Audible's edition of the SAME recording = 'incomplete' order (`missing_min`), also when its chapters could be corrected. Short = more than 5 min AND 1 % under the core length (`missing1340`; credits / previews do not count). Same recording =
  `same_edition1340`: same ASIN, shared narrator (names copied from Audible, FILLED_NARR, prove nothing unless the file had that length before), the file's comment tag names no other reader, not abridged, result not 'other_edition'. No order when one stands (a 'chapters' order becomes
  'incomplete'), the chain proved the text complete (status 'complete' for a file of this length, F1360, or `proved` = this length) or you discarded this shortage (review_decisions.json, +-2 min): `order_open1340`.
  TWO READINGS: nothing is ordered at first sight. `note_short1340` writes the book to short_files1340.json {key: dur, ts, miss, why, was?, old?, swapped?}; `shrunk_files1340` (every full and quick run, on the listing already loaded, before the book step notes the new length; no file is read)
  gives the order when ABS still measures that length SHORT1340_WAIT (1 h) later and all of the above still holds (ASIN changed meanwhile, whole again = the note goes; not there = it waits). OLD books (file unchanged since the last chapter check, added more than 14 days ago): at most
  SHORT1340_OLD (5) orders in 24 h, the rest on later days; new, changed and shrunk files are not limited.
  (a) chapter_check `fits()`: every branch that writes or keeps the book's OWN chapters (own_first, moved, moved within 3 s, own_, cut, kept, marks at Audible's starts); not when no chapters fit the pauses. A copy played faster (all chapters shorter by the factor of the file) is whole:
  `pace1340`. F721's order for number marks is 'full' only when the file is. Branches that take Audible's list are as before (F182).
  (b) `shrunk1340`: ABS's length now against source_state `file_min`: the old one was that of Audible's edition, the new one is not. Noted by every run, the book step, the check after the embed and chapter_check (by day, before any audio is read). Another file (`swapped1340`: the stored print
  is of a file of another size; '1984') is no such case: ABS shows the old reader and ASIN, the chapter check reads its pauses. More than SHRUNK1340_MAX (10) hits in a library = ABS does not see files: nothing.
  Orders carry `f1340` ((b) also `was_min`) and go by themselves when ABS reports the full length or the book has another ASIN. Stock 2026-12-24 (4,902 books, 0.04 s per run): exactly Transcendence; a chapter check over the WHOLE library by hand notes up to 21 old short files (Drizzt, 'Fourth Wing',
  'Clear and Present Danger' ...), ordered over 5 days. tests/test_f1340_short_files.py
  F1360 (2026-12-24): the older ways to an 'incomplete' order still ordered at the FIRST reading of the length. All of them wait now, on the same notes (short_files1340.json) and for the same second reading (`shrunk_files1340`); they go through `short_order1360`:
  (1) book step (chapters AND Audible's runtime > 5 min longer than the file; its review entry, itself an order in review.json, comes with the order, too), (2) chapter_check `lacks()`: unusable chapters, (3) the same: Audible's last chapters missing, (4) a 'noted' review entry that opens again
  because another file came (`hold`: export_review makes no order of it before the second reading). Entries that were open all along stay the orders they are. Without a cached Audible length no note is possible: the entry itself carries `second1360` {dur, ts} and is no order until review_revalidate698 has read the same length twice.
  Not from a length and unchanged: broken_audio.tsv, 'chapters', 'wrong_file'. 'too_long' needs no second reading, but the chain's 'complete' and your 'discarded' end it, too (`settled1360(.., 'too_long')`). 'Short' is > 300 s everywhere (chapter_check took 4.5 min). New code never calls redownload_flag(.., 'incomplete', ..) itself (a test counts).
  Extra fields of such a note: core (Audible's s it was compared with), asins, review, hold. The proof was given at the first reading, the second asks for the length only: `same_edition1340` would lose a cut-off new import whose narrators were copied from Audible (FILLED_NARR). No `f1340` in the order. The limit of old books (SHORT1340_OLD, 5 in 24 h) is one for both rules: chapter_check as in F1340, book step `unchanged1360`
  (added > 14 days ago, same print, same `file_min`); new, changed and shrunk files wait for nothing but the second reading, a note that once was new stays new. One note per book:
  a second rule adds its facts, the hour runs on. Other length = compared again, waits anew by itself (`again_short1360`, listing only), whole = the note goes; other ASIN = compared with that edition as soon as its length is known, waits anew. `redownload_clear(key)` (file complete) and spoken_check.drop_orders drop the note as well.
  A standing order: for this very file (+-1 min) `updated` is renewed as before, `since`, `f1340`, `was_min` stay - the chain opens a 'replaced' order again only by a later `updated` ('The Runes of the Earth'); for a file of another length it stays untouched until the second reading.
  `settled1360` on every way, at both readings: your 'discarded' (+-2 min; export_review also looks at the decision, the entry stays 'open' in the file until its book is checked) and the chain's 'complete'. These answers stay in redownload_status.json for good and carry `dur` (s): more than 0.5 % away = another file, the answer does not count
  (`settle.whole_text`, web UI `core.whole1120`; without `dur` as before).
  Who reads a second time: every complete run (build_queue, before it knows what is due), every run for single / new books (their library, the others by `second_look1360`), and a run for new e-books only (`second_look1360`: one listing per library, only when an hour is over and not for old books; review.json is written at once).
  One request per book, only when it is ordered. The second reading is ABS's own number: a file ABS has not scanned again reads the same. Notes: a time in the future (wrong clock) starts anew, a book gone for 30 days loses its note; SHRUNK1340_MAX counts only notes whose file is still short.
  Dry run 2026-12-24 (4,903 audiobooks): 38 orders before and after, none dropped; the listing notes and an hour later orders Transcendence only. Upper bound when every file >= 5 min short had bad chapters (the listing has no chapters): 18 not ordered (whole text read), 10 discarded, 4 renewed, 43 wait; of these 26 are old (at most 5 orders in 24 h), 17 were added within 14 days (ordered after the second reading). tests/test_f1360_second_reading.py
- F1302 (year_imprint.settle, no year yet): a mere copyright line loses against Hardcover's own year when that is two years or more earlier and has at least two and not fewer editions ('The Exiled Earthborn' 2013, not 2015).
  Then the year is empty or 'open' (F1230) and the order of the series decides: `order_plan1270` takes open years, too (never one after 'top'), `year_order.first_year` does not count Open Library's year when it is that of the copyright line lying here and both
  neighbour volumes frame Hardcover's first year. Without neighbours on both sides nothing is written: a year that stands stays, an empty one stays empty. 'bad' = the year before this rule's own one, else 2015 would be its own witness. tests/test_f1302_pass.py
- F1301 (cover_text.look): 25 s per run and kind of library by day, up to 300 s between 02:00 and 05:00. Only in a run over the library (the quick mode's runs with ONLY_ITEMS do the e-book task, too: 25 s), and after the first 25 s only until 05:00 and until an import waits (`night1301`).
- F1300 (authors_meta.as_jpeg1300): photos uploaded to Hardcover are served as application/octet-stream and ABS refuses them (HTTP 400); the same photo is then offered once more as JPEG from Hardcover's picture service. Other hosts are never sent there. abs_undo.undo_author does the same with an old photo.
  F1310 (2026-12-24, 23 e-books without a description, 'Hell Mode' 4-7 and 11 among them): own module `apple_text.py`, Apple Books as the LAST source of an EMPTY description. Apple was asked before (`apple_description770` in the ISBN step, still there, since the review with the same matching and text checks, `apple_text.find`: it also replaces a text that speaks of the
  recording, journal 'ebook_isbn_pub755'), but once in the life of a book, and `comic_of778` refused every light novel: J-Novel Club files them under Fantasy first and Manga as well. Here only the FIRST genre counts; for covers the old rule stays.
  `run()` = after the last pass of `run_task` (titles settled), import runs for their new books. Due: text empty, processed, no lock / own value, not asked for the same title | author | language in the last 30 days (apple_text1310.json {q, t, r}; r = why). Noted only when every shop asked has
  answered; a time-out, 403, 429, 5xx or a used-up budget notes nothing, 403 / 429 stops Apple for the run, 3 unanswered in a row end the pass. PER_RUN = 20 requests at the pace and within the limit of the cover search (APPLE_GAP, APPLE_PER_RUN); `apple_raw1310` holds the whole answers of the run
  for covers, F770 and this step: never the same question twice. English: US shop, then the British one; German: the German one.
  `fits()`: same_work853 (full author name, exact title, only the own series / subtitle / a tagline beside it, same numbers; 'Hell Mode 5' = 'Hell Mode: Volume 5'), no manga / graphic novel, collection, box set, summary, study guide, workbook, no other language. `text()`: paragraphs, awards and quotes with a source
  at both ends off ('Life's Edge'), RE_SHOP770, DRM notes, desc_tidy940, own_tail, desc_choice755 (complete, no recording, no address), fault942. `alien()`: foreign_text830, sibling_text1240, the same text at another entry of the answer or on another volume here (others792), a text about the series, another volume number than ours.
  Review of F1310 (51 traps through both steps, F770 let 26 through, F1310 21): `fits()` also refuses a person beside our authors ('Mark Haddon & Simon Stephens' = the stage play; the artist of a manga), abridged / young readers' / play / prequel, a tail that is no tagline (RE_TAGLINE; 'Tower: The Lost Story of Anna'),
  and the bare series name without a number unless ours is volume 1. `alien()`: a series text also when the title is the series' name, a text about several books, about another form (comic, summary, recording), 'the sequel to <our title>', German and Roman volume numbers. An import run ends the pass at the first time-out.
  Journal source 'ebook_apple1310'. Real answers (50 requests): the right text for 8 of the 23 (Hell Mode 4, 5, 6, 7, 11, Realist Hero: Short Story Chronicles, A Ghost Return, Life's Edge). Refused on purpose: 'Elric: The Revenge of the Rose' (GB) is a collection. The other 14 are not in Apple's shop
  ('Tails of Wonder and Imagination' is, by its editor Ellen Datlow, with one sentence; our entry names Stephen King as author). tests/test_f1310_apple_texts.py
  F1311 (2026-12-24, audiobooks 'The Book of Lost Tales, Part I' and 'Part II' both with 9781442027503): no source of the tool ever wrote it (no journal line; the values are the tags of the files). The book step compares only books with two different ASINs, these have none. `main_fields.isbn_volumes1311()` = pass behind
  MF.run and in `new_audio` (before the embed), audiobooks and e-books together, no request. Two volumes (`other_volume1311`): another number in every numbered series both are in, or same author + title with another number at its end. The number stays on the volume whose own Hardcover edition list has it (kept answers;
  list not kept: the tool wrote it from there, SRC_OWN1311 in the journal), or where you locked / entered it or undid the removal; proven for none or for both = removed from all, the next step that knows the edition fills the field. Other editions of the owner's volume keep it.
  No two volumes, whatever their numbers say (review): the same title (counting differs between e-book and audiobook, 'The Gunslinger' 0 / 1), 'Oathbringer' 3 beside '(Part 1 of 2)' 3.1, an omnibus / trilogy beside a volume. Both lists have it: 'ni' also gets '<isbn>!' = not even the own list brings it back
  (each filling step looks only at its own kind of books: audiobook 1 and e-book 2 would get it in every run and lose it here).
  'ni' in main_fields924.json = refused numbers: `guard()` lets them in only from SRC_OWN1311 (Goodreads has ONE page for both parts, a rescan reads the tag again: cleared again). An import run writes only to the new books; an old volume with the same unproven number is noted and cleared by the next full run.
  Dry run over the stock (10,166 books, 2,000 numbers on two or more entries, nearly all audiobook + e-book of one book): 3 books. The two above lose it, 'Mushoku Tensei' 5 (audiobook) loses 9781648275289, which is volume 11's. Journal source 'isbn_volumes1311'. tests/test_f1311_isbn_volumes.py
  F1312 (2026-12-24, facts, no rule): 'Tails of Wonder and Imagination' has the author Stephen King from its folder / file; no write of the tool. Its Hardcover book (2856598) gives `hc_books871` an empty author list: that function keeps only the role 'author', an editor (Ellen Datlow) would be dropped - whether Hardcover names one at this entry is not stored -, so 'no person known' and 'only an editor' look the same
  and no authors rule has anything to compare. Two more anthologies name one contributor only: 'From a Certain Point of View: The Empire Strikes Back' (Seth Dickinson, list empty) and 'Dark Screams' (Kelley Armstrong; Hardcover lists five contributors, no editor). 'Only an editor at Hardcover' alone would be no proof (Christopher Tolkien edits his father's books).
  F1350 (2026-12-24, 'soon nobody watches it'): new_books.py counts per kind (audiobooks / e-books apart) the last 100 new books and every week: right at once, 'was wrong' (another value stood there first), 'filled later' (empty first; a series
  that only got its number, 'Threshold Universe' -> '#3', too), per main field, and how many of the changes were yours (they count). Only changes in content within LATE_DAYS = 14 days after the import: a later one is a new rule going over old books;
  a value that was wrong within the 14 days stays a fault when a later rule changes it again ('d0' = the first time). New in new_books.json: 'fix.<field>.s' = journal source ('' = you; entries from before get it in the next run, one journal read, their
  time stays), 'd0', 'weeks' = {Monday: {a / e: figures}} (outlive the books, 60 weeks), 'told' = last line in the log, 'cut' = after a mass import only the newest MAX_BOOKS = 4,000 are kept and 'since' moves up, so that the others are not taken in again.
  More than ALARM = 5 of the last 100 of a kind WRONG (filled later does not count) = one line a day in the run log ('New audiobooks are getting worse', INFO: a WARNING could turn the run yellow) and a sentence in the overview block 'New books'; no message, no review entry.
  The block shows table, fields, weeks and the list (first value, value now, reason, changed by; the journal source is the tooltip, `new_source1350` in webui/app.py turns it into words). No request; summary of 286 books 1.4 ms. tests/test_f1350_import_quality.py
  Review 2026-12-24: a series you renamed / merged on the series page is 'joined' = no error (a rename in Audiobookshelf itself has no journal line and still counts as your change); a book that got a new id (moved) keeps its first result (`_moved`: same title, authors, length;
  else its error vanished and the corrected book counted as right); your change counts from its journal time, not from the next run; 's' is the write that changed the content, not a spelling rule after it; the week at the 90-day border is no longer counted anew without its Monday books.
  F1351 (2026-12-24, closes F1312): `hc_books871` keeps 'r' = [[name, role]] beside the authors (same request, same key: old answers stay valid and have none). anthologies.py asks for the candidates' roles + description (81 e-books = 1 request, 'ant1351:' in
  hardcover_answers.sqlite): one author, no audiobook here (else twin_step decides), no lock, not yours, words like anthology / stories or a kept answer with an editor, nobody, or 3+ names. Rule: our author is no editor there (nor by the text: 'he and co-editor ...'), and either a mere
  'contributor' / not named, or 'author' among 4+ others; the text or the genres call it an anthology ('collection' / 'short stories' is not enough). -> the editors alone (as F645 / F924 on the audiobooks; more than 3 = staff: nothing), without an editor our author + the next four, when two of them stand in the text.
  The other volumes decide the form (`follow()`): when all other numbered volumes of the series (audiobooks, too) show three authors and more, this one gets contributors as well, at most as many as they show, our author in front ('The Empire Strikes Back' like its two sisters), an editor they
  all name first ('Unfettered'); two forms or single names = no form. Review 2026-12-24, stays as well: one author with 'contributor' artists and an editor, a helper beside somebody else's 1-3 authors, 'the best of Lovecraft' of which Hardcover knows only the editor (`alone()`; there 'ten writers' /
  'short story collection' is no proof), another year's volume ('Best SF 12' / '13'), an unclear role 'editor/translator'. An editor Hardcover lists as author counts as one when the text says 'edited by <full name>'.
  Only editors and no text at all: the e-book's own first pages must say 'edited by' + anthology (`pages()`, one file, at night or fresh). Stays: the father edited by his son (author credit, or the same surname), one author's collected stories, the owner of the series ('The Dresden Files'), a list without our author and without an
  editor (Hardcover forgot Shawn Speakman at 'Unfettered III'), 'Gleanings', light novels with letterers. `file_author990` leaves such a book alone (journal source 'anthology1351'). Dry run with the kept answers: 2 books ('The Empire Strikes Back' -> Seth Dickinson + four contributors like its sister volumes, 'Dark Screams' -> its five contributors);
  'Tails of Wonder and Imagination' waits for its record (roles were never kept). tests/test_f1351_anthologies.py
  F1320 - F1326 (2026-12-24, raw-import bench: 740 books of the library as ABS showed them after the import, or with the folder name only; `first_run.py`). Without a proof nothing changes.
  F1320 e-book titles WITHOUT an audiobook (`ebook_meta.tail1320`: in the first look `_fields_all733`, so that Hardcover is asked with the clean title, and with Hardcover's book in `clean_titles_pass879`): a tail goes when every word of it is the own series, the own
  number (6, VI, sechster, sixth) or a label ('Lunapark. Gereon Raths sechster Fall', "A Scion's Duty, The Grand Game, Book 6"), or pure genre words ('- Historischer Roman', 'An Epic Portal Fantasy' -> empty subtitle). One word more and it stays ('Khan: Empire of
  Silver', 'Eragon - Das Erbe der Macht'). With Hardcover's book: 'Mythos: A Retelling ...', the colon a folder name lost, 'How ...' behind it. The series' own form '<series>: Volume N' (three volumes) is not replaced by the folder's title ('Black Summoner'). Measured on 101,878 Audible titles.
  'X: Star Wars Legends' is cut only when the book already stands in a Star Wars series: without one the label is the franchise rule's only proof (bench: 'Shadows of the Empire' lost its umbrella).
  F1321 `folder_name_only`: a volume whose first run is not over (history without new_pending at the start of the run) is no witness; the folder's series stays when its number is the folder's 'NN - ' and Audible's series has another one ('Ile-Rien' #3 / 'Fall of Ile-Rien' #1).
  F1322 `garbled_authors664`: a middle initial ('Jerome K. Jerome') or the author folder's own name is no doubled surname.
  F1323 one series under two names: the name no other volume carries goes ('Mickey Haller' #2 beside 'Lincoln Lawyer' #2; German book: the folder's 'Licht-Saga'); every other volume of the folder has the series -> it and the folder's number ('Pern Pass 3' -> 'Pern' #19); 'A Jack Ryan
  Novel' -> the library's 'Jack Ryan'. `series_fix732` takes no number over that another book holds ('Paladins of Shannara' #1 -> 'Shannara (Chronological Order)' #1). No language and no readable text: the language of three or more other volumes of the folder ('Ahren').
  F1324 the wider series EVERY other volume of the own one carries, with its number by the one distance all show ('The Fall of Shannara' #2 -> 'Shannara (Chronological Order)' #28); it must have books outside the own series, the number must be free, no other line in between. Taking one
  entry off each book of the stock: 197 came back right, none wrong, the rest stays silent. Journal source `first_series1323` (audiobooks in the series task, both libraries in the e-book passes before twin_pass1092; an e-book with an audiobook follows that one).
  F1325 'Full Cast' alone gets Audible's readers, and a match is taken, up to 1 % runtime when title, author (and for the match the reader) agree ('Assassination Vacation', 'Collapse').
  F1326 `co_late` also when one of Audible's co-authors writes own books here: the rest of the list waited for a second run ('Unfettered III'). E-books keep F889: Hardcover alone is no proof for a co-author ('Escape from Valo': the illustrator), the title page is read at the import.
  Review 2026-12-24: no cut inside the series' own name ('Hey, hey, hey, Taxi! 2' became 'Hey', 'Death: Genesis 4 (Death: Genesis 4)' 'Death'), the title's own 'Part I' / 'Vol. 3' stays in front of the series and 'vs.' ends no title; the line of a franchise is cut off a title only when the other volumes of the folder are called without it ('From a Certain Point of
  View: Return of the Jedi' stays); 'X Star Wars Legends' (folder name) gets its colon back in the first look, 'Star Wars The High Republic Escape from Valo' its title of the fixed list (F693, author checked), so that the franchise rule finds umbrella and number in the same run.
  `series_plan`: books whose own first run is not over (`raw`: `raw_now` audiobooks, no 't' in ebook_state.json) speak against a change, never for one; the witnesses must include books in the book's language (a German e-book keeps its German series name and gets no English one);
  a prequel #0 gets no counted number; the shop name rule needs a line without a common author or with four of them; the omnibus folder 'A-B - ' gives the number A-B when ABS has A or none ('1-3 - His Dark Materials'; all 23 of the library stand that way).
  `own_count` yields to the user's rule of 2026-11-22 when two finished volumes carry only Audible's series. F1325: `other_volume` (same series, other number: 'Arcane Kingdom Online' #6 / #7) stops the 1 % match, two different subtitles stop the 1 % cast.
  Not built, no proof in the kept data: '-1 - Four Shifters and a Stranger' (Hardcover's own position is -1, not 0.5), "Dragon's Blade/03 - The Dragon's Blade" by the folder name only (Hardcover's book is not found with it; with the file's ISBN the rule of F1320 works).
  tests/test_f1320_first_run.py
- F1370-F1375 (2026-12-24, findings of the check of 10,169 books; no new module, no new request):
  F1370 one person, two spellings. (a) Authors, `find_author_fixes`: the same co-author on two books proves a middle initial like a series does ('Heroic Hearts' Kerrie Hughes, 'Paranormal Payback' Kerrie L. Hughes, both beside Jim Butcher). Both forms are role names ('- editor'): only ONE of
  them alone still blocks. Tie -> the form with the initial. Two different initials, or both names on one book = two people. `remove_role_credits` compares with `mid_key1370`, or Audible's 'Kerrie Hughes - editor' would come back. (b) Narrators, `same_people`: a book read by one person alone has no colleagues
  as proof: same series, author AND publisher, both read alone ('The Forever War' -> George K. Wilson, 'Camelot' -> Philip Stevens). One book against one ('Upgrade': Henry Levya) only when a cast list in the texts of the SAME publisher prints the other form (`cast_texts1370`).
  F1371 subtitles: `RE_PITCH1371` = praise + shelf + word for 'book', nothing else ('A breathtaking fantasy adventure'); a genre the shelf words do not know stays ('A LitRPG Adventure'). `sub_series761`: 'ein Roman aus <own series> von <somebody>' is a label (Zamonien). NOT touched: sub-series labels
  ('Legend of Drizzt: Neverwinter Saga, Book 2', 'Sword of Truth, Book 4') - kept on purpose since F373 / F584 / F1166.
  F1372 descriptions: (a) texts_pass940 compared before / after with normalize_desc, which unescapes: '&lt;i&gt;' equalled '<i>' and the repair was never written. (b) shop_parts942 did not know our own kept forms 'From Publishers Weekly: ...' / 'From Amazon.com: ...' (F942) as a header; a review stays behind a blurb only when that says nothing
  (`weak1372`: < 200 letters or only the author's career), one about a tape / recording never, the signature of a shop's reviewer goes (`signed1372`; '-- Sam Sykes' and '-- Kirkus Reviews' behind a quote stay). (c) the twin's text was refused for 'narrated by Horn, who ...', 'listeners', 'FIRST TIME ON AUDIO!'
  (RE_LEAD1372). One text on several volumes / one line only: no stored source has another one, left as it is.
  F1373 e-book genres: BISAC codes in the file ('SCI015000') are translated (`bisac1373`) instead of thrown away; genre_pass985 finds those thrown away before in the journal (only source ebook_fields733, field still empty). General codes (FIC000000) say nothing, nor does a code of the other kind (`codes_here1373`: 'HIS...' in the fiction, 'FIC...' in the non-fiction library).
  F1374 year of a pair (`copyright1374`, year_pair_plan960): (1) the author's only copyright year = the file's own date = the earlier year, the recording came out in the later one, at most 3 years, no older source -> that year (not with an edition of the later year beside the recording's own - a book of January; measured where the answer is known: 71 of 71; the copyright alone 31 of 77 - never use it
  alone). (2) Hardcover's stated year has no edition, but the imprint names it -> the e-book follows ('Dungeon Desolation'). (3) Open Library's year = the recording's is no witness for the audiobook ('Teresa').
  F1375 order of the authors: ABS sorts by bookAuthors.createdAt; a scan links both in the same millisecond (105 of 665 co-authored books) and answers now one way, now the other. That is why the rule (F856 / F1092) saw nothing to do, and author_pass856 skipped a book whose listing and item differed. `loose1375`: a co-authored book
  whose authors we never wrote, new (3 days) or seen in the other order by our own run (compare 'Autor'), is linked again once in the order shown when the folder's author leads (`abs_author_order(firm=True)`; no journal line when nothing visible changes; author_links1375.json, runtime state). author_plan856: a book without a
  series follows two other works by the same authors in one order ('Why Does E=mc²?'). Your value, the title page (F889) and the undo rule win as before.
  Review of F1375: author_relink1375.json notes the order BEFORE the co-authors are unlinked; the note goes when they are back. A run stopped in between (or ABS refusing) left the book with its first author alone: `relink_repair1375` (start of author_pass856, notes older than 10 minutes) puts them back, only on a
  book that has the first authors of that order and nobody else. Every co-author is linked by a call of his own (`link_authors1375`: two in one call can share the millisecond again). Listing and book differ and the book was changed since the listing: left for the next run. Linked again without a visible change = a log line, no journal.
  Dry run: 5 + 3 + 18 + 1 + 10 + 2 books, every one read; 26 linked again without a visible change. tests/test_f1370_check_findings.py
  F1330 - F1334 (2026-12-24, 1,000 raw imports on the test bench): the first run of a new book is complete and in the right order. tests/test_f1330_first_run_order.py
  F1330: the metadata go into the files at the END of the run (`embed_step1330`): after the e-book task with its passes over all books (same_title867, clean_title879, number_pass859, main fields) and the years of the originals, before the author photos. They stood right after the series task: 6 of 193 files kept
  an old title, series or narrator, 97 some other old field. A step that fails in between does not stop the embed; a run that is stopped before it leaves the book out of embedded.json, the web UI's quick mode starts a run for it (up to 24 h). Unfinished series task (F550) = not embedded, as before.
  While a new audiobook waits for its embed the e-book task stops after 40 due e-books (`embed_waits1330`, like F799). NEVER put a step that writes title, series, authors, narrators, year, genres or text of an audiobook behind `embed_step1330`.
  F1331: Wikidata / Open Library block (429, 403, three failures) = no NEW request in this run; kept answers are used (the book's own or that of the same title and author, F815). An e-book without one gets 'yp' (due in the next run over the library); also when the budget (YEAR_LOOKUPS_PER_RUN) is used up, and
  up to 5 times ('ypn') when its own request failed (it was 'done' for 90 days). While the block lasts a book that waits only for its year costs no Hardcover request ('year_waits' in the summary). `year_backfill690` asks for books added in the last NEW_BOOK_DAYS before the stock.
  F1332: `genres_late1332`: the genre clean-up (`normalize_genres`) once more for the audiobooks whose genres were written after it (`GENRES_LATE`, noted in abs_update; genre_series, ebook_fill812, own steps of a run without library task): before the e-book task, before the e-books take the genres over, at the end. `fill_audio812` puts only the genres that came from the e-book on `AUD_GENRES`, not the book's own (a glued line was 'known' and stayed).
  Counts from the listing of the whole library, only these books are loaded and written; a theme among the genres goes on as a tag. Not in recordings.
  F1333: `first_steps1333` (new e-books only, both modes, after the series & author task): F1102 (volume between matched ones), F1115 (settled review entries, `again1115(only=)`), genres of the series, genre_audible825, text_audible829, the text rules once more (a tidied text can be too short). `twin_years1333` behind twin_pass1092: the
  year half of F833. The stock is only compared with. Each step leaves its mark ('nb', 'd1115', 'ag', 'at', 'ya') - the next run over the library asks nothing twice.
  F1334: `year_backfill690(update, ONLY_ITEMS)` after the main fields: the new audiobooks get the year the next run over the library would give (values ABS holds now, also books whose own step has decided), from kept answers or within the normal budget; no list, no other book.
    Review of F1330 - F1334: the skip for a book that waits only for its year (`year1331` in run_task) also holds when the budget is used up, such books come last (300 waited on 2026-12-24 = a whole run: with their old time they would have
    kept every other due e-book out), and a step that wants the whole book (F990, F1115, F1102, F826, F849, F1131) takes it off that list. YEAR_LOOKUPS_PER_RUN=0 waits for nothing. `series_years847` runs once more behind the passes that
    correct years ('My Bondage and My Freedom' 2018 -> 1855: its neighbour still had the reprint's year at the first call; no requests). The late genre clean-up is wrapped in keep_own_writes (no 'manual update' in the next run).
  F1335: `no_faith1335` (only F825, only the fiction library): Audible's shelves under 'Religion & Spirituality' go from an e-book's genres when Audible files the book on a fiction shelf, too, Hardcover's votes name a genre of that shelf and
  nothing of faith, and title, series and text say nothing of it ('Der Richter und sein Henker': 'Christianity', 'Religious Studies' -> 'Classics'; nf_majority656 had dropped the fiction shelf, it is back then). Without votes nothing changes. Dry run over the
  stock's e-books with a religion shelf in the kept products: this one book changes.
- F1380-F1404 (2026-12-24, 300 fresh books in the raw-import bench: 5 of 150 audiobooks, 23 of 150 e-books wrong in a main field; pure rules in `first_run.py`):
  F1380 `folder1380`: the import chain names the folder by the title alone; what the file has behind or in front of it, divided by a mark, is subtitle, label or series ('Stiff: The Curious Lives ...', 'Star Wars: Shadow of the Sith',
  'Caldé'). Only in the first look (`folder1st`, hc is None): 'The Skrayling Tree: The Albino in America' keeps its title once it stands. Nothing is cut when the folder is called like the series or several volumes share its name.
  Measured on the kept import states of 5,217 e-books: 602 titles right that were not; the only other one is 'The Skrayling Tree' + subtitle 'The Albino in America' - right as well: its sisters 'The White Wolf's Son' and
  'The Dreamthief's Daughter' stand here without Hardcover's tail, only the old title had kept it.
  Review: the folder's own label goes first ("Dragon's Time - Dragonriders of Pern, Book 22" in 'Pern/'); 'Stranger in a Strange Land, 1 of 2' (the file's count of its parts, the folder has the title); an ISBN, '(Unabridged)', '(... Edition)'
  never reach the subtitle. NOT built: '12 Miles Below: The Frozen Realm' #1 -> '12 Miles Below' - 'Mistborn: The Final Empire' in 'Mistborn/01 - Mistborn' looks the same and is 'The Final Empire' here.
  F1381 `lead1381` / `plain_label`: the own series and the own number in front of a real title ('12 Miles Below IV: The Mite Forge'), ', Book 5' behind one - with two volumes without the series' name, the folder or Hardcover.
  Review `ad_label`: 'Rebuild the World: Michigan: Post-Apocalyptic City-Building GameLit Book 3' (file and folder alike) -> 'Rebuild the World: Michigan': a last part that ends with the own number and names a shop's genre is an advert.
  F1382 `forms1382` (clean_titles_pass879): three or more volumes called '<series><same words>N' set the form ('Vol.06', 'Volume 6', '(Volume Two)', 'Sword Art Online 15: Alicization Invading'); writes only for new books (`raw`, `fresh1382`), but
  protects a title that has the form from clean_title879 for all. Audiobooks keep what stands behind the number.
  F1383 `typo1383`: one letter wrong in the first name; the folder's author has two other books, the file's none. F1396 `people1396`: 'A B, C D' as one name, 'Rovelli, Carlo, Carnell, Simon', 'Blood Pact # Dan Abnett', 'PhD'.
  F1384 series_plan `renamed`: 'The Saxon Stories' #2 in the folder of 'Last Kingdom' (#1 there). F1395: a wider number that another book holds is replaced by the one the distance gives. NOT built: an unnumbered wider series every other
  volume has ('Solar Cycle') - 'The Frugal Wizard's Handbook' is no Cosmere book though all other 'Secret Projects' are.
  F1386 `alias1386`: Hardcover's name of a series ('Homo') through the author's other volumes with the same number ('Sapiens'), per language; F1387: a publisher's series held with four authors ('Very Short Introductions').
  Both measured by taking the series off every book: 113 more filled, 113 right. F1388 / F1393 clean_title879: 'Ciaphas Cain: Duty Calls', "...: Reese's Book Club", '(Wing and Claw Collection)'.
  F1389 number_doubt915: '#3.5' from Hardcover alone when three volumes are counted like Hardcover, one author, the folder silent. F1390 sub_series1161 in quick runs for the new books (one request), and the volume right behind the last.
  F1391 the Audible search reads '&' as 'and' and '06' as 6. F1392: no language, nothing in the English stores, a German title: www.audible.de is asked with the same checks (what the main search had nearly taken is kept).
  F1397: the file is called like its series alone (#2 and up) - the folder names the volume ("Artemis Fowl" in "02 - The Arctic Incident").
  F1394 label_tail without a separator: 'That Time I Got Reincarnated as a Slime, Vol. 9' had become 'That Time I Got'. tests/test_f1380_fresh_books.py
  F1398 (abs_update, every step): 'The Romanovs: The Final Chapter' swung - the book step, own_title852 and main_fields924 cut it, same_title867 joined it again. In non-fiction the series' name in front belongs to the title unless two volumes (itself included)
  carry it, one is called by it alone ('Cosmos') or Hardcover's book is called without. Over the stock and the whole journal only this title is affected; fiction keeps F574.
  F1399 same_book_1pct: 2 % instead of 1 % when Audible names three or more readers ('The First Time I Saw Him' {Full Cast}). F1400 `author_reads1400`: 'A City on Mars' {Brittany Pressley} - Audible's further readers of the same recording are
  all authors of the book: its list (39 of 39 such books in the stock have it).
  F1401 hc_acceptable: 'Homo Deus' without a language finds Hardcover's 'Homo Deus: A Brief History of Tomorrow' (F659 asked for a language that says English); the German-looking ones stay out.
  F1402 (author_pass856, `folder_first1402`): a book whose author order is ABS's chance (loose1375) goes with the folder's author first ('Why Does E=MC² ...': Forshaw led in two live runs), linked again once. Before the folder: the
  order of the firmly linked volumes of the series, the title page (F889), the audiobook's list, your value, locks, undo. A loose book left alone gets a log line with the reason (debug for lock / own value / folder names nobody).
  F1403 (`typo_pass1403` in people_pass871, `typo_hc1403` in hc_acceptable, `witness1403`): 'Phill Kelly' in file, folder and at Audible, Hardcover and the cover 'Phil Kelly'. One letter in one word, the same title at Hardcover AND a witness
  (cover lettering of one edition, or two other works here and none by the other name) -> both editions; author_typo1403.json (runtime state) keeps the pair: match_author takes both, abs_update lets no source write the wrong one back.
  Stock 2026-12-24: one book of 5,244.
  F1404 (`recorded1404`): an e-book's year is never later than the year of the recording in its folder (Audible's release of the proven product, or the audiobook's own year when later): year690 and abs_update refuse it ('Ascension' 2021 ->
  Open Library's 2024), year_pair_pass877 takes the audiobook's year for those that stand there, only when the e-book's file, Hardcover, Wikidata or Open Library say the same (review: 'not later than' is no year - stock: 'Ascension' 2021; "Ringwall's Doom" 2020 stays). A value of yours stays.
  F1405 `reader1405` (_fields_all733): 'Stranger in a Strange Land' by 'Larry McKeever, Robert A. Heinlein' - a further name without a book of his own that reads audiobooks of two other authors is the narrator (stock: this one book, nobody else).
  F1406 series_plan `plain`: "Morris' Theodore Roosevelt" in the folder 'Theodore Roosevelt' is 'Theodore Roosevelt'; never the other way round (three volumes imported together: volume 1 had been right and got the shop's name of the
  two others), and volumes whose first run is this one (`new`) prove no name against the folder's own. Volumes that were here before do ('Hercule Poirot' in 'A Hercule Poirot Mystery/').
  F1407 same_title_plan867: 'Genghis' + 'Bones of the Hills' #3 beside two volumes 'Genghis: ...', Hardcover's book is called by both.
  Beside F1380: umbrella_pass884 also reads Hardcover's own 'Star Wars: X' title when F1380 has cut the banner from ours.
  F1430 - F1432 (2026-12-24, 'Iron Fist' {Doug Ramsdell}: author AND narrator 'NLS BARD Program' from the file's tags; Hardcover's 'Iron Fist' was refused six times for the author, title, text, ratings and the e-book of the folder were lost with it).
  Why nothing fired: nonperson_credit / real_author_filter clean AUDIBLE's list, company_name691 needs the publisher's name (empty here), F1396 / F1383 / fields_fix733 are for e-books, the narrator rules need Audible's product of the same recording.
  Now `first_people1430` (process_queue, source 'first_people1430') runs before the first search of a new audiobook, `people1430` in _fields_all733 for e-books. Never over a lock, a value of yours (`held1430`: manual_fields.json, your choice in the journal, undo); Audible's verified
  product still overrules it. A 'missing' / 'paused' of Hardcover that was asked with the wrong author is dropped, so the same run asks again ('next check after 20 h' otherwise). What ABS refused is not used for the searches either.
  F1430 `nobody1430`: services (NLS, BARD, LibriVox, Project Gutenberg), labels, companies, web addresses, 'Unknown', a cast as AUTHOR, the book's / series' own name in the author field -> the folder's person (`folder_person1430`: not when the folder is
  the series, the title, 'Various', two people); beside a person it only goes ('Bill Press' stays; the book's own name only when no person can be called so: 'Dolly Parton' by 'Dolly Parton, Robert K. Oermann' keeps both). A finished book too while such a credit
  stands in it (stock: 'The Great Courses' beside Elen Feuerriegel) - when it is processed in full, a ratings-only turn does not look. 'Various' / 'Anonymous' as author, casts as narrator stay.
  F1431 the file's author is somebody else than the folder's: he is the folder's {narrator}; e-books: the audiobook of the folder names the folder's author and not him; or - new book, ONE author, the file's title is the folder's (`fits1431`; another title and another
  author = another book lies there) - Hardcover has exactly this title by the folder's author. Audiobook (without ASIN, `online1431`): and a second question finds none of this title by the file's author - 'Iron Fist' exists several times, the chain's wrong file has to
  keep its author so that Audible finds what really lies there; the e-book of the folder is no proof (its author may be the folder's, too). E-book (without a Hardcover book): there the folder's author is what lets ebook_content see the wrong text. No answer proves nothing.
  `akin1430` = no proof: shared word, one-word pen name, other script, similar spelling. The other volumes of the series alone are no proof ('The Night of the Triffids' in 'John Wyndham/', War of the Spider Queen in 'R.A. Salvatore/').
  F1432 the narrators are nobody or the author, the folder names another reader -> the folder's (the author as reader stays when there is an ASIN: its product decides); an EMPTY field is filled only at the end of the run (`folder_reader1432`), so that Audible's names
  come first. Such books stand in FILLED_NARR: the folder may be the chain's guess and is no second witness for a recording; Audible's list and the recording (F1280) replace it.
  Replayed on every author / narrator value the journal ever replaced: none gives another person; stock 2026-12-24: 'Iron Fist' and one of the other 10,183 books.
  F1433 was taken out in the review ('Rescue Run', 1991, by 'Anne McCaffrey, Todd McCaffrey': Hardcover names Anne alone, his other books here are all 5+ years younger): a co-author's first book looks exactly the same, Hardcover leaves out co-authors in 77 other books of
  the stock, every one of them right, and the file itself names both. It would have been a rule for one book: change that one by hand.
  tests/test_f1430_people.py
- F1410-F1420 (2026-12-24, 23 % of the raw e-books differed in the subtitle, nearly always empty; four errors of e-books imported that day). tests/test_f1410_subtitles_publisher.py
  F1410 (`tagline1410` in _fields_all733): 'Hell Difficulty Tutorial 7: A LitRPG Adventure' in the file: the genre line cut off the title becomes the subtitle (e-books without an audiobook in the folder, no subtitle).
  F1411 (`hc_sub1411` in hc_step): Hardcover's subtitle never reached an e-book: hc_subtitle_fill666 waits for `_cc_ok`, set only on the audiobook path. Non-fiction: taken; fiction: only a genre line or 'A Novel of ...' (`novel_line1411`):
  what else stands there is junk ('A Discworld Big Comic', other volumes' names). The checks behind it (F755, F835, F972, F672) stay. Review: advertising the older checks let through (`RE_SUB_AD1411`: 'With a New Afterword', 'Book of the Week', 'Three Books in One') and an English line on a German book: none.
  F1412 (`file_sub1412`): a subtitle that came with the FILE (no journal entry) and is in another language, the label of a sub-series or, in fiction, the title of another book of the author goes ('Mécomptes de fées', 'Eragon').
  F1413 (`abroad1413`, isbn_pub755 and main_fields.publishers): Hardcover's edition 978-3-522-16857-1 (Thienemann) of 'Momo' names 'Salamandra'. A house with five or more numbers in the kept edition lists, 80 % of one country that is
  neither English nor German, and none but this one of the ISBN's country: not written, taken off, does not come back. Not `block_house1011` (needs the block's other books), that one may fill it afterwards.
  F1414 (`zero1414` in series_step732, `number_doubt915`): the chain's '00 - ' means NO number known, and Hardcover files unnumbered shorts at 0. #0 goes from a 'Short Story', or when neither Hardcover nor Audible's list has a 0. F1550: `fill_folder_numbers` sees ABS's relPath, which has no 'ebooks' in it, so it gave the 0 back in every run (31 times on 2026-12-25): `ctx['ebooks']` now says which library it is.
  Only without an audiobook; a prequel keeps it. Review: Hardcover's position 0 is a number only when its 'details' text begins with 0 (`hc_position1414`, wherever a position is read: 42 of 115 kept books at 0 have none,
  'Rescue Run', 'Regia Occulta'); the kept answer of the series pass (ser863) beats a position noted before that. A '00 - ' folder never writes a 0 (polish736 brought the one of 'Stories of Hope' back in every run, abs_series.fill_folder_numbers would have for 'Rescue Run'; folder_series858),
  and series_pass858 asks again when a new book's Hardcover book is known.
  F1415 (`late1415` in YS.decide): Wikidata's year two or more years after EVERY Hardcover edition, two of them of Hardcover's own (= earliest) year: Hardcover's ('The Adventure of Johnnie Waverly' 1979 -> 1923).
  F1416 (`other_volume1416`): folder_series858 needed two other e-books with the series; one is enough in the SAME series folder under another folder number ('Rebuild the World: Alaska' when volume 3 came). Single books stay without. Review: the import run of the second volume writes the first one, too (`ONLY1105` is widened for this one write).
  F1418 (`forms1418`, new books, clean_titles_pass879): what forms1382 leaves: ALL other volumes from #2 on (three or more) have one form and the book itself or Hardcover's title says which volume it is ('Path of the Berserker II',
  'Alicization Exploding' -> 'Sword Art Online 16', 'Part 5 - Avatar of a Goddess Volume 3'). Whole stock, each volume as if new: nothing changed but one apostrophe; raw values: 157 right, 0 wrong.
  F1419 (`one_too_many1419` in hc_step, source file_author1419): a co-author too many in the file. Never on Hardcover's word alone: it names one author for 45 of 337 e-books with several.
  F1420 (`credited1420` in narrator_coauthor665, `library_form1420` when written): Audible's co-author counts as credited when Hardcover's entry names the person in another spelling: accents, a middle initial or Jr / Sr on ONE side only
  ('Elio M. García Jr' / 'Elio M. García', 'Michael T Anderle' / 'Michael Anderle'). Exactly one of all its people, as Author. Written is the library's form. Stock: 0 books change, 50 confirmed pairs, all one person.
  Review texts as descriptions ('London', 'Dissolution' by Sansom): two works in 10,170 books, blurbs use the same words ('Naomi Novik delivers ...'): no rule.
  Audience genres (F1450 - F1454, 2026-12-24: 'Iron Fist' + 'Solo Command', X-Wing 6 + 7, were "Children's Audiobooks" / "Children's Books"). Source: Solo Command's own Audible product has ONE children's shelf ('Action & Adventure') beside two
  Science Fiction ones; Iron Fist (no Audible product) took all genres of ONE volume in `fill_one` (need = 1), its e-book from the audiobook. Hardcover was not the source (1 vote per genre, below HC_GENRE_TOP).
  USER DECISION 2026-12-24 (changes F626 in this one point): the CHILDREN'S genre may go also where Audible's own shelves of the product name it, but only where the script proves it alone; in doubt it stays, no hand list, no review-list entry.
  Young Adult that Audible names stays as before (F626). Switch `abs_series.AUDIBLE_NAMED1451 = True` (False = the answer of 2026-12-08; F1450 and F1454 do not depend on it. Switched off again only a few books get the genre back by themselves: F474).
  `abs_series.audience_off1450()` decides per book from Audible's fixed ladders, never from the genres the books carry. F1451 teen AND children's shelves, one proof of three, never when the readers say children more often than teens: (a) 3+ teen shelves
  per children's one; (b) 3+ other volumes, 3/4 of those with shelves, have more teen than children's shelves; (c) at least as many teen shelves and 4+ readers with one word for Young Adult (TEENS1451), at most a quarter as many for children. F1452 one
  children's shelf beside 1+ adult ones, 4+ other volumes WITH shelves (also other writers' volumes of exactly this series name), none for children, 3/4 for adults, no reader's vote for children. Every numbered series of the book has to say it.
  F1453 (silence of Hardcover's readers alone) was taken out: 'Classics' is no genre for adults ('The Old Man and the Sea').
  F1454 no ladders of its own: 3+ other volumes of the author (and at least half of them) have ladders and none names the audience; one children's shelf beside 2+ adult ones is no word about ANOTHER volume when three others for each such one are silent
  ('Solo Command' beside 'Iron Fist'); every numbered series of the book has to say it (Discworld 30 = Tiffany Aching 1); another edition of the volume or another writer's volume naming the audience keeps it; not in a series for the young ('High Rhulain', Redwall). One reader's vote for the audience keeps it; Young Adult Audible names for the product stays (F626); children's shelves ONLY stay (middle grade inside Star Wars).
  `fill_one`: an audience genre only from most volumes. Mark 'aud1450|<key>' in genre_series_drops.json (rebuilt in every series task; not for locks, MANUAL_FIELDS, yours981, review decision 'keep', never the only genre): `rebuild_genres`, hc_fill and lost_genres1103
  respect it, `genre_pass985` takes it to the e-book of the folder ("Children's Books" too). First run: `ebook_meta.audience_now1450()` in the book step and in audible_genres825, before the write; no listing = no new proof (the mark holds while the shelves are the same). An e-book without an audiobook: F1454 against the audiobooks.
  The mark never holds back Young Adult that Audible names, nor a children's shelf the book step does not find refuted itself (`audience_marks1450`, `series_drops1450`: read these, not genre_series_drops, for an audience): shelves younger than the mark, marks of a run with the switch on. The e-book does not follow a mark
  while its audiobook has the genre itself (removal undone), nor F1454 when its audiobook lies in another folder (twin step). Stock, F1454: Iron Fist + Nerilka's Story (both editions), e-books How a Realist Hero 20, Shades in Shadow, Nova Terra: Titan;
  F1451: 17 pairs (Hunger Games 1 - 3, Maze Runner 2 + 3, Lunar Chronicles 1 - 4, Brisingr, Inheritance, Six of Crows, Shadow and Bone, Seraphina, A Map of Days, Unsouled, The Book Thief), F1452: 5 pairs (Solo Command, Mushoku Tensei 22 / 24 / 25,
  A Twist of the Blade); second run 0. Kept, proof not enough: The Rithmatist, Akata Witch, Shadow Scale, Unwholly, Undivided, The Maze Cutter, The Old Man and the Sea. F1454 tested by taking the shelves away from every volume whose audience Audible names (691 labels): 18 lost it, all odd shelves in series for adults, no middle grade. Left on purpose: Tehanu (own value of 3 Dec), The Great Cleric (2 volumes with ladders),
  Zero Enigma, Ciphers of Muirwood, White Fang, Kim, Call of the Wild. tests/test_f1450_audience.py.
  Forms and the sneak preview (F1460 - F1462, 2026-12-25; tests/test_f1460_forms_and_preview.py). F1460: 'How a Realist Hero Rebuilt the Kingdom: Volume 20' had only 'Light Novel' left (F1454 took the children's genre off), and genre_pass985 fills only an empty e-book.
  `abs_series.only_forms1460`: Light Novel / Short Stories / Anthologies alone say nothing about the content; `ebook_meta.form_fill1460` adds what 60 % of the series' volumes tell (two others that tell something; volumes with only a form do not count), else Hardcover's votes by votes_genres985; the form stays,
  in the same run as F1454. Not for an e-book with an audiobook (it follows that one; `series_genre_fill` never stopped at a form, no audiobook has only one). Not forms on purpose: Classics, Poetry, LitRPG, Young Adult.
  F1461: a series called a collection / library / works, or after its author ('The Yoru Sumino Collection'), holds separate books: only those of its genres that a reader of this very book names on Hardcover (one vote). Stock: Realist Hero 20, 'I Have a Secret', 'I Will Forget This Feeling Someday'; second run 0.
  Still only 'Light Novel', no proof: 'Ripping Someone Open Only Makes Them Bleed', 'Distorted I Love You'.
  F1462 (e-book 'Reckless', sticker 'SPECIAL SNEAK PREVIEW!'): the lettering was read ('SPECIAL | MSNEAK | PREVIEW!'), RE_PROOF did not know the words. `RE_PREVIEW1462` = PROOF, only as lines of its own and only when nothing on the cover may announce something inside (`RE_INSIDE1462`: 'Dragon Rider', 'Eragon', 'The Firm'
  promise a 'sneak peek' of another book: final covers). 10,335 kept letterings: this one hit.
  Review: RULES 3 -> 4 with RULES_AUDIO 1 -> 0 ('Reckless' had been looked at under 3 and look() would never have judged it again; the 5,277 e-books are judged from the kept letterings, newest first, the audiobooks stay at 4). The sticker at 300 - 400 px width reads 'PREVIEWI' / 'PREVIEWT' / 'REVIEW': a small copy passed the
  gate as the better cover. Nothing found = the cover stays (PROOF is never taken off), asked again after 1 / 7 / 30 / 90 days. A clean 500 px high one is taken for the 750 px one; the search for a larger one later (F765) goes through the same gate. F1461: also a series after the surname alone ('Sanderson Curiosities').
  F1460: a genre that tells something stands first, never the form or the audience.
- F1470-F1485 (2026-12-25, the next 293 fresh books, set frisch3): a new book is right after its first run, part 4: only cases where the proof was there (`first_proofs.py`). Leave-one-out and first-state figures are of the stock of that day.
  F1470 Audible's title that only drops the article is not taken back in by the next step, which gives a title that is the series' name alone Audible's longer one ("The Hitchhiker's Guide to the Galaxy").
  F1471 (`swapped1471`, before F1430, new books) author and narrator swapped in the file: the folder's author is the only narrator and no author; the 'author' has written nothing here; the folder's author has books here or the other one has read some. First states: 12 of 12 were swapped, no other book fits.
  Volumes that look swapped themselves are no witnesses (WROTE1471 / READ1471). A lock or value of yours on one of the two fields: nothing.
  F1472 (`more_series`) the folder's series with the folder's number, when every other volume of the folder has it that way and number and series are free (see the review below; else `fill_folder_series` adds it without a number: 'Straken'). New books only ('The Lord of the Rings' in '01 - ' has none on purpose), no omnibus.
  F1473 the folder's name of a series with several authors ("R.A. Salvatore's War of the Spider Queen" for 'War of the Spider Queen'): same number, only the owner in front is more.
  F1474 title = series + trilogy / cycle / chronicles ..., one whole number from 2 on -> the folder's title ("The Night's Dawn Trilogy"). F1475 the own number behind a cut series name goes ('1. Die Gefährten').
  F1476 the article the file lost, when folder AND Hardcover have it ('The Plantagenets'). F1477 two other volumes have the formula as subtitle ('The ... of Morrigan Crow'): title and subtitle are divided the same way; first look only.
  F1478 a single novel's 'series' that is its title with ONE letter different ('Criptonomicón' #1). F1479 a Star Wars book without any series is looked up in the fixed list, too (title + author).
  F1480 co-authors (F889; Hardcover must credit him as Author of this very book): ONE other volume of the series with both is enough (30 of 30), or its own description names him in full and he has another book here (76 of 76; without the description 32 of 49, no proof). New audiobooks without an e-book take part.
  A brand in the possessive ("Tom Clancy's") is no naming.
  F1481 the wider series with Hardcover's number under ANOTHER name ('Dragonriders of Pern' = 'Pern'): the names belong together when Hardcover counts four or more volumes here like the library and at most one in ten otherwise. (F1455 is the case with the same name.)
  F1482 an UNNUMBERED wider series of all other volumes ('Solar Cycle') only when Hardcover's list of this very book names it: 'The Frugal Wizard's Handbook' is no Cosmere book.
  F1483 a paragraph 'Der Sprecher: ...' / 'About the narrator: ...' of the audiobook's text goes as a whole (`twin_paragraphs755`): one of its sentences without a clear audio word kept the plot from the e-book 'Tintenherz'.
  F1484 (`missing_plan865`, `edition1484`) a translated volume without a series ('Tintenblut' = Hardcover's 'Inkspell', 'Tintenwelt' #2): F865 compared Hardcover's title with ours and stopped. The kept edition list must have our title in our language;
  the series comes only from books here in the same language, by name or by F1386's alias ('Inkheart' at Hardcover = 'Tintenwelt' here), never the original's name. A number another book has is not given.
  F1485 (`other_name1485`, in `hc_acceptable`) 'Rebuild the World: Maine' is not Hardcover's 'Rebuild the World: Alaska': both '<own series>: <name>', no word in common, no number / label / tagline / franchise. 10,127 accepted matches: none refused.
  Titles: all volumes of 'Rebuild the World' stand without the series' name (F852, 24 and 25 December): one form, a second pass writes nothing.
  No rule: 'From a Certain Point of View: ...', 'A Man on the Moon: ...' (Hardcover's short address is no proof for 'A: B'); 'Throne of Glass' whose file is a novella (content check).
  Review of F1470-F1485 (2026-12-25, defects found and corrected):
  F1471 a firm as 'author' ('Harper Audio') is no reader (people1430 puts the folder's author in, the reader stays); a folder author who reads books here: only when the other one is known as a reader.
  F1472 the folder's number is not given when another book of the same library lies in the folder with the same number (`series_plan` makes ONE work of the two: 'The Maid's War' got 'Poisonwell's 'Muirwood and Mirrowen' #3),
  when the title joins two volumes ('Titan and Greymane' = #1-2: 'Greymane' stands here, or the folder goes on with the number after the next), or when the book's own series still stands without its number ('Amplitude').
  Taking series / numbers off: 6,696 right, none wrong (before: 6,747 and 4 wrong). `held` (F1481, too) sees such a second book.
  F1478 only two letters that languages write for one sound (i / y, c / k, s / z ...): 'Awakened' #1 of 'Awakener' is a series.
  F1480 a name behind 'translated by', 'foreword by', 'read by', 'for fans of' (`_DEED1480`) is no proof: Hardcover credits many translators without a role.
  F1483 at Audible the heading stands on a line of its own ('<b>Der Sprecher: </b><br />Der Schauspieler ...'): only the heading went, so 'Tintenherz' still had no text. The lines below go with it, to the end of the paragraph.
  'Der Erzähler:' / 'The narrator:' may be a figure of the novel: only with a word about the recording.
  F1484 a translation in several volumes ('Der Engelsturm' beside 'Die Nornenkönigin' = 'To Green Angel Tower'; '... 1' beside '... 2'): `edition1484` = 'split', the series comes without a number. Second review: one word in common is no proof
  of one book ('Das Erbe von Winterfell' beside 'Die Herren von Winterfell'); no number either when the folder has another one ('03 - Der Thron der Sieben Königreiche' = 'A Clash of Kings' #2) or a volume of this language stands here with another
  number than at Hardcover. The same number in the folder proves it ('03 - Die Wiederkehr des Königs' beside the older translation).
  F865 (old) gave a book the series name of the other language when the TITLE was the same ('Der Engelsturm' -> 'Memory, Sorrow & Thorn', 'Düsterer Ruhm' -> 'Lightbringer Saga', and since the German 'Tintenherz' stands here
  'Inkspell' -> 'Tintenwelt'): only names of books in its own language. Taking the series off each German book: 84 right / 11 wrong before, 86 / 0 now; English 3,241 right as before.
  F1485 not for a book with our series and number, not when the edition asked for by its number is called like ours, not for another spelling ('Defence' / 'Defense').
  F1323: without the library's list of series names (outage) no name with a comma is given: two glued ones ('Riyria Universe, The Rise and Fall').
  F455 (frisch3: 'Commander in Chief: Jack Ryan, Book 11'): the label's name may be inside the book's series name ('A Jack Ryan Novel'), and the label is cut once more when 'Tom Clancy' is off the front.
  F1486 (in F1491's `RE_RIGHTS`, F1290's `several`) a line 'BURNING TOWER TEXT COPYRIGHT © 2018' is the title in front of it, no second book: the file of 'Burning Tower' was 'wrong' ('holds 2 books'), a new download was ordered, and a wrong file keeps
  its title with the label 'Benjamin Ashwood Book 5'. Test: tests/test_f1290_several_books.py. 826 files read with and without it: only this verdict differs.
  tests/test_f1470_first_proofs.py
- F1500-F1502 (2026-12-25, 03:22: the new audiobook 'The Lost Stories' came as Ranger's Apprentice #11, the number of 'The Royal Ranger: A New Beginning'; 'The Red Fox Clan' 12 and 'Duel at Araluen' 13 stand here, too): two books of one series on
  ONE number, because two sources count differently. `other_count1500` in number_pass880 (same entry in number880.json with 'f': 1500, same guard, locks, undo and brake as F880; journal source 'number880'). No request.
  Sources (`said_`): the series on Audible's own page of a verified audiobook, the kept series lists (series_members.json, by ASIN and by title: the e-books), Hardcover's kept number in this series. What they said of the 14 volumes: Audible 1 - 13 for the
  novels (both orders alike) and The Lost Stories WITHOUT a number, last in the list; Hardcover The Lost Stories 11, and of the three later ones only 'The Royal Ranger' 1 - 3 is kept. No source names a number in between: it has none now, in both editions.
  F1500 a source decides when it lists EVERY book on the number, gives it to exactly one of them, counts at least three other volumes here like the library and none otherwise (one is enough when only new books would lose the number: a trilogy).
  The others get the number it names (10.5, or the right one), never 0, one that another book here has or one Hardcover contradicts; else none. Two sources that give the number to different books: nothing. A number once named stays when that source is silent.
  F1501 no source decides: a new book (NEW_BOOK_DAYS) does not get the number an older one has, unless one source names it for the new one and also lists the older one (with this number or another / none), a source names it for the new one alone, or the new one's own title says it ('Overlord, Vol. 1').
  Older = added NEW_BOOK_DAYS or more before it; books that came closer together (one import): only the one a source names keeps it, else nothing, today as in a month. Two books of the stock: nothing.
  Review (2026-12-25): the order of one import decided after 30 days, when only the first file had stopped being new. One book under two titles ('Red Country' / 'Red Country: A First Law Novel', 'Colour' / 'Color', part behind the colon, same folder) is one work.
  Who lost a number before has no claim on it (list gone for a while: both books lost it). One entry per book: a collision in its second series does not push the first out. The entry finds its series in the glued listing
  ('Elfhame, The Stolen Heir Duology #2'), else the number came back every other run. The guard takes 'Ranger’s' for "Ranger's".
  New audiobooks: at the end of their own run (`new_audio`, before the embed; only the new book is written, the e-book follows in the next full run); new e-books: in the closing steps as F880.
  Untouched: other language or author ('Harry Potter', the two 'Inheritance'), one work (same Hardcover book, similar titles: 'The Wandering Inn (Rewrite)', a second narrator), omnibus / part / split volume, Star Wars and umbrellas, locks, your own series.
  The entry goes when no other book holds the number any more (a missing one still holds it). `abs_update` says False when the guard drops what the folder rule wants ('11 - The Lost Stories'), else the log said 'number set' in every run.
  F1502 F880's 'folder and Hardcover say #34' is no proof when 34 is the book's number in its OTHER series: 'Thud!' on a taken number of 'Discworld: Ankh-Morpork City Watch' got Discworld's 34 there (found by the test below, never happened live).
  Dry run over the stock (10,197 books + the two new ones): only 'The Lost Stories', audiobook and e-book. All kept listings since 23 December hold no other case but The Maze Runner Files (#6 beside 'The Maze Cutter', solved then).
  Counter-test: 14,800 invented collisions (a volume gets another volume's number, folder too):
  the own number came back 9,103 times, off 398, nothing 5,295; another number than the library's 6 times ('Perfect Shadow' 0.5 at Audible, 0 here), the wrong one of the two lost it 5 times (no source knew
  the number of the right one, or the list has another order: 'Prelude to Foundation'). A second and third pass write nothing. When the proof comes later and says the opposite, the entry of the book that lost its number wrongly goes, so that a source can give it back.
  tests/test_f1500_two_countings.py
  F1503 (2026-12-25, live 'Yoda: Dark Rendezvous' got Hardcover's subtitle 'Dark Rendezvous: Star Wars Legends'; F667 knew only a piece of the title, F708 / F810 only the series): a subtitle all of whose parts (split at ':', ' - ', brackets) are a piece
  of the own title or the name of one of the book's series, bare or with 'Series' / 'Saga' / 'Book N', says nothing (`says_nothing1503`, called by `sub_repeats667` with the series). Another number than the book's is no own label (F373). One part with a word of
  its own keeps the whole line, as does 'Teil 1' / 'Part 1' alone (half of a split volume) and title pieces in another order ('Love: A History' on 'A History of Love') ('A Cosy Collection of Legends & Lattes Short Stories', 'Dune: A Novel of Arrakis'). No source writes it (`abs_update`, beside F791; all but your own edits), and `main_fields.run` clears one that stands there: in the run of the new book
  (`new_audio`) and in the full run alike. Dry run over 1,990 subtitles of the stock: no change ('Musashi' keeps 'An Epic Novel of the Samurai Era', which is also the tail of its series' name). tests/test_f1503_subtitle_says_nothing.py
- F1520-F1527 (2026-12-25, set frisch4, 268 fresh books: 13 with a difference): rules for the KIND of difference, not the example. Test: tests/test_f1520_kinds.py. Figures are of the stock of that day.
  F1520 (`major1520`, after forms1418, new books): the form of the title that three other volumes and two thirds of them have; a single exception ('Recollections') or a name behind the number does not stop it. The book must say its number in its
  title or Hardcover's title must. Leave-one-out with the files' own titles: 380 instead of 301 right, none wrong by this rule. A part of the series with volumes of its own ('Spring Log III', 'Unital Ring III', two others have it in the title) keeps its long form.
  Review: nor when most of the others carry a name behind their number ('Sword Art Online 14: Alicization Uniting').
  F1521 (`two_people1521`, in `fields_fix733` behind F783) two full names in one author entry become two; one word ('Simon & Schuster'), a firm, a group or a phrase and all stays.
  F1522 (`subtitle_series1522`, in `series_step732`; F906 is the audiobooks' side) a trilogy has no volume 7: the book's own subtitle '<other> Trilogy, Book 1' is the series, in the library's spelling. Never by the number alone ('River of Silver' #4).
  F1523 (`era1523`, in the franchise pass) 'Star Wars: BBY 3643' / '44 ABY and beyond' is a date, no series: it goes, Hardcover's series of the matched book comes when library or Audible know its spelling, else only the umbrella stays. A name behind the date ('25 ABY: The New Jedi Order') is a series.
  F1524 (`own_first1524`, `first_number1524`, in `missing_series865`) a book called like a series of its author whose volumes 2, 3 ... are here without a gap and without volume 1 gets that SERIES ('What If?'). The NUMBER 1 only when a source names
  it (user: nothing is guessed): Audible, Hardcover (unless it counts one of our volumes otherwise: 'Foundation'), the folder, the subtitle, the title in the file's record, a kept list of the series that has a volume of ours, too. Two numbers = none; the folder
  alone not when the book's text names a later volume ('Four Past Midnight' #1-4). Without a source the series stands without a number and every run looks again (journal: our own series_missing865 entry only), written as series_number859.
  Not when younger than another volume, a collection by title or subtitle, or numbered otherwise by Hardcover. Leave-one-out with the folders of the import: 358 of 358 get the right series, 328 with #1, 30 without a number. With volume 1 taken out and a later volume or
  omnibus of the series' name (30 cases, 'MaddAddam', 'The Dark Tower', 'Lonesome Dove'): no wrong number, 6 get the series without one, 24 nothing.
  F1525 (same function) 'A Very Short Introduction' as subtitle = the collection, without a number (F659 did it for audiobooks with a verified Audible match only).
  F1526 (`label1526`, in `title_rules743`) "Ranger's Apprentice 12: The Royal Ranger", #11 here: '<own series> <any number>' in front is a label when the folder confirms the rest ('The Royal Ranger - A New Beginning'); a folder with the label in it ('Dungeon Life 3 - An Isekai LitRPG') does not.
  The audiobook of the same folder then pairs by itself ("volume number 12 not the audiobook's" was the refusal); the pairing is not looser: of 4,718 first states with an audiobook in the folder 15 are refused, wrong files but for a few.
  F1527 (`library_name1527`, in `series_step732`) a new e-book under a series name merged away earlier (series_aliases.json) gets the library's name in its first run, when only this book carries the old one, you do not keep the two apart (merge decisions) and the book has no other number in the library's series.
  Not built: 'Moreta, Dragonlady of Pern' (comma = Hardcover's colon: one book; its audiobook decides), an unnumbered series of the file beside Audible's ("Raven's Shadow" / 'Riyria Universe': one wrong, two right).
- F1560 - F1563 (2026-12-25, covers of e-books looked at by hand; `cover_text.py`, tests/test_f1560_labels_and_shops.py): a shop's own make, 'eBook' labels, a title made of two. 10,212 kept letterings judged (5,290 e-books, 4,922 audiobooks): 10 covers, all e-books, all looked at, no good one.
  F1560 `shop1560` -> 'shop' = code REPRINT (the same design is not welcome): a line with 'eBookstore', or '... Bookstore / Bookshop' right below 'Edited by' ('The Return of the King', 'The Fellowship of the Ring': 'Edited by: Rafat Allam / Al-Mashreq eBookstore'). Read with its spaces: 'THE BOOKSTORE' ends in 'ebookstore', too. Nothing when the title
  has a shop in it or in a line of praise. Both were on the refused list (F1182) since 2026-12-23; the rule keeps the same shop's other covers out (gate).
  F1561 `label1561` -> 'label' = code LABEL (in SAME_DESIGN: the same cover without it is what is wanted): the label is the whole line at the upper or lower edge, 3 % of the height or more (smaller = the publisher's mark on its real cover, F1221), one word (the publisher's) in front at most: 'eBOOK', 'KiWieBook' (in copies of another size 'KiWie Book'), 'EBOOK EXCLUSIVE CONTENT'; the logo with a drawn 'e' leaves 'book' in small letters alone in the last row (F1586, 'Steinernes Fleisch': or with a small 'e' right above it, then a title line may stand in its row; not when the title has 'book' in it or the letters stand one below the other)
  ('Tintenherz', 'Tintenblut', 'Die Farbe der Rache'). Not: 'BOOK' / 'Book' (the volume's number), 'This e-book explains' (Interstellar's spoiler sticker), 'Tantor Audio & eBook Classics' (the audiobook publisher's own cover), 'Portal Books'. What takes its place shows the title, is as high (1000 px are enough) and no squatter one, also the file's own cover
  (`less_` in cover_check763); else it stays. 'VINTAGE eBooks' (F1221) stays 'page' = DEFAULT. Other imprints' plain series covers have a picture and stay (Hofenberg Digital, Delphi, Duke, Cathedral and Essential Classics, palmbyte).
  F1562 `title1562` -> 'other book' = WRONG: 'The Rerurn of the Ring'. other_book() asks for ALL the words of the other work ('Fellowship' is not there), nameless() for a cover without any word of ours and only for offers: both let it pass. Now: the two words in front of ours, then, large, the word another work of the author has at that very place, AND a second word of
  our title not there in its right spelling (one word is no proof: 'The Android's Dream' was read as 'Team'). A mere misspelling cannot be told from a misreading. Tried and dropped: 'no word of the title on it' for the stock (65 covers, all 65 the right book: drawn letters, series name only); any known word in the place of ours (112 pairs, 1 real).
  F1563 `portion()`: who was searched longest ago or never comes first (kept in cover_text.json 'n': [day, count, {key: time}]). In the order of the ids those in front came again every run and used the 36 of the day up; 16 listed covers had never been searched to the end by the 25th ('The Curious Incident of the Dog in the Night-Time', 'The Return of the King').
  RULES 4 -> 5, RULES_AUDIO 0 -> -1: the e-books are judged once more from the kept letterings (about 500 in the 25 s of a run by day: some 11 runs; more at night, F1301), nothing is read again, the audiobooks not at all (none is hit). Dry run: 7 new entries (LABEL: 'Der Trafikant', 'Der nasse Fisch', 'The Blood of Gods', 'Die Akte Vaterland', 'Tintenherz', 'Tintenblut', 'Die Farbe der Rache'), second pass 0.
  Review (2026-12-25): advertising is no shop's make ('#1 IN THE KINDLE EBOOK STORE'); 'e Book' is no label on a title with 'The Book' in it; `portion(due, urgent)`: WRONG / LANGUAGE get half of the places before all others (a new rule may list hundreds of labels that were never searched), not more (they are due again at once when Apple is silent).
- F1564 (2026-12-25, `emblem1564` in ebook_meta.py, tests/test_f1564_drawn_covers.py): `text_like750` (one colour >= 60 %, <= 40 colours) threw the publisher's covers of The Lord of the Rings away (black, gold and green emblem, white letters), 'The Return of the King' and 'The Fellowship of the Ring' kept a shop's own picture. A picture is excused when something is DRAWN on a dark or coloured ground:
  a connected shape of 33 % of the width and 15 % of the height (or 24 and 22, or 12 and 30), no letter with another as high beside it, no frame, bar or panel, and lettering beside it (a mark alone is no cover). A light ground (all channels >= 160) is never excused: all 10 real title pages and placeholders found (Otherland, Do No Harm, Daughter of the Forest, 'image not available', the penguin alone, Goodreads' g, an empty frame) have one; the shape rule alone holds them, too, also darkened or inverted, and calibre's own covers of the stock.
  Looked at: the present covers called text-like before, 60 e-books (41 excused, all real covers; 19 stay: 'Do No Harm', the one title page, 6 more on a light ground, 12 on a dark one, mostly letters only: 'The Dawn of Everything', 'The Eleventh Metal') and 220 audiobooks (133 excused; there it only says which of two Apple pictures goes first, F1061); 61 older pictures of the stock (31 excused, none of the 10). 2,408 made pages on six coloured grounds, letters up to a fifth of the height, with frame, bar, rule or mark: none excused.
  Review: `plain1564`: one flat shape without a hole or a dent (triangle, corner, disc, slanted panel: the default covers of the shops) is decoration like a bar; of the 345 pictures looked at none changes. Not held: a corner with lettering across it, a large logo with a hole, headphones - only the lettering (cover_text gate) refuses those.
  `cover_step742` no longer searches in place of the 41. Not told apart from a made page: a real cover of letters only, or drawn on white ('What If?').
  An offer thrown away for its look was dropped silently: `drop1564` / `dropped1564` say it with source, size and reason, one line per book and run (e-books and audiobooks). `LOOKS1564` is part of the signature of a listed cover (`cover_list_sig954`): the 31 searched in vain are due once more, in the portions of F1563; raise it when a filter of the offers learns something. The other waiting covers ('cv', 1,416) are left alone: 1,408 of them were due by the 31st anyway.
- F1565 (2026-12-25, `rules_due1565` / `rules_pass1565` in ebook_meta.py, tests/test_f1565_new_rules.py): new rules reach the finished e-books by themselves. F1526 was live, "Ranger's Apprentice 12: The Royal Ranger" stayed: its state 'sv' was SERIES_VERSION732, nobody had raised that number, the next look was up to 90 days away. State 'rv' = `program1291()` (the fingerprint of all *.py) of the
  version that last judged the book; another one -> `fields_step733` and `series_step732` once more, in every full run after the sweep and before the passes, newest first, at most SECS1565 = 120 s, new audiobooks go first, noted book by book. Not in quick mode, not for one book (ONLY_ITEMS). A book of this run's own steps has its 'rv' already.
  Judged from the listings (`series_step732(look=True)`: nothing asked, nothing written); ABS is asked only for a book that would change, Hardcover and the shops never: 5,292 e-books in 3 s, 24 items read. The brake (F922) is in abs_update as ever. SERIES_VERSION732 is only raised for a step that asks somebody (the old sweep: 1.1 s a book).
  Dry run: 2 books: 'The Royal Ranger: A New Beginning' (and the series name of its audiobook), 'The Skrayling Tree' + subtitle 'The Albino in America', both right; second pass 0, also with the passes in between.
  Review (2026-12-25): four numbers of the folder (three omnibuses, 'The Lost Stories') are proposed at every look and taken out by abs_update, which answers True: they had a log line, counted as a change, and the listing got the number. `written1565`: line, counter and listing only for what was written (`fields_step733`, `series_step732`, `folder_series858`).
  `yours1565`: title / subtitle, series, year, language you set on the web page stay (authors as before), a series you took off is not brought back, a book you left out (overrides 'ignore') is skipped: looked at every 90 days before, now after every update. `_QUIET1565`: language751 reads no file in here. A book whose rules fail three times ('rx') is left alone until the next version, else it called all passes in every run;
  no answer from ABS never counts, five of them end the pass. The sweep uses `series_step732(look)` as well: it noted 'rv' for books whose F858 / F1522 / F1527 it had not judged. The brake with a rule that is wrong on 459 titles: 51 written, 408 held, none more under the next version.
  The same gap for audiobooks is only partly closed: the passes over all books see them after an update (F1291), the rules inside the book step (people, folder author, first-run rules) wait for the book's next turn.
- F1570 (2026-12-25, `audio_rules.py`, tests/test_f1570_audio_rules.py): the rest of that gap. 'The Big Mysteries of Human Evolution' kept 'The Great Courses' as second author although F1430 was live. After a program change (`program1291()`, state audio_rules1570.json {book: fingerprint}) every finished audiobook is judged
  once more, newest first, at most SECS1570 = 120 s per run, 50 at a time while a new audiobook waits. Full runs only, behind the book step, before the library task and the passes. Judged from the listing (4,923 books in 1 s), ABS is asked only for a book that would change, nobody else. abs_update as ever (brake, undone values, guards); refused = noted, silent until the next version; no answer of ABS = again next run.
  Which rules see every finished audiobook in every full run anyway: abs_series.run (series merge / tidy / duplicates / folder series and numbers / sub-series numbers / shared titles, `first_series1323`, franchises, author spellings, role credits, 'A + B' narrators, genres, tags), `MF.run` (editors, cast from Audible + folder, one form per narrator, titles, labels and repeats in subtitles,
  Hardcover's wrong subtitles), and in ebook_meta.run_task own_titles852, fixed_series860, audible_series905, number_pass859 / 880, same_title867, side_credit868, clean_titles879, publisher_authors904, people871, author_pass856, typos and spellings.
  Which sat in the book step only and are in `RULES` now: the folder's number / file junk around the title (F412, F800), broken quotes (F604), nobody's names (F1430, F1432), ids and joined names of authors, Audible's spelling with the folder (F656, F167, F621), the publisher beside an author, one spelling per narrator and doubled ones (F618, F650), the author who reads along (F1325, F1400), an empty narrator
  from the folder, the subtitle cleaner (own label, kind of book), Audible's tagline / sub-series label like the other volumes (F586, F594, F607), 'Very Short Introductions' (F659).
  Left out on purpose: all of `new_book` / `recent_`, swapped author / narrator and 'the narrator is the author' (a finished book has had better proof), F431 ('Full Cast' -> Audible's cast), F435, co-authors (F74 needs Hardcover's word on roles), whatever needs an answer.
  Dry run 2026-12-25: 4 changes ('Dual Class 2' + 'A LitRPG Adventure', 'Timeline' - 'A Novel', 'The Midnight Library' - 'A GMA Book Club Pick (A Novel)', the Great Courses), second and third pass with library task and passes in between: 0. On the values of 2026-12-21: 17 changes, 12 of them are what stands there today, none contradicts it.
  Review of F1570: a change found undone only after a guard had changed its form was asked for in every run; the log showed what was proposed, not what was sent; a narrator from the folder was missing in filled_narrators.json after the run; a book whose rules fail rests after the third time ([fingerprint, n] in the state), 5 unanswered requests end the pass; notes are saved every 200 books; a series you took off (F636) stays off;
  'An Apocalypse Parenting Standalone' stays on a finished book (RE_STANDALONE1571, book step and `audio_rules.subtitle`; a new book still loses it, F642). A deliberately wrong title rule: the brake holds after 40 finished books. 108 titles changed all the same: the other 66 were books added less than 48 hours ago, which the brake never counts (NEW_H). A lost article ('The Night Watchman' -> 'Night Watchman') does count, `loses` compares whole titles; in the journal 48 titles changed by an article only, at most 26 a day by one rule, all of them right and below the limit.
- F1571 - F1574 (2026-12-25, tests/test_f1571_same_end.py): THE BOOK STEP ENDS AT THE VALUE THE LIBRARY PASSES LEAVE BEHIND. Every finished book gets its turn there again (REFRESH_DAYS); whatever a pass has improved since then must not fall back. **Before each release: `bash /mnt/dl_cache/claude_work/abs_ratings/sc/rueckfall.sh <package folder>`** (both kinds, offline, on copies, about 80 s each): lists every value the
  book step would change on all finished books, two rounds, 'swings' = a value that comes back. Read every line; only improvements may be there. It knows what is stored: Audible's facts, Hardcover's facts (no full records: no contributions), the year sources; no covers, no files, no rating blocks.
  What it does not know it must not take for 'no': Audible's release date is handed on (without it 'The Force Awakens' 2016, 'Tempest Breaker' 2025 and 'Der Engelsturm' 2017 seemed to be written, the year step never goes past it), the language of an edition counts as English unless the last log says otherwise
  (unanswered, the year step waited and 'Moon Rising' 2014 -> 2015 stayed hidden), Open Library's answer is taken from the other copy of the book. The last line counts the questions nobody answered.
  F1571: the F659 exception 'A Very Short Introduction' sits in `clean_series_label_subtitle` itself (17 books lost it, one caller did not know it). Audible's narrators are cleaned before they are compared or written (`clean_cast1571`: 'Joy Osmanksi' beside 'Joy Osmanski', 'Patricia Rodriguez Rodriguez'), a spelling the library uses on 3+ books does not give way to one of this book only, 'Dr. Elen Feurriegel' is
  the author 'Elen Feuerriegel' who reads (`same_reader1571`). Both only where the differing word has 6 letters or more, as F618: 'Stephen Fay' is not the author 'Stephen Fry'. 'Multiple Authors' is nobody.
  F1572: an advertisement as Audible's subtitle ('The Sunday Times #1 Bestseller') does not say that the book has none; what stands at the end of Audible's own title ('Suffer No Kings: An Epic Portal Fantasy') is not taken off by F722 (`aud_title_tail1572`; a series label with a number is, F724).
  F1573 `year_later1573` (in abs_update; year690, year_step766, the year pass and the book step ask it first, else the log and the rest of the run had a year nobody wrote): no year later than the day the audiobook's own recording came out, if Hardcover has an edition by then; no later 'book_year' of Hardcover over a year our year sources wrote;
  no later year of Hardcover ('book_year', 'year_hc767') over one that Open Library names too ('Moon Rising' 2014, 'World Unbound' 2018, 'The White Wolf' 2005), and none while Open Library has not answered; Open Library alone (F697 'year_ol697') does not take back Hardcover's year on a finished book ('The Tiger's Wrath' stays 2020), a new book gets it as before.
  What the imprint, the pair or the original's volume says, and reapply, are free. `twin_up1092`: Wikidata's year of the audiobook does not come back over the later one most of Hardcover's editions name (veto840: 'The Gingerbread Girl' 2008 -> 2007 at every turn of the e-book; the audiobook gets its 2008 at its own turn). `hc_year767`: Hardcover's own year without an edition of it gives way to the book's year that has one ('Prophecy of the End' 2026).
  F1574: a book without a usable Audible text keeps the text of its e-book (journal: ebook_fill812, also after desc_tidy940) against Hardcover's ('London': three quoted reviews). `ebook_text1574`: only a real description in the book's language that no other library book has.
- F1590-F1599 (2026-12-25, set frisch5, 243 fresh books, all answers recorded): rules for the KIND of difference, `first_kinds.py`, test: tests/test_f1590_first_kinds.py. Figures are of the stock of that day.
  F1590 `e_language1590` / `junk_language1590` (after language751, in _fields_all733): 'ar-SA', 'UND' or empty and the text cannot be read (404, PDF): the file's own description, its own ISBN group, three other volumes of the series or folder, the title's function words ('the', 'of' / 'der', 'und'; no wrong one in 1,358). No contradiction allowed. Review: the ISBN alone or the other volumes alone prove nothing (German volume beside English ones; AmazonCrossing's German books have 978-1, Springer's English ones 978-3), the two together do. A language we know ('Spanish') stays. 'Imperium' is the same title in German: stays open.
  F1591 `named_world1591` (hc_step): Hardcover's subtitle 'A Cosmere Novel' adds 'The Cosmere' without a number: only a series the author has here three times or more, (nearly) never numbered, no franchise, counted in the book's own language (a German book gets no 'The Cosmere').
  F1592 `file_name1592` (after more_series, new books): 'Ender Wiggin' #5 beside the folder's 'The Ender Saga' #11: the file's name goes when no other work here has it, it shares its words with the folder's series and Hardcover's list of this very book's series (hc_lists1161) has neither its words nor its number. No list = both stay ('Discworld Witches' #2 on the first Witches book). A name with a colon stays.
  F1593 `split_title1593` (book step, new books): 'Sword Art Online 17: Alicization Awakening' = Audible's title + ': ' + Audible's subtitle, two other volumes stand as '<series> <number>' + subtitle and none glued: Audible's division.
  F1594 `read_language1594` (new audiobooks): tags of the other language's edition ('The Two Week Curse' {Todd Menesses}, language German, German ASIN). Either every known reader reads only the other language (three books or more) and the text or the title says so, nothing says the tag's; or (`other_edition1594`) the ASIN's product is 'Der Zwei-Wochen-Fluch [The Two Week Curse]' read by somebody else and the file's own text is English (one product request, only when the text contradicts the tag). Then the ordinary check finds the right ASIN. `two_names1594`: Audible's 'Die Zehn Reiche [Ten Realms]' is the book's own 'The Ten Realms' of the same number: not added to an English book.
  F1595 `no_edition1595` (year_source.decide): no edition is of Hardcover's year, five and half of all are of the next one and Open Library names it ('In the Lives of Puppets' 2023). Open Library silent (outage) on the finished book: 'unclear840', the year stays. Without Open Library nothing ('Dungeon Calamity' 2017 is right).
  F1596 `framed1596` (year_step766, only a book WITHOUT a year): Hardcover's own year needs an edition with a real day ('edition_days' in hc_result; a bare year stands as 1 January) and no earlier year of Open Library; the volumes around it are only the check ('Shared Insanity' 2021). One older edition is left out when it has no day and is older than the whole series here ('Hellifax' 2012; 2000-01-01). The place in the series alone proves no year.
  F1597 `omnibus_year1597`: a compilation on Hardcover also lists the editions of its parts: the present year stays when Open Library and an edition name it ('Rise of Empire' 2011, not 2010).
  F1598 `no_thousands1598` (extract_volume): 'Warhammer 40,000' is no volume 0, 'Warhammer 40.000' no volume 40.000. F1599 `own_label1599` (F691): Audible's publisher that is only the author's name ('J.L.Mullins') does not replace a house of the tags ('Mountaindale Press').
  Open, no safe rule: the file's subtitle 'Play' on the novel 'Lords and Ladies' (a play text would say the same); 'Hellifax' with 'Pinnacle Books' (Hardcover lists another book's ISBN as its edition; the edition lists are asked without a date, and a new field asks every kept list again).
- F1580 (2026-12-25, tests/test_f1580_year_pairs.py): audiobook and e-book of one work with two years. Ten such pairs were left, every one read; one rule in year_pair_pass877, everything else needs a proof nobody has.
  THE DATE OF AN E-BOOK'S FILE PROVES NO PUBLICATION (a rule on it was built and taken out in the review): it is the day of the production. 'The Invisible Library' has a file of 2014-12-22, Open Library and most of Hardcover's editions 2014, © 2015 - and came out in January 2015 (Wikidata 2015, its imprint: first published 2015); 'Lock Every Door' is dated 80, 'Illuminae' 116,
  'Uprooted' 41 days before Audible's simultaneous release, most others on the day itself. 'Moon Rising' has the same signs (file of 2014-12-30, one edition of 2014, Open Library 2014; © 2015, "First edition, January 2015", 5 editions of 2015) and Wikidata knows nothing: no store has the day of the sale, so 2014 / 2015 stays open (yours to set).
  The early year is NOT the better one: a lone early edition that Open Library repeats was wrong in 9 of 9 books Wikidata knows ('Finders Keepers', 'Jaws'), one that it does not know in 44 of 50; the year of the e-book's own file in 4 of 10. So 'World Unbound' (2018 / 2019, © 2019) stays; "Queen's Hope" (2021 / 2022, © 2021) is not touched here either: the audiobook's own step (F828, 'book_year') writes 2022 at its next turn.
  `drama_plan1580` (runs before F960, over the plans above): an original audio drama, whose script comes out as a book later. THE ONLY CASE of a first publication later than Audible's date. One of both texts says 'audio original' / 'audiobook original' of THIS work (`drama1580`; not 'Audible Original', not 'full cast', not 'by the author of the audio original X' / 'sequel to'), neither names a novel of it or before it nor an abridgement, no two volume numbers in one series, five readers or more or 'Full Cast',
  the only copyright year of the script's imprint is one or two years after the recording, a second source names that year (Wikidata, Open Library, an edition at Hardcover), no source an older one. Both editions get it, also where both had the recording's: 'Tempest Breaker' 2024 / 2025 -> 2025, 'Doctor Aphra' 2020 -> 2021, 'Tempest Runner' 2021 -> 2022
  (F827 / F965 had taken the right year of these two files away). 'The Battle of Jedha', 'Dooku: Jedi Lost': script and recording of one year. `_SCRIPT1580` tells recorded1404 in the same run, afterwards the audiobook's own year does; year_pair877.json keeps the recording's year out (guard867); an older note there that had taken the script's year away (F965) goes, else one side stayed behind for ever.
  The others stay as they are: 'Dämonenblut / Nachtfeuer / Perlmond' (2008 = one edition of the omnibus, its e-book names 2012), 'The Wandering Inn (Rewrite)' (another text, lock_year), "The World's Fastest Level Up" and 'Nowhere Stars' (no source, no imprint), "Ringwall's Doom" ("first published 2016" stands in all three volumes, volume 1 is of 2014),
  'Stephen Hawking: His Life and Work' (© 1991, 2001, 2011: the text of 2011 is the revised one of 1991's book under another title).
  Dry run over the stock: these 5 values, second and third pass 0 (each in a process of its own with the notes of the one before), the book step afterwards writes none of them back.
- F1440-F1449, F1455 (2026-12-24, the next 300 fresh books, set frisch2; bench with the other volumes left in the library and Hardcover's shelves): a new book is right after its first run, part 3.
  F1440 (`lost_line1440`, source of the fields step): 'A LitRPG Adventure' cut off a title before F1410 comes back from the journal as the subtitle: once (any journal entry for the subtitle ends it), not beside an audiobook, not over your value; only from a title that holds the words of today's one (another book's file stood on 'Engineer's Odyssey'). Stock: 14 books.
  F1441 co-authors of audiobooks: the same narrator and the runtime within 1 % ('The Dawn of Everything', 24 h, 11 min off): only names Hardcover credits as Author too, also those with books of their own here. An anthology whose Hardcover entry has NO Author, only
  Editor / Contributor (every one with a role), and names all of Audible's authors ('Sabbat War'): they are the authors (all 108 such entries of the stored answers are anthologies). Beside an Author a contributor stays out ('King Noir': Stephen King).
  F1442 / F1443 (`people1430`): '<word> Books' beside the folder's author goes ('Portal Books'); one person with and without the middle initial stands once, as the folder has it ('Iain Banks, Iain M Banks'); Jr / Sr are two people.
  F1444 (`forms1444` after forms1418, new books from #2 on, no number in the title): the title is only the head of the series' name, or the folder / Hardcover's title says '<form of the others> N'. The old title becomes the subtitle without the series' name in it ('Spice & Wolf VII - Side Colors' -> 'Side Colors', 'Black Summoner' -> none); an audiobook gets none. A title F890 takes from Hardcover for a new e-book ('Spice and Wolf, Vol. 8: The Town of Strife I') goes through F1382's form as well.
  F1445 (`unwrap1445`): 'Thrawn Ascendancy (Book II - Greater Good)' -> 'Greater Good', only with the book's own number, and never the series itself ('Red Rising (Book 1 - Red Rising Saga)').
  F1447 (`forms1382`): 'Ishura, Vol. 10 The Martyr Walks Alone': no colon in a folder name, the words behind label and own number are the subtitle all the same.
  F1446 was taken out: two names that always stand together ('MC Gallup, Plum Parrot') on a file that names one: 280 of 281 right in the stock, but 'Honor Road' is by Jason Ross and Adam Fullman, not by Ross and Kirkham.
  F1448 the author in brackets behind a series name goes, not the series with its number; the bracket stays while only another author's books have the bare name here. F1449 at volume 1 the volume behind it (one that is not new itself) says which of two series names is the old one ('Hero of Darkness' / 'Darkblade').
  F1455 (written as F1450 first, that number belongs to the audience genres) the wider series all other volumes have, with Hardcover's number when no ONE distance holds ('Mort': Discworld #4); where one does, the library's count decides (F1324).
  Leave-one-out over the stock: nothing wrong, but no case of its own either (the 8 it finds there F1324 finds, too). 'Mort' itself stays open while its file says Spanish: the other volumes count only in the book's own language.
  No rule: 'London' (Hardcover's own text of 466454 fails `desc_ok755`), 'A Spy Among Friends' (le Carre wrote the afterword).
  Merge with F1470 - F1565 (2026-12-25, tests/test_f1440_first_run.py): `behind1520` holds F1520's three questions about the name behind '<form> N' for F1444 too (most volumes carry theirs: the title stays; 'Spring Log VI' stays; a name another volume has is no subtitle).
  F1455 asks what F1481 asks: Hardcover may count at most one in ten of the library's volumes of this series differently. F1440: an undone write leaves no last journal entry, `_UNDONE_VAL` is asked as well. F1444: 'The Haunted Bookstore' was no case (RE_VOL1380 finds 'book' + 'store'): `_numbered`.
  Second review (2026-12-25): F1440 any undone write of the subtitle ends it, not only one of the same line. `behind1520` counts volumes, not files, and 'The Five' has no part name in front of its number. F1455: the number must be free among ALL authors of the wider series; only editions Hardcover puts in this very series are compared;
  under a name that is not the same to the word ('Shannara' there, 'Shannara (Chronological Order)' here) one volume here at least must prove the count.
- F1585 (2026-12-25, `audible_publisher1585` / `own_recording1585` in main_fields.py, tests/test_f1585_publisher.py): 'The Final Empire' kept 'Gollancz' although its own product at Audible is Macmillan Audio's, 'Antimatter Blues' the tag's 'Doss About Publishing'. The book step only filled an empty
  publisher (or replaced a foreign house, a placeholder, a format tag), F691 only looks at new imports with tag values; and the store switch (British -> American product) took the new ASIN and left the old house: two thirds of the cases. Now the publisher is the one Audible names for the book's own
  recording: own ASIN, no other edition, a common narrator, the length within 1 % (beyond that it is the other market's edition and the file's house is right: 'Steelheart' +3.7 %, F1010). Three places, one function: the book step, F691, `audio_rules.publisher` (finished books: status ok, no request, the
  answer kept in results.json compare / 'Verlag'). In the library's spelling (F790 / F980), never over a lock, a value of yours, an undone change.
  Only a value that is wrong for a recording goes: a print house for the audio house that made it (`RE_AUDIO1585`; 48 of the 52 finished books it changes: 'Gollancz' -> 'Macmillan Audio', 'Ace' -> 'Tantor Audio'), the author's name for his company ('Tao Wong' -> 'Starlit Publishing').
  It stays: the same house under another label (`core1585`: Tantor Audio / Tantor Media, 'Random House Audio, Deutschland', OSTERWOLDaudio of Hörbuch Hamburg, one of two houses named together), the author's name as Audible's value ('J.L.Mullins'), print against print ('Orion' / 'DAW', 'Gollancz' / 'Orbit',
  'RHCP Digital' / 'Clarion Books'), a real audio house against a print or digital one ('Woken Furies': Tantor Audio / 'Gollancz', 'Hogfather': Penguin Audio / 'Transworld Digital'), however often Audible files recordings under that name. One audio house gives way to another only when nothing here speaks for it:
  not 'Audible Studios' (the shop's name), the ASIN was never another one (journal; the other market's listing named the old house: 'Dogs of War'), no other book with this narrator is that house's at Audible (`reads_for1585`). F691 (`tag=True`, the value is a new import's file tag) goes on taking Audible's in all but the first two cases
  and the audio house against a print name.
  `full1585` (built for the first 108 changes, now a guard): the pass changes at most three quarters of the brake's limit in 24 hours, the rest follows a day later and is not noted as done.
- F1880 - F1887 (coordinator 2026-12-25, read out of the live journal; tests/test_f1880_author_texts.py, tests/test_f1884_author_pages.py):
  F1880 75 biographies were written in every run: ABS stores '&' as '&amp;', `shop_clean` compared with the raw text. Compare texts of ABS only through `_norm`. In the journal nothing but '&' (and spaces / nbsp) comes back changed.
  F1881 `wrote` / `write_author`: the value this step wrote last into this field of this author (journal, read once a run) is never written again: ABS keeps it in its own spelling, or you took it away. Another value in between, or a value of ours taken away by us, frees it.
  F1882 Audnexus cuts out whatever looks like an address: 'Ph.D.', 'D.C.', 'U.S.', 'Tor.com', 'alligator.Will'. Its raw text (cache 'aud') still shows the place: two spaces, ' ,' or ', ,'. NEVER collapse its spaces before `clean_bio(..., shop=True)`: `mark` / `mark_commas` turn the gaps into GAP,
  `heal` repairs what is certain ('his  in philosophy' beside a university = 'his degree in', 'Washington, ,' = 'Washington, D.C.,', the author's own initials, 'an' before a consonant, 'geboren am  in') and drops the sentence that is none any more. 'the  and Canada', 'more than  million' are NOT guessed.
  Lost initials in front of a surname ('authors like  Salvatore') read well and stay. Hardcover's texts have careless double spaces: there only `RE_HOLE` and the degree without a gap count, in English sentences only ('an' and 'in' are German words).
  Texts in ABS have lost the spaces: `regap` puts them back where two words before and behind agree with the shop's text of this very author. `revise` / `tidy` heal the stock; more than a fifth lost (`thin`) -> `swap`: planned anew, an undamaged text of another proven source goes first, else the healed rest.
  In plan_person (`hurt`) a damaged page stands behind every other proven text that has at least 3/5 of its length, also when it could be repaired ('He holds an MIA from Columbia').
  Counted on 1,428 texts: 58 healed in place (and 65 only lost the capitals of the name, F1883), 23 planned anew, second run 0. Not seen: a loss that leaves a correct sentence ('im Auftrag von [ORF] Maarten S. Sneijders').
  F1883 'How We F*cked It All Up' keeps its star (`RE_STARRED`), a heading in capitals before 'I'm / He / She' goes, the author's name in capitals at the beginning gets its small letters ('JAMIE HOLMES IS' -> 'Jamie Holmes is'); 'A and B' in capitals both stay. '#1 on Amazon.com' is no address.
  F1884 the e-book's page (224 files of the 121 people without a text read: 2 -> 26 found; sample of 300 other e-books: 110 -> 135 pages, every new one read, none of another person). Causes: '(c) photographer' right under the heading ended the page (`RE_CREDIT`); the heading in small capitals ('A<small>BOUT') failed the quick look at the raw page;
  the heading is a picture or missing, only the table of contents or the file's name (`RE_FILE`: ata, authorbio, About_the_Author) says so -> `about(headed=True)`: then the text has to begin with the author and ends at the next person or at praise. Anthologies: 40 lines / 4,000 letters were not enough for 60 contributors.
  F1885 e-books are also opened for a photo when the shop has a page with a photo that nothing proves (`witness`). RULES 1885, EBV 2: open entries and their e-books once more.
  F1886 several people: `_own_part` takes the sentences from our author to the next person ('The Weinersmiths ... Dr. Kelly Weinersmith is ...'); one text about all authors of the book ('STEVEN NAIFEH and GREGORY WHITE SMITH graduated') goes to each; 'Christopher Hall, also known as Maxlex' is Maxlex although Hall is on the cover as well.
  F1887 `flap`: a short page without heading, one paragraph begins with the full name + 'is / was / lives' and names his trade; only when no page with a heading exists.
  No rule: photos inside e-books (ABS takes a picture only from a public http address, AuthorController.uploadImage); translated light novels and 'Very Short Introductions' have no such page; an audiobook product's author page without any text at one or two books (Mary Beard, Andrew Roberts: names with namesakes) stays unproven, F1673.
  Second review (tests `test_review_*`): F1881: the field is empty although our journal's last value for it is not: you took it away -> `taken`: NO text / photo comes in its place, also not another one (before, the next source's text was written);
  the open list says 'refused by hand (taken away in ABS)'. ABS' stamp of the author (`updatedAt`) OLDER than our write = ABS was restored from a backup: `restored`, the value comes back in the next run. A new author entry with the same name has a new id: as before. Without a journal nothing is known: written as before.
  F1882: 'Spokane, Washington, [U.S.],' is the state, no D.C.; 'an in depth study', 'an in house editor' is no lost degree; a sentence that leans on the one that went goes with it (`RE_LEAN`: 'The result was The Book of Three', 'He made her write' about Hinton's friend); 'Madeline Miller': the healed text stays when the other source has less than
  3/5 of its length (Hardcover's was of 2017). A source without an answer (`hc_ok`, 'again'): the damaged text stays until there is one. At most TIDY of them a run.
  F1884 - F1887: a paragraph that begins with somebody else's full name is never ours, although our name follows ('John Roe is the author of the Fox series, written with Jane Doe', an author advertised behind the book) - `_somebody_else`, tied by 'also known as / writes as' only; the second person under a single author's heading ends the text ('Jeff Kirkham (editor/consultant)'
  in Adam Fullman's biography, also cut out of the stored text: `RE_ROLE`); 'Zach makes ...' ends Kelly's part (`_other_first`); a long imprint behind the last author ends it, too; `flap` refuses praise ('... a masterpiece. —Name').
- F1760 - F1764 (user / coordinator 2026-12-25, after looking at every photo and text of run 20261225-154314; tests/test_f1760_author_corrections.py):
  F1760 `S.portrait_fault`: 'John Williams' of 'Stoner' (born 1922) had got a man out of a book of 1924 - Wikidata's picture (P18) is simply wrong there. Commons' date, description, categories and the name of the file are kept ('date', 'said', PV) with the person's P569 / P570 and judged when read:
  picture older than birth + 15 years, other dates of life, 'YYYY births', taken after the death without a sign of a copy. No date = no contradiction: a wrong picture without any date is not seen by anything here.
  Wikimedia really serves pictures from thumb.wikimedia.org (address with utm_...): WM_HOSTS has both, else neither the 2 s nor WM_STOP hold.
  F1761 `revise` (full run, before the due authors): what THIS STEP wrote (last journal line 'authors773', `own_writes`) follows today's rules. Text still word for word ours: `mend` rewrites it in place; refused (`bio_fault`, block list): asked for anew, replaced or taken away.
  Photo: refused by portrait_fault or the block list AND still the same file in ABS (`still_ours`). Never a value of yours, never one you undid. More than TAKE_MAX refusals in one run = the rule is wrong, nothing is taken. Not looked at again: the identity rules for pages of Audible / Hardcover (put a namesake into author_meta_block.json).
  Check `bio_fault` only on the first MAX_BIO letters: tidied texts of the shop may be longer (Isaac Asimov would have lost his).
  F1762 `S.brackets`: pronunciation out, dates stay; '(* 1973' keeps its star (it looked like markdown). F1763 `cut_lists`: lists of works ('- 1. »...«', 'novels in series order: ...'); 'His novels include A and B.' stays. F1764 `award_line` (capitals before the name), 'wurde am in West Point': the shop lost the day, 'am' goes.
  Second review 2026-12-25: a date is only what it says. Not counted against a picture: another person's dates of life unless OUR author's surname stands in front (LoC: 'Van Vechten, Carl, 1880-1964, photographer'); a bare year in the text ('1984', 'founded in 1636'; only 'published / taken / photo ... 1924');
  the day of scan or upload ('up' = Commons' DateTime, at most 31 days later) as 'after the death'; anybody who died before 1851; '1970s' / 'after 1935' / a camera's 2000-01-01; childhood of those who died young (Anne Frank). A birth out of the article only from a bracket that speaks of one ('(2005)' was a book).
  A picture whose dates Commons has not given yet is not written (person -> None, asked again). `S.file_of`: the same file under another host / size / utm_ is the same picture; an entry of another name judges nothing. Tidied shop texts are derived from the journal's 'old', so that a sentence an older rule cut comes back.
  Small figures in a picture (Andrew Motion, Sarah Vowell): not judged - no face finder here, and lettering or colours tell nothing about it.
- F2120 - F2125 (owner 2026-12-26: 'authors of Manga and Graphic Audio get photo and biography too'; tests/test_f2120_side_authors.py). `author_libs2120()` = whose authors: the four, MANGA_LIBRARY_IDS, GRAPHIC_AUDIO_LIBRARY_IDS; full run, quick runs and 'Fill now' all pass it, AUTHOR_META switches all of it off.
  F2120 `authors_meta.beside`: the two kinds (`kind_of`) come AFTER the four, in a round of their own. Their books are no witness for the four, their objects never stand in a group with them, `tidy` / `revise` count apart (TAKE_MAX, TIDY): the four get exactly what they got before. (F1958 had put the manga into the same groups.) NEVER list them in LIBRARY_IDS; `ebook_meta.items` notes neither for new_books / brake.
  F2121 `same_person` + `kept_text` / `kept_photo`: what another library already has of the same person is taken over without asking a source, in EVERY run, also between two due days (source 'authors773: the same author in another library'). Same `key_of` name, and: a shared title or series; or the name belongs to ONE person there and the text speaks of a writer (Graphic Audio) / names one of our volumes
  (manga: a novelist of that name is no mangaka). Two people of that name (Hardcover's IDs), or a name of one word: only the shared work. Taken is only a proven value: written by this module, or beside the author ID of a verified product, or a text that names our book; the text in the form `mend` leaves alone (else the next run would write it again). A photo needs its web address (ABS loads no other):
  ours from the journal, compared with what ABS shows (`still_ours`), else the picture of the proven page when it has been checked once; never checked = the ordinary way, one picture request.
  Second review: 'one person of that name whose text speaks of a writer' needs a second witness for Graphic Audio (`second_witness`; on 2026-12-26 two authors rest on it: Andy Weir, Drew Hayes): the author ID of our own product is the one proven there (Audnexus, at most 2 products, answer kept; no answer = next run;
  another ID = another person), or, when the shop names no ID (GraphicAudio's parts), a genre both have (`GENERIC_` ones do not count). An object there that holds the books of two people (Hardcover) makes the name doubtful for all: only the shared work.
  F2122 taken away or undone by hand THERE = it does not come here either, by no way ('no'); a photo of ours you REPLACED there does not come here (`bar`; yours has no web address to load); taken away here: `taken` / `undone` as everywhere.
  F2123 `author_sources.by_title`: a Graphic Audio book no other library has was never looked up at Wikidata: one request (year_source's query by title, 'series: title', series, with the author's name), at most 3 books a person, kept in author_meta_cache.json 'wdb', NOT in year_cache.json. 'Hideyuki Kikuchi' by 'Vampire Hunter D'. A name alone never counts (Wikidata has 2 to 3 each of 'Steve Burns', 'Bill Oakley').
  F2124 a new book gets its author's page in the same run: `graphic_step1970` runs BEFORE the author task of the full run (it writes the author names); the quick runs GRAPHIC_ONLY and EBOOK_ONLY (manga volumes) call `new_authors2124` with the keys of `graphic_audio.FRESH` / `manga_meta.FRESH`.
  F2125 no rule: AniList's staff picture. The person is proven (through the work), the picture is not: Sui Ishida and Koyoharu Gotouge are drawings, Gege Akutami wears a mask at a fair (passes every check of `image_fault`), Kentaro Miura and Akira Toriyama are photos; nothing in the answer tells them apart, no licence is named, 230 px wide. Wikidata has no picture (P18) of the six. [Changed 2026-12-26, F2341: the two photos are taken as a last resort, from a list of pictures somebody has looked at.]
- F1670 - F1684 (user 2026-12-25: 'more authors with a biography and a picture'; tests/test_f1670_author_sources.py). Counted before: 540 photos and 450 biographies open, people per library. Everything still comes from OUR BOOKS, never from a search for a name.
  F1670 `proofs` in plan_person: Hardcover's text, the e-book's page and the Wikipedia article are witnesses. An Audible author page is also proven when it names our book or tells the same story as a witness (`same_story`: three words that at most 1 of 200 kept biographies has; 278 of 504 true pairs, 10 of 60,000
  foreign ones). DO NOT count merely 'uncommon' words: that joined every tenth pair of strangers. The product's author ID is asked for also beside an ID only Hardcover knows ('Chris Harris').
  Setting AUTHOR_META ('Series & authors', default on): main(), the e-book quick run and 'Fill now' respect it. F1671 `totals()` -> author_meta_totals.json after every run that listed all libraries; the web UI (`core.author_status`, overview, 'Authors') reads only this file. A new reason text needs a word in `kind()`, a new kind one in core.AUTHOR_WHY (+ German).
  F1672 'Fill now' (POST /authors/fill, run setting AUTHORS_NOW, 3 h at most): every author who lacks something; empty answers older than a day are asked again (`_DAYS`), e-books of the stock still only at night.
  F1673 an author page without a text counts when the shop shows it at 3+ of our audiobooks, with exactly this name ('James E. Wisher', 'Andreas Gruber'). F1674 `author_page`: a page without a text is asked for once more in audible.de (German books here) or audible.co.uk - same ID, same person.
  F1675 SUBJECTS: the profession in the text fits the subject of the books ('physicist' - 'Physics'). F1676 a portrait of 150 x 200 when nothing bigger exists; a .gif at Hardcover as JPEG. F1677 `foreign_pictures`: one picture at two different people is a placeholder, also one seen in an earlier run; two spellings of one person are no two people.
  F1678 RULES: open entries are looked at once more when it is raised (do that with every new source); after 30 and 90 days, then every 180 days, spread over a month. author_meta_open.json forgets what has been filled since.
  F1679 `weak`: a page accepted only because of the shop's link and 'he writes' is compared with the article and the e-book before it is written ('John Williams' of 'Stoner' and one from Kentucky).
  F1680 author_sources.py: year_cache.json knows the Wikidata entry of a book ('l', not 'x') -> its author P50 -> P18 at Commons (free licence, one person by the name of the file, 500 px) and the introduction in en / de.wikipedia (the article has to name the same Q number). All by `YS._get(free=True)`: 3 s apart,
  an error ends it for this run, no answer = 'again'. The text carries '(Wikipedia, CC BY-SA 4.0)' (S.WIKI, also at the twin: keep it), the journal names photographer and licence. 'soon': Wikidata was not asked about the book yet, one more look after 3 days.
  F1682 the e-book's page 'About the author' (`about`): heading, the full name near the beginning, only this person's paragraphs. Read by `ebook_content.fetch`; new books at once, the stock 02:00-05:00, 60 files a night, 3 a person, each file once ('eb' in the cache; EBV for new rules). Checked by hand on 1,553 files: 104 texts, no wrong person.
  F1683 `tidy`: a biography that is word for word the shop's page (ABS loaded it) loses links, 'find him on Patreon at', '&amp;' (484 of 1,744); one letter of yours in it and it stays. F1684 `lettered`: a photo with two big lines of lettering in the middle is a cover or logo (14 of 1,699, no portrait among them); only for new ones. The 14 stay: none of these authors has another proven photo.
  Second review (tests/test_f1670_review.py). Namesakes: the product and Hardcover naming two different author pages prove neither unless the page names our book ('John Williams' of 'Stoner'); one common word as a title does not outweigh a contradiction (`sure`); a `weak` page is not written while Wikidata has not answered;
  a name that is only an ALIAS at Wikidata counts when the article says so and speaks of no shared pen name, and the work has one author (`pen_name`: Erin Hunter, James S. A. Corey). E-book page: ends at 'if you enjoyed', questions, 'Lieblingssatz ...:'; a file without its spaces is refused.
  Pictures: an address ABS could not load waits ('noabs' in the cache: 1, 30, 180 days); one refusal by Wikimedia ends its pictures for the run (WM_STOP), 2 s apart, User-Agent without a contact. F1683: at most TIDY = 150 texts a run (no brake counts author objects); only the advert goes out of 'Donate to ...: Lewis is a full-time ...'.
  One-time reading of the stock by day: run settings AUTHOR_EBOOKS_NOW (files a day, 3,000 at most) and AUTHOR_EBOOKS_UNTIL ('YYYY-MM-DD HH:MM'), only together with AUTHORS_NOW in ONE full run, also from outside in pending_items.json:
  `[{"kind":"full","kw":{"label":"Photos and biographies of the authors","trigger":"manual","run_settings":{"AUTHORS_NOW":true,"AUTHOR_EBOOKS_NOW":1500,"AUTHOR_EBOOKS_UNTIL":"2026-12-27 02:00"}}}]`. One file at a time, two hours a run, stops when ABS has got a new book; start it again to go on, each file is read once.
- F1990 - F1998 (owner 2026-12-25: 'a switch for the year of audiobooks: year of the audio release or first publication', 'both years stored', his libraries: 'audio'; e-books always the first publication; tests/test_f1990_audio_year.py). Replaces for AUDIOBOOKS what ABS SHOWS (F690: always the
  first publication); the rules themselves did not change.
  F1990 The rules never see the audio year. `TimeoutSession` puts the kept book year into every book, listing and batch/get (`audio_year.inward`; the real one stays at the book as '_year1990', `raw_year`), `abs_update` keeps what a rule writes as the book year and sends ABS the year it is to show (`outward`).
  So year_source, the pair of audiobook and e-book, F1374, F1865, series_proofs, new_books and stock_check go on with the first publication, and the journal field 'publishedYear' is ALWAYS the book year. NEVER read an audiobook's year past abs_session and take it for the first publication (data base, web UI, a tool of its
  own: call `audio_year.inward(folder, answer)` on it). What ABS shows is journaled as field 'year_shown'.
  F1991 year_both.json (+ .copy): b / bs book year and source, a / as / at audio year, source, ASIN; s = ABS shows this instead of b; h set by hand; n new, not decided; no = undone for good; was = what the file had. Written before ABS is. Both files gone: rebuilt from the journal.
  F1992 The audio year, measured on 4,931 audiobooks: 4,870 have a kept Audible record, 4,855 usable. Audible's date = the day the shop got the recording: the (P) year in the text (56 books: 46 the same year, 2 one year, 8 five to fifteen years older) goes before it. Refused: a date to come, before the first
  publication, another recording (ASIN; without one: reader, length within 3 %, title), a text that names another reader. The API has no (P) field: old recordings without the line keep the shop's year ('A History of the World in 100 Objects' 2021, recorded 2010; Rufus Beck's 'Harry Potter' 2016).
  F1993 (owner 2026-12-25, 22:01) A lock of the year and a year set by hand up to the switch protect the FIRST PUBLICATION (`b`: no rule writes it, it comes back with 'book'); with 'audio' the proven release is shown there too (22 locked + 13 hand-set books). Only a year typed while the switch stands on 'audio' (`h`; `_`.`m` = how the switch stood at the last full look) is shown whichever way, and no rule writes over it. lock_all and 'ignore' = hands off. A year ABS read from the file again (the book year, a shown one, the one before the first write) is none of yours.
  F1994 `run` before the embed: new books only (and those that show the audio year already); the stock: F1995 `switch`, run settings {'YEARS_NOW': True, 'AUDIOBOOK_YEAR': 'audio'}, web UI POST /years/change. Brake: source 'year_switch' is free for the field 'year_shown' alone, 'year_audio' (ordinary runs) counts.
  F1996 Undo: a run undone = as before, 'Change now' works again; one book undone: its audio year is refused from then on. A module with its own source: `audio_year.offer(A, key, year, 'its name')` before `run`.
  F1998 (review) A file the chain replaced in place brings the year of its tags: with another LENGTH (`d`) it is no typed year (it blocked the book for good), the entry follows the switch like a new book. After a finished 'Change now' (`_`.`done`) a stock book whose proof comes later follows too (source 'year_audio', counted by the brake); a whole run undone ends that. An audio year a scan reads from an embedded file after switching back is given to the rules as the book year. A year shown before is kept in `was`.
- F1620 - F1626 (user 2026-12-25: 'the ratings at the END of every description', 'a change now button that only changes the place, once'; tests/test_f1620_rating_place.py):
  F1620 `rating_block.py`. The block is found by its lines: head, then only source lines ('Audible (120):' and icon lines), then the closing line if there is one (taken off by hand in ABS: the block is still found and gets it back at the next write). A NEW KIND OF LINE IN THE BLOCK MUST GO INTO `_LINE`, else the block ends in front of it.
  The same matches as the old pattern on all 121,000 descriptions of the journal. Never put `RE_RATING_BLOCK.sub('', d)` and a block together by hand (block + text, text + block): `RB.join` knows the seam - ONE empty line for the reader:
  two <br> behind a line, one behind </p> / </ul> / </ol>, none behind '<br><br></p>'; ABS keeps only p, ol, ul, li, a, strong, em, del, br, b, i (a </div> is gone after the save); tags left open are closed first; an empty text = the block alone.
  ABS's web editor puts the block into a paragraph of its own ('Nightmares'): `cut` takes that <p> with the block. `build_description` uses `without` and `join`, so the step finds nothing to write on a moved book; other line breaks at the seam alone are no reason to write (`same`).
  F1621 `move_ratings_pass` (MOVE_RATINGS=true + RATING_POSITION; run settings {'MOVE_RATINGS': True, 'RATING_POSITION': 'bottom'}): audiobooks and e-books, ABS only, 4 writers, each hundred read again right before the write (batch/get), journal source 'rating_position' (BR.WHOLE: never counted, never held).
  lock_description / lock_all stay; two blocks, or a top block without its closing line in front of a text, are left alone and named in the log. Already right = no write: a stopped run is started again.
  F1622 the button 'Change now' beside the setting (POST /ratings/move: position, dry, backup): saves the chosen position, a test run saves nothing. F1623 `ebook_description752` and the texts pass (`full_`): the text may stand in FRONT of the block (at the bottom the sentences about the recording were never found;
  a new text for an empty book was glued to the block). F1624 `keep_rating_block` (web UI) decided by the middle of the description: a short text over five rating lines counted as 'top'. F1625 `remove_ratings_pass`: the block stays where it stands, also when the setting names the other place (block and text were glued).
  F1627 (second review): 'Stop' (SIGTERM) lets the writes under way end and saves the notes (e-books, covers, fingerprints), the run ends as 'stopped'; ABS away: waited for as F1049, then the job ends (also after 12 failed writes in a row) with an error, start it again;
  a hundred that takes over 20 s: each book is read again before its write; over 50 s: a pause. `moved_notes1626`: 'Apply test run' keeps the notes too; chapter_files_seen.json (F1140) as well; a book changed again after our write keeps its old notes.
  F1626 a moved block is no change of the book: e-book state (else every e-book is due again, with Hardcover requests), fingerprints, cover notes; the same after 'Undo this run' (undone.jsonl carries key + time for this source), and an undone move marks no TEXT as undone.
- F1610-F1616 (2026-12-25, series_proofs.py, tests/test_f1610_series_proofs.py): the reading of 868 series and 320 books against outside sources; what the program can prove by itself, per kind. A work = title + first author + language, an e-book in its audiobook's folder belongs to it; the answers of all its editions count together.
  F1610 the first volume of a series of its own, counted on at the end of the older one ('The Maze Cutter' = 'The Maze Runner' #6, 'The Ornithologist's Field Guide to Love' = 'Dangerous Damsels' #4: Audible lists both): the older one goes when it is the last number there, ANOTHER volume of the own series stands here outside the older one, and Hardcover knows the book
  without it. 'Iron and Magic' (Kate Daniels #11 + Iron Covenant #1) has no second volume here: nothing is proved, it stays. F1611 a publisher's line: Audible's part text is '<line>: <the real series>' ('Great Lives: The Romanovs'). F1612 '<title of #1> Collection' known to Hardcover alone, Audible names no series at any of the volumes (2+): 'The Kite Runner Collection'
  ('The Yoru Sumino Collection' stays, Audible names it). F1613 the book called like its series without a number: Hardcover's range when every volume of it is held on its own ('The Lord of the Rings' 1-3). F1614 Audible's part is a range that begins with our number and the edition calls itself novellas / a collection ('The Assassin's Blade' 0.1-0.5; the folder step polish736 cuts no range
  to its first number any more). 'To Green Angel Tower' stays 3: one novel, Audible alone splits it. F1615 the subtitle names another hero ('A Harley Quin Short Story' as 'Hercule Poirot' #46), Audible has no series, its text does not know Poirot. F1616 the one editor Audible names and only SOME of its writers -> the editor ('The Best Horror of the Year' 4).
  Second review (2026-12-25), after drawing hundreds of small libraries from the stock ('Dragon Keeper' lost 'Realm of the Elderlings' #10 in some of them): F1610 needs two more volumes of the own series, a verified Audible record of each that names the own series only, the NEXT number of the older one, no
  other book of the older one in a second series (then it is a main series with sub-series: Elderlings, Discworld, Riftwar, Drizzt), no order in brackets and no older name inside the own one (Shannara). Hardcover's stored answer is ONE leading series: that it names no second proves nothing by itself. F1611 only in non-fiction and never for a numbered series
  ('Forgotten Realms: The Legend of Drizzt' is a world). F1612 every volume confirmed by Audible, no text that says sequel / trilogy / series / book N. F1613 not beside a volume called like the series. F1614 not when the line says 'Book Three'. F1615 the Audible text names the other hero, no other volume does, no word in common ('Inspector Alleyn' = 'Roderick Alleyn',
  'Inspector Barnaby' in 'Midsomer Murders'). F1616 every name taken off is proven to be a writer: in the text, nobody 'edited', he edits nothing here, another writer stands between him and the editor (Audible labels one of two editors only). An entry keeps the answers it rests on ('by'): when one is missing the entry stays, only an answer that says otherwise takes it away.
  No rule: 'Shadowed Souls' (no stored answer names Kerrie L. Hughes, the sibling volume proves nothing about this one), 'The Fires of December' #6 (Audible lists it in Secret Projects without a number, Hardcover leads it as Hoid's Travails #3; 'the next one' would be a guess).
  Tried and left out: a novella counted on ('Trust', 'Faith' = The Remaining #7, #8; Hardcover 4.5, 4.6, other lists 5, 6): the publisher says novella 1 and 2 and no number, every source counts its own way. A number that only the folder knows while Hardcover has the book without a series ('Night & Day'): 4 books, at least 2 of them right.
  Years: 'Hardcover's own year is earlier than all its editions' is right at 'Perfect Blue' and wrong at most of the 17 books of that form ('Eldest' 2002, 'A Spy Among Friends' 1983); 'our year in no source, Hardcover's earlier one with an edition' holds at 'The Willows at Christmas', but not at 'Activation' (2003) or 'Of Shadow and Sea' (9 books); the twin's year for an empty one wrong at 2 of 8 ('The Color of Revenge': the translation's year). No rule (see F1580).
- F1690 - F1699 (2026-12-25, tests/test_f1690_cover_kinds.py; `cover_text.py`, `ebook_meta.py`, `cover_refused.json`; readers looked at all 10,219 covers): each kind of bad cover, whether the program can see it, where a better one may be. Every rule was run over the whole stock and every hit looked at.
  Shapes are looked at in the reader's process (`shapes1690`, 16 ms a cover) and kept beside the lettering ('g' = SHAPES, 'k' imprint, 'b' box, 'w' white frame); a lettering kept from before gets them without being read again (high bit of the length = 'shapes only'). RULES 7, RULES_AUDIO -3: only the e-books are judged once more (the new entries of the list judge everything once more anyway).
  F1690 `imprint1690` -> TECH: Amazon's 'Copyrighted Material' / 'Urheberrechtlich geschütztes Material' in the middle of an edge, compared with those letters: 30 covers, 0 wrong (0.34 - 0.86, the next one 0.31; pictures wider than 700 need 0.45). The first German limit (0.25) hit 59 good covers at other places: 0.45 now (0.66 and 0.76 real, the next 0.33).
  F1691 `RE_YOUNG1691` -> WRONG (soft: it stays until something better comes): 'Unbroken', 'The Code Breaker', 'True Grit'; `comic_of778` refuses entries of shops and editions of that name, too. F1692 `manga1692` -> WRONG: 'Original Story' AND 'Character Design' ('Slime 4'). F1693 `parts1693` -> REPRINT: 'Parts Edition' (Delphi Classics), 2.
  F1694 `box1694` -> PHOTO: 3 of 3 right. A book standing straight ('The Fall') cannot be told from a torn-paper design. F1695 `frame1695` / `cut1695`: white round a cover is cut off without asking anybody (code FRAME, not refused by gate()): 7 of 7 right; a cover with another fault is searched first, cut when nothing is found, and stays on the list. The white behind a drawn frame line ('Who Ate the First Oyster?') is the design's.
  F1696 / F1697 `more_covers1697`: only for listed e-books, after Kindle, Apple Books and Hardcover had nothing or a small one: Apple's British shop, Amazon's pictures of up to 4 print editions by ISBN-10, Open Library; last the publisher's own plain design ('Apollo 13'), only against a cover that is another edition's or made by a program. At most 13 requests a book, none at Hardcover. LOOKS1564 = 2: every listed cover is due once more, 8 a run / 36 a day.
  F1698: 29 fingerprints for what no rule sees (worn scans, library stickers, photos).
  F1699 `bars1699` (part of `cover_verdict896` -> 'side bars', next to `side_strips913`; 'r' in cover_text.json sends covers looked at before the rule there once more, state 'b9'; a cover set by hand stays): a portrait cover between two bars on a square picture; 67 of 4,880 square covers, 0 wrong. 55 fingerprints stay for bars it cannot see (pattern, same colour as the ground); 26 that it sees and 33 covers drawn that way for the audiobook are off the list. Both kinds give way only to a real square cover: never to a picture with bars again (Apple often has the same one with WHITE bars: 'A Fire Upon the Deep', 'Sabriel', 'Hannibal Rising'), never to mere lettering. Few will be won.
  Review with the real answers of the sources: `better1697`: a find under 900 px does not end the search ('Ahsoka': 326 x 500 was taken, Amazon had 2100 px); a reprinter's Apple picture gives way to one named by an ISBN in the British shop. `apple_cover750` takes pictures named by ISBN first and none called 'ChatGPT_Image...'. 'Oxford Text Archive' / 'Project Gutenberg' on a picture -> shop ('White Fang' would have got that form in place of the Penguin cover). The right cover with a flaw (SAME_DESIGN) stays before one under 0.8 of its height (1000 px are enough). The plain design (F1696) only for WORSE1696. LANGUAGE: the same drawing is welcome when our title's words stand on it and not on the present one (`ours1697`, 'Mushoku Tensei 4').
  Covers in the book folders (hard disks) are judged once more only between 02:00 and 06:00; new ones at once.
- F1630 - F1637 (2026-12-25, tests/test_f1630_content_marks.py; content check of the e-books: 49 of 5,291 'unclear', a reader found 47 of them right, one whole web series entered as volume 1, one old version): `ebook_content.proof()` runs only
  on an 'unclear' of judge_text(). It never makes a file 'wrong'. 44 of the 49 are 'right' now; Protector ('version') and Reborn as the Villain's Lackey 1 ('long') stay, and so do three right ones that say nothing (Ancillary Mercy, Road of the Patriarch, Mushoku Tensei 18).
  F1630 what read() keeps for it: 'says' (END OF VOLUME 2, 'Thank you for reading <title>, Book 3 of ...', 'Dies ist der dritte Teil des ...'), 'prints' (pages with a copyright line, wherever they stand), 'edge' (short lines of the first and last pages).
  'Right' by ONE of: the number the file gives itself with record or author beside it ('Part 1 ... Volume 2' is counted twice, both must agree); own title in the closing words or as catalogue entry on the imprint ('Throne of glass / by ...'); the file's
  record together with the author in the text, nothing speaking for another volume, and the length of the audiobook (no audiobook known: a name of the description instead); volume 1 called like its series ONLY with the length.
  Against it: another number, title, ISBN (at most two in the file; more are a list) or the persons of another volume's description. The record alone proves nothing: it may have been written by a tool.
  F1631 read() takes the OPF that META-INF/container.xml names, not the first in the archive ('Der Richter und sein Henker' holds a second one of an advertisement: 10 words).
  F1632 `length()`: the book's own words (without excerpts and bonus books behind it, `own_words`) an hour of the audiobook of this volume (`Library.hours`: title or series number, author, language, no abridged or dramatized one). 1,055 right books: middle 9,600,
  98 % within 7,700 - 13,300. Above 16,500 = 'long', below 6,500 = 'short'. NEVER an order; it stops the record and names (`WEAK`), beside a title or ISBN of its own it is only a note ('size'). An omnibus recording under the title of volume 1 looks 'short' ('Elric of Melniboné').
  F1633 what is left is nobody's work: 'kind' (KINDS: long / short / version / other / open) in the state, one line in the log, the list at the end of reports/ebook_text_findings.txt; no order, no review entry. An entry is told as an omnibus nowhere:
  the length does not prove one, F1290 does (and orders). A new book is judged again from its digest for 14 days when title, description or audiobook come.
  F1634 picture books (under 1,500 words, 20+ pictures): the lettering of the cover IN the file (cover_text.examine) or the label of its contents ('White Sand v02') names title and number; no number = volume 1, or the one in the record.
  F1635 / F1636 `rival()`: a 'right' falls to 'unclear' ('other') when the running title, a title page with the author, the closing words, an ISBN or the file's own record names ANOTHER volume or book of the author (or our series with another
  number) and nothing of that kind names ours. `whose()` decides what a text names: a title inside the other one ('Merchant Crab' in '[Traveling] Merchant Crab') or in the name of the series is the other one's; '<ours> 2' is not ours; pages that list both prove
  nothing ('ALSO IN SERIES'). The record counts only AGAINST a book, never for it. Several ISBNs (all the volumes) are no proof. A weak 'right' (WEAK) falls also by what proof() finds against it (persons of another description).
  F1637 `stranger()`: 'unclear' when our author is nowhere in the text and copyright line or record name somebody else ('author': another book of the same title; before, nearly every such file was 'right'), or the text is in another language ('language').
  Measured on ALL 5,291 e-books (2026-12-25, read once: 8 minutes with 6 processes): 5,240 right, 51 unclear, 0 wrong. Files put beside the entry of a neighbour volume (8,257 pairs): 317 'right' before, 4 now; beside another book of the author: 94 of 4,653 before, 1 of 5,361 now.
  Still open: a FORGED record (title and author of the neighbour written into the file): 745 of 8,257 (1,324 before), nearly all 'its own record and the names of the series': the text says nothing there.
  VERSION = 3: only books that were not 'right' are read again. A 'right' book whose folder alone was touched is no longer read because its version is an older one (`look`).
- F1640-F1648 (2026-12-25, set frisch6, 300 fresh books): `first_credits.py`, test: tests/test_f1640_credits.py. The three author rules only look at e-books younger than 48 hours (`fresh1190`): pairs that stand in the library are the owner's (pen name + real name, about 139 books). Never the folder's author, never the only one, never one the audiobook has too.
  F1640: the book's own pages call him translator or illustrator and nowhere author ('Hier nach der Übers. v. Antonie Zimmermann'). Not when he is on the title page, when Hardcover names him as author, when another book here has him beside the folder's author; an illustrator never in a picture book, comic or children's book.
  Over all 1,755 e-books with pages it hits only lone authors who translate or illustrate their own book (Naomi Novik, Walter Moers, Elie Wiesel), and those are never taken off. First states: 72 books, all as the library has them today.
  F1641 ('Duskbound': 'EmergencyComplaints'): a web name in one word that the pages do not mention, two or more other volumes of the series have the same authors without it. F1642 ('All the Weyrs of Pern': Michael Whelan): Hardcover's entry has only the others, the pages are silent and his shelf at Hardcover
  (one question, kept) holds five or more contributions, nearly all as illustrator, none as author. No answer = nothing happens.
  F1643 ('War of the Spider' #5 beside four volumes of "R.A. Salvatore's War of the Spider Queen" by four authors): the file's name is a piece of the folder's series that breaks off, same number, free. F1644 ('Foundation (Publication Order) #6'): the name of the file says which count its number is of; the library's name without that count, another number in the folder
  or a book that holds it -> the series without the file's number, the folder gives it. F1645 ('No Quarter': 'The Expansion Wars Trilogy #8' beside Audible's 'The Unification War Trilogy #2'): a trilogy (`SIZE905`) has no volume 8, the raw series goes when Audible gave one. Not when a finished book here has such a number.
  F1646: `file_isbn1164` took the ISBN that ebook_isbn_pub755 had written in the same run for the file's own (journal_last is read once per run): 'Staked' Random House Worlds -> Hachette UK, 4 of 175 new e-books, live 'Faithful'. `RUN_ISBN1646` notes who wrote it in this run.
  Way back: `house_back1646` (source `publisher_back1646`) only where the journal proves it: the publisher is still F1164's, the ISBN it went by is still there and was written by the tool before. Of the 23 books F1164 changed up to 2026-12-25 that is 'Faithful' alone;
  'Mickey7' (ISBN from the file's record) and 'The Scrivener's Bones' (never written by the tool) hold the file's own number. F755 itself never put one real house in the place of another.
  Second review: F1640 lets everybody stay who edits, stands in a line '... by X' without another deed, or behind 'translation of the novel by'. F1641 not for a name with other books here. F1642 counted Hardcover's 'Contributor' (3,734 of its kept credits) and 'Editor' as no author, among them writers and editors such as Margaret Weis and John Joseph Adams: only picture and translation roles count, everything else speaks for a writer. F1645 only from size + 2 on: a fourth book of a trilogy is common ('The Bartimaeus Trilogy' #4).
  F1648 asks Wikidata for the author's language only when it decides (kept).
  F1647: a subtitle that promises something to its reader is ad copy ('... thriller that will have your heart racing'). F1648 ('The Isles of the Cutlass Sea' 2020, German 2018): the bare copyright line of a translation (book's language is not its author's) does not decide against an earlier edition at Hardcover.
  Left alone on purpose: a second full name (F1446: 'Champion' by MC Gallup + Plum Parrot is right, its audiobook brings it; 'Honor Road' was the counterexample), two true series of one book ('Sycamore Row': Jake Brigance #2 + Lucien Wilbanks #3), a series of one book without an audiobook.
  `runs/*_raw` hide the audiobook of a book: 'Jonathan Strange & Mr Norrell' and 'Alice im Wunderland' lose their series only there (variant rawtwin = what a live import sees).
- F1650 - F1653 (2026-12-25, the open errors of the stock as kinds; tests/test_f1650_open_points.py):
  F1650 `spoken_narrators.audible1650` ('Die Verwandlung', 'Gelesen von Martin Schliederer'): a reader who was heard and whom the library, Audible's narrator search and the catalogues do not know in this spelling is held against Audible's record of the edition the ASIN search had found by its length and left on the review list ('weak evidence':
  no narrator to compare). Title, author, language, length (2 min) and `recorded()` (every reader, nobody more) have to fit; the narrator is written, the ASIN stays on the list. One record per question, kept like a catalogue's answer (CAT, 'audible <ASIN>|...'); no answer = asked again after BAD_AGAIN, the next source is asked all the same. Without a credit nobody is asked.
  Audiobooks without a narrator that nothing proves (Audible's product names nobody, the recording neither): 'The Saga of Tanya the Evil' 13 + 14, '86' 8 (the closing credits name author, translator, cover, producer; that the other volumes are read by Erin Rieman is no proof: 1 had Monica Rial, 2 - 6 Shiromi Arserio), 'Carrie' (names only the reader of the advertised 'The Shining'),
  'Toad Triumphant', 'The Demon Spirit', 'The Willows in Winter' (Richard Briers in its afterword read ANOTHER recording), 'The Willows and Beyond' (the chain's 150 s end at 'read by David').
  F1651 `hc_series863`: a kept position 0 from before F1414 is asked once more ('z' in the kept answer = read since; 'Regia Occulta' = Eisenhorn #0, its librarian's text has no 0); silent Hardcover = the old answer counts. `zero1414` then takes the number off.
  F1652 `anthologies.titled1652` / `editors1652` ('Tails of Wonder and Imagination', Stephen King; Hardcover's record names NOBODY): the e-book's own pages as the only witness: title page = title + 'edited by <names>' without our author, copyright page = our author AND STORIES1652 (6) other writers with a story of their own (cover, maps, foreword, translation, publisher do not count).
  A name in capitals only is written as the book writes it elsewhere, else nothing. One file, at night or fresh, the answer kept ('ant1652:'); no file = no answer. Hardcover names anybody = `decide()` as before.
  F1653 `light_bands1653` ('Life 3.0', 'Revenge of the Sith', 'The Universe in a Nutshell', 'The Boy in the Striped Pajamas'): Audible fills a cover that is not quite square up with a white or cream strip above and below. Verdict 'white bars' as for side bars (F896): Apple's square cover of the recording, else the same picture with dark blurred strips.
  All 10,219 covers (both kinds): 4 hits, looked at; the next best has 47 % of a straight edge. 'The Curious Incident of the Dog in the Night-Time' (audiobook) has a FRAME on all four sides in the colour of its lines = its design, stays. Every Audible cover without a known fault is opened once more ('tb' in audio_cover_state.json, 600 a run, some 9 runs, behind the new pictures), and the 62 good ones that are not Audible's ('The Boy in the Striped Pajamas' has no ASIN). A cover set by hand stays (`by_hand853`).
  F1182: two more photos of printed books ('Theft of Swords' with the light on its foil, the worn 'Clear and Present Danger').
  ', Book N' in a title stays when the rest is the name of the series or its head ('The Cardsmith, Book 1', 'A Soldier's Life, Book 2', 'Body Refinement in a Beast Tamer's World, Book 3': Audible's own titles; F373, the title rules before): without it all volumes would have one title. One form per series (F1382); in the stock 440 'X, Vol. N', 210 'X: Volume N', 550 'X N', 18 'X, Book N', 22 'X: Book N'.
- F1660 - F1664 (2026-12-25, `kept_answers.py`, tests/test_f1660_kept_answers.py, tests/test_f1660_clean_folder.py): 58 values of finished e-books waited up to 90 days although nothing had to be asked. F1565 judged only the rules without a source (title, series, labels of the series);
  subtitle, tags, ISBN / publisher / text and year of the ordinary step stand behind `hc_step`, which asks. `kept_answers.book()` runs in the same pass (`rules_pass1565`: once per program version, newest first, 120 s in all, noted by book), with the functions of the ordinary step on the kept record. 5,292 e-books in 6 - 8 s.
  Nobody is asked: `HC_STATE['quiet1660']` shuts `hc_query`, Wikidata / Open Library are read with live=False, Apple Books is left out, no file. A missing answer is no 'no': the value waits for the book's turn. Judged from the listing, ABS is asked only for a book that would change. Brake, undone values, locks, your values: abs_update and
  `yours1565` as ever.
  F1660 subtitle: `hc_sub_fill1411` (taken out of hc_step, the same function for both) on the kept title 'First Man: The Life of Neil A. Armstrong'. Hardcover's subtitle FIELD, its compilation mark and the days of the editions are not kept. The record must still pass `hc_same_book` and `bad849`; the loose proofs (F759, F762) need the search.
  F1661 `tags_step752`: line, counter and listing only for what abs_update has really written.
  F1662 `isbn_pub_step755(kept=...)` returns the updates instead of writing. It needs the kept edition list, and when the book's ISBN is not in it also the kept answer whose number it is. A text for which the ordinary step asks Apple first ('The Hero of Ages') waits, and no text is taken off without a better one in the kept record.
  F1663 year: `year_pick766` (the choice of year_step766 without the writing), then the decision of year690. Who translated a book is kept since F1351 only (19 of 5,261 on 2026-12-25): without it both cases must give the same year ('Burning Chrome' 1986; 'Firstborn' 2005 / 2008 and 'The Psychology of Stupidity' wait). A question that
  would have been asked on the way (`HC_STATE['unasked1660']`) = no year, and what abs_update would refuse
  (older recording, F1573, guard867: 'Stephen Hawking: His Life and Work' 1991 -> 2019) is no change: no line, no count.
  A new rule of the e-book step that reads a kept answer: into one of these functions, or as one more in `kept_answers.wanted`. Audiobooks: `audio_rules.py` (F1570) covers it; the 6 values its dry run still shows are no such gap.
  F1665 (review): 129 of the 149 labels of the first pass were stale 'Hardcover 4.x+' ones: `tags_step752` ran before `hc_step`, so a new rating line got its label a turn (up to 90 days) later, and a new book its first label. It runs behind the ISBN step now, from the text ABS has then.
  Review: 'compilation' is not kept: where it would keep the year (F1597 'Rise of Empire' 2011), the year waits. The year step gets the very record `year()` judged (before: no record when the roles are not kept). 'The Harlequin Tea Set' swings in a dry run only when the test harness does not call `SP.load` (`series_proofs1610.json`): live, `missing_plan865` leaves such a book out and `SP.guard` stands behind it.
  F1664 the tests wrote into the repository (tests/conftest.py now gives every test process a DATA_DIR of its own before the first import; a test that sets one keeps it). A test file that changes a file beside the program, in reports/ or logs/ fails at its end.
  NOT built: an order for 'long' / 'short' files (F1632). The stock keeps the word count of 923 of 5,292 books only (`nw` since VERSION 3, or a digest). 'short' there: Protector (right), 'Elric of Melniboné' and 'Stormbringer' (wrong: the audiobooks hold several novels), 'Der Richter und sein Henker' (10 words, an old
  misreading: F1631). 'long': one, Reborn as the Villain's Lackey 1, right; one book is no proof for 4,369 nobody has counted.
- F1740 - F1743 (2026-12-25, open points of the e-books as rules; tests/test_f1740_open_points.py):
  F1740 `own_title1740` in `hidden_swap738` (F738): 'ABS shows another book's metadata' was said of titles this tool had cleaned itself: 'Ascendance of a Bookworm: Part 5, Volume 2' in the folder '23 - Part 5 - Avatar of a Goddess Volume 2'. The repair writes the file's title back and EMPTIES year, genres, subtitle, series and text.
  No artefact of the dry run: of the 129 repairs in the journal 66 were this (the same 11 books again and again on 12-21 / 12-22), and 34 finished books waited for their next turn (30 'Ascendance of a Bookworm'). Now the journal decides (`_TITLES1740`, `title_note1740`): the title of today is our last write AND the file's title is one it had before
  -> no swap. The other 63 repairs would all still be made; a repair forgets what stood there before.
  Review: the journal alone hid a real swap when the other volume's title had once been written here. `fits1740`: today's title must also fit the file or the folder (no strange word, the volume numbers in the same order); and without any journal line the same numbers and
  no strange word are enough. Measured: 8,103 of 8,103 swaps of two volumes of one series still repaired, with the worst possible journal 7,850; all 66 wrong repairs of the journal, a 67th ('The Fallen City', 12-22) and all 36 waiting ones of the stock stopped (the 12 books lack nothing today that the repair took).
  F1741 `folder_covers.py`: 221 e-books of the first scan (2026-12-21) had a cover.jpg beside the book; ABS shows such a picture from the folder, i.e. from the disks. The audiobooks have had `cover_to_metadata` since 2026-11-19, the e-books never called it. ABS does not go back: 64 audiobooks moved, 0 returned; if it did, two tries and then 30 days' rest.
  Review: one try a night (an ABS that was away used up both within half an hour); a copy no longer hides that you undid the cover write before it (`cover_undone`), and a cover you undid is not copied. From the SSD copy at any time, from the disks 02:00 - 06:00, 100 a run / portion; the write alone makes no book due again. A cover listed as WRONG waits for its better one (`cover_off1121` asks whether a cover was written since the complaint).
  F1742 `closed1742` in `gaps1161` (F1161): a series called trilogy / quartet ... with ONE volume here is looked for downwards, too ('The White Wolf's Son' = 'The Dreamquest Trilogy' #3; 'The Dreamthief's Daughter' and 'The Skrayling Tree' carry only the main series). Written only when Hardcover's full list names the missing number. Stock: 1 more series, its author's books are asked once.
  Review: not for a Star Wars book's trilogy (F692 names those: 'Star Wars: ...'), and never a fourth volume of a trilogy for a new book.
  No rule, measured on the stock: (a) an empty publisher from the block of numbers alone, without the series / author (F1011): with 5+ other books of one house 22 of 216 known publishers contradict, 8 of them parent / imprint; the others are wrong: the number is the audiobook publisher's (Podium) or another edition's. It would fill 1 of 499.
  (b) genre lines cut off the titles of finished e-books: 224 stand without a subtitle today, 220 of them beside an audiobook without one. Audible decides that subtitle, a novel's e-book follows it (F835), F586 / F589 take only Audible's own line: nothing to put back. Of the 4 without an audiobook 'The Siege' gets its line
  (F1743 in `tagline1410`: '(A LitRPG Adventure, Book 5)', the own number inside the bracket); 'Casual Farming 9 / 11' ('Quiet Living LitRPG') and 'Michigan' have no line of the known form.
  (c) 'a review instead of a blurb' ('London'): sentences that judge the book, quotations left out, hit 2 works of 10,181 texts, the other one a publisher's text. And Hardcover's text for it is no complete one (`desc_complete755`: it ends with a quotation), so nothing could take its place.
- F1720 - F1723 (2026-12-25, more from the recordings; tests/test_f1720_spoken_names.py; `spoken_narrators.py`, `spoken_check.py`):
  F1720 optional field "confirmed": [names] of an entry in spoken_narrators.json (a larger speech model, or the source the recording names, confirmed the spelling): `hearings()` finds it behind a reading credit up to small differences (`nearly`: as `same_reader` / `misheard`, or 80 % of the letters) and the CONFIRMED spelling is written,
  no catalogue, no question. Only for a book without a narrator and without a lock. The title need not be understood, but an advertisement, a piece of the book (introduction, story), another book of this author, a second reader who is not confirmed or a cast still stop it, also a name that goes on behind the confirmed one ('George Hagan Smith.') and a known narrator that was heard while nobody knows the confirmed spelling. spoken_check does not look at 'confirmed'.
  F1721 a marked name that runs on ('George Hagen Colonel Kurt', 'Kate Redding Preface Writing') ends in front of a word of `RE_NEXT`, or where another hearing of it ends with a full stop. Two hearings ('Hagen' / 'Hagan') are one person: when nobody has the one spelling, the other one is still asked about, and when only Audible's catalogue has the one, the other is asked about before it is written; two proven people = nothing.
  A credit the chain marked no name in is read by `unmarked()`, only when no marked name belongs to this book and only when the end of the name can be told; the proof is the usual one.
  F1722 'Assassination Vacation' (Audible lists four guests, not Sarah Vowell): 'read by the author with guests ...', 'written and read by X with A as B': the author is the main reader and comes first (`RE_GUESTS`; verdict 'main' in spoken_check), those shown stay, when at least half of them are named in the recording. Further guests are not added: their spelling is not
  proven and Audible left them out. spoken957.json: 'g' = the main reader (`guard()`: no list without him in front), 'b' = the names before (no FILLED_NARR, no `Heard`: Audible's edition stays proven). 'written and read by X' = the author however he is misheard (`RE_JOINT`, 60 % of the letters). 'read by the author' alone beside another shown reader never replaces him (as before; no book here needs it, and it may be the foreword of another cut).
  F1723 `corrected()`: spoken957.json keeps a print of the transcript ('p'). A book whose narrator came from a transcript that reads otherwise now is judged once more like one without a narrator (same proofs; nothing better = the old name stays, the print is renewed). A narrator Audible's edition has as well, one you gave, or a file with Audible's sample in it is not judged again (second review). Books without a narrator are judged in every run, the others by the print in `spoken_check.mark()`.
  F1651 looked at again: 'Make Something Up', 'Burning Chrome', 'Songs of the Sun Eater', 'Siege of Tilpur', 'The First Confessor' were asked on 2026-12-25 15:20 ('z': 1), Hardcover's answer is position 0 with a 0 of the librarian: #0 stays.
- F1700 - F1702, F1704 - F1706 (2026-12-25, set frisch7, 300 fresh books; tests/test_f1700_new_books.py). Every rule needs proof from the book or its kept answers; the author rules look at new e-books only.
  F1700 `folder_editor1700` ('Unfettered'): Audible names the editor Shawn Speakman in the MIDDLE of his writers, so he went as a helper. He stays when the folder and our first author are he, Audible calls him editor only and four or more others are plain writers. 'Unfinished Tales' (one author, his editor) is not touched. In such a volume a writer with a role on another book ('Patrick Rothfuss', a foreword) counts as a writer.
  F1701 (series_proofs, widens F1613): the whole book with the file's '#1' ('The Lord of the Rings'), or a collection with a title of its own whose number is the next one behind its volumes ('The Many Lives of Stephen Leeds', folder 04 = 'Legion' #1-3): Hardcover's range, every volume of it held on its own. Hardcover's
  short record gives such a book its first number beside the range (`sp` ['legion', 1.0] and '#1-3'): no contradiction. The range comes from `hc_series863`, which the first run asked after series_proofs: a new book is asked a few steps earlier now (same question, kept). F1702: a one-book series made of its title ('Stephen Leeds' #1) goes then, when no other book here, neither Hardcover nor Audible has it. Only a PART of the title: one with the whole title's name may be a series of collections. When its volume 2 is here, the next full run writes it back (`back()`).
  F1703 was dropped in the second review ('Weaponsmith' 3: 'D.M. Rhodes aka 'Razzmatazz'' in the book, both names at Hardcover): the web name went because the book itself says that both are one person. That is exactly the pair the owner keeps; F1641 stays limited to a name no page mentions.
  F1704 `holder1704`, a second way into F1190 (same guards) ('Battlemaster' by Plum Parrot alone): two or more other volumes, ALL by the same two, and the copyright line gives the rights to the second one alone ('© 2024 by Miles C. Gallup' = 'MC Gallup'): both names, as the owner decided. That is the proof F1446 lacked ('Honor Road'). Second review: a line about a part of the book ('Illustrations copyright © ...', 'Translation ...', 'Cover art © ...') is no proof, nor is any book whose folder author holds rights himself ('Text © Isuna Hasekura 2012').
  Taken off and asked again over the stock: 8 right, none wrong, 42 without an answer.
  F1705 ('Dark Disciple'): Hardcover's kept series of the book is a label of the whole world ('Star Wars Disney Canon Novel', 'Star Wars Legends') -> the unnumbered umbrella (year rule of F884). A named one ('Star Wars: Kanan') is a series.
  F1706 ('The Last Colony': 'Military Science Fiction Adventure'): two or more genre words without an article are no subtitle from Hardcover. No book of the stock has one.
  F1642 again ('All the Weyrs of Pern'): other volumes by somebody else alone (Todd McCaffrey) do not stop it, two by the folder's author are enough; every other proof is as before.
  Left alone: a one-book series named after its only volume ('How to Defeat a Demon King in Ten Easy Steps') comes from its audiobook only; 'This Plot Is Bananas!' 2022 (Hardcover 2021: one year apart is no proof, F1573); subtitles only the audiobook has ('Mist').
- F1820, F1823, F1825 - F1829 (2026-12-25, review of the whole library; tests/test_f1820_people_titles.py):
  F1820 `first_credits.more1820`, called by `pages1820` in `co_pass889` (journal source co_author889): a book Hardcover (mostly Audible too) names by its first author alone. (a) the copyright line of the WHOLE book gives the rights to one of ours and to him, AND the pages
  give him a deed ('edited by Jim Butcher, Kerrie L. Hughes', 'as told to ...') or Audible / the file's own record names him ('My Own Words': Mary Hartnett, Wendy W. Williams); (b) the title page, title and our author right above: 'adapted as a novel by / Charles Osborne'
  ('Black Coffee'), 'as told to Ralph Leighton' ('Surely You're Joking'). Not: the copyright alone ('Dragonheart': Todd McCaffrey wrote it alone), a line for a part of the book, 'by <our author>' alone on the title page. A new e-book at once, the stock at night, 25 files a run,
  each once ('tp' of ebook_opf871.json, '<first author>|1820'); locks, names you took off, Hardcover's illustrators as in F889. Tried on the 901 kept e-book texts: 'My Own Words' only, nothing wrong. 'Tails of Wonder and Imagination' (Ellen Datlow) belongs to F1652, which reads it at night.
  F1823 `lecture1823`: a lecture course ('How Jesus Became God', The Great Courses) stands in no index of the pairs: the e-book of the same name is another work (F727 says so for Hardcover). One pair in the stock.
  F1825 `abs_series.heard1825`: 'Jack Campbell - introduction' among Audible's narrators is no reader while one without such a role is named (before: the role was cut, the person kept). Book step, audio_rules, proven_editions. 'Dreadnaught', 'Childhood's End', 'The Man Who
  Mistook His Wife for a Hat'. An author Audible lists WITHOUT a role stays ('Dauntless', 'Genghis Khan': some 90 books, most of them really read by him).
  F1826 `main_fields.remark1826` in `clean_subtitle`: an anniversary edition alone (new books: F642; F973 had kept them on the stock), a prize / book club in a bracket at the end, '(Novel)', 'The classic that inspired the ... film', a stray `...' pair. 'Dunkle Edition', 'The Complete Illustrated Edition',
  'A Cozy Fantasy Book Series' (a genre line) stay.
  F1827 `audible_sub1827`: non-fiction audiobook without a subtitle: Audible's own (same ASIN, status ok, running time within 2 %, the checks for new books, not one taken off before); where its e-book has the fuller form of the same words, that one ('My Battle with Stephen Hawking to ...'). Not fiction: labels.
  F1828 `names1828`: '<series>, Vol. N' / '<series>: Volume N' without a subtitle while three or more other volumes, and at least half of them, have one each: the name behind the same series and number in Hardcover's stored title ('Spice and Wolf, Vol. 7: Side Colors') or in front of it in the folder
  ('The False Champions - Black Summoner, Volume 2'). Both editions alike.
  F1829 ': (' in a title -> ' (' ('EvP (Environment vs. Player)').
  Second review of F1820 - F1829 (same day): F1820: whom the pages call illustrator, photographer, translator, writer of the foreword, or a pen name, is no author by the copyright line ('The Gruffalo'), nor by the line of one story ('“Eye of Newt” copyright ...');
  a list of the author's books ('Curtain', 'Black Coffee', 'novelised by Charles Osborne') is no title page: this book stands right above the deed. Names on the copyright line alone are kept ('<first author>|1820|c') until Audible answers. F1823: nor by the plan of
  the e-book fill. F1825: `missing_narrators` (F928) brought the introduction back from the folder's {names} ('Childhood's End': taken off by audio_rules, put on by main_fields, every run). F1826: ordinals are written out ('The Best / Lost / Standard Edition' stay), 'A Memoir (... Award
  Winner)' keeps 'A Memoir', 'A GMA Book Club Pick (A Novel)' goes whole, 'The True Story That Inspired ...' stays (as F1786). F1827: a sentence of the shop in small letters is none. F1828: no author, series or remark as a name, Hardcover's title for English books only.
  Not repaired by a rule: what the e-book 'How Jesus Became God' (2158caa3) had copied from the lectures (description, genres, the subtitle it lost): one book, by hand.
  No rule: 'Always RollsAOne' (Audible, Hardcover and the file's own record write it like that; one word only as publisher); sub-series labels ('Light of Terra, Book 4', F373 / F374 / F1166); 'Dark Screams: Volume One', 'The Great Change (and Other Lies)', 'Stories of Hope' (one witness or one book);
  '86, Vol. 8' (neither Audible nor the recording names a reader); 'The Starless Sea' ('Various', F618); 'Dune' 74e7ce23 (publisher, ISBN and narrators contradict each other, no transcript).
- F1790 (2026-12-25, abs_series.bare_title1790; tests/test_f1790_series_title.py): 'The Dragon's Blade' #1-#3 came in with the right titles; Audible calls all three 'The Dragon's Blade' and gives the
  book's title as the subtitle ('Veiled Intentions, Volume 2'), so the book step wrote the series' name, `number_shared_titles` made 'The Dragon's Blade, Vol. 2' of it and the e-books followed.
  Audible's title = the bare name of the own numbered series, and the folder's title = Audible's subtitle (or Hardcover's title): that is the title. In the book step of new audiobooks (after F660A,
  which leaves volume 1 and 'Volume 2' in the subtitle alone) and in `own_titles852` for the stock. Of 226 audiobooks whose Audible title is only the series' name these three were the only wrong ones.
  Review: the stock asks Audible's own subtitle first (`SOURCE_STATE[key]['aud']['subtitle_raw']`, only of the book's present ASIN) - volume 2 had neither a subtitle nor Hardcover's title. The series with a word for
  its kind is no title ('Benjamin Ashwood Series'), the own series in front of the folder's title is cut ('Mark of the Crijik - Koshima Academy'), a locked subtitle keeps its text but does not cost the title.
  Not covered: Audible's subtitle is only a label ('Beneath the Dragoneye Moons, Book 1' for 'Oathbound Healer') - then the folder is the only witness.
- F1780 - F1786 (2026-12-25, two readers over 280 series and 800 books; tests/test_f1780_swaps_orders.py, tests/test_f1785_publisher_run.py):
  F1780 remains of a swap: `repair_from_opf731` (F731 / F738, 2026-12-20 and later) reset title, authors, series, year, ISBN, genres, subtitle and text, but not the publisher ('Unmapped': 'Seven Seas Entertainment' of 'Perfect Blue'). It takes the file's own publisher now; none there = '' when the authors were others, unchanged when it was
  another volume of the same author; narrators and ASIN of the other book go, too. The old remains: `main_fields.swap_left1780`, journal (`_SWAPPED1780`: whose record stood there, until a source writes the publisher; a new spelling is no source). Written only with proof: a book of the OTHER authors has this house and none of the own ones has, or (the
  same author's edition of another market) nobody else here has it. Then the ISBN fills the field (F1011 - F1013) and `market_back1240` keeps the old value away. Of the 543 e-books repaired, moved or fixed (F731, F803, F837) 51 repairs of 20 - 22 December (F731) changed the authors, 19 of those books are still here; the other fields and four covers never written since were looked at: right.
  'Galaxy Outlaws' and 'Engineer's Odyssey' stay (their own houses). Audiobooks: no such repair in the journal.
  F1781 `series_proofs.turned1781`: 'Woolsey-Ferriday' counted by the time of the story, from the last book to the first (Audible has '[chronological order]' and '[published order]'). ALL volumes 1 .. n (3+) must run against the years, Audible's verified record of one shows both orders, every other one has its place from Audible or
  Hardcover, none says otherwise. The only series of the stock; two volumes prove nothing ('Fire & Blood', 'Young Stalin', 'Sea of Rust', 'Fractalverse', 'Fight Club': a prequel is counted before its book by its publisher). Orders that are only partly turned ('Jack Ryan', 'Drenai', 'Ranger's Apprentice') stay as their folders have them.
  F1782 `line_names1782`: the line on the cover as the name of the series ("A Novel from Hell's Library", 'A Novel of the Malazan Empire', 9 works, both libraries; no third one here): Hardcover's name of the same series at the same number, two volumes or more, one name only, no volume it files elsewhere. The entry in series_proofs1610.json has
  'ren' {old: new}; `guard` writes the new name for the old one, `aliases1782` makes the old one another word for it in SERIES_ALIASES (in memory), as after a merge.
  F1783 `helpers1783`: the writer of a foreword / afterword Audible lists as a plain author (John le Carré, 'A Spy Among Friends'; the e-book had him from the audiobook). Hardcover's list without him is no proof ('The Long Cosmos' lacks Stephen Baxter, 'White Wasteland', 'Conspiracy'): the e-book's own record must lack him, too, and one of its texts must
  begin 'Afterword / John le Carré'. Only somebody who leads a book of his own here; one file each, new or at night, HELP_MAX a run, answer kept ('fw1783:'). Tried on the real files of all four candidates: this one. Both editions, `guard` keeps him off. Replaces the 'no rule' of F1455 for this book.
  F1785 `self_house1785`: the author's own name as publisher of a book from before 2007 whose ISBN lies among the numbers of a big house ('Gods and Generals', 'The Last Full Measure', 'The Door into Summer', 'The Element of Fire', 'The Death of the Necromancer'): replaced as in F1164, only by Hardcover's edition with exactly this ISBN; until then it stays.
  F1786 `RE_AD1786` in `blurb993`: 'A Beloved Anthology of ...', 'The classic that inspired the ... film', 'Enter a world of ...'. Of 5,969 subtitles of the stock, the sources and the journal four, all pitches. 'A LitRPG Adventure' stays; anniversary editions go since F1826.
  No rule: 'La Belle Sauvage' (Audible lists 'The Book of Dust' #1 AND 'His Dark Materials' #0; no other volume of the first one here), 'Dreadnaught' = 'Lost Fleet' #7 (Hardcover's count and the folders of 8 volumes in both libraries; Audible's sub-series begins again at 1), 'The Silmarillion' #0 (Audible's own number), 'The War of the Worlds' (Audible's, and
  #2 'The Massacre of Mankind' is here), 'Jo's Boys' #5 (Audible 5, Hardcover 3: two sources, two counts). Titles with their subtitle inside ('A Man on the Moon: The Voyages of the Apollo Astronauts', 11 e-books and 9 audiobooks of the non-fiction): Audible's own title in every audiobook and nearly always Hardcover's, both editions agree.
  Years: 'Perfect Blue', 'Possible Worlds', 'The Color of Revenge', 'Solo Leveling' have no second source in the kept answers; 'Inferno' (Hastings) 2010 stands on its own imprint; 'Metro 2033': Wikidata 2007 / 2010.
  Second review of F1780 - F1786: a new volume took back what F1781 / F1782 had settled (a volume that got the new name through the alias, one without a number or with another number at Hardcover, a fourth 'Woolsey-Ferriday': every entry of the series went, the old names and numbers were free to come back, the
  series would have been split). Now only the volumes counted then are looked at (F1781), a settled name stays while Hardcover has it at one volume, and volumes of the same author that carry the right name already join when no number belongs to another book (F1782); a book with both names stands there once.
  F1783 `joint1783`: a file that shows both side by side as authors ('Ben Macintyre & John le Carré') is no proof. F1786: 'The True Story That Inspired the Movie' stays (true / real / untold). An entry with a damaged 'ren' is not loaded.
- F1795 (2026-12-25, user decision of 2026-12-06; embed_new.py, abs_ratings.embed_again1795, core.embed_again_due1795; tests/test_f1795_embed_again.py): 'The Dragon's Blade' 1 - 3 were embedded with wrong titles, corrected in ABS
  later - 'already embedded' kept the file wrong for ever. An embedded book is embedded AGAIN when title, subtitle, authors, narrators, series + number, genres or chapters (0.5 s) differ from what its file got (order of names / genres does
  not count); never for description, publisher, year. What was embedded: `embedded_values.json` {key: {at, n, values}} beside embedded.json (that one keeps its form: many read the time in it); no / damaged / foreign entry = the journal,
  the 'old' of a field's first write after the last 'embed' line. No evidence = nothing happens.
  Only new imports: at most 7 days in ABS (AGAIN_SEC) AND every audio file on the cache pool with ABS's size (`on_cache1795`, CACHE_BOOKS_ROOT; no mount = no), not 02:00 - 06:00 (mover). The mover carries them off at 02:00: a book corrected after
  that keeps its old file until the user releases the stock. The 24 h of the FIRST embed are unchanged.
  Settled: quick_poll starts a quick run for it (5 at most, 3 runs per value), that run and its series task must change none of these fields (EMBED_MOVED1795, set by journal_change), a value the user undid never; then all conditions of the
  first embed (`embed_why_not(again=True)`). MAX_AGAIN = 2 a book, AGAIN_RUN = 5 a run. Journal: 'file_tags' / 'embed' with 'again' and 'changed' {field: [embedded, new]}. No backup copy, as F634. Failures count in embed_tries.json with the first embed's.
  Not covered: a wrong subtitle the file_tag_subtitle guard KEEPS in ABS (the book is embedded, so the guard does not clear it): ABS and file agree, nothing differs.
  Second review (same day), every point a refusal: (1) `listening1795`: an open ABS session of the book or progress of any user younger than 6 h, or ABS does not tell = wait (ABS truncates and rewrites the file in place; a waiting listener costs no counted
  run). The FIRST embed asks since F1851. (2) `on_cache1795(at)`: the file must be the one the last embed wrote (its time) - a file the chain put in since (Camelot, Helgoland, The Plains of Passage) is never embedded again; an open order in redownload.json waits.
  (3) `unwritable1795`: ABS leaves an EMPTY field out and its ffmpeg call (-map_metadata 1, then 0) keeps the file's old tag, measured with ABS 3.0.1: a removed series / genre / narrator would come BACK into ABS by the rescan ('The Harlequin Tea Set'). Never for those,
  for a series that only lost its number, and in mp3 for series and a removed subtitle. m4b: a removed subtitle is fine. (4) `pool_busy1795`: pool 78 % full or more, or in the last 12 h (cache/pool_full1795) = the emergency mover (80 %, every full hour) may run. Hours: 01:00 - 06:00
  (Monday 01:20 the backup stops ABS). (5) `swings1795`: a value written twice since the first embed. (6) All of it is asked again right before the write; afterwards length, size, number of files and values are compared (`bad_embed1795`): anything odd = no more repeats
  for the book, none in the run; so also after any failure. (7) `embed_book` (first embed too) never starts while '<name>.tmp<ext>' lies beside the file: after a broken-off copy that is the only WHOLE one - never delete it unseen.
- F1800-F1804 (2026-12-25, the whole library read; `series_proofs.plan1800`, journal source 'series_proofs1610', tests/test_f1800_series_names.py): the NAME of a series judged from all its volumes together; no request. The entry in series_proofs1610.json now also holds a name that is added:
  `guard()` puts it back when a source's list lacks it, `back()` takes it out before the proof is made again. `plan()` wins when both speak about one book.
  F1800 'Muirwood and Mirrowen' (a folder's name) -> 'Whispers from Mirrowen': Hardcover has the volumes (2+, more than half known) under ONE other name with our numbers, the publisher's text of two of them writes that name, nobody writes ours: no title, no text, no record of Audible, no name merged on purpose
  (series_aliases.json); every volume has this one series only. Audible's name is never replaced: some 60 series are called otherwise at Hardcover ('Nick Hayes' = 'Impossible Times', 'Space Marine Conquests: Warhammer 40,000' like 'Ciaphas Cain: Warhammer 40,000', 'The Rook Files' ...), the library follows Audible.
  F1801 a single novel: the series is the title WITH the subtitle ('Musashi: An Epic Novel of the Samurai Era' #1-7), Audible's record names no series; or it is the title alone beside the numbered series of the book, Audible gives it no number and its kept list holds this book alone ('I Had That Same Dream Again' #1 in
  'The Yoru Sumino Collection' #3). Stays: 'Jane Eyre' #1 and 'The War of the Worlds' #1 (volume 2 stands here), 'The Devils', 'Made Things' (more in Audible's list), 'Service Model', 'The Near Witch' (Hardcover numbers them).
  F1802 an unnumbered '... Universe' that only volumes of one series carry, all but one, and the last one's text names that world ('Esrahaddon': 'Riyria Universe'). 'The Cosmere' beside 'Secret Projects' or 'Elantris' is no such case (other books carry it).
  F1803 "Young God's Tournament" -> 'Young Gods Tournament': all volumes' titles and Hardcover's title without the apostrophe, Audible has no say. F1804 'Dark Screams' #1: Hardcover's full title '...: Volume One', the same words in the text, the folder 'Dark Screams/01' (ebook_fix837 had taken it off as a one-book series); 'by' kind 't:' = Hardcover's title: a lost match takes nothing away. The texts are read without the rating block, which may stand above them.
  Second review (each with a test): (1) what is settled stays settled: a new volume without a number, with another number at Hardcover, a second series or a title of its own took the proof away from ALL volumes and split the series
  ('Whispers from Mirrowen' 1-3, 'Muirwood and Mirrowen' 4); the entry now holds 'ren' {old: new name} (as F1782), and volumes of the same authors join while Hardcover still has the name. A new edition whose Audible record says the old name joins, too. (2) Another edition that had the right name already lost its series altogether.
  (3) Audible out: F1800 and F1803 need its silence proven - every audiobook of the series with a kept record, and no kept record of any book ('heard') with the name; without that 'Harry Potter (Narrated by Stephen Fry)' became 'Harry Potter', 'The Wolf Hall Trilogy' 'Thomas Cromwell'. (4) Another author's series of the same name is not renamed.
  (5) F1801: 'title: subtitle' only with a range as number (#1-7); '#1' is a first volume ('Hero Born: The Dragon Saga'). A second volume here or in Audible's list gives the series back ('undo'); a list that is not kept any more or a subtitle taken off changes nothing. (6) F1802 stays with a fourth volume and with another series of that world.
  (7) A book with an entry of plan() for its authors gets its name, too.
  Stock: 12 values of 9 works, all read, second run 0. 1,000 random parts of the library, partly without Hardcover's answers: at first 'First Law World' -> 'The First Law' (the reason for 'one series only'), then nothing else.
  Order: the library follows Audible (where Audible and Hardcover number a volume differently: 63 like Audible, 10 like Hardcover), 598 of 634 series of three and more stand in order of publication; a series with two orders at Audible keeps ONE of them throughout ('Ranger's Apprentice' and Jack Ryan chronological, Pern and Drenai published).
  Built and taken out again: 'The Goblin Emperor' as #1 of 'The Chronicles of Osreth' and the trilogy without numbers there: Hardcover and the folder say so, Audible counts the trilogy 1-3; the owner decides. No rule: Shannara (Chronological Order) #18 ff. (set by hand; sources differ: 21 or 22), numbers from Hardcover or Audible on story collections
  (Fight Club #0, Sun Eater #0, Realist Hero #21, Legends & Lattes #5), 'Pilgrim' #2 (both sources), 'Star Wars: The Last Jedi' 1-6 (F693: numbered lines stay), Dark Lord Trilogy #1, Very Short Introductions without a number at any source ('Physics' is 606 at the publisher), 'The Emperor's Soul' without 'The Cosmere'.
- F1840 - F1844 (2026-12-25, topic "year and publisher" of the full read; tests/test_f1840_years.py, tests/test_f1844_odd_publisher.py):
  F1840 (`year_imprint.only1840`, in `settle`): "first published" names one year, the copyright the same one alone, every source is two years or more later, Wikidata was asked and does not name the present year -> the page's year ('The Last Dog on Earth' 2019 -> 2017 as soon as it is asked, 'A Good
  Marriage' 2014 -> 2010 on both editions; Wikidata has the film of 2012). Wikidata names the same year for 102 of 110 such pages. Not one year apart ('Daughter of Fate' says 2025, on sale in 2026), not a translation older
  than every source ('Sphären der Macht' carries volume 2's page), not where the original's volume decides (F851: 'Rising of the Shield Hero 4' stays 2014).
  F1841 (`year_imprint.works1841`): three or more years 'first published', ten years apart = the stories of a collection, the page decides nothing. Our own mistake 'Hercule Poirot's Casebook' 1984 -> 1937 goes back to the year
  the rule had replaced and is held there (Hardcover's own 1923 is a story's).
  F1842 (`ebook_meta.omnibus_bounds1842`, source `year_omnibus1842`): an e-book's volume is not younger than the RECORDING of a collection that contains it (Audible's release of the proven product, same author, language, series,
  a range '1-5'). A later year becomes Hardcover's own when it has an edition of that year and is not later than the recording, else Wikidata's / Open Library's, else a later one is emptied; `recorded1404` then refuses
  every later year. 22 recorded collections, 52 volumes: only 'The Beginning After the End' 1, 3 and 4 move (2016, empty, empty). The year of a printed collection is no bound ('The Lord of the Rings' 1954 / 1955).
  F1844 (`main_fields.odd_houses1844`, source `publisher_series1844`, see the review below): an e-book's publisher that no other volume of its series has gives way to the series' house when the book's ISBN stands among that house's numbers and the
  audiobook is of the same house or the series has ten volumes. Of 106 such odd publishers 8 change ('Unmapped', 'War of Honor', 'Field of Dishonor', 'Sword Art Online 11', 'Mushoku Tensei 4', 'Dead Man's Walk', two of
  Weitze's), the rest are mostly real other editions. The audiobook without the ISBN would have spoiled three of them ('How to Be a Pirate', 'The Eye of Zoltar', 'Wundersmith') for one right.
  Second review (tests `test_review_*`): F1840 never judges the page of a translation (original1270 does, with its guard against the line of volume 1 on every page) and no page older than an earlier volume of its series; "first published in
  Asimov's / The New Yorker" is no book. F1841: with a lost state file the journal's old value was the wrong 1937 again: a year that is not on the page stays. F1842: an empty year is not this rule's ('New Heights': really January 2016; once volume 1 has 2016 the order of the series,
  F1270, takes Hardcover's 2017); the collection's own year counts when it is later than Audible's date; the bound never replaces that of the volume's own recording (`recorded1404` takes the earlier one); comics are left out; what was taken away does not come back
  before the pass has run or without source_state.json (`removed1842`, from the journal); a run for new books knows the bounds before its first book. F1844: an ISBN from the audiobook or from Hardcover proves nothing against a real house
  (F1164): it stays when it has other books here, or Hardcover another edition of the book in this language by it ('How to Be a Pirate' with an American number). 'Unmapped' (Seven Seas) is therefore F1780's.
  No rule (measured): the copyright line alone against an earlier or a later year (Alexander X, Drachenelfen 4, The Life of Chuck: nearly all of 35 books have the right, earlier year); a lone early Hardcover edition of a light
  novel; light novels without a Wikipedia list ("The World's Fastest Level Up", 'The Haunted Bookstore'); 'Perfect Blue' (Hardcover's 1991 stands alone, 27 years before its editions); single stories of King and Christie, whose
  sources all give the magazine's year.

- F1900 (2026-12-25) `abs_series.fill_folder_series` asks `series_proofs.guard` first: the guard in abs_update held 'Dangerous Damsels' back from 'The
  Ornithologist's Field Guide to Love' (settled: 'Love's Academic' #1), but the list in memory had it, so folder_number wrote the entry again in every
  run. Found by `sc/swing.sh`, which now also names values written again and again. tests/test_f1900_folder_series.py.
  Second review: the same in every step that writes a series. abs_series.py: `put_series1900` (tidy, duplicates, folder only, first_series1323, folder series, folder numbers, sub-series numbers) and the writes of apply_merges / franchise_books692 take what abs_update
  really wrote (its `written`, ctx['written'] = True in both tasks, so the e-books, too: their task has no ctx['mod'], the first version never asked there): every rule in abs_update counts, not only series_proofs, and a value a rule changed on the way is the one kept in memory.
  ebook_meta.py: `left1900` (series_proofs.guard with the arguments of the write) before give_series883, series_gap1161, series_number859, series_fixed860, series_web861, audible_series905, user_alias870, number880, first_series1323. It skips only a write of which nothing is left (None): an empty list takes a series off and is written; sub_series1161 takes a list in which a rule corrected ANOTHER series.
- F1850 (2026-12-25, ebook_content.py `words()`, WORDS = 1; tests/test_f1850_word_counts.py): the word count of F1632 ('nw') existed for 56 of 5,297 e-books, the others were 'right' before and are not read again. Now due as 'words', last of all: behind new,
  changed, 'again', 'years' and 'several', books with an audiobook of this volume first (`heard_first`), in PER_NIGHT (counted apart: night['w'], so a changed file keeps its place in the same night); by day only with EBOOK_TEXT_NOW. The verdict stays
  'right' whatever comes out: an odd length, or what the rules of today would say otherwise ('file holds 3 books', another title), is one line in the log and in reports/ebook_text_findings.txt ('size', "right, but"): no order, no review entry, no find for the
  brake. A book with a digest is counted from it without its file (and keeps the digest until then). Not delivered, damaged or cut off: 'wf' / 'ww', three tries a day apart, then never again.
  Second review: the one exception - the file itself (never the digest) is proven to be ANOTHER book by the rules of a new import ('wrong', not a collection that holds ours, too): the way of every find of the night (verdict, `finding`: 8 orders in 24 h, then only noted; summary). work_sig() has WORDS at its end: the night job looks once more.
  Measured: 5,241 without 'nw', 877 of them with a digest (0.04 s each), 4,364 to read (about 14 GB, 1.1 - 1.4 s a file: 3 nights at 1,500). The 870 digests gave two notes, both known omnibus recordings ('Elric of Melniboné', 'Stormbringer').
- F2220 / F2221 (2026-12-26, tests/test_f2220_text_length.py): the words of an e-book ('nw', F1850) against its unabridged audiobook, `ebook_content.Check.lengths()` behind `new()`. No file, no request. 4,889 pairs of the stock: middle 9,414 words an hour, 96 % within 7,667 - 11,724.
  F2220 a note only: below 60 % 'probably only a part of the book?', above 160 % 'more in the file than the audiobook?' (state 'len' / 'lk', reports/ebook_text_findings.txt, one log line). Every recording of the work (`Library.heard`: title or number; and the one of the folder) must say so; one that fits ends it. Compared are neither abridged nor dramatized
  recordings, comics, nor what Audible counts as several volumes ('Elric of Melniboné' = 1-3, 8). A recording in another folder is named as such: perhaps wrongly matched. Stock: 4 short (The Adventure of the Christmas Pudding, Savior, and not faults: Stormbringer, The Fall), 10 long.
  F2221 an ORDER ('part', the way of a wrong file: kind 'ebook_wrong_file', brake of 8 a day, three files, lock_all / 'ignore', withdrawn when it no longer holds) only with all of: the e-book's own entry AND the audiobook's say 'and other stories' (`RE_STORIES`), the e-book's description does not call it one story (`RE_ONE_STORY`:
  'Graveyard Shift' is such an entry), under half of the words, the audiobook of the same folder, its length is Audible's of its own ASIN, status ok. Stock: exactly one, the Christmas Pudding; the 7 other collections with an audiobook have 87 - 100 %. The length alone never orders: 'Stormbringer' (28 %) is right, the recording holds several novels.
  An order stays while the audiobook is away (being replaced); it goes when the length fits or the entry is renamed to the one story. 'part_tries' counts the files. An import run looks at new files only, each once ('lc').
  F2223 answered: ebook_length_answers.json {id of the e-book: {'nw': its words, 'why': text}}, written by hand: neither note nor order while the file has these words (2 %), F1632's note is silent, too; another text is a new question. An e-book whose description calls it one story beside a recording that is the collection
  ('Graveyard Shift') answers itself. tests/test_f2220_text_length.py
  Second review: a file read in part only ('cut') has no 'nw' (its few words would have been an order); the recording of the folder must have the e-book's title, too; a slip in the hand-written file is left out, a broken file counts as none (no order comes of it: the length alone never orders).
- F1851 (2026-12-25, embed_new.py, abs_ratings.embed_new_books, core.quick_poll; tests/test_f1851_first_embed_listener.py): the FIRST embed waits, too, while somebody listens (`listening1795`: open session, progress younger than 6 h) or ABS does not tell; asked by
  quick_poll before it starts a run (none started = none counted) and right before the write. No try in embed_tries.json. The book is noted in cache/embed_waits1851.json: the 24 h limit does not end it any more (`why_not(waits=)`), it is embedded when nobody has
  listened for 6 h, however late; all other conditions stay (review entries, ASIN, chapters, 3 tries). After the 24 h the file lies on the hard disks as a rule: that ONE book is written there (the user's wish: a book listened to for days must get its embed), but not
  01:00 - 06:00 and not with a nearly full pool (`late_why_not1851`). mark_embedded takes the note away. A book nobody listened to keeps the 24 h.
  Second review: the note stands twice (`load_waits1851`: also embed_waits1851.json beside cache/), a lost or damaged one would have cost the embed for good; an open session without a sign of life for 48 h does not count (ABS closes one after 36 h, once a night);
  the late write waits 12 h after a nearly full pool, too, and asks hour and pool again right before the write (the wait for a scan takes up to 15 minutes).
- F1852 (2026-12-25, 'The Plains of Passage': a new file with the marks '01' - '28' of 70 minutes each, F721 made 'Chapter 1' - 'Chapter 28' of them; the book has 45 chapters; `cut_names1852` in `chapter_names1251`, tests/test_f1852_file_cuts.py): at least 8 marks
  'Chapter 1..N' / 'Kapitel 1..N' of nearly equal length (all but the last within 10 % of the middle one, the last not longer) AND Audible's list (cache) with clearly another number of chapters (more than 2 and more than 10 %) = pieces of a file: 'Part N' / 'Teil N',
  as F1252. Names only, no time moves, the decisions (chapters_poor, decide, order for the chain) see the same; undo and your own lists as F1251. Second review: the list asked in this run counts, too (`AUD_COUNT1852`; a new import's is not in the cache yet: it was embedded as 'Chapter N'); back to 'Chapter N' when Audible's list has as many by now (`real_again1852`, another ASIN).
  Without Audible's list nothing: equal lengths alone are no proof - Audible itself sells 'Kill the Dead' (40 x 20 min),
  'Pompeii' (14 x 44), 'The Three Hostages' (7 x 119) so, and the 'Nova Terra' books have 50 - 69 real chapters within 13 - 18 %. Stock (4,902 audiobooks, 24.12. + journal): Plains of Passage, At All Costs (23, Audible 70), A Murderous Procession (10 / 15), Hawaii
  (206 / 931); 'Cloud Atlas' has the chapters from its text since. Audible's 4,888 lists: 0 changed. Not touched, no proof: Mortalis, The Demon Spirit, Flying Colours, The Commodore (no list at Audible).

- F1901 (2026-12-25) run setting `CREDIT_PAGES_NOW` = files (one full run started on purpose, e.g. over `pending_items.json`): the first pages of the
  e-book stock (co-authors F889 / F1190 / F1820, anthologies F1652, series pages) are read at any hour, up to so many files, for at most 30 minutes
  (`PAGES_SEC1901`), and not while ABS has got a new book. Without it 25 to 60 files a night. tests/test_f1901_pages_now.py.
  Review: the 30 minutes begin with co_pass889, the passes run even if they ran an hour ago, a file is fetched once (epub_file1901: record and pages), what was read is
  saved every minute, one odd file or an ABS that is away (`BAD1901` = 10 in a row) does not spoil the rest, the pages are held compressed. About 1 to 1.4 s a file (F1632, F1850): some 1,300 to 1,800 files in one start, the next start goes on.

- F1902 (2026-12-25) `ebook_meta.sub_series1161` (F1161, a missing volume of a series) translates Hardcover's number into our count. 'Ilse Witch' came as 'Shannara (Chronological Order)' #19; 'Jarka Ruus' is #22 there and
  #21 here, so it is #18. The proof are the volumes here right before and behind the number IN HARDCOVER'S COUNT (one more bundled question, at most 100 volumes, nearest first, answers kept): both sides must give the same difference.
  Known on one side only: another count needs an unbroken line of numbers to that volume. No volume known there: Hardcover's number as before, but not inside a longer hole. No answer = nothing written; a record Hardcover no longer has
  only says nothing. Nor two numbers for one work, nor different books with one core title ('Genghis: ...'). `clash` stays: without it (tried on the stock) 'The Harlequin Tea Set' became 'Hercule Poirot' #46.
  Tried by taking each held number away (2,553 with a kept answer of Hardcover): 1,578 come back right, 0 wrong (before F1902 1,582 and 5). tests/test_f1902_other_count.py.
- F2040 - F2041 (2026-12-25, same step, tests/test_f2040_row_of_volumes.py). 'Antrax' (Voyage of the Jerle Shannara #2) stayed without its number in 'Shannara (Chronological Order)': Hardcover has #19 there for 'Ilse Witch' AND 'Antrax', so F1902 `ours` cannot decide.
  F2040 `row2040`: the number from our own volumes. All volumes of the sub-series here have the SAME distance to their number in the umbrella series, the way from the nearest one to the new book is free, and behind the free numbers stands a volume of something else
  ('Ilse Witch' #18, 'Jarka Ruus' #21 -> 'Antrax' #19, 'Morgawr' #20). A volume here without its number in the umbrella must fit in, too: that keeps the rule from running the other way round ('Jarka Ruus' as #4 of the 'Voyage'). Whole numbers from 1; a prequel (#0) is no
  volume of the row ('First King of Shannara' #0 stands at #9, 'The Sword of Shannara' #1 at #11); a novella with a whole number in only one of the two series stops it. Second proof `sign2040`: Hardcover lists the book in the umbrella with our number, or with ours in the count of the
  volumes right before / behind; a number there that fits neither is a veto. Without a number there: volumes on both sides, or two and more in front and a gap that the volumes here fill exactly. One volume alone never is enough (tried on half-empty shelves: Discworld and Pern do not run in rows).
  Both proofs for one book with different numbers, or two editions with two numbers: nothing. All guards of F1161 hold (franchise, locks, your own series, taken off, box sets, both editions together). Journal source as before, `series_gap1161`.
  F2041: `clash` (Hardcover numbers one volume here otherwise) no longer drops the whole series; `ours` decides when volumes on BOTH sides are known, count the same way and stand there in our order. In Poirot they do not ('The Harlequin Tea Set' stays out).
  No request of its own: the volumes of such a series fill the empty places of the question for the new books, else only kept answers count. 'Shannara (Chronological Order)' was never in `clash` (Hardcover's kept main series is only called 'Shannara', a bracket makes it another one).
  Every held number taken away (4,507 cases): 1,327 -> 1,408 right in a full run, 1,608 -> 1,689 for a new book, 0 wrong.
  F2042 `sure2042` (second review): F1902 carries Hardcover's number over from the nearest volumes here; on a thin shelf that was wrong where Hardcover counts to and fro (Shannara: without 'Ilse Witch' here 'Antrax' got #18). Exactly one number missing there: as before.
  In a longer hole, or behind the last volume here: a book with a series of its own needs volumes of that series here, all at the same distance; one without: Hardcover counts no volume here otherwise; or the new books fill the whole hole one by one; #1 is #1. Else it waits, the hole gets smaller with each import.
  No answer of Hardcover for the new book is not 'not listed there': the row alone writes nothing then. A row counts only with a volume in the book's language (a translation in two parts).
  'filled' (no number at Hardcover) does not count when the volume behind the gap is #2 or later of another series: the missing one can be that one's #1.
  Tried again: 1,412 right in a full run, 1,692 for a new book, 0 wrong. 40 thinned shelves (30 - 93 % away), every book that is written looked at, not only the one taken away: 165 wrong ones before (115 times 'Antrax' #18), now 0; right 1,938 -> 1,844.
- F2043 (2026-12-26, tests/test_f2040_row_of_volumes.py) `ebook_meta.order2043`, in `sub_series1161`. The night after F2040 the umbrella was renamed to 'Shannara' (F818, order in brackets goes) and 'Antrax' got nothing: Hardcover has only 'Shannara (Chronological Order)' and
  '(Publication Order)', and `same_series859` takes no order for the bare name (rightly: which one is not in the name). The volumes here decide: one order in which three or more of them stand in our order and at least half have our very number, no second one that does, and no series
  with the bare name there. Then it is the series of F1161 / F1902 / F2040, and Hardcover's kept main series ('shannara' #19, the order cut off) no longer counts as `clash`. Volumes without a kept answer (of a series whose older name in series_aliases.json had an order) fill the free places of the question for the new books, no request more.
  Second review: a second order that no volume here speaks against (also with one or two volumes only) = none; the order is read again once the volumes' answers for a claim are there (another or none: nothing written); a new book that Hardcover lists in
  a series with the bare name, too: none; with an order found only ITS numbers count, never those of the bare name beside it.
  Other rules still refuse an order for a bare name. Files with older names: series_aliases.json has old -> new, series_proofs1610.json no 'now' name the library lacks, sibling_series.json holds Audible's names, series_index.json is written anew, series_members.json has no names.
- F1860 - F1866 (2026-12-25, set frisch9, 300 fresh books, every deviation read; tests/test_f186x_first_import.py). Of 105 deviations of the main fields 11 were errors, 5 missing values, 52 the test's (no kept answer, no pages of the e-books recorded), the others spelling or the library's own mistake.
  F1860 `first_proofs.folder_named1860` in `more_series` (new e-books, journal source 'first_series1323'): the file carries the numbering of the person who made it ('Dragonheart' 'Pern Pass 3' #4, 'Sailing to Sarantium' 'Kay Historical' #4, 'The Measure of the Magic' 'Shannara' #10).
  The folder of the import chain and Hardcover's short facts of this book name the same series AND number -> the book gets it; a series of the file nobody else here has goes, one that others have stays ('Realm of the Elderlings'). Another name at Hardcover ('Dragonriders of Pern') counts when it numbers four or more
  of the library's volumes like the library, and the library has the folder's name. Stock: folder and Hardcover agree on 3,486 books, all have that series, 3,479 the number; of 24 series of raw files nobody else had (2,311 books of the raw sets) none is in the library. '00 - ', a franchise, a held number, an omnibus, a finished book: no.
  Review: folder and Hardcover are NOT always two witnesses (for a missing volume the chain takes the number from Hardcover; for the e-book of an audiobook it is the audiobook's). Against Audible, same series name: 1,606 numbers equal, 61 not (reading orders); where they differ the folder has Audible's 36 times, then nothing happens.
  A series of the file goes only when Hardcover's list of this very book (`hc_lists1161`) has neither its name nor another series with its number: 'Harper Hall of Pern' #1 looks like 'Pern Pass 3'; no answer = it stays. ': ' and other signs a folder cannot have ('Star Wars - Thrawn Ascendancy'),
  the library's one spelling when another author wrote the others ("The Remembrance of Earth's Past"), no number in a series that has none here ('The Cosmere'). Leave-one-out over 2,165 e-books: 1,849 of 1,851 answers are the library's, the two others a capital and '0.1' for '0.1-0.5'.
  F1861 `first_volume1861` before F454: "Old Man's War: Book 1" -> "Old Man's War": Audible's title and the folder's are the series' name alone, two or more other volumes stand here, all with names of their own. 'Hell Mode' and "A Soldier's Life, Book 1" (volume 2 is called like that, too) keep the number; so do light novels and a series whose others are only 'Volume 2' (review).
  F1862 `RE_NTH1862`, F1863 `tagline1863`, both in `blurb993` (so in every place that judges a subtitle): 'The third novel in the classic ... series for kids' and two or more whole sentences ('Music is her life. 15 songs decide how long it lasts...'). Of 139,000 subtitles (stock, journal, Audible, Hardcover, raw values)
  some 80 and 13, all pitches or a bare label of the series; none in the stock. Not 'Real People. Real Stories.' (no verb), not what speaks to the reader ('Start Where You Are. Use What You Have.'); review: nor questions, nor sentences written like a title ('The Economy Is Rigged. It Can Be Fixed.'), nor 'the business cycle'.
  F1864 `polish736`: quotation marks (and the other forms of `title_rules743`) behind a label that is cut in the same step; before, the next full run took them off ('"The Spellmonger's Wedding" (The Spellmonger Series)'). Review, `title_rules743`: '"A" Is for "Alibi"' begins and ends with one as well - they stay.
  F1865 `early_entry898`: TWO advance entries against eight times as many (16+) in the very next year count like one ('The Fragile Threads of Power' 2022: 2, 2023: 17). Reverses F916's refusal of two entries (its test changed): 12 stock books have such a list, all 12 the later year, 8 of them by Wikidata and 2 by Open Library ('Coraline', 'Hell Bent', 'The Graveyard Book'); below sixteen Open Library speaks for the early year twice ('Malorie', 'The Illearth War'), so nothing there. The three books where the early year is right have one entry only.
  F1866 `RUN_YEAR1866` (journal_change): `journal_last` reads the journal once per run, so a year written in this very run had no source in `year_pair_pass877` and `early_entry898` (F898, F916, F1865) found the advance entry of a NEW book only in the next run over the library. The last write of the year in this run is kept beside it; only `ev898` asks for it.
  No rule: unnumbered wider series ('The Cosmere', 'Solar Cycle': F1482 does it with Hardcover's list, the bench has no answer); 'The Adventure of Christmas Pudding' (Audible's title without 'the', Hardcover counts #32 against our 33: found through the e-book, F875); 'Todd McCaffrey, Anne McCaffrey' on 'Dragonheart' (file names both,
  needs Hardcover's people); 'Natalie Maher, Thundamoo' (pen name pair, F1641 needs the pages); a sub-series label in the title's tail ('Shadow of Terra, Book 1').
- F1910 - F1918 (2026-12-25, 201 foreign books of the pool on the raw-import bench, read by hand; tests/test_f1910_foreign_books.py). No new journal sources, each rule sits in an existing step:
  F1910 `german1392`: a new audiobook without a language asks the German store when its title holds any German function word and no English one ('in', 'an' are both): 'Am Abend des Mordes', 'Eine Familie in Berlin - Paulas Liebe'. Stock: 0 of 4,755 English audiobooks would ask, 117 of 176 German ones.
  F1911 `FP.reader1911` behind F674 in the book step (source first_people1430): 'Håkan Nesser, Dietmar Bär', read by Dietmar Bär -> 'Håkan Nesser'. A verified Audible edition decides alone, as before (F666 A, F674); this is for the new books without one: Hardcover's record of
  this very title, matched and rated, names the folder's author and not the reader, Audible's list (when there is one) does not name him either, the folder's author is the first of them and does not read, the reader wrote nothing else in the library and reads two or more other books.
  Unproven = he stays. Never the first name ('Gary Sinise, Marcus Brotherton'), nobody the description joins with the author ('by A and B'). Checked because of 'The Angel of Rome' (Jess Walter with Edoardo Ballerini, who reads it): Audible and Hardcover both name him, the rule without a proof took him off.
  F1912 `FP.parent1912` in `hc_acceptable`: 'Magic Tides & Magic Claims' ('Kate Daniels: Wilmington Years' #1-2) is not 'Magic Strikes' ('Kate Daniels' #3): English book (or no language yet and no German title), only an alternative title fits, Hardcover counts the main series or a part of it and its number is none of ours.
  Review: a franchise (`umbrella_series692`) on either side proves nothing ('Allies' = 'Star Wars Legends' #0 there, 'The Rising Storm' = 'Star Wars: The High Republic' #7, both the right book), nor our own unnumbered entry of that series.
  F1913 `clean_series818`: 'The Immortal Dracula series', 'Zombie Road Book Series' -> 'Zombie Road'. Small 'series' needs two words in front; 'Book' goes only behind two words ('Big Book Series' -> 'Big Book' as before).
  Review: not behind a possessive or a word that makes one name with it (`RE_KIND1913`: '... Children's Book', 'Little Black Book', '100 Person Book'), nor when a volume is called that. 29,462 names old / new: 40 differ, read.
  F1914 '(Deutsch)' / '(English)': `lang_split_name723(own=)`: a new audiobook's own tag is no proof of a split ('Planetside (English)' -> 'Planetside'). E-books, `split_names1914` in `series_step732` (source ebook_series732): the file's 'Night Angel' #2 beside or without 'Night Angel (Deutsch)' ->
  'Night Angel (Deutsch)' #2 when an audiobook or two e-books of the author and language have the tagged name and nobody else of that language the bare one; a tag only this book has goes when its folder does not have it ('Otto der Große (Deutsch)' in 'Otto der Große/').
  F1915 `one_too_many1419(ratings)`: Hardcover's list of several authors proves nothing when nobody has rated the record ('Fireproof': the novelist Eric Wilson was removed beside the authors of the film).
  F1916 `RE_LABEL1916` in `title_rules743`: 'The Convoluted Universe: Book One' stays, what is left behind the series name is only a volume's label.
  F1917 `series_fix732` (source ebook_series732): 'Harmony (Castle)' -> 'Harmony', 'Princess (Sasson)' -> 'Princess': F1448 cut the bracket and the book's own entry brought it back as "the e-books' spelling". Two other e-books with that name still decide.
  F1918 `refused783(aud=)` in `pages1820` (source co_author889): 'Shadowed Souls' (Kerrie L. Hughes), 'My Own Words' (Mary Hartnett, Wendy W. Williams) stood in the file's kept pages (F1820) and were never written: role_credits.json holds editors and 'Contributor' too,
  and `barred` took them for illustrators. The pages now count for somebody with a role elsewhere when Audible names him plainly for this book or Hardcover's entry of it calls him author, editor or contributor; illustrator, translator, foreword, introduction still refuse
  (kept: 'tp' '...|hc' 1 stands, 2 refused, 3 Hardcover does not name him). Each name is judged for itself. `more1820` also reads 'edited by A and B' line by line. Of 5,285 e-books whose pages are read these two change.
  No rule: Hardcover's own wrong first year ('Queen Move' 2010, 'The Reapers Are the Angels' 2007); 'Maestra' (the raw's 2021 stays, Hardcover's 2016 waits for Wikidata); an author in brackets behind an AUDIOBOOK's series name (Audible's own).
- F2056 - F2059 (2026-12-26, e-books 'Morgawr': 'NOW IN A NEW UNABRIDGED AUDIO EDITION, READ BY RAPHAEL CORKHILL', 'Apollo 13': 'An all-new recording of the landmark #1 bestseller!'; tests/test_f2056_audio_lines.py). A text taken over from the audiobook kept lines that speak only of the recording.
  `strip_audio_notes2056` (abs_ratings.py, called for E-BOOKS alone; `audio_note2056`, `AUDIO_NOTE2056`): the walk of F2050 from both ends with these sentences as well: F2056 new / unabridged audio edition, 'A Macmillan Audio production', 'Penguin presents the audiobook edition of ...', F2057 reader and cast (names only: not 'Read by millions', 'Narrated by Death'), running time, prizes of the audio trade (Audie, Earphones),
  F2058 PDF, 'This audiobook includes ...', 'Audible Original', F2059 German ('Erstmals in vollständiger Lesung', '13 CDs, Laufzeit ...'). Also a bold line at the very end without a paragraph of its own, and capitals at the beginning whose bold print got lost. Audiobooks keep these lines.
  Called on the present text AND on every offer: `texts_pass940` (stock; journal 'desc_tidy940'), `text_from942`, `desc_choice755` (first import, Apple, Audible's text F829): the hand-over does not bring them back; before, one such word threw the whole text away or let it be replaced.
  Stays: a sentence inside the text, one that also tells of the book ('... on audio for the first time' behind a description of the stories, 'Narrated in two different voices, and with adventures spanning the globe ...'), 'Audiobook two of the Dark Imperium trilogy' (its place), 'This audiobook includes the novellas ...', a line that goes on.
  Second review (2026-12-26): a reader is always checked as a list of names (also behind 'Written by ...', 'presents the audiobook edition of ... by', 'This program is read by'), a reader whose surname stands in the text once more is somebody of the story ('Narrated by Huckleberry Finn'); a running time ends with its number; the bare
  'recording' / 'audio' only includes an interview, a PDF, music ...; an AudioFile quote has to speak of the narration, one that praises the story stays; an Audie beside a Hugo stays; '(<i>AudioFile </i>magazine)' with its blank is seen ('Sherlock Holmes: The Definitive Collection').
  Stock: 26 of the e-books (23 + 3) and Sherlock Holmes, all read; run twice = 0. The same lines stand at 217 audiobooks and stay there. Only advertising gone and no such line ('Hounded', list of the series): the function changes nothing.
- F2050 - F2055 (2026-12-25, import 'Rule of Wolves': the text began with 'The Grishaverse will be coming to Netflix soon with Shadow and Bone, an original series!'; tests/test_f2050_announcements.py). The old rule (`strip_promo_lead`, user 2026-11-17 'very carefully')
  knew few patterns, only the beginning and only Audible's text. Now `tidy940` calls it and the new `strip_promo_tail`, so every text of both kinds goes through (first import by `build_description`, stock by `texts_pass940`; locked texts and those set by hand stay out as before). No new journal source: 'desc_tidy940'.
  Only a WHOLE paragraph (or bold lead) at either end in which EVERY sentence is an announcement (`promo_par2050`), >= DESC_MIN_LEN characters left; what is left must not begin inside a sentence, an end must stop with a full stop; b / i / p balanced. Behind 'Read by X' or a signed quote (both stay) the beginning still counts.
  F2050 film / series (English, German). F2051 orders and other books ('Grab your copy today!', also as the last sentence of the last paragraph; 'And don't miss <another book>'), newsletter. F2052 'The fifth volume of the hit LitRPG series—with ... views on Royal Road—now available on Kindle ...'.
  F2053 `shout2053` bestseller lists, copies sold, book clubs, 'best book of the year': nothing but the list, one ordinary word outside ('..., a landmark biography of George Washington') and it stays. F2054 'Perfect for fans of A, B and C' alone. F2055 a preview of another book.
  `_STORY2050`: a sentence with such a word speaks of the book and stays ('The basis for the film starring Will Smith, I Am Legend is a classic of horror'). Decided against: praise quotes and taglines (user 2026-11-17), 'Read by ...', 'Includes an introduction by ...' / a bonus story / a song / 'This edition includes' (what the book contains),
  'Don't miss the start of this ... series about a young man ...', 'Book 7 of the hit series with 50 million views' (its place in the series), 'From the bestselling author of ... comes ...'. Checked against the first and last sentences of 158,079 foreign Audible texts (abs_corpus pool): 'For fans of A and B, a chilling account of ...', 'Now a Netflix film starring X, a haunting thriller set in Tokyo ...' (`film_note2050`) and text outside the bold print stay; two old patterns took a sentence too much ('With over 1.15 million copies sold, Peter Clines returns with ...', 'Over 70 million records sold').
  Review (2026-12-25), decision: a literary award with winner / nominee / shortlist (Audie, Hugo, Booker, Goodreads Choice ...) is information and STAYS (`RE_AWARD2053`, `award2053`), beside a bestseller note in the same line the whole line; announcements in lines of their own in front of it and behind it go. A film's prize (BAFTA, Oscar) goes with the film.
  Narrower: F2050 'the hit series ...' only behind 'the book that inspired' / 'for', 'watch / see ...' only with series, film, premiere, Netflix ...; F2051 'don't miss ...' only when a book, sequel, series is named; F2055 only an excerpt of another book named as one, never with its reader ('Inkheart') nor of a diary / letters. 'Der SPIEGEL-Bestseller' goes.
  Stock: 285 of 10,232 texts (172 + 13 audiobooks, 85 + 15 e-books), all read twice; run twice = 0. 67 'The fifth volume of the hit ... series': the number stands in the series field of 66, the text of 'Altered Mashup' (3) was wrong ('second').
- F2130 - F2134 (2026-12-26, authors: a further one missing, one who is none, accents; tests/test_f2130_authors.py). One new journal source: `no_author2132`.
  F2130 `first_credits.alone2130` in `co_authors889` (source co_author889): 'World of Warcraft: Beyond the Dark Portal' stood with Christie Golden alone. Hardcover credits Aaron Rosenberg and her, the file's record names HIM alone, the folder her;
  F889 waited for the title page, and that is a picture ("not there" = 0). A file whose ONLY author is the one Hardcover credits beside ours is the second witness: an illustrator or translator stands in such a record beside the author, never instead
  of him. Only with the record's title = the book's, the folder's author among ours, no wrong text (F1000), and all bars of F889 (roles, removed, locks). NOT: Hardcover AND a file that names both (103 rows of the stock, all but one illustrators,
  translators, publishers or web names).
  F2131 `first_credits.joined2131` (same place, new books only): Hardcover credits both and the book's own text joins them by their full names ('Daniel Goleman and Richard Davidson', 'Altered Traits'). F1480 wanted another book of his here. Not behind
  'translated / introduced / read by', 'fans of', 'stories ... by' ('Flight or Fright': King and Joe Hill are two of its writers). Stock: 94 texts join two of Hardcover's authors, all have both.
  F2132 `first_credits.no_author2132` (book step of the audiobooks, any book, never in a manual run): what F783 / F1640 do for the e-books. (a) Hardcover credits him here with nothing but pictures / translation / foreword; (b) the book's text says so
  (deed1640), not in a comic / picture / children's book. Review: a part (c), 'the second name on a light novel whom Hardcover does not know', is CUT: a second writer and the real name beside a pen name (both stay, user) look the same, and no title of the stock needed it.
  Kept off afterwards: `_AUTHORS_OFF917` holds ('F2132', name) from the journal, `coauthor_again917` lets only Hardcover's credit as author bring him back (not his own Audible page); `removed889` and guard867 know the source.
  Never the folder's author, a comic's artist, an editor. HARDCOVER'S SILENCE ALONE IS NO PROOF: the first try took everybody our second run had added and Hardcover does not know, and besides Samwise Didier ('World of Warcraft: Traveler') that were
  Ola Rosling + Anna Rosling Rönnlund ('Factfulness'), Michael Bhaskar ('The Coming Wave'), Ralph Leighton (Feynman) and J. Richard Gott (Hardcover: 'J. Richard Gott III') - four real ones out of five. So Didier needed a hand [since F2340: a pass over the stock with Wikidata as the second witness] (no source of the tool
  says what he did; Open Library lists him as author, too).
  F2134 `abs_series.accents2134`: spellings of a READER that differ ONLY by accents - the one with them wins against a majority without them ('Kay Elúvian' on the publisher's page, 'Kay Eluvian' 58 times on others: `graphic_audio.spelled` took it off).
  Also in `narrator_canonical`, `spellings790` / `apply_spellings790`; the authors had it (`find_author_fixes`).
  Review: not from one source over the whole library. Audible writes the English reader Sean Barrett (12 books here) 'Seán' on 9 pages and 'Seån' on 2 of 79: the form with accents needs a quarter of the plain one's books (Graphic Audio: a tenth of
  the publisher's pages, 12 of 70 for Kay Elúvian) and two books against two or more. Nothing swings: the map keeps a spelling still in use, and it no longer rewrites a drama's reader (that library has its own step and is not in the map). Broken text ('Ã©') has no accent; another letter, stop or word is not its matter.
  Test tool: `sc/rueckfall.py` passes 'size' / 'mtimeMs' of the files since 2026-12-26 02:52; dry runs before that were blind for every rule that reads the file's kept record (ebook_opf871).
  No rule: 'The Magic Thief 2' (Caparo: Hardcover without a role, children's book), 'A Trial of Souls' (Jonathan Anderson), 'Madness of the Fallen'.
- F2080 - F2090 (2026-12-26, round 3 of the foreign books: 202 books read, the KINDS of errors counted, built for kinds of three or more authors only and proved on 101 other books and the raw forms of the 5,212 e-books; tests/test_f2080_new_books.py). No new journal sources:
  F2080 `coauthor_late2080` (co-author step): a book added since 2026-12-13 (`SINCE2080`, F665 live) gets F665's look at an added co-author in EVERY run, not only the first ('Samwise Didier' refused 23:07, added 23:13). Nothing is stored, 'addedAt' decides; without a cross-checked Hardcover answer with roles the name waits ('not_found' as in a first run). Older books: F917.
    Review: Hardcover is asked in the same step (`ask2080_`) when Audible names a co-author for such a book - the two sources are seldom due in the same run, a real second author would have waited for ever.
  F2081 `first_proofs.more_series` (source first_series1323): a new e-book without ANY series gets the folder's series and number when Hardcover's entry of this very book has both and the folder's author is one of the book's. One witness alone gives none; umbrellas and omnibuses none.
  F2082 `real_series2082`: "a single novel is no series" (F732) no longer takes 'Orion Colony' #1 when folder number 1 and Hardcover's series agree. First run: the step waits for Hardcover's answer (`_STAGE2082`) and is asked again right after it; a later run without the entry or without Hardcover takes nothing away.
    Review: more_series turns a series taken from the folder ("A - B") into Hardcover's "A: B" (new e-books, no other book here has the first form).
    Review: a search that got no answer (`_HCF760['failed']`, not only Hardcover switched off) is no 'nothing found'; the state keeps 'sw', the book is due again and judged like in a first run - no home-made series stands for ever.
  F2083 `pipes2083` (ebook_fields733): 'Series | Book 8 | Legacy' - the piece that is the folder's title to the letter, else the only one that fits it; a piece of only a series' name and number is a label ('Antvance into the Unknown | Chrysalis #6' in '06 - Chrysalis 6'). F2084 `half2084`: a title of only a series' name and the folder's number, half numbers and the folder's series too ('The Stormlight Archive Vol. 3.2'); never when the folder's title says no more or the series' volumes are called so (F1320).
  F2085 `cut2085` / `hc_sub1411(told=)` (ebook_hc725): the words our rules cut off the file's title in this run count as a second witness for Hardcover's subtitle in fiction too ("The Shadow Sister: Star's Story"). Nothing is taken from the file alone.
  F2086 free: '2, Dramatized Adaptation, Part 1' is F2028. '(gekürzt)' / '[Dramatized]' in a series NAME stays on purpose (F179: an edition).
  F2088 `brand2088` (own_titles852, e-books; takes the place of F2087): the full name of the book's OWN series in front of the title goes for the franchises too (`_FRANCH810` was left alone): 'World of Warcraft: War Crimes', "... Vol'jin: Shadows of the Horde". Proof: three or more volumes here without it, or Hardcover's title is the rest; the rest is a title by F574. Stay: Star Wars, 'Dune', 'Eragon', a title that is a series' name ('World of Warcraft: Traveler').
  F2190 `abs_series.brand2190` (2026-12-26, tests/test_f2190_names.py): the same for AUDIOBOOKS, as the last proof of `own_title810` (book step for Audible's title and for the title standing there, own_titles852), so Audible's long title is cut to the short one before it is compared: no swing.
  Only what is left there: a rest of one part is F574's, a rest Hardcover names F2010's ('Jaina Proudmoore: Tides of War'). New: Hardcover has the long title, too ("World of Warcraft: Vol'jin: Shadows of the Horde"), and three or more other volumes do without the name. Not F2088 as it is: a franchise's name only (`_FRANCH810`; other series:
  F656 splits title and subtitle, 'Mission: Impossible to Resist' is a title), exactly two parts, not a series of its own ('World of Warcraft: Traveler: ...'), no non-fiction library ('The Romanovs: The Final Chapter', F1398). Review: a short title standing here stays short whatever the count says. Audiobook stock (4,952, of them 113 with their series' name before a colon): one change, the case.
  F2089 `whole_title2089`: "The Conqueror's Shadow (2 of 2)": '(n of m)' goes from an e-book's title when the file's own title (fields_step733, before the search) or Hardcover's book (hc_step) is called so without it; not a half volume ('2.1 - '), not beside a sister part, 'Part n of m' only on the file's word. Finished books with such a title and without Hardcover are due once more (state 'p89').
  F2090 (review): '<own series>: X' is no match for Hardcover's '<own series>: Y' ('World of Warcraft: The Shattering' had text, ISBN and year of '... Folk & Fairy Tales of Azeroth'). Merged into F2110 (`ebook_meta.brand2110`, asked in `_hc_checks759`, so the F759 overrides and the stock check ask it, too; an edition with our title is a witness for it).
  Not built (one or two authors, or one witness only): home-made series of a file without a second witness, folder series without Hardcover, illustrators without a role at Hardcover, reading orders under another name (F2026).
- F2010, F2011 (2026-12-25, two World of Warcraft audiobooks of the evening; tests/test_f2010_brand_in_title.py). No new journal sources (own_title810, own_title852, label_sub810):
  F2010 `hc_prefix2010`, called by `own_title810` when it found nothing itself (new audiobook: Audible's title and the end of the step; the pass over the stock `own_titles852`, both kinds): 'World of Warcraft: Arthas - Rise of the Lich King' -> 'Arthas: Rise of the Lich King', 'Warcraft: The Last Guardian' -> 'The Last Guardian'.
  Why nothing acted: `own_title810` knows only a dash in front, F574 (`own_prefix_title574`) refuses a rest with a dash and any name that is not the series' full one, the colon rule of `own_titles852` is for e-books and not for franchises. Now the words in front of the colon are the series' name (rest of two parts) or the end of it,
  AND Hardcover's title of the matched book (`HC_CACHE` 't') is the rest alone, or the rest is the title that stands here already (Audible's does not come back). Hardcover alone is no proof: 'Khan: Empire of Silver' (Conqueror), 'The Royal Ranger: The Red Fox Clan', "Waylander II: ..." stay.
  Review: when Hardcover itself has the long title, the short one of the file is no proof.
  Never: Star Wars, 'Dune', 'Eragon', one word left ('Durotan'), numbers, labels, kinds of book, a sentence behind the dash ('Die Queen: Elizabeth II. - Als ...'). Stock 10,230 books: no hit but the two; 240,632 kept Audible titles: 30 could be cut if Hardcover says so.
  F2011 `imprint_sub2011`: 'World of Warcraft: Blizzard Legends' (Blizzard Entertainment) is no subtitle: the own series and a line of the publisher, a word of his name and words like Legends / Classics / Library, nothing else. Not written by any source (`abs_update`), taken off by label_sub810 and own_titles852. In all kept answers only these two.
- F2020 - F2031 (2026-12-25, 190 harder foreign books on the raw-import bench - deep volumes, two counts, omnibus, split and dramatized, novellas, light novels, translations, folder and tag that contradict each other - and the six findings of round 1's control set; tests/test_f2020_harder_books.py). No new journal sources, each rule sits in an existing step:
  F2020 `label_tail2020` (abs_series), called by `own_title810` and at the end of `_fields_all733`: "Harry Potter and the Sorcerer's Stone, Book 1" with #1, 'Rebel Heir: Book One' ('Rush' #1), 'Threshing Day – Flammengeküsst (Flammengeküsst-Reihe)', '... (Die Ritus Trilogie)'. The number goes only with a proof that the rest is the whole
  title: Hardcover's title of the matched book, or '<First> <Last> and the ...'. Without it 'Girl out of Time: Book 1' and 'Tagebücher 1920-1922, Band 1' were cut (tried on 218,894 kept titles of Audible). 'Changes: The Dresden Files, Book 12' is left to the rules that know the whole label. Stock 10,230 books: no hit.
  F2021 `german1392`: 'die' / 'der' / 'den' behind a preposition is the German article ('Reise in die Finsternis'; 'Live and Let Die' is not). F2025 `FP.any_language2025`: a title without any function word ('Drachenhaut') and a narrator to compare: the German store is asked when the English ones have nothing.
  F2022 `volume_name2022` in `series_fix732`: 'Evermore Academy: Winter' in '01 - ' is a volume with a name of its own, no single novel; a subtitle ('Queen of Faces: A Novel') is none.
  F2023 `series_fix732`: ' [German Edition]' behind an e-book's series name goes; before, the square bracket made the whole entry junk ('Die Drachenbrut-Trilogie' lost its series).
  F2024 `FP.file_roles2024` in F678: the file says 'Maria Meinert — Translator', the German store lists her without the role: no author. Editors stay.
  F2026 `FP.library_count2026` (before Audible's series are compared): 'Dragongirl' is 'Pern' #21 like the 23 others here, not 'Dragonriders of Pern (New Series)' #22: Audible's own list of the series 'Pern Novels [publication order]' gives three or more volumes here exactly the library's numbers and at most one in ten
  another, AND the names are the same but for case, article, bracket, 'Series', 'A ... Novel' (`same_name2026`). Equal numbers of the first volumes alone prove nothing (second review, a control set): 'Riftwar Saga' (4 books) has the numbers 1-4 of 'Riftwar Cycle [Publication Order]', 'Daughter of the Empire' became
  'Riftwar Saga' #5 and 'Mistress of the Empire' lost 'The Empire Trilogy' #3. Of Audible's other series only another count goes: the library's name in its name and two volumes here in its list without it. Only a new book, only when its series is none of the library's yet (books whose first run is not over do not count: `done2026`); lists: the kept ones, else 2 requests a series.
  Leave-one-out over the stock: 410 answers, 409 the library's ('Hannibal Rising' has a number of our own); by the numbers alone it were 447.
  F2032 `kind_clash2032` (abs_series): one name ends in 'Saga', the other in 'Cycle' / 'Zyklus' = two series: 'Riftwar Cycle [Chronological Order]' was merged into 'Riftwar Saga' (`merge_check`; your own decision wins), mapped to it (`canonical_series`, `_audio_match732`, the e-books' spelling, the per-book step) and gave it
  Hardcover's number (`same_counting915` in F1161). NOT 'Trilogy' (tried, the dry run showed it): 'The Bloodsworn Trilogy' = 'The Bloodsworn Saga', 'Inheritance Trilogy' in files of Paolini's 'The Inheritance Cycle' (F858). No merge in the whole journal joined a Saga and a Cycle.
  `umbrella_count2032` (e-books, `_audio_match732`): a name that is only a part of the library's longer one is the bigger world when it names a reading order or its number lies behind the next volume here: 'Valdemar (Publication order)' #16 is no 'Heralds of Valdemar' (a trilogy) #16.
  F2027 `narr_list_fix` (j): 'Jurgen Fritsche' -> 'Jürgen Fritsche' (the same recording; the folded names are equal, so nothing saw it), only a reader of no other book here.
  F2028 `seq_fmt653`, `split_series_name`: 'Lightbringer Saga #1, Dramatized Adaptation, Part 1' became #- and a SECOND series 'Dramatized Adaptation, Part 1'; now #1, as 'Book 1, Part 1'.
  F2029 '13. Der Fluch der Küstentrophy' #13 -> without the number (not #1: '1. Mose').
  F2030 `FP.label_series2030` in `_fields_all733`: the file's own title ('Ella 14 - ...', '(Star-Crossed Book 6.5)', '..., Vol. 7') and the folder name the same series and number, the series field another one or none. Has to be judged in the step that cuts the title. A series another e-book has stays beside it; a series one of our steps wrote or took is not judged again.
  Second review (tried on 240,631 title / subtitle pairs of Audible, tests test_review_*): F2020 the number goes on Hardcover's / the file's word only for volume 1 ('Lord of the White Hell: Book Two', 'Girl out of Time: Book 3', 'Tagebücher 1920-1922, Band 4': all volumes have the
  same words in front); 'Mistborn (Mistborn Trilogy)' is the omnibus. F2029 never a date or an ordinal ('24. Dezember - ...' #24 of an advent calendar became 'Dezember - ...', '2. Buch Mose', '2. Chance ...'); #1 only in front of an article ('1. Eine Leiche zu viel').
  F2028 all orders of the words ('1, Part 2, Dramatized Adaptation', '5 - Part 2, ...', 'Book 2 [Dramatized Adaptation] Part 2'); 'Volume 1, Part 1' of an e-book, too (`series_fix732`; 'Volume One' in the title is a label like 'Volume 1', no single novel); '4, Part 1' alone stays no number. F2027 a letter, not a curly apostrophe ("Eoin O’Brien"). F2024 who stands there without the role, too, stays. F2025 only with a real narrator
  (`real_narr2025`). F2030 not 'Book 1-3'. F2026 the journal keeps the series as they stood in ABS (undo).
  F2031 `folder_named1860`: 'Nightlord Series' of the folder, Hardcover's 'Nightlord' -> 'Nightlord'.
  No rule: 'Rebel Heir: Book One' when Hardcover's record is refused (it has no volume number), so nothing proves the title; only the folder against the file's home-made series ('Mizuno Universe' #8) and no answer of Hardcover: nothing proves which is right; co-authors the file does not name ('Silver Spines': Hardcover alone is no proof, F1901 reads the pages); an artificial typo in the author without an ASIN ('Tim Tigners').
- F1930 - F1931 (2026-12-25, tests/test_f1930_scans.py; 'Ilse Witch' got the scan of a worn library copy from Open Library, while its audiobook has the same print cover clean, 1400 px, between two bars). All 66 e-book covers from Open Library looked at: 11 photos / scans of worn copies (17 %), 1 blurred; of 100 others Hardcover 3 of 55 (all 500 px), Apple 0 of 34, Kindle 0 of 11. Google is no source of the tool.
  F1930 `slant1930` -> PHOTO (shape 's', SHAPES 2, RULES 8, RULES_AUDIO -4: e-books only): the ground or the block of pages beside the cover with a straight border at an angle (3 px of 500 and more). 5,076 covers: 5 hits, all real. It finds only 5 of 34 known photos and scans. Tried and left out: brightness (a dull scan has the
  values of a dark design: 'The Sixth Realm, Part 2' 135, 'Uncle Tungsten' 147, 137 good covers below 160), a library's bar code (one example, stripes and rows of letters score higher; the reader does not read its number), smaller angles (torn and painted frames: Richard Osman, 'The Hallmarked Man'). So F1182: 15 more fingerprints.
  F1931 `front1931`: the print cover cut out of an audiobook's picture between two bars (F896 / F1699; `bars1699` gives the width of the bar). 66 of 4,931 audiobooks, every cut looked at. `twin_front1931` judges it like any offer (gate, title readable): all 10 that name the reader or 'Unabridged' are refused. Used
  (a) for a listed cover after Kindle, Apple, Hardcover, Amazon and BEFORE Open Library (`more_covers1697(front=)`; in place of a PHOTO it may be as small as the present one), (b) in cover_step742 for no cover, a placeholder, a photo, the blurred artwork, or the SAME design 1.3 times as high under 900 px; another edition never changes a right cover,
  (c) in `portrait_from_square750` instead of bars in front of their own blurred copy. No request outside. LOOKS1564 3: listed covers searched in vain are due once more (portions of F1563, brake F922 as before). Nothing better found: the photo stays and is searched after 1, 7, 30, 90 days. Stock (offline): 6 covers get a better one ('Catching Fire' not, see the review), 16 more are on the list.
  Review of F1930 / F1931 (2026-12-25): the slant has to show at the same side in 500, 600 and 700 px (whole pixels are counted: the painted frame of 'The Dutch House' was a scan in 20 of 56 sizes). `rest1931`: what is left of a bar at a cut goes, too (shadow of 'Ruin' and 'Valour' 35 - 45 px, a line on "Queen's Shadow", 'Sharp Ends' and
  'Tanequil'); a border it cannot place = no front. `real1931` / `sharper1931`: size is no sharpness ('Catching Fire': 2400 px blown up from 500, like the present cover): down to which height a picture can be made smaller and larger again without a visible loss, both brought to ONE height first; the front must show 1.25 times as much
  (in place of a cover that is only small, and against a small picture of the other sources; else Open Library is asked). A front must not be squatter than the cover it replaces, nor of another language. cover_step742: a real but small cover you chose in the web UI or took back by undoing ours stays, asked again after 7, 30, 90 days
  (before, the next run set the same one again). The new list and SHAPES let every cover be looked at once more, the audiobooks too (60 ms each and the request; 25 s a run by day, up to 300 s between 02:00 and 05:00); that look writes only cover_text.json and new entries of the list.
- F1950 - F1961 (2026-12-25, user: good metadata for the manga library, also for volumes added later) `manga_meta.py`, setting `MANGA_LIBRARY_IDS` (empty by default: the quick mode starts the first run within minutes once a library is named), journal source 'manga1950', state `manga_meta.json` (per series what the sources said, per volume what we wrote); tests/test_f195x_manga.py.
  F1950 a step of its own in the full run (before the author task) and in the quick run (F1959: the web UI starts one when a volume is not in the state). The other libraries' rules, lists and state never see a manga; `ebook_meta.items` notes none of them as a new book.
  F1951 name and number come from the folder ('Berserk v25 (148)', 'Vol. 96'); ABS had 'Attack on Titan v17' as #19 and two Demon Slayer #17. Folder and title with two numbers: left alone. Titles are '<series>, Vol. 07' (ABS sorts titles letter by letter), as many digits as the series HAS volumes, not as many as are held (`digits1951`: One Piece three from the start; never fewer than before; 60 to 99 known volumes and no answer from Wikipedia yet: no title in this run). Volume 0 has the shop's own title ('Jujutsu Kaisen 0').
  Left alone (`special1951`, folder / title / file / series name): omnibus, 3-in-1, box set, deluxe, colour, light novel, 'v01-03', chapters. The folder's name counts, the ABS series only fills in when the folder has none ('Tokyo Ghoul re v01' is no Tokyo Ghoul).
  F1952 Apple Books, one search per series: the English name (the same, or the ONLY one that goes on behind ours and has all our volumes), author, text, cover, rating. Other languages out by the ISBN in the cover's address (978-2, 978-3), without one by the text. Apple's light novels are out (genre), and two series of one name with different texts are none. A longer name is refused when AniList knows a manga of the author under the short one ('Overlord' / 'Overlord: The Undead King Oh!'). Authors: only who draws or writes at AniList, one the shop forgot stays ('Death Note'). Checked with 10 series that are not held.
  F1953 Wikipedia's list: year = the Japanese book, volume title (what stands in brackets is the Japanese title), ISBN of the English print edition; headings of novels and spin-offs out; two rows for one number, a year out of line, an ISBN twice = nothing. Article: publisher ('Dragon Ball Z' has none: F1956 by the ISBNs).
  F1954 the shop's text without age notes, sales figures, praise, series advertising; a text that stands at two volumes is the series' (Jujutsu Kaisen 10, 12, 14: empty). F1955 rating 'Apple Books (n):' from 20 votes on; a rating of the whole series is never put on a volume.
  F1956 genres from AniList in our names plus 'Manga'. F1957 cover: taken when it is another picture or a quarter larger, one look per address; an undone one stays undone (within 32 of 256 bits: the French Tokyo Ghoul 12 lies 38 away). F1958 the author task lists the manga libraries, too; `author_sources.works_of` gives it the Wikidata entry of the series (a volume has none; only for an author without books in the other libraries: a namesake there keeps his own biography): biographies for all 7 authors, a free photo for one.
  F1960 each source is asked again after 30 days (a held volume was missing: 7, no answer: 1 hour); no answer is never 'not found'; what was said is filled up, not exchanged (vandalism), only the rating moves. F1961 the first values of a volume are no mass change (F922), later ones are; a field that no longer says what we wrote is yours, and so is one that was filled after our first look (`o` in the state). State file lost: `recall1961` takes what we wrote from the journal, no volume is new again. A series that fails does not stop the others.
  Tried and not used: Jikan (away), Google Books (quota 0 without a key), MangaUpdates (series only), MangaDex (covers mostly Japanese), Wikidata (nothing per volume), Open Library (publisher in a dozen spellings).
- **The library Graphic Audio (F1970 - F1986, 2026-12-25, user: 'good metadata, by the tool, for new books too'):** own module `graphic_audio.py`, setting GRAPHIC_AUDIO_LIBRARY_IDS; its ids are never in LIBRARY_IDS / EBOOK_LIBRARY_IDS, so no rule, list or statistic of the four others sees it; the step only READS them.
  F1970 `run`: after all other steps of a full run but the author task (F2124) (`graphic_step1970`), journal source `graphic_audio1970` (undo as usual, in `brake.EVERY_RUN`; the first look at a book counts like an import). State graphic_audio1970.json: kept answers and per book the last values written.
  F1971 `find`: title AND author AND length. Measured on 74 productions: the publisher (sitemap.xml + product pages, robots.txt allows them; never an address with '?') has cast, both years and text of 72, Audible 63 (never GraphicAudio's Mistborn and Stormlight), Audnexus copies the ASIN in ABS, wrong for 6; Google Books refused (429), Open Library knows no production, Wikidata only the firm. Audible's year was wrong for 21 (date of an upload), the publisher's authors for 13 (illustrator).
  F1972 parts: a file of all parts = sum of the lengths, cast of all parts, ratings weighted by their number, no ASIN / ISBN; one part = its own product, ', Part 1 of 2', the book's series number. F1973 title as in the other libraries, 'Dramatized Adaptation' in the subtitle, before it ANY edition the publisher names ('Tenth Anniversary Edition, Dramatized Adaptation': two productions of Warbreaker): an empty subtitle would be filled again from the file's tag by the next ABS scan.
  F1974 cast: the publisher's order, 12 names, then 'Full Cast'; one spelling per person (`spelled`); the second author is dropped when Wikidata knows only an artist of that name. ABS has no field for the director.
  F1975 both years with proof in the state ('years'); `shown` is the ONE place that chooses, YEAR_SHOWN follows AUDIOBOOK_YEAR (F1990), else 'audio'. NEVER `audio_year.offer` for these books: that module works on LIBRARY_IDS only, an entry there would be an orphan. A book year from the (C) line alone ('sure': False) is noted but never written ((C) 2012 of 'Dark Nocturne' is the translation). (P) counts for Audible only when two or more years older than its date. A translation: the original's year from Wikipedia's 'List of ... novels' (Vampire Hunter D 1983, not 2005).
  F1976 `text`: no advertising, no links of the shop. F1977 cover: replaced when missing, not square, under 800 px or another picture; a large one stays when the shop's says '1 of 2', unless the book carried another recording's number.
  F1978 ASIN / ISBN / publisher of the ordinary edition go (5 Super Powereds, The Lost Metal). F1979 yours and locked values stay (`mine`); an outage notes nothing; not GraphicAudio (`other`: Full-Cast Editions, Audible Originals, BBC, Hörspiel) = only missing values, year and rating of the very product. F1980 quick mode `GRAPHIC_ONLY`: a new import at once, the same books again (a source was away) after 10, 20, 40 min ... 6 h; a quick run of the other libraries takes only the new books here, a GRAPHIC_ONLY run never touches the self-check of the others (NB.finish).
  F1981 hundreds of new books (780 announced): the ASINs of a wave in one question per 50 (`ahead`), a checked ASIN of the production needs no search, 300 books per full and 100 per quick run, the state saved every 25, only the publisher's own products kept. Without proof a book is looked at again after 2 days.
  New books, tried with the importer's folders (`Author/Series/NN - Title [Dramatized Adaptation] {Full Cast}`, tags without use, right / no / the ordinary reading's ASIN): 240 of 240 matched, among them 45 productions nobody here has. Without proof all stays as imported ('Full Cast' as reader).
  Not solved: Marvel / DC (the publisher's site and Audible no longer have them; Open Library knows some productions, without cast and length).
  Review: F1982 `people`: 'X as Narrator and Spurr Morgan' is a second ROLE, no reader; 'Gabriel Rayner' = 'Rayner Gabriel' when that order is 10 times as frequent. F1983 no guess: a part whose page is gone never gets the page of another part; two productions within the rounded hours and nothing in the file tells them apart = no match; without an author never by rounded hours; 'Full Cast' on both sides is no shared reader; another house's product needs the author, too.
  F1984 a lost state file or a killed run: the last values and cover come back from the change journal, so nothing of yours is overwritten and the brake counts the book. A cover is looked at once per production; one you chose or undid stays; OVERRIDES 'ignore' counts. F1985 the ordinary edition is away for a while: its title, series and genres are kept in the state. F1986 the rating lines of Goodreads / Hardcover stay; not GraphicAudio: own genres and subtitle stay.
  F2195 `row_name` (2026-12-26, tests/test_f2190_names.py): one series name for the volumes of one publisher's series by one author. 'Child of a Mad God' was 'A Tale of the Coven' #1 (publisher), 'Reckoning of Fallen Gods' 'The Coven' #2 (the e-book here). A volume without an ordinary edition takes the name the others have from theirs, with
  the publisher's number for it. A vote counts only for a series in which the ordinary edition has the publisher's number ('The Mistborn Saga' #5, not 'Era 2' #2); most volumes win, a tie only for the publisher's own name. No vote: the publisher's name as before. `row` in the state keeps a name once taken (edition being replaced, volume deleted); a new volume without a vote takes its sisters' `row`.
  Second review: no vote at all when an edition here is numbered otherwise only ('Era 2' #1 = the publisher's #4) or also stands in the publisher's own series without that number (then the numbered ones are part series); a name other than the one taken must stand for a day (`turn`, TURN2195), so a passing fault in one edition does not drag the row.
  F2196 `rows_follow`: after the books of a run, for the whole state: volumes read earlier in the run, or not looked at by a quick run, follow at once. Only over this step's own value (`changes`: yours, locks, 'ignore' stay). A volume with an ordinary edition keeps that one's series. Stock (109 books): one change, the case.
  F2200 - F2204, F2207 (2026-12-26, tests/test_f2200_raw_imports.py): raw imports, right in the first run. 'The Hidden Queen (2 of 2)' kept the file's series 'Nightfall Saga 2' (no number), because Audible's series was only taken when ABS had none and the publisher's label was gone.
  F2200 `series_of`: with a proven production the file's series counts for nothing: publisher's label, else the series Audible gives the product a number in ('1.6, Dramatized Adaptation' = 1.6; a range or parts that disagree = none; an umbrella without a number, 'The Cosmere', is none; review: nor one that is neither the folder's series nor has the folder's number). Yours and locks stay. `series_kept`: rows (F2195) read the same choice. F2201 `glued`: no source has a series, the file says 'Nightfall Saga 2' and the folder 'The Nightfall Saga/02 - ': the folder's name and number. A folder alone gives nothing.
  F2202 `nobody`: a publisher, 'Full Cast', 'Various', 'Unknown' is no author ('DRUDEN' by 'Graphic Audio LLC.': 'no production of this title'); the importer's top folder is a witness, in front when it is among the raw authors, when they are more than three (a cast) or all readers. The page's or Audible's author still has to agree. F2203 `small`: a title in capitals takes the form of Audible, folder or ABS ('Druden'); with none of them it stays.
  F2204 `work`: the ordinary edition is also found by Audible's / the folder's number ('Alcatraz Versus The Scrivener's Bones' = 'The Scrivener's Bones' #2 here; was the second run). F2207 without an ASIN: `candidates` takes series and number of the folder (`place`); one part of a set whose page is gone counts with title, part, author and Audible's length of that part.
  F2222 `shelf` (tests/test_f2222_row_of_the_library.py): F2195 asked only volumes that are in this library. 'Shadow's Son' alone was 'Shadow Saga' #1, the e-books of 2 and 3 here are 'Shadow'. The publisher's catalogue names the other volumes of its series; the ordinary editions of them in the other libraries (same author, same title, the publisher's
  number) vote like sister volumes, with the same vetoes; only English ones (review: a translation may have the same title and another series name). So the first volume is right at once, in any order. Stock: no other name changes.
  number) vote like sister volumes, with the same vetoes. So the first volume is right at once, in any order. Stock: no other name changes.
  F2250 `chapters` (tests/test_f2250_graphic_chapters.py): Audible's chapters of the proven production (`audible_chapters` + `match_chapters`), in the book's first run and once for the stock. Only when the file has no chapters, one, or marks more than 3 h apart on average AND Audible has at least three real ones (credits, preview do not count) and twice as
  many as the file. The production must be ONE product at Audible, its ASIN the book's own or none there. ABS only, never the file; journal graphic_audio1970, so undo works and is respected. Kept: lock_chapters / lock_all, 'ignore', chapters somebody else wrote. Once per file (`ch` in the state: `size` = file our list belongs to): removed or changed by you stays. A
  replaced file gets its own times (ABS keeps the old ones). No answer is asked for again after 2 days, an answer after REFRESH_DAYS. The loose rule of match_chapters (within 60 s, 'as listed') does NOT count here: it relies on the night check, which never sees this library ('The Desert Prince', -35 s: 21 marks would be 28 s late).
  Stock 2026-12-26: 6 of 134 (The Armored Saint, The Queen of Crows, The Killing Light, Shadow's Son / Lure / Master: file = Audible's list without brand intro and outro, to 0.7 s). Checked on the audio: 26 of the 32 inner marks have a pause within 2 s, the other 6 no measurable pause near them (music). Not: Storm and Steel (-477 s), Desert Prince, Pale Fallen Angel
  3+4, Brayan's Gold, The Great Bazaar (one chapter at Audible). No rule for books without an ASIN: Audible sells Mistborn 2, 3, 5 nowhere (ISBN-10 of all parts in six stores), the old Warbreaker (1 file of 3 parts) is 26 min shorter than Audible's three parts. Pauses alone: the regular hour-long pattern is right for 41 of 44 marks on known books and finds nothing in 3 of 8: not sure enough.
  F2260 - F2263 (tests/test_f2260_graphic_covers_check_pauses.py). F2260 a failed cover download (picture not loaded, ABS did not take it) is noted in the state (`cr`: n, ts, replace, cover) and tried again in every run of this step; the web UI starts a quick run after the waits of the audiobooks (`_cover_retry_due`: 10 min to 8 h). Brakes as there:
  a replacement ends after 8 tries, a day without a run, another cover of yours or an undo; a book without any cover goes on once a day. Held by the brake, or a picture that is no good (small, not square; `judge` = False) = no retry.
  F2261 `new_books`: Graphic Audio ('g') and Manga ('m') have figures of their own on the overview page and per week; 'week' / 'last' (the percentage in the log) stay the four libraries. Never on the review list. Books that were there when the figure began (`from`) are stock. The first result is that of the first run of the library's own step, also of a quick one
  (graphic_audio1970 / manga1950 in BOOK_STEPS); a manga volume counts when the sources know it.
  F2262 `chapters`: refused only for its length (F2250) = the pauses of the file, once per file, at night only (`audio_window_open`, also in a run started by hand by day), at most 10 files a run, not in a test run, only with the proof of `chapter_audio.decide` (never a list 'as listed'). By day the book is marked `wait`. Stock: Storm and Steel gets 17 chapters
  (14 of 16 starts on pauses, chance 3e-38; Audible itself names the 7th 'Chapter 9'); The Desert Prince stays without.
  F2263 `open2263`: graphic_open.json = productions without proof and those more than 5 min too short, for the reports; an entry goes by itself (proven, full file, book gone, whole text read by the chain); one log line when one comes or goes. NO order to the chain: 'without proof' says nothing about the file, too short ones it finds and orders by itself
  (Dawnshard), and its repair step knows only the two reading libraries (an order from here is answered 'skipped'). Stock: Dawnshard, DRUDEN.
  F2264 `RULES2264`: an entry without proof keeps the version of the matching rules (`rules`); an older or missing one = looked at once in the next full run, not only after OPEN_DAYS ('DRUDEN' waited for the version made for it). Proven books are not asked again. RAISE IT with every change that makes `find` prove more.
  Manga has this already (`manga_meta.VER`, per source).
  Review of F2250-F2262: (F2250) marks at places where the file has none are yours; a replaced file for which nothing fits gets its own marks (`file_marks`, `own` = stopgap until Audible's fit) instead of the old file's times, also when the state is lost or the new file has no proof.
  (F2260) another picture under the same path (`pic`) or another path = yours for good; a lock ends the tries. (F2261) new_books.json keeps 'g' / 'm' under `side` (`packed`): a version before F2261 threw away every week with a kind it did not know and counted them as audiobooks; own limit MAX_SIDE.
  (F2262) a file that cannot be read is tried three nights; the tests never ask the clock.
  tests/test_f1970_graphic_audio.py
- F2205 / F2206 (2026-12-26, tests/test_f2200_raw_imports.py): numbers of a series that only the file names. 'World of Warcraft': 'Illidan' #12, 'The Last Guardian' #5, 'Lord of the Clans' #9 from the files, 'War of the Scaleborn' #19 (right), the others mostly none. Audible names the series without any number; Hardcover counts it. No rule for this series: general ones.
  F2205 `ebook_meta.raw_numbers2205` (in `number_pass859`, audiobooks only; the e-book follows by the twin step): a number goes when Audible names the very series without a number AND Hardcover has another number of it - which then has to come in the same write (review: a clash or doubt = the file's stays) -, or counts the book in a series whose name is a part of this one's ('WarCraft'; review: not 'Witches' for 'Discworld'); the folder does not name it and no step of ours wrote it (`number_ours2205`, journal). A silent source is no 'no'. Yours, locks stay. Journal: raw_number2205; in brake.EVERY_RUN. Stock (4,139 audiobooks in a series): these three.
  F2206 `counted2206`: F859 fills nothing in a series most of whose volumes have no number ('a collection without an order'). That guard is lifted when Hardcover alone numbers three quarters of the volumes or more, each number once, and the series is the only one of three quarters; a number here that says otherwise (`clash`) blocks as before. Review: no number above twice the volumes here (a franchise's catalogue, 'Star Trek' #87); F2205 only takes whole numbers from 1 (0 and halves are a place chosen between the volumes: 'The Hunger Games' #0, #0.5). Stock: only 'World of Warcraft' (11 of 13 audiobooks); 'Riyria Universe' (5 of 8) stays. 'Lord of the Clans' and 'The Last Guardian' are Hardcover's 'WarCraft' #2 and #3 and stay without a number.
- F2150 - F2152 (2026-12-26, tests/test_f2150_folder_number_gone.py): a series number the tool read from the folder's name goes when the folder is renamed. 'Butter Cookies and Demon Claws' got #33 of 'The Demon Cycle' from '33 - ...' (folder_number); the chain renamed the folder, ABS lost the number, `ebook_moved803` wrote it back. Journal: folder_number_gone.
  F2150 `ebook_meta.folder_gone2150`, asked by `abs_series.folder_numbers_gone2150` in both library tasks, right before `fill_folder_numbers` (a folder with ANOTHER number gives the new one by the ordinary rules there). Whole numbers only; the number nowhere in the folder's name ('Book 33', '33. Title' still name it); the item asked from ABS once more: missing, invalid, no path or no answer = nothing. Yours, locked, 'ignore' stay.
  Second review: silence is no 'no'. `known2150`: Hardcover must have answered for THIS book in the present format (old entries have neither title nor place, a new import has none); an audiobook with an ASIN needs Audible's series in the stored comparison; an item ABS changed in the last 30 minutes waits (the chain renaming); the folder above counts, too;
  more than GONE_MAX2150 (5) in a run = none (the brake starts at 40, only 15 books of the stock can be touched at all). In brake.EVERY_RUN: only says that the step finds its books again by itself after a release, it is braked like any other. Both editions renamed: neither is a witness for the other.
  F2151 `origin2150`: the journal says who gave the number. `ebook_moved803`, `ebook_fix837`, 'reapply:' and a new spelling / merge of the series only carry it on; every other writer is its origin and keeps it.
  F2152 witnesses, whatever they call the series: Hardcover (facts, kept answer), the stored comparison (Audible, Hardcover), title / subtitle, a kept list of volumes, the other edition - but not an e-book that copied the number from this audiobook (`ebook_twin725`). Hardcover's facts not loaded = nothing is decided.
  Graphic Audio needs no rule of its own: it takes the series of the ordinary edition in every run (F1970), so a number that came from there goes in the next full run. Stock 2026-12-26: 15 books with a folder_number write, 1 affected (the case).
- F2070 - F2074 (2026-12-25, tests/test_f2070_early_year.py): Hardcover's early year from a few editions ('book_year' turned five right years back as soon as the hand-set protection was gone). Every threshold counted on the 5,396 Hardcover records of the stock against Wikidata's years, Open Library and the copyright pages. Never for a light novel or a translation; a German edition only when it is known that nobody translated it. Journal: year_hc_ed840.
  F2070 `first_kinds.main_edition2070` (year_source.decide, without a Wikidata year, behind F1595): Open Library names a later year that three editions or more have, half of all and twice as many as everything before it ('The Tyrant Baru Cormorant' 2015 twice, 2020 five times). 85 books: Wikidata names the later year in 61, another in 3, Hardcover's in none. Open Library silent on the finished book: 'unclear840', the year stays.
  Review: the early edition may be the author's own ('Road Brothers' 2015, the publisher's 2017). `no_witness2070`: from 2005 on, one to three years apart, an edition of the early year exists, neither a recording nor the copyright page is later: 'unclear840'. A copyright page of Hardcover's year stops F2070 and F2071 (`eds840` brings it as 'pg' to every step, for audiobook and e-book alike). Translator not known (library step, twin step): 'unclear840', only the book's own step moves the year up.
  F2071 `next_year2071` (same place): F828 knew ONE stray edition; two or more give way to the very next year with 15 or more and ten times as many ('Second Foundation' 1952 twice, 1953 58 times). Not against Open Library. The bar stays high: with 8 and five times 'The Sword of Kaigen' (2018 by the author herself) would get the publisher's 2019.
  F2072 `page_year2072` (year690, behind decide): the copyright page of the e-book beside the audiobook, up to three years after Hardcover's year. No edition has Hardcover's year, one has the page's, and the page names copyright and first edition ('The Book of Humans' 2018, not 2016); or the recording came out in the page's year, two years or more later, and Hardcover's year has one or two entries, fewer than follow ('Our Mathematical Universe' 2014, not 2012). One year apart proves nothing.
  `ebook_meta.page_years2072` keeps the pages for the audiobooks (page_years2072.json, renewed by imprint_pass1107): the book step runs before the e-books and has no listing of them. Before the first e-book run with this rule the file is missing and F2072 is silent.
  F2073 `before_series2073` (year690): Hardcover's year lies before the year of the volume in front, one or two editions are all it has, and the recording's year stands there: the present year STAYS ('unclear840'), nothing is written - it is no proof of the later year either ('Trust' 2015; 'Faith', the next volume, has © 2014 and keeps 2014). Only strictly before: two volumes in one year are ordinary.
  F2074 `fits_field2074` / `ManualFields`: a value in manual_fields.json that cannot be its field's (a name letter by letter: 's, i, m, o, n, , v, a, n, c, e'; a year, ISBN, ASIN of another shape) protects nothing, wherever the file is read; one line in the log names it, the next save of the file leaves it out and keeps it in manual_fields_dropped2074.json. A date, two ISBNs, another hyphen fit. An empty value may be meant and still protects.
  F2033 (audio_year.py, 2026-12-26): a recording older than the printed book ('Doctor Aphra' 2020 / 2021, 'Tempest Runner', 'Tempest Breaker') is shown with its own year when Hardcover knows two or more editions of that year (`first` in year_both.json, renewed in collect, kept while Hardcover's answer is away). 'Der Augensammler' (Audible 2009, no edition before 2010) keeps the guard 'before'.
  Second review (`first2033`): Hardcover's editions hold the audiobooks, too, so a slip of the shop can stand there twice: the recording's year needs no fewer editions than the book year. `fh` = the record it was read from: a match for the rating only, a record proven wrong (hc_wrong849) or
  another one without years takes `first` back. `first` / `fh` stand in the journal ('both'), so a rebuilt store keeps them.
- F2240 - F2249 (control set 5 and plan point P5.4, 2026-12-26; tests/test_f2240_folder_title_and_weekly.py; new journal source `series_title2240`).
  F2240 `ebook_meta.series_title2240` (in `hc_step`): the e-book's title is only the name of its series ('Black Veil University'), the folder has a number and another title ('01 - Knight Ascending'): when Hardcover has NO sure book of the raw title, the folder's title is asked;
  is that Hardcover's book of this author, it is written and the match goes on with it (the series is then no "single novel" any more). A first volume really called like its series is found by the first question and stays. Audiobooks had F2210 ff. / the Audible title for this.
  F2241 `tail_code2241`: 'Silent Night tpt-5.5' - 2 to 5 small letters and THIS volume's number behind the title, the folder has the title without them. F733 did whole numbers only.
  F2242 `abs_series.RE_REMARK2242` (strip_series_format, clean_series818, series_fix732 in place of F2023): '(abridged)', '(gekürzt)', '(Various)', '(... Edition)' behind a series name are no part of it. This ENDS F179 ('(Abridged)' stays), which had been left open for a decision; '(Full-Cast Editions)',
  '(Narrated by ...)', '(Deutsch)', '(Web)', '[Dramatized]', authors in brackets and reading orders stay (they tell two series apart). Stock on 2026-12-26: no name with such a remark.
  F2246 `first_run.praise2246` (in `genre_tail`): ': Ein historischer Cosy Krimi mit typisch britischem Humor', ': Ein packender Psychothriller voller Wendungen' go from an e-book's title (29 titles of 16 authors at Audible, all right; none in the stock). 'Ein Roman über / um ...', 'für Kinder',
  'mit August Strindberg', 'Ein LitRPG-Roman' stay. F2247 `RE_PRINT2247` (`hc_subtitle_fill666`): 'An Authoritative Text, Backgrounds and Sources, Criticism', 'Text and Criticism', 'Essential Modern Classics', 'Annotated' are the edition's line, no subtitle ('Gilgamesh: A New English Version' is one). F2246 keeps a series and its number in brackets behind the praise ('... voller Twists (Die Frau des Arztes 3)').
  F2249 `author_pitch2249` (`new_book_subtitle`): 'addictive billionaire romance from the bestselling author of ...' left half an advert; it goes whole when the part in front of the author's credit holds a word of praise and a kind word. 'A Novel of Pagan Terror from the Author of ...' keeps its first part.
  F2248 `abs_series.one_row2248` (Audible's list of series, first thing): 'Women's Murder Club BookShots' #11 beside 'Women's Murder Club' #11 is one series, the plain name stays; also twice the same name after F2242. `plain_name2248`: a NEW book whose folder or tag already says 'BookShots' #11 gets the plain name when Audible lists its number there (journal source audible_meta).
  F2243 `hand_only2243` / `hand_given2243` (year690): a year protected ONLY by a 'manual' journal line is asked about all the same; do our sources give the same year, it is noted in hand_years2243.json and year690 treats the book like any other from then on. Another or no answer: protected as before,
  nothing written. `user_year666` itself stays True, so the older Hardcover steps (which once had these years wrong) never touch them; a lost hand_years2243.json only brings the protection back. Locks, manual_fields.json and a year you changed in ABS are never freed.
  Review: no proof is an answer that holds only because the year stands there (decide() without it says something else; F2073 'the present one stays'); and the 'manual' line must be the last year line of the book, else you put it back in ABS.
  F2244 weekly_check.run (end of ebook_meta.run_task, full runs, at most every 7 days; WEEKLY_CHECK=false = off): weekly_values.json = the main fields of all books older than 3 days; weekly_check.json = the last 8 comparisons. A series renamed as a whole counts as one change in the text. The order of a book's
  series is no value (listing and book page differ). It reads the journal, writes nothing to ABS and asks nobody. Fewer than half of the books listed = not compared.
  F2245 weekly_check.backup / restore: STORES = what our rules found out and cannot ask again in one run. A NEW proof file belongs into STORES. proof_backup/proofs_<date>.zip, the last 3; none is deleted while a file is damaged or less than half as big as a week ago.
  To build a proof file anew on purpose: write `{}` into it - a missing file comes back from the copy.
  Review: year_both.json is in the zip but never comes back from it (HEALS: its own .copy and the journal are newer). A damaged zip, a full disk or one file that cannot be written costs only itself; the damaged file is moved away only when the new one stands; rights are kept; a file cut off is looked at 3 times, 2 s apart (the import chain writes spoken_narrators.json).
- F2210 - F2219 (control set 4 and 200 fresh foreign books, 2026-12-26; tests/test_f2210_series_word_and_rows.py, no new sources). F2210 `ebook_meta.series_word2210`: a series that adds 'Saga' / 'Trilogy' / 'Series' ... to the title and has a number (its own or the folder's) is no
  "single novel" ('Sturmland' in 'Die Sturmland-Saga' #1); the stock never lost one that way. A plain 'X Series' / 'X Reihe' needs a second sign (another volume here, Hardcover counts two and more, or the description speaks of the first volume of a series; the shop's 'X Series, Book 1' in the subtitle is the same entry once more): 150 of 277 such rows at Audible have one book. F2211 `abs_ratings.volumes2211` (field 'sn' of hardcover_cache.json = Hardcover's count of the main volumes, written by note849 and the ordinary answer): a series called like its
  first volume stays when Hardcover has the book there with that number and counts three main volumes and more ('Freakonomics'); used by series_cleanup (F315, source audible_meta) and real_series2082 (ebook_series732). F2212 `first_proofs.sole_short2212`: the title search takes a
  main title under eight letters ('Trump') when one book alone among the hits by our author begins with it. With two and more authors here the hits that name them all count first (`both_people2212`), and then the subtitle needs no word of the text behind it (F972). F2213 `ebook_meta.house_row2213`: a publisher's row without a number is no series of an e-book ('DuMont True Tales'), not when the folder has a series. F2214 in `hc_year767` (first years from 2005 on only; older books wait for Wikidata, so no 1911 is lost): a year of
  Hardcover's that none of its editions carries is no proof (light novels: the original's year; `split2214`: one half of a translated volume, 'Die Furcht des Weisen 2' #2.2). Co-authors: a name Hardcover lists without a role still needs a second proof - of 153 such names missing in the stock nearly all are pen names, narrators, illustrators or translators.
  F2215 (`volume_name2022`, ebook_series732): '<series> - <own name>' and '<series>: Season One' name a volume, too, and the folder's number may be 0; a kind of book behind the sign ('Ayla - Historischer Roman') does not. F2216 `RE_KIND2216` (`tail1320`): a mere kind of book cut from a title
  ('Historischer Roman') never becomes the subtitle. F2217 `RE_PLACE2217`: '. Ein Föhr-Krimi', ' - Ein schottischer Cosy Crime', ' / Psychothriller' go from an e-book's title; a NEW audiobook's '. Ein Föhr-Krimi' goes to the empty subtitle like the line behind a colon (F647). 'Ein Roman über ...', 'Ein Fall für ...' stay.
  F2218 `light2218`: '(Light Novel)' in the middle of an e-book's title ('X (Light Novel) Vol. 4' -> 'X, Vol. 4').
  F2219 `other_name2219` / `alone2219` (in `sub_series1161`, source series_gap1161): an e-book in two rows with the SAME number ('The Nikolai Lantsov Duology' #1 of the file, 'King of Scars Duology' #1 beside volume 2) loses the name no other book here carries, when Hardcover's list of the book names the other row and neither the
  lone name nor any third row with that number. Different numbers, franchises, 'X' and 'X: Y', a name the audiobook has, no kept answer: nothing. In the stock 79 books stand in two rows with one number, every one with other volumes in both.
- F2160 - F2173 (2026-12-26, round 4 of the foreign books: control set 3 read, then 200 fresh ones without made faults, every one in the FORM of a real raw import; proved on 100 others and the raw forms of the 5,212 e-books; tests/test_f2160_names_and_labels.py). No new journal sources:
  F2160 `bound2160` (in `clean_series818`): 'Series' / 'Novel' / 'Mystery' stays when it belongs to the name ('Star Trek: The Original Series', 'A Game of Thrones: The Graphic Novel', 'A Witch on the Rocks Cozy Mystery'). Over 29,433 series names 78 were cut wrongly; 'Animus Series' and 'A Hercule Poirot Mystery' still lose the word. Saga / Trilogy / Cycle / Chronicles were never cut.
  F2161 `bare2161` (`first_proofs`, source first_series1323): 'Haunted Guesthouse' and 'A Haunted Guesthouse Mystery' are one series; the folder's name is not added beside the book's own. F2167: '(Light Novel)' in folder and Hardcover is no reason to refuse the series.
  F2162 `label_rest2162` (`title_rules743`, ebook_fields733): the file's title = the folder's title + only the series' name / volume word / the folder's number, or a bare 'Series' / 'Reihe' ('A Dubious Peace #7 Destiny's Crucible'). 'The Cardsmith, Book 1' stays (F2020), light novels stay. F2163: 'The The Gray Knight'.
  F2164 `series_fix732` (ebook_series732): 'Daughter of the Lioness, The' -> the folder's form or 'The X'. F2173 there: 'The Michael Vey' -> 'Michael Vey' when the folder has no article and neither the audiobooks nor another e-book of the author has one; never the other way round.
  F2165 `edition_end2165` (`title_rules755`): a bare 'Unabridged' / 'Ungekürzt' at the end of a title or subtitle of four and more words. F2166 `nonperson_credit`: the brand in front of the own series' name ('Warrior Cats' of 'Warrior Cats - Vision von Schatten') is no author; only without a page of his own at Audible and when somebody else remains.
  F2168 `slogan2168`: Audible's subtitle of a new NOVEL made of two and more short sentences ('Traue niemandem. Opfere alles.') is the line of the cover, not taken; Audible's categories decide (in non-fiction it is the subtitle, no category = kept). `sub_junk640`: only kinds of books in a row ('Roman, Abenteuer', 'Skandinavische Spannung').
  F2169 `series_front2169`: the series' name in front without a sign ('Drachenelfen Himmel in Flammen', 'Honor Harrington 04 Field of Dishonor'); only when the rest is the folder's title to the word and a number the folder's own.
  F2170 (`fields_step733`): 'Stirling, S.M.' as the only fault of a book was never repaired (the listing shows two names). F2171: a series made from '(Volume 1)' in the title was taken off again in the same run.
  F2172 `label_series2172` (ebook_fields733): 'Im Bann der Hexe - Darkest Reign, Band 1' when neither file nor folder has a series: title and series, as F644 does with Audible's subtitle. A bare number behind the name proves nothing.
  Review (raw titles of 5,359 files through the whole title step: 234 more right, 1 worse): F2169 not with half a bracket ('The Godling Chronicles (Shadow of the Gods, Book #3)'); F2160 cuts 'Tangled Web Series', 'Warriors: A Vision of Shadows Series' again; F2166's brand rule needs another
  credit WITH a page at Audible and leaves a writer of this library alone ('Karl May - ...'); F2168 is asked in F565, too (a later run took the line when the other volumes have subtitles).
  Not built: Audible's second series that the library does not have (the check 'ABS already has series' stays: 'Daylight' = John Puller only; 'Fool's Errand' has both as Realm of the Elderlings is here), a series only Hardcover names, advert lines in Audible's titles (three in the whole pool).
- F2110 - F2113 (2026-12-26, tests/test_f2110_brand_match.py): the e-book 'World of Warcraft: The Shattering' got rating, text, year and ISBN of 'World of Warcraft: Folk & Fairy Tales of Azeroth'. Cause: the part in front of the colon stood among the titles a hit is compared with
  (`ebook_meta.hc_step`), F659 gave a hit with exactly this main title 0.90, the second search asked for 'World of Warcraft Christie Golden' only, and `hc_same_book` compares the same short titles again.
  F2110 `first_proofs.other_book2110`: the head is a brand (the book's own series or a long part of its name, a series of the same library, the franchise list, or a head that three hits of one answer by our author carry in front of different names; two are often one book with two subtitles, 'The Five Love Languages') and what stands behind it is another name -> refused, whatever
  the score. Also a hit called by the brand alone (not for volume 1 of its series: 'Legion', 'Eragon'), and our title without the brand ('The Shattering') against '<own series>: <other name>' (English only). Only names count: numbers, 'A LitRPG Adventure', 'The Graphic Novel', 'A Brief History' prove nothing.
  Not when Hardcover lists our title for the book ('at' in hardcover_cache.json remembers it: the full record has no alternative titles), at the same number of the same series, against a title in the original language of a translation, with your own link. Asked in `hc_other849` (search, ASIN / ISBN, kept match), `bad849` (twin, shelves),
  `hc_same_book` and once over the stock in `sibling_pass849`. Measured on 10,191 kept matches with their titles of today and all earlier ones: only this one falls.
  F2111 `rest2111` / `main_rest2111`: the search asks for the name behind the brand instead of the brand (beside it for a first volume), and 'The Shattering: Prelude to Cataclysm' is the book ('Arthas' alone needs Hardcover's series, too). No request more than before, except for first volumes nobody found.
  F2112 the same hole elsewhere: Goodreads (`gr_page_matches`, result list, second search), Open Library (`ol_parse`, `ol_pick734`), Wikidata's labels (`title_variants`), `asin_plausibility` and `certainty_score` (`heads_score2112`), the edition behind an ISBN or cover (`edition_title_fits767`). Not affected: the Audible search
  (`search_match_score` never compares the shortened title), Apple Books (`same_tail768`, `same_work853`). The kept answers of Wikidata / Open Library are not asked again.
  F2113 what the wrong match wrote goes by F849 (`reset849`: rating line, year, ISBN, genres back to what the journal says stood there); for its text the wrong book is read once, when it is dropped. Then the search runs again in the same run.
  Second review (F2110, `may_be_title2110`, `titled2110`): when the head may be the title itself (first volume of the series of that name; one word out of the series' name that is no series: 'Nemesis: ...' in 'Project Nemesis'; the library's volume is called like its series)
  and both rests may be taglines, it is not clear: a match that stands (`kept=True`: cache, ASIN / ISBN, stock pass) stays with its rating, a new one by the words of a title is not taken. Another number of Hardcover's in the same series is clear. Taglines ('How to ...', 'An Easy & Proven Way ...', 'A Kaiju Tale', 'Tales by ...') are no names.
  The stock pass drops nothing on the kept title alone: Hardcover's record of today decides; without an answer the match stays until the next run; more than 20 (1 %) at once = a fault of the rule or of the listing, none dropped, a warning in the log.
  The title shelf (`shelf762('t')`) asks its titles sorted: they come out of a set, so the kept answer (F855) was not found again in the next process (a request too many per unmatched e-book, and two dry runs of one program differed: 'Reborn to Master the Blade, Vol. 9', 'From a Certain Point of View: Return of the Jedi').
  Merge of round 3 (pkg212): order for one e-book: '(n of m)' off the title (F2089, its search is the one that counts, not asked twice) -> name behind the brand (F2111) -> match (F2110 with F2090 in one place, `_hc_checks759`) -> the brand off the title at the end of the run (F2088); F2110 judges 'The Shattering' without the brand the same way.
  A kept match is no longer thrown out of the cache when a list of Hardcover's did not answer (`hc_step`, `_HCF760['failed']`).
- F2230 - F2234 (2026-12-26, tests/test_f2230_forms_and_plays.py):
  Author texts and '&amp;': no fault. ABS cleans every text of an author as HTML when it is saved AND when it is read (`htmlSanitizer.sanitize`): '&' always comes back as '&amp;', '&quot;' never does, and its page shows the text as HTML, so the reader sees '&'. Sending '&' again changes nothing; `_norm` (one
  unescape) already takes both for one text in `write_author`, `revise`, `taken`, abs_undo. Doubly escaped codes: none in 10,344 books. Do not build a clean-up for it: it would write the same texts in every run.
  F2230 `abs_series.unseen2230` (in `tidy940`, `clean_bio`): soft hyphens, U+2060, U+FEFF and zero-width spaces go; U+200B between two letters stays (it could stand for a space), U+200C / U+200D stay (scripts, emoji). Stock: 25 descriptions with soft hyphens and 32 with others through `texts_pass940`, Myke Cole's biography through `revise`
  (only a text that is still ours). `_norm` must NOT drop them: then the mended text would count as written already.
  F2231 `plays2231` (`audible_genres825`): no reading of the book at Audible, but its dramatization ('Shadow's Lure [Dramatized Adaptation]', 'The Conqueror's Shadow (1 of 2) [...]'): its categories speak of the same work (same title, tail, author, language, no other number of the series); 'Dramatizations' and the branch
  'Audio Performances' are taken off first. Genres only, never the text. State 'agv' (PLAYS2231): empty answers of older versions are asked for once more. Left empty on purpose: 'Firstborn', 'Children of the Nameless' (one vote each at Hardcover), 'Spectral Arena' (no source; its subtitle alone is no proof: 'Dark Fantasy' / 'Fantasy' in subtitles
  disagrees with the genres of 34 other books). 'Sun and Serpent' takes the genres its series shares, once the other volumes have theirs (`genre_step761`).
  F2232 `isbn_form2232`, `isbn_pub755`: 129 e-books '978-0-345-51905-4'. The old 'tidy' compared after taking the hyphens off, so it never saw them. All comparisons use `isbn13_755` / `normalize_isbn`: no match changes. Review: the brake took the same number without hyphens for a lost value (limit about 106, 129 books): `brake.loses` compares the numbers.
  F2234 `tail_label2234`: a subtitle that only repeats the second half of the name of the book's own numbered series ('The Buccaneers' in 'DemonWars: The Buccaneers' #1) is a label: not taken for a new book, not by F565, taken off a recent one. Not when the title carries the first half, nor a kind of book. 101 of 161,930 Audible products look like it, most are taglines or carry the series' name in the title: they stay.
- F2280 - F2289 (2026-12-26, after the audit R20; tests/test_f2280_last_look.py, test_f2283_swings.py, test_f2285_hardcover_day.py, test_f2288_finished_audiobooks.py):
  F2280 `ebook_meta.last_look2280`: at the end of a run with new e-books the questions of the next full run are asked for these books alone, with their final title and series: form and rightness of the ISBN, another volume's Hardcover book, the author the file names, the audiobook's values, the lettering of the cover.
  Most of it was there already: the book's own step judges cover, ISBN, match and author; only what the closing steps change afterwards was late (24. - 26.12.: 3 ISBNs, no cover). `isbn_due2280` and `twin_due2280` are the loops F830 / F832 / F834 / F835 / F926 of the stock in one place each (5,377 e-books: same books, same marks as before).
  F2283 `swings.py`: two own rules that write one field in turn (A, B, A, and another rule wants B again within 30 days). Main fields (title, subtitle, authors, series, narrators, year, ISBN): written, only noted in swings.json ('only noted') and in one line at the end of the run. Only after 6 writes of the same two
  rules in turn under one program version the better proven value (`PROOF`; else the present one) stays until the next version; a third rule may always write. Genres, publisher, language: the better proven value, else the present one, stays at once, another try after 7 days. Texts, labels and pictures are not looked at.
  A new version (`program1291`) forgets everything: '_version' in swings.json, older journal lines are not read. Free as well: your values, a new ASIN since, a new value, the later step of the same run, one rule that changes its own mind.
  Replay of 82,889 journal writes (a version = a release or a rule name never seen before): 86 main fields noted, 41 stopped, 1 of them against today's value ('Elfenkönigin' #4 / #5, 11 turns in a day; `number880`, a third rule, put it right). The first form of the guard stopped the better value in 9 main fields: that is why they are only noted.
  F2285 `hc_limit2285`: Hardcover's day = its own header if it names a limit, else from 2027-01-18 (HARDCOVER_PAID_UNTIL) on 5,000 although HARDCOVER_PAID is still set, unless more than 5,000 are left (the plan goes on). Never more than the setting. No header with the limit has been seen in the wild; only 'remaining' is certain.
  Review of F2285: the most that was left today and a named limit stand in hardcover_pace.json ('told') for every process. Without that a process started at noon of a plan that goes on found 6,000 used, took the day for one of 5,000 and never asked, so it never
  learned better; and the last 5,000 of such a day were lost. A run over midnight (UTC) takes Hardcover up again when only the day's budget had switched it off (`hc_usage_today`); yesterday's rest does not switch the new day off. Not for a refused token.
- **F2430 - F2439, F2441 (2026-12-26, pkg253)**: Audible alone names an e-book's series, the bare world is none, German series words, a title that is only its series, subtitles in the title, two volumes of one title, translators as authors.
  F2430 `audible_series2430` / `write2430` (journal source `audible_series2430`, in genre_audible825, no request of its own beyond that step's search; asked again after 180 days, state key `as`): an e-book of a fiction library without a series gets the numbered one of Audible's
  product of the same whole title and author ('Söldnermagier' = 'Magie zum Anheuern' #1, 'Die rätselhaften Honjin-Morde' = 'Kosuke Kindaichi' #1). Not: a publisher's line or label (`RE_LINE2430`), an umbrella (F2323), two numbered series, a range, a series named like the book,
  another number at Hardcover or in the folder, a number another work holds here, a series taken off before. UNNUMBERED ones are never taken: all 8 of the stock were labels ('Contested Classics', 'The Great Courses: Christianity').
  F2431 `RE_WORLD2431` (genre_row2323): the bare 'Warhammer 40,000' / '40k' is a world, no series (owner, 26.12.); 'Ciaphas Cain: Warhammer 40,000' stays.
  F2432: 'Serie', 'Reihe', 'Trilogie', 'Zyklus', 'Romane' are series words like 'Series' ('The Expanse-Serie' joins 'The Expanse').
  F2433 `label_only2433` (polish736): '28 Summers-1 28 Summers', 'Legend, Colorado Vol. 1', 'Red Rising Saga: Volume Four' are only series + number; the folder has the title. DO NOT cut light novels ('Konosuba ..., Vol. 12'): two siblings of the form '<series>: Volume N' or a foreign script stop it.
  F2434 `split2434` (journal source `main_fields`): 'War: How Conflict Shaped Us' - Audible writes the subtitle into the title, the e-book takes it from its audiobook. A series-less non-fiction book whose title is Hardcover's WITH the colon is split, audiobook and e-book in the same round.
  This turns F1082's old reading of 'King: A Life' (the whole line in the page's address = the title). 'Cicero: ...' (address 'cicero', Audible has the whole line) stays with F1082.
  F2435 `mate2435`: a subtitle that tells two volumes of one title apart is taken in fiction, too ('The Romulan War: Beneath the Raptor's Wing'); only when the other volume stands here.
  F2436 `write2436` (journal source `ebook_sub2436`): the subtitle behind Hardcover's title without genre votes, when Audible's product of the book has the same line. In a non-fiction library Audible's own subtitle alone counts, too (series-less, no line of the recording: `RE_AUDIO2436`; pool: 808 the same as Hardcover's, 102 another edition's wording). DO NOT take Hardcover's subtitle FIELD alone (series lines, adverts).
  F2437 `abroad2437`: 'Michael A. Singer, Thomas Görden': a further author of a German translation goes when Hardcover credits this book without him AND another product calls him a translator (role_credits.json). F2438: the book's own 'translated by' beats a credit at Hardcover without a role.
  F2436, second review 2026-12-26: Audible alone gives no line that names another version ('A Storyteller's Version', a retelling, on Marryat's own 'The Children of the New Forest'; 'Young Readers Edition', 'Fassung', 'retold').
  F2437, second review 2026-12-26 (`role_only2437`): role_credits.json also holds writers with one foreword (Neil Gaiman, Stephen King, Joe Hill): who has an audiobook of his own here is a co-author Hardcover forgot, no translator.
  F2439: whole1398 lets go when Audible calls the verified recording by the short form ('Mesopotamia History: Assyrian Empire: ...'); 'ARC I' alone is no volume name.
  F2441 `own_first2441`: among Hardcover's hits of one title a record led by somebody else goes when an older one has our author alone (Deveraux's 'Legend' got Marie Lu's year and genres).
  Test stand: the offline answer to `editions(book_id = X)` returned the editions of EVERY book of that title; 'Schattenriss' got the year of 'Der Strand: Vermisst' only there. rev253/bau/entry.py asks for the one book.
- **F2442 - F2449 (2026-12-26, pkg253)**: ranges and box sets, the shop's label on a first volume, translators Audible names, series names in another language, years before the author's birth.
  F2442 `omnibus992`: 'Artemis Fowl and the Arctic Incident' is one book (#2), not 'Artemis Fowl' + 'The Arctic Incident' (#1-2). Two parts joined by 'and' / 'und' / '&' are no range when one of them is called like the series; ' / ' and lists stay.
  F2443 `first_label2443` (journal source `clean_title879`): 'The Forest of Hands and Teeth, Vol. 1', #1 of its own series, loses the label when Audible's title of this recording, or Hardcover's title AND page address, has none and no other volume here is called '<series>, Vol. N' (light novels). Stock: 73 first volumes of that form, none changes.
  F2444 `translators2444` (journal source `first_credits1640`; asked once per new e-book of two or more names, state key `ac`): 'Königsmörder' - one Audible product of the same whole title and first author says 'Wolfgang Müller - Übersetzer', another names him without the role. Only a translator's role counts.
  F2445 `foreign_name2445` (guard in `abs_update`; `names_pass2445`, journal source `series_name2445`): Hardcover keeps one name for the series of all languages. On an English or German book a name in another script is never written; a French, Spanish or Italian one (its article in front, another small word behind) only goes when it is Hardcover's and Audible does not call the series so.
  DO NOT judge by a word list alone: 'La Vie de Guinevere' (the author's own name), 'Les Misérables', 'Don Quijote de la Mancha' stay.
  F2446 `box_number2446` (number_pass880, kept in number880.json) / `box_series2446` (missing_series865): a box set is not volume 1. The range comes from Hardcover's `details` ('1-4', '1–5 omnibus') or the title's 'Books 1-3', else no number. 'The Complete Chronicles of Narnia' gets the series with the range.
  DO NOT read Hardcover's SUBTITLE as proof alone: 'Horus Rising' has 'Sammelband I' there, 'Dissolution' 'The War of the Spider-Queen Omnibus', both are the real #1. It counts only with `compilation` and without `details` ('The Angel Trials'). Rows that are collections themselves ('Perry Rhodan (Sammelbände)' #23) stay.
  F2447 `author_sources.births2447` / `too_early2447` (guard in `abs_update`; journal source `year_born2447`): no year before the first author's 15th birthday. Births out of author_meta_cache.json (205 names; two answers that differ = none). Stock: 1,844 books with a known birth, no wrong year.
  DO NOT take 'far before the author's other works' as proof: 'Fahrenheit 451' and Mark Twain fail it. Open: a later year than the real one ('Pale Fire' 1945 is not caught by the birth, 'The Seven Storey Mountain' 1952), only Wikidata knows it.
  F2448 `line_series2448` (journal source `audible_series2430`): 'Everlasting Fate 1' as Audible's subtitle AND Hardcover's 'Everlasting Fate' #1 = the series. `title_number2448`: '<series>, Vol. 1' in an unnumbered series names its number.
  F2434 / F2436, second part: a title of two colons and 80 characters is split at the first one when Hardcover's page is called by the head alone; Hardcover's line without any genre vote is a subtitle when its wording is non-fiction (`nf_line2436`: 'How ...', 'The True Story of ...').
  F2449: 'The Great Courses' is never an author (`nonperson_credit`, whoever the publisher is); `told_caps2449`: a title in capitals of two words or more gets the spelling the book's own description uses ('Gute-Nacht-Geschichten'); ' - Hörbuch' / ' - Das Hörbuch' behind a series' name goes ('Hörspiel' stays: another row);
  `RE_REPRINT2449`: 'Penguin Little Black Classics', 'Modern Library Classics' are no series, also with a number. 'Penguin History of Europe' stays.
  F2446 `part_list2446`: Audible's number '0.4, 0.6, 0.8, 3.5', '1 & 2', '11+' was read as its first one. Whole numbers in a row are a range, any other list has no number. `volume_title2446`: 'Volume II: <title>' is no subtitle.
- **F2570 - F2575 (2026-12-26, pkg269)**: names and lines that belong to another book or edition.
  F2570 `gathered2570` (guard in the Hardcover step, no journal source of its own): Hardcover's 'Ghosts of....' #1 on 'Ghosts of Honolulu' is only the beginning of the title: dots, a hanging word, or a series of one book. Not when a volume of it stands here, not the whole title ('Lock In' #1), not a title with its own number ('Threadbare Volume 1'). DO NOT apply it to Audible's names ('A Brief History Of…').
  F2571 `german2571` (part of F2445, sources `series_name2445` / guard): on an ENGLISH book Hardcover's German name goes ('Die Aufzeichnungen des Malte Laurids Brigge') when Audible does not use it. German books keep theirs. Stock: none.
  F2572 `RE_VERSION2572`: 'A Storyteller's Version', 'A Modern Translation', 'Annotated', 'Adapted for Young Readers' name an edition; never written as a new subtitle. DO NOT widen it to every 'illustrated' / 'retold' / 'edition': 'An Illustrated History of the Targaryen Dynasty', 'The 2002 Alternate Version', 'The Lost Version' (The Last Unicorn), 'A Life in Translation', 'The Human Story Retold Through Our Genes' are real (stock).
  F2573 `write2436`: Hardcover's subtitle FIELD (HC_CACHE 'su') counts when Audible's product of the book has the same line ('Software Engineering at Google'). The field alone never: of 1,758 fields with an Audible product 762 are another wording or edition.
  F2574 `one_person2574`: 'Francois Voltaire, Voltaire' is one person; the single word goes, but 'Voltaire' and the others of `KNOWN2574` keep it and the long form goes (guard in `abs_update`; `names_pass2445` for what the file brought, journal source `one_person2574`). No rule for a stranger without a role ('Amanda Lee' on The Communist Manifesto): by her exact name she is on no Audible product, neither author nor narrator (an earlier count of 65 was of the loose key initial + surname), and no kept answer gives her a role.
  F2575 `original_label2575`: 'Das Reich der sieben Höfe – Teil 4: A Court of Frost and Starlight' (own label + the original's title) is no subtitle; 'Jinn - The Complete Series' is no longer cut to 'Jinn' (the later step takes the whole line or none).
  F2576 `single_issue2576`: a title search for 'X, Vol. 1' does not take Hardcover's single issue 'X (2013) #1' (its year, text and rating). 12 such pairs in the kept answers. Only searches; an ISBN hit stays.
  F2577 `labelled2577`: F2412 does not write 'Over the Garden Wall' beside 'Over the Garden Wall (Collection)'.
  F2578 `audio_rules.no_reader2578` (journal source `audio_rules1570`; first run, folder step F1432 and once per program version over the stock): 'Catriona' by Robert Louis Stevenson came with the narrator 'Robert Lous Stevensob'. The author's name with a typing error, or an author born by 1860 / a book from before 1891, is no reader unless Audible, a narrator role at Hardcover or the announcement says so. The field is emptied, the chain listens to books without a narrator (F957).
  DO NOT extend it to the right spelling of a later author without a source: Douglas Adams reads 'Dirk Gently' himself and the book has no ASIN. Books with an ASIN that has not answered stay.
  Years: Hardcover's year without any edition of that time is not written (F2214, year_order counts dated editions only). Stock: no year rests on Hardcover alone against its editions (more than 5 years) but 'The Thirty-Nine Steps' 1915, and that one is right. The test stand had invented an edition for every release year ('Pale Fire' 1945).
  F2286 the sweep's edition questions and `verify_matches771` stop at the share of the stock (60 %), a run over the library leaves `hc_reserve2286` (10 % of the day, at most 500) to runs for new books.
  F2287 the source check names the reason Hardcover was switched off for (token refused); a used-up day is no fault of the source and sends no message.
  F2288 `audio_rules`: the title and label rules at the end of the book step belong to the sweep over finished audiobooks ('Pinquickle's Folly'). The label rules only while the book is new (`recent`), as in the book step: 'Kingsbridge' alone does not say whether it is a label or a tagline.
  F2289 `back2289`: finished books that lost a series called like their title: Hardcover is asked once for the number of main volumes (one request per 100 books, 10 books today), and F2211 decides ('Freakonomics').
  F2284 `typo2284`: a spelling `author_typo1403` corrected does not come back by way of the folder ('Phill Kelly').
- F2270 - F2279, F2290, F2291 (2026-12-26, covers of all four libraries; tests/test_f2270_covers.py, tests/test_f2277_cover_faults.py)
  F2270 `TB2270` (state 'tb'): Audible's own cover that is a book's cover, not only one between two bars, is a fault ('portrait'), too, and is searched ('Pompeii', 'Red Rabbit': never searched before). Every picture without a fault and every 'side bars' one is opened once more, BROKEN853 a run.
  F2271 `light_sides2271`: cream strips left and right -> 'white bars', `dark_bars896` makes them dark ('City of Golden Shadow', 6 of 5,095). `dark_art2271`: the same for the stopgap on an e-book. A frame on all four sides is a design ('The Curious Incident ...').
  F2272 `magazine2272` (e-books): an ISSN on the cover, or a line 'ISSUE n' and no word of the title -> WRONG ('The Lady of Crows' = Grimdark #10). F2273 `stranger2273`: none of our authors readable, a line that is exactly a known first name + a last name, no praise -> TECH: only a better picture
  is searched ('Lord of the Clans', 'DON PERRIN'). 10,344 letterings: one hit each. RULES 9.
  F2274 `again2274`: a small cover (< LOWRES766) that was set is searched again after 7 / 30 / 90 days. F2275 `artwork2275`: the mark 'artwork' goes when a real cover stands there.
  F2276 `shop_covers2276`: the same recording in Audible's other shop (com / co.uk; one of our readers, length within 3 min or 2 %) may have a square picture. The search has to ask for `image_sizes` 2400: without it Audible names a 500 px copy, which `square_cover896` refuses. A Booktrack edition is another product. State 'sr' = SOURCES2276: what was searched before there was this source is due once at once. RAISE IT with a new source.
  F2277 `cut_off2277`: the lowest twelfth or more is even middle grey (128 +-3) = the file broke off ('The Rithmatist', the only one of 10,900). Never written (`set_cover_bytes750`, `cover_upload_self640`; after ABS loaded a URL itself `cover_cut2277` looks at the result and the old cover comes back). Audible's own: COVER_RETRY (F516) fetches it again, for a day; after that the other sources.
  F2278 `reader1260` knows German covers ('Lesung mit X', 'gelesen von X', 'X liest'). When our reader is PROVEN (Audible's product, or `heard2278`: he is named in the recording, spoken_narrators.json), the square cover of another reader also gives way to the book's own (portrait) cover. Not the picture Audible itself shows for our product: that one waits for another square one. OTHER1032 is no longer used: another reader's
  cover is never taken, not even instead of none (the owner's rule, 2026-12-26). RULES_AUDIO -4: the audiobooks are judged once more.
  F2279 `artwork2279` / `sound2279`: the audiobook's picture is a stopgap on an e-book only when no reader (also his bare name), no 'unabridged', no 'live reading' and no audiobook publisher stands on it, and when its lettering could be read. A stopgap that says so goes on the list (AUDIO): more sources (`better1697`, WORSE1696), small good ones, too. It stays until something is found.
  F2290 `page2290`: a white page with a little print (title page, copyright page) -> DEFAULT (two in the stock). F2291 `frame1695` also with the strictest white (light paper in a pure white frame: 'Die Gefährten'); FRAME entries are cut in the next run, they no longer wait for a place in `CT.portion`. Both are measured in `CT.one`, SHAPES is not raised.
  No rule: 'Am Rande der Schatten' (white ground runs into the white around it), 'The Fortress of the Pearl' (a worn scan, searched as PHOTO).
  F2292: a line of its own '(FOR YOUNG PEOPLE)' = the edition for children, when our title does not say so (Apple's British picture for 'The Third Chimpanzee').
  F2279 `poor2279`: only in place of the stopgap: when no source has a faultless cover, the best real one of those thrown away in the search (`_POOR2279`): squat (from 1.2), from 450 px, or with a title that is drawn but the design of the audiobook's picture; never a photo, a page or one with a reader.
  Review (tests/test_f2270_review.py): `cut_off2277` leaves a plain design on just this grey alone (its ground goes on beside the lettering). `poor2279` takes covers from 450 px, `cover_step742` counted one under 500 px as 'tiny' a week later and put the stopgap back, and so on every week: a real cover from 350 px
  is no longer replaced by the audiobook's picture. `stopgap2279`: 1000 x 1500 alone is no proof of a stopgap (small, squat covers would have taken the place of a real one): marked, or its backdrop is the blurred copy of its middle. `page2290`: with our title on it the audiobook's picture does not take its place
  (a white typographic cover looks the same), only a real cover does. Audiobooks: what came in the last three days and was never searched stands before all others, also before the stock that is due for the new shops ('sr').
- F2300 - F2319 (2026-12-26, tests/test_f2300_stray_years_numbers.py; from the reading of 300 live books): one reason each, for the stock and in the first run.
  F2300 - F2302 (year_imprint.py `agreed2300`, `gone2302`): a mere copyright line one year after two or more dated Hardcover editions, none of its own year = the year to come ('The Secret of Our Success' 2015); 'first published 2010' in front
  of a (c) 2011 that most editions carry = a misprint ('Inferno'); a year chosen by the order of a series goes when the page of a replaced file no longer names it ('Slayer'; `back` in the decision). All 140 standing decisions were read.
  F2304 (stray_records.py): Goodreads adds up the votes of all editions, so a record with fewer than 10x Hardcover's votes (20 and more there) was never joined to its work - every right line of the stock has 16x and more. Not for the halves
  of a translation. Asked in `_gr_book_pages`, `_search_goodreads` (GR_CTX['work2304']), `twin_goodreads772` and for the stock in main_fields.run (F929's way: the line goes, the tool's own turn asks again). Your own link is never judged.
  'gesprochen von Rufus Beck' stays on his recordings, not on the e-books.
  F2310 (recording_isbns.py): Hardcover files CDs as prints, so its 'format 1' is no proof for a number. Proofs: number blocks, the number is the ASIN of an audiobook here (43 of 43 confirmed), Audible names it for the twin's product
  (`response_groups=product_details`, 50 ASINs a request), Blackstone's number on another house's book. 'ia' in ebook_state.json = looked at for this. The e-book gets a print / e-book number of its own Hardcover list or none.
  F2311: play scripts (978-0-573, 978-0-8222) and OTHERS (numbers proven to be another book's, with the source) - both libraries; also `hc_replacement_isbn`, `hc_title_tail` ('A Mystery Play in Three Acts').
  F2312: 'Fiction', 'Historical' as single genres of a file = 'Historical Fiction' (`joined2312`); the old list is in the journal. F2313: a line that only says which volume it is = a stub, a real text may replace it.
  F2314: a subtitle with a span of years ('America in the King Years 1963-65') is no series label; what spelling790 took off comes back. F2315: two houses in one field = the first (_HOUSES980). F2316 (`_OWN2316`): book clubs / comics imprints
  with another house's number. F2317 (audio_year.py `spoken2317`): the year in the spoken credits, only when no other proof of the recording's year exists.
  Review: 'Will in the World' and Feynman's memoir never lose 'Biographies & Memoirs' in a real run - the offline harness called the libraries 'NF-Books', which `library_fiction756` reads as fiction (name them 'Non-Fiction ...').
  F2318 (`reader2318` in `narr_keys`): the working names in spoken_check.PSEUDONYMS are one person in every comparison of narrators (search, swaps, F691); the name shown stays as it is.
  F2319 (`life2319`, `life_marks2319`): 'Biographies & Memoirs' that Audible names only as a bare root (dropped, marked by F688) is taken when Hardcover's readers say so too (2+ votes, half the top genre's), non-fiction only: 'Night', 'The Hare with Amber Eyes'.
  F2304: a set may be called otherwise ('Books 1-3' / 'Box Set'), 'DC Comics Novels' are novels. F2310: the look at the stock's numbers stops with `hc_backlog_used` (F798).
- F2340 - F2345 (four decisions of the owner, 2026-12-26; tests/test_f2340_owner_decisions.py):
  F2340 illustrators off FINISHED books, all four libraries: `ebook_meta.art_pass2340` (in people_pass871, after the credits pass). `first_credits.drawn2340` names the candidate: 2 or 3 authors, no comic / manga / picture book / anthology, Hardcover's record of this very book calls the
  folder's author its author and does not name the other one at all, and he stands at no other title here. Proof: `artist2340` = Wikidata knows an artist / illustrator of this name and no writer ('comics artist', 'artist and author' = no proof). Asked are only the candidates (2 names in the stock),
  answers kept as `art2340:<name>` (20-34 days, nobody found 2 days). Hardcover's own role 'Illustrator' is F783 / F2132 as before. Journal source `no_author2132`: the same guards keep him off. Never whom CO_AUTHORS889 holds. Stock: 661 books with 149 different co-authors read by name:
  Samwise Didier is the only one; also with Hardcover silent about everybody only he would go. One book, no twin.
  Tightened in the review, for new imports: EVERY person of that name has to be an artist (a namesake of another trade or without a description = no proof: painters called Peter Straub and Charles Soule exist), nobody dead or under 16 when the book came out; game designers, martial / recording /
  make-up artists, photographers ... are no illustrators; in a non-fiction library only 'illustrator' counts; and never one the book's own text speaks of other than as its illustrator (`named2340`).
  F2341 `authors_meta.last_resort2341`: a manga author without any photo gets AniList's small one, only from `SEEN2341` = file names somebody has LOOKED AT (Miura, Toriyama; `NO_PHOTO2341`: mask, drawings); AniList's file name changes with the picture. An unseen one is only named in the list of
  open authors: look at it, then add its file name to one of the two lists. The person: same name AND a series of ours among his works (`staff2341`, kept 30 days). `larger2341` looks for a larger one again after 90 days, `bigger2341` lets only another source with more points replace it.
  F2343 `graphic_audio.lines2343`: Goodreads and Hardcover rate the WORK, so their lines are copied from the ordinary edition `work()` finds here (up to 4 editions, the first that has the line), character for character, all parts alike, over the production's own tiny numbers (Warbreaker: 61 -> 310,712).
  No request to Goodreads. Edition gone or without a block: the lines stay; a line of ours the edition no longer shows goes (`lines` in the state). Audible's line stays that of this very product. Audible has none (Mistborn, Stormlight): GraphicAudio's own page rating stands in Audible's place as
  'GraphicAudio (3):' (`page_rate`, `own_rate`: every part has to be rated; a page kept from before is read once more). Works without an ordinary edition here (40 of 134): `hc_work`, one question per author (`shelf762`), title + author exact, no adaptation, no bundle, the record with the most
  ratings, kept in the state (`hc`) for REFRESH_DAYS. The rule for the four book libraries is untouched: never the ratings of an edition with another reader. RE_BLOCK_HEAD and rating_block know the new head.
  F2345 `abs_series.single_genres2345`: a genre exactly ONE volume of a series carries goes, also when Audible names it (F626 yields; not for children / young adult). Needs 4 numbered volumes with genres, one author, 3/4 of them sharing a genre with this one; whole numbers only, no universe / world /
  collection / author's 'series' (`RE_VARIED2345`), fiction libraries only. Kept: a genre of the same kind on another volume or on the book itself, one Hardcover's readers name for this volume or its description speaks of; apart from Literary Fiction the readers must have spoken (3 votes); never the
  last genre. Only the 12 genres of `_SINGLE2345`: on LitRPG, Classics, Slice of Life, Short Stories ... the other volumes are the ones with the gap ('Threadbare 3', 'Cinnamon Bun 1'). Marks in genre_series_drops.json: `single2345|<key>` (blocked; `user_dropped(key, 'genres')` reads it, so no step puts it
  back) and `was2345|<key>` (given back, the book still counts as a carrier). Judged is always 'carries it now or did before': volume 5 brings the genre -> the first volume gets it back ONCE, both keep it. Without the `was` note the later volume would lose it in the next run.
  E-books: `ebook_meta.single_marks2345`, counted together with the audiobooks; one with an audiobook follows that one. Measured: 1,344 single genres; 734 have a relative on other volumes, 47 are for an audience, 34 non-fiction; of the 529 left (about 265 works, read one by one) only what is proven goes.
- F2480 - F2484 (coordinator 2026-12-26, 'author pages until nothing more is provable'; tests/test_f2480_author_ways.py). Counted before: 1,190 people, 258 of them open; without any text 114, without any photo 194. The reasons: 85 are Japanese novelists and web novel authors who show neither face nor life anywhere; 45 photos were refused by hand (drawings, logos, potatoes); the rest had a way nobody had gone.
  F2480 `same2480`: 'Ryan Cahill', 'Ellen Datlow': ABS had loaded the shop's damaged page over our good text; ours was refused as 'the value written last time' (F1881), the damaged one taken away, the next look 90 days off. F1881 now only holds while the text in ABS still is ours in ABS' own spelling.
  F2481 `by_work2481`: year_source asks Wikidata for books WITH a date; an entry without one, or a series, was never found. One question for the titles and series of several people (30 titles): who is the author (P50, a human being) of an entry with exactly this name? The names come with the answer and only people of our author's name are looked up:
  A name of three parts needs nothing more ('Charles C. Mann', '1491').
  the first version fetched everybody who ever wrote an 'Evolution' and got HTTP 429 from www.wikidata.org. No articles of journals. Two people of the name = nobody. One common word as a title needs a life that fits the books (`_fits2481`). An alias that is the main name plus a title ('Baroness Emma Orczy') is no pen name.
  F2482 `by_ol2482`: Open Library's record of our book (title AND author) -> its record of the author -> his number at Wikidata, or the other way round the person at Wikidata who names this record (`back2482`, P648: 'Svante Pääbo'). Both sides have to name each other and the life has to fit the books. Records that hold namesakes say so themselves (`RE_MIXED`: 'Undifferentiated', 'catch all record').
  Its own text (`ol2482`) only when it fits our books. 40 people a run, 8 in a quick run, 3 s apart; `p['later']` = the rest tomorrow. search.json is the public API (robots.txt keeps crawlers from /search).
  F2484 P4862 at Wikidata and 'amazon' at Open Library are the author ID of the Audible page: such a page is proven ('Diane Setterfield'), also when its name stands there in its own script ('香月美夜' = Miya Kazuki).
  F2483 'is a Japanese light novel writer' is no description of a book; 'the author ofStarcraft' gets its space back (`RE_GLUED`, only at the e-book's page).
  A page only the shop's link speaks for (`weak`) waits for the new witnesses, too. A source without an answer: `person` = None, asked again tomorrow; never 'nothing found'.
  Second review 2026-12-26 (75 more people with common names, 32 of them namesakes chosen by hand; stock runs on copies of the real state: run 2 writes one mended text, then 0, also after an outage of all sources):
  two were wrong: 'Straw Dogs' (John Gray) stands at Wikidata with an art critic, 1850 - 1894 (`long_dead`), and Lord Roberts' record at Open Library holds 'A History of Zambia' of another historian (`own_subject`: one trade is not enough, a book or a word of the subject has to be named).
  `yours`: a text the owner wrote or changed over ours stays, also beside a foreign author ID (F2480 and the older rule wrote over it). `RE_GLUED` also for what we wrote before ('Jeff Grubb', copied to the other library). A day a source gave no answer or a person's turn had not come does not count as a look.
  Quick run: 3 people at Open Library (about 45 s), not 8 (2 minutes): it holds the next import; the rest a day later.
  No rule: photos inside e-books. 389 e-books of 143 open people read: not one real photo (Eiko Kadono: a drawing), and no text the tool had not found; ABS would not load it from an address of the own network either (SSRF filter). Publishers' pages: Penguin Random House and Yen Press forbid it in their terms, Macmillan in robots.txt, Simon & Schuster answers 403.
  No rule: photos from Open Library. The person is right (79 of 79), the picture not always: 59 looked at, one is another man ('Edward Rutherfurd', born 1948, in a picture of the fifties), one cannot be told, one shows no face. Anybody can put one there; it would have been 8 photos.
  Samples (120 authors whose text we have, read side by side): F2481 names 81 people, 81 right; F2482 79, 79 right (70 the same as F2481 found by itself); author IDs 22, 21 the same as the page proven here, one an empty second page.
  No rule: a sentence made of Wikidata's own words ('Japanese novelist') for the nine novelists with a Japanese article only: nothing is written here that nobody wrote. Pictures ABS holds from its own match in one library (avatars, covers) do not go to the other one.
- F2390 - F2396 (2026-12-26, the rest of audit R20; tests/test_f2390_quick_looks.py, tests/test_f2396_silent_rules.py)
  F2390 `proofs_due2390` (webui/core.py, quick mode, hourly, last of all): a new entry in spoken_narrators.json that names somebody the book does not show (likeness under 0.6; a misheard name does not count), or in proven_editions.json with another ASIN, starts one quick run for that known book.
  Each entry once (proof_looks2390.json); entries for books not here yet or in another folder wait. The first look only takes down what is there (a file the chain is just writing: at the next poll). In 10 days 20 books got a narrator from a recording and 2 an edition, at most some hours to a day after the proof (it has a date, no time; some waited for a new rule, not for a run).
  F2391 `moved2391`: e-books Audiobookshelf read again after the nightly move (same path and size, other ctime than in ebook_snapshot.json) start the short e-book run as soon as two looks in a row show the same books; at most twice for the same BOOK (counted per book: one that stays wrong starts nothing again when others come and go beside it). Mostly the 02:30 run was there
  within 6 - 37 minutes anyway; on 2026-12-22 288 books stood wrong for 11 hours. `guard867`: the settled title itself may always be written: 'The Time of the Transference' did not come back after the move, because `fold` takes it and 'The Time of Transference' for the same.
  F2392 `fill_folder_numbers`: a number more than max(10, highest volume) above the highest known volume is not taken from the folder alone, unless the title has it ('Butter Cookies and Demon Claws' #33). None of 5,737 right folder numbers would wait.
  F2393 a failed ABS backup (HTTP 5xx, connection refused) is tried again after 1 and 4 minutes, not after a timeout, a 504 or a connection lost after more than 30 s (it may still be running); before each new try the list of backups is read: one made since the start counts. BACKUP_WAITS2393 = (0, 0) in tests.
  F2394 `spread2394`: the next look (REFRESH_DAYS from 60 on) comes 0 - 20 days earlier, always the same for the same book; the book and its sources use the same day (else the book would come and no source be asked). Most e-books on one day 4,638 -> 325, audiobooks 1,986 -> 237.
  F2395 the weekly check names what the guard of F2283 stopped ('stopped' in weekly_check.json, one log line); only since the last program version, because swings.json begins anew with each.
  F2396 tests that the silent rules can still fire; two functions and nine constants nobody used are gone. Not built: photos of authors (audit point 25): `as_jpeg1300` settled it, none was refused since 2026-12-25.
- F2380 - F2388 (2026-12-26, `franchise_place.py`, tests/test_f2380_franchise_place.py): the owner saw 'World of Warcraft' #2 twice (Rise of the Horde, The Demon Soul) and two novels in it without a place.
  F2380 `cut2380`: the publisher's line of books at the end of a title or subtitle ('The Well of Eternity: Blizzard Legends', '(Blizzard Legends)'): a known one (`KNOWN`) or a word of the publisher's name AND a line word, nothing else. Measured on 277,760 kept Audible products: 49 hits; 'Young Readers Edition', 'Storyland Collection', 'Halo' are none.
  F2381 `label2381`: series + number (digits or word) + line in any order is a label, no subtitle. A finished book that has long had one keeps it (F2288) unless a line stands in it or its series changes.
  F2382 `sub2382`: Audible names no series but labels the book '<umbrella>: <sub-series>, Book n': the sub-series replaces the umbrella's row. Proof: Hardcover's own sub-series with this number, or the row carries the number and another work here, not in another language, has it on the umbrella; a row without a number stays (review). Hardcover's number in the umbrella itself keeps it ('Exile').
  '<world>: <sub-series> - Book Three' + 'The Sundering' is turned round only when folder, Hardcover or the present title is the subtitle: of 50 such products one is right.
  F2383 `places2383` / `ebook_meta.place_pass2383` (every full run, audio and e-books, between the audiobooks' numbers and the e-books'): five works and more here have Hardcover's number of this very series; a member that Hardcover counts in another series whose name is part of this one's ('Warcraft' #3 in 'World of Warcraft') moves there,
  with three main volumes there or two works here on two numbers as proof. Whole stock: The Last Guardian #3 and Lord of the Clans #2, both editions. 'Exploring Azeroth' stays; Star Wars (`franchise_series692`) is never touched.
  F2384 one number on two works (English books only, as in `series_cleanup`: a translation or a German volume in two parts shares its number): only the one no source names loses it (`places2383`; `proven2384` in `series_cleanup`, which took it from both). `number_plan859` gives a lost number back in the next full run once it is free. An import with a clash looks for its sub-series first (`place_taken2384`).
  Review: `series_cleanup` does not add Audible's umbrella without a number beside a series it contains with Hardcover's number ('The Last Guardian' got 'World of Warcraft' back at its next turn, and with two series F2383 left it alone).
  F2386 `complete2386` (in `place_pass2383`, audiobooks): the complete edition of a serial is not its part 1 ('World of Warcraft: Dawn of the Aspects', 842 min, chapters 'Part I' - 'Part V', Hardcover: 'Dawn of the Aspects' #1 of five; its cover says 'The complete saga - now available in one volume'): it goes to the umbrella in its title, without a number, the title loses the prefix.
  Only when Audible names no series and the chapters name exactly as many parts as Hardcover counts main volumes ('sn'), four and more: 'The Poppy War' and others have three parts and open a trilogy of their name. The only one of the stock; no title here is judged by its length.
  F2387 (in `place_pass2383`): the label of a sub-series, still the e-book's subtitle or Audible's, is judged before the numbers, with the rules of the book step (`judge`): 'The Demon Soul' gets 'World of Warcraft: War of the Ancients' #2 at once, whichever step comes first, also the e-book alone; it went through 'World of Warcraft' without a number.
  F2388 `bare2388` / `umbrella_title2388` (one place: abs_update, and the book step before it writes): a title is never cut down to the name of its series or umbrella when something of its own stood behind it ('World of Warcraft: Dawn of the Aspects', series 'Dawn of the Aspects' #1 -> 'World of Warcraft': `series_tail_head`,
  the own series label and own_title810 each did it). Not when Audible or Hardcover has the short form, the rest became the subtitle, or the rest is a volume, a pack, an edition or a kind of book. Of 4,652 title changes in the journal it would have refused none but four of the twin step, which is exempt.
  Review: '<title>: <series>' is cut as before when Audible names that series (first volume here, 'Songs of the Dead: Strata Wars'); an umbrella this library does not know counts only when Audible names no series. A fault in the check stops no write.
  F2385 `audio_rules.year2385`: the F2243 question for finished audiobooks in the sweep, once per program version, from the kept answers alone.
- F2360 - F2363 (2026-12-26, covers, second part; tests/test_f2360_covers.py)
  F2360 `spine2360`: the inlay of a cassette box (two plain strips at the left, HARPER AUDIO / UNABRIDGED, then the front) -> 'side bars': not taken, and the one in the stock is searched ('The Willows in Winter'; offered for 'Silverthorn'). 5,150 square covers:
  only these two; a single strip ('UNABRIDGED' beside Bernard Cornwell's) is a design. The front alone is cut out only in place of a book cover (portrait) less than 1 / 1.3 as high, when no source has a square one.
  F2360 `sticker2360`: Audible's yellow corner 'Only from Audible': a picture of the same recording without it (other shop, Apple) goes first, else this one is taken. The 1,040 in the stock are no fault and are not searched.
  F2361 `house2361`: a free text has dozens of entries at Apple Books, most made at home ('Die Verwandlung': 52). From four entries on: a picture named by an ISBN of a publisher the library has three ISBNs of or more (`CT.houses`, seven digits, never 979-8)
  goes first; for an audiobook then our own e-book's cover, then any with an ISBN, then the rest. No list of publishers by hand.
  F2362 `small_cover2362` (the owner's decision): an e-book cover below 900 px: the same motif in a larger size (from 1.3 x) always wins, whichever source has it. Another edition's design only below 600 px, and only with the right work, author, language
  (`CT.gate`), a readable title, not the edition to a film or series (`tie_in2362`, unless ours is one), none for children, and not for a free text (four entries at Apple: ours stays). Before, any design took the place of a cover up to 900 px.
  `small_covers2362`: the stock, smallest first, at the end of the full run: 15 per run (200 s), 60 a day (`CT.further`), only those the normal search has had without a find. State 'ch' = height, 'cx' = [time from which the further sources may be asked again, tries, searches in a row without all answers]: after 30, then 90 days.
  A NEW e-book asks the further sources in its first run, right after the usual ones (up to 100 a day). Below 900 px they were asked only for the audiobook's picture before.
  Review of F2362: the wait lies in 'cx', not in 'cf' (F1174's time of the last look, a number: the pass over the stock would have failed at the first book). A source that is down, blocked or whose allowance is used up (`_MUTE2362`, `_HCF760`) is not
  'nothing found': tomorrow again, three times in a row count as asked (`asked2362`), and no other design is taken meanwhile, nor before the further sources were asked. Books that are not searched (locked, chosen by you, held by the brake) wait a week, else the smallest
  stand in front for ever. The stock stops when a new book waits and at 60 % of what the brake allows this rule in a day (`BR.room`: over the limit all its covers are held for a week). Another volume in the same design is not the same motif (`CT.sibling2362`: our title is not on
  it / another work's title / another number is; 94 of 166 pairs of the library, none of 51 true larger copies), and the edition's own title must name our volume number (`same_volume2362`). A small real cover from 350 px stays instead of the audiobook's picture;
  a picture whose file is younger than the import without a write of ours (`hand2362`) only gives way to the same motif.
  F2364 `CT.able`: one failed start of the reader's process (high load; the gate, 2026-12-26: test_f1030_ebook_first_run_and_the_twins_placeholder) switched the reading off for the whole run. Now once more at once, then after 5 minutes, off for good after three failures in
  a row or without the packages. What could not be read meanwhile (`CT.shut`, `CT.unread`) is not 'searched in vain': tomorrow again, no try counted, three times in a row at most ('cu').
  F2363 `RE_SCHOOL2363`: school, study and annotated editions (Reclam XL, Lektüreschlüssel, Textausgabe, York Notes, SparkNotes ...) are never a cover, unless our own title says so: refused in every search and searched in the stock ('Die Verwandlung', the only one).
  No rule: libro.fm (square audiobook covers): robots.txt and terms answer 403 to a program, so it cannot be shown that it is allowed. Covers in the book folders (11, not 200): looked at once through ABS' picture cache, none has a fault; they are not searched.
- **F2320 - F2329 (2026-12-26, pkg242)**: values without a journal line, one spelling per reader, genres as series, raised years, subtitles, series with two sources.
  F2320 (`file_read2320` in snapshot803): publishers of 'Protector', 'Aftermath', 'Scarlett', 'The Eagle Has Landed' changed without a line: the chain had put a better file at the same path (other size) and Audiobookshelf read ITS metadata; F803 restores only files of the same size.
  The values belong to the edition held now, nothing is written back; time / before / now go to `file_reads2320.json` + a log line, weekly_check names them ('a new file, read by Audiobookshelf'). Review: a value of our own journal since the kept state is not the file's.
  F2322 (`graphic_audio.persons2322`, end of `spelled`): one spelling per reader in the ensemble. Two forms are one person only when the names fit (short form, middle name), they never stand in the same production and share eight colleagues or more, half of the rarer one's; the more frequent
  form wins, kept in `st['persons2322']`, changed only when another is used twice as often. All 41 pairs on the kept pages were read. Only the Graphic Audio library.
  Together once in one cast = two people for ever ('Bradley Smith' / 'Bradley Foster Smith' in 'Heroes Road: Volume One' 1 of 3). Never having met proves little for two rare guests, so a middle name or short form counts only with a rare surname (`COMMON2322`).
  F2323 `abs_series.genre_row2323`: a genre as the series' name ('Epische Fantasy', 'Gay Romance'); full match only ('Dark Mysteries', 'Memoir' stay); in one_row2248, series_cleanup, series_fix732. 'Project Gutenberg' in RE_HOUSE2213. F2324: 'Star Wars Omnibus' does not become 'Omnibus' (RE_KIND2324).
  F2325 `final_dot2325`: 'Area 51.' only when the series is called like the title without the full stop.
  F2326 `raised2326`: Hardcover raises a year by two or more only with three editions or more (journal: 15 of 16 raises on one or two editions were wrong); not for a file's 2000, which is often its 'none'. `part_entry2326`: a search hit without ratings, ten years younger, with one or two words behind our whole title ('The Story of Philosophy: Plato') is no match; 'A Novel', 'Ein Roman', 'Deluxe Edition' are no such name, and a file's 2000 / 1900 proves nothing
  (get_hardcover_data `file_year`, e-books only). DO NOT widen to one year: the usual slip of a file, 50 of 52 such raises are right.
  F2327 `sub_sure2327`: Hardcover's subtitle stands behind our whole title AND in its own field, English non-fiction, three words or more: no F972 (word in the text) and, with Hardcover's non-fiction votes and none for fiction, in a fiction library, too. On the stock 509 such lines, none of another book.
  `sub_told2327`: the line behind our whole title stands word for word in the book's own text ('Exploring Azeroth: The Eastern Kingdoms'): in novels, too; a line with the series' name in it stays out (hc_sub1411), and so does what only names the kind of book or praises it (`RE_KIND2327`: 'A Slow Burn Romance', 'The Thrilling Conclusion' stand in the text, too). The line must stand INSIDE a sentence of the text: alone at its head it is the slogan of the cover ('No One Is Safe'). A subtitle you emptied (MANUAL_FIELDS) stays empty (`hc_sub_fill1411`).
  Novels stay with F1411, now also 'A Novel About ...'. DO NOT take the other fiction lines: 'Special Edition', 'Shortlisted for ...', 'Celebrating the 250th Birthday ...' stand there in the same way.
  F2328 `two_series2328` (journal source `two_series2328`, in genre_audible825, no request of its own): an e-book without a series gets the one that Audible's product of the same book and Hardcover name with the same number. Not from Hardcover alone: of 40 such books in the stock most are single
  novels with a sequel ('Catch-22' #1), shelves or series of another book ('The Moonstone' = Marvel Classics Comics #23).
  F2330 `turned2330`: 'Clare, Cassandra' looks like two people in the listing; a book with nothing else to repair was never opened. The folder's author in another word order opens it (one person; two turned names were glued into one).
  F2329 `whole_label2329`: 'Warriors: A Starless Clan #1: River' -> 'River', not 'Warriors: River'.
- F2410 - F2414 (2026-12-26, `series_places.py`, tests/test_f2410_series_places.py): the audit of all 9,390 series entries (rev251). One work = both editions, both or none; written with source `series_proofs1610`, kept in series_proofs1610.json ('was' -> 'now', 'sub' = added names, they stand behind the main series), so no source, folder or twin writes it back.
  F2410 sub-series beside the main series, as with Discworld ('Legend of Drizzt' #17 + "Hunter's Blades" #1): Audible (subtitle, title tail or series part) and Hardcover's whole list of the book name the same sub-series with the same number, and Hardcover has our number in the main series. Audible alone counts when two proven volumes stand at the same distance to the
  main number (Archmage: Homecoming #1; Sea of Swords: Paths of Darkness #3, Hardcover's 4 still counts Servant of the Shard); an e-book without an audiobook the same way with Hardcover. One series under two names is none ('Eisenhorn: Warhammer 40,000, Book 2'): one sub-series at least must count otherwise than the main one. Never in a listed franchise (Star Wars), never a series you took off.
  A series you set by hand (29 Drizzt audiobooks, 2026-11-30: 'Forgotten Realms Chronological' removed): while `OWN_SERIES2410` is False such a book, its other edition and the whole sub-series it belongs to wait for your answer (half a sub-series would look like missing volumes); True = your entries stay, the sub-series goes behind them. The subtitle that is only its label goes with the same write. `ask2410` asks Hardcover for the list only where Audible names such a sub-series, once per book, one question per 100.
  F2411 the publisher counts on: Audible's own label ('Legends & Lattes, Book 2') plus Audible's part or Hardcover against our number. The place is taken: both books or neither (Bookshops & Bonedust #0 -> #2 with Brigands & Breadknives #2 -> #3). One source alone changes nothing ('The Evening and the Morning': 'Kingsbridge, Book 4', but 0 at Audible and Hardcover).
  F2412 'X, Volume 2' in the title and a source with X #2: X #2, the present series stay (White Sand 1-3 in The Cosmere); the one book called just X without a number is volume 1.
  F2413 a novel without a number in a series with omnibus volumes: Hardcover's number plus Audible's kept series list or the omnibus' range and list of titles ('1-3, 8'); the one title left gets the one number left (The Weird of the White Wolf #3). Omnibus volumes that carry the number do not block it, another novel does.
  F2414 a line in the log of a full run: an unnumbered wider series that stands on some volumes only (Solar Cycle, Realm of the Elderlings, Shannara). Nothing is written.
  Review: a day's portion instead of a looser brake (it stops at 40, 51 with the full listing, and would have dropped the rest for a month): all rules of series_proofs1610 together at most `DAY2410` = 40 books of the stock in 24 hours, counted from the journal as the brake does (several runs a day) plus 'at' in series_proofs1610.json (a missing number that is filled in, which the brake lets pass), the backlog 32 of them, `LATER2410` = 8 are kept for the pairs a new
  book moves. `units2410`: whole works (audiobook + e-book) and swap chains on one day, volume by volume of the main series; the other rules of the source write first. A new book costs nothing and waits for nobody. BRAKE=false lifts it. A subtitle goes only when the series is written in the same request (`abs_update`). F2413 keeps its number while Audible's kept list is out ('m:' in 'by').
  A series of yours with our sub-series behind it is still yours (`left_alone915`, 'own' in series_proofs1610.json). Books that hand
  their numbers on (F2411) are written together, also when only one of them is new ('with'), and one missing answer keeps both.
- F2365 - F2370 (2026-12-26, covers, third part: all 9,900 covers looked at, 124 with a fault; tests/test_f2370_covers.py)
  F2370 why known faulty covers stayed: 142 of the 176 listed had never been searched (8 per run, 36 a day). `CT.portion`: twice as many as long as one was never searched; order: another book / foreign, then no cover of this book at all (AUDIO, MARK, STRIP ...),
  then a bad picture of the right one, GREY last; FRAME and LINE are cut at once. A stopgap (audiobook artwork, 'cv' = [time, tries, 'artwork', LOOKS1564]) wakes up when LOOKS1564 grows (new sources or filters). A source that is down is no search:
  the mark is 0, again after a day; 'cl' is not written. A locked one takes the mark without a search, so it does not stand in front in every run.
  F2365 a file sharer's mark ('MARK'): any good cover of the right work and language takes its place, also a smaller one, the same design first. Placeholders, too, may give way to a slightly squat cover (from 1.2). `mostly2365`: a long title of which most words can be read counts as titled.
  F2366 `strip2366` ('James', 'Demon Copperhead', 'The House in the Cerulean Sea'): the strip of the spine or flap at ONE side of an e-book's cover, 1.3 - 15 % wide, straight, nothing runs over its border. 5,376 covers: 31, all looked at. The same cover without it
  from the usual sources first, else cut (`cut2366`, which also runs before every e-book cover is set: right in the first run). 'pasted2366' (white rim with tabs) only for a listed picture. `other_volume2366`: the next volume in the same design is not the same cover.
  No rule for: a band at both sides ('Sleeping Giants', 'Waking Gods': design); a strip on audiobook covers (square shop pictures, 'UNABRIDGED' is part of the design): only listed ones are searched in the other shops of the same recording ('STRIP': 'Lessons in Chemistry').
  F2367 `line2367`: a thin light line at an edge (up to 1.5 % of the width): cut, 22 covers. Not: the shade at the edge of Bastei's e-books, the grey hair line round a white cover, a pattern whose light comes back, less than 0.4 % ('Eric').
  `even_bars2367`: light side bars of an audiobook in one exact colour hardly different from the cover's ground -> 'white bars' -> dark ones. 5,072 audiobook covers: one ('The Killer Angels'). `dressed2367`: for a listed audiobook cover that is tiny in black or cut off:
  Apple's picture of the recording that is not square, with our reader's name on it, on a dark blurred ground ('Riding the Bullet', 'A Scanner Darkly'). An entry of cover_refused.json may have 'cut': [left, top, right, bottom] in thousandths, set by somebody who saw the
  picture (`CT.cut2367`): when no source has a better one, that part is the cover ("Armageddon's Children", 'Theodore Rex'; audiobooks).
  F2368 `grey2368`: a black-and-white cover only starts a search (last in the queue): the same design in colour, else it stays; nobody is asked about it. 22 covers, about ten are designs in black and white.
  F2369 `own_name2369`: the shop puts our own series before the title ('Star Wars: The High Republic: Defy the Storm', 'His Dark Materials: The Golden Compass (Book 1)'): the same book, when each part in front is one of its series and a number is ours.
  Review: `back2366` + the height kept in `cut2366` (496 px after the line went = 'tiny' = searched, found, cut and set again for ever); `cover_room2370`: cuts and searches together stay 20 below the brake's limit of the last 24 hours (72 before and 72 after midnight would have stopped it).
- F2470 - F2476 (2026-12-26, `series_watch.py`, tests/test_f2470_series_watch.py): the watch over the numbers of the series, after the audit of all of them (rev258). It never writes to a book and nothing goes to the review list: log line + `weekly_check.json` -> 'series' ([{id, kind, series, number, titles, text, since}], gone when the
  point is gone). What F2383 / F2384 / F2411 can settle is settled before. Callers: `weekly_check.run` (whole stock, 9 s), the end of `ebook_meta.run_task` (new e-books; in a full run every book of the last 3 days), `main_fields.new_audio` (only the books of the same series are read, 0.4 s). WEEKLY_CHECK=false switches it off.
  F2470 'two works': two works of one language on one number (an addition in brackets is an edition, the volume number of an omnibus is no place: Elric). F2471 'year': a number no source gives, two years and more before the volume in front, and the row is in order without it; needs 3 proven volumes, silent when the proven ones step back twice (story order: Shannara).
  F2472 'beyond': behind the highest number of Hardcover, Audible or Audible's kept list, with a hole in front ('Lost Fleet' 8 - 14 go on without one). F2473 'sub-series': the sources count this number in a sub-series ('The Demon Soul'); needs 5 proven volumes of the umbrella and fewer than 3 volumes that agree (else it is another name: Shannara, Spellsinger).
  F2474 `ACCEPTED`: looked at and right, with the titles; another book on that place is shown again. Franchises with a fixed list (Star Wars) are left out.
  F2475 `vsi_numbers.py`: number of a Very Short Introduction by title + author (first letter and surname), only into an empty field, written by series_proofs1610 (its guard keeps it). A contradiction is only reported ('list'): 'Psycholinguistics' 757 at Hardcover, 773 in the list, where 757 is J.R.R. Tolkien. No second proof, so it stays.
  F2476 `series_watch2476.json`: numbers only the folder carries (106 entries). Each is asked at Hardcover every 35 days (longer than an answer is kept), the first time spread over 35 days, at most 30 per weekly check in one question. Confirmed: off the list. A NEW other number: a point 'folder', no change; the rules with proof read the same kept answers.
  Review 2026-12-26: 'beyond' is silent when the title itself says the number ('Hell Mode: Volume 9'); authors with an initial 'A.' (A. J. Ayer) and titles with something behind 'A Very Short Introduction' are found; 432 had a wrong author; damaged files and a failing Hardcover question cost nothing but that question. The watch does not see: a wrong number that is free, inside the row and in the order of the years; series with fewer than 3 proven volumes ('two works' still works there).
- F2450 - F2462 (live sample 2 of 26 December, 2026-12-26; tests/test_f2450_sample_two.py)
  F2450 rights, cover and production credits: whole last lines only. The (P) notice is kept before (`audio_year.keep_p2450`: 'p' in year_both.json with the ASIN 'pt'), else the proof of the recording's year would go with it. F2451 'Follow the author on ...', addresses. F2452 lists of the author's / series'
  books at the end. (review: 130 more books, 'The Expanse', 'The Wheel of Time', 'The Ender Universe', Orbit's 'For more from <author>, check out:', rows of titles with • - `RE_SURE`, `RE_BARE`, `RE_ROW`; the name under a quote never goes with them, a list of what is in the book stays.) F2453 `film_lead2453`: 'Tom Clancy's Jack Ryan: Ghost War is out now on Prime Video!'; a clause inside a sentence stays. F2454 `spoken`: 'listener' in an e-book's text; the word is changed or the one sentence goes, our text stays (no other source: ours is the longer one nearly always).
  F2455 `stray_records.why`: fewer than 30 votes at Goodreads and 25 times as many (60+) at Audible = a record never joined to its work. English only, no sets. The e-book asks with its audiobook's line (`twin_votes2455`).
  F2456 `recording_isbns.stranger`: Hardcover's editions without a publisher are typed in by hand ('War of the Noobs' got the number of 'Digging for the Truth'). Open Library is asked whose number it is, 50 per request, kept in isbn_owners2456.json: before one is taken, and once for the stock (state 'oi').
  A stranger = no name in common AND another title. No answer = nothing noted.
  F2457 the order only, and never against Hardcover's readers ('Cloud Atlas'). `rebuild_genres` has no votes: it moves only what the book does not already carry in front. An e-book is judged with its audiobook's votes, else the twin pass would turn it back. F2459 LitRPG on one of a pair -> both, found by folder or by title, author, series and number.
  F2460 'Royal Road' and 'Perseus Books' are no publishers; DAW has no number of Puffin's. F2461 `series_house2461`: another audio house than the ASIN's product goes when two or more volumes with the same narrator have Audible's and more than have ours (4 of 16; the rest is proven for neither side).
  F2462 the bare kind ('A Novel') as a subtitle goes on finished books and e-books, too.
  F2463 graphic_audio.py, dramas of other houses (Audible Studios, BBC, Random House Audio): 'The Wind in the Willows (The Wind in the Willows #1) (Unabridged)' kept its raw title, because `bare` did not know the '(series #n)' of a download - so `work` did not find the ordinary edition that is
  here. Without one: `drama_of` (title, subtitle, series of the proven product); who retold it ('In this retelling by Dina Gregory') is no author beside the book's own.
  Review (2026-12-26): about 510 old descriptions change. `texts_pass940` stops the tidying of old books at 80 % of the brake's limit in 24 hours (`BR.room`; about 6 days); before, the brake held the rule for a week and froze its books for 30 days. New books never wait.
  No rule: GraphicAudio sells long works in parts only, each picture says '1 of 3'; there is no picture of the whole, the one of part 1 stays.
- F2500 - F2507 (2026-12-26, open points of the checklist; tests/test_f2500_words_of_a_single_book.py, tests/test_f2501_names_genres_neighbours.py):
  F2500 `Check.paces` / `alone2500` (ebook_content.py, beside F2220): a single book under 60 % of the usual words per hour is an order for the chain when three or more e-books of the same author and reader give the pace and it has at most 65 % of their middle.
  'Savior' (Andy Peloquin): 57 %, nine others 101 - 109 %. Nothing goes to the review list.
  F2501 `one_person` (graphic_audio.py): one spelling per reader of GraphicAudio, the most frequent one; never with two middle names or both on one production. F2505 'Full Cast' only where nobody is named; `told`: names from 'Narrated by: ...' in Audible's text.
  F2502 'Urban Fantasy' is a strong genre (genre_order.STRONG): 'Literary Fiction' no longer stands before it ('Magic Strikes').
  F2506 `litrpg_series2506` (in litrpg_pass846): a volume's subtitle or text calls the SERIES LitRPG / GameLit ('the new litrpg saga') -> all numbered volumes of this author's series. The genre on some volumes alone proves nothing ('Cradle' 3 of 13, 'The Last Horizon' 4 of 5 are none).
  F2507 `seen` in between762 / in_step762 / neighbours762: F849 takes the other volumes' Hardcover books off the candidates, and they were missing as neighbours, too: no translation with German records beside it was found by its place ('Die Henkerstochter' #5, #6). Asked once more ('F2507|' in state 'nb').
  Review 2026-12-26: F2500 no order for a recording under 5 h or one whose text speaks of a bonus / second story ('Blockade Billy': 66 % of the pace, a second story nobody mentions); whole stock: 'Savior' alone, the next at 65 % ('The Light Fantastic'), limit 60 %.
  F2507 a candidate with two numbers in one Hardcover series is none ('Foundation and Empire' #2 / #4). Every numbered book held against its neighbours without its own record (1,600 books as if translated; the places come partly from our own kept records, as few series answers are kept): that was the only wrong book. With each candidate ALONE on the shelf (the right record missing at Hardcover) three Hornblower-like cases are wrong: a French volume filed under the number before, an omnibus at its first volume, both English books, which this step does not ask for.
  Measured, no rule: the year in the file's tags as proof of an older recording ('Small Steps' 2006 / 2023): 125 of 4,916 audiobooks have one between book and shop date, nearly all are a printed edition's. Needs Hardcover's audio editions with date and reader (not among the kept answers).
- F2520 - F2522 (2026-12-26, `franchise_place.py`, tests/test_f2520_warcraft.py): what was left of the Warcraft case.
  F2520 `leftover2520` (in `places2383`): 'Day of the Dragon' stood in 'World of Warcraft' without a number AND in 'WarCraft' #1; F2383 looked at books with ONE series only. Exactly two series, one without a number, the other with Hardcover's number of this book, one name inside the other, and the one without is
  counted here (five works with Hardcover's number of that series): it goes. Whole stock: this book alone, both editions; all others of the pattern (about 170) are Star Wars, which is closed. Discworld and Drizzt have numbers in both.
  F2521 `spelled2521` (in `series_spelling788`): 'WarCraft' (Audible's spelling of one volume; ABS keeps the first spelling of a name, `held_series901` as well) -> 'Warcraft', as two longer series names of the same authors here write it. Only capitals inside a word. The series OBJECT is renamed (PATCH /api/series), the books stay
  linked: no double, one journal line per library; the next Audible spelling follows `held_series901`. An undone rename, lock_series and a series you set by hand hold it. Review: an object that already has the name takes the books of the other one (never two of one name), one book each is no tie any more, a rename that failed is done in the next run. Whole stock: this name alone.
  F2522 the same as F2520 in `series_cleanup`, so that a new import does not get the leftover and a finished book does not get it back. Review: counted there is measured by Hardcover's numbers too (Audible's alone are no count), and a record of another title proves nothing.
  'Timeline' keeps 'A Novel': judged in every new version (`audio_rules1570`), not written, very likely (the file itself was not read; it was embedded on 2026-12-08 with this subtitle in ABS) because ABS puts the file's subtitle tag back into an empty subtitle (`file_tag_subtitle`). A dry run (rueckfall.sh) does not know the tags of the files and shows it as a change.
- **F2550 - F2552 (2026-12-26, pkg267; tests/test_f2550_reader_words_article.py)**: words in front of a reader, the article in front of a title.
  F2550 `abs_series.reader_name2550`: 'Narrated by / Performed by / Read by / Gelesen von / Sprecher: / Featuring / With ...' in front of a name goes ('Suicide Kings', 'Goblin Queen': the publisher's page has it in the list of names). In `narr_role650`, so the book step, the finished audiobooks
  (audio_rules) and the listening step have it; `first_run.people1430` before a new book is searched; `graphic_audio.reader2550` for the publisher's pages and what is kept of them. 'Read by the author' and 'Mit Shah' stay. 'the Full Cast Family' (Tamora Pierce's four 'Circle of Magic' books) stays: Audible's name of the troupe (F620).
  F2551 `abs_ratings.article2551` (book step, just before it writes): Audible's title differs from the present one by the article only. A missing article comes in ('Invention of Nature (Unabridged)', 40 files of the journal drop it; Audible invents one in 2), a present one is never taken off ('The Path of Daggers').
  Second review 2026-12-26 (owner: a book carries its original title, a 'The' that belongs to it stays): Hardcover alone took Audible's article away; in the stock it was wrong for 4 of 6 such works ('The Village of Noobtown', 'The Adventures of Tom Bombadil', 'The Taggerung', 'The Lords of the North'). Only F2552 takes one off; the
  book step then leaves its title alone (the journal's last write of the title is `main_fields`), so nothing swings.
  F2552 `main_fields.article2552` (stock, both editions together): Hardcover's title differs by the article only: Hardcover, the e-book's file, both covers (`cover_text.article2552`), the text and Audible are counted; three or more, an article only comes in when a cover shows it, and only goes with two sources more than
  against it. Whole stock: 16 works in question, 4 changed (Iron Dragoons, Duchess of Terra, The Dangerous Gift, The Path to Peace); 'The Taggerung' (Britain) / 'Taggerung' (America) stays.
  Second review 2026-12-26: an 'A' in front of the title on the cover is read ('A Wizard of Earthsea' counted as without one); covers without an article are one voice together, not one each.
- F2580 - F2584 (2026-12-26, tests/test_f2580_reader_authors_lists.py). No new journal sources:
  F2580 / F2581 `reader_author2580`, `ebook_authors2580`: 'Cosmic Queries' (Tyson reads his own book, Audible lists him as narrator only) went back and forth between Hardcover's credit and "narrators, not its authors". Such a reader stays an author when the e-book, Hardcover (role Author or none)
  or the description names him so; a professional reader (`READ1471` - `WROTE1471` >= 2) needs books of his own and Hardcover's explicit role 'Author'. A reader with books of his own is decided after Hardcover's answer (`late2580_`), no answer = stays. Same question in F666 and F674.
  Whole journal: 47 books where a narrator was taken out of the authors, all read, all right; no author missing today; one book would have lost him.
  F2582 `normalize_desc`, `graphic_audio.text`: ABS stores `<p><ul>...</ul></p>` as `<p></p><ul>...</ul><p></p>`; the module then took its own text for the owner's and wrote the other source's in every second run (The Blinding Knife, Beyond the Shadows: the only two books that swung that day).
  F2584 `abs_series.brand2584`, last step of `own_title810` (new and finished audiobooks, the stock pass for both kinds): 'World of Warcraft: Traveler' -> 'Traveler', 'Warcraft: Durotan' -> 'Durotan'. F574 / F2088 need the whole series name in front and F2088 leaves a title that is a series' name; here the book has a number in a series
  '<franchise>: <name>' that is called like the whole title or has another name behind the franchise. `_FRANCH810` only, not Dune, Eragon, Star Wars, Warhammer; the rest is one plain name (no number, volume, collection, 'Official Movie'), never the bare franchise (F2388). Whole stock: these three entries, nothing else.
  Second review 2026-12-26 over all kept Audible products: a rest like 'Tenth Doctor Novels', '... Tales', '... Chronicles', '... Adventures' keeps the franchise, and Sherlock Holmes is none.

  F2585 `brake._wave2585` (tests/test_f922_brake.py): every first run after a release goes with BRAKE=false (live.sh), so nothing was counted or held: 400 `desc_tidy940` at once (the pass' own limit per run; `BR.room` is open without the brake), and a wrong rule for titles would have gone the same way. A run with BRAKE=false
  now stops ONE rule that overwrites title, series, authors, narrators or ASIN of more than 100 old books (or 1 % of the library). The hold is 'hard': the next BRAKE=false run does not free it, only 'apply' on the review list (then no ceiling for 7 days); dropped after 7 days like the others. All other fields stay free in such a run.
  A wave you want in these fields (a new library module, `manga1950` had 268 titles) therefore needs that 'apply' once it is over the ceiling.
- F2560 - F2569 (2026-12-26, cover faults of the first run with F2360 - F2370: 28 new covers, 4 wrong; tests/test_f2560_cover_faults.py)
  F2560 `unsigned2560` ('Graveyard Shift'): the e-book file held the poster of the film (279 x 402). A picture out of the file below 500 px is taken only when title AND author can be read on it; the poster is on cover_refused.json, too. A poster cannot be told by its words
  (the drawn "STEPHEN KING'S" is not readable), and no rule by the format: 1.44 is a usual book.
  F2561 'READEYKENMOWARD': 'read by' in small print with a misread b (e, 8, h) names an audiobook ('The Library Policeman': an audio cassette as cover). All kept letterings of the e-books: one hit.
  Also there: 'adapted by' = the book of a stage play or a children's edition ('La Belle Sauvage' by Bryony Lavery), 'Copyrighted Material' as lettering ('One Second After': larger, in the corner, not where imprint1690 looks), 'Stream on tv+' = the edition to the film (`tie_in2362`), 'swiatowy' = a Polish edition ('Shantaram').
  which no longer takes the place of a cover that is only squat or narrow.
  F2562 `before2562`: the present cover is bad, no source has a better one, and the tool itself had put it in the place of another: that one comes back from cover_backup when it is clearly the better one (RANK2562, strictly better, so two pictures never take turns). Review: only when every source has answered, and never a picture somebody complained about ('bad' in the journal line of its replacement). The file's own picture of any size is no cover when neither title nor author can be read on it (Word's logo in 'Clear and Present Danger') or when it is a white page of text ('Sojourn'). Same rule for the file's own small cover (< 500 px) in place of another flaw than a wrong book, and for taking a wrong cover off: only when all have answered, or the third day in a row (`told_all_`).
  `volume2562`: the cover of the volume a story stands in (F1174) carries the mark of a stopgap, but it is a real cover: nothing small, squat or plain (`poor2279`) takes its place.
  F2563 `_cover_step742`: what the usual sources offer below 900 px asks the further sources, too, as in `cover_check763` ("Rutherford and Fry's Complete Guide": 288 x 500 taken, the print edition has 1500 x 2339); a long title of which most words can be read (`mostly2365`) and the author's name
  are enough there. `small_covers2362`: what was set small in the last 7 days goes first (at most 7 days old, not searched by the present search). 'cx' has a fourth value, SMALL2563: raise it when the search for small covers learns something, what was searched in vain is due once more.
  F2564 `_SET2564`: the listing of the run does not know a cover set in the same run ('The Books of Earthsea': set by cover_check763, a second later 'no cover', and 1000 px gave way to 500). A squat or narrow cover gives way only to one of 85 % of its height or 900 px.
  F2565 `right2565`: a picture taken off after a complaint about ANOTHER book, with our author's name on it, was the right one (review: only when the complaint reads '<another author> - <title>' and that author is not on the picture; a complaint that names no author says nothing): no longer banned, and set again when nothing larger is found.
  F2566 the offers in place of a cover with a strip are searched for one as strictly as the listed picture ('The City of Brass': the same picture with the strip was set in its place).
  F2568 `journal_last(key, 'cover')` always answered None (the field was not in the list of the kept ones): complaints counted as open for ever (so the right cover of Earthsea was taken off on 12-24), and the covers you chose in the web UI were not known to `_cover_step742`. Review: `chosen2568` keeps them in `cover_check763`, too (only a complaint by hand that is younger is about them), and a mere copy of the same picture ('cover_move') no longer hides your choice. Looked up in the journal: 10,148 cover writes, none of them a picture you chose by hand; 9 (7 audiobooks) came from a test run you applied ('applied:<date>'), all Audible's own. The same fault is still there for 'description' (one caller, `junk_language1590`).
  F2569 `same_words2569`: the same drawn letters are read differently in two sizes ('TueBoos' / 'THeBos'): line by line the same lettering is the same volume (`sibling2362`, `other_volume2366`); and the same picture as the present small one needs no readable title (`more_covers1697`, known).
  Why a trial and the live run differ: the trial had no pictures out of the e-book files, no cover_backup (the banned picture), and asked the listed covers without the daily portions; live, a listed book whose turn had not come went through `_cover_step742` alone, which knew fewer sources.
- **F2530 (2026-12-26): publisher and ISBN from the e-book's own copyright page.** `year_imprint.names(imp)` reads houses ('np': kind + name) and numbers ('ni': kind + digits, 'r' = the file's own record) off the pages kept for the year; ebook_content.json keeps them raw ('nv' = YI.NAMES; a new version reads again, old books only where publisher or ISBN is missing: due 'names', at night).
  `main_fields.page_names2530` (start of `publishers`, new books in their first run) fills EMPTY fields only: `page_house2530` (plainest statement first, two houses of one rank = nothing, no print shop / distributor / original of a translation), `page_isbn2530` (e-book before unlabelled before print; the record's number only inside the block of the book's own house; never one that another book or file here or another title at Hardcover has). Source copyright_page2530.
  Review: 'eISBN' is an e-book number; the line behind a number ('v1.1015', the file's version) is no volume of a series ('Apollo 13' lost its e-book number to the print one).
  Review: a page number is not written when Open Library has it on another book of this author that stands here ('Dark Abyss' prints the number of 'Rebel World', whose file prints none); 50 numbers a question, kept (`RI.ask_owners`), no answer = the next run.
  Review: the street behind a house is cut ('Oxford University Press 198 Madison Avenue'), 'A Division of X' names no house of its own, and 'first published by' one house beside 'published in Britain by' another with nothing plainer = two editions = nothing. Hidden check on 1,028 files: 208 publishers, 32 other than the stock (imprint / parent, other edition); 103 numbers, all of the right work.
  Measured, no rule: 'all other volumes have one house' is right for 1068 of 1110 books, but the open ones are just the exceptions (Noobtown 1-3 Harper Voyager, 4-9 published by the author). Most of what stays empty has nothing to find: Kindle-only books whose page names the author alone and that have no ISBN.
- **F2540 - F2542 (Graphic Audio imports, 2026-12-26).** `graphic_audio.aside`: a shop's explanation behind a series' name goes ('(Shadow Ops Prequel)'), a name in brackets stays ('(Full-Cast Editions)'). F2541: the owner's rule F87 ('Classics' only for a book first published before 2000) holds for Graphic Audio too: its genres come from Audible's shelves, where 'Fortress Frontier' (2013) is filed. A (C) line counts for GraphicAudio's own productions only.
  F2542 `lent_classics2542`: the same for an e-book without an audiobook that got the genres of its series ('Make Something Up'). A book of 1988 ('The Dragonbone Chair') keeps it: that is the owner's cutoff.
- **F2531 (2026-12-26): a print shop's mark is no publisher.** 'Independently published', CreateSpace, KDP ... (`RE_MARK2531`; not 'Amazon Original Stories') on an e-book gives way to the house its own copyright page names ('Mark of the Fool 2': Aethon Books), else it stays: of 137 only 13 pages name one.
- **F2532: a number another book's file prints.** `recording_isbns.pages` (start of run_task and page_names2530) collects what the files say about themselves; `printed_elsewhere` = wrong when the other file prints it as its own, this book's file was read and does not name it. 'The General of Izril' loses the number of 'The Witch of Webs' although Hardcover lists it there (then the other file's record has to agree);
  'Sand and Steel' keeps its own, which 'Death and Glory' prints by mistake. In `RI.why` as 'strong', so the ISBN step does not bring it back. Due 'names' at night: books with such a mark, and a book whose number another file prints (`contested`).
- **F2534: what a file may claim.** Numbers on a page with an excerpt in its first lines get the kind 'x' (seen, never used, but F2532 may not say that the file does not name them); a file that prints more than four numbers and whose record names another printed one than its 'e-book' line owns none (of 5,383 books 17 print more than four, 16 of them the formats and editions of the one book: 'Six of Crows'; without its own number a book loses the protection of F2533). 'Calamity' would have lost its right number to 'Firefight', which lists the whole series.
- **F2533: Hardcover's 'audio' against the file's own page.** `RI.not_a_recording` (in `isbn_pub_step755`): an edition filed as audio without a length and without an audiobook publisher counts as print when this book's own file prints its number
  ('Monster Hunter Siege' 9781481482554, Baen). Found by the second stock pass: one step filled the number, the other removed it.
- **F2543, F2544 (Graphic Audio, 2026-12-26).** `graphic_audio.aliases`: one row, two names: the publisher (and the covers) say 'Nekropolis', Audible 'Matt Richter'; a volume both number alike ('Meet Matt Richter' #1) proves it, then the unnumbered pages (#0.5, #2.5, #3.5) take the publisher's name with Audible's number, volumes read before follow in `rows_follow`. Numbered apart = a wider row, no alias ('The Reawakening Trilogy' #1 = 'Shadow Ops' #4).
  F2544: a series both name and neither numbers is written without a number ('The Reigateway to Another World': 'Warlock Holmes'); Audible's 'Volume 1' is a number ('Heroes Road').
  F2545 `old_values`: books whose written values these rules decide otherwise are looked at once in the next full run ('vals' = VALUES2545), not after 90 days.
- F2620 - F2622 (2026-12-26, package 275):
  F2620 `hand_covers.py`: a cover uploaded in ABS or picked in ABS's own cover search is not in our journal, so nothing protected it. Proof = the time of the cover's file ('Last-Modified' of /cover?raw=1): no write of ours within 5 minutes, younger than our last write (or, without one, than the import + 1 h), not at the book's `lastScan`, not one of more than 25 within 20 minutes, not the picture inside the e-book file, not older than our first journalled cover. ABS's `updatedAt` alone is no proof (every value write moves it), a fingerprint of the picture alone neither (it does not say who). A chain replacement leaves file and time alone. An upload of ours without an answer counts as ours.
  Such a cover stays in all steps (chosen2568, cover_writes853, the audiobook step, Graphic Audio, manga) like one chosen in the web UI; replaced only by the owner's own ways (sources applied:*, manual*, review*, book_page*) or after a complaint written by hand that is younger than the picture. When ABS cannot say who set it, it is not replaced in this run.
  Stock 2026-12-26 (10,919 books): 346 files of a foreign time, 305 of them two mass events (moving house 11-19, restored e-book covers 12-20), 6 the e-book file's own picture = 35 of the owner's (Audiobooks 34, Non-Fiction Audiobooks 1). Overwritten in the past: of 47 + 3 comparable pairs with a foreign picture in between one can be the owner's ('Fool's Errand', replaced 11-28, both designs nearly alike), two were foreign-language covers; pairs without a backup cannot be told.
  F2621 `pulse.py`: the last three full runs were silent for up to 631 s (authors: further sources), 240 s (before Graphic Audio), 115 s (start of the e-books), 86 s (titles and authors against Hardcover), 66 s (audiobook covers), 112 s (manga / Graphic Audio authors). The thread closes all of them, also ones not known yet; the loops named there say n of m and the time left as measured (from three done and 10 seconds on). A record kept back in a book's buffer is no line.
  F2622 `text_ours2622`: `journal_last(key, 'description')` always answers None (the field is not kept), so in junk_language1590 our own Hardcover text counted as a witness of the language. Keeping the field would have said 'ours' for nearly every book (rating lines); now only a write that changed the TEXT counts, an owner's later text is his.
  Review of F2620: (1) every upload of ours notes its time BEFORE it goes out (`begin`): a run that was stopped between the upload and the journal line left a picture of ours that counted as yours for ever. (2) `updatedAt` older than the file = written past ABS (10,904 of 10,904 covers have a file older than their entry): a metadata folder restored from a backup is no choice; ABS does not notice it, so `seen` never showed these books and each kept its picture for ever. PROBE books beside the new ones tell a restore also when a value was written since. (3) An error page (HTTP 500) is no 'no cover': asked again. (4) An empty listing forgets nobody.
  Not told apart (rare): a restore that keeps no times of a few single books, with a value written by ABS afterwards; a cover ABS took out of an audio file after losing it, when two scans came between two runs.
  Review of F2621: `stop()` with the summary, and no lines in the import runs (ONLY_ITEMS, EBOOK_ONLY).
- **F2650 - F2654 (2026-12-26, pkg278, tests/test_f2650_label_behind_the_title.py).** 'The Sundering:: World of Warcraft: War of the Ancients, Book 3' came through its first run unchanged as 'World of Warcraft' #3. Cause: Audible calls it 'World of Warcraft: War of the Ancients - Book Three'
  with the subtitle 'The Sundering'; F2382 turns that round only when another source has that title, and the file's title was not recognised with the label behind it (the folder is called like Audible's label). The doubled colon was not the only cause.
  F2650 `franchise_place.seps2650`: '::', ': -', ' - :', a separator at the start or the end, empty brackets. At the start of the book step, in `own_title810` (stock, e-books) and in `abs_update` (nothing writes one). Stock of the four book libraries: none.
  F2651 `tail2651`: '<title>: <series>, Book N' -> title, series, number; only a series the book or the library has. F2652 `place2652`: it beats the same number on the umbrella; not Audible's own series, not Hardcover's place in the umbrella ('Exile'). In `judge`, so in the first run and in the stock pass.
  F2653 Hardcover is searched with the title before the label (`hc_target_titles`). DO NOT cut a title whose own series has another number than the label.

- F2630 - F2645 (2026-12-26, live sample 3, tests/test_f2630_sample_three.py). New journal sources, all in `brake.EVERY_RUN`: `text_owner2630`, `isbn_owner2634`, `light_novel2640`, `apostrophe2641`, `subtitle2644`, `thin_rating2645`.
  F2630 / F2631 / F2633 `text_owner.py`: volumes of a '(Web)' series with volume 1's text, a text that shares nothing with the audiobook's AND shows whose it is, catalogue lines. Own text (audiobook, Hardcover) or empty; a foreign text or an advert stays until there is an own one ('Three Men on the Bummel').
  A text a publisher gives a whole series stays. F2632 `text_ends.RE_ENDS2632`: ten more kinds of advert at the end ('Don't miss X's new book ...').
  F2634 - F2636 `recording_isbns.py`: `ask_owners` asks Open Library for EVERY number once ('ow' in the e-book state), the 4th field of isbn_owners2456.json is the publisher. `stranger()` no longer believes a card whose 'author' is our publisher, whose house differs from our own kept edition's, or whose number our title has as an e-book of a
  named house at Hardcover; it does believe it over a kept print edition of the SAME house ('Awakener' with Games Workshop's number). `edition()`: large print, cassettes, book club (0-7394), Dutch / Polish / Chinese ... numbers on English and German books (not English houses abroad: Magic Dome), retellings ('Classic Starts').
  `audio_strangers()`: the same for the print number of an audiobook, also when Hardcover's lists have it only at another book. Large-print houses and Books on Tape count as audio publishers on an e-book (`RE_AUDIO_PUB755`).
  F2636 `pairs()`: publisher and number of two houses (known groups, F1164), the number was written by this tool, and Hardcover's kept list has an e-book edition of our publisher's house -> its number (`isbn_pair2636`). The publisher is the file's own word and stays.
  F2637 - F2640 `genre_order.py`: Science Fiction before Fantasy with Space Opera / Hard SF, in front of everything for Star Wars; no Historical Fiction beside Traditional Detectives; another main kind in front only when Audible has it AND readers name it twice as often; Light Novel and LitRPG for the whole series (`series_marks`).
  F2641 (owner): one apostrophe, the straight one. `abs_series.apostrophe2641` in `abs_update` (every source), `apostrophes2641()` for the stock, `series_spelling788` renames the series objects. `ebook_meta.fold` makes 'Howl’s' and "Howl's" the same (they were two keys). Quotation marks and the letter ʼ stay; files and folders are not renamed.
  F2643 (owner's answer to the Drizzt question): `OWN_SERIES2410 = True`, the 29 series entries set by hand get the sub-series added behind them, main series and number stay. `labelled2643`: a sub-series only the subtitles name (Chainfire Trilogy, The Last Chronicles of Thomas Covenant, Light / Shadow of Terra), two volumes at least, Audible's own number
  before the subtitle's. The subtitle goes only when the row stands there, once, also when the file has it as tag. One book alone is no sub-series here: The Sundering, Book of Dust, NPCs Lives stay as subtitles.
  F2644 `nf_subtitles2644`: non-fiction without a subtitle gets what the kept Hardcover record has behind our title. The edition an audiobook reads out ('Dunkle Edition') is not given to the e-book.
  F2645 `stray_records.thin2645`: no Hardcover line of a stray record (5 votes at most and 2,000 times as many at Goodreads, or 20,000 times as many), English only.
  Review of the package (F2646 - F2649), new source `page_isbn2646` in `brake.EVERY_RUN`:
  F2646 `recording_isbns.own_numbers`: the number on an e-book is refused or nobody knows it as this book's, and the file prints another one as its own -> that one (90 in 24 h). `own_page`: the file's own page is the first witness, neither `stranger()` nor `edition()` takes its number away; `by_page`: nor does `pairs()`, and it chooses between
  two numbers of the publisher's house. The file's record ('r') is not the page.
  F2647 `genre_order.heads` / `ebook_meta.genre_heads2647`: the kind of book that stands first is that of most volumes of the (first) series, audiobooks and e-books together. A rule that would put another kind in front does so only with the series; three volumes and three quarters of them bring the odd volume along when it has that genre.
  No genre is added. 'The Dark Tower' is Fantasy first throughout. Star Wars and Warhammer keep their own rule.
  F2648 a Thriller under Fantasy AND Supernatural / Paranormal at Audible is a fantasy book (`eerie`); readers' 'Dark Fantasy' counts as Fantasy when they name no plain one (`sums`: 'The Drawing of the Three' had lost its Fantasy).
  F2649 a book whose text was taken off is asked for at Audible in the same or the next run, not after 60 days (`text_owner.asks`). A subtitle that only names the sub-series also goes when that already stands in the series field (`series_places.stands2649`), never without it.
  Years: an audiobook first shows the book's year ('book_year') and gets the release year at the end of the same run (`audio_year.run`, before the file is embedded): 'I've Been Killing Slimes' 13 2020 -> 2026 five minutes later. Nothing to change.
- F2590 - F2599 (2026-12-26, first_proofs.py and ebook_meta.py, tests/test_f2590_no_book_titles.py): the third sample of 100 raw imports. Counted on 284,687 Audible products, 30,172 Hardcover books and the stock (no stored title changes).
  F2590 `says_no_book2590` / `real_title2590`: a title has to say more than the series row. 'Nancy Drew 55', 'Hell Divers V', 'Doctor Who', 'The Princess Diaries, Volume I': when Hardcover's or Audible's whole title has the book's own name behind just that label (same number), it is written (`clean_titles_pass879`, source `clean_title879`); a franchise keeps
  its whole title; an omnibus that does not begin with volume 1 is not called like the row ('Guardians of the Flame: To Home and Ehvenor' #6-7). Guard in `abs_update`: no source cuts a title down to such a label when the part that goes is the name (the subtitle may keep it). Not: light novels, rows whose other volumes here are called 'label N', lines about the book (`RE_LINE2590`). About 1,900 stored titles say no more than their row and are right: no witness has more.
  F2591 `line_title2591` / `write2591` (source `volume_name2591`): Audible's line below 'Das Lied von Eis und Feuer 04' is the volume's name when two other volumes have a different line each. It reads the author's other products of the same answer (`every` in `audible_books829`), as F2594, F2596 and F2598 do. One line alone is not told from an advert. Never with 'Vol.' / 'Volume' in the title (light novels).
  F2592 `raw_rest2592`: '<the source's whole title> tfw-3-6' -> the source's title. F2593 `range_title2593`: 'The Murderbot Diaries #1-4' in the row #1-4 -> the edition's own name, else 'The Murderbot Diaries'. 'Artemis Fowl Boxed Set: Books 1-5' stays.
  F2594 `co_author2594` / `write2594` (source `co_author2594`): a further author needs Audible's product of this book AND another record of the title in the same Hardcover search (HC_CACHE 'co'). Audible alone: 292 names, many translators, illustrators, publishers. F2598 in `translators2444`: the reader of Audible's recording of this very book is no author of the e-book
  (not a relative, not somebody Audible calls an author elsewhere, not a cast). No rule for an editor or illustrator without a role in any answer (Louis Landa, David Roberts, Caroline Opheys).
  F2595 `label_sub2595` in `abs_update`: 'Bibi Blocksberg Hörbuch' is the series and the shelf, no subtitle. F2596 `first_volume2596` / `write2596` (source `first_volume2596`, `series_step732` keeps it): a series called like its first volume is one when Audible sells a further volume; `number_pass880`: 'Expanse Box Set Books 1-3' without a number is #1-3.
  F2597 `usual_name2597` and `one_person2574`: of the two forms of one person the one on more library books stays, then `KNOWN2574`; 'Francois Voltaire' alone is 'Voltaire'. F2599 `edition_sub2599`: the edition found by our ISBN / ASIN brings its subtitle in the same question (HC_CACHE 'se'), used by `write2436` when no other source has a line.
  F2653 Hardcover is searched with the title before the label (`hc_target_titles`). `ebook_match._meta` pairs and compares an audiobook and its e-book without the label ('The Sundering' was refused with title 0.39).
  `hc_audible_crosscheck` takes Audible's subtitle for the title when Audible's title is only a label with the same number.
  F2654 `ebook_meta.label2654`: the same for the e-book, first of all rules in `_fields_all733`: at the first look and, by F1565, over the finished e-books after each program change.
  DO NOT cut a title whose own series has another number than the label.
- F2579 (2026-12-26, 'Catriona' swung in one run: F2578 took the misspelt author away as reader, `file_narrator873` wrote him back from the file's name): `audio_rules.readers2579` is the one question 'may these names be the readers here?'. `abs_update` asks it for every automatic writer of `narrators` (not for your own values, not for `spoken_narrators`, which has heard the name).
  The harness had not shown it: its items had no audio files, and the audio half and the e-book half ran apart. `sc/rueckfall.py ebook` now judges the audiobooks' readers first and gives each audiobook the file name of its folder.
  `pulse.STEPS`: the progress line names the function the main thread is in, not the last label that was set. A new long step belongs into that table.
- **F2680 - F2681 (2026-12-26, pkg281, tests/test_f2680_classics_place_and_lone_year.py).**
  F2680 `series_genre_fill`: 'Classics' of a modern book is dropped BEFORE the rebuild from Audible's categories, not after it: it had filled a list of six and pushed the last genre out ('Circe': Hardcover's 'Mythology' written and taken off at every look).
  F2681 `year_source.ol_doubt2681`: Open Library ALONE (`year_ol697`) gives no year when its answer is another title ('The White Wolf's Son' for 'The White Wolf') or only the name of a biography's subject ('Stephen Hawking' 1991 is another book than 'His Life and Work', 2012): the year that stands there stays. With Wikidata's or Hardcover's agreement nothing changes.
  Review: the library pass (`year_backfill690`) asks F2681 as well. F2682 `refused_year2682`: a year this same answer wrote before goes back to the one that stood there, when Hardcover or Audible's release names that one ('The White Wolf' 2005 -> 2022, source `year_ol_refused2682`); without such a witness it stays.
- **F2685 - F2689 (2026-12-27, pkg283, tests/test_f2685_roles_rows_comics.py).**
  F2685 `role_proofs.Proofs.names`: `remove_role_credits` took real authors off an anthology in every run (they are 'Contributor' elsewhere and stood in role_credits.json; Audible's list protected audiobooks only). Not taken off: who was added with a proof (`co_author889`, `anthology1351`), who stands at the audiobook of the e-book, who is named in a chapter ('"Hunger" by ...'). `hc_learn_roles` no longer learns 'Contributor' (of an anthology) / 'Writer'.
  DO NOT take Audible's plain author list as a proof for an e-book: the illustrators of the light novels stand there like authors.
  F2686 `twin_rows`: a book with nothing but the franchise umbrella ('Star Wars') takes its place in the numbered sub-series when the other kind of the book stands there or its own Hardcover record names it, other volumes are here and the number is free (source `twin_row2686`); `kept` stops `twin_up1092` from copying the bare umbrella over it.
  F2687 / F2688 Graphic Audio: the words in front of a title are cut only for a series that is written; for a comic only writers the file or the folder names (the product lists artists and colourists like authors).
  F2689 `OTHER2689` in `film_lead2453`: 'OUT APRIL 2025! The iconic bestseller <i>Another Book</i>, ...' as the first sentences of a text goes, when the rest does not name that title.
  Review of pkg283: only the whole word 'Writer' / 'Author' is no role ('Foreword Writer', 'Contributor/Translator' are), 'Contributor' only on a record with five of them or more (an anthology): alone it is the illustrator of a light novel (`test_desc.py`, Tsukasa Kiryu). A chapter 'Pictures by ...', 'A Note by ...', 'Preview: ... by ...' proves nobody, neither does the audiobook of a light novel, nor anybody for a name in side_credit868.json.
  `twin_rows`: '(Part 2 of 2)' is another piece than part 1; two books that name the same free number both stay without it.
  Comics: who drew it (text, or Wikidata with a trade of the comic, `RE_DREW`) is not the author as the file's only name either; another name takes his place only when it is known to write, else nothing is written. A series that Audible AND the publisher name without a number is written (F2544), so the title is cut in every run ('The Mask'), not whole in the second.
  F2689 cuts only words of praise around the title and a year from 2000 on; a sentence that tells something ('..., the thrilling sequel to <i>X</i> follows ...') stays.
- **Review of the final check (2026-12-27, pkg284):** every book of the library asked again with one witness less (no Audible, no Hardcover, no folder, no other book here): a folder that names the file, the edition or stands in another writing is no title (F2660: 'Artemis Fowl Movie Tie-In Edition', 'ヘルモード'), and a series in another spelling is not 'only the file's' (F2672: 'Green Town' / 'GreenTown').
- **F2660 - F2678 (2026-12-26, pkg280, `final_check.py`, tests/test_f2660_final_check.py): the final check.** Control sets 8 - 11 (foreign books) stayed at about 9 % faults, always of new kinds. So the finished book is asked general questions once every other rule has had its say:
  `main_fields.new_audio` (after F1500, before the embed) and `ebook_meta.run_task` (after `last_look2280`; new books of the run, in a full run all books of the four libraries). `QUESTIONS` is the one table: (rule, field, question, function); a new question = one function + one line. A function gets a
  `Book` (now, raw = first old value in the journal, folder, kept answers of Audible / Hardcover, the other books here) and answers None or (field, value, why); value None = doubt: nothing is written, `final_check2660.json` notes it. No requests.
  Title: F2660 names only its series, F2661 no source / file / folder has it, F2662 subtitle or list of contents behind it, F2667 series and number in it but not in the row, F2671 series words, number, kind or a release's mark beside it, F2666 the volume's number has gone everywhere.
  Series: F2668 gone although import and source agree, F2672 only the file knows it, F2674 twice, F2678 '(abridged)', '- Hörbuch' in its name, F2675 number that nobody has / a set as volume 1, F2676 number only in the title, F2665 number gone. Subtitle: F2663 third language, F2664 label of the own series, F2677 'Unabridged', F2673 only a kind of book. Authors: F2669 name of the series, F2670 turned round.
  Journal source `final_check2660` (brake.EVERY_RUN, swings.PROOF 4). What it took away is refused to every other step (`refused2660` in abs_update, filled by journal_last / journal_change); your own write or an undo ends that. Locks, your values and settled values (guard867, SP.guard) win; only F1500's number (NUMBER880) gives way: another language is no other book. A series name that is known in small letters only (Hardcover's kept place) is not written.
  Proof is always two witnesses that do not come from each other, or the title itself. DO NOT let a question decide on the folder alone when the title carries a volume and the series has other books here (light novels: 'Ascendance of a Bookworm: Part 5, Volume 12'), DO NOT cut an article somebody has ('The Tropic of Serpents'), DO NOT number a series that is kept without numbers ('The Cosmere').
  Before a new question: run it over the stock and the kept products; every change must be a fault. Stock 2026-12-26 (10,379 books): 0 changes, 12 doubts; 260,303 kept Audible products as finished books: only faults (labels, '(abridged)', 'Unabridged').
  Measured on 26 kept runs (dev3 - dev11, probe3 - probe7, control sets 1 - 11; faults and right values of the tables): 50 of 129 listed faults in title, authors, series and subtitle repaired (2 more changed, but not to the exact value); every change was read, none made a right value wrong. What stays has no second kept witness: people credited without a role, Hardcover's own wrong names, a file whose title no source knows. DO NOT cut '<series>. <rest>' in general ('Im Namen des Ordens. Die gesamte erste Staffel').
- **F2710 - F2715 (2026-12-27, pkg286, tests/test_f2710_dramas_of_other_houses.py): dramas of other houses in the library Graphic Audio (Audible Originals, Random House ..., `kind` 'other'), and two first-import faults.** No new journal sources.
  F2710 `graphic_audio.genres2710`: the kept genres of such a drama were not looked at ('Audiobook' stayed: `canonical_genre` gives unknown words back). Now: each by the library's name, 'Literature & Fiction, Horror' taken apart, words of the form (FORM2710) out, and Audible's categories of this product (`ladders`) come to them. All settled dramas came out unchanged.
  F2711 `drama_of`: a file that carries 'title: subtitle' in the title ('Arkham County: An Audible Original Drama', 'A Crazy Inheritance: Ghostsitter 1') gets the title alone when Audible has the very two parts; a subtitle that is only series + number is not written; only another case than Audible's ('The War of The Worlds') is no reason to change ours.
  F2712 `junk_rows`: a series without a number that is a genre, an audience or the form ('Adult', the file's tag) and stands neither in the importer's folder nor at Audible goes. RE_GENRE2323 (all libraries) knows these words now, too.
  F2713 `cut_text2713`: the file's text (its tag, or the beginning of Audible's) stays only while Audible has less than a third more: 'Alethea' 237 -> 1,334 characters. DO NOT compare without that proof: a text the owner typed would go, also one that goes on behind the tag's.
  F2714 `RE_MS2714`: Ms / Mr / Mrs / Miss in front of a full name goes from readers only when the plain name is a reader's here or in the kept products ('Mr. Creepy Pasta' is a stage name, 23 such readers), from authors only when the plain name stands beside it ('Mrs. Humphry Ward' is her name). name_key and person_key871 ignore it, so Audible's 'Ms Kim Mai Guest' does not come back.
  F2715 (`final_check.title_extra`): 'Readyman 01 - Black Autumn' in the folder 'Black Autumn/01 - Black Autumn' with #1: folder title, folder number and series number say the same, no source has the long form.
  F2716: `RE_FORM` cut 'Full Cast' out of the middle of a phrase ('Ender's Game Alive: The Full Cast Audioplay' -> 'TheAudioplay'); in front of another word it stays, and `drama_of` heals what was written. Of two numbered rows of Audible the one the importer's folder has (name and number) counts: 'The Ender Saga' #1, not 'The Enderverse' #6.
  F2717 (`final_check.series_dot`): a series ending in an abbreviation keeps its last dot ('The Rise and Fall of D.O.D.O.'): a folder cannot end in one. Only when a source or the title has it. F2718 (`subtitle_world`): a subtitle that is only the book's own franchise and up to three words ('World of Warcraft: Shadowlands') goes; a franchise = a listed one,
  or a series three writers or more have books in here.
  F2719 (`title_names_nothing`): 'Punish the System: Book 1', 'Heaven Fall: Book 1' -> the series' name, also when Audible and Hardcover write the label: only volume 1, only 'Book' / 'Band', and only while no other volume here carries such a label ('Azarinth Healer: Book One' beside 'Book Two' keeps it; light novels and 'Volume 1' always do: F1916, F2020). When such a volume arrives later, volume 1 gets its label back, if its file and a source write it.
  Looked at, no fault: 'Kiki and the New Magic' showed 1993 for 12 minutes: a rule writes the first publication,
  `audio_year.run` shows the recording's year at the end of the same run (F1990); no audiobook in ABS was left with the book's year.
- F2720-F2723 (`graphic_audio.house` / `made` / `own_house` / `drama_of`, `final_check`): 'The Hitchhiker's Guide to the Galaxy: The Primary Phase (Dramatized)' (BBC) and 'Halo: The Fall of Reach (Full-Cast Dramatized Adaptation)' (Simon & Schuster) got the publisher 'GraphicAudio'.
  F2720: 'dramatized' in a title proves GraphicAudio only when Audible names no publisher; the publisher's rounded hours need two names of the cast or its own mark (RE_SHOP). `own_house` turns kept answers round when the state is loaded, without a question. F2721: the words in front of a drama's title go only when they are the written series
  ('Halo'), else the title is whole ('Hitchhiker's Guide (radio plays)' is another name). F2722: the subtitle 'Dramatized Adaptation' on a drama of another house only when its product says so. F2723: 'Dead Tired 1' -> 'Dead Tired', as F2719: only volume 1, only while no other volume here has a number or label in its title. `RE_NOBOOK2723`: a source's subtitle that tells the kind of book ('Kadaver 1' - 'Zombie-Thriller') never becomes the title (F2660).
- pkg289 (285 + 286 + 288 merged): F2709 asks Wikidata also when Hardcover's roles say 'Illustrator' (Shaun Tan and Chris Riddell draw and write). `final_check.others_cut` keeps F879 from cutting 'and Other Stories' (F2730) again. F2700 also when the title names volume 2 first.
- **F2690 - F2709, F2730 - F2732 (2026-12-27, pkg285, tests/test_f2690_control_set12.py): the faults of control set 12.** Six new questions in `final_check.QUESTIONS` (source `final_check2660`), one repair of the Hardcover match, one of the dramas' genres:
  F2690 the file is a set of three works and more ('The Cat Who...: Could Read Backwards; Ate Danish Modern; ...'), only the first was left: its own title back, the list as subtitle. F2692 a number twice behind the title ('Virgin River Books 1-4 1-4'), a source has it once.
  F2691 a series taken off as "single novel", though Hardcover counts three volumes or more ('Fallen', 'Poison Study'): back; #1 only when Hardcover gives #1, the place is free and the book is no set. F2693 'Kristan Dennermann 1' below Audible's German title without a series row is its series and number
  (6,642 such lines beside a row: 93 % the same name and number, 5 % the same number under a longer or shorter name, 1.2 % another number); fiction only, not 'Staffel 1', 'Ein Miss-Fortune-Krimi 8'. DO NOT do this with English lines ('The Old Testament 19'). F2694 two sentences of the cover behind the title of a German thriller ('Die Touristin. Diese Insel ist ein Traum. Und ...') go into the empty subtitle.
  F2695 a real subtitle of a non-fiction e-book was found and not written: the book stands among the novels and Hardcover has no votes, so F2327 / F2436 did not trust the line, or `fields_step733` cut it off the file's title and it went nowhere. The file's own line, or two places with the same line, or one place when the genres say
  non-fiction. DO NOT write it for a novel ('Threshold: Stories from Cradle'), a label, an advert, or when two places have different lines.
  F2696 `hc_acceptable`: the hit on our own ISBN / ASIN was refused when Hardcover's title carries the subtitle ('438 Days: An Extraordinary True Story ...', score 0.40; 'SPQR', 'Longitude'), and the title search took another record (year 2016 for 2015). Main title exactly ours, author ours, no volume behind it, no series' name: 0.9.
  F2698 an e-book without a language: its title's own words ('mit', 'und' / 'the', 'of', only one of the two languages) say which Audible is asked (`genre_audible825`) and how the final check reads its lines. The field language is not written from that.
  F2699 'Blood Ties (World of Warcraft: Midnight)': a series of this library in brackets behind the title is the series (no number), not the title. Shared world (three authors here) or this author's own series; Star Wars and other franchises only leave the title.
  F2700 'Dragonflight / Dragonquest': Hardcover's 'Pern (Chronological Order)' #16-17 became 'Pern' #16-17, but the library counts as published. When every work in the title is a volume here, the set has their places (#1-2): always the count the single volumes have in this library, never a source's. DO NOT drop the number without that: 'The Chronicles of Narnia' #1-7 is right in every order.
  F2702 'A Mage Errant Anthology (Mage Errant)': the series in brackets leaves the subtitle and is written when a source has it, too. F2703 'Stevan Paul (Hg.)': the note leaves the name. F2704 an ISBN hit 'Doctor Who: The Twelfth Doctor, Vol. 6' is volume 6 of our 'Doctor Who: The Twelfth Doctor (Titan Comics)'.
  F2705 (in F2660) a title 'Doctor Who' whose source goes on 'The Twelfth Doctor, Vol. 6: Sonic Boom', our number: 'Sonic Boom'.
  Control set 13: F2706 brackets behind the title that say what the series row says go without any source ('The Blood of Olympus (Heroes of Olympus Book 5)'). F2707 'Fyodor Fyodor Dostoyevsky', only when the single form is an author here or at a source, or a writer at Wikidata without the doubled form (57 kept products: 'Yuen Yuen Ang', 'Jay Jay French', 'Edwin Abbott Abbott' are names). F2708 a list Audible cut off ('..., The'): the whole line of another source, else without the loose word.
  F2709 the cover artist credited without a role is no author: two volumes or more here by the common author without him, no other book of his here, and known as an artist (Hardcover's kept roles, else Wikidata, artists2709.json). DO NOT drop him on role_credits.json: it holds writers of forewords, too.
  F2730 (owner) 'and Other Tales / Stories' belongs to the title ('The Foundling and Other Tales of Prydain'); `ebook_content.measure` (F2221) compares such titles without this end: one edition may still have it in the subtitle. F2731 'An Oral History', '... Biography' are real subtitles with three words, too. F2732 `first_credits.filled2732`: Hardcover's stub 'Legacy' (5 readers) beside 'Legacy: What the All Blacks ...' (58) by the same author.
  F2701 `graphic_audio.relinked2701`: F1375 for the dramas. The listing had 'Michael Anderle, Martha Carr', the book itself and the publisher the other order, so nothing was written. Linked again once per order (`links` in the state).
  F2697 `graphic_audio.space2697`: Audible has one shelf for both; a drama whose text plays in space and names nothing of magic is Science Fiction ('The Bezoar of Kings'). Only this library: in the others 'galaxy' stands in adverts and in fantasy, too.
- **F2744 - F2749, F2751 - F2754, F2756, F2757 (2026-12-27, pkg292, tests/test_f2744_control_set14.py): the faults of control set 14** (foreign books: no wrong book, author or reader; titles, one row, one subtitle). Each rule was read over the 260,000 kept products of Audible.
  F2744 (in F2660) 'The Green Princess Trilogy' - 'Fallow, Book 2': the volume's name stands before the source's number, and the number is the row's. DO NOT for volume 1 ('A Darker Shade of Magic' - 'Shades of Magic, Book 1') and not for a line that says what kind of book it is. F2745 (in F2662) a source with title and subtitle in one is no witness against the split when its own line is only the series, or when it has the subtitle once more beside it. F2746 `set_first`: the series' own collection with its works below is never volume 1: '1-3' for a trilogy with three works, the works' own places, else no number.
  F2747 `title_case`: 'Atomic habits' only when a source writes the word large or the book's own subtitle does and is written large throughout ('dplyr' stays). F2748 `subtitle_small`: only a line with EVERY small word large. F2749 `small_words795(title, known)`: 'The' stays behind an owner ("Jeff Wayne's The War of the Worlds") and behind 'and' when both halves are titles of the same author here and the first is no series ('Artemis Fowl and the Arctic Incident'); abs_update leaves 'and The' to spelling_pass790, which knows the library.
  F2751 `title_form`: '- Das ungekürzte Hörspiel' and a season's Roman numeral a source names leave the title.
  dev14: F2752 'A Pop-up Book' and F2753 '(Originally published in the anthology ...)' are no subtitles. `title_behind`: F2754 a line that tells the kind of book behind '|', F2756 the book's own subtitle at the end of its title with only a blank before it ('Sherlock Holmes: A Study in Scarlet' stays), F2757 'Franz Kafka, Die Verwandlung' (only before an article, never 'Malcolm X, The Life ...').
  Review (pkg295, read over 195,600 products): a line that only names the row ('The Iron Druid Chronicles, Book 2') is no title for F2744. F2745: when no source has the part before the colon alone as the title, the split needs three words behind it, and none before a brand or line, the author, or inside quotation marks ("Carl Weber's Kingpins: Miami", 'Trish Hinde: Not My Fault' stay). F2746 leaves a row that is itself named like a set ('The Agatha Christie Collection' 1). F2757: a line that needs the name keeps it ('Vincent van Gogh, The Letters').
  Left alone: 'The Memory Illusion' without subtitle (Audible's recording has another line than Hardcover: two editions, and F2695 takes neither), 'Murderbot Diaries' without 'The' (Audible and all 16 volumes here write it so; one new book must not open a second row), the year 2008 of 'When the Earth Had Two Moons' (no ISBN, no imprint), subtitles that advertise an edition ("Shakespeare's Last Play").
- **F2770 (2026-12-27, pkg293, tests/test_f2770_series_of_another_author.py): missing volumes only from a list that is proven to be this series.** R. A. Salvatore's 'Homecoming' (1-3, complete) got the volumes 4 and 5 of Orson Scott Card's: the only list of a name (or the fallback of F336) was taken unseen.
  `missing_series.proof`: 2 = the list holds one of our volumes (ASIN, or title by the same author), 1 = its author is ours, 0 = nothing. Without proof no gap; the series stands under 'unchecked' in reports/missing_in_series.json (list, list_author), in the log and as '?' on the series page. DO NOT put it into 'checked' ('Complete').
  The volumes of a kept list carry 'author' now (response group contributors; `list_fresh2770`: lists without it are asked once more, all in bulk). The last entry of a series (F165) is not kept when its gaps came from the unproven list: a dead second list says 'unknown' in every run. The e-book gaps (`ebook_series_gaps730`) use the same proof; a gap has its own 'author' (ebook_content F1540 reads it). The calendar follows the report.
  F2771 (tests/test_f2771_title_in_another_series.py) `missing_series.ours`: a kept Audible list with the TITLE of our book gives it a number, or keeps one, only when that volume's author is ours ('Ascension' stands in eight series here). Used by F1500 (`said_`), F2152 (`_witness2152`), F1524 (`first_number1524`), F1414 (`zero1414`) and `series_by_membership`; our very ASIN needs no author.
  Not the list-level `proof`: Star Wars: Legends holds Salvatore, too, but its 'Exile' is not his. 'C Forester', 'Kenneth Graham' and a name in another script are no other author. 374 books share their title with another author's volume; the pass over the stock changed no number.
- **F2739 - F2743 (2026-12-27, pkg291, tests/test_f2739_licence_over.py): the Marvel / DC dramas of GraphicAudio, whose licence is over.** Seven of the twelve are proven by F2737 (Marvel sells them at Audible), the others have no product anywhere.
  F2739 `said2739` / `want2739`: no product, but title, tag or folder name GraphicAudio or its mark 'Dramatized Adaptation' -> publisher, subtitle, a clean title; genres and a missing text of the BOOK (the ordinary edition here, else the Hardcover record of the same title and author, else Audible's reading of this title). The mark alone (the importer writes it) counts only when that book is known here or at Hardcover. `comic2739`: a record that is the comic of the same name ('Batman: No Man's Land', Greg Rucka stands on both) gives at most its title, never text, genres or a rating; of several records the prose one is taken (`hc_work(prose=True)`). The book stays `none`: it is asked again every OPEN_DAYS and stands in graphic_open.json. Only for NONE2739 (no production at all): another length is a doubt about the file (F1971), and so is another house's product of this very length (`reading2739`). DO NOT write year, language, ISBN or readers there: they belong to the production.
  F2740 `licensed2740`: Marvel / DC as publisher + 'Full Cast' + the mark in the folder + a named reader of GraphicAudio's company (on five of its kept pages) = GraphicAudio ('Ant-Man: Natural Enemy'); without that reader Marvel's own podcasts ('Marvel's Wastelanders') would pass, and a text naming a podcast never does. F2741 the line 'GraphicAudio® Production.' is no part of a text. F2742 `aside`: a series' name without the word 'Series' at its end. F2743: a genre list of forms only ('Audiobook') counts as none for every drama; Hardcover is asked first (F2738).
- **F2733 - F2737 (2026-12-27, pkg290, tests/test_f2733_graphic_audio_imports.py): imports of the night in the library Graphic Audio; the other libraries are not touched.** No new journal source (`graphic_audio1970`).
  F2733 `house_rows2733`: the house that printed the comic is no series ('Vault Comics' of 'Deep Roots'): only without a number, only a known house or the partner the publisher's page names. DO NOT take every name ending in 'Comics' ('Detective Comics' is a row). 'Graphic Novel' / 'Comics' is a form: before the book is left without one, Hardcover's readers are asked (F2738 `hc_genres2738`: main genres with the most votes; no answer = nothing is written). A single word ('Titan', 'Vault') or a row Audible has is no house, and an author who sells his own book stays an author.
  F2734 `front_` in `want`: the words in front of a title are cut only for the row that is written: 'Jughead: The Hunger Volume 1' (row 'Jughead the Hunger'), 'AstroNuts Mission One: The Plant Planet' (row 'AstroNuts'). F2735 `own_writing2735`: the catalogue leaves commas out, the page and Audible have them.
  F2736: '(Dramatized)', '[Dramatized}' go from titles and series; a range of Audible ('One Size Eats All' 1-3) is written when the publisher names the same row. F2737 `RE_MADE2737`: a text that ends in 'GraphicAudio®Production' proves the production, whoever sells it (Marvel). RULES2264 = 2: the books without proof are looked at once more.
