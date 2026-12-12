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
| `embed_new.py` | EMBED_NEW_BOOKS (2026-12-06): checks + ABS embed-metadata call for new books (abs_ratings end of quick runs, web UI quick_poll retries). |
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
  altered after the lead. Quotes, taglines and mixed sentences are never touched (tests/test_desc.py).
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
  F626 (genres loop round 2, user decisions 2026-12-08): (1) an audience genre ('Young Adult', 'New adult', "Children's Audiobooks")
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

- Web UI: keep texts short (help texts <= ~100 chars, user 2026-11-15: human readability first). Series and missing volumes are ONE page (series.html, two views). Screenshots: tools/ui_shots.sh <snapshot> <port> name=/path ... (FULL=0 = viewport only); never commit them (private data).

## Testing
- **pytest:** `tools/pytest_all.sh` (one process per test file; also step 2a of the gate).
- **Corpus cleanliness test (2026-12-11, offline):** real Audible books as fresh chain imports. `tools/corpus_fetch.py` (ONE sequential
  process, api.audible.de/.com only, >= 0.6 s; category tree -> min per leaf + proportional fill; `--split train|holdout` by ASIN hash 2:1,
  never overlapping; pool.jsonl + recordings in /mnt/dl_cache/abs_corpus/<name>; `--fill-misses <run>` fetches what a replay missed, e.g.
  series relationships + member lists) -> `tools/corpus_run.sh <corpus> <split> <run> [chunk] [jobs]` (tools/corpus_items.py builds the
  items; containers `--network none`, REPLAY_DIR, fake ABS + library snapshot; FAKE_WRITE=1 = writes only into the in-container fake ABS so
  the library task sees the per-book changes - DRY_RUN alone keeps 'Audiobook' etc.) -> `tools/corpus_eval.py <run>` (clusters by rule +
  pattern, `--json`, `--sample N`, `--compare old.json`, `--golden-out/--golden`). Plausibility rules: `tools/plaus_rules.py`, shared with
  the hourly import check (tests/private/import_check/imp3.py). Hardcover / Goodreads / chapters are off in the replay; EMBED_SIM=true (F644) = the file-tag
  subtitle guard decides like a live quick run with EMBED_NEW_BOOKS on.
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
  (core.chain_split): redownload books fold into 'the chain takes care of these'; not_better/no_asin ones are shown to the user.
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
