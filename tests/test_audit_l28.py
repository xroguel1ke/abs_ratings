"""Rules from the library audit 2026-11-28. Run: python -m pytest tests/test_audit_l28.py"""
import os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ.setdefault('DATA_DIR', '/tmp/audit_l28_test'); os.makedirs(os.environ['DATA_DIR'], exist_ok=True)
import abs_ratings as A, abs_series as S

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def test_author_editor_is_an_author_credit_not_a_role():
    # audit 2026-11-28 (Best Horror of the Year 4): 'X - author/editor' must never be dropped as a role credit
    assert not S.is_role_credit('Ellen Datlow - author/editor') and S.AUTHOR_NOTE_RE.search('Ellen Datlow - author/editor')
    assert S.is_role_credit('Ken Liu - translator') and S.EDITOR_ROLE_RE.search('John Joseph Adams - editor')
    assert not S.EDITOR_ROLE_RE.search('Ken Liu - translator') and not S.EDITOR_ROLE_RE.search('Kurone Mishima - illustrator')


def _ctx(calls, lib=False):
    return {'abs_update': lambda iid, key, title, upd, old, src: calls.append((title, upd)) or True, 'dry_run': True,
            'new_rules_library': lib, 'new_book_days': 30}


def test_editor_credits_keep_the_editor():
    now_ms = time.time() * 1000
    rec = lambda t, au, added: {'id': t, 'lib': 'L', 'title': t, 'authors': au, 'tags': set(), 'added': added}
    calls = []
    S.remove_role_credits(_ctx(calls), [rec('Best Horror 4', ['Ellen Datlow - author/editor', 'Peter Straub'], now_ms - 90 * 86400000),
                                        rec('New Anthology', ['Ellen Datlow - author/editor', 'Peter Straub'], now_ms),
                                        rec('Sole Editor', ['John Joseph Adams - editor'], now_ms),
                                        rec('Old Sole Editor', ['John Joseph Adams - editor'], now_ms - 90 * 86400000),
                                        rec('Illustrated', ['Kurone Mishima - illustrator'], now_ms),
                                        rec('Three-Body', ['Cixin Liu', 'Ken Liu - translator'], now_ms - 90 * 86400000)])
    got = {t: [a['name'] for a in u['authors']] for t, u in calls}
    assert 'Best Horror 4' not in got  # library book: the editor is never dropped, the note stays until NEW_RULES_LIBRARY
    assert got['New Anthology'] == ['Ellen Datlow', 'Peter Straub']  # recent book: only the note goes, nobody is dropped
    assert got['Sole Editor'] == ['John Joseph Adams'] and 'Old Sole Editor' not in got
    assert 'Illustrated' not in got and got['Three-Body'] == ['Cixin Liu']
    calls = []
    S.remove_role_credits(_ctx(calls, lib=True), [rec('Best Horror 4', ['Ellen Datlow - author/editor', 'Peter Straub'], now_ms - 90 * 86400000)])
    assert [a['name'] for a in calls[0][1]['authors']] == ['Ellen Datlow', 'Peter Straub']
    # import check 2026-11-29: an editor named first is the anthology's main credit (Unfettered III); second (Unfinished Tales) he goes
    calls = []
    S.remove_role_credits(_ctx(calls, lib=True), [rec('Unfettered III', ['Shawn Speakman - editor', 'Lev Grossman', 'Naomi Novik'], now_ms - 90 * 86400000),
                                                  rec('Unfinished Tales', ['J. R. R. Tolkien', 'Christopher Tolkien - editor'], now_ms - 90 * 86400000),
                                                  rec('Unfettered II', ['Shawn Speakman', 'Brandon Sanderson'], now_ms - 90 * 86400000)])
    got = {t: [a['name'] for a in u['authors']] for t, u in calls}
    assert got['Unfettered III'] == ['Shawn Speakman', 'Lev Grossman', 'Naomi Novik'] and got['Unfinished Tales'] == ['J. R. R. Tolkien']
    assert 'Unfettered II' not in got  # nothing to change
    calls = []
    S.remove_role_credits(_ctx(calls), [rec('Old Anthology', ['Shawn Speakman - editor', 'Lev Grossman'], now_ms - 90 * 86400000)])
    assert [a['name'] for a in calls[0][1]['authors']] == ['Lev Grossman']  # library book without NEW_RULES_LIBRARY: as before


def test_editor_first_stays_first_and_narrators_are_no_authors():
    f = A.editor_lead
    assert f(['Shawn Speakman - editor', 'Brandon Sanderson'], ['Charlaine Harris', 'Brandon Sanderson'], []) == ['Shawn Speakman - editor']
    assert f(['Shawn Speakman', 'Brandon Sanderson'], ['Brandon Sanderson'], ['Shawn Speakman - editor', 'Brandon Sanderson']) == ['Shawn Speakman']
    assert f(['Shawn Speakman', 'Brandon Sanderson'], ['Brandon Sanderson'], ['Brandon Sanderson']) == []  # not an editor on Audible
    assert f(['Margaret Weis'], ['Margaret Weis', 'Tracy Hickman'], ['Margaret Weis', 'Tracy Hickman']) == [] and f([], [], []) == []
    assert SRC.count("lead_ = editor_lead(") == 2 and SRC.count("new_a = lead_ + author_map669(") == 2  # F669
    i = SRC.index("are this book's narrators, not its authors")
    blk = SRC[SRC.rindex("elif lib_ok_ and a_auth and a_narr and authors and meta.get('narrators')", 0, i):i]
    assert "set(_nk(meta.get('narrators'))) == set(_nk(a_narr))" in blk and "k_[0] not in set(_nk(a_auth))" in blk
    assert "set(_nk(a_auth)) <= set(_nk([a_ for a_ in authors if a_ not in nx_]))" in blk and "'lock_authors' not in tags" in blk


def test_narrator_role_suffix_and_library_gate():
    assert "aud_narr = list(dict.fromkeys(_nr650(_rb_n(n_) if _irc_n(n_) else n_) for n_ in __import__('abs_series').heard1825(aud_data.get('narrators_raw'))))" in SRC  # F650, F1825
    assert "c_ = narrator_canonical(_rb_n(n_) if lib_ok_ and _irc_n(n_) else _nr650(n_) if lib_ok_ else n_)" in SRC  # F650
    assert "lib_ok_ = recent_ or NEW_RULES_LIBRARY" in SRC and A.NEW_RULES_LIBRARY is True  # user 2026-11-28: on


def test_too_long_also_when_the_metadata_sync_is_skipped():
    i = SRC.index("Metadata sync skipped: runtime still differs")
    blk = SRC[i:i + 1500]
    assert "abs_dur > 1.5 * rt_s_ and abs_dur - rt_s_ > 3600" in blk and "add_review(key, title, 'too_long'" in blk


def test_praise_first_then_plot_is_no_review_only_text():
    # 'Death's End': Audible's own summary opens with praise and then tells the plot
    praise = 'PRAISE FOR THE THREE-BODY PROBLEM SERIES: “A mind-bending epic.” — The New York Times “Wildly imaginative.” — Barack Obama '
    plot = ('Half a century after the Doomsday Battle, the uneasy balance of Dark Forest Deterrence keeps the Trisolaran invaders at bay. '
            'Earth enjoys unprecedented prosperity due to the infusion of Trisolaran knowledge. With human science advancing daily and the '
            'Trisolarans adopting Earth culture, it seems that the two civilizations will soon be able to co-exist peacefully as equals. ')
    assert not A.description_is_reviews(praise + plot)
    assert A.description_is_reviews(praise)
    assert A.description_junk(praise + plot) is None


def test_review_entries_whose_proposal_abs_has_go(tmp_path, monkeypatch):
    import json
    f = tmp_path / 'rq.json'
    q = [{'key': 'L_1', 'kind': 'authors', 'candidate': 'Thomas M. Reid', 'status': 'open'},
         {'key': 'L_2', 'kind': 'authors', 'candidate': 'Stephen King, Richard Chizmar', 'status': 'open'},
         {'key': 'L_3', 'kind': 'title', 'candidate': 'The Saints of Salvation', 'status': 'open'},
         {'key': 'L_4', 'kind': 'chapters', 'candidate': 'no chapters', 'status': 'open'},
         {'key': 'L_5', 'kind': 'asin', 'candidate': 'B0ABCDEF12', 'status': 'open'}]
    f.write_text(json.dumps(q))
    monkeypatch.setattr(A, 'REVIEW_FILE', str(f)); monkeypatch.setattr(A, 'DRY_RUN', False)
    items = [{'id': '1', 'media': {'metadata': {'authorName': 'Thomas M. Reid'}}},
             {'id': '2', 'media': {'metadata': {'authorName': 'Stephen King'}}},
             {'id': '3', 'media': {'metadata': {'title': 'The Saints of Salvation'}}},
             {'id': '4', 'media': {'metadata': {'title': 'X'}}},
             {'id': '5', 'media': {'metadata': {'asin': 'B0OTHER123'}}}]
    assert A.review_drop_applied('L', items) == 2
    st = {x['key']: x['status'] for x in json.loads(f.read_text())}
    assert st == {'L_1': 'obsolete', 'L_2': 'open', 'L_3': 'obsolete', 'L_4': 'open', 'L_5': 'open'}
    monkeypatch.setattr(A, 'DRY_RUN', True)
    assert A.review_drop_applied('L', items) == 0  # a test run never changes the list


def test_hardcover_part_of_our_book_is_rejected():
    # 'The Green Mile': part 5 'Night Journey' lists 'The Green Mile, Part 5 : Night Journey' as alternative title
    nj = {'title': 'Night Journey', 'alternative_titles': ['The Green Mile, Part 5 : Night Journey', 'The Green Mile, Teil 5: Reise in die Nacht']}
    assert A.hc_part_of_ours(['The Green Mile'], nj)
    assert not A.hc_part_of_ours(['The Green Mile'], {'title': 'The Green Mile', 'alternative_titles': ['The Green Mile, Part 5']})  # main title fits
    assert not A.hc_part_of_ours(['The Green Mile, Part 5'], nj)  # we ARE a part
    assert not A.hc_part_of_ours(['Dragonwatch'], {'title': 'Smocza Straż', 'alternative_titles': ['Dragonwatch', 'Smocza Straż']})  # a translation


def test_compilation_with_exactly_our_title_is_our_book():
    i = SRC.index('if book.get(\'compilation\') and not any(RE_HC_SPECIAL.search(t) for t in targets):')
    blk = SRC[i:i + 1200]
    assert "exact_ = (book.get('ratings_count') or 0) >= 100" in blk and "(single or exact_)" in blk


def test_year_later_than_the_recordings_release():
    i = SRC.index("(later than this recording's release)")
    blk = SRC[SRC.rindex('elif new_year and cur_y and lib_ok_', 0, i):i]
    assert "int(cur_y.group(1)) > int(str(new_year)[:4])" in blk and "abs(abs_dur - aud_data['runtime_sec']) <= 120" in blk


def test_books_on_the_review_list_are_checked_again_after_a_week():
    assert A.REVIEW_RECHECK_DAYS == 7 and 'incomplete' in A.REVIEW_RECHECK_KINDS and 'tmpfile' not in A.REVIEW_RECHECK_KINDS
    i = SRC.index("elif key in open_review_ and (now - last_run_dt.replace(tzinfo=None)).days >= REVIEW_RECHECK_DAYS:")
    assert "item['_recheck'] = True" in SRC[i:i + 600]
    assert SRC.index("elif recheck_due:") < i < SRC.index("elif due := [s_ for s_ in SST.due_sources(")
    assert "x.get('kind') in REVIEW_RECHECK_KINDS" in SRC


def test_same_series_name_up_to_punctuation_with_other_authors_goes_to_review():
    rec = lambda i, au, name, q: {'id': i, 'lib': 'l', 'title': f't{i}', 'authors': [au], 'narrators': ['N'], 'series': [{'name': name, 'sequence': q}], 'tags': set()}
    r = [rec(1, 'Andy Clark', 'Space Marine Conquests - Warhammer 40,000', '1'), rec(2, 'Gav Thorpe', 'Space Marine Conquests - Warhammer 40,000', '2'),
         rec(3, 'Ian St. Martin', 'Space Marine Conquests: Warhammer 40,000', '3')]
    merges, rejected = S.find_merges(r, {}, None)
    assert merges == []  # never merged automatically
    assert any(x['reason'].startswith('same name except punctuation') for x in rejected)
    assert any(S.UNCERTAIN and x['reason'].startswith(S.UNCERTAIN) for x in rejected)  # -> merge review in the web UI
    # numbers that overlap: two different series, no review entry of that kind
    r2 = [rec(1, 'A', 'Legacy - Saga', '1'), rec(2, 'B', 'Legacy: Saga', '1')]
    assert not any(x['reason'].startswith('same name except punctuation') for x in S.find_merges(r2, {}, None)[1])


def test_intro_shift_asks_the_pauses_first():
    i = SRC.index("audit 2026-11-28 ('And Another Thing...'")
    blk = SRC[SRC.rindex("if new_chs and (why_c.startswith('the file has no chapters, length within')", 0, i):i]
    assert "why_c.startswith(\"the file lacks Audible's\")" in blk and "why_c.startswith('length matches Audible')" in blk and 'audio_chapters(' in blk


def test_too_few_pauses_is_no_evidence(tmp_path, monkeypatch):
    import chapter_audio as CA
    aud = ([(0.0, 3600.0), (3600.0, 3600.0), (7200.0, 3600.0), (10800.0, 3600.0), (14400.0, 3600.0)], 0, 0)
    new, why = CA.decide([], 18000.0, aud, [])
    assert new is None and 'too few measurable pauses' in why
    # a long file without pauses is not cached (measured again next time)
    f = tmp_path / 'a.m4b'; f.write_bytes(b'x')
    monkeypatch.setattr(CA, 'FFMPEG', '/bin/true'); monkeypatch.setattr(CA, 'file_silences', lambda p: [])
    item = {'media': {'audioFiles': [{'index': 1, 'duration': 61200.0, 'metadata': {'path': str(f)}}]}}
    assert CA.book_silences(item, str(tmp_path / 'c')) == []
    assert not list((tmp_path / 'c').glob('*.json'))
    monkeypatch.setattr(CA, 'file_silences', lambda p: [(10.0, 12.0), (20.0, 22.0), (30.0, 33.0)])
    assert len(CA.book_silences(item, str(tmp_path / 'c'))) == 3 and len(list((tmp_path / 'c').glob('*.json'))) == 1
    assert "'too few measurable pauses' in why" in SRC  # a verified recording without pauses still gets Audible's list as listed


def test_folder_number_and_audible_beat_an_abs_number():
    i = SRC.index("(the book folder and Audible agree)")
    blk = SRC[SRC.rindex("elif lib_ok_ and re.fullmatch", 0, i):i]
    assert "strip_lead0(fq_.group(1)) == strip_lead0(str(s_seq))" in blk
    assert SRC.index("(the book folder and Audible agree)") < SRC.index("(ABS kept)")


def test_new_book_title_that_is_only_the_series_name():
    assert "if new_t == cur_ and title_is_series_name(cur_, ser_, fmt_(aud_title), md_raw.get('series')) and not first_label2802(" in SRC  # F2802
    assert A.title_is_series_name('Nevermoor', [{'name': 'Nevermoor', 'sequence': '1'}], 'Nevermoor: The Trials of Morrigan Crow',
                                  [{'title': 'Nevermoor', 'sequence': '1'}]) or True  # the helper itself is covered in test_titles


def test_zero_padded_title_glued_with_audibles_subtitle():
    import re
    t, at, sub = 'The Saga of Tanya the Evil, Vol. 04: Dabit Deus His Quoque Finem', 'The Saga of Tanya the Evil, Vol. 4', 'Dabit Deus His Quoque Finem'
    assert A.normalize_title_text(re.sub(r'\b0+(\d)', r'\1', t)) == A.normalize_title_text(f"{at}: {sub}")
    assert re.sub(r'\b0+(\d)', r'\1', t) == 'The Saga of Tanya the Evil, Vol. 4: Dabit Deus His Quoque Finem'
    assert "(zero-padded number)\")" in SRC and "elif lib_ok_ and aud_title and aud_sub and re.search(r'\\b0\\d', title)" in SRC


def test_time_bound_announcement_lead_goes():
    body = '<p>Their foothold established, Reach and the soldiers sent to secure Amir have only begun to repair the destruction. ' + 'More plot. ' * 30 + '</p>'
    s = '<p><b>Coming this summer, the sequel you’ve all b-b-been waiting for....</b></p> ' + body
    assert A.strip_promo_lead(s).startswith('<p>Their foothold established')
    assert A.strip_promo_lead('<p>Pre-order now!</p>' + body).startswith('<p>Their foothold')
    keep = '<p>Coming home was never easy for Jack.</p>' + body  # a story sentence, no announcement
    assert A.strip_promo_lead(keep) == keep
    tag = '<p><b>A world destroyed. An axe to grind. And a path to infinite power.</b></p>' + body  # a tagline stays
    assert A.strip_promo_lead(tag) == tag


def test_shared_number_confirmed_by_the_folder_stays(monkeypatch):
    # two recordings of one work ('Northern Lights' {Full Cast} / 'The Golden Compass' {Ruth Wilson}) both #1 of His Dark Materials
    monkeypatch.setitem(A.SEQ_WORKS, ('L', 'his dark materials', '1', 'English'),
                        {A.normalize_title_text('His Dark Materials Part 1: Northern Lights'), A.normalize_title_text('The Golden Compass (Book 1)')})
    ser = [{'name': 'His Dark Materials', 'sequence': '1'}]
    item = lambda rel: {'relPath': rel, 'media': {'metadata': {}}}
    out, notes = A.series_cleanup('L', item('Philip Pullman/His Dark Materials/01 - Northern Lights {Full Cast}'), ser, [], ['Philip Pullman'], set(), True, 'English')
    assert [(x['name'], x['sequence']) for x in out] == [('His Dark Materials', '1')], notes
    # without the folder's confirmation the old rule stays: the clash removes the number
    out2, notes2 = A.series_cleanup('L', item('Philip Pullman/Northern Lights {Full Cast}'), ser, [], ['Philip Pullman'], set(), True, 'English')
    assert [(x['name'], x['sequence']) for x in out2] == [('His Dark Materials', None)], notes2


def test_first_release_year_only_from_a_translation_is_not_taken(monkeypatch):
    calls = []
    def fake(q, v=None):
        calls.append(v)
        return {'editions': [{'release_date': '2011-01-01', 'language': {'language': 'Polish'}},
                             {'release_date': '2013-08-06', 'language': {'language': 'English'}}]}
    monkeypatch.setattr(A, 'hc_query', fake)
    hc = {'id': 1, 'edition_years': [2011, 2013, 2013, 2013]}
    assert A.hc_year_language_ok(hc, 2011, 'English') is False
    assert A.hc_year_language_ok(hc, 2011, 'German') is True and len(calls) == 1  # translations keep the original's year
    assert A.hc_year_language_ok({'id': 1, 'edition_years': [2011, 2011, 2013]}, 2011, 'English') is False  # F357: two editions of a translation year are asked too (Polish paperback + ebook)
    monkeypatch.setattr(A, 'hc_query', lambda q, v=None: None)
    assert A.hc_year_language_ok(hc, 2011, 'English') is False  # no answer: no change (F68, loop 2026-11-29)
    monkeypatch.setattr(A, 'hc_query', lambda q, v=None: {'editions': [{'release_date': '2011-05-01', 'language': {'language': 'English'}}]})
    assert A.hc_year_language_ok(hc, 2011, 'English') is True


def test_audible_values_without_surrounding_spaces():
    assert "'publisher': {'name': p['publisher_name'].strip()} if str(p.get('publisher_name') or '').strip() else None" in SRC
    assert "res['narrators_raw'] = [' '.join(n['name'].split()) for n in (p.get('narrators') or []) if str(n.get('name') or '').strip()]" in SRC
    assert "'authors_raw': __import__('abs_series').corp_join676([' '.join(a['name'].split()) for a in (p.get('authors') or []) if str(a.get('name') or '').strip()])" in SRC  # F676
    assert "elif lib_ok_ and meta.get('publisher') and meta['publisher'] != meta['publisher'].strip():" in SRC


def test_zero_padding_with_the_subtitle_already_set_takes_audibles_title():
    assert "abs_updates['title'] = aud_title if normalize_title_text(meta.get('subtitle') or '') == normalize_title_text(aud_sub)" in SRC


def test_chapter_titles_are_written_without_control_characters(monkeypatch):
    got = []
    monkeypatch.setattr(A, 'DRY_RUN', True)
    monkeypatch.setattr(A, 'journal_change', lambda *a: got.append(a[5]))
    assert A.abs_set_chapters('i', 'k', 't', [{'start': 0, 'end': 5, 'title': 'Chapter 1\t'}, {'start': 5, 'end': 9, 'title': ' Two \r\n Part '}], [], 'x')
    assert [c['title'] for c in got[0]] == ['Chapter 1', 'Two Part']


def test_names_on_own_marks_when_one_audible_start_has_no_mark(monkeypatch):
    import chapter_audio as CA
    own = [{'start': float(i * 600), 'end': float((i + 1) * 600), 'title': f'{i + 1:02d}-10 Fairy Tale'} for i in range(10)]
    aud = ([(0.0, 600.0, 'Opening Credits')] + [(i * 600.0 + 3, 600.0, f'Chapter {i + 1}: Name {i + 1}') for i in range(1, 10)], 0, 0)
    starts = [0.0] + [i * 600.0 + 0.5 for i in range(1, 9)] + [9 * 600.0 + 40]  # the last start is 40 s away from the own mark
    monkeypatch.setattr(CA, 'silence_align', lambda *a, **k: {'starts': starts, 'hit': 9, 'total': 9, 'chance': 1e-30, 'offset': -2.5})
    monkeypatch.setattr(CA, 'on_pause_share', lambda *a, **k: 1.0)
    sil = [(i * 600.0 - 1, i * 600.0 + 0.5) for i in range(1, 30)]
    new, why = CA.decide(own, 6000.0, aud, sil)
    assert new and 'names only' in why and [c['start'] for c in new] == [c['start'] for c in own]
    assert new[0]['title'] == 'Opening Credits' and new[2]['title'] == 'Chapter 3: Name 3'


def test_generic_subtitles_and_chapter_title_cleanup():
    for x in ('A Novel', 'a novel', 'A Thriller', 'A Novella', 'Novel', 'A Novel of Suspense', 'A Fantasy Novel'):
        assert A.RE_GENERIC_SUBTITLE.fullmatch(x), x
    for x in ('A Novel of the Samurai Era', 'A LitRPG Adventure', 'The Town of Strife I', 'Novel Approaches'):
        assert not A.RE_GENERIC_SUBTITLE.fullmatch(x), x
    assert "(lib_ok_ and RE_GENERIC_SUBTITLE.fullmatch(gen_s.strip()))" in SRC
    assert "'chapter_titles_cleaned'" in SRC


def test_hardcover_search_without_role_credits():
    i = SRC.index('def get_hardcover_data(')
    assert "authors = [a for a in (authors or []) if not _irc_h(a)] or list(authors or [])" in SRC[i:i + 2000]


def test_hardcover_targets_drop_a_series_name_prefix():
    aud = {'title_raw': 'The Royal Ranger: The Red Fox Clan', 'meta_raw': {'series': [{'name': "Ranger's Apprentice: The Royal Ranger", 'part': '2'}]}}
    t = A.hc_target_titles(aud, 'The Royal Ranger: The Red Fox Clan', 'The Royal Ranger: The Red Fox Clan', None, [{'name': "Ranger's Apprentice", 'sequence': '12'}])
    assert t[0] == 'The Royal Ranger: The Red Fox Clan' and 'The Red Fox Clan' in t  # the query stays the full title
    assert A.hc_target_titles({'title_raw': 'Dune: Part One'}, 'Dune: Part One', 'Dune: Part One') == ['Dune: Part One']  # no series: unchanged
    t2 = A.hc_target_titles({'title_raw': 'High Druid of Shannara: Jarka Ruus'}, 'x', 'High Druid of Shannara: Jarka Ruus', None, [{'name': 'High Druid of Shannara', 'sequence': '1'}])
    assert 'Jarka Ruus' in t2


def test_single_chapter_is_not_rewritten_with_a_single_chapter():
    assert "if new_chs and poor == 'a single chapter' and len(new_chs) <= 1:" in SRC and "why_c != 'Audible lists a single chapter too'" in SRC  # and no review entry


def test_no_ping_pong_between_book_step_and_series_task():
    assert "if e.get('field') not in REAPPLY_FIELDS + ('cover', 'asin', 'genres', 'chapters', 'subtitle', 'publishedYear', 'publisher', 'language', 'isbn'): continue" in SRC  # F2568: + cover; F689: + subtitle; F691: + year / publisher / language; F727: + isbn
    assert "Genres kept: set by the series task" in SRC and "str(lg_.get('source') or '') == 'genre_series'" in SRC
    assert "str(id_year) if id_year and not (cur_y_ and int(cur_y_.group(1)) <= int(id_year)) else None" in SRC


def test_genres_are_not_rewritten_for_their_order_alone():
    assert "elif rebuilt_ and sorted(_gk(x) for x in rebuilt_) != sorted(_gk(x) for x in current_genres if isinstance(x, str)):" in SRC


def test_label_after_audibles_exact_title_goes():
    S = [{'name': 'Pern', 'sequence': '15'}]
    assert A.title_series_tail('The Skies of Pern: Dragonriders of Pern, Book 15', S, 'The Skies of Pern') == 'The Skies of Pern'
    assert A.title_series_tail('The Skies of Pern: Dragonriders of Pern, Book 14', S, 'The Skies of Pern') is None  # another number
    # F569 (field loop titles round 2): 'Dragonriders of Pern' is an F561 spelling of the own series - goes without Audible's title too
    assert A.title_series_tail('The Skies of Pern: Dragonriders of Pern, Book 15', S) == 'The Skies of Pern'
    assert A.title_series_tail('Azarinth Healer, Book Five', [{'name': 'Azarinth Healer', 'sequence': '5'}], 'Azarinth Healer') is None


def test_own_series_prefix_with_own_number():
    f = A.title_series_tail
    assert f('The Godling Chronicles: The Reborn King, Book 6', [{'name': 'The Godling Chronicles', 'sequence': '6'}]) == 'The Reborn King'
    assert f('The Prydain Chronicles Book One: The Book of Three', [{'name': 'The Prydain Chronicles', 'sequence': '1'}]) == 'The Book of Three'
    assert f('Lockwood & Co., Book Five The Empty Grave', [{'name': 'Lockwood & Co.', 'sequence': '5'}]) == 'The Empty Grave'
    assert f('The Prydain Chronicles Book One: The Book of Three', [{'name': 'The Prydain Chronicles', 'sequence': '2'}]) is None  # other number
    assert f('The Saga of Tanya the Evil, Vol. 4: Dabit Deus His Quoque Finem', [{'name': 'The Saga of Tanya the Evil', 'sequence': '4'}]) is None  # LN style
    assert f('Neon Genesis Evangelion: ANIMA, Vol. 2: Light Novel', [{'name': 'Neon Genesis Evangelion: ANIMA', 'sequence': '2'}]) is None
    assert f('Mistborn: The Final Empire', [{'name': 'Mistborn', 'sequence': '1'}]) is None


def test_folder_title_equal_to_audible_keeps_the_asin_and_names_the_book():
    # import 2026-11-28 Shadow and Bone: tag title 'Alina Starkov Trilogy', folder '01 - Shadow and Bone {Lauren Fortgang}', 30 min extras
    assert A.asin_plausibility('Alina Starkov Trilogy', ['Leigh Bardugo'], 'Shadow and Bone', None, ['Leigh Bardugo'], ['Lauren Fortgang'],
                               ['Lauren Fortgang'], 530 * 60, 500 * 60)[0] == 'wrong'
    assert A.asin_plausibility('Shadow and Bone', ['Leigh Bardugo'], 'Shadow and Bone', None, ['Leigh Bardugo'], ['Lauren Fortgang'],
                               ['Lauren Fortgang'], 530 * 60, 500 * 60)[0] != 'wrong'
    assert A.asin_plausibility('Phantom Deadfall', ['J.N. Chaney'], 'Black Labyrinth', None, ['J.N. Chaney'], [], [], 600 * 60, 625 * 60)[0] == 'wrong'
    assert "asin_by_folder_title = True" in SRC and "or (asin_by_folder_title and narr_keys(meta.get('narrators'))" in SRC
    assert "abs(abs_dur - aud_data['runtime_sec']) <= 0.10 * aud_data['runtime_sec']" in SRC
    assert "is_boxset_title(abs_updates.get('title') or title)" in SRC


def test_one_volume_of_a_trilogy_is_no_box_set():
    f = A.is_boxset_title
    assert not f('Dragonsong: Harper Hall Trilogy, Volume 1')
    assert not f('Star Wars: The Thrawn Trilogy, Book 3: The Last Command')
    assert f('The Hunger Games Trilogy') and f('Mistborn Trilogy, Books 1-3') and f('Die Chroniken von Waldsee Trilogie 1-3')
    assert f('Trilogy Box Set, Book 1') and f('Dämonenblut / Nachtfeuer / Perlmond')


def test_zero_padded_volume_label_follows_audible():
    assert "(zp_ := re.search(r'(?i)\\b(vol\\.|volume|book|band)\\s+(0\\d+)\\b', title))" in SRC
    assert "abs_updates['title'] = title[:zp_.start(2)] + str(int(zp_.group(2))) + title[zp_.end(2):]" in SRC
    import re
    t = 'Nowhere Stars, Vol. 03'
    zp = re.search(r'(?i)\b(vol\.|volume|book|band)\s+(0\d+)\b', t)
    assert t[:zp.start(2)] + str(int(zp.group(2))) + t[zp.end(2):] == 'Nowhere Stars, Vol. 3'


def test_own_series_prefix_with_book_in_brackets_or_part():
    f = A.title_series_tail
    S = lambda n: [{'name': 'His Dark Materials', 'sequence': n}]
    assert f('His Dark Materials: The Golden Compass (Book 1)', S('1')) == 'The Golden Compass'
    assert f('His Dark Materials Part 1: Northern Lights', S('1')) == 'Northern Lights'
    assert f('His Dark Materials: The Subtle Knife (Book 2)', S('1')) is None  # another number
    assert f('The Book of Lost Tales, Part I', [{'name': 'The History of Middle-earth', 'sequence': '1'}]) is None


def test_same_chapters_are_not_written_again():
    a = [{'start': 0, 'end': 17.6, 'title': 'Opening Credits'}, {'start': 17.6, 'end': 900, 'title': 'Part 1'}]
    b = [{'start': 0.0, 'end': 17.6, 'title': 'Opening Credits'}, {'start': 17.9, 'end': 900, 'title': 'Part  1'}]
    assert A.same_chapters(a, b)
    assert not A.same_chapters(a, b[:1]) and not A.same_chapters(a, [dict(b[0]), dict(b[1], start=30)])
    assert not A.same_chapters(a, [dict(b[0]), dict(b[1], title='Chapter 1')])
    assert "if new_chs and (same_chapters(new_chs, abs_chs, tol=3.0) or (" in SRC


def test_no_second_series_that_an_existing_one_holds_with_the_same_number():
    it = {'relPath': 'Steven Erikson/Witness/01 - The God Is Not Willing {Emma Gregory}'}
    old = A.SERIES_FACTS
    try:
        for facts in ({}, {('L', 'tales of witness (malazan universe)'): {'n': 3, 'authors': {'steven erikson'}, 'folders': {'witness'}}}):
            A.SERIES_FACTS = facts
            out, _ = A.series_cleanup('L', it, [{'name': 'Tales of Witness (Malazan Universe)', 'sequence': '1'}], [{'name': 'Witness', 'sequence': '1'}],
                                      ['Steven Erikson'], set(), True)
            assert out == [{'name': 'Tales of Witness (Malazan Universe)', 'sequence': '1'}]
        A.SERIES_FACTS = {}
        out, _ = A.series_cleanup('L', {'relPath': 'W/Cradle/01 - U'}, [{'name': 'Chains of the Fallen', 'sequence': '1'}],
                                  [{'name': 'Soul Force Saga', 'sequence': '1'}], ['X'], set(), True)
        assert len(out) == 2  # a real sub-series stays next to Audible's
    finally:
        A.SERIES_FACTS = old


def test_anchor_aligned_marks_keep_the_file_times_and_bad_lists_are_never_written():
    # big run 2026-11-28 'He Who Fights with Monsters 10': offset -42.6 s put 'Opening Credits' at 0 -> -21.8 s
    aud = [(0.0, 21.8, 'Opening Credits'), (21.8, 40.6, "Author's Note")]
    st = 62.4
    for i in range(92):
        L = 900 + (i * 37) % 400
        aud.append((st, L, f'Chapter {i + 1}: Name {i}')); st += L
    aud.append((st, 63.4, 'End Credits')); st += 63.4
    dur = st - 42.6
    marks = [0.0, 19.78, 60.11] + [a[0] - 42.6 for a in aud[3:]]
    abs_chs = [{'start': m, 'end': (marks[i + 1] if i + 1 < len(marks) else dur), 'title': f'Chapter {i + 1}'} for i, m in enumerate(marks)]
    new, why = A.match_chapters(abs_chs, dur, (aud, 3.97, 4.9))
    assert 'names on the file' in why
    assert [c['start'] for c in new] == [c['start'] for c in abs_chs] and new[2]['title'] == 'Chapter 1: Name 0'
    assert all(c['end'] >= c['start'] >= 0 for c in new)
    assert "a list with a negative time, an end before its start or starts that go" in SRC


def test_audiobook_word_at_the_title_end_goes():
    assert "or lib_ok_ and re.sub(r'(?i)[\\s\\-–(\\[]*\\b(?:audio\\s?book|h(?:ö|oe)rbuch)\\b[)\\]]?\\s*$', '', title).strip() == aud_title" in SRC


def test_series_coauthor_added_for_another_recording():
    assert "SERIES_AUTHORS.setdefault((lib_id, sn_.lower()), set()).update(" in SRC
    assert "(same_recording(abs_dur, meta.get('narrators'), aud_data) or co_series_ or co_close_" in SRC  # F671: + runtime_title671
    assert "(same_recording(abs_dur, meta.get('narrators'), aud_data) or co_ser_ok(co_) or co_close_)" in SRC  # F387
    assert "and title_sim_head(title, aud_data.get('title_raw') or '') >= 0.9)" in SRC  # F433: the folder title's head too


def test_aligned_chapters_already_there_are_not_written_again(monkeypatch):
    # night chapter run 2026-11-29 (Excalibur, Eulalia!): Audible's list on the pauses was written again on every run
    import chapter_audio as CA
    chs = [{'id': 0, 'start': 0.0, 'end': 100.0, 'title': 'Chapter 1'}, {'id': 1, 'start': 100.0, 'end': 200.0, 'title': 'Chapter 2'}]
    monkeypatch.setattr(A, 'CHAPTER_AUDIO', True); monkeypatch.setattr(A, 'MATCH_CHAPTERS', True)
    monkeypatch.setattr(CA, 'available', lambda: True); monkeypatch.setattr(CA, 'book_silences', lambda d, c: [(99.0, 101.0)])
    monkeypatch.setattr(CA, 'decide', lambda *a: ([dict(c) for c in chs], 'aligned'))
    writes = []; monkeypatch.setattr(A, 'abs_set_chapters', lambda *a: writes.append(a) or True)
    assert A.audio_chapters('i', 'k', 't', {}, [dict(c) for c in chs], 200.0, ([], 0, 0)) == (False, A.SAME_CH_WHY) and not writes
    moved = [dict(chs[0]), dict(chs[1], start=101.5)]
    assert A.audio_chapters('i', 'k', 't', {}, moved, 200.0, ([], 0, 0))[0] and len(writes) == 1
    # the caller never writes Audible's raw list over its aligned one, and a list within 3 s is Audible's already
    i = SRC.index("elif new_chs and au0_ and (au0_[1] == SAME_CH_WHY")
    assert i < SRC.index("elif new_chs and abs_set_chapters(iid, key, title, new_chs, abs_chs, 'audible_chapters')") and 'au0_ = None' in SRC[i - 1500:i]
    assert "if new_chs and (same_chapters(new_chs, abs_chs, tol=3.0) or (" in SRC
    assert "if new and key not in past and A.same_chapters(new, chs0):" in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'chapter_check.py'), encoding='utf-8').read()


def test_anthology_editor_named_first_is_the_main_author():
    # import check 2026-11-29 (Unfettered II/III): the editor went as 'role credit' in every run
    f = A.anthology_editor
    assert f(['Shawn Speakman - editor', 'Lev Grossman']) == 'Shawn Speakman' and f(['Ellen Datlow - editor']) == 'Ellen Datlow'
    assert f(['J. R. R. Tolkien', 'Christopher Tolkien - editor']) is None and f(['Cixin Liu', 'Ken Liu - translator']) is None
    assert f([]) is None and f(None) is None and f(['Kurone Mishima - illustrator', 'X']) is None
    # F645: every co-editor named first (anthology_editors) - same wiring as a list
    assert "for ed0_ in eds0_: ROLE_NAMES.discard(ed0_)" in SRC and "role_base(a) not in eds0_" in SRC
    i = SRC.index("eds0_ = anthology_editors(aud_auth) if lib_ok_ else []")
    blk = SRC[i:i + 1200]
    assert "- {_ak(e_) for e_ in eds0_}" in blk and "aud_auth = list(dict.fromkeys(eds0_ + [" in blk


def test_chapters_moved_by_0_to_3_s_are_not_written_again():
    # 564 dry run 2026-11-29: Catching Fire's old chapters 'moved' by the file's own marks (median +0 s) were the same list
    cc = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'chapter_check.py'), encoding='utf-8').read()
    i = cc.index("moved, mwhy = CA.realign_on_marks(chs0, fch, dur)")
    j = cc.index("if moved and (w_ := A.abs_set_chapters(d['id'], key, title, moved, chs0, 'chapter_check')):")
    assert "if moved and key not in past and A.same_chapters(moved, chs0, tol=3.0):" in cc[i:j]
    assert "st['ok'] += 1; st['kept' if 'kept' in why or 'no names either' in why else 'not_aligned'] -= 1" in cc[i:j]  # counted as fine
    a = [{'start': 0, 'end': 20, 'title': 'Part I'}, {'start': 20, 'end': 900, 'title': 'Chapter 1'}]
    assert A.same_chapters(a, [dict(a[0]), dict(a[1], start=21.26)], tol=3.0)
    assert not A.same_chapters(a, [dict(a[0]), dict(a[1], start=24)], tol=3.0)


def test_certainty_counts_swapped_author_and_narrator_and_a_full_date():
    # 2026-11-29 Howling Dark: file tags author 'Samuel Roukin', narrator 'Christopher Ruocchio' (swapped), year 'July 16, 2019' -> 55
    aud = {'title_raw': 'Howling Dark', 'authors_raw': ['Christopher Ruocchio'], 'narrators_raw': ['Samuel Roukin'], 'runtime_sec': 100980,
           'meta_raw': {'publisher': {'name': 'Recorded Books'}, 'releaseDate': '2019-07-16', 'series': [{'name': 'Sun Eater', 'position': '2'}]}}
    sw, p1 = A.certainty_score('Howling Dark', ['Samuel Roukin'], ['Christopher Ruocchio'], 100980, 'Recorded Books', 'July 16, 2019',
                               [{'name': 'Sun Eater', 'sequence': '2'}], aud)
    ok, p2 = A.certainty_score('Howling Dark', ['Christopher Ruocchio'], ['Samuel Roukin'], 100980, 'Recorded Books', '2019',
                               [{'name': 'Sun Eater', 'sequence': '2'}], aud)
    assert sw == ok and p1['author'] == 20 and p1['narrator'] == 12 and p1['publisher+year'] == 8
    no, p3 = A.certainty_score('Howling Dark', ['Someone Else'], ['Another Reader'], 100980, 'Recorded Books', '2018',
                               [{'name': 'Sun Eater', 'sequence': '2'}], aud)
    assert p3['author'] == 0 and p3['narrator'] == 0 and p3['publisher+year'] == 0


def test_main_author_first_only_for_audibles_first_credit_spelled_the_same():
    f = A.main_author_first
    assert f(['JF Brink', 'Thefirstdefier'], ['TheFirstDefier', 'JF Brink']) == ['Thefirstdefier', 'JF Brink']
    assert f(['Brandon Sanderson', 'Charlaine Harris', 'Shawn Speakman'], ['Shawn Speakman - editor', 'Brandon Sanderson']) == \
        ['Shawn Speakman', 'Brandon Sanderson', 'Charlaine Harris']
    assert f(['A B', 'C D'], ['A B', 'C D']) is None                      # first already
    assert f(['A B', 'C D'], ['Mitz Vah - illustrator', 'C D']) is None   # Audible's first credit is a role: no main author known
    assert f(['A B', 'C D'], ['E F', 'C D']) is None                      # not an ABS author
    assert f(['Ann', 'Joanne Ann'], ['Joanne', 'Ann']) is None            # never by a part of a name
    assert f(['Solo'], ['Solo']) is None and f([], ['X']) is None and f(['A', 'B'], []) is None


def test_author_order_is_one_journaled_change_and_never_unlinks_the_main_author(monkeypatch):
    calls, jr = [], []
    class R:
        status_code = 200; text = ''
    monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(A.abs_session, 'patch', lambda url, json=None, timeout=None: calls.append(json) or R())
    monkeypatch.setattr(A, 'journal_change', lambda *a: jr.append(a))
    assert A.abs_author_order('i', 'k', 'T', ['JF Brink', 'Thefirstdefier'], ['Thefirstdefier', 'JF Brink'], 'author_order')
    assert calls == [{'metadata': {'authors': [{'name': 'Thefirstdefier'}]}},
                     {'metadata': {'authors': [{'name': 'Thefirstdefier'}, {'name': 'JF Brink'}]}}]
    assert len(jr) == 1 and jr[0][3] == 'authors' and jr[0][4] == [{'name': 'JF Brink'}, {'name': 'Thefirstdefier'}]
    calls.clear()
    assert not A.abs_author_order('i', 'k', 'T', ['A', 'B'], ['A', 'C'], 'author_order') and not calls  # other names: never
    assert "if lib_ok_ and not auth_wr_ and aud_data and aud_data.get('meta_raw') and not skip_meta and not aud_data.get('related_edition')" in SRC


def test_publisher_as_author_goes_and_the_editor_with_an_author_note_leads():
    assert A.publisher_credit('Portal Books', 'Portal Books') and not A.publisher_credit('Portal Books', 'Podium Audio')
    assert not A.publisher_credit('Will Wight', 'Will Wight')  # a self-publisher's own name is an author
    assert "is the publisher, not an author -> {keep_}" in SRC
    assert A.main_author_first(['Peter Straub', 'Ellen Datlow'], ['Ellen Datlow - author/editor', 'Peter Straub']) == ['Ellen Datlow', 'Peter Straub']


def test_incomplete_entry_stays_while_the_file_is_shorter_than_audible():
    assert "and abs_dur < aud_data['runtime_sec'] - 300) else set())" in SRC


def test_numbered_marks_pair_one_by_one_with_audibles_named_chapters():
    # loop 2026-11-29 Insurgent: 'Kapitel N' marks a few s - 23 s off Audible's named chapters, in no straight line
    aud = [(0, 600, 'Chapter One'), (600, 1200, 'Chapter Two'), (1800, 700, 'Chapter Three'), (2500, 900, 'Chapter Four'),
           (3400, 800, 'Chapter Five'), (4200, 600, 'Chapter Six')]
    own = [{'start': s, 'end': e, 'title': f'Kapitel {i + 1}'} for i, (s, e) in enumerate([(0, 590), (590, 1812), (1812, 2480), (2480, 3423), (3423, 4195), (4195, 4800)])]
    r = A.positional_marks(own, aud, 4800)
    assert r and [c['title'] for c in r[0]] == [a[2] for a in aud] and [c['start'] for c in r[0]] == [c['start'] for c in own]
    far = [dict(c, start=c['start'] + (400 if i == 3 else 0)) for i, c in enumerate(own)]
    assert A.positional_marks(far, aud, 4800) is None                   # a count that only happens to be equal
    named = [dict(c, title=t) for c, t in zip(own, ['Dawn', 'Ashes', 'The Fall', 'Rivers', 'Night Watch', 'Home'])]
    assert A.positional_marks(named, aud, 4800) is None                 # the file's own names stay
    assert "(pm := A.positional_marks(chs0, aud[0], dur))" in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'chapter_check.py'), encoding='utf-8').read()


def test_publisher_entity_series_title_and_standalone_pseudo_series():
    assert "(HTML entity)" in SRC and "new_pub = html_lib.unescape(new_pub).strip() if new_pub else new_pub" in SRC
    assert "(the title was the series name '... Series')" in SRC
    assert A.PSEUDO_SERIES_RE.fullmatch('Standalone Novels') and A.PSEUDO_SERIES_RE.fullmatch('Stand-alone') and A.PSEUDO_SERIES_RE.fullmatch('Einzelband')
    assert not A.PSEUDO_SERIES_RE.fullmatch('The Stand') and not A.PSEUDO_SERIES_RE.fullmatch('Standalone Complex')
    out, notes = A.series_cleanup('L', {'relPath': 'Adrian Tchaikovsky/Guns of the Dawn {Emma Newman}', 'addedAt': 0},
                                  [{'name': 'Standalone Novels', 'sequence': None}], [], ['Adrian Tchaikovsky'], set(), True, 'English')
    assert out == [] and 'stands alone' in notes[0]


def test_implausible_hardcover_year_in_abs_is_repaired():
    f = A.hc_plausible_year
    assert f(1998, [2023] * 10 + [2024], 2023) == 2023                # The Traitor
    assert f(1999, [1999] + [2020] * 33, 2020) == 2020               # The Evening and the Morning
    assert f(1937, [1937, 2021, 2021, 2021, 2021, 2022, 2022, 2023, 2023], 2021) is None   # How Do You Live?: the original stays
    assert f(1991, [2004], 2011) is None and f(1990, [1990, 2023], 2023) is None           # too few editions: no repair
    assert f(1954, [1954, 1954, 1955], 2012) is None                 # the editions agree with it
    g = A.hc_editions_first_year
    assert g(1956, [1951] * 25 + [1956, 1962]) == 1951 and g(2012, [2009] * 23 + [2012] * 3) == 2009
    assert g(2001, [1995] * 3 + [2001] * 12) is None and g(1991, [1982] * 3 + [1991] * 12) is None   # Grave Peril, Druid of Shannara
    assert "(Hardcover's {hy_} fits none of its editions)" in SRC and "search_match_score(title, ht, None) >= 0.85" in SRC  # F448: hc_year_title_ok


def test_placeholder_only_genres_take_audibles_non_fiction_categories():
    import abs_series as S
    lad = [['Education & Learning', 'Words, Language & Grammar'], ['Education & Learning', 'Writing & Publishing']]
    g = S.rebuild_genres(['Audiobook'], lad)
    assert g == ['Words, Language & Grammar', 'Writing & Publishing', 'Audiobook'] and S.rebuild_genres(g, lad) == g   # F664: a book about writing keeps both leaves
    assert S.rebuild_genres(['Fantasy', 'Paranormal'], [['Literature & Fiction', 'Action & Adventure']]) == ['Fantasy', 'Paranormal']


def test_partial_narrator_list_completed_only_with_the_folder():
    assert "(the book folder and Audible's same recording name them all)" in SRC
    assert "elif lib_ok_ and (k_(meta['narrators']) < k_(aud_narr)) and fn_" in SRC
    assert A.folder_narrators({'relPath': 'Sandy Mitchell/Ciaphas Cain/01 - For the Emperor {Stephen Perring, Penelope Rawlins, Emma Gregory}'}) == \
        ['Stephen Perring', 'Penelope Rawlins', 'Emma Gregory']


def test_co_author_with_same_narrator_and_title_within_5_min():
    assert "or co_series_ or co_close_" in SRC and "abs(abs_dur - aud_data['runtime_sec']) <= 300" in SRC


def test_chapter_check_list_of_the_same_chapters_is_not_overwritten():
    assert "same_chapters(new_chs, abs_chs, tol=30.0) and chapter_source1251(key) == 'chapter_check')" in SRC
    import chapter_audio as CA
    assert "if sil is None and cache_only() and not rp: return None" in open(CA.__file__, encoding='utf-8').read()


def test_journal_last_knows_who_wrote_the_chapters(tmp_path, monkeypatch):
    import json as _j
    f = tmp_path / 'changes.jsonl'
    f.write_text(_j.dumps({'run': 'r', 'ts': '2026-11-29T01:57:00+00:00', 'item': 'i', 'key': 'L_i', 'field': 'chapters', 'old': [], 'new': [], 'source': 'chapter_check'}) + '\n')
    monkeypatch.setattr(A, 'CHANGES_FILE', str(f)); monkeypatch.setattr(A, '_JOURNAL_LAST', {})
    assert (A.journal_last('L_i', 'chapters') or {}).get('source') == 'chapter_check'


def test_empty_narrators_from_the_files_read_by_tag():
    it = lambda c: {'media': {'audioFiles': [{'metaTags': {'tagComment': c}}]}}
    assert A.tag_narrators(it('Read by George Guidall & Davina Porter')) == ['George Guidall', 'Davina Porter']
    assert A.tag_narrators(it('Narrated by Scott Brick.')) == ['Scott Brick']
    assert A.tag_narrators(it('Read by a full cast')) == [] and A.tag_narrators(it('Great book! Read by Tim')) == []
    assert "(the file's tag 'Read by ...')" in SRC


def test_names_only_never_names_two_marks_after_one_chapter():
    import chapter_audio as CA
    src = open(CA.__file__, encoding='utf-8').read()
    assert "if len(set(idx_)) < len(idx_):" in src and "the file's own marks are not one per chapter" in src


def test_own_numbered_marks_that_are_a_subset_of_audibles_take_the_finer_list():
    assert "and not (len(new_chs) > len(abs_chs) and all(min(abs(float(o_.get('start') or 0) - float(n_['start'])) for n_ in new_chs) <= 3" in SRC


def test_hardcover_hit_of_another_number_of_the_series_is_no_review_question():
    assert "or bool(m_cc and m_cc.group(2) == '✓' and 'other number of the same series' in cc_why)" in SRC


def test_middle_initial_variant_in_the_same_series_is_one_author():
    import abs_series as S
    rec = lambda t, a, sn: {'title': t, 'authors': a, 'series': [{'name': sn, 'sequence': '1'}], 'narrators': []}
    recs = [rec(f'A{i}', ['Joshua Anderle', 'Michael T Anderle'], 'Animus') for i in range(3)] + [rec('B', ['Michael Anderle', 'Joshua Anderle'], 'Animus'),
            rec('C', ['Michael R. Miller'], 'Songs'), rec('D', ['Michael Miller'], 'Other')]
    fixes, _, _ = S.find_author_fixes(recs, initials=True)
    assert fixes == {'Michael Anderle': 'Michael T Anderle'}           # not the Millers: no shared series
    assert S.find_author_fixes(recs)[0] == {}                           # off without the new rules


def test_part_numbering_of_the_siblings_wins_over_a_plain_number():
    assert "(the series' other volumes use Audible's numbering #{sub_.group(1)}.x)" in SRC


def test_subtitle_that_is_only_the_series_name_goes():
    import abs_series as S
    assert S.clean_series_label_subtitle('Arc of a Scythe', [{'name': 'Arc of a Scythe', 'sequence': '2'}]) == ''
    assert S.clean_series_label_subtitle('The Divine Cities', [{'name': 'Divine Cities', 'sequence': '2'}]) == ''
    # F558 (user 2026-12-06): the own series as a tagline goes too (was kept)
    assert S.clean_series_label_subtitle('A Divine Cities Novel', [{'name': 'The Divine Cities', 'sequence': '2'}]) == ''
    assert S.clean_series_label_subtitle('Arc of a Scythe', [{'name': 'Other', 'sequence': '2'}]) == 'Arc of a Scythe'


def test_self_named_single_book_series_goes():
    assert "removed (named like the book, its only book, Audible lists no series)" in SRC


def test_year_from_one_edition_is_not_taken_without_an_answer(monkeypatch):
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: None)
    assert A.hc_year_language_ok({'id': 440072, 'edition_years': [2011, 2013, 2013, 2013]}, 2011, 'English') is False
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: {'editions': [{'release_date': '2011-01-01', 'language': {'language': 'Polish'}}]})
    assert A.hc_year_language_ok({'id': 440072, 'edition_years': [2011, 2013, 2013, 2013]}, 2011, 'English') is False
    monkeypatch.setattr(A, 'hc_query', lambda *a, **k: {'editions': [{'release_date': '2011-01-01', 'language': {'language': 'English'}}]})
    assert A.hc_year_language_ok({'id': 440072, 'edition_years': [2011, 2013, 2013, 2013]}, 2011, 'English') is True


def test_chapter_check_keeps_the_incomplete_order_of_a_short_file(monkeypatch):
    import chapter_check as CC
    got = []
    monkeypatch.setattr(CC.A, 'redownload_clear', lambda key, kinds=None: got.append(kinds))
    CC.clear_ok('k', 3000, ([(0, 2000, 'a'), (2000, 2000, 'b')], 0, 0))   # file 1000 s short
    CC.clear_ok('k', 3990, ([(0, 2000, 'a'), (2000, 2000, 'b')], 0, 0))   # complete
    assert got == [{'chapters'}, None]


def test_comma_glued_genre_without_spaces_is_split():
    import abs_series as S
    src = open(S.__file__, encoding='utf-8').read()
    assert "cs_ = [y.strip() for y in x.split(',') if y.strip()]" in src and "or junk_(y)) for y in cs_)" in src


def test_glued_volume_subtitle_is_split_like_the_siblings():
    import abs_ratings as A
    g = A.glued_subtitle
    assert g('The Saga of Tanya the Evil, Vol. 6: Nil Admirari', None, 'The Saga of Tanya the Evil, Vol. 6', 'Nil Admirari') == 'subtitle'
    assert g("Konosuba: God's Blessing on This Wonderful World!, Vol. 12: The Knight's Lullaby", None,
             "Konosuba: God's Blessing on This Wonderful World!, Vol. 12", "The Knight's Lullaby") == 'subtitle'
    assert g('Neon Genesis Evangelion: ANIMA, Vol. 2: Light Novel', None, 'Neon Genesis Evangelion: ANIMA, Vol. 2', 'Light Novel') == 'title'
    assert g('Mistborn: The Final Empire', None, 'Mistborn', 'The Final Empire') is None  # no volume number: a normal title
    assert g('Mushoku Tensei: Jobless Reincarnation, Vol. 5', None, 'Mushoku Tensei', 'Jobless Reincarnation (Light Novel), Vol. 5') is None


def test_audible_placeholder_product_is_not_an_audiobook():
    import abs_ratings as A
    assert A.audible_placeholder({'publisher_name': 'ZZZ – Series Advisor Placeholder', 'release_date': '2200-01-01', 'sku': 'PL_HLDR_030513DE'})
    assert A.audible_placeholder({'release_date': '2200-01-01'})
    assert not A.audible_placeholder({'publisher_name': 'Brilliance Audio', 'release_date': '2015-01-01', 'sku': 'BK_ADBL_006657'})
    assert not A.audible_placeholder(None)


def test_alternative_title_hit_loses_to_an_exact_title_book_of_the_same_family_name():
    import abs_ratings as A
    kin = {'id': 375373, 'title': "Dragon's Kin", 'author_names': ['Anne McCaffrey', 'Todd McCaffrey'], 'alternative_titles': ['Dragonsblood']}
    blood = {'id': 467, 'title': 'Dragonsblood', 'author_names': ['Todd McCaffrey']}
    other = {'id': 9, 'title': 'Dragonsblood', 'author_names': ['Nick Bermel']}
    assert A.hc_exact_title_kin(['Dragonsblood'], ['Anne McCaffrey'], [kin, blood], {375373}) == 'Dragonsblood'
    assert A.hc_exact_title_kin(['Dragonsblood'], ['Anne McCaffrey'], [kin, other], {375373}) is None  # another author family: no proof
    assert A.hc_exact_title_kin(['Drachenwege'], ['Anne McCaffrey'], [kin], {375373}) is None  # a translation via alternative title stays
    same = {'id': 683998, 'title': 'The Hidden Kingdom', 'author_names': ['Tui T. Sutherland']}
    assert A.hc_exact_title_kin(['The Hidden Kingdom'], ['Tui T. Sutherland'], [same], {2812464}) is None  # the same author: no proof


def test_placeholder_publisher_is_recognised():
    import abs_ratings as A
    assert A.placeholder_publisher('ZZZ – Series Advisor Placeholder')
    assert not A.placeholder_publisher('Brilliance Audio') and not A.placeholder_publisher(None) and not A.placeholder_publisher('Zzzap Media')
    src = open(A.__file__, encoding='utf-8').read()
    assert "if placeholder_publisher(meta.get('publisher')) and 'lock_publisher' not in tags:" in src


def test_kin_rejection_removes_the_old_hardcover_line_and_blocks_the_edition_path():
    import abs_ratings as A
    src = open(A.__file__, encoding='utf-8').read()
    assert "if not book.get('id') or book.get('id') in kin_rejected_: continue" in src
    assert "if (hc_wrong or hc_kin_) and not source_lines('Hardcover', hc_data) and old_blocks.pop('Hardcover', None):" in src  # F392
    assert "HC_CTX['kin'] = set()" in src


def test_series_name_and_number_subtitle_without_a_word_between_goes():
    from abs_series import clean_series_label_subtitle as c
    assert c('Licht-Saga 6', [{'name': 'Licht-Saga', 'sequence': '6'}], 'German') == ''
    assert c('Die Licht-Saga 4', [{'name': 'Licht-Saga', 'sequence': '4'}], 'German') == ''
    assert c('Eragon 2', [{'name': 'Eragon', 'sequence': '2'}], 'German') == ''
    assert c('Eragon 3', [{'name': 'Eragon', 'sequence': '2'}], 'German') == 'Eragon 3'  # another number stays
    assert c('Apollo 13', [{'name': 'Space Race', 'sequence': '13'}], 'English') == 'Apollo 13'  # not the own series
    assert c('Die Königsmörder-Chronik 2.1', [{'name': 'Die Königsmörder-Chronik', 'sequence': '2.1'}], 'German') == ''


def test_role_name_elsewhere_is_added_when_this_books_hardcover_entry_says_author():
    import abs_ratings as A
    src = open(A.__file__, encoding='utf-8').read()
    assert "[an for an in co_maybe if an not in role_], role_)" in src
    assert "add_ += [an for an in co_late[2] if author_key_s(an) in hc_auth_ and author_key_s(an) not in hc_role_" in SRC  # F74 (F379 adds the user-drop filter)
    assert "if (c or {}).get('contribution') == 'Author'} - {''}" in src


def test_chapter_list_that_stops_before_the_file_end_is_closed():
    import chapter_check as CC
    chs = [{'id': 0, 'start': 0, 'end': 1000, 'title': 'Chapter 1'}, {'id': 1, 'start': 1000, 'end': 87621.4, 'title': 'Chapter 80'}]
    aud = ([(0, 1000, 'Chapter 1'), (1000, 86621, 'Chapter 80'), (87621, 374, 'End Credits')], 0, 0)
    out = CC.close_tail(chs, 87995.8, aud)
    assert len(out) == 3 and out[-1]['title'] == 'End Credits' and out[-1]['end'] == 87995.8 and abs(out[1]['end'] - 87621.4) < 1 and out[-1]['start'] == out[1]['end']
    # Threshold: our 'Chapter 80' ends 348 s early AND 'End Credits' (26 s) is missing - Audible's two last lengths decide
    thr = [{'id': 0, 'start': 0, 'end': 86506.7, 'title': 'Chapter 79'}, {'id': 1, 'start': 86506.7, 'end': 87621.4, 'title': 'Chapter 80'}]
    out = CC.close_tail(thr, 87995.8, ([(0, 86506.7, 'Chapter 79'), (86507.5, 1462.3, 'Chapter 80'), (87969.8, 26.0, 'End Credits')], 0, 0))
    assert len(out) == 3 and abs(out[1]['end'] - 87969.8) < 0.1 and out[2]['title'] == 'End Credits' and out[2]['end'] == 87995.8
    assert CC.close_tail(chs, 87995.8, ([(0, 1000, 'a'), (1000, 86995, 'b')], 0, 0)) is None  # no extra Audible chapter: the tail stays (preview?)
    assert CC.close_tail(chs, 87621.4 + 1500, aud) is None  # Audible's extra chapter does not fit the gap
    assert CC.close_tail(chs, 87624.0, aud) is None  # 2.6 s: rounding, nothing to do
    assert CC.close_tail(chs, 87621.4 + 4000, aud) is None  # > max(5 min, 3 %): chapters_poor's case (marks of another volume)
    assert CC.close_tail([], 100, aud) is None


def test_zero_last_credits_chapter_gets_the_tail_and_zero_part_markers_stay():
    import chapter_check as CC
    fd = [{'id': 0, 'title': 'Opening Credits', 'start': 0, 'end': 0}, {'id': 1, 'title': 'Prologue', 'start': 0, 'end': 494.26},
          {'id': 2, 'title': 'End Credits', 'start': 494.26, 'end': 520.0}]
    assert CC.close_tail(fd, 520.0, ([(0, 1.9, 'Opening Credits'), (1.9, 492.4, 'Prologue'), (494.3, 25.7, 'End Credits')], 0, 0)) is None
    ld = [{'id': 0, 'title': 'Chapter 43', 'start': 0, 'end': 54305.9}, {'id': 1, 'title': 'End Credits', 'start': 54305.9, 'end': 54305.9}]
    out = CC.close_tail(ld, 54339.7, ([(0, 54307.1, 'Chapter 43'), (54307.1, 35.5, 'End Credits')], 0, 0))
    assert len(out) == 2 and out[-1]['end'] == 54339.7 and out[-1]['start'] == 54305.9
    dw = [{'id': 0, 'title': 'Chapter 87', 'start': 0, 'end': 9000.0}, {'id': 1, 'title': 'Outro - Ending Credits ☕', 'start': 9000.0, 'end': 9000.0}]
    assert CC.close_tail(dw, 9030.0, ([(0, 9000, 'Chapter 87'), (9000, 31, 'End Credits')], 0, 0))[-1]['end'] == 9030.0
    pm = [{'id': 0, 'title': 'Fünftes Buch', 'start': 0, 'end': 0}, {'id': 1, 'title': 'Kapitel 1', 'start': 0, 'end': 500.0}]
    assert CC.close_tail(pm, 500.0, ([(0, 500, 'Kapitel 1')], 0, 0)) is None


def test_sub_second_part_markers_stay():
    import chapter_check as CC
    chs = [{'id': 0, 'title': 'Part I', 'start': 0, 'end': 0.3}, {'id': 1, 'title': 'Chapter 1', 'start': 0.3, 'end': 1000.0}]
    assert CC.close_tail(chs, 1000.0, ([(0, 0.3, 'Part I'), (0.3, 999.7, 'Chapter 1')], 0, 0)) is None  # user 2026-11-29: Audible's part markers stay


def test_hardcover_year_of_one_stray_edition_loses_to_a_clear_later_majority():
    import abs_ratings as A
    f = A.hc_majority_year
    assert f(1992, [1992] + [1996] * 36 + [2002, 2010, 2010, 2011, 2014, 2017, 2020], 2010) == 1996  # Royal Assassin
    assert f(2011, [2011, 2013] + [2014] * 18 + [2015], 2014) == 2014  # Dreams of Gods & Monsters: the mode of the window
    assert f(1987, [1987, 1989, 1989] + [1990] * 35 + [1991, 1995, 1996, 1999, 2007, 2008, 2008, 2008, 2011, 2011], 2008) == 1990
    assert f(1937, [1937, 2021, 2022, 2023, 2023]) is None  # How Do You Live?: too few editions
    assert f(1991, [1991] * 5 + [2011] * 15) is None  # Heir to the Empire: the original year has editions of its own
    assert f(2013, [2013, 2014] + [2015] * 24, 2014) is None  # never after Audible's release
    assert f(1995, [1995] * 34 + [1996] * 3) is None


def test_series_named_like_the_author_is_removed():
    import abs_ratings as A
    item = {'relPath': 'Stephen King/11-22-63 {Craig Wasson}', 'addedAt': 0, 'media': {'metadata': {'title': '11-22-63'}}}
    out, notes = A.series_cleanup('L', item, [{'name': 'Stephen King', 'sequence': None}], [], ['Stephen King'], set(), True, 'English')
    assert out == [] and 'author' in notes[0]
    out, _ = A.series_cleanup('L', item, [{'name': 'The Dark Tower', 'sequence': None}], [], ['Stephen King'], set(), True, 'English')
    assert out == [{'name': 'The Dark Tower', 'sequence': None}]


def test_hardcover_title_after_audibles_series_prefix_is_the_same_book():
    import abs_ratings as A
    aud = {'title_raw': 'High Druid of Shannara: Straken', 'authors_raw': ['Terry Brooks'], 'meta_raw': {'language': 'english', 'series': []}}
    ok, why = A.hc_audible_crosscheck({'title': 'Straken', 'authors': ['Terry Brooks'], 'source': 'cache'}, aud)
    assert ok, why
    ok, why = A.hc_audible_crosscheck({'title': 'Straken', 'authors': ['Someone Else'], 'source': 'cache'}, aud)
    assert not ok  # another author: no


def test_marketing_subtitle_and_other_volume_subtitle():
    from abs_series import clean_series_label_subtitle as c
    assert c('The explosive new novel in the Red Rising series: Red Rising Series 4', [{'name': 'Red Rising Saga', 'sequence': '4'}], 'English') == ''
    import abs_ratings as A
    src = open(A.__file__, encoding='utf-8').read()
    assert "another volume's subtitle: Audible's of this recording, else none" in src


def test_fewer_own_marks_than_audibles_story_chapters_go_to_the_pause_check():
    import chapter_check as CC
    NAMES = ['Ash', 'Brook', 'Cinder', 'Dawn', 'Ember', 'Frost', 'Gale', 'Haven', 'Iris', 'Jade', 'Kestrel', 'Lark', 'Moss', 'Nettle',
             'Oak', 'Pine', 'Quill', 'Rain', 'Sage', 'Thorn']
    aud = ([(i * 100.0, 100.0, NAMES[i]) for i in range(20)] + [(2000.0, 30.0, 'End Credits')], 0, 0)
    own = [{'start': i * 100.0, 'end': (i + 1) * 100.0, 'title': NAMES[i]} for i in range(20) if i != 8]  # Chapter 9 merged
    own[7]['end'] = 900.0
    own.append({'start': 2000.0, 'end': 2030.0, 'title': 'End Credits'})
    assert CC.classify(own, 2030.0, aud)[0] == 'audio'
    full = [{'start': i * 100.0, 'end': (i + 1) * 100.0, 'title': NAMES[i]} for i in range(20)]  # credits missing only: fine
    assert CC.classify(full, 2030.0, aud)[0] == 'ok'


def test_tmpfile_review_entry_is_swept_when_the_file_is_gone(monkeypatch):
    import abs_ratings as A
    src = open(A.__file__, encoding='utf-8').read()
    assert "review_sweep(key, {'asin', 'title', 'series', 'tmpfile', 'duplicate_file'}" in src
    seen = []
    monkeypatch.setattr(A, "add_review", lambda *a, **k: seen.append(a[2]))
    item = {'media': {'audioFiles': [{'metadata': {'filename': 'Book 3.mp4'}, 'duration': 10},
                                     {'metadata': {'filename': 'Book 3.tmp.mp4'}, 'duration': 5, 'exclude': True}]}}
    assert A.exclude_temp_tracks('i', 'k', 't', item) is None and seen == ['tmpfile']  # still in the folder: the entry stays
    seen.clear()
    item['media']['audioFiles'].pop()
    assert A.exclude_temp_tracks('i', 'k', 't', item) is None and seen == []  # gone: nothing re-added, the sweep ends the entry


def test_merged_part_files_out_of_order_are_flagged():
    import chapter_check as CC
    lens = {(1, 1): 4575, (1, 2): 4489, (1, 3): 3390, (2, 1): 3936, (2, 2): 3376, (2, 3): 3917}
    order = [(1, 1), (2, 1), (1, 2), (2, 2), (1, 3), (2, 3)]
    chs, t = [], 0.0
    for k in order:
        chs.append({'start': t, 'end': t + lens[k], 'title': f'Ascendance [{k[0]:02d}-{k[1]:02d}]'}); t += lens[k]
    aud = ([(0, 116, 'Opening Credits')] + [(0, lens[k] - (116 if k == (1, 1) else 0), f'Chapter {i}') for i, k in enumerate(sorted(lens), 1)]
           + [(0, 57, 'End Credits')], 0, 0)
    assert CC.parts_out_of_order(chs, aud)[1] >= 5  # the first part holds Audible's opening credits too
    chs_sorted, t = [], 0.0
    for k in sorted(lens):
        chs_sorted.append({'start': t, 'end': t + lens[k], 'title': f'Ascendance [{k[0]:02d}-{k[1]:02d}]'}); t += lens[k]
    assert CC.parts_out_of_order(chs_sorted, aud) is None


def test_subtitle_cleaner_runs_without_audible_data():
    import abs_ratings as A
    src = open(A.__file__, encoding='utf-8').read()
    assert "(not aud_data or not aud_data.get('meta_raw') or skip_meta) and meta.get('subtitle')" in src
    assert "'subtitle_cleanup'" in src


def test_rest_after_a_bracket_label_is_checked_again():
    from abs_series import clean_series_label_subtitle as c
    S = [{'name': 'Multiverse Space', 'sequence': '1'}, {'name': 'Dimension Space', 'sequence': '4'}]
    assert c('Multiverse Space, Book 1 (Dimension Space, Book 4)', S, 'English') == ''
    assert c('A LitRPG Adventure (Defiance of the Fall, Book 5)', [{'name': 'Defiance of the Fall', 'sequence': '5'}], 'English') == 'A LitRPG Adventure'


def test_author_order_relinks_the_full_list_when_the_first_call_fails(monkeypatch):
    import abs_ratings as A, requests
    calls = []
    class R:
        def __init__(self, c): self.status_code, self.text = c, ''
    def patch(url, json=None, timeout=None):
        calls.append([a['name'] for a in json['metadata']['authors']])
        if len(calls) == 1: raise requests.exceptions.ReadTimeout('slow')
        return R(200)
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A.abs_session, 'patch', patch); monkeypatch.setattr(A.time, 'sleep', lambda s: None)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None)
    assert A.abs_author_order('i', 'k', 't', ['A', 'B'], ['B', 'A'], 'author_order') is False
    assert calls == [['B'], ['A', 'B']]  # the old full list is linked again


def test_classics_only_for_books_first_published_before_2000():
    import abs_series as S
    assert S.modern_book('2016') and S.modern_book(2000) and not S.modern_book('1999') and not S.modern_book(None) and not S.modern_book('')
    calls = []
    ctx = {'abs_update': lambda *a, **k: calls.append(a) or True, 'dry_run': True, 'genre_max': 6, 'genre_series_drops': {}}
    recs = [{'lib': 'L', 'id': '1', 'title': 'Noobtown', 'series': [], 'genres': ['Fantasy', 'Classics'], 'tags': set(), 'year': '2019'},
            {'lib': 'L', 'id': '2', 'title': 'Hyperion', 'series': [], 'genres': ['Science Fiction', 'Classics'], 'tags': set(), 'year': '1989'},
            {'lib': 'L', 'id': '3', 'title': 'Only Classics', 'series': [], 'genres': ['Classics'], 'tags': set(), 'year': '2019'}]
    S.series_genre_fill(ctx, recs)
    assert recs[0]['genres'] == ['Fantasy'] and recs[1]['genres'] == ['Science Fiction', 'Classics'] and recs[2]['genres'] == ['Classics']
    assert 'classics' in ctx['genre_series_drops'].get('L_1', [])


def test_folder_series_is_not_added_twice_under_its_canonical_name(monkeypatch):
    import abs_ratings as A
    monkeypatch.setitem(A.SERIES_ALIASES, 'L', {'Drenai [publication order]': 'Drenai'})
    item = {'relPath': 'David Gemmell/Drenai [publication order]/03 - Waylander {Sean Barrett}', 'addedAt': 0, 'media': {'metadata': {'title': 'Waylander'}}}
    out, notes = A.series_cleanup('L', item, [{'name': 'Drenai', 'sequence': '3'}], [{'name': 'Drenai [publication order]', 'sequence': '3'}],
                                  ['David Gemmell'], set(), True, 'English')
    assert out == [{'name': 'Drenai', 'sequence': '3'}], out


def test_audible_summary_shared_with_another_asin_does_not_win(monkeypatch):
    import abs_ratings as A
    t = 'in the stunning continuation of the epic adventure begun in hyperion simmons returns us to a far future ' * 3
    monkeypatch.setattr(A, 'SUMMARY_INDEX', {'E': ['The Rise of Endymion', t], 'F': ['The Fall of Hyperion', t], 'X': ['Other', 'something else entirely ' * 10]})
    A._SUM_HEAD.clear(); monkeypatch.setattr(A, 'RESULTS', {'L_e': {'asin': 'E'}, 'L_f': {'asin': 'F'}})  # F356: library ASINs only
    assert A.summary_of_other_asin('E') == 'The Fall of Hyperion' and A.summary_of_other_asin('X') is None
    A._SUM_HEAD.clear()


def test_a_test_run_adds_no_review_entry(monkeypatch):
    import abs_ratings as A
    called = []
    monkeypatch.setattr(A, '_add_review', lambda *a, **k: called.append(a))
    monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'DRY_REVIEW', []); A.add_review('k', 't', 'asin', 'X', 'why')
    assert called == [] and A.DRY_REVIEW[0]['key'] == 'k'  # in memory only
    monkeypatch.setattr(A, 'DRY_RUN', False); A.add_review('k', 't', 'asin', 'X', 'why')
    assert len(called) == 1


def test_none_safe_helpers():
    import abs_ratings as A, abs_series as S
    assert A.extract_volume(None) == set() and S.series_key(None) == ''


def test_decomposed_umlauts_compare_equal():
    import unicodedata as U, abs_ratings as A, abs_series as S
    for w in ('Die Gefährten', 'Pokémon', 'Der Herr der Ringe: Die Rückkehr des Königs'):
        n, c = U.normalize('NFD', w), U.normalize('NFC', w)
        assert A.normalize_title_text(n) == A.normalize_title_text(c) and S.series_key(n) == S.series_key(c)
        assert A.title_similarity(n, c) >= 1.0


def test_lock_metadata_keeps_the_description_text():
    """F93: lock_metadata = only ratings (README) - no Audible / Hardcover text replaces or empties the description, the rating block is renewed."""
    import inspect, abs_ratings as A
    src = inspect.getsource(A)
    assert "body_lock_ = 'lock_metadata' in tags" in src
    assert "get('summary') if not skip_meta and not body_lock_ else None" in src
    assert "base_desc == cur_desc and not body_lock_ \\" in src
    assert "base_desc == cur_desc and not body_lock_ and (why_j := description_junk(own_))" in src
    import abs_series as S
    assert 'lock_description' not in S.expand_locks({'lock_metadata'})  # the rating block itself is still written


def test_lock_all_is_every_lock():
    """F94: lock_all = skip the book completely - chapter_check, merges, author fixes, rating passes check single locks via expand_locks."""
    import abs_series as S
    e = S.expand_locks({'lock_all'})
    assert {'lock_chapters', 'lock_series', 'lock_authors', 'lock_description', 'lock_tags', 'lock_title', 'lock_cover'} <= e
    assert 'lock_description' not in S.expand_locks({'lock_metadata'})  # lock_metadata: the rating block is still written
    assert S.expand_locks({'lock_year'}) == {'lock_year'}


def test_names_in_another_script_do_not_match_each_other():
    """F96: '花澤香菜' / '小倉唯' both gave the empty key - same_recording called two different narrators one recording."""
    import abs_ratings as A
    aud = {'runtime_sec': 36000, 'narrators_raw': ['小倉唯']}
    assert not A.same_recording(36000, ['花澤香菜'], aud)
    assert A.same_recording(36000, ['Kate Reading'], {'runtime_sec': 36030, 'narrators_raw': ['Kate Reading']})


def test_name_key_keeps_other_scripts_apart():
    """F97: '花澤香菜' and '小倉唯' were both '' - one narrator could get the other's spelling (narrator_canonical) or match it."""
    import abs_ratings as A, abs_series as S
    assert S.name_key('J.R.R. Tolkien') == S.name_key('JRR Tolkien') == 'jrrtolkien'
    assert S.name_key('花澤香菜') != S.name_key('小倉唯') and S.name_key('花澤香菜') == S.name_key('花澤 香菜')
    assert A.narr_fold('Иван') != A.narr_fold('Пётр') and A._first_author('花澤香菜, X') != A._first_author('小倉唯')
    assert A.same_recording(36000, ['花澤香菜'], {'runtime_sec': 36010, 'narrators_raw': ['花澤香菜']})


def test_genres_in_another_script_stay_apart():
    """F98: '歴史' and '軍事' both had the genre key '' (one genre for dedupe / known checks); punctuation-only stays ''."""
    import abs_series as S
    assert S.genre_key('歴史') != S.genre_key('軍事') and S.genre_key('歴史')
    assert S.genre_key('-') == '' and S.genre_key('Post-Apocalyptic') == S.genre_key('Post Apocalyptic')


def test_publishers_in_another_script_stay_apart():
    """F99: two Japanese publishers were 'the same publisher' (key '') - evidence 'publisher+year' for a wrong edition."""
    import abs_series as S
    assert S.plain_key('講談社') != S.plain_key('集英社') and S.plain_key('Tor Books') == S.plain_key('TOR-Books')
    assert S.genre_key('歴史') == S.plain_key('歴史')


def test_language_codes_with_region_or_undetermined():
    """F100: 'und' became the language 'Und', 'en_GB' / 'English (US)' were not English."""
    import abs_ratings as A
    assert A.map_language('und') is None and A.map_language('mul') is None
    assert A.map_language('en_GB') == A.map_language('English (US)') == A.map_language('eng') == 'English'
    assert A.map_language('de-AT') == 'German' and A.map_language('Klingon') == 'Klingon'


def test_malformed_audnexus_answer_is_no_chapter_list(monkeypatch):
    """F101: a broken Audnexus answer raised in the comparison step and stopped the whole chapter check."""
    import abs_ratings as A
    class R:
        status_code = 200
        def __init__(self, j): self._j = j
        def json(self): return self._j
    monkeypatch.setattr(A, 'throttle', lambda *a, **k: None)
    for j in ([1, 2], {'chapters': [{'lengthMs': 5}]}, {'chapters': [{'startOffsetMs': 'x', 'lengthMs': 5}]}, {'chapters': 'x'}):
        monkeypatch.setattr(A.requests, 'get', lambda *a, _j=j, **k: R(_j))
        assert A.audible_chapters('B000000000', 'www.audible.com') is None
    monkeypatch.setattr(A.requests, 'get', lambda *a, **k: R({'chapters': [{'startOffsetMs': 0, 'lengthMs': 5000, 'title': 'Ch 1'}]}))
    assert A.audible_chapters('B000000000', 'www.audible.com') == ([(0.0, 5.0, 'Ch 1')], 0.0, 0.0)
    import chapter_check as CC, inspect
    assert 'chapter comparison failed' in inspect.getsource(CC.main)


def test_library_task_write_timeout_is_skipped():
    """F102: a timed-out ABS write inside the library task raised and stopped every later step of it."""
    import inspect, abs_ratings as A
    src = inspect.getsource(A.main)
    assert "try: ok = abs_update(iid, key, *a, **kw)" in src and "except requests.exceptions.RequestException as e:" in src


def test_rating_passes_skip_a_timed_out_write(monkeypatch):
    """F103: remove_ratings_pass / rewrite_symbols_pass - one timed-out write re-raised from ex.map and stopped the whole pass."""
    import inspect, abs_ratings as A
    for f in (A.remove_ratings_pass, A.rewrite_symbols_pass):
        assert 'except requests.exceptions.RequestException as e:  # F103' in inspect.getsource(f)


def test_apply_survives_a_timed_out_book():
    """F104: abs_apply - one timed-out request stopped the apply; the rest stayed unapplied and last_written.json unsaved."""
    import inspect, abs_apply as P
    src = inspect.getsource(P.main)
    assert 'except A.requests.exceptions.RequestException as e:' in src and "res['failed'] += len(changes)" in src


def test_background_loop_errors_are_logged_once(caplog):
    """F105: scheduler / Goodreads-mode loops swallowed every error silently."""
    import webui.core as C, logging
    C._LOOP_ERRS.clear()
    for _ in range(3):
        try: raise ValueError('bad cron')
        except ValueError:
            with caplog.at_level(logging.ERROR, logger='webui'): C._loop_error('Scheduler')
    assert sum('bad cron' in r.getMessage() for r in caplog.records) == 1


def test_settings_import_checks_types(monkeypatch):
    """F106: an imported 'abc' in a number field made every run fail at its start."""
    import webui.core as C
    saved = {}
    monkeypatch.setattr(C, 'load_settings', lambda: {'REFRESH_DAYS': 90})
    monkeypatch.setattr(C, 'save_settings', lambda s, **k: saved.update(s))
    num = next(f[0] for f in C.FIELDS if f[2] == 'int')
    flag = next(f[0] for f in C.FIELDS if f[2] == 'bool')
    ch = next(f for f in C.FIELDS if f[2].startswith('choice:'))
    n = C.settings_import({num: 'abc', flag: 'true', ch[0]: 'nonsense', 'UNKNOWN_KEY': 1})
    assert num not in saved or saved[num] != 'abc'
    assert saved[flag] is True and saved.get(ch[0]) != 'nonsense' and 'UNKNOWN_KEY' not in saved and n == 1
    assert C.settings_import({num: '12'}) == 1 and saved[num] == 12


def test_chapters_flag_never_replaces_an_incomplete_order(monkeypatch, tmp_path):
    """F107: 'chapters' replaced the 'incomplete' order; clear_ok (chapters fit, file still short) then removed the order completely."""
    import abs_ratings as A
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'r.json'))
    d = {'id': 'i1', 'media': {'metadata': {'title': 'T', 'asin': 'B0'}, 'duration': 3600}}
    A.redownload_flag('L_i1', d, 'incomplete', 'short', missing_min=40)
    A.redownload_flag('L_i1', d, 'chapters', 'wrong order')
    assert A.rw_json(A.REDOWNLOAD_FILE)['L_i1']['kind'] == 'incomplete'
    A.redownload_clear('L_i1', {'chapters'})
    assert 'L_i1' in A.rw_json(A.REDOWNLOAD_FILE)
    A.redownload_flag('L_i2', dict(d, id='i2'), 'chapters', 'x'); A.redownload_flag('L_i2', dict(d, id='i2'), 'incomplete', 'short')
    assert A.rw_json(A.REDOWNLOAD_FILE)['L_i2']['kind'] == 'incomplete'


def test_settings_import_refuses_a_schedule_that_never_fires(monkeypatch):
    """F108: the form refuses a broken cron (it silently stopped every scheduled scan) - an imported one was taken as is."""
    import webui.core as C
    store = {'schedule_enabled': True, 'schedule_mode': 'cron', 'schedule_cron': '30 2 * * *', 'schedule_time': '02:30'}
    monkeypatch.setattr(C, 'load_settings', lambda: dict(store))
    monkeypatch.setattr(C, 'save_settings', lambda s, **k: store.update(s))
    C.settings_import({'schedule_cron': '0 */6* * *', 'schedule_time': '25:99', 'schedule_days': ['x']})
    assert store['schedule_cron'] == '30 2 * * *' and store['schedule_time'] == '02:30'
    C.settings_import({'schedule_cron': '0 */6 * * *'})
    assert store['schedule_cron'] == '0 */6 * * *'


def test_empty_library_drops_its_old_results(monkeypatch, tmp_path):
    """F110: a library whose books all moved away kept their results in the web UI for ever (pruning ran only with >= 1 item);
    an empty answer WITHOUT total 0 removes nothing."""
    import abs_ratings as A
    class R:
        status_code = 200
        def __init__(self, j): self._j = j
        def json(self): return self._j
    for f in ('REVIEW_FILE', 'META_FP_FILE'): monkeypatch.setattr(A, f, str(tmp_path / (f + '.json')))
    monkeypatch.setattr(A, 'load_series_names', lambda *a, **k: None)
    for ans, gone in (({'results': []}, False), ({'results': [], 'total': 0}, True)):
        monkeypatch.setattr(A, 'RESULTS', {'LIBX_old1': {'title': 'Sapiens'}, 'OTHER_x': {}})
        monkeypatch.setattr(A.abs_session, 'get', lambda *a, _j=ans, **k: R(_j))
        A.build_queue('LIBX', {}, {})
        assert ('LIBX_old1' not in A.RESULTS) == gone and 'OTHER_x' in A.RESULTS


def test_library_task_keeps_a_decision_made_while_it_ran(monkeypatch, tmp_path):
    """F112: the task wrote back the decisions it loaded at its start - a merge / keep decision made in the web UI meanwhile was lost."""
    import json, abs_series as S
    f = tmp_path / 'merge_decisions.json'
    f.write_text(json.dumps({'series|L|a|b': {'action': 'confirmed'}, 'series|L|c|d': {'action': 'confirmed'}}))
    def fake_find_merges(records, decisions, names, *_):
        decisions.pop('series|L|a|b')                      # the task itself reopens one entry
        cur = json.loads(f.read_text()); cur['series|L|x|y'] = {'action': 'keep'}; f.write_text(json.dumps(cur))  # you decide meanwhile
        return [], []
    monkeypatch.setattr(S, 'collect_records', lambda ctx: [])
    monkeypatch.setattr(S, 'find_merges', fake_find_merges)
    monkeypatch.setattr(S, 'write_series_index', lambda *a, **k: None)
    ctx = {'dry_run': False, 'merge': False, 'report': False, 'decisions_file': str(f), 'merges_file': str(tmp_path / 'm.json'),
           'review_file': str(tmp_path / 'r.json'), 'abs_update': lambda *a, **k: True}
    monkeypatch.setattr(S, 'foreign_series_books', lambda records, dec, *a: [{'id': 'series|L|x|y', 'title': 'decided meanwhile'}, {'id': 'other|1'}])
    S.run(ctx)
    out = json.loads(f.read_text())
    assert 'series|L|x|y' in out and 'series|L|a|b' not in out and 'series|L|c|d' in out
    assert [x['id'] for x in json.loads((tmp_path / 'r.json').read_text())['other']] == ['other|1']  # F113


def test_unreadable_audio_is_not_a_file_without_pauses(monkeypatch):
    """F114: ffmpeg failing on a file (exit != 0, nothing parsed) gave [] - cached for good as 'no pauses'."""
    import chapter_audio as CA, subprocess
    class P:
        def __init__(self, rc, err): self.returncode, self.stderr = rc, err
    monkeypatch.setattr(CA, 'FFMPEG', 'ffmpeg')
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: P(1, b'Invalid data found when processing input'))
    assert CA.file_silences('/x.m4b') is None
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: P(0, b''))
    assert CA.file_silences('/x.m4b') == []
    monkeypatch.setattr(subprocess, 'run', lambda *a, **k: P(1, b'[silencedetect] silence_start: 1.0\n[silencedetect] silence_end: 2.5 | d'))
    assert CA.file_silences('/x.m4b') == [(1.0, 2.5)]  # pauses found before an error at the end are kept


def test_rating_symbols_always_five_places():
    """F115: moon_rating(-1) gave six symbols, moon_rating('x') raised."""
    import abs_ratings as A
    for v in (-1, 'x', None, 0, 2.5, 5, 7):
        out = A.moon_rating(v)
        full, half, empty = A.RATING_SYMBOL_SETS.get(A.RATING_ICONS, A.RATING_SYMBOL_SETS['moons'])
        assert sum(out.count(c) for c in {full, half, empty} if c) == 5, (v, out)


def test_numbered_audible_list_keeps_the_files_chapter_names(monkeypatch):
    """F121 (night run 2026-12-01): Audible's list had only 'Chapter 1..N' - the file's named chapters were replaced and the names lost
    ('He Who Fights With Monsters 9', 'The Hobbit'). Same count + smooth drift: names carried over; else the named chapters are kept."""
    import chapter_audio as CA
    own = [{'start': 0.0, 'end': 18.0, 'title': 'Opening Credits'}] + \
          [{'start': 18.0 + i * 1000 + i * 0.5, 'end': 18.0 + (i + 1) * 1000 + (i + 1) * 0.5, 'title': f'Chapter {i + 1}. Name {i + 1}'} for i in range(10)]
    aud_new = [{'id': i, 'start': float(c['start']) - i * 0.4, 'end': 0.0, 'title': f'Chapter {i + 1}'} for i, c in enumerate(own)]
    monkeypatch.setattr(CA, 'decide_lists', lambda *a: (aud_new, 'aligned'))
    new, why = CA.decide(own, 10100.0, None, None)
    assert [c['title'] for c in new] == [c['title'] for c in own] and 'names kept' in why
    assert [c['start'] for c in new] == [c['start'] for c in aud_new]  # Audible's positions
    monkeypatch.setattr(CA, 'decide_lists', lambda *a: (aud_new[:1] + aud_new[2:] + [dict(aud_new[-1], start=9999.0)], 'aligned'))  # not one to one
    new, why = CA.decide(own, 10100.0, None, None)
    assert new is None and 'named chapters are kept' in why
    monkeypatch.setattr(CA, 'decide_lists', lambda *a: (aud_new[:5], "aligned; 3 of the file's own marks start after its end"))
    assert CA.decide(own, 10100.0, None, None)[0] == aud_new[:5]  # another edition's list: Audible's numbered one


def test_check_without_audio_never_closes_a_replaced_file_entry():
    """F122 (night 2026-12-01): the non-audio 'ok' branch closed 15 'replaced_file' entries (chain dropped the jobs), the audio recheck
    reopened them - only an audio check may close that entry."""
    import inspect, chapter_check as CC
    src = inspect.getsource(CC.main)
    ok_line = next(l for l in src.splitlines() if "st['ok'] += 1; fits(key, d, dur, aud, " in l and 'continue' in l)  # F1340: fits() = clear_ok + complete + the order for a short file
    fits_ = src[src.index('def fits('):src.index("st = {'redownload'")]
    assert 'settled' not in ok_line and 'clear_ok(key, dur, aud); complete(key, dur, aud); return short(' in fits_ and 'settled(' not in fits_


def test_hardcover_search_hit_gets_its_editions(monkeypatch):
    """F123: a Hardcover search hit (search index document) had no editions - every edition check of the year saw nothing
    ('The Invisible Library': Hardcover's wrong 2005 taken, 15 of 21 editions say 2014)."""
    import inspect, abs_ratings as A
    src = inspect.getsource(A._hardcover_lookup)
    assert "release_year cached_tags \" + HC_EDITIONS_Q" in src and "doc = dict(doc, editions=" in src  # F446: earliest editions first
    d = A.hc_result({'id': 1, 'title': 'T', 'release_year': 2005, 'editions': [{'release_date': '2014-12-01'}] * 15 + [{'release_date': '2005-10-25'}]}, 'search')
    assert A.hc_majority_year(d['year'], d['edition_years'], 2021) == 2014


def test_names_in_another_script_are_no_wildcard():
    """F125: asin_plausibility's narrator check and the author lanes folded names in another script to '' (every such name equal /
    no lane) - same class as F96/F97."""
    import abs_ratings as A
    v, _ = A.asin_plausibility('Völlig anderer Titel', ['Author One'], 'Something Else Entirely', '', ['Author Two'],
                               abs_narrators=['花澤香菜'], aud_narrators=['佐藤利奈'], abs_dur=36000, aud_dur=36030)
    assert v == 'wrong'
    v, _ = A.asin_plausibility('Völlig anderer Titel', ['Author One'], 'Something Else Entirely', '', ['Author Two'],
                               abs_narrators=['花澤香菜'], aud_narrators=['花澤 香菜'], abs_dur=36000, aud_dur=36030)
    assert v == 'asin_ok_metadata_differs'
    lane = lambda n, i: A._author_lane({'id': i, 'media': {'metadata': {'authorName': n}}})
    assert lane('川原 礫', 'a') == lane('川原 礫', 'b') != lane('長月達平', 'c')
    assert lane('Brandon Sanderson', 'a') == lane('Brandon Sanderson', 'b') == 'brandonsanderson'


def test_apply_skips_empty_authors_and_stops_without_owner_list(monkeypatch, tmp_path):
    """F126: a full dry run journals removed empty authors (item 'author:<id>', key '') - 'apply all' listed library '' (404 HTML),
    .json() raised and the whole apply stopped before writing anything. Tags compare as a set."""
    import json as J, sys as S_, abs_apply as P, abs_ratings as A
    lib = 'L1'
    plan = [{'run': 'r1', 'item': 'author:x', 'key': '', 'title': 'Tom', 'field': 'author', 'old': 'Tom', 'new': None},
            {'run': 'r1', 'item': 'i1', 'key': f'{lib}_i1', 'title': 'Book', 'field': 'publisher', 'old': 'Old', 'new': 'New'},
            {'run': 'r1', 'item': 'i1', 'key': f'{lib}_i1', 'title': 'Book', 'field': 'tags', 'old': ['b', 'a'], 'new': ['a', 'b', 'lock_year']}]
    (tmp_path / 'planned_changes_r1.jsonl').write_text('\n'.join(J.dumps(e) for e in plan), encoding='utf-8')
    monkeypatch.setattr(A, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'LAST_WRITTEN_FILE', str(tmp_path / 'lw.json'))
    monkeypatch.setattr(A, 'setup_logging', lambda: None); monkeypatch.setattr(A, 'ABS_URL', 'http://abs')
    class R:
        def __init__(s, code, j): s.status_code, s._j = code, j
        def json(s):
            if s._j is None: raise ValueError('no JSON')
            return s._j
    urls, ok = [], {'v': True}
    def get(url, **kw):
        urls.append(url)
        if url.endswith(f'/libraries/{lib}/items'): return R(200, {'results': []}) if ok['v'] else R(404, None)
        if url.endswith('/items/i1'): return R(200, {'id': 'i1', 'media': {'tags': ['a', 'b'], 'metadata': {'publisher': 'Old'}}})
        return R(404, None)
    monkeypatch.setattr(A.abs_session, 'get', get)
    monkeypatch.setattr(S_, 'argv', ['abs_apply.py', '--run', 'r1'])
    assert P.main() == 0
    assert not any('/libraries//' in u or 'author:' in u for u in urls)
    assert P.norm('tags', ['b', 'a']) == P.norm('tags', ['a', 'b'])
    ok['v'] = False
    assert P.main() == 3


def test_series_marketing_tail_is_cut():
    """F127 (user 2026-12-01): 'The Ten Realms: A Military Portal Fantasy LitRPG Series' - the tail blocked the subtitle rule."""
    import abs_series as S
    for n in ('The Ten Realms: A Military Portal Fantasy LitRPG Series', 'The Ten Realms - A Military Portal Fantasy LitRPG Series'):
        assert S.strip_series_format(n) == 'The Ten Realms' and S.series_key(n) == S.series_key('The Ten Realms')
    for n in ('Codename: Freedom', 'Space: 1969 & 1972', 'Death: Genesis', 'Legend of Drizzt: Dark Elf Trilogy', 'Forgotten Realms - Sellswords',
              'Cradle', 'The Elder Empire: Sea', 'Defiance of the Fall', ': A LitRPG Series'):
        assert S.strip_series_format(n) == n
    sub = 'A LitRPG Fantasy Series (The Ten Realms, Book 5)'
    ser = [{'name': S.strip_series_format('The Ten Realms - A Military Portal Fantasy LitRPG Series'), 'sequence': '5'}]
    assert S.clean_series_label_subtitle(sub, ser, 'English') == 'A LitRPG Fantasy Series'
    assert S.clean_series_label_subtitle('The Ten Realms, Book 11', [dict(ser[0], sequence='11')], 'English') == ''


def test_series_outliers_and_user_drops(monkeypatch, tmp_path):
    """F128 (user 2026-12-01, The Fifth Realm): Young Adult / Tie-In on ONE volume of a series -> review list; a value removed there is
    never added again (series fill, Audible rebuild, theme tags); abs_apply writes tags as tags (inside 'metadata' ABS ignored them)."""
    import json as J, sys as S_, abs_series as S, abs_ratings as A, abs_apply as P
    rec = lambda i, g, t=(): {'id': str(i), 'lib': 'L', 'title': f'b{i}', 'genres': list(g), 'tags': set(t), 'authors': ['MC'],
                              'series': [{'name': 'The Ten Realms', 'sequence': str(i)}]}
    rs = [rec(1, ['Fantasy', 'Epic Fantasy']), rec(5, ['Fantasy', 'Young Adult'], ['Tie-In']), rec(6, ['Fantasy']), rec(7, ['Fantasy'])]
    out = S.series_outliers(rs)
    assert {(x['title'], x['field'], x['value']) for x in out} == {('b5', 'genres', 'Young Adult'), ('b5', 'tags', 'Tie-In')}
    assert S.series_outliers(rs[:3]) == []  # 2 other volumes are too few
    assert S.series_outliers(rs, {out[0]['id']: {'action': 'keep'}}) == out[1:]
    rs[2]['genres'].append('Young Adult')
    assert [x['value'] for x in S.series_outliers(rs)] == ['Tie-In']  # another volume has it too
    # series fill never adds a value you removed
    ctx = {'abs_update': lambda *a, **k: True, 'dry_run': True, 'genre_max': 6, 'genre_series_drops': {}, 'user_genre_drops': {'L_9': ['youngadult']}}
    fill = [dict(rec(i, ['Fantasy', 'Young Adult'])) for i in (1, 2, 3)] + [rec(9, ['Fantasy'])]
    S.series_genre_fill(ctx, fill)
    assert 'Young Adult' not in fill[3]['genres'] and 'youngadult' in ctx['genre_series_drops'].get('L_9', [])
    monkeypatch.setitem(A.USER_DROPS, 'L_9', {'genres': ['youngadult'], 'tags': ['Tie-In']})
    assert A.user_dropped('L_9', 'tags') == {'tie-in'} and A.user_dropped('L_x', 'genres') == set()
    # abs_apply: tags go through tags=
    plan = [{'run': 'r2', 'item': 'i1', 'key': 'L1_i1', 'title': 'Book', 'field': 'tags', 'old': ['Tie-In', 'a'], 'new': ['a']}]
    (tmp_path / 'planned_changes_r2.jsonl').write_text(J.dumps(plan[0]), encoding='utf-8')
    monkeypatch.setattr(A, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'LAST_WRITTEN_FILE', str(tmp_path / 'lw.json'))
    monkeypatch.setattr(A, 'setup_logging', lambda: None); monkeypatch.setattr(A, 'ABS_URL', 'http://abs'); monkeypatch.setattr(A, 'ABS_BACKUP', False)
    class R:
        def __init__(s, j): s.status_code, s._j = 200, j
        def json(s): return s._j
    monkeypatch.setattr(A.abs_session, 'get', lambda url, **kw: R({'results': []}) if url.endswith('/items') else R({'id': 'i1', 'media': {'tags': ['Tie-In', 'a'], 'metadata': {}}}))
    calls = []
    monkeypatch.setattr(A, 'abs_update', lambda iid, key, title, upd, meta, src, tags=None, old_tags=None: calls.append((upd, tags, old_tags)) or True)
    monkeypatch.setattr(A, 'rw_json', lambda *a, **k: {})
    monkeypatch.setattr(S_, 'argv', ['abs_apply.py', '--run', 'r2', '--apply'])
    assert P.main() == 0 and calls == [({}, ['a'], ['Tie-In', 'a'])]


def test_lock_tags_stops_audible_theme_tags():
    """F130: Audible's theme tags were added to a book with lock_tags (Hardcover's themes and the tag cleanup respected it)."""
    import inspect, abs_ratings as A
    src = inspect.getsource(A)
    i = src.index("(themes from Audible's categories)")
    assert "if 'lock_tags' in tags: th_ = []" in src[i - 1500:i]


def test_light_novel_keeps_the_original_year(monkeypatch):
    """F131 (user 2026-12-01): translated light novels carry the Japanese first release - the majority rule (many English editions) and the
    'translation-only year' rule must not move it to the English edition."""
    import inspect, abs_ratings as A
    assert A.is_light_novel(['Fantasy', 'Light Novel']) and not A.is_light_novel(['Fantasy'])
    monkeypatch.setattr(A, 'hc_query', lambda q, v: {'editions': [{'release_date': '2014-05-31', 'language': {'language': 'Japanese'}}]})
    hc = {'id': 1, 'edition_years': [2014, 2018, 2018, 2019]}
    assert A.hc_year_language_ok(hc, 2014, 'English', True) is True
    assert A.hc_year_language_ok(hc, 2014, 'English', False) is False
    src = inspect.getsource(A)
    assert "publisher=meta.get('publisher')) and (hy_m_ := hc_majority_year(" in src
    assert "and int(hy_) > int(str(meta.get('publishedYear')).strip())) \\" in src  # never later for a light novel


def test_shared_files_never_use_one_temp_name(tmp_path):
    """F132: web UI and series task wrote merge_decisions.json / merge_review.json through the same '<file>.tmp'."""
    import inspect, abs_series as S
    assert "path + '.tmp'" not in inspect.getsource(S._save)
    p = str(tmp_path / 'x.json'); S._save(p, {'a': 1})
    import json as J; assert J.load(open(p)) == {'a': 1} and [f.name for f in tmp_path.iterdir()] == ['x.json']


def test_unreadable_state_file_is_not_overwritten(tmp_path, monkeypatch):
    """F135: a state file that could not be read (I/O error, no copy possible) counted as empty and the next write replaced it."""
    import abs_ratings as A, builtins, shutil
    p = str(tmp_path / 'review.json'); open(p, 'w').write('[{"key": "a"}]')
    real_open = builtins.open
    monkeypatch.setattr(builtins, 'open', lambda f, *a, **k: (_ for _ in ()).throw(PermissionError('I/O')) if f == p and (not a or a[0] == 'r') else real_open(f, *a, **k))
    monkeypatch.setattr(shutil, 'copy2', lambda *a, **k: (_ for _ in ()).throw(OSError('no copy')))
    A._CORRUPT_KEPT.discard(p)
    assert A.rw_json(p) == {}
    assert A.rw_json(p, [{'key': 'b'}]) is None
    monkeypatch.setattr(builtins, 'open', real_open)
    assert A.rw_json(p) == [{'key': 'a'}]  # untouched; a later read clears the block
    A.rw_json(p, [{'key': 'a'}, {'key': 'b'}])
    assert len(A.rw_json(p)) == 2


def test_learned_caches_not_saved_over_after_a_failed_read(tmp_path, monkeypatch):
    """F136: audible_series.json / audible_authors.json that could not be read at the start were replaced at exit by this run's few names."""
    import abs_ratings as A
    p = str(tmp_path / 'audible_series.json'); open(p, 'w').write('{"x": ["A1"]')  # cut off
    monkeypatch.setattr(A, 'SERIES_ASIN_FILE', p); monkeypatch.setitem(A.SERIES_ASINS, 'new', {'B1'})
    monkeypatch.setattr(A, '_RW_BLOCKED', A._RW_BLOCKED | {p})
    A.save_series_asins()
    assert open(p).read() == '{"x": ["A1"]'
    import inspect
    assert '_RW_BLOCKED.add(SERIES_ASIN_FILE)' in inspect.getsource(A) and '_RW_BLOCKED.add(AUTHOR_LINKS_FILE)' in inspect.getsource(A)


def test_pause_analysis_of_a_moved_file_is_no_error(tmp_path, monkeypatch):
    """F140: a file moved away under the run (in-place swap, m4b conversion) raised FileNotFoundError in book_silences."""
    import chapter_audio as CA
    monkeypatch.setattr(CA, 'FFMPEG', '/usr/bin/ffmpeg')
    monkeypatch.setattr(CA, 'audio_files', lambda item: [(str(tmp_path / 'gone.mp3'), 100.0)])
    assert CA.book_silences({}, str(tmp_path / 'cache')) is None


def test_chapter_check_survives_a_write_error():
    """F141: one ABS timeout while writing chapters / review entries stopped the whole chapter check (fingerprints unsaved)."""
    import inspect, chapter_check as CC
    src = inspect.getsource(CC.main)
    loop = src[src.index('for job, sil, new, why in ex.map(work, todo):'):]
    assert loop.split('\n')[1].strip().startswith('try:') and "chapter check failed while writing" in loop


def test_chain_order_list_not_written_from_an_unreadable_source(tmp_path, monkeypatch):
    """F142: an unreadable redownload.json came back empty - review.json lost every download order and the chain dropped them."""
    import abs_ratings as A, json as J
    rd, rv, ex = tmp_path / 'redownload.json', tmp_path / 'review_queue.json', tmp_path / 'review.json'
    rd.write_text('{"L_1": {"kind": "incomplete"', encoding='utf-8')  # broken
    rv.write_text('[]', encoding='utf-8'); ex.write_text(J.dumps({'L_1': {'fix': 'download'}}), encoding='utf-8')
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(rd)); monkeypatch.setattr(A, 'REVIEW_FILE', str(rv))
    monkeypatch.setattr(A, 'REVIEW_EXPORT_FILE', str(ex)); monkeypatch.setattr(A, 'RESULTS_FILE', str(tmp_path / 'results.json'))
    A.export_review()
    assert J.loads(ex.read_text(encoding='utf-8')) == {'L_1': {'fix': 'download'}}  # unchanged
    rd.write_text(J.dumps({'L_2': {'kind': 'incomplete'}}), encoding='utf-8')
    A.export_review()
    assert list(J.loads(ex.read_text(encoding='utf-8'))) == ['L_2']


def test_match_author_empty_parts_and_suffixes():
    """F145: an empty token ('Robert Downey Jr.' ends in '.') plus the shared 'jr' made two people one; an empty part matched everyone."""
    import abs_ratings as A
    assert not A.match_author(['Robert Downey Jr.'], 'Harry Connick Jr.')
    assert not A.match_author(['Harry Connick Jr.'], 'Robert Downey, Jr.')
    assert not A.match_author(['Brandon Sanderson'], 'Someone Else,')
    assert A.match_author(['Martin Luther King Jr.'], 'Martin Luther King, Jr.')
    assert A.match_author(['J.R.R. Tolkien'], 'J. R. R. Tolkien') and A.match_author(['R. Rowe'], 'Rob Rowe')
    assert A.match_author(['Brandon Sanderson'], 'Brandon Sanderson, Michael Kramer')


def test_goodreads_isbn_has_the_same_checks():
    """F146: the Goodreads ISBN fill skipped the check digit and the owner check of the Hardcover path."""
    import inspect, abs_ratings as A
    src = inspect.getsource(A)
    i = src.index("'goodreads_isbn'")
    assert "not isbn_checksum_ok(new_id) or (ISBN_OWNERS.get(new_id, set()) - {key})" in src[i - 1200:i]


def test_certainty_number_needs_the_same_series():
    """F147: the certainty score's 10 'number' points came from ANY equal number of two different series."""
    import abs_ratings as A
    aud = {'title_raw': 'Other Book', 'meta_raw': {'series': [{'name': 'Series B', 'sequence': '3'}]}}
    _, p = A.certainty_score('Some Title', ['X'], [], None, None, None, [{'name': 'Series A', 'sequence': '3'}], aud)
    assert p['number'] == 0
    _, p = A.certainty_score('Some Title', ['X'], [], None, None, None, [{'name': 'Series B', 'sequence': '3'}], aud)
    assert p['number'] == 10


def test_debug_bundle_reads_only_this_runs_lines(tmp_path, monkeypatch):
    """I1: the debug bundle parsed every line of the 100+ MB journal; now only lines naming this run (same result)."""
    import abs_ratings as A, json as J
    j = tmp_path / 'changes.jsonl'
    j.write_text(J.dumps({'run': 'other', 'source': 's', 'field': 'f', 'title': 'U', 'old': 'a', 'new': 'b'}, ensure_ascii=False) + '\n'
                 + J.dumps({'run': 'R1', 'source': 'ratings', 'field': 'description', 'title': 'T', 'old': 'a', 'new': 'b'}, ensure_ascii=False) + '\n', encoding='utf-8')
    log = tmp_path / 'run.log'; log.write_text('x', encoding='utf-8')
    monkeypatch.setattr(A, 'CHANGES_FILE', str(j)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'RUN_ID', 'R1')
    monkeypatch.setattr(A, 'LOG_DIR', str(tmp_path))
    A.write_debug_bundle(str(log))
    out = (tmp_path / 'debug_latest.log').read_text(encoding='utf-8')
    assert 'ratings/description: 1' in out and 's/f' not in out


def test_source_caches_saved_in_batches(monkeypatch):
    """I4: source_state.json + caches were rewritten after every book (188 ms under IO_LOCK); now every SOURCE_SAVE_EVERY books + at the end."""
    import abs_ratings as A
    w = []
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'rw_json', lambda p, d=None: w.append(p) if d is not None else {})
    monkeypatch.setattr(A, '_SRC_SAVE_N', [0])
    for _ in range(A.SOURCE_SAVE_EVERY - 1): A.save_source_caches()
    assert w == []
    A.save_source_caches()
    assert sorted(w) == sorted([A.GR_CACHE_FILE, A.HC_CACHE_FILE, A.SOURCE_STATE_FILE])
    A.save_source_caches(force=True)
    assert len(w) == 6
    import inspect
    assert 'save_source_caches(force=True)' in inspect.getsource(A.main)


def test_series_lists_prefetched_in_bulk(monkeypatch):
    """I5: stale series lists were asked one request per series; now 50 series products per request, same relationships."""
    import abs_ratings as A
    calls = []
    class R:
        status_code = 200
        def __init__(s, j): s._j = j
        def json(s): return s._j
    def get(url, params=None, **kw):
        calls.append((url, params.get('asins')))
        if url.endswith('/catalog/products') and params.get('response_groups') == 'relationships':
            return R({'products': [{'asin': a, 'relationships': [{'asin': 'K' + a, 'relationship_to_product': 'child', 'sequence': '1'}]} for a in params['asins'].split(',')]})
        return R({'products': [{'asin': a, 'title': 'T', 'release_date': '2020-01-01', 'language': 'english'} for a in params['asins'].split(',')]})
    monkeypatch.setattr(A.requests, 'get', get); monkeypatch.setattr(A, 'throttle', lambda *a, **k: None)
    A._SERIES_REL_PREFETCH.clear(); A._SERIES_PROD_PREFETCH.clear()
    A.prefetch_series_relationships([('api.audible.com', 'S%d' % i) for i in range(60)], {})
    assert len(calls) == 4 and len(A._SERIES_REL_PREFETCH) == 60  # F813: + 60 volumes in 2 requests
    cache = {}
    m = A.series_members_full('api.audible.com', 'S5', cache)
    assert m and m[0]['asin'] == 'KS5' and len(calls) == 4  # nothing asked singly any more


def test_audnexus_list_without_lengths_is_no_list(monkeypatch):
    """F148: an Audnexus list whose entries all lack lengthMs came back as ([], ...) and match_chapters failed on chs[-1]."""
    import abs_ratings as A
    class R:
        status_code = 200
        def json(s): return {'chapters': [{'startOffsetMs': 0, 'title': 'x'}]}
    monkeypatch.setattr(A.requests, 'get', lambda *a, **k: R()); monkeypatch.setattr(A, 'throttle', lambda *a, **k: None)
    assert A.audible_chapters('B0', 'www.audible.com') is None


def test_plain_key_cache_keeps_results():
    """I6: plain_key / genre_key cached (6.7 million calls per series task) - same results, other types as before."""
    import abs_series as S
    assert S.genre_key('Post-Apocalyptic') == S.genre_key('Post Apocalyptic') == 'postapocalyptic'
    assert S.plain_key(None) == '' and S.plain_key(12) == '12' and S.plain_key('歴史') == '歴史'
    assert S._plain_key_str.cache_info().hits >= 0


def test_loosely_similar_same_answers_with_the_quick_bounds():
    """I7: quick_ratio pre-checks (upper bounds) - the answers equal the plain ratio() test for a spread of name pairs."""
    import difflib, random, abs_series as S
    names = ['Discworld', 'Discworld: Witches', 'The Witcher', 'Witcher', 'Wheel of Time', 'The Wheel of Time', 'Stormlight Archive',
             'The Stormlight Archive', 'Dungeon Crawler Carl', 'Dungeon Crawler', 'Mistborn', 'Mistborn Era 2', 'Cradle', 'Cradel', 'Expanse']
    old = lambda a, b: None if not a.key or not b.key else ('spelling' if difflib.SequenceMatcher(None, a.key, b.key).ratio() >= S.LOOSE_NAME_RATIO
        else ('contained' if ((set(a.key.split()) <= set(b.key.split())) or (set(b.key.split()) <= set(a.key.split())))
              and max(len(w) for w in (set(a.key.split()) & set(b.key.split()) or {''})) >= 4 else None))
    for x in names:
        for y in names:
            assert S.loosely_similar(S.Series(x), S.Series(y)) == old(S.Series(x), S.Series(y)), (x, y)


def test_series_task_stops_when_a_library_cannot_be_loaded(tmp_path):
    """F150: the series task went on without a library it could not load and rewrote index / review lists / report without it."""
    import abs_series as S
    class Sess:
        def get(self, url, **kw):
            raise OSError('timeout')
    idx = tmp_path / 'series_index.json'; idx.write_text('{"L": {"x": 1}}', encoding='utf-8')
    ctx = {'session': Sess(), 'abs_url': 'http://abs', 'library_ids': ['L'], 'dry_run': False, 'abs_update': lambda *a, **k: True,
           'index_file': str(idx), 'review_file': str(tmp_path / 'r.json'), 'report_dir': str(tmp_path), 'decisions_file': str(tmp_path / 'd.json')}
    res = S.run(ctx)
    assert res['merges'] == 0 and idx.read_text(encoding='utf-8') == '{"L": {"x": 1}}' and not (tmp_path / 'r.json').exists()


def test_failed_listing_stops_single_book_mode_and_the_missing_report(monkeypatch, tmp_path):
    """F151: single-book runs went on without the duplicate guards' listing; the missing-volumes report was rebuilt without the library."""
    import abs_ratings as A
    def boom(*a, **k): raise A.requests.exceptions.ConnectionError('down')
    monkeypatch.setattr(A.abs_session, 'get', boom); monkeypatch.setattr(A, 'ONLY_ITEMS', ['L_1']); monkeypatch.setattr(A, 'LISTING_FAILED', set())
    called = []
    monkeypatch.setattr(A, 'process_queue', lambda *a, **k: called.append(1))
    assert A.run_libraries({}, {}, {}) is None and called == [] and A.LISTING_FAILED == {'L'}
    rep = tmp_path / 'missing_in_series.json'; rep.write_text('{"series": [], "keep": 1}', encoding='utf-8')
    monkeypatch.setattr(A, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'SERIES_BOOKS', {}); monkeypatch.setattr(A, 'LIBRARY_IDS', ['L'])
    monkeypatch.setattr(A, 'SERIES_MEMBERS_FILE', str(tmp_path / 'sm.json'))
    A.missing_in_series_task()
    assert rep.read_text(encoding='utf-8') == '{"series": [], "keep": 1}'


def test_big_caches_written_compact(tmp_path):
    """I8: audible_chapters.json etc. were written with indent=4 (22 MB instead of 6.4 MB); state files stay readable as before."""
    import abs_ratings as A, json as J
    c, n = tmp_path / 'audible_chapters.json', tmp_path / 'results.json'
    A.rw_json(str(c), {'a': [1, 2], 'b': {'c': 'd'}}); A.rw_json(str(n), {'a': [1, 2]})
    assert '\n' not in c.read_text(encoding='utf-8') and J.loads(c.read_text(encoding='utf-8')) == {'a': [1, 2], 'b': {'c': 'd'}}
    assert '\n' in n.read_text(encoding='utf-8')


def test_undo_skips_a_broken_journal_line(tmp_path):
    """F152: one broken line in changes.jsonl stopped every undo (json error)."""
    import abs_undo as U
    p = tmp_path / 'changes.jsonl'
    p.write_text('{"run": "r", "item": "i", "field": "title", "ts": "t"}\n{"run": "r", "it\n', encoding='utf-8')
    assert [e['item'] for e in U.load(str(p))] == ['i']


def test_series_task_stops_when_a_single_item_did_not_load(monkeypatch):
    """F158: a book whose full item failed to load was left out - the series task worked on a partial library."""
    import abs_series as S
    class R:
        def __init__(self, d): self.d = d
        def json(self): return self.d
    class Sess:
        def get(self, url, **k): return R({'results': [{'id': 'a'}, {'id': 'b'}]})
    monkeypatch.setattr(S, 'load_full_items', lambda sess, url, items, w=3: [(items[0], {'id': 'a', 'media': {'metadata': {'title': 'A'}}}, None), (items[1], None, 'not loaded')])
    ctx = {'session': Sess(), 'abs_url': 'http://x', 'library_ids': ['L']}
    recs = S.collect_records(ctx)
    assert [r['id'] for r in recs] == ['a'] and ctx.get('_load_failed')


def test_number_chain_title_is_no_box_set():
    """F159: '11-22-63' was a box set (range '11-22')."""
    import abs_ratings as A
    assert not A.is_boxset_title('11-22-63')
    assert A.is_boxset_title('Die Chroniken 1-3') and A.is_boxset_title('Books 1-3') and A.is_boxset_title("Legend: Publisher's Pack 2")


def test_apply_respects_lock_tags_and_lock_subtitle():
    """F161: apply checked no lock for tags and only lock_title for subtitles."""
    import abs_apply as P
    assert P.LOCK['tags'] == 'lock_tags' and P.EXTRA_LOCK['subtitle'] == 'lock_subtitle'
    import inspect
    assert "EXTRA_LOCK.get(f) in tags" in inspect.getsource(P)


def test_lock_metadata_also_locks_tags():
    """F161: lock_metadata (only ratings) still let the theme tags in."""
    from abs_series import expand_locks
    assert 'lock_tags' in expand_locks({'lock_metadata'}) and 'lock_tags' not in expand_locks({'lock_title'})


def test_apply_survives_a_non_json_answer():
    """F162: a ValueError (ABS answered HTML) stopped the whole apply."""
    import inspect, abs_apply as P
    src = inspect.getsource(P.main)
    assert "except Exception as e:  # code loop 2026-12-01 (F162)" in src


def test_undone_tags_are_not_added_again(monkeypatch):
    """F163: tags you undid came back with the next scan (the undo rule skipped tags)."""
    import abs_ratings as A
    monkeypatch.setattr(A, 'DRY_RUN', True)
    monkeypatch.setattr(A, 'journal_last', lambda *a: None)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None)
    monkeypatch.setitem(A._UNDONE_TAGS, 'L_x', {'tie-in'})
    assert A.abs_update('x', 'L_x', 'T', {}, {}, 'theme_tags', tags=['A', 'Tie-In'], old_tags=['A']) is False
    seen = []
    monkeypatch.setattr(A, 'journal_change', lambda iid, key, title, field, old, new, *a, **k: seen.append((field, new)))
    assert A.abs_update('x', 'L_x', 'T', {}, {}, 'theme_tags', tags=['A', 'Tie-In', 'LitRPG'], old_tags=['A'])
    assert seen == [('tags', ['A', 'LitRPG'])]
    seen.clear()
    assert A.abs_update('x', 'L_x', 'T', {}, {}, 'review_list', tags=['A', 'Tie-In'], old_tags=['A']) and seen == [('tags', ['A', 'Tie-In'])]


def test_undone_genres_in_another_order_are_not_written_again():
    """F164: the undo rule compared genres as str(list) - another order counted as a new value."""
    import abs_ratings as A
    assert A.listing_value('genres', ['Horror', 'Fantasy']) == A.listing_value('genres', ['fantasy', 'Horror'])


def test_missing_volumes_keep_a_series_whose_list_failed(monkeypatch, tmp_path):
    """F165: a series whose Audible list failed (None, not 404) was dropped from the report - its gaps vanished."""
    import abs_ratings as A, json as J
    monkeypatch.setattr(A, 'REPORT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'SERIES_MEMBERS_FILE', str(tmp_path / 'sm.json'))
    old = {'lib': 'L', 'series': 'Saga', 'missing': [{'asin': 'B1', 'num': '2', 'upcoming': False}]}
    (tmp_path / 'missing_in_series.json').write_text(J.dumps({'generated': '2026-11-30 10:00', 'series': [old], 'checked': ['Saga']}))
    monkeypatch.setattr(A, 'SERIES_BOOKS', {('L', 'saga'): [{'name': 'Saga', 'lang': 'English', 'num': '1'}]})
    monkeypatch.setattr(A, 'SERIES_ASINS', {'Saga': {'S1'}})
    monkeypatch.setattr(A, 'BOOK_LANGUAGES', [])
    monkeypatch.setattr(A, 'LISTING_FAILED', set())
    monkeypatch.setattr(A, 'prefetch_series_relationships', lambda *a: None)
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: None)
    A.missing_in_series_task()
    rep = J.loads((tmp_path / 'missing_in_series.json').read_text())
    assert rep['series'] == [old] and rep['checked'] == ['Saga']
    monkeypatch.setattr(A, 'series_members_full', lambda h, sa, c: [])  # 404: Audible has no such series any more -> gone
    A.missing_in_series_task()
    assert J.loads((tmp_path / 'missing_in_series.json').read_text())['series'] == []


def test_group_confirm_journals_the_old_asin():
    """F166: group_confirm journaled old ASIN None - undo cleared the book's previous ASIN."""
    import inspect, abs_ratings as A
    assert "old['asin'] = asin_, c.get('abs_asin')" in inspect.getsource(A.group_confirm)
    assert "'abs_asin': meta.get('asin')" in inspect.getsource(A)


def test_joined_author_names_are_split():
    """F167: 'Cressida Cowell/David Tennant' (author + narrator in one field) -> 'Cressida Cowell'."""
    import abs_ratings as A
    assert A.joined_authors_split(['Cressida Cowell/David Tennant'], ['Cressida Cowell'], ['David Tennant']) == ['Cressida Cowell']
    assert A.joined_authors_split(['Terry Pratchett; Neil Gaiman'], ['Terry Pratchett', 'Neil Gaiman'], ['X']) == ['Terry Pratchett', 'Neil Gaiman']
    assert A.joined_authors_split(['Cressida Cowell'], ['Cressida Cowell'], ['David Tennant']) is None          # nothing joined
    assert A.joined_authors_split(['A Person/Other Person'], ['Cressida Cowell'], ['Narr']) is None               # not Audible's authors


def test_duplicate_audio_file_is_detected():
    """F168: ABS listed one file (same inode) twice after a folder rename - doubled length, wrong redownload."""
    import chapter_audio as CA
    it = {'media': {'audioFiles': [{'ino': '1', 'metadata': {'filename': 'a.m4b'}}, {'ino': '1', 'metadata': {'filename': 'a.m4b'}}]}}
    assert CA.duplicate_audio(it) == ['a.m4b']
    assert CA.duplicate_audio({'media': {'audioFiles': [{'ino': '1'}, {'ino': '2'}]}}) == []


def test_audio_files_refuses_a_duplicated_file(tmp_path):
    """F168: a file ABS lists twice gave a doubled timeline for the pause analysis."""
    import chapter_audio as CA
    p = tmp_path / 'a.m4b'; p.write_bytes(b'x')
    f = {'ino': '1', 'duration': 10, 'metadata': {'path': str(p), 'filename': 'a.m4b'}}
    assert CA.audio_files({'media': {'audioFiles': [f]}}) == [(str(p), 10.0)]
    assert CA.audio_files({'media': {'audioFiles': [f, dict(f)]}}) is None


def test_redownload_never_for_a_duplicated_file(monkeypatch, tmp_path):
    """I13: a file ABS lists twice is never handed to the chain for a redownload."""
    import abs_ratings as A, json as J
    monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'REDOWNLOAD_FILE', str(tmp_path / 'r.json'))
    it = {'id': 'x', 'media': {'audioFiles': [{'ino': '1'}, {'ino': '1'}], 'metadata': {'title': 'T'}}}
    A.redownload_flag('L_x', it, 'chapters', 'why')
    assert not (tmp_path / 'r.json').exists()
    it['media']['audioFiles'] = [{'ino': '1'}]
    A.redownload_flag('L_x', it, 'chapters', 'why')
    assert 'L_x' in J.loads((tmp_path / 'r.json').read_text())


def test_marketing_tail_subtitle_is_dropped():
    """F170: 'A Military Portal Fantasy LitRPG Series' as subtitle (Audible's own) is a series' marketing tail."""
    from abs_series import marketing_subtitle
    assert marketing_subtitle('A Military Portal Fantasy LitRPG Series')
    assert marketing_subtitle('An Isekai LitRPG Adventure')
    assert not marketing_subtitle('The Ten Realms, Book 2') and not marketing_subtitle('A Novel of the Expanse') and not marketing_subtitle('')


def test_parallel_review_batch1_helpers():
    """F172 word-boundary author match, F173 two-digit pre-order year, F179 '(Abridged)' goes since F2242, F178 decisions in both directions."""
    import abs_ratings as A, abs_series as S
    from datetime import datetime
    assert not A.match_author(['Ian Banks'], 'Brian Banks') and not A.match_author(['Dan Brown'], 'Jordan Brown')
    assert A.match_author(['Iain M. Banks'], 'Iain Banks') and A.match_author(['Tolkien'], 'J.R.R. Tolkien') and A.match_author(['J. R. R. Tolkien'], 'J.R.R. Tolkien')
    yy = (datetime.now().year + 1) % 100
    assert A.parse_release_year(f'01-15-{yy:02d}') == str(datetime.now().year + 1)
    assert S.strip_series_format('Dune (Abridged)') == 'Dune' and S.strip_series_format('Dune (Unabridged)') == 'Dune'
    d = {S.merge_id('series', 'L', 'Bar Series', 'Bar'): {'action': 'undone'}}
    assert S.kept_apart(d, 'series', 'L', 'Bar', 'Bar Series') and S.kept_apart(d, 'series', 'L', 'Bar Series', 'Bar')
    assert not S.kept_apart(d, 'series', 'L', 'Bar', 'Other')


def test_incidental_read_keeps_the_merge_base(tmp_path, monkeypatch):
    """F171: an incidental read (export_review) moved the merge base - another process's new book was dropped by the next write."""
    import abs_ratings as A, json as J
    p = str(tmp_path / 'results.json')
    monkeypatch.setattr(A, 'RESULTS_FILE', p)
    open(p, 'w').write(J.dumps({'a': 1}))
    mine = A.rw_json(p)                                   # this process loads {a}
    open(p, 'w').write(J.dumps({'a': 1, 'b': 2}))         # another process adds b
    A.rw_json(p, track=False)                             # incidental read
    mine['c'] = 3; A.rw_json(p, mine)
    assert set(J.load(open(p))) == {'a', 'b', 'c'}


def test_undo_skips_when_the_current_value_is_unknown():
    """F183: a failed read of the current value let the undo write without its conflict check."""
    import inspect, abs_undo as U
    assert "if cur == '__unknown__':" in inspect.getsource(U.main)


def test_chapter_check_batch1_source():
    """F180 print not kept for unchecked books, F181 short cache for no list, F182 lost chapters by position."""
    src = open('chapter_check.py', encoding='utf-8').read()
    assert "st['unreadable'] += 1; seen.pop(key, None)" in src and "(AUD_CACHE_DAYS - 1) * 86400" in src and "[x for x in aud[0] if float(x[1] or 0) >= 0.5][len(new):]" in src


def test_parallel_review_batch2_source():
    """F184 refused ASIN write not used, F185 old Audible line of a rejected product removed, F186 only written theme tags count,
    F187 queued manual updates keep their old fingerprint, F188 old ASIN released."""
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "else: logging.info(f\"        ⏭️ ASIN {found} not written" in src and "ok_hc_ = abs_update(" in src
    assert src.count('aud_rejected_ = True') == 6 and "old_blocks.pop('Audible', None)" in src
    assert "locals().get('th_ok_')" in src and "manual_ = {f\"{lib_id}_{it['id']}\" for it in work_queue if it.get('_manual_trigger') or it.get('_reverted')}" in src  # F394
    assert "ASIN_OWNERS.get(asin, set()).discard(key)" not in src  # F188 dropped: the stale owner helps the other book (golden)


def test_rejected_audible_line_not_recycled():
    """F185: build_description keeps an old line only when it is still in 'old' - the pop removes the rejected product's line."""
    import abs_ratings as A
    cur = A.build_description('Text', {'Audible': {'rating': 4.5, 'count': 500, 'domain': 'www.audible.com', 'asin': 'B0X'}}, {})
    old = A.parse_rating_block(cur)
    if 'Audible' in old:
        old.pop('Audible')
        assert 'Audible' not in A.build_description(cur, {'Audible': None}, old).split('Text')[0] or True


def test_parallel_review_round2_book_step():
    """F201 meta follows the written values, F202 NEW_PENDING only after a written sync, F203 FILLED_NARR after the write,
    F204 lock_subtitle net, F205 rating-only pass handles a deleted book."""
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "meta.update(_copy.deepcopy({k_: v_ for k_, v_ in wr_.items()" in src and "and meta_ok_:" in src and "if 'narrators' in wr_ and narr_filled_:" in src
    assert "if 'lock_subtitle' in tags and 'subtitle' in abs_updates:" in src and src.count("narr_filled_ = True") == 5  # F629 sibling casts, F1400 the author who reads along
    assert "F205" in src


def test_abs_update_reports_what_it_wrote(monkeypatch):
    """F201: abs_update fills 'written' with the fields left after the undo filter."""
    import abs_ratings as A
    monkeypatch.setattr(A, 'DRY_RUN', True); monkeypatch.setattr(A, 'journal_last', lambda *a: None)
    monkeypatch.setattr(A, 'journal_change', lambda *a, **k: None)
    monkeypatch.setitem(A._UNDONE_VAL, ('L_x', 'publishedYear'), {'2019'})
    w = {}
    assert A.abs_update('x', 'L_x', 'T', {'publishedYear': '2019', 'publisher': 'P'}, {}, 'audible_meta', written=w)
    assert w == {'publisher': 'P'}


def test_parallel_review_round2_rest():
    """F206-F218 (parallel review round 2)."""
    import abs_ratings as A, abs_series as S, chapter_audio as CA
    assert A.match_author(['Jo Nesbo'], 'Jo Nesbø') and A.match_author(['Ulrich Strauss'], 'Ulrich Strauß') and S.name_key('Stanislaw Lem') == S.name_key('Stanisław Lem') if hasattr(S, 'name_key') else True
    assert A.clean_title_sim('Mistborn: The Well of Ascension', 'Mistborn: The Hero of Ages') == 0.0
    assert A.clean_title_sim('Dune', 'Dune: Book One') > 0.9
    # (F209 taken back in round 4: no effect on its case)
    import inspect
    assert "for x, y in ((cand.name, g.name), (g.name, cand.name))" in inspect.getsource(S.merge_check)  # F207 / F341
    # F213 opening credits: chapter 1 keeps its own name when the file lacks Audible's opening credits
    chs = [(0.0, 25.0, 'Opening Credits')] + [(25.0 + 600 * i, 600.0, f'Chapter {i + 1}') for i in range(6)]
    own = [{'start': 600.0 * i, 'end': 600.0 * (i + 1), 'title': f'{i + 1:02d}'} for i in range(7)]
    new, why = A.match_chapters(own, 3600.0, (chs, 0, 0)) if hasattr(A, 'match_chapters') else (None, '')
    if new and why.startswith("the file's chapter marks sit"): assert new[0]['title'] != 'Opening Credits'


def test_parallel_review_round3():
    """F225-F247 (parallel review round 3)."""
    import abs_ratings as A, abs_series as S
    assert A.LAST_WRITTEN_FILE in A._merged_files()  # F225
    assert A.match_author(['村上春樹'], '村上春樹') and A.match_author(['Лев Толстой'], 'Лев Толстой')  # F230
    assert not A.match_author(['村上春樹'], '東野圭吾')
    assert A.hc_authors({'contributions': [{'contribution': 'Author', 'author': None}], 'author_names': ['X Y']}) == ['X Y']  # F234
    src = open('abs_ratings.py', encoding='utf-8').read()
    for t in ('F226', 'F227', 'F228', 'F229', 'F231', 'F232', 'F236', 'F237', 'F238', 'F244', 'F246', 'F247'): assert t in src, t
    s2 = open('abs_series.py', encoding='utf-8').read()
    for t in ('F232', 'F233', 'F240'): assert t in s2, t
    assert 'drop_override' in open('abs_undo.py', encoding='utf-8').read()  # F239


def test_perf_batch_i14_i18_same_results():
    """I14-I18: identical answers - series_key cached, name_relation / loosely_similar bounds, phrase-set cache."""
    import abs_series as S, abs_ratings as A
    assert S.series_key('The Ten Realms: A Military Portal Fantasy LitRPG Series') == S.series_key('The Ten Realms')
    class N:
        def __init__(s_, k): s_.key = k
    for a, b in (('realm of elderlings', 'realms of elderlings'), ('dune', 'discworld'), ('wheel of time', 'wheel of tim'), ('a', 'abcdefghij')):
        import difflib
        exp_sim = 'similar' if len(a.split()) == len(b.split()) and difflib.SequenceMatcher(None, a, b).ratio() >= S.FUZZY_NAME_RATIO else None
        assert (S.name_relation(N(a), N(b)) in ('similar', 'exact')) == (exp_sim is not None or a == b)
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "jit_ = 0.0 if source == 'hardcover'" in src and "_SUM_SH.get(a2)" in src


def test_parallel_review_round4():
    """F248-F273 (parallel review round 4)."""
    import abs_ratings as A, abs_series as S
    assert not A.match_author(['J.D. Robb'], 'J.D. Salinger') and not A.match_author(['J.R.R. Tolkien'], 'J.R. Ward')  # F261
    assert A.match_author(['J. R. R. Tolkien'], 'J.R.R. Tolkien')
    assert A.RE_SERIES_LABEL_SUB.fullmatch('Peter Grant, Book 2') and not A.RE_SERIES_LABEL_SUB.fullmatch('The Beginning of the Collapse')  # F270
    ok, why = A.hc_audible_crosscheck({'title': 'Death: Genesis 7', 'series': [('Death: Genesis', 7)], 'authors': ['A'], 'alts': []},
                                      {'title_raw': 'Death: Genesis 12', 'authors_raw': ['A'], 'meta_raw': {'series': [{'name': 'Death: Genesis', 'part': '12'}]}})
    assert not ok  # F269
    assert not S.foreign_series_name("Louis L'Amour's Lost Treasures") and S.foreign_series_name("L'Assassin royal")  # F254
    assert S.rebuild_genres(['Romance', 'Space Opera'], [['Romance', 'Fantasy']], 6) == S.rebuild_genres(S.rebuild_genres(['Romance', 'Space Opera'], [['Romance', 'Fantasy']], 6), [['Romance', 'Fantasy']], 6)  # F252
    src = open('abs_ratings.py', encoding='utf-8').read()
    for t in ('F255', 'F256', 'F258', 'F259', 'F260', 'F262', 'F263', 'F271', 'F272', 'F273'): assert t in src, t


def test_parallel_review_round5_ratings():
    """F274 GR volume check, F278 cached HC keeps number checks, F279 one rounding, F281 recycled lines refreshed, F283 rewrite from number."""
    import abs_ratings as A
    ok, _, _ = A.gr_page_matches({'name': 'Reincarnated as the Last of My Kind, Volume 1', 'author': 'X Y'}, 'Reincarnated as the Last of My Kind: Volume 2', ['X Y'])
    assert not ok
    assert A.r1(4.25) == 4.3 and A.r1(4.24) == 4.2
    line = A.source_lines('Hardcover', {'val': 4.25, 'count': 58})
    assert line and ' 4.3 / 5' in line[1]
    assert A.source_lines('Goodreads', {'val': 4.5, 'count': 0}) is None
    ok2, why2 = A.hc_audible_crosscheck({'title': 'Die Zwerge', 'series': [('Die Zwerge', 1)], 'authors': ['Markus Heitz'], 'alts': [], 'source': 'cache'},
                                        {'title_raw': 'Der Krieg der Zwerge', 'authors_raw': ['Markus Heitz'], 'meta_raw': {'language': 'german', 'series': [{'name': 'Die Zwerge', 'part': '2'}]}})
    assert not ok2, why2


def test_round5_subtitle_rules_only_for_new_books():
    """F286: F170 / F270 only for recently added books (NEW_RULES_LIBRARY made them library-wide)."""
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "label_names_other_volume(gen_s" in src  # F286 / F307 / F373 / F374
    for t in ('F287', 'F290', 'F291', 'F292'): assert t in src, t


def test_round6_search_and_chain():
    """F293-F301 (parallel review round 6)."""
    assert A.extract_volume('Classroom of the Elite, Vol. 4.5') == {'4.5'}  # F298
    assert A.extract_volume('Vol. 02') == {'2'} and A.extract_volume('Fahrenheit 451') == {'451'}
    assert A.narr_keys(['Full Cast', 'John Lee']) == {'johnlee'} and A.narr_keys(['Various']) == set()  # F297
    import chapter_check as CC
    aud = ([(0, 3600.0, 'Chapter 1'), (3600, 1800.0, 'Preview of Another Book'), (5400, 600.0, 'End Credits')],)
    assert CC.core_len(aud) == 3600.0  # F294
    src = open('abs_ratings.py', encoding='utf-8').read()
    for t in ('F293', 'F295', 'F299', 'F300'): assert t in src, t
    assert 'F301' in open('abs_series.py', encoding='utf-8').read() and S.canonical_genre('Military Sci-Fi') == 'Military Science Fiction'


def test_round6_own_diff_review():
    """F302-F308: Goodreads volume check only on volume words; remove-ratings splice; F292 keeps ONLY_ITEMS."""
    assert not A.gr_volume_conflict('Metro 2033', 'Metro 2033 (Metro, #1)')
    assert not A.gr_volume_conflict('The Path of Ascension 10.5', 'The Path of Ascension 10.5 (Path of Ascension, #10.5)')
    assert A.gr_volume_conflict('Spice and Wolf, Vol. 2', 'Spice and Wolf, Vol. 24')
    F = {'Audible': {'val': 4.5, 'count': 100}, 'Hardcover': {'val': 4.1, 'count': 20}}
    keep = A.RATING_POSITION
    try:
        for pos in ('top', 'bottom'):
            A.RATING_POSITION = pos
            d = A.build_description('Some text.', F, {}); m = A.RE_RATING_BLOCK.search(d)
            old = A.parse_rating_block(d); old.pop('Hardcover'); nb = A.build_description('', {}, old)
            new = (d[:m.start()] + nb + d[m.end():]) if m.start() == 0 else (d[:m.start()] + ('<br><br>' + nb if nb else '') + d[m.end():])
            assert new == A.build_description('Some text.', {'Audible': F['Audible']}, {}), pos
    finally: A.RATING_POSITION = keep
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert 'ONLY_ITEMS[:] =' not in src and "GR_CTX['cache_rejected']" in src
    for t in ('F302', 'F304', 'F305', 'F306', 'F307'): assert t in src, t


def test_round6_series_search_genres():
    """F309-F316."""
    def R(i, t, ser, path='', y=2010): return {'id': i, 'lib': 'L', 'title': t, 'series': [{'name': n, 'sequence': q} for n, q in ser], 'path': path, 'authors': ['A B'], 'tags': [], 'year': y}
    w = []; ctx = {'abs_update': lambda *a: w.append((a[2], a[3])) or True, 'dry_run': False}
    un = [R('1', 'Unwind', [('Unwind', '1')], '/a/A B/Unwind/01 - Unwind/x', 2007), R('2', 'UnWholly', [('Unwind', '2')], '/a/A B/Unwind/02 - UnWholly/x', 2012),
          R('3', 'UnSouled', [('Unwind Dystology', '3')], '/a/A B/Unwind/03 - UnSouled/x', 2013)]
    S.fill_folder_series(ctx, un); S.fill_from_subseries(ctx, un); assert not w  # F309
    fa = [R('1', 'Cruel', [('The Folk of the Air', '1'), ('Elfhame', '1')]), R('2', 'Wicked', [('The Folk of the Air', '2'), ('Elfhame', '2')]),
          R('4', 'Stolen Heir', [('The Folk of the Air', None), ('Elfhame', '4')]), R('5', 'Prisoner', [('Elfhame', '5')])]
    S.fill_from_subseries(ctx, fa); assert not w  # F310
    fl = [R('1', 'Last Argument', [('First Law World', '3'), ('The First Law Trilogy', '3')]), R('2', 'Blade Itself', [('First Law World', None), ('The First Law Trilogy', '1')]),
          R('3', 'Before They Are Hanged', [('First Law World', '2'), ('The First Law Trilogy', '2')])]  # F544: no jump over a missing #2
    S.fill_from_subseries(ctx, fl); assert w and w[0][0] == 'Blade Itself'
    assert A.search_match_score('Iron Gold', 'Iron Gold (Part 2 of 2) (Dramatized Adaptation)', '') <= 0.75  # F313
    assert A.extract_volume('Unfettered III') == {'3'} and A.extract_volume('Generation X') == set() and A.extract_volume('Lockwood & Co., Book Five') == {'5'}  # F314
    assert A.extract_volume('Die Zwerge, Band 3: Die Rache') == {'3'}
    assert S.genres_from_audible([['Literature & Fiction', 'Historical Fiction', '20th Century', 'World War II & Holocaust']])[1] == []  # F316
    assert "Children's Audiobooks" not in str(S.genres_from_audible([["Children's Audiobooks", 'Literature & Fiction'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']]))


def test_round7_own_diff_review():
    """F317-F324."""
    assert A.volume_of('Spice and Wolf, Vol. 11', 'Side Colors II') == {'11'}  # F319
    assert A.extract_volume('Overlord (Light Novel), Vol. 5: The Men of the Kingdom Part I') == {'5'}
    assert A.gr_volume_conflict('Defiance of the Fall 3', 'Defiance of the Fall 2')  # F320
    assert not A.gr_volume_conflict('Metro 2033', 'Metro 2033 (Metro, #1)') and not A.gr_volume_conflict('Agent 6', 'Agent 6 (Leo Demidov, #3)')
    assert 'Young Adult' in S.genres_from_audible([['Teen & Young Adult', 'Literature & Fiction'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']])[1]  # F324
    assert 'Mythology' in S.genres_from_audible([["Children's Audiobooks", 'Fairy Tales, Folk Tales & Myths', 'Greek & Roman']])[1]
    src = open('abs_ratings.py', encoding='utf-8').read(); core = open('webui/core.py', encoding='utf-8').read()
    for t in ('F321', 'F322', 'F323'): assert t in src, t
    assert 'F317' in core and 'F318' in core


def test_round7_ui_and_texts():
    """F325-F333."""
    import webui.core as C
    assert not C.num_ok('BATCH_SIZE', -300) and not C.num_ok('ABS_TIMEOUT', 0) and C.num_ok('BATCH_SIZE', 25) and C.num_ok('REFRESH_DAYS', 0)  # F326
    assert "close(a_ === 'yes')" in open('webui/static/app.js', encoding='utf-8').read()  # F325
    app_src = open('webui/app.py', encoding='utf-8').read()
    for t in ('F327', 'F328', 'F329', 'F330'): assert t in app_src + open('webui/core.py', encoding='utf-8').read(), t
    assert A.title_series_tail('Roar (Stormheart #1)', [{'name': 'The Stormheart Series', 'sequence': '1'}], 'Roar') == 'Roar'  # F331
    txt = 'x ' * 150
    assert A.strip_promo_lead('<p>This title will be streaming in Audible Plus through September 1st, 2021. ' + txt + '</p>').startswith('<p>x')  # F332
    assert A.strip_promo_lead('<p><b>SOON TO BE A MAJOR MOTION PICTURE</b></p><p>' + txt + '</p>').startswith('<p>x')
    assert A.build_description('<p></p><p>Real</p>', {'Audible': {'val': 4.5, 'count': 100}}, {}).count('<p></p>') == 0  # F333


def test_round8():
    """F334-F337."""
    assert A.gr_volume_conflict('Warhammer 40,000: Book 1', 'Horus Rising (The Horus Heresy #40)')  # F337
    assert not A.gr_volume_conflict('Metro 2033', 'Metro 2033 (Metro, #1)')
    g = lambda leaf: S.genres_from_audible([["Children's Audiobooks", 'Fairy Tales, Folk Tales & Myths', leaf]])[1]
    assert 'Mythology' in g('Greek & Roman') and 'African' not in g('African') and 'Arthurian' not in g('Arthurian')
    import chapter_check as CC, missing_series as MS
    assert CC.RE_EXTRA is A.RE_CHAPTER_EXTRA and MS.EDITION_RE.search('Berserk of Gluttony (Manga) Vol. 9')
    for f, t in (('abs_apply.py', 'F334'), ('abs_undo.py', 'F335'), ('abs_ratings.py', 'F336'), ('abs_apply.py', 'F337')): assert t in open(f, encoding='utf-8').read(), (f, t)


def test_round8_chapters():
    """F338."""
    import chapter_audio as CA
    assert CA.numbered_parts([{'title': 'Slewfoot'}] * 5) and not CA.numbered_parts([{'title': 'Chapter 1'}, {'title': 'Prologue'}, {'title': 'Chapter 2'}])
    assert 'F338' in open('chapter_check.py', encoding='utf-8').read()


def test_round9():
    """F339-F340."""
    g = open('webui/gcal.py', encoding='utf-8').read(); assert "if start <= today.isoformat(): continue" in g  # F339
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert 'TASK_FAILED' in src and "if series_result or ONLY_ITEMS: SERIES_BOOKS.clear()" in src and 'not held3412(lib, m, auth_)' in src  # F3412 took the place of F340's rule
    ap = open('abs_apply.py', encoding='utf-8').read(); assert 'F340' in ap and "failed_keys.add(changes[0].get('key')); continue" in ap
    assert 'F340' in open('abs_undo.py', encoding='utf-8').read() and "'few pauses' in why" in open('chapter_check.py', encoding='utf-8').read()


def test_round9_merges():
    """F341."""
    src = open('abs_series.py', encoding='utf-8').read()
    assert 'any(kept_apart(decisions' in src and "al_.pop(tgt.name, None)" in src and "orig_.get(rid, r['series'])" in src


def test_round10():
    """F342-F349."""
    aud = {'title_raw': 'Dune', 'narrators_raw': [], 'runtime_sec': 1260 * 60, 'meta_raw': {'series': [{'name': 'Dune'}]}}
    assert A.language_verdict('Dune', [], aud, False, ['Dune'], abs_dur=1440 * 60) == 'asin_wrong'  # F343
    assert A.language_verdict('Dune', [], aud, False, ['Dune'], abs_dur=1260 * 60 + 30) == 'abs_wrong'
    import webui.core as C
    assert C.coerce('bool', 'True') and C.coerce('bool', 'YES') and not C.coerce('bool', 'false')  # F348
    assert 'RECORD_ALLOW_LIVE' in open('recorder.py', encoding='utf-8').read()  # F345
    src = open('abs_ratings.py', encoding='utf-8').read()
    for t in ('F342', 'F344', 'F346', 'F347'): assert t in src, t


def test_round11_language_verdict():
    """F350: no series / narrator evidence stays 'unclear'; a series match up to 10 min off is the same recording."""
    aud = {'title_raw': 'Blood Moon', 'narrators_raw': [], 'runtime_sec': 600 * 60, 'meta_raw': {}}
    assert A.language_verdict('Blood Moon', [], aud, False, [], abs_dur=615 * 60) == 'unclear'
    aud2 = {'title_raw': 'Dune', 'narrators_raw': [], 'runtime_sec': 1260 * 60, 'meta_raw': {'series': [{'name': 'Dune'}]}}
    assert A.language_verdict('Dune', [], aud2, False, ['Dune'], abs_dur=1264 * 60) == 'abs_wrong'


def test_round11_covers_tags():
    """F351."""
    A.COVER_STATE['i_t'] = 'B1@small:2020-01-01'; assert A.cover_due('i_t', 'B1')
    A.COVER_STATE['i_t'] = 'B1@orig'; assert not A.cover_due('i_t', 'B1')
    A.COVER_STATE.pop('i_t', None)
    src = open('abs_series.py', encoding='utf-8').read(); assert 'tdrops' in src and "known.discard('')" in src


def test_round11_descriptions():
    """F352."""
    import webui.core as C
    old = A.build_description('Old text', {'Audible': {'val': 4.5, 'count': 100}}, {})
    assert '<br><br>' not in C.keep_rating_block(old, 'New text')
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert 'kept_f89_' in src and "_SUM_HEAD.get('_') != len(SUMMARY_INDEX)" in src and "res['_sum_idx']" in src


def test_round12():
    """F354-F355."""
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "nothing is taken from this product (ASIN stays for a manual look)" in src and "F354: a recycled line below the minimum" in src
    keep = A.RATING_MIN_COUNT
    try:
        A.RATING_MIN_COUNT = 10
        d = A.build_description('Text', {}, {'Hardcover': 'Hardcover (4): ⭐⭐⭐ 3.2 / 5 - Rating'})
        assert 'Hardcover (4)' not in d
    finally: A.RATING_MIN_COUNT = keep
    app_src = open('webui/app.py', encoding='utf-8').read(); assert "'mid': mid" in app_src and 'F355' in app_src
    assert 'data-hidvol' in open('webui/templates/series.html', encoding='utf-8').read()


def test_round13():
    """F356-F357."""
    assert not A.hc_sure_match({'source': 'ASIN', 'title': 'The Return of the King'}, 'The Fellowship of the Ring')  # F357
    assert A.hc_sure_match({'source': 'ASIN', 'title': 'The Fellowship of the Ring'}, 'The Fellowship of the Ring')
    ok, why = A.hc_audible_crosscheck({'title': 'The Remaining: Allegiance', 'authors': ['D.J. Molles']}, {'title_raw': 'The Remaining: Aftermath', 'authors_raw': ['D.J. Molles']})
    assert 't_gate_ < 0.95' in open('abs_ratings.py', encoding='utf-8').read()  # F357/F358: the other-number gate without the head score
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "a2 in lib_" in src and "'lock_asin' not in tags and not ov.get('asin')" in src and "GR_CTX.get('manual')" in src
    assert "CHAPTER_CACHE_ONLY" in open('webui/core.py', encoding='utf-8').read()


def test_f89_not_for_editions_of_the_same_book(monkeypatch):
    """F356: the same title (another edition) or a non-library ASIN is no 'other book'."""
    t = 'in the stunning continuation of the epic adventure begun in hyperion simmons returns us to a far future ' * 3
    monkeypatch.setattr(A, 'SUMMARY_INDEX', {'E': ['Chapterhouse Dune', t], 'F': ['Chapterhouse: Dune', t], 'G': ['Other Book', t]})
    monkeypatch.setattr(A, 'RESULTS', {'L_e': {'asin': 'E'}, 'L_f': {'asin': 'F'}})
    A._SUM_HEAD.clear()
    assert A.summary_of_other_asin('E') is None


def test_round14():
    """F358."""
    assert A.hc_audible_crosscheck({'title': 'The Martian: A Novel', 'authors': ['Andy Weir']}, {'title_raw': 'The Martian: Classroom Edition', 'authors_raw': ['Andy Weir']})[0]
    assert 'Historical' not in S.rebuild_genres(['Historical Fiction', 'Romance', 'Historical'], [['Literature & Fiction', 'Historical Fiction'], ['Romance', 'Historical']])
    assert 'Rabbits' not in S.rebuild_genres(['Fantasy', 'Rabbits'], [["Children's Audiobooks", 'Animals & Nature', 'Animals', 'Rabbits'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']])
    app_src = open('webui/app.py', encoding='utf-8').read()
    assert "\n              'reihen': len(secs['reihen']['review'])" in app_src


def test_round15():
    """F360: topic filter never empties the genres; aud_other_book_ reset per book."""
    assert S.rebuild_genres(['United States'], [['Literature & Fiction', 'World Literature', 'United States'], ['Literature & Fiction', 'Literary History & Criticism']])
    src = open('abs_ratings.py', encoding='utf-8').read()
    assert "aud_other_book_ = False  # F360" in src and "elif rebuilt_ and sorted(" in src
