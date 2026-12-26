"""F2450 - F2462 (live sample 2, 2026-12-26): rights lines, advertisements, words of the recording, strangers' ISBNs, stray Goodreads records, genres, publishers, subtitles."""
import os
import sys
import time
import types

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A  # noqa: E402
import abs_series as S  # noqa: E402
import audio_year as AY  # noqa: E402
import ebook_meta as E  # noqa: E402
import genre_order as GO  # noqa: E402
import graphic_audio as G  # noqa: E402
import main_fields as MF  # noqa: E402
import recording_isbns as RI  # noqa: E402
import stray_records as SR  # noqa: E402

TEXT = 'Mara knows the house at the end of the road. ' * 8 + 'Will she ever leave the house?'


@pytest.fixture(autouse=True)
def _own(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(E, 'A', A)
    monkeypatch.setattr(RI, '_OWN', {'path': None, 'd': {}}); monkeypatch.setattr(RI, '_KEPT', {'path': None, 'd': {}})


@pytest.mark.parametrize('last', ['©1983 Terry Pratchett (P)2022 Penguin Audio', '(c) 2009 Joe Writer (P) 2010 Tantor', 'Follow the author on Facebook and Twitter.', 'Cover design by Jane Doe'])
def test_last_lines_go_and_stay_gone(last):
    t = A.desc_tidy940(f'<p>{TEXT}</p><p>{last}</p>'); assert t == f'<p>{TEXT}</p>' and A.desc_tidy940(t) == t


@pytest.mark.parametrize('last', ['He wrote ©1983 on the wall and (P) under it, and then she followed the author on the road.', 'The cover was designed by a murderer, and only Mara knew.', 'Praise for the first book: a wonder.'])
def test_story_text_stays(last): assert A.desc_tidy940(f'<p>{TEXT}</p><p>{last}</p>').endswith(f'{last}</p>')


def test_the_notice_is_kept_as_proof(tmp_path):
    old, asin = f'<p>{TEXT}</p><p>© Terry Pratchett 1983 (P) Penguin Audio 2022</p>', 'B09L1234AB'
    assert AY.keep_p2450(str(tmp_path), 'l_i', old, A.desc_tidy940(old), asin); e = AY.store(str(tmp_path))['l_i']
    assert '2022' in e['p'] and e['pt'] == asin and not AY.keep_p2450(str(tmp_path), 'l_i', old, '<p>Another text.</p>', asin)


def test_strangers_number():
    m = {'title': 'The War of the Noobs', 'authors': [{'name': 'Ryan Rimmel'}]}; now = int(time.time())
    RI.owners(A).update({'9780306406157': ['Digging', ['Josh Bernstein'], now], '9780140328721': ['The War of the Noobs', ['R. Rimmel'], now], '9780451450524': ['Chrysalis', ['Ryan T. Rimmel'], now], '9780441013593': ['Chrysalis', [], now]})
    assert RI.why(A, E, '9780306406157', '', {}, m).startswith("strong: the number of 'Digging'")
    assert not any(RI.stranger(A, E, i, m) for i in ('9780140328721', '9780451450524', '9780441013593', '9780000000000'))
    ed = lambda i, p=None: {'isbn_13': i, 'reading_format_id': 1, 'publisher': p and {'name': p}, 'language': {'language': 'English'}}
    taken = lambda i: bool(RI.why(A, E, i, '', {}, m))
    assert E.edition_pick755([ed('9780306406157')], 'English', taken) is None and E.edition_pick755([ed('9780306406157'), ed('9780140328721')], 'English', taken)['isbn_13'] == '9780140328721'
    assert RI.no_house(ed('1')) and not RI.no_house(ed('1', 'Ace'))


def test_a_name_in_another_script_is_no_stranger():
    m = {'title': 'Solaris', 'authors': [{'name': 'Stanisław Lem'}]}; RI.owners(A).update({'9785170123456': ['Солярис', ['Станислав Лем'], int(time.time())]}); assert not RI.stranger(A, E, '9785170123456', m)


def test_owners_are_asked_once(monkeypatch):
    calls = []; r = types.SimpleNamespace(json=lambda: {'ISBN:9780306406157': {'title': 'X', 'authors': [{'name': 'Y Z'}]}})
    monkeypatch.setattr(A.recorder, 'REPLAY_DIR', ''); monkeypatch.setattr(A.recorder, 'RECORD_DIR', ''); monkeypatch.setattr(A, 'DRY_RUN', False)
    monkeypatch.setattr(E, '_ask853', lambda u, p, *a: calls.append(p['bibkeys']) or (True, r))
    assert RI.ask_owners(A, E, ['9780306406157', '9780140328721']) and RI.ask_owners(A, E, ['9780306406157', '9780140328721']) and len(calls) == 1
    monkeypatch.setattr(E, '_ask853', lambda *a: (False, None)); assert not RI.ask_owners(A, E, ['9780441013593']) and not RI.owner_known(A, '9780441013593')


W = {'title': 'Last Ride', 'sub': '', 'series': ['Expeditionary Force'], 'lang': 'English', 'readers': [], 'hc': 9}


@pytest.mark.parametrize('n, aud, more, stray', [(2, 1291, {}, True), (10, 16996, {}, True), (14, 910, {}, True), (1, 61, {}, True), (37, 320, {}, False), (19, 230, {}, False), (2, 40, {}, False), (2, 1291, {'lang': 'German'}, False), (300, 90000, {}, False)])
def test_votes_beside_audible(n, aud, more, stray): assert bool(SR.why('https://www.goodreads.com/book/show/1-last-ride', 'Last Ride', n, {**W, 'hc': 0, 'aud': aud, **more})) == stray


def test_first_genre():
    o = GO.order; assert o(['Literary Fiction', 'Fantasy', 'Epic Fantasy', 'Romance']) == ['Fantasy', 'Epic Fantasy', 'Literary Fiction', 'Romance']
    assert o(['Thriller', 'Literary Fiction', 'Science Fiction', 'Space Opera']) == ['Science Fiction', 'Space Opera', 'Thriller', 'Literary Fiction']
    for g in (['Literary Fiction', 'Fantasy'], ['Thriller', 'Mystery'], ['Fantasy', 'Literary Fiction', 'LitRPG'], []): assert o(g) == g
    g = ['Literary Fiction', 'Science Fiction', 'Space Opera']; assert o(g, [['Literary Fiction', 5], ['Science Fiction', 5]]) == g != o(g, [['Literary Fiction', 2]]) and o(g, [['Literary Fiction', 5], ['Fantasy', 6]]) != g


def test_warhammer():
    n = ['Ciaphas Cain: Warhammer 40,000', 'For the Emperor']; lad = [['Science Fiction & Fantasy', 'Fantasy', 'Epic']]
    g = GO.universe(['Fantasy', 'Epic Fantasy'], n); assert g == ['Science Fiction', 'Fantasy', 'Epic Fantasy'] == GO.universe(g, n)
    assert GO.universe(['Fantasy'], ['Warhammer Chronicles', 'Gotrek']) == ['Fantasy'] and GO.universe([], n) == [] and len(GO.universe(list('abcdef'), n, 6)) == 6
    r = S.rebuild_genres([], lad, 6, None, None, n); assert r[0] == 'Science Fiction' and S.rebuild_genres(r, lad, 6, None, None, n) == r
    assert 'Science Fiction' not in S.rebuild_genres([], lad, 6, {'sciencefiction'}, None, n)


def test_rebuild_does_not_turn_the_order_back():
    lad = [['Literature & Fiction', 'Literary Fiction'], ['Science Fiction & Fantasy', 'Fantasy', 'Epic']]; g = ['Fantasy', 'Epic Fantasy', 'Literary Fiction']
    assert S.genre_key(S.rebuild_genres([], lad, 6)[0]) != 'literaryfiction' and S.rebuild_genres(g, lad, 6)[0] == 'Fantasy'


def test_romance_has_one_name(): assert S.canonical_genre('M F Romance') == 'Romance' and S.canonical_genre('M M Romance') == 'M M Romance' and S.canonical_genre('Liebesromane') == 'Romance'


def test_litrpg_on_both(monkeypatch):
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['a']); monkeypatch.setattr(A, 'library_fiction756', lambda l: True); monkeypatch.setattr(A, 'litrpg_known846', lambda *a: False); monkeypatch.setattr(A, 'litrpg_refused846', lambda k: k == 'a_no')
    it = lambda i, p, t, g, n='2': {'id': i, 'path': p, 'media': {'tags': [], 'metadata': {'title': t, 'genres': g, 'authorName': 'Jakob Tanner', 'seriesName': f'Arcane Kingdom Online #{n}', 'language': 'English'}}}
    P = [('a', it('1', '/x/02 - Dark Magic {R}', 'Dark Magic', ['Fantasy'])), ('e', it('2', '/y/02 - Arcane Kingdom Online - Dark Magic', 'Dark Magic', ['Fantasy', 'LitRPG'])), ('a', it('3', '/x/03 - Dark Magic', 'Dark Magic', ['Fantasy'], '3')),
         ('a', it('4', '/x/Q', 'Dark Magic', ['Fantasy'], '4')), ('a', it('5', '/x/R', 'Dark Magic', ['Fantasy', 'LitRPG'], '4')), ('a', it('no', '/x/S', 'War', ['Fantasy'], '9')), ('e', it('7', '/y/S', 'War', ['LitRPG'], '9'))]
    by, out = {i['id']: i for _, i in P}, []; monkeypatch.setattr(E, 'full', by.get); monkeypatch.setattr(A, 'abs_update', lambda i, *a, **k: out.append(i) or True)
    E.litrpg_pass846(P, {}, False); E.litrpg_pass846(P, {}, False); assert out == ['1', '3', '4']  # F2640: 3 and 4 with their series


@pytest.mark.parametrize('p, isbn, none', [('Royal Road', '9798891730885', True), ('RoyalRoad.com', '', True), ('Perseus Books, LLC', '9781771642491', True), ('Perseus Books Group', '', True), ('Royal Road Press House', '', False), ('DAW', '9780141381480', True),
                                           ('DAW', '9780756404741', False), ('DAW Books', '9780141381480', True)])
def test_no_publishers(p, isbn, none): assert (E.publisher_clean755(p)[1] == 'unknown' or E.foreign_pub824(p, isbn)) == none


def test_house_of_the_series(monkeypatch):
    aud = {'asin': 'B002VA38KQ', 'runtime_sec': 1000, 'narrators_raw': ['Scott Brick']}; m = {'publisher': 'Little, Brown Audio', 'asin': 'B002VA38KQ', 'narratorName': 'Scott Brick'}; it = {'media': {'duration': 1001}}
    monkeypatch.setattr(A, 'SOURCE_STATE', {'k': {'aud': aud}}); monkeypatch.setattr(A, 'RESULTS', {'k': {'status': 'ok', 'asin': 'B002VA38KQ', 'compare': {'Verlag': ['', 'Random House Audio', '']}}}); f = lambda s, m=m, it=it: MF.series_house2461(A, 'k', it, m, dict(enumerate(s)))
    R, L = 'Random House Audio', 'Little, Brown Audio'
    assert f([R, R, L]) == R and not f([R]) and not f([R, R, L, L]) and not f([R, R], {**m, 'asin': 'B0'}) and not f([R, R], {**m, 'publisher': 'Orbit'}) and not f([R, R], m, {'media': {'duration': 1100}})


def test_bare_kind_is_no_subtitle(): assert A.RE_GENERIC_SUBTITLE.fullmatch('A Novel') and not any(A.RE_GENERIC_SUBTITLE.fullmatch(x) for x in ('A Memoir', 'A Life', 'A Biography'))


ONE = {'asin': 'B08MB1SFZB', 'title': 'The Wind in the Willows', 'subtitle': None, 'publisher_name': 'Audible Studios', 'language': 'english', 'series': [{'title': 'The Wind in the Willows', 'sequence': '1'}], 'narrators': [], 'publisher_summary': '<p>In this retelling by Dina Gregory, it is a story.</p>'}
B0 = {'title': 'The Wind in the Willows (The Wind in the Willows #1) (Unabridged)', 'sub': '', 'album': '', 'folder': '01 - The Wind in the Willows {Full Cast}', 'path': 'Kenneth Grahame/The Wind in the Willows/01 - The Wind in the Willows {Full Cast}', 'series': [], 'authors': ['Kenneth Grahame', 'Dina Gregory'], 'readers': []}


@pytest.mark.parametrize('raw, title', [(B0['title'], 'The Wind in the Willows'), ('Dune (Dune #1-3)', 'Dune'), ('Title (Unabridged) (Saga, #2.5)', 'Title'), ('#1 (#1)', '#1 (#1)'), ('Space (1969)', 'Space (1969)')])
def test_marks_of_a_download(raw, title): assert G.bare(raw)[0] == title


def test_a_drama_of_another_house():
    d = lambda b, **o: G.drama_of(A, S, {**B0, **b}, {**ONE, **o})
    assert d({}) == ('The Wind in the Willows', '', [{'name': 'The Wind in the Willows', 'sequence': '1'}]) and d({'series': [('The Wind in the Willows', '1')]})[2] is None
    assert d({'title': 'Northern Lights', 'path': 'x'}, title='His Dark Materials Part 1: Northern Lights', series=None) == ('Northern Lights', '', None)
    assert d({'title': 'Doctor Aphra (Star Wars)', 'path': 'x'}, title='Doctor Aphra (Star Wars)', series=[{'title': 'Star Wars', 'sequence': '36'}])[0] == 'Doctor Aphra'
    assert d({'path': 'A/The Wind in the Willows/04 - X'})[2] is None and d({}, subtitle='Full-Cast Edition')[1] == '' and d({}, subtitle='A Shadow and Bone Graphic Novel')[1] == 'A Shadow and Bone Graphic Novel'
    assert G.no_adapter(A, B0, ONE, B0['authors']) == ['Kenneth Grahame'] and G.no_adapter(A, B0, ONE, ['Dina Gregory']) == ['Dina Gregory'] and G.no_adapter(A, B0, {'publisher_summary': 'Written by Andy Weir'}, ['Ben Percy', 'Andy Weir']) == ['Ben Percy', 'Andy Weir']


def test_the_film_line_behind_the_audio_lines_goes_in_the_same_pass():
    """'Remarkably Bright Creatures': the film sentence stood third, behind two lines about the recording."""
    story = '<p>After her husband died, Tova began working the night shift at the aquarium, mopping floors and tidying up. ' + 'Keeping busy has always helped her cope with what happened to her son. ' * 4 + '</p>'
    d = '<p><b>This audio edition is read by Marin Ireland with Michael Urie as the voice of Marcellus.</b></p><p><b>Now a Netflix Film</b></p>' + story
    n = A.strip_audio_notes2056(A.desc_tidy940(d))
    assert 'Netflix' not in n and 'Marin Ireland' not in n and 'Tova began' in n
    assert A.strip_audio_notes2056(A.desc_tidy940(n)) == n


LISTS = ['The Books of The Burning Series The Rage of Dragons The Fires of Vengeance The Lord of Demons', 'Hugo Award Winner for Best Series The Expanse Leviathan Wakes Caliban\'s War Abaddon\'s Gate Cibola Burn', 'The Wheel of Time® New Spring: The Novel #1 The Eye of the World #2 The Great Hunt By Robert Jordan and Brandon Sanderson #12 The Gathering Storm',
         'THE ENDER UNIVERSE Ender series Ender’s Game / Speaker for the Dead / Xenocide The First Formic War (with Aaron Johnston) Earth Unaware / Earth Afire', 'For more from James S. A. Corey, check out: The Expanse Leviathan Wakes Caliban\'s War',
         'The Green Bone Saga Jade City Jade War Jade Legacy', 'Safehold Series 1. Off Armageddon Reef 2. By Schism Rent Asunder 3. By Heresies Distressed', 'Don’t miss any of the bestselling Winternight Trilogy: THE BEAR AND THE NIGHTINGALE • THE GIRL IN THE TOWER',
         'Don’t miss any of Scott Lynch’s epic fantasy Gentleman Bastard Sequence: THE LIES OF LOCKE LAMORA • RED SEAS UNDER RED SKIES', 'Look for all of John Grisham’s gripping Jake Brigance novels: A Time to Kill Sycamore Row', 'The City Watch collection in order: Guards! Guards! Men at Arms Feet of Clay',
         'Listening Order: Book #1 Fourth Wing Book #2 Iron Flame', 'Book One of the Emily Wilde Series Don’t miss any of Heather Fawcett’s charming Emily Wilde series: EMILY WILDE’S ENCYCLOPAEDIA OF FAERIES • EMILY WILDE’S MAP OF THE OTHERLANDS']


@pytest.mark.parametrize('tail', LISTS)
@pytest.mark.parametrize('quote', ['', ' "A wonder of a book." —George R. R. Martin'])
def test_lists_of_a_series_without_a_known_heading(tail, quote):
    if quote and tail.startswith('Safehold'): assert A.desc_tidy940(f'<p>{TEXT}{quote} {tail}</p>').endswith(f'{tail}</p>'); return  # 'Martin Safehold Series': the name of the reviewer never goes
    t = A.desc_tidy940(f'<p>{TEXT}{quote} {tail}</p>'); assert t == A.desc_tidy940(f'<p>{TEXT}{quote}</p>') and 'house?' in t and A.desc_tidy940(t) == t


def test_the_paper_under_a_quote_stays(): assert A.desc_tidy940(f'<p>{TEXT} "Fine." —The Washington Post The Green Bone Saga Jade City Jade War Jade Legacy</p>').endswith('The Washington Post</p>')


@pytest.mark.parametrize('glued', ['.Copyright © 2004 Phillips & Nelson Media, Inc.', '. -- Copyright ©1997, Kirkus Associates, LP. All rights reserved.', '.For more from Brent Weeks, check out: Night Angel The Way of Shadows Beyond the Shadows Night Angel: The Complete Trilogy (omnibus)',
                                   '. The Expanse Leviathan WakesCaliban\'s WarAbaddon\'s GateCibola Burn', '. Other Tor books by Brandon Sanderson The Cosmere Oathbringer (forthcoming) The Mistborn trilogy *Mistborn: The Wax and Wayne series Alloy of Law* The Rithmatist series *The Rithmatist* Other books by Brandon Sanderson Steelheart **'])
def test_glued_and_starred(glued): assert A.desc_tidy940(f'<p>{TEXT} They stay{glued}</p>') == f'<p>{TEXT} They stay.</p>'


def test_a_row_of_titles_without_a_heading():
    row = 'A GAME OF THRONES • A CLASH OF KINGS • A STORM OF SWORDS'
    assert A.desc_tidy940(f'<p>{TEXT}<br /> <br />{row}</p>') == f'<p>{TEXT}</p>' and A.desc_tidy940(f'<p>{TEXT}</p><p>Don’t miss any of The Iron Druid Chronicles: HOUNDED | HEXED | HAMMERED</p>') == f'<p>{TEXT}</p>'


@pytest.mark.parametrize('end', ['Stories include: • The Mystery of the Spanish Chest • The Under Dog • The Dream', 'This volume contains the novels Best Served Cold, The Heroes and Red Country', 'WINNER OF THE KIRKUS PRIZE • FINALIST FOR THE BOOK AWARD • LONGLISTED FOR THE PEN AWARD',
                                 'The Expanse Leviathan Wakes begins with is wide and cold.', 'In the end the Green Bone Saga Jade told her was a lie.', 'He was asked: THE KNIFE • THE ROPE • THE POISON'])
def test_what_is_in_the_book_and_prizes_stay(end): assert A.desc_tidy940(f'<p>{TEXT} {end}</p>').endswith(f'{end}</p>')


def test_the_backlog_waits_below_the_brake(monkeypatch):
    """Review of F2450: 490 old texts at once were held by the brake for a week, then frozen for 30 days. Old ones stop below its limit, a new book never waits."""
    its = [('HB', {'id': f'i{n}', 'path': f'/HB/A/B{n}', 'media': {'tags': [], 'metadata': {'title': f'Book {n}', 'language': 'English', 'authorName': 'Jane Doe', 'narratorName': '', 'description': f'<p>Number {n}. {TEXT}</p><p>© Jane Doe 2020 (P) Penguin Audio 2021</p>'}}}) for n in range(140)]
    m = {i['id']: i['media']['metadata'] for _, i in its}; wrote = []; A.BR.RUN.reset()
    monkeypatch.setattr(A, 'LIBRARY_IDS', ['HB']); monkeypatch.setattr(A, 'RESULTS', {f"HB_{i['id']}": {'status': 'ok'} for _, i in its}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A.BR, 'ON', True)
    monkeypatch.setattr(E, 'hc_kept942', lambda k: ''); monkeypatch.setattr(E, 'full', lambda i: {'media': {'tags': [], 'metadata': dict(m[i])}}); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(A, 'journal_last', lambda *a: None)
    def upd(iid, key, title, up, em, source, **k):
        if A.BR.hold(A, key, title, {f: (em.get(f), v) for f, v in up.items()}, source): return False
        m[iid].update(up); wrote.append(iid); return True
    monkeypatch.setattr(A, 'abs_update', upd)
    try:
        A.BR.RUN.added['HB_i139'] = time.time(); E.texts_pass940(its, {}); most = int(0.8 * A.BR.limit('description'))
        assert len(wrote) == most + 1 and 'i139' in wrote and not any('wave' in v for v in A.BR.RUN.held.values())
        for v in A.BR.RUN.seen.values(): v.clear()
        A.BR.RUN.mine.clear(); E.texts_pass940(its, {}); assert len(set(wrote)) == len(wrote) == 140  # the next day
    finally: A.BR.RUN.reset()
