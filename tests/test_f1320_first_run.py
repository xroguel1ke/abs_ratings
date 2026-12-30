"""F1320 - F1326 (raw-import bench 2026-12-24): a new book is right after its first run."""
import os, sys, time
import pytest
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import abs_ratings as A
import abs_series as S
import ebook_meta as E
import first_run as F
from test_f924_main_fields import AU, EB, lib  # noqa: F401 (the small library)

SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


# ------------------------------------------------------------------------------------------------ F1320
@pytest.mark.parametrize('t, ser, want', [
    ('Lunapark. Gereon Raths sechster Fall', [('Gereon Rath', '6')], 'Lunapark'),
    ("A Scion's Duty, The Grand Game, Book 6", [('The Grand Game', '6')], "A Scion's Duty"),
    ('Harry Potter und die Kammer des Schreckens (Die Harry-Potter-Buchreihe)', [('Harry Potter', '2')], 'Harry Potter und die Kammer des Schreckens'),
    ('Die Ewigkeit des Eises: Der 13. Paladin Band XII', [('Der dreizehnte Paladin', '12')], 'Die Ewigkeit des Eises'),
    ('Der Palast der Meere - Historischer Roman', [('Waringham-Saga', '5')], 'Der Palast der Meere'),
    ('A Fellowship of Tomes & Troth Adenashire, A Cozy Fantasy Book Series', [('Adenashire', '6')], 'A Fellowship of Tomes & Troth'),
    ('Judicator Jane 8 A LitRPG Adventure', [('Judicator Jane', '8')], 'Judicator Jane 8'),
    ('The Violent Stones An Epic Portal Fantasy', [('Otherworldly Anarchist', '5')], 'The Violent Stones'),
    ('The Force Unleashed Star Wars Legends', [('Star Wars Legends: The Force Unleashed', '1')], 'The Force Unleashed'),
    ('Konosuba, Vol. 2 (light novel)', [('Konosuba', '2')], 'Konosuba, Vol. 2'),
    ('-1 - Four Shifters and a Stranger', [], 'Four Shifters and a Stranger'),
])
def test_a_label_behind_the_title_goes(t, ser, want): assert F.title1320(t, ser)[0] == want and F.title1320(want, ser) is None


@pytest.mark.parametrize('t, ser', [
    ('Khan: Empire of Silver', [('Conqueror', '4')]), ('Eragon - Das Erbe der Macht', [('Eragon', '4')]), ('Star Wars: Heir to the Empire', [('Star Wars', None)]),
    ('Mistborn: The Final Empire', [('Mistborn', '1')]), ('Azarinth Healer: Book Two', [('Azarinth Healer', '2')]), ('Dungeon Crawler Carl: Book 2', [('Dungeon Crawler Carl', '2')]),
    ('The Way of Kings, Part One', [('The Stormlight Archive', '1')]), ('New Promises: Roman', [('Promises', '2')]), ('Nova Terra: Titan', [('The Titan', '1')]),
    ("A Scion's Duty, The Grand Game, Book 5", [('The Grand Game', '6')]),  # another volume's number
    ('The Unselected Journals of Emma M. Lion: Vol. 3', [('The Unselected Journals of Emma M. Lion', '3')]), ('Our Watchers, Love, and the First Fall', [('Watchers', '1')]),
    ('The Last King of Osten Ard', [('Osten Ard', '1')]), ('Harry Potter und der Stein der Weisen', [('Harry Potter', '1')]),
])
def test_a_real_title_stays(t, ser): assert F.title1320(t, ser, t, '', (), 5) is None


def test_with_the_folder_and_hardcover():
    T = F.title1320; m = 'Mythos: A Retelling of the Myths of Ancient Greece'
    assert T(m, [('Mythos', '1')], 'Mythos', 'Mythos: The Greek Myths Retold') == ('Mythos', 'A Retelling of the Myths of Ancient Greece') and T(m, [('Mythos', '1')], 'Mythos') is None and T(m, [('Mythos', '2')], 'Mythos', 'Mythos') is None
    g = 'The Future of Geography How Power and Politics in Space Will Change Our World'
    assert T(g, [('Politics of Place', '5')], g, 'The Future of Geography: How Power and Politics in Space Will Change Our World') == ('The Future of Geography', 'How Power and Politics in Space Will Change Our World')
    assert T('The Romanovs The Final Chapter', [('The Romanovs', '4')], '', 'The Romanovs: The Final Chapter')[0] == 'The Romanovs: The Final Chapter'  # the colon comes back, the title is not cut
    assert T('Songs of the Sun Eater Tales From The Sun Eater Universe', [('Sun Eater', '0')], '', 'Songs of the Sun Eater: Tales From The Sun Eater Universe')[0] == 'Songs of the Sun Eater'
    for t, hc, s in (('Mother of Learning Arc 2', 'Mother of Learning: ARC 2', 'Mother of Learning'), ('Leia, Princess of Alderaan', 'Leia: Princess of Alderaan', 'X'), ('Chapterhouse Dune', 'Chapterhouse: Dune', 'Dune')): assert T(t, [(s, '2')], t, hc) is None
    assert T('Promised Land', [], 'A Promised Land', 'A Promised Land') == ('A Promised Land', '') and T('Promised Land', [], 'A Promised Land') is None
    d = [('Drachenelfen', '4')]; assert T('Drachenelfen Die letzten Eiskrieger', d, 'Die letzten Eiskrieger', '', (), 3)[0] == 'Die letzten Eiskrieger' and T('Drachenelfen Die letzten Eiskrieger', d, 'Die letzten Eiskrieger', '', (), 1) is None
    b = [("Dragon's Blade", '3')]; assert T("The Dragon's Blade", b, "The Dragon's Blade", 'The Last Guardian', ("the dragon's blade", 3.0))[0] == 'The Last Guardian' and T("The Dragon's Blade", b, '', 'The Last Guardian', ("the dragon's blade", 2.0)) is None
    assert T('The High Republic - Race to Crashpoint Tower', [('Star Wars', '')], '', '', (), 0, 'Star Wars - The High Republic (Middle Grade)', ['Mission to Disaster'])[0] == 'Race to Crashpoint Tower'
    assert T('The Force Unleashed', [('Star Wars', '')], '', '', (), 0, 'Star Wars - The Force Unleashed') is None and T('Star Wars: Thrawn', [('Star Wars', '')], 'Thrawn', '', (), 5, 'Star Wars - Thrawn') is None


def test_title_of_an_ebook_without_an_audiobook_only(lib, monkeypatch):  # noqa: F811
    monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(A, 'TITLE_OWNERS', {}); t = 'Lunapark. Gereon Raths sechster Fall'; lib.add(EB, 'e', t, ['Volker Kutscher'], [('Gereon Rath', '6')], folder='Volker Kutscher/Gereon Rath/06 - Lunapark')
    it = lib.its['e']; f = lambda **k: E.tail1320(EB, it, t, [('Gereon Rath', '6')], **k); assert f() == {'title': 'Lunapark'}
    assert E._fields_all733(t, ['Volker Kutscher'], '', [('Gereon Rath', '6')], it, 'German', None, None, '')[0]['title'] == 'Lunapark'
    monkeypatch.setattr(A, 'TITLE_OWNERS', {(AU, A.normalize_title_text(t)): {('k', 'x')}}); assert f() == {}  # the audiobook is called so: twin_step would write it back
    monkeypatch.setattr(A, 'TITLE_OWNERS', {}); monkeypatch.setattr(E, '_AUDIO_BY750', {('__folder__', E.folder_key739(it['path'])): (AU, {'id': 'a'})}); assert f() == {}


def test_the_form_of_the_series_stays(lib, monkeypatch):  # noqa: F811
    """'Black Summoner: Volume 1' in 'The Bound Demon - Black Summoner, Volume 1' became 'The Bound Demon'."""
    for i in range(2, 5): lib.add(EB, f'v{i}', f'Black Summoner: Volume {i}', ['Doufu Mayoi'], [('Black Summoner', str(i))])
    lib.add(EB, 'v1', 'Black Summoner: Volume 1', ['Doufu Mayoi'], [('Black Summoner', '1')], folder='Doufu Mayoi/Black Summoner/01 - The Bound Demon - Black Summoner, Volume 1'); it = lib.its['v1']
    go = lambda: E.polish736('Black Summoner: Volume 1', '2020', [('Black Summoner', '1')], it, E.folder_ref733(it))[0].get('title')
    E._SIB1320.clear(); assert go() == 'The Bound Demon - Black Summoner, Volume 1'; E.siblings1320(lib.list(EB)); assert go() is None; E._SIB1320.clear()


# ------------------------------------------------------------------------------------------------ F1321
L = 'lib1'


def test_an_unfinished_volume_is_no_witness(monkeypatch):
    d = 'Martha Wells/Ile-Rien'; monkeypatch.setattr(A, 'FOLDER_SERIES', {}); now = int(time.time() * 1000)
    for i, (t, s) in enumerate((('03 - The Wizard Hunters', 'Fall of Ile-Rien #1'), ('04 - The Ships of Air', 'Ile-Rien #4'))): A.note_listing_item(L, {'id': f'i{i}', 'relPath': f'{d}/{t}', 'addedAt': now, 'media': {'metadata': {'title': t, 'seriesName': s}}})
    go = lambda: A.folder_name_only(L, {'relPath': f'{d}/04 - The Ships of Air'}, 'Ile-Rien', ['Fall of Ile-Rien'])
    monkeypatch.setattr(F, '_DONE', frozenset()); monkeypatch.setattr(F, 'A', A); assert go() is False
    monkeypatch.setattr(F, '_DONE', frozenset({f'{L}_i0'})); assert go() is True  # its first run is over: the rule of 2026-11-22 as before


def test_the_folders_own_count_stays():
    f = {'name': 'Ile-Rien', 'sequence': '4'}; assert F.own_count(f, '04', [{'name': 'Fall of Ile-Rien', 'sequence': '2'}]) and not F.own_count(f, '4', [{'name': 'Fall of Ile-Rien'}]) and not F.own_count(f, '5', [{'name': 'x', 'sequence': '2'}])
    assert not F.own_count({'name': 'Camp Half-Blood Chronicles', 'sequence': '3'}, '3', [{'name': 'Percy Jackson and the Olympians', 'sequence': '3'}])  # the user's case
    assert SRC.count('FR.own_count(b, folder_number666(item_data)') == 2


# ------------------------------------------------------------------------------------------------ F1322
def test_a_middle_initial_and_the_folders_author():
    G = A.garbled_authors664; assert G(['Jerome K. Jerome'], [], '') is None and G(['Ford Madox Ford'], [], '', 'Ford Madox Ford') is None and G(['Singer Theresia Singer'], [], '') == ['Theresia Singer']


# ------------------------------------------------------------------------------------------------ F1323 / F1324
def R(k, t, ser, dir_='', no='', au='x', la='english', fix=False): return {'k': k, 't': t.lower(), 'au': {au}, 'la': la, 'ser': ser, 'dir': dir_, 'fs': dir_.split('/')[-1], 'no': no, 'fix': fix}


P = lambda rows: {k: sorted(v[0]) for k, v in F.series_plan(rows, S.umbrella_series692, E.clean_series818).items()}


def test_two_names_of_one_series():
    base = [R(str(i), f't{i}', [('Lincoln Lawyer', str(i))]) for i in (1, 3)]
    assert P(base + [R('n', 't2', [('Mickey Haller', '2'), ('Lincoln Lawyer', '2')], fix=True)]) == {'n': [('Lincoln Lawyer', '2')]}
    assert P(base + [R('n', 't2', [('Mickey Haller', '2'), ('Lincoln Lawyer', '2')], fix=True), R('m', 't9', [('Mickey Haller', '9')])]) == {}  # a series of its own
    assert P(base[1:] + [R('4', 't4', [('Lincoln Lawyer', '4')]), R('n', 't1', [('Mickey Haller', '1'), ('Lincoln Lawyer', '1')], fix=True)]) == {}  # number 1 of both proves nothing
    de = [R(f'd{i}', f'b{i}', [('Licht-Saga', str(i))], 'x/licht-saga', str(i), la='german') for i in (1, 3)] + [R('e2', 'blinding knife', [('Lightbringer Saga', '2')])]
    assert P(de + [R('n', 'klinge', [('Lightbringer Saga', '2'), ('Licht-Saga', '2')], 'x/licht-saga', '2', la='german', fix=True)]) == {'n': [('Licht-Saga', '2')]}
    assert P(de + [R('n', 'klinge', [('Lightbringer Saga', '2'), ('Licht-Saga', '2')], 'x/licht-saga', '2', la='', fix=True)]) == {}  # language unknown


def test_the_series_of_the_folder():
    pern = [R(str(i), f't{i}', [('Pern', str(i))], 'x/pern', str(i)) for i in (1, 2, 18)]
    assert P(pern + [R('n', 'dragon harper', [('Pern Pass 3', '3')], 'x/pern', '19', fix=True)]) == {'n': [('Pern', '19')]} and P(pern + [R('n', 'q', [('Other Line', '3')], 'x/pern', '19', fix=True)]) == {}
    assert P(pern + [R('n', 'q', [('Pern Pass 3', '3')], 'x/pern', '18', fix=True)]) == {'n': [('Pern', '18')]}  # the same folder number = the other edition of that work
    assert P(pern + [R('n', 'q', [('Pern Pass 3', '3')], 'x/pern', '20', fix=True), R('m', 'r', [('Pern Pass 3', '1')], 'x/pern 3', '1')]) == {}  # another book carries the name
    assert P(pern + [R('n', 'q', [('Pern: Weyr Search', '1')], 'x/pern', '20', fix=True)]) == {'n': [('Pern', '20'), ('Pern: Weyr Search', '1')]}  # a line of its own stays beside it


def test_a_shop_name_of_a_line_by_several_authors():
    j = [R('1', 'a', [('Jack Ryan', '5')], au='clancy'), R('2', 'b', [('Jack Ryan', '21')], au='cameron')]
    assert P(j + [R('n', 'c', [('A Jack Ryan Novel', '27')], au='larsen', fix=True)]) == {'n': [('Jack Ryan', '27')]} and P(j + [R('n', 'c', [('A Jack Ryan Novel', '21')], au='larsen', fix=True)]) == {}
    assert P([dict(x, au={'clancy'}) for x in j] + [R('n', 'c', [('A Jack Ryan Novel', '27')], au='larsen', fix=True)]) == {}  # one author's series, another author


def test_the_wider_series_of_all_other_volumes():
    U, V = 'Shannara (Chronological Order)', 'The Fall of Shannara'
    s = [R('w', 'other', [(U, '1')]), R('0', 'first king', [(U, '9'), ('Trilogy', '0')]), *(R(f'o{i}', f'o{i}', [(U, str(10 + i)), ('Trilogy', str(i))]) for i in (2, 3)), *(R(f'f{i}', f'f{i}', [(U, str(26 + i)), (V, str(i))]) for i in (1, 3, 4))]
    assert P(s + [R('n', 'skaar', [(V, '2')], fix=True)]) == {'n': [(U, '28'), (V, '2')]} and P(s + [R('n', 'sword', [(U, ''), ('Trilogy', '1')], fix=True)]) == {'n': [(U, '11'), ('Trilogy', '1')]}
    assert P(s + [R('n', 'skaar', [(V, '1.5')], fix=True)]) == {} and P(s + [R('n', 'skaar', [(V, '7')], fix=True)]) == {}  # between and far behind the known ones: nobody has said
    assert P(s + [R('n', 'skaar', [(V, '2')], fix=True), R('q', 'held', [(U, '28')])]) == {} and P(s + [R('q', 'without', [(V, '9')]), R('n', 'skaar', [(V, '2')], fix=True)]) == {}
    a = [R(str(i), f't{i}', [('Old Kingdom', str(i)), ('Abhorsen', str(i))]) for i in (1, 2)]; assert P(a + [R('n', 'clariel', [('Old Kingdom', '4')], fix=True)]) == {}  # the smaller series lies inside
    assert P(s + [R('n', 'skaar', [(V, '2')])]) == {}  # locked / your own


def test_the_pass_writes_and_keeps_your_decisions(lib, monkeypatch):  # noqa: F811
    monkeypatch.setattr(E, '_AUDIO_BY750', {}); D = 'Martha Wells/Ile-Rien'; lib.add(EB, 'o', 'Element', ['Martha Wells'], [('Ile-Rien', '1')], folder=f'{D}/01 - Element')
    for i, t in ((4, 'Ships'), (5, 'Gate')): lib.add(EB, f'v{i}', t, ['Martha Wells'], [('Ile-Rien', str(i)), ('Fall of Ile-Rien', str(i - 3 + 1))], folder=f'{D}/0{i} - {t}')
    n = lib.add(EB, 'n', 'Hunters', ['Martha Wells'], [('Fall of Ile-Rien', '1')], folder=f'{D}/03 - Hunters'); go = lambda: (lib.out.clear(), E.first_series_pass1323(lib.list(EB), False, {}), list(lib.out))[2]
    want = [('Fall of Ile-Rien', '1'), ('Ile-Rien', '3')]
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {n: {'series': 1}}); assert go() == []
    monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); lib.last[(n, 'series')] = {'old': [{'name': 'Ile-Rien', 'sequence': '3'}], 'new': []}; assert go() == []; lib.last.clear()  # taken off before
    assert go() == [(n, 'series', want)] and go() == []


def test_no_number_of_another_book(monkeypatch):
    U = 'Shannara (Chronological Order)'; idx = {'brooks': {U: 5}}; monkeypatch.setattr(E, '_HELD1323', {U.lower(): {'1': {('armageddons children', 'english')}}, 'paladins of shannara': {'2': {('weapons masters choice', 'english')}}})
    f = lambda n, t='X', **k: E.series_fix732(t, ['Terry Brooks'], [(n, '1')], idx, {}, None, lang='english', **k)[0]
    assert f('Paladins of Shannara') is None and f('Shannara') == [(U, '')] and f('Heirs of Shannara', folder='Heirs of Shannara') is None
    monkeypatch.setattr(E, '_HELD1323', {}); assert f('Shannara') == [(U, '1')]  # free: as before


def test_the_language_of_the_folder(lib, monkeypatch):  # noqa: F811
    monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(E, 'text_language751', lambda i: '')
    for i in (2, 3, 4): lib.its[lib.add(EB, f'v{i}', f'Teil {i}', ['T W'], [('Der dreizehnte Paladin', str(i))], folder=f'T W/Der dreizehnte Paladin/0{i} - Teil {i}').split('_')[1]]['media']['metadata']['language'] = 'German'
    lib.add(EB, 'n', 'Ahren', ['T W'], [('Der dreizehnte Paladin', '1')], folder='T W/Der dreizehnte Paladin/01 - Ahren'); it = lib.its['n']; it['media']['metadata']['language'] = ''; go = lambda la: E._fields_all733('Ahren', ['T W'], '', [], it, la)[0].get('language')
    E.siblings1320(lib.list(EB)); assert go('') == 'German' and go('English') is None; lib.its['v2']['media']['metadata']['language'] = 'English'; E.siblings1320(lib.list(EB)); assert go('') is None; E._MATES1323.clear()


# ------------------------------------------------------------------------------------------------ F1325 / F1326
def test_a_cast_within_one_percent():
    a = lambda **k: {'runtime_sec': 439 * 60, 'title_raw': 'Assassination Vacation', 'authors_raw': ['Sarah Vowell'], 'narrators_raw': ['Sarah Vowell', 'Conan O’Brien', 'Stephen King'], **k}
    G = lambda d, x, t='Assassination Vacation': F.same_book_1pct(d * 60, t, ['Sarah Vowell'], x, A)
    assert G(441.8, a()) and G(445, a()) and not G(450, a()) and not G(445, a(narrators_raw=['Sarah Vowell', 'Stephen King'])) and not G(441.8, a(narrators_raw=['Sarah Vowell'])) and G(441.8, a(narrators_raw=['Full Cast'])) and not G(441.8, a(authors_raw=['Bo Ott'])) and not G(441.8, a(title_raw='Assassination Vacation (Abridged)'))


def test_the_author_reads_too():
    f = lambda h, a: F.author_reads_too(h, a, ['Louis Sachar'], A)
    assert f(['Kerry Beyer'], ['Kerry Beyer', 'Louis Sachar']) and not f(['Kerry Beyer'], ['Kerry Beyer', 'Bo Ott']) and not f(['Ann Lee'], ['Kerry Beyer', 'Louis Sachar']) and not f(['Kerry Beyer'], ['Kerry Beyer']) and not f([], ['Louis Sachar'])


def test_the_rest_of_the_co_authors_in_the_same_run():
    assert "if co_maybe and 'lock_authors' not in tags and (same_recording(" in SRC and 'co_maybe and not co_' not in SRC and 'if a_ in co_maybe or a_ in co_ or match_author(authors, a_)]' in SRC


def test_the_legends_label_stays_while_it_is_the_only_proof_of_the_series():
    # bench 24.12.: without a series the franchise rule reads the umbrella from the title itself and then cleans the title
    c = 'Shadows of the Empire: Star Wars Legends'
    for t in (c, 'Shadows of the Empire Star Wars Legends'):
        for ser in ([], [('Another Series', '1')]): assert (F.title1320(t, ser) or (t,))[0] == c  # a folder name lost the colon: with it the franchise rule reads the umbrella in the same run
        assert F.title1320(t, [('Star Wars Legends', '')])[0] == 'Shadows of the Empire'
    assert F.title1320('Star Wars Legends', []) is None


# ------------------------------------------------------------------------------------------------ review 2026-12-24
@pytest.mark.parametrize('t, ser', [
    ('Hey, hey, hey, Taxi! 2', [('Hey, hey, hey, Taxi!', '2')]), ('Honey, I Found a Starship: Honey, I Found a Starship, Book 1', [('Honey, I Found a Starship', '1')]), ('Ask, Tell: Ask, Tell Series, Book 1', [('Ask, Tell', '1')]),
    ('Big Trouble, Little Earth 5', [('Big Trouble, Little Earth', '5')]), ('The Third Kingdom', [('Sword of Truth', '13')]), ('The Book of Three', [('The Chronicles of Prydain', '1')]), ('Overlord, Vol. 3', [('Overlord', '3')]),
    ('Eragon - Drachenreiter', [('Drachenreiter', '1')]), ('Vol. 3', [('Overlord', '3')]), ('Der erste Fall', [('Kommissar X', '1')]),
])
def test_titles_that_are_series_words(t, ser): assert F.title1320(t, ser) is None


@pytest.mark.parametrize('t, ser, want', [
    ('Death: Genesis 4: Death: Genesis, Book 4', [('Death: Genesis', '4')], 'Death: Genesis 4'), ('Mushoku Tensei: Jobless Reincarnation, Vol. 10 (Mushoku Tensei: Jobless Reincarnation 10)', [('Mushoku Tensei: Jobless Reincarnation', '10')], 'Mushoku Tensei: Jobless Reincarnation, Vol. 10'),
    ('The Book of Lost Tales, Part I (The History of Middle-Earth 1)', [('The History of Middle-Earth', '1')], 'The Book of Lost Tales, Part I'), ("The Cardsmith, Book 3 (Irwin's Journey: The Cardsmith 3)", [("Irwin's Journey: The Cardsmith", '3')], 'The Cardsmith, Book 3'),
    ('Nova Terra: Titan (The Titan 1)', [('The Titan', '1')], 'Nova Terra: Titan'), ('A Crime of Passion: A Joe Dillard Novel (Joe Dillard Series Book 7)', [('Joe Dillard', '7')], 'A Crime of Passion'),
])
def test_only_the_label_behind_the_whole_title(t, ser, want): assert F.title1320(t, ser)[0] == want and F.title1320(want, ser) is None


def test_an_abbreviation_is_no_end_of_a_title(): assert F.title1320('State vs. Lassiter: Jake Lassiter Legal Thrillers, Book 10', [('Jake Lassiter Legal Thrillers', '10')])[0] == 'State vs. Lassiter'


def test_the_line_of_a_franchise_needs_the_other_volumes():
    t, s, p = 'From a Certain Point of View: Return of the Jedi', [('Star Wars: From a Certain Point of View', '3'), ('Star Wars', '')], 'Star Wars - From a Certain Point of View'
    assert F.title1320(t, s, '', t, (), 9, p, ['From a Certain Point of View', 'From a Certain Point of View: The Empire Strikes Back']) is None and F.title1320(t, s, '', '', (), 9, p) is None


def test_the_fixed_list_reads_a_folder_name(lib, monkeypatch):  # noqa: F811
    monkeypatch.setattr(E, '_AUDIO_BY750', {}); monkeypatch.setattr(A, 'TITLE_OWNERS', {}); t = 'Star Wars The High Republic Escape from Valo'
    lib.add(EB, 'v', t, ['Daniel José Older'], [('Star Wars The High Republic', '6')]); lib.add(EB, 'w', t, ['Bo Ott'], [('Star Wars The High Republic', '6')]); f = lambda i: E.tail1320(EB, lib.its[i], t, [('Star Wars The High Republic', '6')])
    assert f('v') == {'title': 'Escape from Valo'} and f('w') == {}


def test_a_german_book_keeps_its_german_series():
    en = [R(f'e{i}', f't{i}', [('Lightbringer', str(i))]) for i in (1, 3)]
    assert P(en + [R('n', 'klinge', [('Licht-Saga', '2'), ('Lightbringer', '2')], la='german', fix=True)]) == {}  # only English books carry the other name
    u = [R(f'u{i}', f'u{i}', [('Shannara', str(i)), ('World of Shannara', str(i))]) for i in (1, 2)] + [R('w', 'x', [('World of Shannara', '9')])]
    assert P(u + [R('n', 'sieben', [('Shannara', '3')], la='german', fix=True)]) == {} and P(u + [R('n', 'three', [('Shannara', '3')], fix=True)]) == {'n': [('Shannara', '3'), ('World of Shannara', '3')]}
    j = [R('1', 'a', [('Jack Ryan', '5')], au='clancy'), R('2', 'b', [('Jack Ryan', '21')], au='cameron')]; assert P(j + [R('n', 'c', [('A Jack Ryan Novel', '27')], au='larsen', la='german', fix=True)]) == {}


def test_unfinished_volumes_prove_nothing_for_each_other():
    raw = lambda i, no: dict(R(i, f't{i}', [('Pern', no)], 'x/pern', no), raw=True); n = R('n', 'dragon harper', [('Pern Pass 3', '3')], 'x/pern', '19', fix=True)
    assert P([raw('1', '1'), raw('2', '2'), n]) == {} and P([raw('1', '1'), dict(raw('2', '2'), raw=False), n]) == {} and P([dict(raw(i, i), raw=False) for i in '12'] + [raw('3', '3'), n]) == {'n': [('Pern', '19')]}
    assert P([dict(raw(i, i), raw=False) for i in '12'] + [dict(R('3', 't3', [('Other', '1')], 'x/pern', '3'), raw=True), n]) == {}  # it still speaks against a change


def test_a_prequel_gets_no_counted_number():
    U, V = 'Shannara (Chronological Order)', 'Trilogy'; s = [R('w', 'other', [(U, '1')]), *(R(f'o{i}', f'o{i}', [(U, str(10 + i)), (V, str(i))]) for i in (1, 2, 3))]
    assert P(s + [R('n', 'first king', [(V, '0')], fix=True)]) == {}  # it is #9, not #10
    c = [R(str(i), f't{i}', [("Captive's War", str(i)), ("The Captive's War", str(i))]) for i in (1, 2)] + [R('w', 'x', [("The Captive's War", '9')])]; assert P(c + [R('n', 'q', [("Captive's War", '3')], fix=True)]) == {}


def test_a_series_of_two_co_authors_is_no_line_of_many():
    j = [R(str(i), f't{i}', [('Awakening', str(i))]) for i in (1, 2)]; [x.update(au={'reed', 'cole'}) for x in j]
    assert P(j + [R('n', 'c', [('Awakening Series', '3')], au='larsen', fix=True)]) == {}


def test_the_volumes_of_an_omnibus():
    H = 'His Dark Materials'; r = lambda path, ser: F.row('n', 'x', ['Philip Pullman'], 'English', ser, path, True); f = lambda path, ser: P([r(path, ser)])
    d = f'/data/ebooks/Philip Pullman/{H}'; assert f(f'{d}/1-3 - {H}', [(H, '1')]) == {'n': [(H, '1-3')]} and f(f'{d}/01-05 - x', [(H, '')]) == {'n': [(H, '1-5')]}
    assert f(f'{d}/1-3 - x', [(H, '1-3')]) == {} and f(f'{d}/1-3 - x', [(H, '4')]) == {} and f(f'{d}/1-3 - x', [('Other', '1')]) == {} and f(f'{d}/3-1 - x', [(H, '3')]) == {} and f(f'{d}/01 - x', [(H, '1')]) == {}


def test_order_and_second_run():
    import random
    U, V = 'Shannara (Chronological Order)', 'The Fall of Shannara'; s = [R('w', 'other', [(U, '1')]), *(R(f'f{i}', f'f{i}', [(U, str(26 + i)), (V, str(i))]) for i in (1, 4)), *(R(f'n{i}', f'n{i}', [(V, str(i))], fix=True) for i in (2, 3))]
    a = P(s)
    for i in range(6): t = [dict(x) for x in s]; random.Random(i).shuffle(t); assert P(t) == a
    assert P([dict(x, ser=a.get(x['k'], x['ser'])) for x in s]) == {}


def test_the_users_rule_of_the_folder_stands():
    f = {'name': 'Camp Half-Blood Chronicles', 'sequence': '6'}; o = [{'name': 'Heroes of Olympus', 'sequence': '1'}]; s = {'heroes of olympus'}
    assert F.own_count(f, '6', o) and F.own_count(f, '6', o, [s]) and not F.own_count(f, '6', o, [s, s]) and F.own_count(f, '6', o, [s, s, s | {'camp half-blood chronicles'}])


def test_an_unfinished_audiobook_now(monkeypatch):
    now = time.time() * 1000; monkeypatch.setattr(F, 'A', A); monkeypatch.setattr(F, '_DONE', frozenset()); h = {}; monkeypatch.setattr(F, '_HIST', h); assert F.raw_now('k', now) and not F.raw_now('k', now - 90 * 86400000) and not F.raw_now('k', None)
    h['k'] = 'x'; assert not F.raw_now('k', now); monkeypatch.setattr(A, 'NEW_PENDING', {'k'}); assert F.raw_now('k', now)


def test_another_volume_of_the_same_length():
    P_ = A._series_pairs; o = lambda *a: F.other_volume(*a, P_); K = 'Arcane Kingdom Online'; q = lambda n, s: [{'name': n, 'sequence': s}]
    assert o(K, q(K, '7'), K, q(K, '6')) and not o(K, q(K, '7'), K, q(K, '7')) and not o(K, q(K, '7'), K, []) and o(K, q('AKO', '7'), K, q(K, '6')) and not o('Collapse', q('Civilizations', '2'), 'Collapse', q('Great Books', '5'))
    a = {'runtime_sec': 36000, 'title_raw': 'Mistborn: The Hero of Ages', 'authors_raw': ['Bo Ott'], 'narrators_raw': ['A B', 'C D']}
    assert not F.same_book_1pct(36100, 'Mistborn: The Final Empire', ['Bo Ott'], a, A) and F.same_book_1pct(36100, 'Mistborn', ['Bo Ott'], a, A) and SRC.count('FR.other_volume(') == 1


def test_what_the_folder_has_behind_the_title_is_the_subtitle(monkeypatch):
    """F3387 ('Bunny Girl Evolution 4'): title and subtitle split by the first run, the next one took the folder's whole name for the title, two more steps followed it. A title that is only series and number still gets the folder's."""
    S_, F = 'Bunny Girl Evolution', 'Bunny Girl Evolution 4 A Monster Evolution LitRPG'; monkeypatch.setattr(E, '_SUBS1477', {}); monkeypatch.setattr(E, '_SIB1320', {})
    it = lambda sub, f=F, s=S_, n='04': {'id': '4', 'libraryId': 'EB', 'path': f'/data/media/books/ebooks/Bedivere the Mad/{s}/{n} - {f}', 'media': {'metadata': {'subtitle': sub}}}
    go = lambda i, t, s=S_, n='4': E.polish736(t, '2025', [(s, n)], i, E.folder_ref733(i))[0].get('title')
    assert go(it('A Monster Evolution LitRPG'), f'{S_} 4') is None
    assert go(it(''), f'{S_} 4') == F  # nobody knows this rest as a subtitle
    E._SUBS1477[('EB', E.series_key732(S_))] = {'3': (f'{S_} 3', 'A Monster Evolution LitRPG'), '4': (f'{S_} 4', '')}; assert go(it(''), f'{S_} 4') is None  # another volume carries it as its subtitle
    o = it('Oathbringer', 'Oathbringer, Part 2', 'The Stormlight Archive', '03.2'); assert go(o, 'The Stormlight Archive Vol. 3.2', 'The Stormlight Archive', '3.2') == 'Oathbringer, Part 2'  # the folder does not begin with this title: it is the real one
