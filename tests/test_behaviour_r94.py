"""Field loop titles / subtitles round 1 (user decisions 2026-12-06): F558 own-series tagline subtitle, F559 label-only title -> Audible's
volume name, F560 zero-padded own volume number, F561 own series label under another spelling, F562 subtitle repeating the title,
F557 guard ('Mission: Apollo 13'). Library-wide last title / subtitle step, locks respected."""
import os, re, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import abs_series as B

S = lambda *p: [{'name': n, 'sequence': q} for n, q in p]
csl = lambda s, ser, lang='English': B.clean_series_label_subtitle(s, ser, lang)
SRC = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'abs_ratings.py'), encoding='utf-8').read()


def test_f558_own_series_tagline_goes():
    assert csl('A Discworld Novel', S(('Discworld', '34'))) == ''
    assert csl('A Mistborn Novel', S(('Mistborn, Era 2: Wax & Wayne', '2'), ('The Mistborn Saga', '5'), ('The Cosmere', None))) == ''
    assert csl('Ein Scheibenwelt-Roman', S(('Scheibenwelt', '3')), 'German') == ''
    assert csl('Drenai Series', S(('Drenai', '2'))) == ''
    assert csl('Green Bone', S(('The Green Bone Saga', '0.5'))) == ''
    assert csl('A Memoir by Lady Trent', S(('Memoirs by Lady Trent', '1'))) == ''
    assert csl("An Old Man's War Novel", S(('Old Man’s War', '4'))) == ''
    assert csl('A Monk and Robot Book', S(('Monk & Robot', '1'))) == ''
    assert csl("Ranger's Apprentice", S(("Ranger's Apprentice (chronological order)", '12'))) == ''
    assert csl('The Chronicles of Narnia', S(('The Chronicles of Narnia (Publication Order)', '2'))) == ''
    assert csl('A Stormlight Archive Novella', S(('The Stormlight Archive', '2.5'))) == ''


def test_f558_genre_taglines_and_collections_stay():
    # user decision 2026-12-06: genre taglines stay - only subtitles that NAME the series go
    assert csl('An Apocalypse LitRPG', S(('Apocalypse Redux', '1'))) == 'An Apocalypse LitRPG'
    assert csl('A LitRPG Adventure', S(('Chrysalis', '6'))) == 'A LitRPG Adventure'
    assert csl('A Progression Fantasy Epic', S(('12 Miles Below', '2'))) == 'A Progression Fantasy Epic'
    # another series' tagline stays ('A Texas Reckoners Novel' on Reckoners #4: ABS does not hold that series)
    assert csl('A Texas Reckoners Novel', S(('Reckoners', '4'))) == 'A Texas Reckoners Novel'
    # a collection says what the book is (left for the user)
    assert csl('The Cosmere Collection', S(('The Cosmere', None))) == 'The Cosmere Collection'
    assert csl('The Throne of Glass Novellas', S(('Throne of Glass', '0.1'))) == 'The Throne of Glass Novellas'


def test_f561_own_label_other_spelling_goes():
    assert csl('Dragonriders of Pern, Book 18', S(('Pern', '18'))) == ''
    assert csl('Book Six in the Dune Chronicles', S(('Dune', '6'))) == ''
    assert csl('The First Book of Nampeshiweisit', S(('Nampeshiweisit', '1'))) == ''
    assert csl("The Second Novel of Miss Peregrine's Peculiar Children", S(("Miss Peregrine's Peculiar Children", '2'))) == ''
    assert csl('A Novel of the Dresden Files, Book 15', S(('The Dresden Files', '15'))) == ''
    assert csl('Last Dragonslayer Book 3', S(('The Last Dragonslayer Chronicles', '3'))) == ''
    assert csl('System Apocalypse Book 10 (The System Apocalypse)', S(('The System Apocalypse', '10'))) == ''
    assert csl('A LitRPG Adventure (Book of the Dead 5)', S(('Book of the Dead', '5'))) == 'A LitRPG Adventure'
    assert csl('A Cosmere Novel Secret Projects, Book 5', S(('The Cosmere', None), ('Secret Projects', '5'))) == ''


def test_f561_other_volume_and_sub_series_labels_stay():
    keep = [('Dragonriders of Pern, Book 18', S(('Pern', '17'))),  # another number
            ('Legend of Drizzt: Homecoming, Book I', S(('Legend of Drizzt', '31'))),  # F373 / F450 sub-series
            ('Legend of Drizzt: Dark Elf Trilogy, Book 1', S(('Legend of Drizzt', '1'))),
            ('Legend of Drizzt: Companions Codex, Book 2', S(('Legend of Drizzt', '29'), ('Companions Codex', '2'))),
            ('The Last Chronicles of Thomas Covenant, Book 3', S(('The Chronicles of Thomas Covenant', '9'))),
            ('Light of Terra, Book 4 (The Duchy of Terra, Book 1)', S(('The Duchy of Terra', '4'))),
            ('Shadow of Terra, Book 2', S(('Duchy of Terra', '8'))),
            ('Chainfire Trilogy, Part 2, Sword of Truth, Book 10', S(('Sword of Truth', '10'))),
            ('Iron Covenant, Book 1', S(('Kate Daniels', '11'))),
            ('Die Elfen-Saga 4', S(('Die Elfen', '5'))),  # another number
            ('Book Six', S(("Ranger's Apprentice (chronological order)", '7'))),
            ('The Shannara Series, Book 1', S(('The Original Shannara Trilogy', '1'), ('Shannara (Chronological Order)', '11'))),
            ('Dragonlady of Pern: Dragonriders of Pern, Book 7', S(('Pern', '7'))),  # a real head (F472 is for new books)
            ('Star Wars Legends (Fate of the Jedi)', S(('Star Wars: Fate of the Jedi', '1'))),
            ('Apollo 13', S(('Apollo', '12')))]
    for s, ser in keep:
        assert csl(s, ser) == s, s
    # protected cases of the earlier subtitle rules
    assert csl('Defiance of the Fall, Book 6', S(('Defiance of the Fall', '6'))) == ''
    assert csl('The Murderbot Diaries, Book 8', S(('The Murderbot Diaries', '7'))) == 'The Murderbot Diaries, Book 8'
    assert csl('Licht-Saga 6', S(('Licht-Saga', '6')), 'German') == ''
    assert csl('Arc of a Scythe', S(('Arc of a Scythe', '2'))) == ''


def test_f559_label_title_takes_audibles_volume_name():
    f = A.label_title_volume
    assert f('Chrysalis 6', S(('Chrysalis', '6')), 'Chrysalis 6: Antvance into the Unknown', 'A LitRPG Adventure') == 'Antvance into the Unknown'
    assert f('12 Miles Below II', S(('12 Miles Below', '2')), '12 Miles Below II: A House Reborn', 'A Progression Fantasy Epic') == 'A House Reborn'
    assert f('Mark of the Crijik 5', S(('Mark of the Crijik', '5')), 'Mark of the Crijik 5: The Ascension') == 'The Ascension'
    # Audible glues a genre tagline / the subtitle / a format label / another label: no volume name
    assert f('Dungeon Life 2', S(('Dungeon Life', '2')), 'Dungeon Life 2: An Isekai LitRPG') is None
    assert f('Chrysalis 4', S(('Chrysalis', '4')), 'Chrysalis 4: Between a Rock and a Carapace', 'Between a Rock and a Carapace') is None
    assert f('Hell Mode, Vol. 1', S(('Hell Mode', '1')), 'Hell Mode, Vol. 1: Light Novel') is None
    assert f('Chrysalis 6', S(('Chrysalis', '6')), 'Chrysalis 6: Chrysalis, Book 6') is None
    # another number / no label title / Audible without a name
    assert f('Chrysalis 6', S(('Chrysalis', '5')), 'Chrysalis 6: Antvance into the Unknown') is None
    assert f('Antvance into the Unknown', S(('Chrysalis', '6')), 'Chrysalis 6: Antvance into the Unknown') is None
    assert f('Chrysalis 6', S(('Chrysalis', '6')), 'Chrysalis 6') is None


def test_f559_series_kept_bare_labels_stay():
    lib, ser = 'lib', S(('Sword Art Online', '3'))
    A.SERIES_BOOKS[(lib, 'sword art online')] = [{'key': f'k{i}', 'title': f'Sword Art Online {i}'} for i in range(1, 10)]
    A.SERIES_BOOKS[(lib, 'chrysalis')] = [{'key': 'c1', 'title': 'Chrysalis: The Antventure Begins'}, {'key': 'c2', 'title': 'Upping the Ante'},
                                          {'key': 'c4', 'title': 'Chrysalis 4'}, {'key': 'c6', 'title': 'Chrysalis 6'}]
    A.SERIES_BOOKS[(lib, '12 miles below')] = [{'key': 'm2', 'title': '12 Miles Below II'}, {'key': 'm3', 'title': 'Grand Design'},
                                               {'key': 'm6', 'title': '12 Miles Below VI: The Icon of Stars'}, {'key': 'm7', 'title': '12 Miles Below VII: Path'}]
    try:
        assert A.label_title_siblings(lib, 'k3', ser) is True  # Sword Art Online 6-22 keep the bare label (arc as subtitle)
        assert A.label_title_siblings(lib, 'c6', S(('Chrysalis', '6'))) is False
        assert A.label_title_siblings(lib, 'm2', S(('12 Miles Below', '2'))) is False
        assert A.label_title_siblings(lib, 'x', S(('Nothing', '1'))) is False
    finally:
        for k in [(lib, 'sword art online'), (lib, 'chrysalis'), (lib, '12 miles below')]: A.SERIES_BOOKS.pop(k, None)


def test_f560_zero_padded_own_number():
    f = A.unpad_title_number
    assert f('Ishura, Vol. 05: Grotesque Seeds Lay Dormant', S(('Ishura', '5'))) == 'Ishura, Vol. 5: Grotesque Seeds Lay Dormant'
    assert f('The Rising of the Shield Hero Volume 08', S(('Rising of the Shield Hero', '8'))) == 'The Rising of the Shield Hero Volume 8'
    assert f('The Rising of the Shield Hero, Volume 04', S(('Rising of the Shield Hero', '4.0'))) == 'The Rising of the Shield Hero, Volume 4'
    assert f('X, Book 010', S(('X', '10'))) == 'X, Book 10'
    keep = [('The Rising of the Shield Hero Volume 08', S(('Rising of the Shield Hero', '7'))),  # not the own number
            ('Agent 007', S(('Agent', '7'))), ('1984', S(('X', '1984'))), ('Volume 05 of 2005', S(('X', '6'))),
            ('Die Rückkehr der Zwerge 02', S(('Die Zwerge', '2'))), ('Demon Slayer Vol09', S(('Demonslayer', '9')))]
    for t, s in keep:
        assert f(t, s) == t, t


def test_f557_guard_one_word_head():
    assert A.title_series_tail('Mission: Apollo 13', S(('Apollo', '13'))) is None
    assert A.title_series_tail('Mission: Apollo 13', S(('Apollo', '13')), 'Mission') == 'Mission'  # Audible's own title
    assert A.title_series_tail('A Time of Blood: Of Blood and Bone 2', S(('Of Blood and Bone', '2'))) == 'A Time of Blood'
    assert A.title_series_tail("Pandora's Star: Commonwealth Saga 1", S(('Commonwealth Saga', '1')), "Pandora's Star") == "Pandora's Star"
    assert A.title_series_tail('Hogfather: Discworld, Book 20', S(('Discworld', '20'))) == 'Hogfather'  # a label word: no guard


def test_wiring_last_step_and_locks():
    i_lock = SRC.index("                    if 'lock_title' not in tags:\n                        cur_t = abs_updates.get('title', title) or ''")
    i_pad = SRC.index('pad_t = unpad_title_number(new_t, ser_now) if lib_ok_ and new_t else new_t')
    i_tail = SRC.index('lbl_t = title_series_tail(new_t, ser_now, aud_title) if lib_ok_ and new_t else None')
    i_vol = SRC.index('and (vol_t := label_title_volume(new_t, ser_now, aud_title, ')
    i_csl = SRC.index("new_s = _csl(cur_s, abs_updates.get('series') or meta.get('series') or [], meta.get('language') or lang)")
    assert i_lock < i_pad < i_tail < i_vol < i_csl  # F559 / F560 in the lock_title block of the last title step
    assert 'and not label_title_siblings(lib_id, key, ser_now)' in SRC
    assert "new_s, sub_why_ = '', 'repeats the title'" in SRC
    i_f562 = SRC.index("new_s, sub_why_ = '', 'repeats the title'")
    assert i_csl < i_f562 < SRC.index("if new_s != cur_s and not ({'lock_subtitle', 'lock_title'} & set(tags)):", i_f562)
    # lock_all / lock_metadata hold lock_title (+ lock_subtitle for lock_all)
    assert {'lock_title', 'lock_subtitle'} <= B.expand_locks({'lock_all'}) and 'lock_title' in B.expand_locks({'lock_metadata'})


def test_f562_subtitle_repeating_the_title():
    rx = re.compile(r'\s*:\s+|\s+[-–]\s+')
    rep = lambda t, s: any(A.normalize_title_text(t[m.end():]) == A.normalize_title_text(s) for m in rx.finditer(t) if A.normalize_title_text(t[:m.start()]))
    assert rep('The Faraway Paladin: The Boy in the City of the Dead', 'The Boy in the City of the Dead')
    assert rep('Clariel - The Lost Abhorsen', 'The Lost Abhorsen')
    assert not rep('The Faraway Paladin: The Boy in the City of the Dead', 'The Faraway Paladin')
    assert not rep('Mistborn', 'The Final Empire')
    assert 'for m562 in re.finditer(r\'\\s*:\\s+|\\s+[-–]\\s+\', t_fin)' in SRC
