"""Field loop 'narrators' (2026-12-08): the offline narrator audit tools/field_audit_narrators.py - its groups on synthetic rows."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_narrators as F

L = 'L'


def b(i, title, rel, narr, aud=None, **kw):
    return F.make_book(f'{L}_{i}', title, rel, narr, aud, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def helper(bk, name): return next(f['helper'] for f in bk['flags'] if f['flag'] == name)


def run(*books):
    return F.audit(list(books))


def test_empty_narrators_audible_same_recording_and_folder():
    a = b(1, 'Dune', 'Frank Herbert/Dune/01 - Dune', [], ['Scott Brick'], runtime=3600 + 60)
    c = b(2, 'Emma', 'Jane Austen/Emma {Juliet Stevenson}', [], ['Someone Else'], runtime=3600 + 3000)
    d = b(3, 'Odd', 'X/Odd', [], None)
    run(a, c, d)
    assert flags(a) == {'empty:audible_same_recording'} and helper(a, 'empty:audible_same_recording') == 'book_step:fill_empty'
    assert flags(c) == {'empty:folder_names'} and helper(c, 'empty:folder_names') is None  # GAP: folder_narrators never fills ABS
    assert flags(d) == {'empty:no_source'} and not F.error_flags(d)


def test_placeholder_vs_audible_cast_and_spelling():
    fc = b(1, 'I Know A Place', 'A/I Know A Place {Full Cast}', ['Full Cast'], ['Ann Reader', 'Bob Voice', 'Cy Actor'], runtime=3650)
    various = b(2, 'Waking Gods', 'A/Waking Gods', ['Various'], None)
    next_to = b(3, 'The Starless Sea', 'A/The Starless Sea {Dominic Hoffman, Various}', ['Dominic Hoffman', 'Various'], ['Dominic Hoffman', 'Various'])
    low = b(4, 'Dawnshard', 'A/Dawnshard {Full Cast}', ['Ann Reader', 'full cast'], None)
    fam = b(5, "Sandry's Book", 'A/x {Tamora Pierce, the Full Cast Family}', ['Tamora Pierce', 'the Full Cast Family'], ['Tamora Pierce', 'the Full Cast Family'])
    run(fc, various, next_to, low, fam)
    assert 'vs_audible:placeholder_vs_cast' in flags(fc) and helper(fc, 'vs_audible:placeholder_vs_cast') == 'book_step:F431'
    assert flags(various) == {'placeholder:various_alone'}
    assert flags(next_to) == {'placeholder:various_next_to_names'}
    assert 'placeholder:full_cast_spelling' in flags(low)
    assert flags(fam) == {'placeholder:cast_credit'} and not F.error_flags(fam)


def test_vs_audible_same_recording_spelling_author_translator_missing():
    illum = b(1, 'Illuminae', 'A/Illuminae {Olivia Dudley, Jonathan McClain}', ['Olivia Dudley', 'Jonathan McClain'],
              ['Olivia Dudley', 'Johnathan McClain'])
    others = [b(10 + i, f'B{i}', f'A/B{i}', ['Johnathan McClain']) for i in range(3)]
    sharp = b(2, 'Sharp Ends', 'Joe Abercrombie/Sharp Ends {Steven Pacey, Joe Abercrombie}', ['Steven Pacey', 'Joe Abercrombie'], ['Steven Pacey'],
              authors=['Joe Abercrombie'])
    transl = b(3, 'Translated', 'A/Translated {Kim Reader}', ['Kim Reader', 'Ken Liu'], ['Kim Reader'], aud_authors=['Cixin Liu', 'Ken Liu - translator'],
               authors=['Cixin Liu'])
    emperor = b(4, 'For the Emperor', 'A/For the Emperor {Stephen Perring, Penelope Rawlins}', ['Stephen Perring'], ['Stephen Perring', 'Penelope Rawlins'])
    lotr = b(5, 'Hörspiel', 'A/Hörspiel {Ann Reader, Bo Voice}', ['Ann Reader', 'Bo Voice'], ['Ann Reader', 'Cy Third'])
    run(illum, sharp, transl, emperor, lotr, *others)
    assert 'vs_audible:spelling' in flags(illum) and helper(illum, 'vs_audible:spelling') == 'book_step:respell'
    assert 'spelling:near_variant' in flags(illum)
    assert flags(sharp) == {'vs_audible:author_extra'}
    assert 'vs_audible:translator_extra' in flags(transl)
    assert 'vs_audible:missing_folder_agrees' in flags(emperor) and helper(emperor, 'vs_audible:missing_folder_agrees') == 'book_step:F435'
    assert {'vs_audible:extra_name', 'vs_audible:missing_name'} <= flags(lotr) and not F.error_flags(lotr)


def test_library_form_beats_one_audible_spelling():
    asc = b(1, 'Ascendance', 'A/Ascendance', ['Colleen Delany', 'Ann Reader'], ['Colleen Delaney', 'Ann Reader'])
    lib = [b(10 + i, f'B{i}', f'A/B{i}', ['Colleen Delany']) for i in range(4)]
    run(asc, *lib)
    assert 'vs_audible:spelling_library_form' in flags(asc) and 'vs_audible:spelling' not in flags(asc)
    assert not F.error_flags(asc)


def test_disjoint_same_runtime_folder_agrees_and_doubled_word():
    fool = b(1, "Fool's Errand", "Robin Hobb/Tawny Man/01 - Fool's Errand {Nick Taylor}", ['James Langton'], ['Nick Taylor'])
    rod = b(2, 'Record of a Spaceborn Few', 'A/x {Patricia Rodriguez Rodriguez}', ['Patricia Rodriguez'], ['Patricia Rodriguez Rodriguez'])
    other = b(3, 'Other', 'A/Other', ['Ann Reader'], ['Bob Voice'], runtime=3600 + 4000)  # another recording: Audible says nothing
    run(fool, rod, other)
    assert 'vs_audible:disjoint_folder_agrees' in flags(fool) and helper(fool, 'vs_audible:disjoint_folder_agrees') == 'book_step:folder_audible_agree'
    assert not rod['flags']  # F370: the doubled word is the same narrator
    assert not other['flags']


def test_junk_entries_and_helpers():
    plus = b(1, 'Joined', 'A/Joined', ['Dillon Sickels + Mary Robinette Kowal'])
    role = b(2, 'Intro', 'A/Intro', ['Robert J. Sawyer - introduction', 'Ann Reader'], ['Ann Reader'])
    brack = b(3, 'Brackets', 'A/Brackets', ['Ann Reader (Narrator)'])
    amp = b(4, 'Amp', 'A/Amp', ['Ann Reader & Bob Voice'])
    solo = b(5, 'Solo', 'A/Solo', ['Bob Voice'])
    joint = b(6, 'Joint', 'A/Joint', ['Bridget & Jake Bordeaux'], ['Bridget & Jake Bordeaux'])
    trail = b(7, 'Trail', 'A/Trail', ['Ann Reader,', 'Kevin T. Jr.'])
    run(plus, role, brack, amp, solo, joint, trail)
    assert flags(plus) == {'junk:joined_plus'} and helper(plus, 'junk:joined_plus') == 'split_joined_narrators'
    assert 'junk:role_suffix' in flags(role) and helper(role, 'junk:role_suffix') == 'book_step:one_spelling'
    assert 'junk:brackets' in flags(brack)
    assert 'junk:joined_known' in flags(amp)  # both parts stand alone elsewhere in the library
    assert not joint['flags']  # Audible's own joint credit
    assert [f['narrator'] for f in trail['flags'] if f['flag'] == 'junk:punctuation'] == ['Ann Reader,']  # 'Jr.' is no junk


def test_duplicates_and_library_spelling():
    dup = b(1, 'Dup', 'A/Dup', ['R.C. Bray', 'R. C. Bray'], ['R.C. Bray'])
    fox = b(2, 'Shadow of the Fox', 'A/Fox', ['Joy Osmanksi', 'Joy Osmanski'], ['Joy Osmanksi', 'Joy Osmanski'])
    lib = [b(10 + i, f'B{i}', f'A/B{i}', ['R.C. Bray', 'Joy Osmanski'], ['R.C. Bray']) for i in range(3)]
    minor = b(3, 'Minor', 'A/Minor', ['R. C. Bray'], ['R.C. Bray'])
    mid = b(4, 'Mid', 'A/Mid', ['Will M. Watt'])
    mids = [b(20 + i, f'W{i}', f'A/W{i}', ['Will Watt']) for i in range(2)]
    run(dup, fox, minor, mid, *lib, *mids)
    assert 'dup:same_name' in flags(dup) and helper(dup, 'dup:same_name') == 'book_step:one_spelling'
    assert 'dup:variant_dominant' in flags(fox)
    assert 'spelling:minority_form' in flags(minor) and helper(minor, 'spelling:minority_form') == 'book_step:one_spelling'
    assert 'spelling:middle_name' in flags(mid) and not F.error_flags(mid)


def test_folder_vs_abs_and_locks():
    stale = b(1, 'Soul of the Sword', 'A/x {Brian Nishii, Joy Osmanksi}', ['Brian Nishii', 'Joy Osmanski'], ['Brian Nishii', 'Joy Osmanski'])
    lacks = b(2, 'Lacks', 'A/x {Ann Reader, Bob Voice}', ['Ann Reader'], None)
    more = b(3, 'Holly', 'A/x {Justine Lupe}', ['Stephen King', 'Justine Lupe'], None)
    disj = b(4, 'Disjoint', 'A/x {Cy Third}', ['Ann Reader'], None)
    few = b(5, 'Few', 'A/x {Full Cast}', ['Ann Reader'], None)
    locked = b(6, 'Locked', 'A/x', ['Ann Reader (Narrator)'], tags=['lock_narrators'])
    locked2 = b(7, 'Locked2', 'A/x', ['Various'], tags=['lock_all'])
    run(stale, lacks, more, disj, few, locked, locked2)
    assert flags(stale) == {'folder:stale'}
    assert flags(lacks) == {'folder:abs_lacks'}
    assert flags(more) == {'folder:abs_has_more'}
    assert flags(disj) == {'folder:disjoint'}
    assert flags(few) == {'folder:full_cast_few'}
    assert locked['locked'] and not locked['flags'] and locked2['locked'] and not locked2['flags']


def test_cast_lists_one_flag_per_book_and_judgements_complete():
    cast = b(1, 'The Demon Awakens', 'A/x {Full Cast}', ['Al Una', 'Bo Duo', 'Cy Tres', 'Di Quat', 'Ed Cinq', 'Fy Sext'],
             ['Al Una', 'Bo Duo', 'Gu Sept'])
    groups = run(cast)
    assert [f['flag'] for f in cast['flags']] == ['vs_audible:cast_differs']
    assert all(g in F.JUDGEMENT for g in groups)
