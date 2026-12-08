"""Field loop 'authors' (2026-12-08): the offline author audit tools/field_audit_authors.py - its groups on synthetic rows."""
import os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'tools'))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import field_audit_authors as F

L = 'L'


def b(i, title, rel, authors, aud=None, **kw):
    return F.make_book(f'{L}_{i}', title, rel, authors, aud, **kw)


def flags(bk): return {f['flag'] for f in bk['flags']}


def helper(bk, name): return next(f['helper'] for f in bk['flags'] if f['flag'] == name)


def side(**kw):
    s = {'decisions': {}, 'links': {}, 'roles': [], 'drops': {}}
    s.update(kw)
    return s


def run(*books, **kw):
    return F.audit(list(books), side(**kw))


def test_empty_authors_audible_folder_none():
    a = b(1, 'Dune', 'Frank Herbert/Dune {Scott Brick}', [], ['Frank Herbert'], narrators=['Scott Brick'])
    c = b(2, 'Emma', 'Jane Austen/Emma', [], None)
    d = b(3, 'Odd', 'Odd', [], None)
    run(a, c, d)
    assert flags(a) == {'empty:audible'} and helper(a, 'empty:audible') == 'book_step:fill_empty'
    assert flags(c) == {'empty:folder'} and helper(c, 'empty:folder') is None
    assert flags(d) == {'empty:no_source'} and not F.error_flags(d)


def test_role_on_product_narrator_and_role_suffix():
    tbp = b(1, 'The Three-Body Problem', 'Cixin Liu/The Three-Body Problem', ['Cixin Liu', 'Ken Liu'], ['Cixin Liu', 'Ken Liu - translator'],
            narrators=['Luke Daniels'], aud_narr=['Luke Daniels'])
    narr = b(2, 'Sharp Ends', 'Joe Abercrombie/Sharp Ends', ['Joe Abercrombie', 'Steven Pacey'], ['Joe Abercrombie'],
             narrators=['Steven Pacey'], aud_narr=['Steven Pacey'])
    suf = b(3, 'Slime 1', 'Fuse/Slime 1', ['Fuse', 'Kevin Gifford - translator'], None)
    run(tbp, narr, suf)
    assert 'vs_audible:role_on_product' in flags(tbp) and helper(tbp, 'vs_audible:role_on_product') == 'book_step:role_on_product'
    assert 'vs_audible:narrator_as_author' in flags(narr)
    assert flags(suf) == {'role:suffix'} and helper(suf, 'role:suffix') == 'series_task:role_credits'


def test_missing_coauthor_same_recording_role_name_handle_company_dropped():
    same = b(1, 'Memory of Light', 'Robert Jordan/x', ['Robert Jordan'], ['Robert Jordan', 'Brandon Sanderson'], narrators=['Michael Kramer'],
             aud_narr=['Michael Kramer'])
    other = b(2, 'Dragons of Autumn Twilight', 'Margaret Weis/x', ['Margaret Weis'], ['Margaret Weis', 'Tracy Hickman'], narrators=['Ann Reader'],
              aud_narr=['Bob Voice'], runtime=3600 + 3000)
    illu = b(3, 'Konosuba 1', 'Natsume Akatsuki/x', ['Natsume Akatsuki'], ['Natsume Akatsuki', 'Kurone Mishima', 'Kevin Steinbach - translator'],
             narrators=['N'], aud_narr=['N'])
    handle = b(4, 'Bioshifter', 'Natalie Maher/x', ['Natalie Maher'], ['Thundamoo', 'Natalie Maher'], narrators=['N'], aud_narr=['N'])
    comp = b(5, 'Black Sand Baron', 'Kyle Kirrin/x', ['Kyle Kirrin'], ['Kyle Kirrin', 'Portal Books'], narrators=['N'], aud_narr=['N'])
    drop = b(6, 'Dropped', 'Ann Writer/x', ['Ann Writer'], ['Ann Writer', 'Ahmet Nergiz'], narrators=['N'], aud_narr=['N'])
    run(same, other, illu, handle, comp, drop, roles=['Kurone Mishima'], drops={f'{L}_6': {'ahmet nergiz'}})
    assert flags(same) == {'vs_audible:missing_coauthor'} and helper(same, 'vs_audible:missing_coauthor') == 'book_step:co_author'
    assert flags(other) == {'vs_audible:missing_coauthor_other_recording'} and not F.error_flags(other)
    assert flags(illu) == {'vs_audible:missing_role_name'} and not F.error_flags(illu)
    assert flags(handle) == {'vs_audible:missing_coauthor_handle'}
    assert flags(comp) == {'vs_audible:missing_company'}
    assert flags(drop) == {'vs_audible:missing_user_dropped'}


def test_typo_accent_style_romanised():
    rob = b(1, 'Birth of the Witch', 'Nora Roberts/Birth of the Witch', ['Nora Roberst'], ['Nora Roberts'])
    kun = b(2, 'The Quantum Garden', 'Derek Künsken/x', ['Derek Kunsken'], ['Derek Künsken'])
    kur = b(3, 'Mother of Learning', 'Domagoj Kurmaić/x', ['Domagoj Kurmaić'], ['Domagoj Kurmaic'])
    sty = b(4, 'The Hobbit', 'J. R. R. Tolkien/The Hobbit', ['J.R.R. Tolkien'], ['J. R. R. Tolkien'])
    rom = b(5, 'Mushoku Tensei 1', 'Rifujin na Magonote/x', ['Rifujin na Magonote'], ['理不尽な孫の手'], narrators=['N'], aud_narr=['N'])
    run(rob, kun, kur, sty, rom)
    assert flags(rob) == {'vs_audible:typo'}  # the folder flag is the same issue - not twice
    assert flags(kun) == {'vs_audible:accent_missing_folder_agrees'}
    assert flags(kur) == {'vs_audible:accent_extra'} and not F.error_flags(kur)
    assert flags(sty) == {'vs_audible:style'} and not F.error_flags(sty)  # the folder's 'J. R. R.' is style too
    assert flags(rom) == {'vs_audible:romanised'} and not F.error_flags(rom)


def test_author_order_same_and_other_spelling_and_folder():
    shr = b(1, 'Shrubley 2', 'James T. Callum/x', ['K.H. Sohmer', 'James T. Callum'], ['James T. Callum', 'K.H. Sohmer'])
    hun = b(2, 'Celestial Citadel', 'James A. Hunter/x', ['Eden Hudson', 'James A. Hunter'], ['James Hunter', 'Eden Hudson'])
    co = b(3, 'Coauthor', 'Plum Parrot/x', ['MC Gallup', 'Plum Parrot'], None)
    stale = b(4, 'Extinction', 'R.A. Salvatore/x', ['Lisa Smedman'], ['Lisa Smedman'])
    run(shr, hun, co, stale)
    assert 'vs_audible:order' in flags(shr) and helper(shr, 'vs_audible:order') == 'book_step:author_order'
    assert 'vs_audible:order' in flags(hun) and helper(hun, 'vs_audible:order') == 'book_step:author_order'  # F621: also without the middle initial
    assert 'folder:other_author' not in flags(hun)
    assert flags(co) == {'folder:coauthor_first'} and not F.error_flags(co)
    assert flags(stale) == {'folder:stale'}


def test_library_spelling_variants_and_decisions():
    many = [b(10 + i, f'B{i}', f'J. K. Rowling/B{i}', ['J.K. Rowling']) for i in range(3)]
    odd = b(1, 'Odd', 'J. K. Rowling/Odd', ['J. K. Rowling'])
    kept = [b(20 + i, f'K{i}', f'X/K{i}', ['Ann Lee']) for i in range(2)] + [b(30, 'K9', 'X/K9', ['Ann  Lee'])]
    typo_ = b(2, 'Roberst', 'Nora Roberst/x', ['Nora Roberst'])
    nora = [b(40 + i, f'N{i}', f'Nora Roberts/N{i}', ['Nora Roberts']) for i in range(3)]
    run(odd, typo_, *many, *kept, *nora, decisions={'author||Ann  Lee->Ann Lee': {'action': 'keep'}})
    assert 'spelling:minority_form' in flags(odd) and helper(odd, 'spelling:minority_form') == 'series_task:author_normalize'
    assert 'spelling:kept_apart' in flags(kept[2]) and 'spelling:minority_form' not in flags(kept[2])  # your 'keep' decision holds
    assert 'spelling:typo_dominant' in flags(typo_)


def test_junk_and_duplicates():
    j = b(1, 'Joined', 'A/x', ['Ann Writer & Bob Author'], None)
    solo = [b(2, 'S1', 'A/S1', ['Ann Writer']), b(3, 'S2', 'B/S2', ['Bob Author'])]
    team = b(4, 'Team', 'A/x', ['Ilona & Gordon'], None)
    dup = b(5, 'Dup', 'A/x', ['R.A. Salvatore', 'R. A. Salvatore'], None)
    dr = b(6, 'Dr', 'A/x', ['Dr. Ann Writer'], None)
    br = b(7, 'Brackets', 'A/x', ['Ann Writer (Author)'], None)
    run(j, team, dup, dr, br, *solo)
    assert 'junk:joined_known' in flags(j) and 'junk:joined' in flags(team) and not F.error_flags(team)
    assert 'dup:same_person' in flags(dup)
    assert 'junk:title_inconsistent' in flags(dr)
    assert 'junk:brackets' in flags(br)


def test_series_volume_authors_and_locks():
    ser = lambda i: [{'name': 'Saga', 'sequence': str(i)}]
    vols = [b(10 + i, f'V{i}', f'Ann Writer/Saga/V{i}', ['Ann Writer', 'Bob Co'], series=ser(i)) for i in range(4)]
    lacks_co = b(1, 'V9', 'Ann Writer/Saga/V9', ['Ann Writer'], series=ser(9))
    alien = b(2, 'V8', 'Ann Writer/Saga/V8', ['Zed Other'], series=ser(8))
    locked = b(3, 'Locked', 'A/x', [], ['Ann Writer'], tags=['lock_authors'])
    run(lacks_co, alien, locked, *vols)
    assert 'series:lacks_coauthor' in flags(lacks_co)
    assert 'series:lacks_main_author' in flags(alien)
    assert not locked['flags'] and locked['locked']
