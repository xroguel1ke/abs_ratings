"""Second review of F3500 - F3523 (2026-12-31): its findings A, C, D, E and 'The', each with the reviewer's examples and two more of the same kind."""
import copy, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, abs_series as Q, ebook_meta as E, final_check as F, main_fields as MF
from test_f924_main_fields import AU, EB, lib as _lib
from test_f2410_series_places import SHELF, T, plan, row, terra
from test_f3521_review import SH, got, new
lib = _lib; E.A = A
two = lambda t, q, p: terra(t, q, aud=[(T, q), (SH, p)], hc=[(T, q), (SH, p)])


# ---- A: no number of a source -> only a real gap
@pytest.mark.parametrize('r', [new('Terra Box', '10', 'Shadow of Terra', d='<p>All three novels in one volume.</p>'), new('Terra Collected', '10', 'Shadow of Terra: All Three Novels'), new('Terra komplett', '10', 'Shadow of Terra: Alle drei Romane'),
                               new('Terra Gathered', '10', 'Shadow of Terra: Komplettausgabe'), new('A Terra Novella', '10', aud=[(T, '10'), (SH, '')])], ids=lambda r: r['t'])
def test_a_the_next_place_is_nobodys(r): assert got(r) == {}


def test_a_the_gap_is_filled(): assert got(new('Shadows of the Fall', '8', aud=[(T, '8'), (SH, '')])) == {'Shadows of the Fall': [(SH, '2')]}


@pytest.mark.parametrize('wrong', [terra('Falsch', '5', '2'), row('Echter Zweiter (Roman)', [(SH, '2')], au='Glynn Stewart', ed='e'), terra('Noch ein Band', '6', '2')], ids=lambda r: r['t'])
def test_a_two_sources_beat_an_entry_nobody_proves(wrong):
    out, lines = plan([SHELF[1], two('Echter Zweiter', '8', '2'), two('Dritter', '9', '3'), wrong])
    assert out['a_Echter Zweiter']['ser'] == [(T, '8'), (SH, '2')] and out['a_Dritter']['ser'] == [(T, '9'), (SH, '3')] and any("'Echter Zweiter' gets it" in x for x in lines)


def test_a_one_source_does_not():
    out, lines = plan([SHELF[1], new('Echter Zweiter', '8', 'Shadow of Terra, Book 2'), terra('Falsch', '5', '2')]); assert 'a_Echter Zweiter' not in out and any('does not get it' in x for x in lines)
    out, lines = plan([SHELF[1], two('Zweiter', '8', '2'), two('Auch Zweiter', '9', '2'), terra('Dritter', '10', '3')]); assert out == {} and lines  # both proved: nobody


# ---- C: 'an' is no English article; what a source calls so is whole
@pytest.mark.parametrize('old,cut', [('Sieh mich an: Roman', 'Sieh mich an'), ('Schau mich an: Thriller', 'Schau mich an'), ('Fass mich nicht an: Roman', 'Fass mich nicht an'), ('Fang an: Ein Ratgeber', 'Fang an'), ('Dinge, an die wir nicht glauben', 'Dinge, an die'),
                                     ('Wovon wir träumen und: Roman', 'Wovon wir träumen und'), ('The World We Dream of: A Novel', 'The World We Dream of'), ('Hör mich an (Ungekürzt)', 'Hör mich an'), ('The One I Think of (Unabridged)', 'The One I Think of')])
def test_c_the_cut_is_made(old, cut):
    assert not Q.bad_cut3523(cut, old, ()) and not Q.bad_cut3523(cut, old, (), german=True)


def test_c_the_language_and_the_source():
    assert Q.open_end3515('Rette sich an', 'Rette sich an Land') and not Q.open_end3515('Rette sich an', 'Rette sich an Land', german=True)
    o = 'What We Think of Other People'; assert Q.bad_cut3523('What We Think of', o) and not Q.bad_cut3523('What We Think of', o, said=['What We Think Of (Unabridged)'])


def test_c_written(lib):
    for i, (t, new_) in enumerate((('Sieh mich an: Roman', 'Sieh mich an'), ('Fang an: Ein Ratgeber', 'Fang an'), ('Zieh dich an: Thriller', 'Zieh dich an'))):
        k = lib.add(AU, f'c{i}', t, ['A B'], []); lib.md(k)['language'] = 'German'; assert A.abs_update(f'c{i}', k, t, {'title': new_}, copy.deepcopy(lib.md(k)), 'x') and lib.md(k)['title'] == new_


# ---- D: nothing written = False, and nobody notes the title
def update(lib, k, up):
    lib.out.clear(); w = {}; m = copy.deepcopy(lib.md(k)); return A.abs_update(k.split('_')[1], k, m['title'], up, m, 'x', written=w), w


@pytest.mark.parametrize('t,up', [('Mountain Man - 2nd Prequel', {'title': '2nd Prequel'}), ('Mountain Man 2nd Prequel: Them Early Days', {'title': '2nd Prequel', 'subtitle': 'Them Early Days'}), ('Mountain Man: Epilogue', {'title': 'Epilogue', 'subtitle': ''}),
                                  ('Graveyard Shift and Other Stories', {'title': 'Graveyard Shift and Other'})])
def test_d_false_when_nothing_was_written(lib, t, up):
    k = lib.add(AU, 'd', t, ['A B'], [('Mountain Man', '2')]); assert update(lib, k, up) == (False, {}) and not lib.out and lib.md(k)['title'] == t


def test_d_the_other_fields_are_written(lib):
    k = lib.add(AU, 'd', 'Mountain Man: Epilogue', ['A B'], [('Mountain Man', '2')], subtitle='Old'); ok, w = update(lib, k, {'title': 'Epilogue', 'publisher': 'Podium'})
    assert ok and set(w) == {'publisher'} and lib.md(k)['title'] == 'Mountain Man: Epilogue'
    assert update(lib, k, {'title': 'Something New'})[0]


def test_d_the_pass_does_not_count_or_note_it(lib):
    for i, t in enumerate(('Interlude (Roman)', 'Final Chapter (A Novel)', 'Epilogue (Unabridged)', 'Safari (Unabridged)')): lib.add(AU, f'd{i}', t, [f'Autor N{i}'], [('Whitewater', '2')], asin=f'B{i}')
    for n in range(3):
        st = {}; lib.out.clear(); E.clean_titles_pass879(lib.list(AU), False, st); assert st.get('clean_title', 0) == len(lib.out) and all(e['t'] == lib.md(k)['title'] for k, e in A.CLEAN_TITLE879.items()), (n, st, lib.out)
        assert n == 0 or not lib.out


# ---- E: the real title, when Audible or Hardcover call the book so
REAL = [('Interlude (Whitewater #2)', 'Interlude'), ('Interlude: A Novel', 'Interlude'), ('Final Chapter (Point Horror #2)', 'Final Chapter'), ('Sequel (Fandom Hearts #2)', 'Sequel'), ('Chapter 11 (Boomer #2)', 'Chapter 11'), ('Last Story: A Novel', 'Last Story'),
        ('Epilogue (Greylock #3)', 'Epilogue'), ('Second Book: A Memoir', 'Second Book')]


@pytest.mark.parametrize('by', ('audible', 'hardcover', ''))
@pytest.mark.parametrize('t,short', REAL)
def test_e_a_source_calls_it_so(lib, t, short, by):
    k = lib.add(AU, 'e', t, ['A B'], [('Whitewater', '2')], asin='B0E', **({'aud': {'title_raw': f'{short} (Unabridged)'}} if by == 'audible' else {}))
    if by == 'hardcover': A.HC_CACHE[k] = {'id': 5, 't': short}
    assert update(lib, k, {'title': short})[0] is bool(by) and lib.md(k)['title'] == (short if by else t)


def test_e_not_when_a_source_has_it_whole(lib):
    k = lib.add(AU, 'e', 'Mountain Man: 2nd Prequel', ['A B'], [('Mountain Man', '0.5')], asin='B0E', aud={'title_raw': 'Mountain Man: 2nd Prequel'}); A.HC_CACHE[k] = {'id': 5, 't': '2nd Prequel'}
    assert update(lib, k, {'title': '2nd Prequel'}) == (False, {})
    k = lib.add(AU, 'f', 'Mountain Man: 2nd Prequel', ['A B'], [('Mountain Man', '0.5')], asin='B0F', aud={'title_raw': '2nd Prequel', 'asin': 'B0OTHER'}); assert update(lib, k, {'title': '2nd Prequel'}) == (False, {}), 'the answer is for another product'


def test_e_the_bracket_step_leaves_the_decision_to_the_writer():
    s = [{'name': 'Whitewater', 'sequence': '2'}]; assert A.title_series_tail('Interlude (Whitewater #2)', s) == 'Interlude' and A.own_num_prefix649('Whitewater #2: Epilogue', s) is None


def test_e_the_final_check_leaves_a_real_title():
    b = lambda t, *o: F.Book(key='l_i', lang='english', t=t, au=['A B'], ser=[('Whitewater', '2')], out=[{'by': by, 't': x, 'sub': '', 'au': ['A B'], 'ser': []} for by, x in o], raw={'title': t})
    assert not [x for x in F.look(b('Interlude', ('audible', 'Interlude (Unabridged)')))[0] if x[1] == 'title']
    assert [x[3] for x in F.look(b('Epilogue', ('audible', 'Whitewater: Epilogue')))[0] if x[1] == 'title'] == ['Whitewater: Epilogue']


@pytest.mark.parametrize('sub,stays', [('Stories From Night Shift, Unabridged', False), ('Stories from Night Shift', False), ('and Other Stories from Night Shift (Unabridged)', False), ('A Horror Collection', True)])
def test_e_the_end_of_the_title_does_not_stand_twice(lib, sub, stays):
    t = 'Graveyard Shift and Other Stories from Night Shift'; k = lib.add(AU, 'e', t, ['Stephen King'], []); update(lib, k, {'title': 'Graveyard Shift and Other', 'subtitle': sub, 'publisher': 'X'})
    assert lib.md(k)['title'] == t and (lib.md(k).get('subtitle') or '') == (sub if stays else '')


# ---- 'The': the text only when Audible does not say otherwise, never for a German book
def test_the_text_against_audible():
    f = MF.article2552
    assert f('Dark Forest', 'The Dark Forest', ['Dark Forest'], [], [], 'She walks into the Dark Forest alone.') is None and f('Adventures of Tom Bombadil', 'The Adventures of Tom Bombadil', ['Adventures of Tom Bombadil'], [], [], 'This is the Adventures of Tom Bombadil.') is None
    assert f('Shining', 'The Shining', [], [], [], 'Stephen Kings "The Shining" ist ein Klassiker.', True) is None  # its own Audible title with 'The' and the cover are still a proof (F2552)
    assert f('Soul of a Harbour', 'The Soul of a Harbour', [], [], [], 'In The Soul of a Harbour she dives.') == 'The Soul of a Harbour' and f('Soul of a Harbour', 'The Soul of a Harbour', ['Soul of a Harbour'], [], [''], 'In The Soul of a Harbour she dives.') is None


def test_the_german_book_through_the_step(lib):
    x = {'asin': 'B0S', 'description': 'Stephen Kings "The Shining" ist ein Klassiker des Horrors.'}
    k = lib.add(AU, 's', 'Shining', ['Stephen King'], [], **x); lib.md(k)['language'] = 'German'; A.HC_CACHE[k] = {'id': 4, 't': 'The Shining'}; lib.run(); assert lib.md(k)['title'] == 'Shining'
