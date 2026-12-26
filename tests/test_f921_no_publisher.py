"""F921: publishers that are none ('#PrB.rating#0.0', library binders, 'anonymous', 'd-Heyne TB') - and they do not come back with the file."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import ebook_meta as E


def test_f921_values(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, '_PUB_NAMES761', {}); f = E.publisher_clean755
    for x in ('#PrB.rating#0.0', '#PrB.rating#4.51', 'San Val', 'San Val, Incorporated', 'Paw Prints', 'Turtleback', 'Turtleback Books', 'Perfection Learning', 'Tandem Library', 'Demco Media', 'Baker & Taylor, CATS', 'anonymous', 'Not Avail',
              'thriller', '* Clean Text', 'Acrobat Distiller 7.0.5 (Windows)', 'a cognizant original v5 release october 23 2010', 'chenjin5.com 万千书友聚集地', 'cj5', 'cj5_2439', 'Hell Divers Series, 5'): assert f(x) == (x, 'unknown'), x
    for a, b in (('d-Heyne TB', 'Heyne'), ('d-Heyne HC', 'Heyne'), ('d-Blanvalet TB', 'Blanvalet'), ('A&U - Connelly', 'Allen & Unwin'), ('Del Rey 2009-10-27', 'Del Rey'), ('Scribner ,elib.cc', 'Scribner'),
                 ('Oxford University Press; 1st edition', 'Oxford University Press'), ('Arrow Books Ltd; New Ed edition', 'Arrow Books Ltd')): assert f(a) == (b, 'ok') == f(b), a
    for ok in ('47North', 'Black Library', 'Listening Library', 'Paw Press', 'A&U Children’s', 'Thriller Press', 'Disney - RHCB', 'Orbit; Hachette Book Group', "Collector's Library", 'Anonymous Press', 'cbj', 'Seven Seas', 'Dell',
               'AlwaysRollsAOne - Erick Thiemke', 'J-Novel Club', 'Top 100 Classics', 'Del Rey', 'Weapons and Wielders', 'Studio 1984', 'D-Day Books'): assert f(ok) == (ok, 'ok'), ok
    assert A.placeholder_publisher('#PrB.rating#0.0') and not A.placeholder_publisher('Paw Prints')  # audiobooks: only what is no name at all


def test_f921_step(monkeypatch):
    """The ISBN edition's publisher from Hardcover, never another binder; nothing the second time."""
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, '_PUB_NAMES761', {}); i = '9780743246392'
    ed = lambda p: [{'isbn_13': i, 'publisher': {'name': p}, 'reading_format_id': 1, 'language': {'language': 'English'}}]; f = lambda cur, p: E.isbn_pub755(i, cur, ed(p), 'English', own=[])[0]
    assert f('cj5', 'Scribner') == {'publisher': 'Scribner'} and f('Paw Prints', 'Paw Prints') == {'publisher': ''} and f('', 'Paw Prints') == {} == f('Scribner', 'Paw Prints') and f('d-Heyne TB', 'Goldmann') == {'publisher': 'Heyne'}


def test_f921_back_with_the_file(monkeypatch):
    monkeypatch.setattr(E, 'A', A); j = {'source': 'ebook_isbn_pub755', 'old': 'Paw Prints', 'new': ''}; f = lambda e, p='Paw Prints', tags=(): (monkeypatch.setattr(A, 'journal_last', lambda k, x: e), E.pub_back921('l_e', {'media': {'tags': list(tags)}}, p))[1]
    assert f(j) and not f(None) and f({**j, 'source': 'ebook_hc725', 'old': '', 'new': 'Scribner'}) and not f({**j, 'new': 'Paw Prints'}) and not f({**j, 'source': 'manual:user'}) and not f({**j, 'source': 'applied:book-1'}) and not f(j, tags=['lock_publisher']) and not f(j, tags=['lock_all'])
    monkeypatch.setitem(A._UNDONE_VAL, ('l_e', 'publisher'), {''}); assert not f(j)  # you undid it: not asked for in every run


def test_f921_code_only_in_small_letters(monkeypatch):
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(E, '_PUB_NAMES761', {}); assert E.publisher_clean755('D-Day HC') == ('D-Day HC', 'ok')
