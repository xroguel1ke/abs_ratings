"""F2936: 'Adventures in Math and Science' is the subtitle of a non-fiction book, not a novel's label."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pytest
import abs_ratings as A, ebook_meta as E, final_check as F
E.A = A
FIELD, KIDS = 'Adventures in Math and Science', 'Adventures of the Bailey School Kids'


def ask(t, line, genres, ser=(), raw_ser=(), votes=()):
    out = [{'by': 'hardcover', 'gen': list(votes), 't': f'{t}: {line}', 'sub': line, 'au': ['Some One'], 'ser': []}]
    b = F.Book(key='l_i', lang='english', t=t, sub='', au=['Some One'], ser=list(ser), out=out, folder={}, raw={'title': t, 'subtitle': '', 'authors': ['Some One'], 'series': list(raw_ser)}, ebook=True, genres=genres)
    return F.subtitle_lost(b)


@pytest.mark.parametrize('line, genres', [(FIELD, ['Science']), ('Adventures on the Alimentary Canal', ['Health', 'Science']), ('Adventures of a Rogue Shark Scientist', ['Biography', 'Nature'])])
def test_a_field_of_knowledge(line, genres): assert ask('Everything', line, genres)[:2] == ('subtitle', line)


@pytest.mark.parametrize('line, genres, ser', [
    (KIDS, [], ()),  # nobody says what kind of book it is
    (KIDS, ["Children's Books"], ()), ('Adventures in Love and War', ['History', 'Historical Fiction'], ()),
    ('Adventures in a Fantasy World', ['History'], ()),  # another word of a novel behind it
    (FIELD, ['Science'], (('Doctor Who', '1'),)),
    ('A Fantasy Adventure in Old Rome', ['History'], ()), ('The Adventures of Some Boy in Rome', ['History'], ())])
def test_no_subtitle(line, genres, ser): assert ask('Everything', line, genres, raw_ser=ser) is None


def test_the_readers_say_it():
    """'The Complete Guide to Absolutely Everything': no genres here, Hardcover's only vote is 'non-fiction; science'."""
    assert ask('Everything', FIELD, [], votes=['non-fiction; science'])[:2] == ('subtitle', FIELD)
    for v in ((), ['Science'], ['Non-Fiction', 'Young Adult Fiction'], ['Fiction']): assert ask('Everything', FIELD, [], votes=v) is None
    assert ask('Everything', FIELD, [], raw_ser=(('Doctor Who', '1'),), votes=['non-fiction']) is None


def test_the_votes_reach_the_check(monkeypatch):
    k = 'l_i'; monkeypatch.setattr(A, 'hc_facts', lambda x: {'id': 1, 't': f'Everything: {FIELD}', 'su': FIELD, 'gva': [['non-fiction; science', 1]]})
    monkeypatch.setattr(E, 'answer_get855', lambda x: {}); monkeypatch.setattr(E, 'kept_roles1351', lambda x: None); monkeypatch.setattr(E, 'folder_title854', lambda it: 'Everything')
    assert [x['gen'] for x in F.facts(A, E, k, {'media': {'metadata': {'title': 'Everything'}}}) if x['by'] == 'hardcover'] == [['non-fiction; science']]
