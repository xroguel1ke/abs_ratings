"""F3170: who adapts a drama is no author beside the book's author. F3171: one first genre in a row of another house. Made-up books."""
import os, sys, tempfile
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
import abs_ratings as A, graphic_audio as G

TWO = ['Bo Tarn', 'Ann Quill']


@pytest.mark.parametrize('text, want', [
    ('Based on the comics written by Ann Quill (returning as the Narrator), a drama adapted and directed by the award-winning audio master Bo Tarn.', ['Ann Quill']),
    ('Audio trailblazer Bo Tarn adapts the graphic novel series written by Ann Quill (<i>Lamps</i>).', ['Ann Quill']),
    ('The series written by acclaimed storyteller Ann Quill. Adapted and directed by multi-award-winner (and frequent Quill collaborator) Bo Tarn, and performed by a cast.', ['Ann Quill']),
    ('A drama adapted and directed by Bo Tarn.', TWO),                                             # nobody says who wrote it
    ('Written by Ann Quill and Bo Tarn, adapted and directed by Cy Marsh.', TWO),
    ('Written by Ann Quill. Adapted and directed by Cy Marsh, with music by Bo Tarn.', TWO),        # another "by" begins
    ('Written by Ann Quill. Adapted and directed by Cy Marsh. Bo Tarn tells of the hill.', TWO),
    ('Bo Tarn and Ann Quill adapt their own comic.', TWO),
    ('A new story written by Ann Quill and Bo Tarn.', TWO)])
def test_who_adapts(text, want): assert G.no_adapter(A, {}, {'publisher_summary': text}, TWO) == want


def test_alone_he_stays(): assert G.no_adapter(A, {}, {'publisher_summary': 'Bo Tarn adapts the series written by Ann Quill.'}, ['Bo Tarn']) == ['Bo Tarn']


def row(*gs, kind='other', work=None): return {'books': {f'g_{i}': {'kind': kind, 'work': work, 'own_g': list(g), 'hit': {'kind': kind, 'key': None, 'pages': [], 'aud': [{'authors': [{'name': 'Ann Quill'}], 'series': [{'title': 'Tarn Hill', 'sequence': str(i)}]}]}} for i, g in enumerate(gs, 1)}}


@pytest.mark.parametrize('st, want', [
    (row(['Fantasy', 'Science Fiction', 'Horror'], ['Fantasy', 'Science Fiction'], ['Science Fiction', 'Dystopian']), {'g_1': ['Science Fiction', 'Fantasy', 'Horror'], 'g_2': ['Science Fiction', 'Fantasy']}),
    (row(['Fantasy'], ['Fantasy'], ['Science Fiction']), {}),                                             # nobody gets a genre
    (row(['Fantasy', 'Science Fiction'], ['Fantasy'], ['Fantasy'], ['Science Fiction', 'Horror']), {}),   # one volume is without it
    (row(['Fantasy', 'Science Fiction'], ['Science Fiction']), {}),                                       # two volumes
    (row(['Fantasy', 'Science Fiction'], ['Science Fiction'], ['Science Fiction'], work={'title': 'x'}), {})])
def test_one_first_genre(st, want): assert G.level2832(st) == want
