"""F2800 in the Graphic Audio library: a drama takes the new series name ('The ...') of the ordinary edition here, and it stays. All books are made up."""
from test_f1970_graphic_audio import html_, item, prod, w  # noqa: F401

AU = 'Ada Quill'


def test_the_drama_follows_the_ordinary_edition(w):
    w.map = [('b1.html', 'Hill Diaries 1: The Bone Hill')]; w.pages['b1.html'] = html_('Hill Diaries', 'The Bone Hill', AU, 'Mar 8, 2022', 5, 'Bea Row as Narrator and Cy Low as Tom', isbn='9781685085401')
    w.prods = [prod('B01', 'The Bone Hill [Dramatized Adaptation]', 300, (AU,), narrators=('Bea Row',), series=[{'title': 'Hill Diaries', 'sequence': '1'}])]
    w.its['a'] = item('a', 'The Bone Hill', 300, (AU,), path=f'{AU}/Hill Diaries/01 - The Bone Hill (Dramatized Adaptation) {{Full Cast}}', series=[('Hill Diaries', '1')])
    w.other = [item('o', 'The Bone Hill', 900, (AU,), series=[('Hill Diaries', '1')], meta={'genres': ['Fantasy']})]; ser = lambda: [(s['name'], s['sequence']) for s in w.m('a')['series']]
    w.run(); assert ser() == [('Hill Diaries', '1')]
    w.other = [item('o', 'The Bone Hill', 900, (AU,), series=[('The Hill Diaries', '1')], meta={'genres': ['Fantasy']})]; w.run(); assert ser() == [('The Hill Diaries', '1')]
    w.wrote.clear(); w.run(); w.run(); assert not w.wrote
