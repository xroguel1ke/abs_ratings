"""F911: co-authors - 'A with B', a bare title page, the file's own description, and the pages in reading order."""
import io, os, sys, zipfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import ebook_meta as E
E.A = A
FILL = '<p>chapter one it was a long and quiet morning</p>' * 8
f = lambda t, o, n: E.title_page889(t + FILL, [o], n)


def test_f911_with():
    assert f('<p>Shot by the Taliban</p><p><span>Malala Yousafzai</span></p><p>with Christina Lamb</p><p>Weidenfeld</p>', 'Malala Yousafzai', 'Christina Lamb') == 1
    assert f('<h1>NEIL DEGRASSE TYSON with JAMES TREFIL</h1>', 'James Trefil', 'Neil deGrasse Tyson') == -1 and f('<p>von Ann Bee<br/>mit Cy Dee</p>', 'Ann Bee', 'Cy Dee') == 1
    assert f('<p>Title: Endurance : a lifetime of discovery / Scott Kelly with Margaret Lazarus Dean. Description: First edition.</p>', 'Scott Kelly', 'Margaret Lazarus Dean') == 1
    assert not f('<p>Here is Kip Thorne with Christopher Nolan on the set.</p>', 'Kip Thorne', 'Christopher Nolan')  # a sentence
    assert not f('<p class="caption">Kip Thorne with Christopher Nolan</p>', 'Kip Thorne', 'Christopher Nolan') and not f('<figcaption>Kip Thorne with Christopher Nolan</figcaption>', 'Kip Thorne', 'Christopher Nolan')
    for t in ('Illustrated by Ann Bee with Cy Dee', 'Ann Bee with Cy Dee, illustrator', 'Ann Bee in conversation with Cy Dee', 'Ann Bee with a foreword by Cy Dee', 'Ann Bee with Cy Deere', 'Also by Ann Bee with Cy Dee'): assert not f(f'<p>{t}</p>', 'Ann Bee', 'Cy Dee'), t
    assert not f('<p>Ann Bee with Cy Dee</p><p>Illustrator</p>', 'Ann Bee', 'Cy Dee') and f('<p>Ann Bee with Cy Dee</p><p>Illustrated by Ed Eff</p>', 'Ann Bee', 'Cy Dee') == 1


def test_f911_other_books_and_roles():
    assert not f('<p>Also by Jorge Cham and Daniel Whiteson</p><p>We Have No Idea</p>', 'Jorge Cham', 'Daniel Whiteson')  # another book
    assert f('<p>Also by Jorge Cham and Daniel Whiteson</p><p>Copyright 2021 by Jorge Cham and Daniel Whiteson</p>', 'Jorge Cham', 'Daniel Whiteson') == 1
    assert not f('<p>By Brian D. Anderson</p><p>Original concept by Jonathan Anderson</p>', 'Brian D. Anderson', 'Jonathan Anderson')


def test_f911_bare_title_page():
    p = '<head><title>Title Page</title></head><body><h2>Jason Ross</h2><h2>Adam Fullman</h2></body>'
    assert f(p + '<p>About the Authors</p>', 'Jason Ross', 'Adam Fullman') == 1 and f(p + '<p>About the Authors</p>', 'Adam Fullman', 'Jason Ross') == -1
    assert not f(p + '<p>About the Author</p>', 'Jason Ross', 'Adam Fullman')  # one author: a pen name or the artist
    assert not f('<p>Contents</p><p>Title Page</p><p>V.A. Lewis / Melas Delta</p><p>About the Authors</p>', 'V.A. Lewis', 'Melas Delta')


def test_f911_description_and_silent_pages():
    d = lambda s: '<img src="1.jpg"/>' + E.DESC889 + s
    two = 'In these pages, Tyson and co-author James Trefil, a renowned physicist, take on the big questions.'
    assert E.title_page889(d(two), ['James Trefil'], 'Neil deGrasse Tyson') == -1 and E.title_page889(d(two), ['Neil deGrasse Tyson'], 'James Trefil') == 1
    assert not E.title_page889(d('Robert Galbraith is a pseudonym of J.K. Rowling.'), ['Robert Galbraith'], 'J.K. Rowling') and not E.title_page889(d('For fans of Ann Bee and Cy Dee'), ['Ann Bee'], 'Cy Dee')
    assert E.title_page889(FILL, ['V.A. Lewis'], 'Melas Delta') == 0  # pages that name nobody are no proof (pen name)


def _epub(order, spine=True):
    pages = {'title.xhtml': '<p>V.A. Lewis / Melas Delta</p>', 'a b.xhtml': '<style>p{}</style><p>chapter one</p>', 'c2.xhtml': '<p>chapter two</p>'}; ids = {'title.xhtml': 'i1', 'a b.xhtml': 'i2', 'c2.xhtml': 'i3'}; b = io.BytesIO()
    with zipfile.ZipFile(b, 'w') as z:
        for n in order: z.writestr('OEBPS/' + n, pages[n])
        if spine: z.writestr('OEBPS/content.opf', '<package><metadata><dc:description>By &lt;b&gt;two&lt;/b&gt;</dc:description></metadata><manifest>' + ''.join(f'<item href="{n.replace(" ", "%20")}" id="{i}"/>' for n, i in ids.items()) + "</manifest><spine><itemref idref='i1'/><itemref idref=\"i2\"/><itemref idref=\"i3\"/></spine></package>")
    return zipfile.ZipFile(b)


def test_f911_reading_order():
    x = E.epub_pages889(_epub(['c2.xhtml', 'a b.xhtml', 'title.xhtml'])); assert x.index('Melas') < x.index('chapter one') < x.index('chapter two') and 'p{}' not in x and x.endswith('two</b>')
    assert 'Melas' in E.epub_pages889(_epub(['c2.xhtml', 'title.xhtml'], spine=False))


def test_f911_read_once_more(monkeypatch, tmp_path):
    from test_f889_co_authors import _stock
    run, by, log = _stock(monkeypatch, tmp_path, ['Scott Kelly'], ['Scott Kelly'], ['Scott Kelly', 'Ann Dean'], '<p>nothing</p>'); E._OPF871['d']['1']['tp'] = {'dean a': 0}
    run(); assert log == [('page', '1')] and E._OPF871['d']['1']['tp'] == {'dean a|3252': 0}; run(); assert not log
