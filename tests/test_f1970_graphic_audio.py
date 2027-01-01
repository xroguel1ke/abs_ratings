"""F1970 - F1981: the library of dramatized audiobooks (graphic_audio.py). Pages, catalogue and Audible's answers have the form of the real ones of 2026-12-25, shortened."""
import copy, io, os, re, sys, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, ROOT)
import pytest
import requests
import abs_ratings as A, abs_series as S, brake as BR, ebook_meta as E, graphic_audio as G
from webui import core
E.A = A
GA, AU = 'ga-lib', 'au-lib'
PLOT = 'Shai is caught replacing the Moon Scepter with her nearly flawless forgery and must bargain for her life with the arbiters, who need the soul of an emperor within a hundred days. '


def html_(series, title, authors, date, hours, cast, isbn='9781645419136', text='<div>' + PLOT + '</div>', c='Text Copyright © 2012 Dragonsteel ℗ 2019 Graphic Audio, LLC', genre='Fantasy', img='x'):
    return f'''<div class="product-info-main"><div class="series-name"><a href="#">{series}</a><div class="episode-name">Episode number<span> 1</span> : {title}</div></div>
<div itemprop="author">{authors}</div><div class="product-releasedate">Release Date: {date}</div><div class="product-runningtime">Approximate Running Time: {hours}&nbsp;Hours</div><p>ISBN #: {isbn}</p><div class="product-genre">Genre: {genre}</div>
<div class="product-description">{text}</div><div class="product-copyright">{c}</div><div class="attribute-label">Director</div> <div class="attribute-value">Nanette Savard</div><div class="attribute-label">Starring</div> <div class="attribute-value">{cast}</div>
"full":"https:\\/\\/www.graphicaudiointernational.net\\/media\\/{img}.jpg"'''


def xml(*rows):
    return '<urlset>' + ''.join(f'<url><loc>https://www.graphicaudiointernational.net/{u}</loc><image:image><image:title>{t}</image:title></image:image></url>' for u, t in [*rows, *((f'z{i}.html', f'Filler {i}: Nobody {i}') for i in range(600))]) + '</urlset>'


def prod(asin, title, mins, authors=('Brandon Sanderson',), narrators=('Colleen Delany', 'Full Cast'), pub='GraphicAudio', rel='2020-10-07', c='©2012 Dragonsteel (P)2019 Graphic Audio LLC', ov=(4.6, 500), **k):
    d = lambda a, n: {'average_rating': a, 'num_ratings': n, 'num_five_star_ratings': 1}
    return {'asin': asin, 'title': title, 'runtime_length_min': mins, 'authors': [{'name': n} for n in authors], 'narrators': [{'name': n} for n in narrators], 'publisher_name': pub, 'release_date': rel, 'language': 'english', 'copyright': c, 'isbn': '9781645419136',
            'product_images': {'500': 'https://m.media-amazon.com/s.jpg', '2400': f'https://m.media-amazon.com/{asin}.jpg'}, 'publisher_summary': PLOT, 'rating': {f: d(*ov) for f in ('overall_distribution', 'performance_distribution', 'story_distribution')},
            'category_ladders': [{'ladder': [{'id': '1', 'name': 'Science Fiction & Fantasy'}, {'id': '2', 'name': 'Fantasy'}, {'id': '3', 'name': 'Epic'}]}], **k}


def pic(seed, size=(1200, 1200)):
    from PIL import Image, ImageDraw
    im = Image.new("L", size); d = ImageDraw.Draw(im); n = 8
    for i in range(n * n): d.rectangle([i % n * size[0] // n, i // n * size[1] // n, (i % n + 1) * size[0] // n, (i // n + 1) * size[1] // n], fill=(i * i * 37 * seed + i * 91 + seed * 53) % 256)
    im = im.convert("RGB")
    b = io.BytesIO(); im.save(b, 'JPEG'); return b.getvalue()


def item(iid, title, mins, authors=('Brandon Sanderson',), path=None, tags=(), readers=(), series=(), files=1, meta=None, **k):
    return {'id': iid, 'relPath': path or title, 'media': {'tags': list(tags), 'duration': mins * 60, 'coverPath': '/c', 'audioFiles': [{'metaTags': k}] * files,
            'metadata': {'title': title, 'subtitle': '', 'authors': [{'name': a} for a in authors], 'narrators': list(readers), 'series': [{'name': n, 'sequence': q} for n, q in series], 'genres': [], 'publishedYear': None, 'publisher': None, 'description': '', 'isbn': None, 'asin': None, 'language': None, **(meta or {})}}}


class R:
    def __init__(s, j=None, code=200, text='', content=b''): s.j, s.status_code, s.text, s.content = j, code, text, content
    def json(s): return copy.deepcopy(s.j)


class World: pass


@pytest.fixture
def w(monkeypatch, tmp_path):
    x = World(); x.its, x.other, x.pages, x.map, x.prods, x.wrote, x.covers, x.asked, x.cover = {}, [], {}, [], [], [], [], [], {}
    x.down, x.new, x.people, x.wiki = set(), pic(1), {}, ''; x.chs = {}
    for n, v in dict(SCRIPT_DIR=str(tmp_path), DRY_RUN=False, MANUAL_FIELDS={}, GRAPHIC_AUDIO_LIBRARY_IDS=[GA], LIBRARY_IDS=[AU], EBOOK_LIBRARY_IDS=[], ABS_URL='http://abs').items(): monkeypatch.setattr(A, n, v)
    monkeypatch.setattr(G, 'GAP', 0); monkeypatch.setattr(A, 'throttle', lambda *a: None); monkeypatch.setattr(A, 'undone_before', lambda *a: False); monkeypatch.setattr(G, 'YEAR_SHOWN', 'audio')

    def get(url, params=None, **k):
        h = url.split('/')[2]; x.asked.append(url if not params else f'{url}?{params}')
        if any(d in h for d in x.down): raise requests.ConnectionError(h)
        if 'graphicaudio' in h and url.endswith('sitemap.xml'): return R(text=xml(*x.map))
        if url.endswith('.jpg'): return R(content=x.new)
        if 'graphicaudio' in h: p = x.pages.get(url.split('/')[-1]); return R(text=p) if p else R(code=404)
        if 'wikidata' in h: return R(text=__import__('json').dumps({'search': [{'label': params['search'], 'description': d} for d in x.people.get(params['search'], [])]}))
        if 'wikipedia' in h: return R(text=__import__('json').dumps({'parse': {'wikitext': {'*': x.wiki}}}))
        if 'openlibrary' in h: return R(text=__import__('json').dumps({'docs': getattr(x, 'discs', [])}))  # F2782
        if 'audnex' in h: c = x.chs.get(url.split('/')[-2]); return R(c) if c else R(code=404)  # F2250
        if 'audible' in h: return R({'products': [p for p in x.prods if (p['asin'] == params['asins'] if 'asins' in params else True)]})
        raise AssertionError(url)

    class Abs:
        def get(s, u, params=None, timeout=0, **k):
            if u.endswith('/cover'): c = x.cover.get(u.split('/')[-2]); return R(content=c) if c else R(code=404)
            assert u == f'http://abs/api/libraries/{GA}/items', u; return R({'results': list(x.its.values())})
    monkeypatch.setattr(requests, 'get', get); monkeypatch.setattr(A, 'abs_session', Abs()); monkeypatch.setattr(E, 'items', lambda l: x.other if l == AU else [])
    monkeypatch.setattr(E, 'full', lambda i: copy.deepcopy(x.its.get(i) or next((o for o in x.other if o['id'] == i), {})))

    def upd(iid, k, title, updates, old, source, tags=None, written=None, **kw):
        assert source == 'graphic_audio1970'; x.wrote.append((iid, dict(updates)))
        if not A.DRY_RUN:
            for f, v in updates.items(): x.its[iid]['media']['metadata'][f] = copy.deepcopy(v)
        if written is not None: written.update(updates)
        return True
    monkeypatch.setattr(A, 'abs_update', upd); monkeypatch.setattr(A, 'abs_set_cover', lambda iid, k, t, url, s, replace=False: x.covers.append((iid, url, replace)) or True)
    x.run = lambda **k: G.run(A, E, **k); x.m = lambda i: x.its[i]['media']['metadata']
    x.state = lambda: A.rw_json(os.path.join(str(tmp_path), G.FILE), track=False); return x


def soul(w, mins=211, **k):
    w.map = [('soul.html', "The Emperor's Soul"), ('soul-mp3-cd.html', "The Emperor's Soul (MP3 CD)")]; w.pages['soul.html'] = html_('', "The Emperor's Soul", 'Brandon Sanderson', 'Jul 24, 2019', 3, 'Colleen Delany as Shai, Kimberly Gilbert as Narrator and Mort Shelby as Gaotona. With Nora Achrati, Thomas Keegan')
    w.prods = [prod('1645419134', "The Emperor's Soul [Dramatized Adaptation]", 211), prod('B00TANTOR', "The Emperor's Soul", 235, narrators=('Angela Lin',), pub='Recorded Books')]
    w.its['a'] = item('a', "The Emperor's Soul [Dramatized Adaptation]", mins, meta={'subtitle': 'Elantris, Book 2', 'publishedYear': '2012', **k.pop('meta', {})}, **k); w.cover['a'] = pic(1)


# ---------------------------------------------------------------- F1970: the step
def test_f1970_the_other_libraries_do_not_see_it_and_the_setting_is_there():
    f = {x[0]: x for x in core.FIELDS}['GRAPHIC_AUDIO_LIBRARY_IDS']; assert f[2] == 'libraries' and f[3] == '' and 'GRAPHIC_AUDIO_LIBRARY_IDS' in core.SCRIPT_KEYS
    s = open(A.__file__, encoding='utf-8').read(); assert 'l.strip() not in LIBRARY_IDS and l.strip() not in EBOOK_LIBRARY_IDS]  # F1970' in s
    assert s.count('GRAPHIC_AUDIO_LIBRARY_IDS') <= 8  # F3606: + the wait for a scan of this very library; read in the setting, in the look at what a scan took back (F3564: only our own proven values, written back), in its own step, in the look at the covers set by hand (F2620) and in the scan of chosen books (F3010)
    # ... and through author_libs2120, which names them all: whoever calls it is listed here with what it may do there
    import ast, glob; who = []; root = os.path.dirname(A.__file__)
    for p in sorted([*glob.glob(os.path.join(root, '*.py')), *glob.glob(os.path.join(root, 'webui', '*.py'))]):
        t = open(p, encoding='utf-8').read()
        if 'author_libs2120' in t:
            for f in (f for f in ast.walk(ast.parse(t)) if isinstance(f, ast.FunctionDef)): who += [(os.path.basename(p), f.name)] * sum((isinstance(n, ast.Name) and n.id == 'author_libs2120') or (isinstance(n, ast.Attribute) and n.attr == 'author_libs2120') for n in ast.walk(f))
    assert sorted(who) == [('abs_ratings.py', 'author_rows3399'),  # F3399: reads the listing (authors, series names), writes nothing there
                           ('abs_ratings.py', 'main'), ('abs_ratings.py', 'main'), ('abs_ratings.py', 'new_authors2124')]  # F2120, F2124: photo and biography of an author, no field of a book
    for n in ('Dockerfile', os.path.join('.github', 'workflows', 'docker.yml')): assert 'graphic_audio.py' in open(os.path.join(ROOT, n), encoding='utf-8').read()
    assert G.SRC in BR.EVERY_RUN


def test_f1970_a_library_of_the_other_steps_is_left_alone(w, monkeypatch):
    monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', [AU]); soul(w); assert w.run() == {} and not w.wrote and not w.asked


# ---------------------------------------------------------------- F1971 / F1973 / F1978: the match and the values
def test_f1971_one_production_all_values(w):
    soul(w); w.other = [item('o', "The Emperor's Soul", 235, series=[('Elantris', '2')], meta={'genres': ['Fantasy', 'Novella'], 'publishedYear': '2012'})]
    w.run(); m = w.m('a')
    assert (m['title'], m['subtitle'], m['publisher'], m['asin'], m['isbn'], m['language']) == ("The Emperor's Soul", 'Dramatized Adaptation', 'GraphicAudio', '1645419134', '9781645419136', 'English')
    assert m['narrators'] == ['Colleen Delany', 'Kimberly Gilbert', 'Mort Shelby', 'Nora Achrati', 'Thomas Keegan'] and m['series'] == [{'name': 'Elantris', 'sequence': '2'}] and m['genres'] == ['Fantasy', 'Novella']
    assert '4.6 / 5' in m['description'] and '1645419134' in m['description'] and 'Moon Scepter' in m['description'] and 'B00TANTOR' not in m['description']
    assert w.asked.count('https://www.graphicaudio.net/soul-mp3-cd.html') == 0


def test_f3398_the_small_words_of_a_title_from_the_other_libraries(w):
    """'The Trouble With Fate': its e-book is corrected in the same run, the drama had taken the capital from it and would have been asked again after 90 days."""
    t = 'The Trouble With Fate'; w.map = [('fate.html', t)]; w.pages['fate.html'] = html_('', t, 'Leigh Evans', 'Jul 24, 2019', 3, 'Colleen Delany as Hedi. With Nora Achrati'); w.prods = [prod('1645419134', f'{t} [Dramatized Adaptation]', 211, authors=('Leigh Evans',))]
    w.its['a'] = item('a', f'{t} [Dramatized Adaptation]', 211, authors=('Leigh Evans',)); w.other = [item('o', t, 600, authors=('Leigh Evans',))]; w.run(); assert w.m('a')['title'] == 'The Trouble with Fate'


def test_f3398_hellboy_is_looked_at_again():
    e = {'kind': 'ga', 'vals': 1, 'w': {'title': 'hellboy and the bprd: the goddess of manhattan'}, 'hit': {'pages': [{'title': 'Hellboy And The BPRD: The Goddess Of Manhattan', 'authors': []}], 'aud': []}}
    assert G.old_values(e) and not G.old_values({**e, 'vals': G.VALUES2545}) and not G.old_values({**e, 'hit': {'pages': [{'title': 'The Goddess of Manhattan', 'authors': []}], 'aud': []}})


def test_f3398_audible_says_that_the_the_is_small():
    import abs_series as S
    p, g = 'Hellboy And The BPRD: The Goddess Of Manhattan', 'Hellboy and the B.P.R.D.: The Goddess of Manhattan'; assert G.small_of2876(S, p) == p == G.small_of2876(S, p, 'Hellboy And The B.P.R.D.: The Goddess Of Manhattan') == G.small_of2876(S, p, 'Hellboy and the Goddess')
    assert G.small_of2876(S, p, g) == 'Hellboy and the BPRD: The Goddess of Manhattan' and G.small_of2876(S, 'Red Dragon And The Silence Of The Lambs', 'Red Dragon and The Silence of the Lambs') == 'Red Dragon And The Silence Of The Lambs'


def test_f3398_behind_a_series_name(w):
    p = 'Hellboy And The BPRD: The Goddess Of Manhattan'; w.map = [('hb.html', p)]; w.pages['hb.html'] = html_('Hellboy And The BPRD', p, 'Thomas E. Sniegoski', 'Jul 24, 2019', 3, 'Colleen Delany as Liz. With Nora Achrati')
    w.prods = [prod('1645419134', 'Hellboy and the B.P.R.D.: The Goddess of Manhattan (Dramatized Adaptation)', 211, authors=('Thomas E. Sniegoski',))]; w.its['a'] = item('a', 'Hellboy and the BPRD: The Goddess Of Manhattan', 211, authors=('Thomas E. Sniegoski',))
    w.run(); assert w.m('a')['title'] == 'Hellboy and the BPRD: The Goddess of Manhattan'; w.wrote.clear(); w.run(); assert not [x for _, u in w.wrote for x in u if x == 'title']


def test_f1971_the_ordinary_edition_is_no_proof(w):
    soul(w, mins=236); w.run(); assert not w.wrote and w.state()['books'][f'{GA}_a']['kind'] == 'none'  # same title and author, the length of the ordinary reading


def test_f1971_without_audible_the_hours_and_the_name_in_the_folder(w):
    soul(w, mins=190, path='Brandon Sanderson - The Emperors Soul (GraphicAudio)'); w.prods = []; w.run(); m = w.m('a'); assert m['subtitle'] == 'Dramatized Adaptation' and not m['asin'] and 'Ratings' not in m['description']
    w.its = {}; soul(w, mins=190, path='The Emperors Soul'); w.prods = []; w.its['a']['media']['metadata']['title'] = "The Emperor's Soul"; w.wrote.clear(); w.run(); assert not w.wrote  # nothing says GraphicAudio, nobody of the cast is named


def test_f1971_forms_of_a_title():
    assert G.label('Mistborn 3: The Hero of Ages 1 of 3') == {'series': 'Mistborn', 'no': '3', 'title': 'The Hero of Ages', 'part': 1, 'of': 3}
    assert G.label('Vampire Hunter D: Volume 11 - Pale Fallen Angel Parts One and Two')['title'] == 'Pale Fallen Angel Parts One and Two'
    assert G.label('Saga: The Vale: Tenth Anniversary Edition 1 of 2') == {'series': 'Saga', 'no': None, 'title': 'The Vale: Tenth Anniversary Edition', 'part': 1, 'of': 2} and G.label('Warbreaker: Tenth Anniversary Edition')['title'] == 'Warbreaker: Tenth Anniversary Edition'
    assert G.bare('Elantris (2 of 3) [Dramatized Adaptation]') == ('Elantris', 2, 3) and G.key('Bastille vs. the Evil Librarians') == G.key('Bastille Versus Evil Librarians') and G.key('Year 1') == G.key('Year One')
    b = lambda t, *s: {'title': t, 'album': '', 'folder': '', 'path': '', 'authors': [], 'series': list(s)}
    ps = G.productions([['r.html', 'The Stormlight Archive 4: Rhythm of War 1 of 6'], ['d.html', 'Alcatraz 5: Alcatraz Versus The Dark Talent']])
    assert [k[2] for k, _ in G.candidates(b('Rythm of War', ('The Stormlight Archive', '4')), ps)] == ['rhythm of war'] and not G.candidates(b('Rythm of War'), ps)
    assert len(G.candidates(b('The Dark Talent', ('Alcatraz', '5')), ps)) == 1


def court(w, mins):
    w.map = [('c1.html', 'A Court 1: Thorns 1 of 2'), ('c2.html', 'A Court 1: Thorns 2 of 2')]
    for i in (1, 2): w.pages[f'c{i}.html'] = html_('A Court', f'Thorns ({i} of 2)', 'Sarah J. Maas', 'Mar 8, 2022' if i == 1 else 'Apr 8, 2022', 6, 'Melody Muze as Feyre' + (', Jon Vertullo as Rhys' if i == 2 else ''), isbn=f'978168508547{i}', c='Text Copyright © 2015 ℗ 2022 Graphic Audio, LLC')
    w.prods = [prod('B1', 'Thorns (1 of 2) [Dramatized Adaptation]', 350, ('Sarah J. Maas',), ov=(4.0, 100)), prod('B2', 'Thorns (2 of 2) [Dramatized Adaptation]', 365, ('Sarah J. Maas',), ov=(5.0, 300))]
    w.its['a'] = item('a', 'Thorns', mins, ('Sarah J. Maas',), series=[('A Court', '1')], meta={'asin': 'B0ORDINARY', 'isbn': '9780000000001'}); w.cover['a'] = pic(1)


def test_f1972_all_parts_in_one_file(w):
    court(w, 709); w.run(); m = w.m('a'); assert m['title'] == 'Thorns' and m['narrators'] == ['Melody Muze', 'Jon Vertullo'] and m['publishedYear'] == '2022'
    assert not m['asin'] and not m['isbn']  # F1978: the ordinary edition's; no shop sells the whole file under one number
    assert '4.75 / 5' in m['description'] or '4.8 / 5' in m['description']; assert '(400)' in m['description']


def test_f1972_one_part(w):
    court(w, 365); w.its['a']['media']['metadata']['title'] = 'Thorns (2 of 2)'; w.run(); m = w.m('a'); assert (m['title'], m['asin'], m['isbn'], m['series'][0]['sequence']) == ('Thorns, Part 2 of 2', 'B2', '9781685085472', '1.2')  # F2810


def test_f1973_an_edition_goes_into_the_subtitle(w):
    soul(w); w.map = [('soul.html', "The Emperor's Soul: Tenth Anniversary Edition")]; w.prods[0]['title'] = "The Emperor's Soul: Tenth Anniversary Edition [Dramatized Adaptation]"; w.its['a']['media']['metadata']['title'] = w.prods[0]['title']
    w.run(); m = w.m('a'); assert (m['title'], m['subtitle']) == ("The Emperor's Soul", 'Tenth Anniversary Edition, Dramatized Adaptation')


# ---------------------------------------------------------------- F1974: people
def test_f1974_the_cast():
    p = G.people; assert p('Narrated by David Cui Cui, David Cui Cui as Murderbot, Drew Kopas As Hugh, Karen Novack at Bessy, Farroutef the Destroyer, Dark D and Terence Aselford with Alexander Strain. With Ken Jackson') == \
        ['David Cui Cui', 'Drew Kopas', 'Karen Novack', 'Terence Aselford', 'Alexander Strain', 'Ken Jackson']
    ns = [f'Reader Number{chr(65 + i)}' for i in range(20)]; assert G.cast(ns) == ns[:12] and G.cast(ns[:3]) == ns[:3] and G.cast([*ns[:3], 'full cast']) == ns[:3] and G.cast(['full cast']) == ['Full Cast'] and G.cast([]) == []
    st = {'pages': {i: {'cast': ['Zeke Alton']} for i in range(4)} | {9: {'cast': ['Zeke Altonn']}}, 'audible': {}}; assert G.spelled(st, ['Zeke Altonn', 'Eva Wilhelm']) == ['Zeke Alton', 'Eva Wilhelm']


def test_f1974_the_illustrator_is_no_author(w):
    soul(w); w.pages['soul.html'] = w.pages['soul.html'].replace('author">Brandon Sanderson', 'author">Brandon Sanderson and Yoshitaka Amano and Janci Patterson'); w.people = {'Yoshitaka Amano': ['Japanese painter, illustrator'], 'Janci Patterson': ['American writer']}
    w.run(); assert [a['name'] for a in w.m('a')['authors']] == ['Brandon Sanderson', 'Janci Patterson']


# ---------------------------------------------------------------- F1975: both years
def test_f1975_both_years_are_kept_and_one_is_shown(w, monkeypatch):
    soul(w); w.other = [item('o', "The Emperor's Soul", 235, meta={'publishedYear': '2012'})]; w.run(); y = w.state()['books'][f'{GA}_a']['years']; assert (y['audio']['y'], y['book']['y'], w.m('a')['publishedYear']) == ('2019', '2012', '2019') and 'publisher: released 2019-07-24' in y['audio']['proof']
    monkeypatch.setattr(G, 'YEAR_SHOWN', 'book'); w.run(); assert w.m('a')['publishedYear'] == '2012'


def test_f1975_an_upload_is_no_release():
    p = {'copyright': '©2005 Brandon Sanderson (P)2009 Graphic Audio LLC', 'release_date': '2020-10-07'}; y = G.years({}, {'pages': [], 'aud': [p]}, None); assert (y['audio']['y'], y['book']['y'], y['book']['sure']) == ('2009', '2005', False)
    assert G.years({}, {'pages': [], 'aud': [{'copyright': '©1997 X (P)2025 Y', 'release_date': '2026-05-12'}]}, None)['audio']['y'] == '2026'


def test_f1975_a_translation_has_the_year_of_the_original(w):
    w.wiki = "[[Hideyuki Kikuchi]]\n: ''[[Vampire Hunter D (novel)|Vampire Hunter D]]'' (1983)\n: ''[[Raiser of Gales]]'' (1984)\n: ''[[#Pale|Pale Fallen Angel]]'' (1994–1996)"
    f = lambda t, by='Hideyuki Kikuchi': G.first_year(A, {'wiki': {}}, {'authors': [by]}, {'kind': 'ga', 'label': {'series': 'Vampire Hunter D', 'title': t}, 'pages': [{'authors': [by]}]})
    assert [f('Volume 1'), f('Raiser of Gales'), f('Pale Fallen Angel Parts One and Two'), f('Pale Fallen Angel Parts Three and Four'), f('Raiser of Gales', 'Another Writer')] == ['1983', '1984', '1994', '', '']


# ---------------------------------------------------------------- F1976: the text
def test_f1976_no_advertising():
    t = G.text(A, '<div><strong>EARPHONES AWARD WINNER AT AUDIOFILE!</strong><br /><br />' + PLOT + 'Adapted from the novel and produced with a full cast of actors, immersive sound effects and cinematic music!<br><br>Performed by Colleen Delany and others.'
               '<br><br>Also listen to <a href="/x.html">PART 2 (link)</a><br><br><i>The end</i> is near.</div>')
    assert t == f'<p>{PLOT.strip()}</p><p><i>The end</i> is near.</p>'
    assert 'full cast' in G.text(A, PLOT + ' This new edition is re-recorded with a larger, full cast of actors.')  # says something about this production


# ---------------------------------------------------------------- F1977: the cover
def test_f1977_the_cover(w):
    soul(w); w.run(); assert not w.covers  # the same picture, large
    for old, why in ((pic(1, (500, 500)), 'small'), (pic(5), 'another'), (pic(1, (800, 1200)), 'not square')):
        w.cover['a'] = old; os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); w.covers.clear(); w.run(); assert w.covers == [('a', 'https://m.media-amazon.com/1645419134.jpg', True)], why


def test_f1977_a_large_cover_stays_when_the_shop_shows_a_part(w):
    court(w, 709); w.cover['a'] = pic(5); w.its['a']['media']['metadata'].update(asin=None, isbn=None); w.run(); assert not w.covers
    court(w, 709); os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); w.cover['a'] = pic(5); w.run(); assert len(w.covers) == 1  # it carried another recording's number: the picture may be that one's


# ---------------------------------------------------------------- F1979: twice, yours, outage, others
def test_f1979_twice_is_once_also_when_the_answers_are_due_again(w):
    soul(w); w.other = [item('o', 'The Soul', 235)]; w.run(); assert w.wrote; w.wrote.clear(); n = len(w.asked); w.run(); assert not w.wrote and len(w.asked) == n  # nothing is asked in between
    s = w.state(); s['books'][f'{GA}_a']['t'] = 1; A.rw_json(os.path.join(A.SCRIPT_DIR, G.FILE), s); w.run(); assert not w.wrote


def test_f1979_yours_and_locked_values_stay(w):
    soul(w, tags=['lock_series', 'lock_genres']); w.run(); m = w.m('a'); assert not m['genres']
    m['title'] = 'Mine'; m['subtitle'] = 'Elantris, Book 2'; w.its['a']['media']['audioFiles'][0]['metaTags']['tagSubtitle'] = 'Elantris, Book 2'; w.wrote.clear(); w.run()
    assert w.wrote == [('a', {'subtitle': 'Dramatized Adaptation'})] and w.m('a')['title'] == 'Mine'  # the title by hand stays, the file's tag that a scan put back goes
    w.its = {}; soul(w, tags=['lock_all']); w.wrote.clear(); w.run(); assert not w.wrote


def test_f1979_an_outage_is_no_answer(w):
    soul(w); w.down = {'audible'}; r = w.run(); assert not w.wrote and r['later'] == 1 and f'{GA}_a' not in w.state()['books']
    w.down = set(); w.run(); assert w.m('a')['asin'] == '1645419134'


def test_f1979_a_dry_run_keeps_nothing(w, monkeypatch):
    monkeypatch.setattr(A, 'DRY_RUN', True); soul(w); r = []; w.run(report=r); assert r[0]['chg']['title'] and not os.path.exists(os.path.join(A.SCRIPT_DIR, G.FILE))


def test_f1979_not_graphicaudio_keeps_its_form(w):
    w.map = []; w.prods = [prod('B0EXOPLANE', 'Exoplanet', 248, ('Bob Smith',), ('Anthony Mackie', 'Ray Porter'), 'Audible Originals', '2026-01-02', None)]
    w.its['a'] = item('a', 'Exoplanet', 248, ('Bob Smith',), readers=['Anthony Mackie', 'Ray Porter'], meta={'subtitle': 'An Audio Drama', 'description': '<p>' + 'My own text. ' * 20 + '</p>'}); w.run(); m = w.m('a')
    assert (m['title'], m['subtitle'], m['asin'], m['publisher'], m['narrators']) == ('Exoplanet', 'An Audio Drama', 'B0EXOPLANE', 'Audible Originals', ['Anthony Mackie', 'Ray Porter']) and 'My own text.' in m['description'] and 'B0EXOPLANE' in m['description']


# ---------------------------------------------------------------- F1980: quick mode
def test_f1980_only_books_never_looked_at(w):
    soul(w); w.run(); w.wrote.clear(); w.its['b'] = {**copy.deepcopy(w.its['a']), 'id': 'b'}; w.its['a']['media']['metadata']['title'] = 'x'; r = w.run(only_new=True); assert r['books'] == 1
    s = open(core.__file__, encoding='utf-8').read(); assert "if kind == 'graphic': extra['GRAPHIC_ONLY'] = 'true'" in s and "RUNNER.start('graphic', trigger='quick'" in s and 'graphic_audio1970.json' in s and G.FILE == 'graphic_audio1970.json'
    a = open(A.__file__, encoding='utf-8').read(); assert a.index("os.getenv('GRAPHIC_ONLY'") < a.index('if ABS_BACKUP and not DRY_RUN and not create_abs_backup()') and 'graphic_step1970(' in a


# ---------------------------------------------------------------- the import chain: 'Author/Series/NN - Title [Dramatized Adaptation] {Full Cast}', bad tags, perhaps the ordinary reading's ASIN
def chain(w, iid, author, series, no, title, mins, asin=None):
    w.its[iid] = item(iid, f'{title} [Dramatized Adaptation]', mins, (author,), f'{author}/{series}/{no} - {title} [Dramatized Adaptation] {{Full Cast}}', readers=['Full Cast'], series=[(series, no.lstrip('0'))], meta={'asin': asin, 'genres': ['Audiobook']}, tagAlbum='Track 01', tagArtist='Various')


@pytest.mark.parametrize('asin', [None, 'B00TANTOR0', '1645419134'])
def test_f1980_a_new_import_whatever_its_asin(w, asin):
    soul(w); w.its = {}; w.map = [('soul.html', "Elantris 2: The Emperor's Soul")]; chain(w, 'n', 'Brandon Sanderson', 'Elantris', '02', "The Emperor's Soul", 211, asin); w.run(only_new=True); m = w.m('n')
    assert (m['title'], m['subtitle'], m['asin'], m['publisher'], m['publishedYear'], m['series']) == ("The Emperor's Soul", 'Dramatized Adaptation', '1645419134', 'GraphicAudio', '2019', [{'name': 'Elantris', 'sequence': '2'}])
    assert m['narrators'][0] == 'Colleen Delany' and m['genres'] and 'Audiobook' not in m['genres'] and 'Moon Scepter' in m['description'] and w.covers == [('n', 'https://m.media-amazon.com/1645419134.jpg', True)]


@pytest.mark.parametrize('form', ['Thorns (2 of 2)', 'Thorns, Part 2 of 2', 'Thorns 2 of 2'])
def test_f1980_a_new_part(w, form):
    court(w, 0); w.its = {}; chain(w, 'n', 'Sarah J. Maas', 'A Court', '01', form, 365, 'B0ORDINARY'); w.run(); m = w.m('n'); assert (m['title'], m['asin'], m['isbn'], m['series']) == ('Thorns, Part 2 of 2', 'B2', '9781685085472', [{'name': 'A Court', 'sequence': '1.2'}])


def test_f1980_without_audible_and_without_a_cast_in_the_file(w):
    soul(w); w.its = {}; w.prods = []; chain(w, 'n', 'Brandon Sanderson', 'Elantris', '02', "The Emperor's Soul", 195, 'B00TANTOR0'); w.run(); m = w.m('n'); assert m['narrators'][0] == 'Colleen Delany' and not m['asin']


def test_f1980_unknown_stays_as_it_came(w):
    soul(w); w.its = {}; chain(w, 'n', 'Nobody Known', 'Nothing', '01', 'Some Other Book', 300); w.run(); assert w.wrote == [('n', {'genres': []})] and w.m('n')['narrators'] == ['Full Cast']  # F3375: only 'Audiobook' goes


def test_f1980_the_asin_of_the_production_when_the_folder_has_another_title(w):
    soul(w); w.its = {}; chain(w, 'n', 'Brandon Sanderson', 'Elantris', '02', 'Soul of an Emperor', 211, '1645419134'); w.run(); assert (w.m('n')['title'], w.m('n')['asin']) == ("The Emperor's Soul", '1645419134')
    w.its = {}; chain(w, 'm', 'Brandon Sanderson', 'Elantris', '02', "The Emperor's Soul", 183, '1645419134'); w.run(); assert w.m('m')['asin'] == '1645419134'  # a shorter file, title and ASIN agree


def test_f1974_a_couple():
    assert G.writers('Chris and Karen Rohan') == ['Chris Rohan', 'Karen Rohan'] and G.writers('William W. Johnstone and J.A. Johnstone') == ['William W. Johnstone', 'J.A. Johnstone'] and G.writers('Avi') == ['Avi']


def test_f1980_the_poll_starts_at_once_for_a_new_book(monkeypatch, tmp_path):
    started = []; ids = ['a']
    monkeypatch.setattr(core, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(core, '_quick', {**core._quick, 't': 0}); monkeypatch.setattr(core.RUNNER, 'running', lambda: False); monkeypatch.setattr(core, '_quick_state', lambda *a, **k: None)
    monkeypatch.setattr(core.RUNNER, 'start', lambda kind, **k: started.append(kind)); monkeypatch.setattr(core, 'abs_get', lambda s, p, **k: R({'results': [{'id': i, 'media': {}} for i in ids] if GA in p else []}))
    s = {**core.DEFAULTS, 'QUICK_MODE_MINUTES': 1, 'LIBRARY_IDS': '', 'EBOOK_LIBRARY_IDS': '', 'GRAPHIC_AUDIO_LIBRARY_IDS': GA, 'DRY_RUN': False}
    poll = lambda: (core._quick.update(t=0), core.quick_poll(s))
    poll(); assert started == ['graphic']
    poll(); assert started == ['graphic']  # the same book again (a source was away): after 10 minutes
    ids.append('b'); poll(); assert started == ['graphic'] * 2
    (tmp_path / 'graphic_audio1970.json').write_text('{"books": {"ga-lib_a": {}, "ga-lib_b": {}}}'); core._quick['ga_t'] = 0; poll(); assert len(started) == 2


# ---------------------------------------------------------------- F1981: hundreds of books
def test_f1981_a_wave(w, monkeypatch):
    w.map = [(f'b{i}.html', f"Saga {i}: Volume Name{chr(97 + i)}") for i in range(12)]
    for i in range(12): w.pages[f'b{i}.html'] = html_('Saga', f"Volume Name{chr(97 + i)}", 'Ann Writer', 'Jul 24, 2019', 3, 'Colleen Delany as Shai, Mort Shelby as Gaotona'); chain(w, f'i{i}', 'Ann Writer', 'Saga', str(i), f"Volume Name{chr(97 + i)}", 200 + i, f'B0000000{i:02d}'); 
    w.prods = [prod(f'B0000000{i:02d}', f"Volume Name{chr(97 + i)} [Dramatized Adaptation]", 200 + i, ('Ann Writer',)) for i in range(12)]
    ask = requests.get; monkeypatch.setattr(requests, 'get', lambda url, params=None, **k: (w.asked.append(str(params)), R({'products': [p for p in w.prods if p['asin'] in params['asins'].split(',')]}))[1] if 'asins' in (params or {}) else ask(url, params=params, **k))
    monkeypatch.setattr(G, 'PER_QUICK', 8); r = w.run(only_new=True); assert (r['changed'], r['later']) == (8, 4)
    assert len([a for a in w.asked if 'asins' in a or 'catalog/products' in a]) == 1 and len([a for a in w.asked if a.endswith('sitemap.xml')]) == 1  # one question for all, no search
    r = w.run(only_new=True); assert (r['books'], r['changed'], r['later']) == (4, 4, 0) and all(w.m(f'i{i}')['asin'] == f'B0000000{i:02d}' for i in range(12))


def test_f1981_the_state_keeps_only_what_it_needs(w):
    soul(w); w.prods += [prod(f'B00X{i}', f'Something Else {i}', 100 + i, pub='Tor') for i in range(30)]; w.run(); assert sum(len(e['p']) for e in w.state()['audible'].values()) == 1


def test_f1981_a_part_with_its_own_asin_still_gets_the_publishers_page(w):
    court(w, 0); w.its = {}; chain(w, 'n', 'Sarah J. Maas', 'A Court', '01', 'Thorns (2 of 2)', 365, 'B2'); w.run(); assert w.m('n')['narrators'] == ['Melody Muze', 'Jon Vertullo'] and w.state()['books'][f'{GA}_n']['years']['audio']['proof'].startswith('publisher')


# ================================================================ review (2026-12-25)
def test_f1982_a_second_role_is_no_reader():
    assert G.people('Terence Aselford as Narrator and Spurr Morgan, Alejandro Ruiz as Cuno Massey, Holly Adams as Angela and Professor Stone, James Konicek as Stormfather and Honor and Matthew McGee as Lopen') == \
        ['Terence Aselford', 'Alejandro Ruiz', 'Holly Adams', 'James Konicek', 'Matthew McGee']
    assert G.people('Earl Fisher as Thornton also with Christopher Williams and Matthew Pauli, Alyssa Wilmoth and Chris Davenport as Hoid') == ['Earl Fisher', 'Christopher Williams', 'Matthew Pauli', 'Alyssa Wilmoth', 'Chris Davenport']


def test_f1982_a_name_the_wrong_way_round():
    st = {'pages': {i: {'cast': ['Rayner Gabriel']} for i in range(12)} | {99: {'cast': ['Gabriel Rayner']}}, 'audible': {}}; assert G.spelled(st, ['Gabriel Rayner', 'Eva Wilhelm']) == ['Rayner Gabriel', 'Eva Wilhelm']


def test_f1983_the_page_of_another_part_is_never_taken(w):
    court(w, 365); del w.pages['c2.html']; w.its['a']['media']['metadata']['title'] = 'Thorns (2 of 2)'; w.run(); m = w.m('a')
    assert (m['title'], m['asin'], m['isbn']) == ('Thorns, Part 2 of 2', 'B2', '9781645419136') and '9781685085471' not in str(w.wrote)  # Audible's own values of part 2
    court(w, 365); del w.pages['c2.html']; os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); w.prods = []; w.wrote.clear(); w.its['a'].update(relPath='x [Dramatized Adaptation]'); w.its['a']['media']['metadata']['title'] = 'Thorns (2 of 2)'; w.run(); assert w.wrote == [('a', {'series': [{'name': 'A Court', 'sequence': '1.2'}]})]  # F2810: only the number, the title says it


def two(w, authors=('Ann Writer',), **k):
    w.map = [('old.html', 'Saga: The Vale'), ('new.html', 'Saga: The Vale: Tenth Anniversary Edition')]
    w.pages['old.html'] = html_('Saga', 'The Vale', 'Ann Writer', 'Jul 24, 2009', 5, 'Colleen Delany as Shai, Mort Shelby as Gaotona'); w.pages['new.html'] = html_('Saga', 'The Vale: Tenth Anniversary Edition', 'Ann Writer', 'Jul 24, 2019', 5, 'Dylan Lynch as Shai, Eva Wilhelm as Gaotona')
    w.its = {'a': item('a', 'The Vale [Dramatized Adaptation]', 310, authors, **k)}


def test_f1983_two_productions_and_nothing_to_tell_them_apart(w):
    two(w); w.run(); assert not w.wrote and 'two productions' in w.state()['books'][f'{GA}_a']['hit']['why']
    two(w, tagComposer='Dylan Lynch, Eva Wilhelm'); os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); w.run(); assert w.m('a')['subtitle'] == 'Tenth Anniversary Edition, Dramatized Adaptation' and w.m('a')['publishedYear'] == '2019'


def test_f1983_no_author_no_rounded_hours(w):
    two(w, ('Full Cast',)); w.map = w.map[:1]; w.run(); assert not w.wrote


def test_f1983_a_page_without_cast_is_no_outage(w):
    soul(w); w.pages['soul.html'] = '<div class="product-info-main"><div class="series-name"></div></div>'; assert w.run()['later'] == 0 and w.m('a')['asin'] == '1645419134'  # Audible proves it
    w.pages['soul.html'] = '<html>Please come back later</html>'; os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); assert w.run()['later'] == 1


@pytest.mark.parametrize('t,e', [('Warbreaker: Tenth Anniversary Edition', 'Tenth Anniversary Edition'), ("Elantris: Tenth Anniversary Author's Definitive Edition", "Tenth Anniversary Author's Definitive Edition"), ('Dune (Collector’s Edition)', 'Collector’s Edition'), ('The Clone Sedition', ''), ('Rogue Clone 8: The Clone Sedition', '')])
def test_f1973_every_named_edition_is_kept(t, e):
    ys = G.want(A, S, {'title': t, 'authors': [], 'series': [], 'readers': [], 'text': '', 'sub': ''}, {'kind': 'ga', 'part': None, 'of': 1, 'pages': [], 'aud': [], 'label': G.label(t)}, None, {}, {'pages': {}, 'audible': {}})[0]
    assert ys['subtitle'] == (f'{e}, Dramatized Adaptation' if e else 'Dramatized Adaptation') and 'Edition' not in ys['title']


def test_f1974_no_answer_about_the_second_name_writes_no_author(w):
    soul(w); w.pages['soul.html'] = w.pages['soul.html'].replace('author">Brandon Sanderson', 'author">Brandon Sanderson and Yoshitaka Amano'); w.down = {'wikidata'}; w.its['a']['media']['metadata']['authors'] = [{'name': 'Brandon Sanderson'}]; w.run()
    assert w.wrote and all('authors' not in u for _, u in w.wrote)


def test_f1975_an_unproven_book_year_is_not_shown(w, monkeypatch):
    monkeypatch.setattr(G, 'YEAR_SHOWN', 'book'); soul(w, meta={'publishedYear': '2010'}); w.run(); assert w.m('a')['publishedYear'] == '2010' and w.state()['books'][f'{GA}_a']['years']['book']['sure'] is False


def test_f1976_a_heading_and_a_pitch():
    assert G.text(A, '<h4>"A lot to be excited about." - Hideyuki Kikuchi</h4>' + PLOT) == f'<p>"A lot to be excited about." - Hideyuki Kikuchi</p><p>{PLOT.strip()}</p>'
    assert G.text(A, PLOT + "<br><br>—<br><br>Don't miss the start of the next great Fantasy LitRPG Series by Seth Ring. Listen to the dramatized adaptation.") == f'<p>{PLOT.strip()}</p>'


def test_f1977_your_cover_stays(w, monkeypatch):
    soul(w); w.cover['a'] = pic(5); w.run(); assert len(w.covers) == 1
    w.cover['a'] = pic(7); w.prods[0]['product_images'] = {'500': 'https://m.media-amazon.com/other.jpg'}; s = w.state(); s['books'][f'{GA}_a']['t'] = 1; s['audible'] = {}; A.rw_json(os.path.join(A.SCRIPT_DIR, G.FILE), s); w.covers.clear(); w.run(); assert not w.covers  # another address at the shop, your picture in ABS
    os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); monkeypatch.setattr(A, 'cover_undone', lambda k: True); w.run(); assert not w.covers


def journal(monkeypatch, tmp_path, *rows):
    monkeypatch.setattr(A, 'CHANGES_FILE', str(tmp_path / 'changes.jsonl')); A._JOURNAL_LAST.clear()
    (tmp_path / 'changes.jsonl').write_text(''.join(__import__('json').dumps({'run': '1', 'ts': '2026-12-25T10:00:00', 'item': 'a', 'key': f'{GA}_a', 'field': f, 'old': None, 'new': n, 'source': s, 'dry_run': False}) + '\n' for f, n, s in rows), encoding='utf-8')


def test_f1984_a_lost_state_file_frees_nothing(w, monkeypatch, tmp_path):
    journal(monkeypatch, tmp_path); BR.RUN.added.clear(); soul(w); w.run(); assert f'{GA}_a' in BR.RUN.added
    m = w.m('a'); journal(monkeypatch, tmp_path, *[(f, m[f], G.SRC) for f in ('title', 'subtitle', 'publisher', 'narrators')], ('cover', 'https://x/y.jpg', G.SRC))
    try:
        BR.RUN.added.clear(); os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); m['title'] = 'Mine'; w.cover['a'] = pic(9); w.wrote.clear(); w.covers.clear(); w.run()
        assert m['title'] == 'Mine' and f'{GA}_a' not in BR.RUN.added and not w.covers and all('title' not in u for _, u in w.wrote)
    finally: A._JOURNAL_LAST.clear()


def test_f1984_ignored_books(w, monkeypatch):
    soul(w); monkeypatch.setattr(A, 'OVERRIDES', {f'{GA}_a': {'ignore': True}}); w.run(); assert not w.wrote


def test_f1985_the_ordinary_edition_is_away_for_a_while(w):
    soul(w); w.other = [item('o', "The Emperor's Soul", 235, series=[('Elantris', '2')], meta={'genres': ['Fantasy', 'Novella'], 'publishedYear': '2012'})]; w.run(); w.wrote.clear(); w.other = []; w.run(); assert not w.wrote


def test_f1986_goodreads_and_hardcover_stay(w):
    soul(w); w.its['a']['media']['metadata']['description'] = A.build_description('<p>old</p>', {'Audible': {'count': 9, 'overall': '1.0', 'performance': '1.0', 'story': '1.0', 'asin': 'B00TANTOR', 'domain': 'www.audible.com'}}, {'Goodreads': 'Goodreads (7741):<br>🏆 ⭐⭐⭐✨ 3.6 / 5 - Rating'}); w.run(); d = w.m('a')['description']
    assert 'Goodreads (7741)' in d and '3.6 / 5' in d and 'Audible (500)' in d and 'B00TANTOR' not in d; w.wrote.clear(); w.run(); assert not w.wrote


def test_f1986_another_house_keeps_its_genres_and_subtitle(w):
    w.map = []; w.prods = [prod('B0NORTHERN', 'Northern Lights', 146, ('Philip Pullman',), ('Terence Stamp',), 'BBC Digital Audio', '2005-01-02', None)]
    w.its['a'] = item('a', 'Northern Lights', 146, ('Philip Pullman',), readers=['Terence Stamp', 'Bill Paterson'], meta={'asin': 'B0NORTHERN', 'genres': ['Fantasy', 'Steampunk'], 'description': '<p>' + 'My own text. ' * 20 + '</p>'})
    w.other = [item('o', 'Northern Lights', 700, ('Philip Pullman',), meta={'genres': ['Fantasy'], 'subtitle': 'A Novel of Oxford'})]; w.run(); m = w.m('a'); assert m['genres'] == ['Fantasy', 'Steampunk'] and not m['subtitle'] and m['publisher'] == 'BBC Digital Audio'


def test_f1971_one_request_per_second_and_host_pictures_too(monkeypatch):
    waits = []; monkeypatch.setattr(G, '_LAST', {}); monkeypatch.setattr(G.time, 'sleep', waits.append); monkeypatch.setattr(requests, 'get', lambda *a, **k: R(content=pic(1)))
    for _ in range(3): G.judge(E, pic(1), 'https://media.example/x.jpg', A)
    assert len(waits) == 2 and min(waits) > 0.9


def test_f1980_the_step_leaves_the_self_check_of_the_others_alone():
    a = open(A.__file__, encoding='utf-8').read(); b = a[a.index("os.getenv('GRAPHIC_ONLY'"):]; assert 'NB.finish(' not in b[:b.index('return')] and 'graphic_step1970(bool(ONLY_ITEMS))' in a


def test_f1984_a_run_stopped_in_the_middle_writes_nothing_twice(w):
    soul(w); w.run(); w.cover['a'] = w.new; w.wrote.clear(); w.covers.clear(); os.remove(os.path.join(A.SCRIPT_DIR, G.FILE)); w.run(); assert not w.wrote and not w.covers


@pytest.mark.parametrize('author,series,no,title,mins,asin', [('Peter David', 'Marvel', '01', 'Planet Hulk', 400, 'B00TANTOR0'), ('Brandon Sanderson', 'Elantris', '02', "The Emperor's Soul", 95, 'B00TANTOR'), ('J.R.R. Tolkien', 'Herr der Ringe', '01', 'Der Herr der Ringe. Das Hörspiel', 687, None),
                                                              ('Douglas Adams', 'Hitchhiker', '01', "The Emperor's Soul", 211, None), ('Brandon Sanderson', 'Cosmere', '', "Arcanum Tales and The Emperor's Soul", 700, None)])
def test_f1983_what_no_source_proves_stays_as_it_came(w, author, series, no, title, mins, asin):
    soul(w); w.its = {}; chain(w, 'n', author, series, no, title, mins, asin); old = copy.deepcopy(w.m('n')); w.run(); form = [("n", {"genres": []})]  # F3375: the form goes, also while Hardcover has not answered (its F2780 keeps the rest)
    assert w.wrote == form and not w.covers and w.m("n") == {**old, "genres": []} and w.state()['books'][f'{GA}_n']['kind'] == 'none'


@pytest.mark.parametrize('had,new,cover', [(['Audiobook'], [], None), (['Audiobook', 'Fantasy'], ['Fantasy'], '/c'), (['Science Fiction'], None, None), (['Fiction', 'Superhero Audiobook'], None, '/c')])
def test_f3375_a_drama_without_proof_and_without_the_mark_loses_only_the_form(w, caplog, had, new, cover):
    """The chain's '(Dramatized)' is no 'Dramatized Adaptation': the path of The Secondary Phase before its verdict. One with the mark goes the way of F2739 (the test above)."""
    soul(w); w.its = {'n': item('n', 'Planet Hulk (Dramatized)', 400, ('Peter David',), 'Peter David/Marvel/01 - Planet Hulk (Dramatized) {Full Cast}', readers=['Full Cast'], series=[('Marvel', '1')], meta={'genres': list(had)})}; w.its['n']['media']['coverPath'] = cover
    old = copy.deepcopy(w.m('n')); w.run(); e = w.state()['books'][f'{GA}_n']; assert e['kind'] == 'none' and not w.covers and 'not processed' not in caplog.text
    assert w.wrote == ([('n', {'genres': new})] if new is not None else []) and w.m('n') == {**old, 'genres': had if new is None else new}
    assert e.get('bare') == (None if cover else 1) and ('no cover, and no source' in caplog.text) == (not cover)
    w.wrote.clear(); w.run(); assert not w.wrote and w.m('n')['genres'] == (had if new is None else new)


def test_f1980_the_same_books_again_after_a_growing_wait():
    a = open(os.path.join(os.path.dirname(A.__file__), 'webui', 'core.py'), encoding='utf-8').read(); assert "min(600 * 2 ** _quick.get('ga_n', 0), 21600)" in a and [min(600 * 2 ** n, 21600) for n in (0, 1, 2, 9)] == [600, 1200, 2400, 21600]


def test_f1983_full_cast_on_both_sides_is_no_shared_reader():
    assert G.shared({'say': 'Full Cast', 'readers': ['Full Cast']}, ['Colleen Delany', 'Full Cast', 'A Full Cast']) == 0


def test_f1981_an_incomplete_file_is_replaced_and_judged_anew(w):
    soul(w, 180, tagComposer='Colleen Delany, Kimberly Gilbert, Mort Shelby, Nora Achrati'); w.run(); b = w.state()['books'][f'{GA}_a']; assert b['hit'].get('short') and 'has 180 of 211' in b['hit']['why']
    w.prods.insert(0, prod('B0NEWPROD', "The Emperor's Soul [Dramatized Adaptation]", 211, c='©2012 Dragonsteel (P)2019 Graphic Audio LLC')); w.prods = [p for p in w.prods if p['asin'] != '1645419134']
    w.its['a']['media']['duration'] = 211 * 60; w.its['a']['media']['metadata']['asin'] = 'B0NEWPROD'; w.run(); b = w.state()['books'][f'{GA}_a']
    assert w.m('a')['asin'] == 'B0NEWPROD' and not b['hit'].get('short') and '211' in b['hit']['why']


def test_f1983_a_multi_voice_reading_gets_nothing_of_the_drama(w):
    soul(w); w.its = {}; chain(w, 'n', 'Brandon Sanderson', 'Elantris', '02', "The Emperor's Soul", 235, 'B00TANTOR'); w.its['n']['media']['metadata']['title'] = "The Emperor's Soul"; w.its['n']['relPath'] = "Brandon Sanderson/Elantris/02 - The Emperor's Soul {Full Cast}"; w.run(); m = w.m('n')
    assert m['asin'] == 'B00TANTOR' and m['subtitle'] != 'Dramatized Adaptation' and m['publisher'] != 'GraphicAudio' and w.state()['books'][f'{GA}_n']['kind'] != 'ga'


def test_f1980_the_quick_run_sets_the_connection_of_ebook_meta(w, monkeypatch):
    """GRAPHIC_ONLY: no e-book step ran before, ebook_meta.A is still None (first live test run 2026-12-26: AttributeError, every quick run failed)"""
    soul(w); monkeypatch.setattr(E, 'A', None)
    class Stop(Exception): pass
    def items(lib): assert E.A is A; raise Stop
    monkeypatch.setattr(E, 'items', items)
    with pytest.raises(Stop): w.run(only_new=True)


def test_f1974_the_spelling_audible_never_uses():
    """first run on an empty state: the publisher's slip is as frequent as the right name"""
    aud = lambda *n: {'q': {'p': [prod('X1', 'A', 60, narrators=n)]}}
    st = {'pages': {i: {'cast': ['Zeke Altonn', 'Kay El\u00favian']} for i in range(4)}, 'audible': aud('Zeke Alton', 'Kay Eluvian')}
    assert G.spelled(st, ['Zeke Altonn', 'Kay El\u00favian', 'Eva Wilhelm']) == ['Zeke Alton', 'Kay El\u00favian', 'Eva Wilhelm']  # an accent is no slip
    st['audible'] = aud('Zeke Alton', 'Zeke Altonn'); assert G.spelled(st, ['Zeke Altonn']) == ['Zeke Altonn']  # Audible knows both: only the count decides
    st['audible'] = {}; assert G.spelled(st, ['Zeke Altonn']) == ['Zeke Altonn']


def test_f2124_the_run_names_the_books_it_saw_for_the_first_time(w):
    soul(w); G.FRESH.clear(); w.run(only_new=True); assert [k.split('_')[1] for k in G.FRESH] == ['a']; G.FRESH.clear(); w.run(); assert not G.FRESH


def test_f3375_with_the_mark_and_without_a_picture_the_reason_is_told_too(w, caplog):
    soul(w); w.its = {}; chain(w, 'n', 'Peter David', 'Marvel', '01', 'Planet Hulk', 400); w.its['n']['media']['coverPath'] = None; w.run(); e = w.state()['books'][f'{GA}_n']
    assert e['kind'] == 'none' and e['bare'] == 1 and 'no cover, and no source' in caplog.text and 'not processed' not in caplog.text
    w.its['n']['media']['coverPath'] = '/c'; w.run(); assert 'bare' not in w.state()['books'][f'{GA}_n']
