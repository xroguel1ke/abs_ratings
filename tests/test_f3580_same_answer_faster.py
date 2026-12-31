"""F3580 (2026-12-31): answers kept instead of worked out again - the same answer as before, for every caller."""
import difflib, itertools, os, random, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault('DATA_DIR', tempfile.mkdtemp())
import abs_ratings as A, abs_series as S, ebook_meta as E, main_fields as MF

TITLES = ['Red Country', 'Red Country: A First Law Novel', 'The Color of Magic', 'The Colour of Magic', 'Colour of Magic', 'Der Drachenbeinthron', 'Das Geheimnis der Großen Schwerter 1: Der Drachenbeinthron',
          'Unfettered II', 'Unfettered III', 'It', 'Sit', '', None, 'Homeland', 'Homelands', 'The Way of Kings', 'Way of Kings', 'The Way of Kings, Part 1', 'The Way of Kings, Part 2', '86', '86--EIGHTY-SIX, Vol. 1',
          'Mistborn: Secret History', 'Secret History', 'Exile', 'Exiles', 'Gefährten', 'Gefa\u0308hrten', 'A Memory of Light', 'A Memory of Flight', 'x' * 500, 'x' * 499 + 'y']


def plain(a, b):
    """title_similarity as it was, without anything kept"""
    na, nb = A.normalize_title_text(a), A.normalize_title_text(b)
    if not na or not nb: return 0.0
    s = difflib.SequenceMatcher(None, na, nb).ratio()
    if (len(na) > 3 and na in nb) or (len(nb) > 3 and nb in na): s += 0.15
    x, y = sorted((na, nb), key=len)
    if len(x.split()) >= 3 and f' {x} ' in f' {y} ': s = max(s, 0.85)
    return s


def test_titles_same_number_and_same_verdict():
    r = random.Random(3580); some = list(TITLES)
    for t in TITLES[:20]:  # near misses around the threshold
        for _ in range(12):
            c = list(t or 'abc'); [c.__setitem__(r.randrange(len(c)), r.choice('aeioust ')) for _ in range(r.randrange(1, 5))]; some.append(''.join(c))
    n = 0
    for a, b in itertools.product(some, some):
        p = plain(a, b); assert A.title_similarity(a, b) == p; n += 0.8 <= p <= 0.9
        for least in (0.0, 0.6, 0.85, 1.0): assert A.titles_alike3580(a, b, least) == (p >= least), (a, b, least, p)
    assert n > 50  # enough pairs next to the threshold


def test_publishers(monkeypatch):
    f = E.publisher_clean755; monkeypatch.setattr(E, 'A', A); names = {}; monkeypatch.setattr(E, '_PUB_NAMES761', names)
    want = {'Del-Rey': ('Del-Rey', 'ok'), 'Tantor Audio': ('Tantor Audio', 'audio'), 'www.royalroad.com': ('www.royalroad.com', 'unknown'), '': ('', 'empty'), None: ('', 'empty'), 'New York : Little, Brown, 2006.': ('Little, Brown', 'ok')}
    for _ in range(2): assert {p: f(p) for p in want} == want
    names[E.pub_key761('Del-Rey')] = 'Del Rey'; assert f('Del-Rey') == ('Del Rey', 'ok')  # the library's spelling is asked anew each time
    names.clear(); assert f('Del-Rey') == ('Del-Rey', 'ok')
    assert E.edition_audio755({'publisher': {'name': 'Tantor Audio'}}) and not E.edition_audio755({'publisher': {'name': 'Orbit'}}) and not E.edition_audio755({'publisher': None})


def test_keys_and_groups():
    for _ in range(2):
        assert S.spell_key790('Ballantine Books®') == S.spell_key790('ballantine books') != '' and S.spell_key790(None) == ''
        assert MF.family1164('Orbit') == 'Hachette' and MF.family1164('Tor') == 'Macmillan' and MF.family1164(None) == MF.family1164('') == ''
