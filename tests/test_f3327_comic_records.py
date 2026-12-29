"""F3327: Hardcover's record of the comic / manga made from our novel is never ours. F3328: names Audible only calls 'Other' are no role names. F3329: a volume of several novels is not one of them."""
import json, os, sqlite3, sys, zlib
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import abs_ratings as A
import abs_series as S
import comic_records as CR
import ebook_meta as E


def rec(title, row=None, who=(), **k): return {'id': 9, 'slug': 's', 'title': title, 'contributions': [{'contribution': r, 'author': {'name': n}} for n, r in who], **({'cached_featured_series': {'series': {'name': row}, 'position': 1}} if row else {}), **k}


SLIME = 'That Time I Got Reincarnated as a Slime, Vol. 16'; KONO = "Konosuba: God's Blessing on This Wonderful World!, Vol. 3"
DRAWN = [('Natsume Akatsuki', 'Original Creator'), ('Kurone Mishima', 'Character Design'), ('Masahito Watari', 'Illustrator')]


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    for n in ('HC_CACHE', 'OVERRIDES', 'HC_CTX', 'HC_PREFETCH', 'SOURCE_STATE', 'HC_WRONG849'): monkeypatch.setattr(A, n, {})
    monkeypatch.setattr(CR, 'FIRST', {}); monkeypatch.setattr(A, 'CHANGES_FILE', '/nowhere'); monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'MANGA_LIBRARY_IDS', ['M']); monkeypatch.setattr(A, 'GRAPHIC_AUDIO_LIBRARY_IDS', ['G']); monkeypatch.setattr(A, 'DRY_RUN', False)


@pytest.mark.parametrize('b', [rec(SLIME, f'{SLIME[:39]} (Manga)'), rec('Magician: Apprentice Riftwar Saga #1', 'Magician: Apprentice (Comics)'), rec('Elric: The Dreaming City', 'Marvel Graphic Novel'), rec(KONO, None, DRAWN),
                               rec('Magician', book_category_id=4), rec('X', 'X (Graphic Novels)')])
def test_a_comic(b): assert '(F3327)' in CR.kind(b) and '(F3327)' in CR.kind(A.hc_result(b, 'x')) and CR.refuse(A, 'L_a', ['X'], b)


@pytest.mark.parametrize('b', [
    rec('The Moonstone', 'Marvel Classics Comics'), rec('Mort', 'Discworld', subtitle='The Graphic Novel'), rec('86', '86 (Light Novel)'), rec('Batman', 'Detective Comics'), rec('X', book_category_id=1), rec('X'),
    rec(KONO, None, [('Natsume Akatsuki', 'Author'), ('Kurone Mishima', 'Character Design'), ('Kurone Mishima', 'Illustrator')]),  # a light novel: its artist drew the characters
    rec(KONO, None, [('Natsume Akatsuki', 'Original Creator'), ('Kurone Mishima', 'Character Design'), ('Kurone Mishima', 'Illustrator')]), rec(KONO, None, DRAWN[:2]), rec(KONO, None, DRAWN[1:]),
    rec('The Hobbit', 'The Hobbit (Comics)', ratings_count=5000), rec('Watership Down', book_category_id=4, ratings_count=900)])
def test_no_comic(b): assert CR.kind(b) == ''


def test_marvels_row_of_comics_is_never_our_series():
    """'The Moonstone' (Hardcover 19196) stands there as Marvel Classics Comics #23: the link is right, the row is not."""
    assert A.RE_PUBLISHER_SERIES640.search('Marvel Classics Comics')
    assert E.missing_plan865({'E_a': ('The Moonstone', 'Marvel Classics Comics #23')}, [('E_a', 'The Moonstone', ['Wilkie Collins'], []), ('E_b', 'The Woman in White', ['Wilkie Collins'], [])]) == {}


def test_our_own_comics_and_libraries():
    b = rec('White Sand', 'White Sand (Comics)')
    for key, titles, genres in (('E_a', ['White Sand, Volume 1'], ['Fantasy']), ('E_a', ['Muirwood: The Lost Abbey', 'The Graphic Novel'], []), ('E_a', ['Demon in the Wood'], ['Graphic Novels']), ('M_a', ['X'], []), ('G_a', ['X'], []), ('E_a', ['X (Dramatized)'], ['Comics & Graphic Novels'])):
        assert CR.refuse(A, key, titles, b, genres) == '' and CR.kept(A, key, {'title': titles[0], 'subtitle': (titles + [None])[1], 'genres': genres}, {'cg': 'a comic'}) == ''
    assert CR.refuse(A, 'E_a', ['X'], b, ['Light Novel', 'Manga']) and CR.refuse(A, 'E_a', ['X'], b, ['Biographical Fiction'])  # a light novel with the word of its readers is no manga
    A.OVERRIDES['E_a'] = {'hardcover': 'https://hardcover.app/books/x'}; assert CR.refuse(A, 'E_a', ['X'], b) == '' and CR.kept(A, 'E_a', {'title': 'X'}, {'cg': 'a comic'}) == ''  # your link


def test_a_kept_link():
    m = {'title': 'Elric', 'genres': ['Fantasy']}; why = CR.kind(rec('Elric: The Dreaming City', 'Marvel Graphic Novel')); assert CR.kept(A, 'L_a', m, {'id': 9, 'cg': why}) == why and not CR.kept(A, 'L_a', m, {'id': 9, 'sp': ['marvel graphic novel', 2.0]})  # the row alone: its readers are not known
    assert not CR.kept(A, 'L_a', m, {'id': 9, 'sp': ['elric', 1.0]}) and not CR.kept(A, 'L_a', m, {'id': 9, 'cg': why, 'ro': 1})
    A.HC_CACHE.update({'L_a': {'id': 9, 'slug': 's'}, 'L_b': {'id': 8, 'slug': 't', 'cg': 'old'}, 'L_c': {'id': 7, 'cg': 'old'}})
    A.note849({9: rec(SLIME, 'Slime (Manga)'), 8: dict(rec('T'), id=8), 7: {'id': 7, 'title': 'no roles asked'}})
    assert '(F3327)' in A.HC_CACHE['L_a']['cg'] and 'cg' not in A.HC_CACHE['L_b'] and A.HC_CACHE['L_c']['cg'] == 'old' and A.HC_CACHE['L_a']['sp'][0] == 'slime'


def test_both_lookups_ask():
    b = rec(SLIME, 'That Time I Got Reincarnated as a Slime (Manga)'); em = {'title': SLIME, 'authors': [{'name': 'Fuse'}], 'language': 'English', 'genres': ['Light Novel'], 'series': []}
    assert '(F3327)' in E.bad849('E_a', em, A.hc_result(b, 'x')) and '(F3327)' not in str(E.bad849('E_a', em, A.hc_result(rec(SLIME, 'That Time I Got Reincarnated as a Slime (Light Novel)'), 'x')))
    A.HC_CTX.update(key='L_a', title=SLIME, own3327={'genres': ['Light Novel']}); assert '(F3327)' in str(A.hc_other849(b, [SLIME], []))


BOX = 'Acht Elric-Romane in einem Band. Mit Vorworten.'
def test_a_volume_of_several_novels():
    one = lambda t, **k: CR.refuse(A, 'L_a', ['Elric'], rec(t), (), k.get('text', BOX), k.get('kept', False))
    assert '(F3329)' in one('Elric of Melniboné') and '(F3329)' in one('Elric of Melniboné', text='<p>Die große Gesamtausgabe.</p>') and '(F3329)' in one('Stormbringer', text='Six novels in one volume!')
    assert not one('Elric') and not one('Elric: The Collected Saga') and not one('Elric 1-6') and not one('Elric of Melniboné', kept=True) and not CR.refuse(A, 'L_a', ['Elric'], rec('Elric of Melniboné', compilation=True), (), BOX)
    for t in ('Elric kämpft.', 'Also available as an omnibus.', 'Band 1 der Saga. Auch als Gesamtausgabe erhältlich.', 'Elric. ' * 60 + BOX, 'Zwei Bände in seinem Regal.'): assert not one('Elric of Melniboné', text=t), t
    assert CR.whole(['Leviathan: Omnibus'], '') and not CR.whole(['Leviathan Wakes'], None)


def test_names_audible_only_calls_other(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'ROLE_NAMES', {'Frank Schätzing', 'Real Translator', 'Both Ways', 'Hc Illustrator', 'Never Seen'})
    A.SOURCE_STATE.update({'L_a': {'aud': {'authors_raw': ['Frank Schätzing - Other', 'Both Ways - Other', 'Hc Illustrator - Other']}}, 'L_b': {'aud': {'authors_raw': ['Both Ways - translator', 'Real Translator - translator']}}, 'L_c': {}})
    if not any(S.RE_VAGUE3311.search(x) for x in ('Frank Schätzing - Other',)): pytest.fail('F3311 changed')
    with sqlite3.connect(tmp_path / 'hardcover_answers.sqlite') as c:
        c.execute('CREATE TABLE a (k TEXT, v BLOB)'); c.execute('INSERT INTO a VALUES (?, ?)', ('aut871:1', zlib.compress(json.dumps({'r': [['Hc Illustrator', 'Illustrator'], ['Frank Schätzing', 'Author']]}).encode())))
    assert CR.vague_only(A) == {'Frank Schätzing'}  # no proof = it stays


def test_in_the_image(): assert 'comic_records.py' in open(os.path.join(os.path.dirname(__file__), '..', 'Dockerfile')).read()


# ---- F3330, F3331
P = lambda hc, t, place=None, path=None, ser=(): bool(A.part1151({'title': hc, 'place': place or {}}, [t], ser, None, path, 'English'))
def test_the_volume_of_a_row_behind_our_title():
    h = 'La Belle Sauvage: The Book of Dust Volume One'; more = dict(path='/b/Philip Pullman/His Dark Materials/00 - La Belle Sauvage', ser=[('His Dark Materials', '0')])
    assert not P(h, 'La Belle Sauvage', {'hc:the book of dust': 1.0}, **more) and not P(h, 'La Belle Sauvage', ser=[('The Book of Dust', '1')])       # the record's own row, or ours, with that very number
    assert P(h, 'La Belle Sauvage', **more) and P(h, 'La Belle Sauvage', {'hc:the book of dust': 2.0}, **more) and P(h, 'La Belle Sauvage', {'hc:his dark materials': 1.0}, **more)
    for h, t, row, q in (('The Lord of the Rings: The Two Towers, Volume 2', 'The Lord of the Rings', 'the lord of the rings', 2), ("Konosuba: God's Blessing on This Wonderful World!, Vol. 3", 'Konosuba', "konosuba: god's blessing on this wonderful world!", 3),
                         ('Reborn to Master the Blade: From Hero-King to Extraordinary Squire Volume 8', 'Reborn to Master the Blade', 'reborn to master the blade: from hero-king to extraordinary squire', 8),
                         ('Scarlett, Part 2', 'Scarlett', 'gone with the wind', 2), ('Berserk: Deluxe Edition Volume 1', 'Berserk', 'berserk', 1), ('Words of Radiance: The Stormlight Archive, Part 2', 'Words of Radiance', 'the stormlight archive', 2), ('Scarlett Volume 2', 'Scarlett', 'scarlett', 2)):
        assert P(h, t) and P(h, t, {f'hc:{row}': float(q)}), h



def test_the_paragraphs_stay_when_a_rating_line_goes():
    """The text stood there as one block after every rating line that was taken off."""
    text = '<b>A pupil.</b><br /><br />To the forest.<br /><br />Yet Pug.'; block = '<br /><br />─── Ratings &amp; Infos ───<br />Hardcover (1):<br /><a href="https://hardcover.app/books/x" target="_blank">🏆</a> ⭐⭐⭐⭐ 4.0 / 5 - Rating<br />───────────────'
    assert A.build_description(A.RB.without(text + block), {}, {}, tidy=False) == text
    src = open(E.__file__, encoding='utf-8').read(); assert 'build_description(A.strip_rating_block(' not in src


# ---- F3332: what the wrong record brought goes, the rest stays
def _reset(monkeypatch, md, rec_, journal):
    out = {}; monkeypatch.setattr(E, 'full', lambda i: {'media': {'metadata': md, 'tags': []}}); monkeypatch.setattr(A, 'MANUAL_FIELDS', {}); monkeypatch.setattr(A, 'user_year666', lambda *a: False)
    monkeypatch.setattr(A, 'abs_update', lambda i, k, t, up, old, s, **k2: out.update(up) or True); jr = {}
    for f, src, old, new in journal: jr.setdefault(('L_a', f), []).append({'ts': '2026-12-01', 'run': 'r', 'field': f, 'source': src, 'old': old, 'new': new})
    E.reset849('L', {'id': 'a', 'media': {'metadata': dict(md)}}, dict({'slug': 'x', 'ts': '9'}, **rec_), jr, {}, {}); return out


def test_the_year_of_a_record_without_ratings(monkeypatch):
    md = {'title': 'Elric', 'publishedYear': '1981', 'description': 'Own text.', 'genres': ['Fantasy']}; j = [('publishedYear', 'audible_meta', None, '2023'), ('publishedYear', 'book_year', '2023', '1981')]
    assert _reset(monkeypatch, md, {'ys': ['1981']}, j) == {'publishedYear': '2023'}
    assert _reset(monkeypatch, md, {'ys': ['1995']}, j) == {} and _reset(monkeypatch, md, {}, j) == {}                                                       # no proof: it stays
    assert _reset(monkeypatch, md, {'ys': ['1981']}, [*j, ('publishedYear', 'year_wikidata', '1981', '1981')]) == {}                                          # another source says it, too
    line = 'x <a href="https://hardcover.app/books/other">'; assert _reset(monkeypatch, md, {'ys': ['1981']}, [*j, ('description', 'ratings', '', line)]) == {}  # it came with another record


def test_the_text_of_the_comic(monkeypatch):
    t = 'In the aftermath of the ascension his friends and allies are taken aback by his newfound power, but even more shocked at the return.'; d = A.fold849(A._plain_text(t))[:300]
    md = {'title': SLIME, 'description': t, 'genres': []}; got = _reset(monkeypatch, md, {'d': d}, [('description', 'ebook_hc725', '', t)]); assert got == {'description': ''}
    assert _reset(monkeypatch, md, {'d': d}, [('description', 'audible_meta', '', t)]) == {}  # brought by another source: its own
    A.HC_CACHE.update({'L_a': {'id': 9}}); A.note849({9: rec(SLIME, 'Slime (Manga)', description=t)}); assert A.HC_CACHE['L_a']['cd'] == t
    A.note849({9: rec(SLIME, 'Slime (Light Novel)', description=t)}); assert not {'cd', 'cg'} & set(A.HC_CACHE['L_a'])


def test_a_comic_whose_genre_we_took_off(monkeypatch, tmp_path):
    """'Deadworld: Volume 1' came with 'Comics & Graphic Novels'; ebook_fields733 took them off at its import: the record of the comic is ours all the same."""
    p = tmp_path / 'changes.jsonl'; monkeypatch.setattr(A, 'CHANGES_FILE', str(p)); monkeypatch.setattr(CR, 'FIRST', {})
    j = lambda k, old, new, **x: json.dumps(dict({'key': k, 'field': 'genres', 'old': old, 'new': new, 'source': 'ebook_fields733', 'dry_run': False}, **x))
    assert CR.brought(A, 'E_a') == []
    p.write_text('\n'.join([j('E_a', ['Horror', 'Comics & Graphic Novels'], ['Horror']), j('E_a', ['Horror'], ['Horror', 'Fantasy']), j('E_b', ['Fantasy'], ['Comics']), j('E_b', ['Comics'], ['Fantasy']), j('E_c', ['Light Novel', 'Manga'], ['Light Novel']), j('E_d', ['Comics'], [], dry_run=True), 'torn']), encoding='utf-8')
    b = rec('Deadworld', 'Deadworld (Comics)'); why = CR.kind(b); m = {'title': 'Deadworld: Volume 1', 'genres': ['Horror']}
    assert CR.refuse(A, 'E_a', ['Deadworld: Volume 1'], b, ['Horror']) == '' and CR.kept(A, 'E_a', m, {'cg': why}) == ''
    for k in ('E_b', 'E_c', 'E_d', 'E_none'): assert CR.refuse(A, k, ['X'], b, ['Horror']) == why and CR.kept(A, k, m, {'cg': why}) == why, k  # E_b: a comic genre that came later from us; E_c: a light novel
    with p.open('a', encoding='utf-8') as f: f.write('\n' + j('E_new', ['Comics'], []))
    assert CR.refuse(A, 'E_new', ['X'], b, ['Horror']) == ''  # imported later in the same process


def test_the_kept_answers_cannot_be_read(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'ROLE_NAMES', {'Frank Schätzing'}); A.SOURCE_STATE['L_a'] = {'aud': {'authors_raw': ['Frank Schätzing - Other']}}
    p = tmp_path / 'hardcover_answers.sqlite'; p.write_bytes(b'no data base at all' * 99); assert CR.vague_only(A) == set() and 'all names stay' in caplog.text
    p.write_bytes(b''); assert CR.vague_only(A) == set()  # no table


def test_a_well_read_novel_in_a_comics_row():
    A.HC_CACHE.update({'L_a': {'id': 9}}); A.note849({9: rec('The Hobbit', 'The Hobbit Graphic Novels', ratings_count=5000)}); e = A.HC_CACHE['L_a']
    assert 'cg' not in e and not CR.kept(A, 'L_a', {'title': 'The Hobbit', 'genres': ['Fantasy']}, e)
