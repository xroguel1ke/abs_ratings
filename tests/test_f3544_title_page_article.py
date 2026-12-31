"""F3544, F3545 (2026-12-31, measured on 300 imports): 'The' needs a second witness at the import - the file's own title page, and the cover, read before the rule asks."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import abs_ratings as A, ebook_meta as E, ebook_content as C, cover_text as CT, main_fields as MF
from test_f924_main_fields import AU, EB, lib as _lib
lib = _lib
art = lambda t, *pages: C.article3544({'start': [list(p) for p in pages]}, {'t': t})


@pytest.mark.parametrize('title,pages,want', [
    ('Seventh Realm Part 1: A LitRPG Fantasy series (The Ten Realms Book 8)', [['Ten Realms Book 7', 'The Seventh Realm', 'Michael Chatfield']], 'the'),
    ('Dangerous Gift', [['THE', 'DANGEROUS', 'GIFT']], 'the'), ('The Dangerous Gift', [['Dangerous Gift', 'Tui T. Sutherland']], ''), ('New Dawn', [['A New Dawn']], 'a'),
    ('Dangerous Gift', [['The Dangerous Gift'], ['Dangerous Gift']], None), ('Dangerous Gift', [['Contents', 'Prologue']], None), ('Dangerous Gift', [['The Dangerous Gift of Fire']], None),
    ('Dangerous Gift', [['The Dangerous Gift', 'x' * 2600]], None), ('It', [['The It']], None)])
def test_what_the_title_page_says(title, pages, want): assert art(title, *pages) == want


def shelf(lib, tmp_path, monkeypatch, ta=None, hc='The Seventh Realm, Part 1'):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); k = lib.add(EB, 'e', 'Seventh Realm Part 1', ['Michael Chatfield'], [('The Ten Realms', '8')]); A.HC_CACHE[k] = {'id': 7, 't': hc}
    json.dump({'e': {'t': 'Seventh Realm Part 1', 'a': ['Michael Chatfield']}}, open(tmp_path / E.OPF_FILE871, 'w')); json.dump({'books': {k: {'v': 'right', **({} if ta is None else {'ta': ta})}}}, open(tmp_path / 'ebook_content.json', 'w'))
    MF.run(A, E, lib.list(EB), lib.list(AU), False, {}); return lib.md(k)['title']


@pytest.mark.parametrize('ta,hc,want', [('the', 'The Seventh Realm, Part 1', 'The Seventh Realm Part 1'), (None, 'The Seventh Realm, Part 1', 'Seventh Realm Part 1'), ('', 'The Seventh Realm, Part 1', 'Seventh Realm Part 1'), ('the', 'Seventh Realm, Part 1', 'Seventh Realm Part 1')])
def test_hardcover_and_the_title_page(lib, tmp_path, monkeypatch, ta, hc, want): assert shelf(lib, tmp_path, monkeypatch, ta, hc) == want


def test_the_letters_are_read_once_and_judged_later(monkeypatch, tmp_path):
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(CT, '_S', {'d': None, 'works': {}, 'own': {}, 'new': 0, 'said': False, 'read': 0, 'gone': set(), 'seen': set()}); CT.begin(A, E)
    asked = []; monkeypatch.setattr(E, '_abs_cover763', lambda i: asked.append(i) or i.encode()); it = lambda i, p='/metadata/items/x/cover.jpg': {'id': i, 'media': {'coverPath': p, 'metadata': {}}}
    def letters(d, im=None): CT.store()['x'][CT.md5(d)] = {'x': [['THE SEVENTH REALM', 99, 1, 1, 1]], 't': 1}; return CT.store()['x'][CT.md5(d)]
    monkeypatch.setattr(CT, 'lettering', letters); monkeypatch.setattr(CT, 'able', lambda *a: True); rows = [('L', it('a')), ('L', it('b', None))]
    assert CT.letters3545(A, E, rows) == 1 and CT.letters3545(A, E, rows) == 0 and asked == ['a'] and CT.store()['i']['a'] == ['', CT.md5(b'a')]
    assert json.load(open(tmp_path / CT.STORE))['i']['a'][0] == ''  # look() still judges it
    monkeypatch.setattr(A, 'DRY_RUN', True); assert CT.letters3545(A, E, [('L', it('c'))]) == 0


def test_both_import_ways_read_the_covers_first():
    s = open(E.__file__).read(); assert s.index('CT.letters3545(') < s.index('try: MF.run(A, sys.modules[__name__]')
    s = open(MF.__file__).read(); i = s.index('def new_audio('); assert 0 < s.index('letters3545(', i) < s.index('run(A, E,', i)
