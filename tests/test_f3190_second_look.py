"""F3190 / F3191: a new rule reaches the books that were decided before it. Made-up books."""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import abs_ratings as A, ebook_meta as E, chapter_audio as CA
from test_f3136_finer_chapters import OWN, AUD


class R:
    status_code = 200; content = b'x'; headers = {}


def test_a_waiting_cover_is_looked_at_with_the_new_rules(monkeypatch):
    now = int(time.time()); it = lambda i: ('L', {'id': i, 'media': {'coverPath': f'/metadata/items/{i}/cover.jpg', 'tags': []}}); st = {'a': {'cv': [now, 1], 'cp': 2}, 'b': {'cv': [now, 1], 'cp': E.CP3190}}; asked = []
    monkeypatch.setattr(E, 'A', A); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': staticmethod(lambda u, **k: asked.append(u) or R())})); monkeypatch.setattr(E, 'shown_cover857', lambda m: True); monkeypatch.setattr(E, 'cover_bad750', lambda d: 'calibre placeholder')
    assert E.again1030([it('a'), it('b')], st) == 1 and len(asked) == 1 and st['a'] == {'cv': [0, 1], 'cp': E.CP3190} and st['b']['cv'] == [now, 1] and E.cover_due765(st['a'])
    st['a']['cv'] = [now, 2]; assert E.again1030([it('a'), it('b')], st) == 0 and st['a']['cv'] == [now, 2]  # once per rule number


def journal(path, *rows):
    with open(path / 'changes.jsonl', 'w', encoding='utf-8') as fh:
        for k, src, old, new, dry in rows: fh.write(json.dumps({'run': 'r', 'ts': 't', 'item': k[2:], 'key': k, 'field': 'chapters', 'old': old, 'new': new, 'source': src, 'dry_run': dry}) + '\n')
        fh.write('{"field": "chapters", torn\n')


def test_finer_chapters_wait_for_no_list(tmp_path):
    a = 'audible_chapters'; f = lambda l=None: CA.finer_due3191(str(tmp_path), l); assert f() == []
    journal(tmp_path, ('L_a', a, OWN, AUD, False), ('L_b', a, AUD, OWN, False), ('L_c', a, OWN, AUD, False), ('L_c', 'chapters_finer3136', AUD, OWN, False), ('L_d', 'audible_chapters_audio', OWN, AUD, False), ('L_e', a, OWN, AUD, True), ('L_f', 'manual', OWN, AUD, False), ('L_u', a, OWN, AUD, False))
    (tmp_path / 'undone.jsonl').write_text(json.dumps({'id': 'r|u|chapters|t'}) + '\n')
    assert f({'L_d': 1}) == ['L_d'] and f() == ['L_a', 'L_d'] and f() == ['L_a', 'L_d'] and f() == ['L_a'] and f() == []  # three times each, what the check refuses does not come for ever


def test_the_eleventh_comes_the_next_night(tmp_path):
    journal(tmp_path, *((f'L_{i:02}', 'audible_chapters', OWN, AUD, False) for i in range(11))); f = lambda: CA.finer_due3191(str(tmp_path))
    one, two = f(), f(); assert len(one) == 10 and two[0] == 'L_10' and len(two) == 10


def test_the_nightly_check_takes_them(tmp_path, monkeypatch):
    import webui.core as C
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cache' / 'chapter_files.json')); os.makedirs(tmp_path / 'cache')
    journal(tmp_path, ('L_a', 'audible_chapters', OWN, AUD, False)); C._save_json(str(tmp_path / 'cache' / 'audible_chapters.json'), {'X1': {'ts': time.time(), 'aud': [[[0, 1, 'x']], 0, 0]}})
    assert C.chapter_auto_keys({'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}, listing={'L': [{'id': 'a', 'media': {'size': 1, 'duration': 5, 'metadata': {'asin': 'X1'}}}]}) == ['L_a']
