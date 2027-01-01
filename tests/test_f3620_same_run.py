"""F3620: the books whose better list the sweep finds are written in the same chapter check, by day, without reading audio."""
import json, os
import pytest
import abs_ratings as A, chapter_audio as CA, chapter_check as CC, chapter_verdict as V


@pytest.mark.parametrize('lock', [False, True])
def test_the_first_check_after_the_update_writes_them(monkeypatch, tmp_path, lock):
    (tmp_path / 'cache').mkdir(); monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path))
    for mod, name in ((CC, 'FILES_FILE'), (CC, 'AUD_CACHE_FILE'), (CC, 'EMBEDDED_FILE'), (A, 'REVIEW_FILE'), (A, 'REDOWNLOAD_FILE'), (A, 'RESULTS_FILE'), (A, 'LAST_WRITTEN_FILE'), (A, 'CHAPTER_REFINE_FILE')): monkeypatch.setattr(mod, name, str(tmp_path / 'cache' / (name.lower() + '.json')))
    monkeypatch.setattr(CC, 'AUD_CACHE_FILE', str(tmp_path / 'cache' / 'audible_chapters.json')); t, at = 0.0, []
    for i in range(20): at.append(t); t += 1100.0 + 97 * ((i * 7) % 11)
    chs = [{'id': i, 'start': s, 'end': e, 'title': f'The {w}'} for i, (s, e, w) in enumerate(zip(at, [*at[1:], t], 'abcdefghijklmnopqrst'))]; aud = ([(c['start'], c['end'] - c['start'], c['title']) for c in chs], None, None)
    sil = sorted([(s + 12 - 2.5, s + 12) for s in at[1:]] + [(x, x + 1.1) for x in range(60, int(t), 311)])   # every pause 12 s behind the mark
    book = {'id': 'b', 'path': '/d/A/B', 'libraryId': 'L', 'tags': [], 'media': {'tags': ['lock_chapters'] if lock else [], 'size': 9, 'duration': t, 'chapters': chs, 'audioFiles': [], 'metadata': {'title': 'Same Book', 'asin': 'B0TEST'}}, 'updatedAt': 5}
    for n, v in (('DRY_RUN', False), ('ABS_URL', 'http://abs.invalid'), ('API_TOKEN', 'x'), ('LIBRARY_IDS', ['L']), ('MANUAL_FIELDS', {}), ('CH_WRITTEN1251', set())): monkeypatch.setattr(A, n, v)
    starts, sent = [], []; monkeypatch.setattr(A, 'setup_logging', lambda: starts.append(1)); monkeypatch.setattr(A, 'export_review', lambda: None); monkeypatch.setattr(A, 'journal_last', lambda *a: {'source': 'chapter_check', 'new': sent[-1][1]} if sent else None)
    R = type('R', (), {'json': lambda s: {'results': [{'id': 'b', 'updatedAt': 5, 'media': {'metadata': {}}}]}}); monkeypatch.setattr(A, 'abs_session', type('S', (), {'get': lambda s, u, **k: R()})())
    monkeypatch.setattr(CC, 'load_full_items', lambda s, u, items: [(it, book, None) for it in items]); monkeypatch.setattr(A, 'audible_chapters', lambda *a: aud); monkeypatch.setattr(A, 'redownload_flag', lambda *a, **k: pytest.fail('an order'))
    def put(iid, key, title, new, old, src): sent.append((src, new)); book['media']['chapters'] = new; return True
    monkeypatch.setattr(A, 'abs_set_chapters', put); monkeypatch.setattr(CA, 'available', lambda: True); monkeypatch.setattr(CA, 'cache_only', lambda *a: True); monkeypatch.setattr(CA, 'file_silences', lambda *a: pytest.fail('audio read'))
    monkeypatch.setattr(CA, 'known3614', lambda *a: list(sil)); monkeypatch.setattr(CA, 'book_silences', lambda *a: list(sil)); monkeypatch.setenv('CHAPTER_RECHECK', ''); monkeypatch.delenv('ONLY_ITEMS', raising=False)
    json.dump({}, open(CC.AUD_CACHE_FILE, 'w')); monkeypatch.setattr(__import__('text_chapters'), 'hand_set', lambda *a: False)
    assert CC.main() == 0 and starts == [1] and 'ONLY_ITEMS' not in os.environ and not CC.SECOND3620
    if lock: assert not sent; return
    assert len(sent) == 1 and CA.on_pause_share(sent[0][1], sil) >= 0.95, sent
    assert V.load(A)['L_b']['v'] in ('proven', 'computed') and CC.main() == 0 and len(sent) == 1   # and never again


def test_the_first_look_comes_even_when_nothing_else_is_due(monkeypatch, tmp_path):
    import webui.core as C
    monkeypatch.setattr(C, 'CONFIG_DIR', str(tmp_path)); (tmp_path / 'cache').mkdir(); monkeypatch.setattr(C, 'CHAPTER_FILES', str(tmp_path / 'cache' / 'chapter_files.json')); (tmp_path / 'cache' / 'chapter_marks3391.json').write_text('{"L_a": "9|50"}'); C._save_json(C.CHAPTER_FILES, {'L_a': '9|50'}); import time; C._save_json(str(tmp_path / 'cache' / 'audible_chapters.json'), {'B1': {'ts': time.time(), 'aud': [[[0, 50, 'x']], None, None]}})
    listing = {'L': [{'id': 'a', 'media': {'size': 9, 'duration': 50, 'numChapters': 5, 'numTracks': 1, 'metadata': {'title': 'a', 'asin': 'B1'}}}]}; s = {'MATCH_CHAPTERS': True, 'LIBRARY_IDS': 'L'}
    real = C.chapter_auto_keys; monkeypatch.setattr(C, 'chapter_auto_keys', lambda s_: real(s_, listing=listing)); assert real(s, listing=listing) == [] and C.scheduled_after(s)[0][1]['only_items'] == ['L_a']
    (tmp_path / 'chapter_verdicts3614.json').write_text('{}'); assert C.scheduled_after(s) is None
