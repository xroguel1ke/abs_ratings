"""F613: unreadable audio from the ABS scan (broken_audio.tsv) becomes a download order in review.json - the chain's existing repair path."""
import json, os, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()
import abs_ratings as A


def _write(p, d):
    with open(p, 'w', encoding='utf-8') as f: json.dump(d, f)


def _env(monkeypatch, tmp_path, tsv):
    monkeypatch.setattr(A, 'DRY_RUN', False)
    for n, f in (('REDOWNLOAD_FILE', 'redownload.json'), ('REVIEW_FILE', 'review_queue.json'), ('RESULTS_FILE', 'results.json'),
                 ('REVIEW_EXPORT_FILE', 'review.json'), ('BROKEN_AUDIO_FILE', 'broken_audio.tsv')):
        monkeypatch.setattr(A, n, str(tmp_path / f))
    _write(A.REDOWNLOAD_FILE, {'L_r': {'title': 'Ordered', 'kind': 'chapters', 'reason': 'parts', 'asin': 'B0R'}})
    _write(A.REVIEW_FILE, [{'key': 'L_u', 'title': 'User', 'kind': 'asin', 'candidate': 'B0X', 'reason': 'weak', 'status': 'open'}])
    _write(A.RESULTS_FILE, {'L_b': {'title': 'Broken', 'author': 'A', 'asin': 'B0B'}, 'L_u': {'title': 'User', 'asin': 'B0U'},
                            'L_r': {'title': 'Ordered', 'asin': 'B0R'}})
    (tmp_path / 'broken_audio.tsv').write_text(tsv, encoding='utf-8')
    A.export_review()
    return json.load(open(A.REVIEW_EXPORT_FILE, encoding='utf-8'))


def test_broken_audio_becomes_a_download_order(monkeypatch, tmp_path):
    out = _env(monkeypatch, tmp_path, '1\tL_b\t/mnt/user/data/media/books/a/B/01.m4b\n1\t-\t/x/no_key.mp3\nbad line\n')
    b = out['L_b']
    assert (b['fix'], b['kind'], b['asin'], b['item_id']) == ('download', 'incomplete', 'B0B', 'b')
    assert b['reason'] == 'unreadable audio: 01.m4b' and b['title'] == 'Broken'
    assert set(out) == {'L_b', 'L_u', 'L_r'}  # the line without a library key is skipped


def test_broken_audio_turns_a_user_entry_into_a_download_and_keeps_an_order(monkeypatch, tmp_path):
    out = _env(monkeypatch, tmp_path, '1\tL_u\t/p/u.mp3\n1\tL_r\t/p/r.m4b\n')
    assert (out['L_u']['fix'], out['L_u']['kind']) == ('download', 'incomplete')
    assert [e['kind'] for e in out['L_u']['review']] == ['asin', 'incomplete']
    assert (out['L_r']['kind'], out['L_r']['reason']) == ('chapters', 'parts')  # an existing order stays as it is
    assert any(e['reason'] == 'unreadable audio: r.m4b' for e in out['L_r']['review'])


def test_no_file_no_change(monkeypatch, tmp_path):
    out = _env(monkeypatch, tmp_path, '')
    assert set(out) == {'L_u', 'L_r'} and out['L_u']['fix'] == 'user'
