"""F3602 (pkg358a2, 'Robot Dreams'): ABS names a cover whose file is gone. It answers 404: nothing to back up, the new picture is set. Every other answer still stops the replacement."""
import os, types
import pytest, requests
import abs_ratings as A

R = lambda code, body=b'', kind='text/plain; charset=utf-8': types.SimpleNamespace(status_code=code, content=body, text='', headers={'Content-Type': kind})


@pytest.fixture
def world(monkeypatch, tmp_path):
    w = types.SimpleNamespace(posts=[], lines=[], answer=None)
    def get(url, **k):
        if isinstance(w.answer, Exception): raise w.answer
        return w.answer
    monkeypatch.setattr(A, 'SCRIPT_DIR', str(tmp_path)); monkeypatch.setattr(A, 'DRY_RUN', False); monkeypatch.setattr(A, 'brake922', lambda *a, **k: False); monkeypatch.setattr(A, 'left_out3018', lambda *a, **k: False)
    monkeypatch.setattr(A, 'cover_cut2277', lambda *a, **k: False); monkeypatch.setattr(A, 'journal_change', lambda *a, **k: w.lines.append(a)); monkeypatch.setattr(A, 'COVERS_SET', set())
    for n in ('begin', 'failed'): monkeypatch.setattr(A.HC2620, n, lambda *a: None)
    monkeypatch.setattr(A.HC2620, 'refuses', lambda *a: False)
    monkeypatch.setattr(A.abs_session, 'get', get); monkeypatch.setattr(A.abs_session, 'post', lambda url, **k: w.posts.append(k.get('json')) or R(200)); w.dir = tmp_path / 'cover_backup'
    return w


def put(): return A.abs_set_cover('i1', 'L_i1', 'Robot Dreams', 'http://x/a.jpg', 'audible_cover_verified', replace=True)


def test_a_lost_file_is_replaced(world):
    world.answer = R(404, b'Not Found'); assert put() is True and world.posts == [{'url': 'http://x/a.jpg'}] and not world.dir.exists()
    assert world.lines[0][3:6] == ('cover', None, 'http://x/a.jpg')   # no backup named: undo removes the picture


@pytest.mark.parametrize('answer', [R(500), R(403), R(502, b'<html>'), R(200, b''), R(404, b'<html>', 'text/html'), requests.exceptions.ReadTimeout('x')])
def test_any_other_answer_stops(world, answer):
    world.answer = answer; assert put() is False and not world.posts and not world.lines


def test_a_picture_is_backed_up_as_before(world):
    world.answer = R(200, b'\xff\xd8\xff' + b'x' * 50, 'image/jpeg'); assert put() is True; old = world.lines[0][4]
    assert os.path.dirname(old) == str(world.dir) and open(old, 'rb').read() == world.answer.content


def test_graphic_audio_goes_the_same_way(world, monkeypatch):
    import ebook_meta as E, graphic_audio as G
    world.answer = R(404, b'Not Found'); monkeypatch.setattr(G, 'cover_of', lambda hit: 'http://x/a.jpg'); monkeypatch.setattr(A, 'cover_undone', lambda k: False); monkeypatch.setattr(A.HC2620, 'chosen', lambda *a: False)
    e = {'cr': {'n': 1}}; it = {'media': {'coverPath': '/metadata/items/i1/cover.jpg', 'metadata': {}}}
    assert G.put_cover(A, E, 'i1', 'L_i1', {'title': 'T'}, it, {'aud': [], 'pages': []}, e, set()) == 'no cover' and e['cover'] == 'http://x/a.jpg' and 'cr' not in e and world.posts
