"""Process check (review 2026-12-06): no undefined name in the main modules (tools/namecheck.py, symtable based) - a typo'd or
removed global only fails at run time on the one code path that reaches it. Cross-module check (XCHECK) included."""
import os, sys
D = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(D, 'tools'))
import namecheck  # noqa: E402

FILES = ['abs_ratings.py', 'abs_series.py', 'abs_apply.py', 'abs_undo.py', 'embed_new.py', 'webui/core.py', 'webui/app.py', 'abs_verify.py',
         'chapter_check.py', 'chapter_audio.py', 'missing_series.py', 'source_state.py']
# false positives: substring of the reported line -> reason (none so far; add one only with a comment why the name exists at run time)
WHITELIST = {}


def test_no_undefined_names():
    cwd = os.getcwd(); os.chdir(D)  # xcheck resolves local modules relative to the repo root
    try: hits = namecheck.main(FILES, xc=True, root=D)
    finally: os.chdir(cwd)
    hits = [h for h in hits if not any(w in h for w in WHITELIST)]
    assert not hits, '\n'.join(hits)


def test_checker_finds_a_typo(tmp_path):
    p = tmp_path / 'm.py'
    p.write_text('import os\nX = 1\ndef f():\n    return X + Y + os.sep\n')
    hits = namecheck.check(str(p))
    assert len(hits) == 1 and "'Y'" in hits[0]
