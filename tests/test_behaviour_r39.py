"""Round 39: F478 a book with chapters now closes its 'no chapters' entry (chain download order); F479 'few pauses' cut only for files not replaced"""
import os, json, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
import chapter_check as CC


def test_chapters_present_closes_no_chapters_entry():
    d = tempfile.mkdtemp(); f = os.path.join(d, 'rq.json')
    json.dump([{'key': 'L_1', 'kind': 'chapters', 'candidate': 'no chapters', 'status': 'open'},
               {'key': 'L_1', 'kind': 'chapters', 'candidate': 'replaced_file', 'status': 'open'}], open(f, 'w'))
    old = (A.REVIEW_FILE, A.DRY_RUN)
    try:
        A.REVIEW_FILE, A.DRY_RUN = f, False
        CC.chapters_present('L_1', 12)
        st = {x['candidate']: x['status'] for x in json.load(open(f))}
        assert st == {'no chapters': 'obsolete', 'replaced_file': 'open'}, st
    finally:
        A.REVIEW_FILE, A.DRY_RUN = old


def test_few_pauses_not_for_replaced_in_source():
    src = open(CC.__file__, encoding='utf-8').read()
    assert "('few pauses' in why and key not in replaced)" in src
