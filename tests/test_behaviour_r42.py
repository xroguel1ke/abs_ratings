"""Round 42: F482 late-answer check compares descriptions normalized; F483 case-only series merge written in 2 steps; F484 apply waits for ABS scans"""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A
D = os.path.join(os.path.dirname(__file__), '..')
def test_desc_normalized_equal():
    assert A.normalize_desc('<p>A &amp; B<br />C</p>') == A.normalize_desc('<p>A & B<br>C</p>')
    assert "normalize_desc(md_.get(f_)) == normalize_desc(v_)" in open(os.path.join(D, 'abs_ratings.py'), encoding='utf-8').read()
def test_apply_series_two_steps_and_scan_wait():
    s = open(os.path.join(D, 'abs_apply.py'), encoding='utf-8').read()
    assert "if f == 'series' and f in updates and a.apply:" in s
    assert "if a.apply: A.wait_for_abs_scan('the apply')" in s and "if a.apply: A.scan_gate()" in s
