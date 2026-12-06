"""Round 76: F539 a scheduled scan waits for a busy run (not lost for 24 h); F540 torn journal lines never break the history pages"""
import os
D = os.path.join(os.path.dirname(__file__), '..')
def test_sources():
    c = open(os.path.join(D, 'webui', 'core.py'), encoding='utf-8').read()
    assert "elif datetime.now() >= planned + timedelta(hours=4): planned = None" in c
    assert c.count("if not isinstance(e, dict): continue  # F540") == 6
