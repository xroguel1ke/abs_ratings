"""F109 (code loop 2026-11-30): a broken log offset ('?offset=abc') gave HTTP 500.
Run: python -m pytest tests/test_webui_offset.py"""
import os, sys, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
os.environ['CONFIG_DIR'] = tempfile.mkdtemp()  # the web UI creates its config folder at import time (CI: /config is not writable)
sys.path.insert(0, ROOT)
from webui import app as W  # noqa: E402


def test_log_offset_garbage_is_no_server_error():
    with W.app.test_request_context('/x?offset=abc'): assert W._offset() == 0
    with W.app.test_request_context('/x?offset=-7'): assert W._offset() == 0
    with W.app.test_request_context('/x?offset=120'): assert W._offset() == 120
