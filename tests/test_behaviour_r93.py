"""F557 (user 2026-12-06): own series labels inside a title - ': <series name> <own number>' without a label word, a label naming a
PART of the series name (also in the middle after the franchise prefix), and a short series-name + number prefix ('Prydain 03 - ')."""
import os, sys, tempfile
os.environ.setdefault('CONFIG_DIR', tempfile.mkdtemp())
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import abs_ratings as A

S = lambda n, q: [{'name': n, 'sequence': q}]
SW2, SW3 = S('Star Wars - The Thrawn Trilogy - Legends', '2'), S('Star Wars - The Thrawn Trilogy - Legends', '3')


def test_bare_number_label_tail():
    # 'A Time of Blood' (no_ratings_yet path: the last title step runs there too) and its library sibling
    t = 'A Time of Blood: Of Blood and Bone 2'
    assert A.title_series_tail(t, S('Of Blood and Bone', '2'), t) == 'A Time of Blood'
    assert A.title_series_tail('A Time of Dread: Of Blood and Bone 1', S('Of Blood and Bone', '1'), None) == 'A Time of Dread'
    assert A.title_series_tail("Pandora's Star: Commonwealth Saga 1", S('Commonwealth Saga', '1'), "Pandora's Star") == "Pandora's Star"
    # the folder form with ' - '
    assert A.title_series_tail('A Time of Blood - Of Blood and Bone 2', S('Of Blood and Bone', '2')) == 'A Time of Blood'


def test_bare_number_label_needs_own_number_and_separator():
    assert A.title_series_tail('A Time of Blood: Of Blood and Bone 3', S('Of Blood and Bone', '2')) is None  # another number
    assert A.title_series_tail('A Time of Blood, Of Blood and Bone 2', S('Of Blood and Bone', '2')) is None  # ', ' needs a label word
    assert A.title_series_tail('Of Blood and Bone 2', S('Of Blood and Bone', '2')) is None  # only the label
    assert A.title_series_tail('Matabar: Matabar 2', S('Matabar', '2')) is None  # only the series name would be left


def test_short_series_name_prefix():
    aud = 'The Prydain Chronicles Book Three: The Castle of Llyr'
    ser = S('The Prydain Chronicles', '3')
    assert A.title_series_tail('Prydain 03 - The Castle of Llyr', ser, aud) == 'The Castle of Llyr'
    assert A.title_series_tail(aud, ser, aud) == 'The Castle of Llyr'  # Audible's word-number prefix (new-book chain result)
    assert A.title_series_tail('Prydain 04 - The Castle of Llyr', ser, aud) is None  # another number
    assert A.title_series_tail('Prydain 03 - The Castle of Llyr', ser, 'Taran Wanderer') is None  # Audible names another title
    assert A.title_series_tail('Prydain 03 - The Castle of Llyr', ser, None) is None  # never without Audible
    assert A.title_series_tail('Chronicles 03 - The Castle of Llyr', ser, aud) is None  # a generic word is no name part
    # the FULL series name in front stays (F460 / F466 decide such prefixes)
    assert A.title_series_tail('Mark of the Crijik 4: The Burning Lake', S('Mark of the Crijik', '4'), 'The Burning Lake') is None


def test_part_name_label_tail_and_middle():
    t3 = 'Star Wars: Dark Force Rising: The Thrawn Trilogy, Book 2'
    assert A.title_series_tail(t3, SW2, t3) == 'Star Wars: Dark Force Rising'
    t4 = 'Star Wars: The Thrawn Trilogy, Book 3: The Last Command'
    assert A.title_series_tail(t4, SW3, t4) == 'Star Wars: The Last Command'
    assert A.title_series_tail(t4, SW2, t4) is None  # another number
    assert A.title_series_tail('Star Wars: The Thrawn Trilogy, Book 3: A Dark Command', SW3) == 'Star Wars: A Dark Command'  # 'A ...' is a title
    assert A.title_series_tail('Star Wars: Heir to the Empire', S('Star Wars - The Thrawn Trilogy - Legends', '1')) is None
    assert A.title_series_tail('Heir: Legends, Book 1', S('Star Wars - The Thrawn Trilogy - Legends', '1')) is None  # generic part
    # the head is no part of the label's series: nothing is cut
    assert A.title_series_tail('Star Wars: Thrawn Ascendancy, Book 1: Chaos Rising', S('Thrawn Ascendancy', '1')) is None


def test_protected_titles():
    K = "Konosuba: God's Blessing on This Wonderful World!"
    keep = [('The Remaining: Trust', S('The Remaining', '7'), 'The Remaining: Trust'),
            ('Dungeon Tour Guide 2', S('Dungeon Tour Guide', '2'), 'Dungeon Tour Guide 2'),
            ('Matabar 2', S('Matabar', '2'), 'Matabar 2'),
            ('Children of Time, Book 1: Children of Time', S('Children of Time', '1'), 'Children of Time'),
            ('Children of Time', S('Children of Time', '1'), 'Children of Time'),
            (f"{K}, Vol. 12", S(K, '12'), f"{K}, Vol. 12"),
            ('The Dark Tower I - The Gunslinger', S('The Dark Tower', '1'), 'Dark Tower I'),
            ('Book of the Dead 2: Sacrifice', S('Book of the Dead', '2'), 'Book of the Dead 2: Sacrifice'),
            ('Space Team: The Time Titan of Tomorrow', S('Space Team', '8'), 'Space Team: The Time Titan of Tomorrow')]
    # middle label + format label rest (test_audit_l28): kept
    keep.append(('Neon Genesis Evangelion: ANIMA, Vol. 2: Light Novel', S('Neon Genesis Evangelion: ANIMA', '2'), None))
    keep.append(('Star Wars: The Thrawn Trilogy, Book 3: A LitRPG Adventure', SW3, None))
    for t, s, a in keep:
        assert A.title_series_tail(t, s, a) is None, t
    # F466 / F460 helpers unchanged: the new-book chain still strips / keeps the same prefixes
    assert A.series_prefix_title('Book of the Dead 2: Sacrifice', 'Sacrifice', S('Book of the Dead', '2')) == 'Sacrifice'
    assert A.label_title_keeps('The Dark Tower I - The Gunslinger', 'Dark Tower I', 'The Gunslinger', S('The Dark Tower', '1')) == 'The Dark Tower I: The Gunslinger'
    assert A.audible_title_label_cut('A Time of Blood: Of Blood and Bone 2', S('Of Blood and Bone', '2'), 'A Time of Blood: Of Blood and Bone 2') \
        == 'A Time of Blood: Of Blood and Bone 2'  # the chain keeps it, the last title step cuts it (test above)
