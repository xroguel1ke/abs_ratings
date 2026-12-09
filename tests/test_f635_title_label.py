"""F635 (import 2026-12-09): 'Zone War: Zone War Series, Book 1' -> Audible 'Zone War' (subtitle 'Zone War Series, Book 1').
The number sits only in a glued series label; the volume's own name is the series name - Audible's title is taken."""
import abs_ratings as A


def test_glued_series_label_is_no_volume_number():
    assert A.title_drops_volume('Zone War: Zone War Series, Book 1', 'Zone War', [{'name': 'Zone War', 'sequence': '1'}]) is False


def test_real_volume_number_still_kept():
    assert A.title_drops_volume('Hell Mode - Volume 1', 'Hell Mode', [{'name': 'Hell Mode', 'sequence': '1'}]) is True
    assert A.title_drops_volume('Mushoku Tensei - Jobless Reincarnation, Vol. 20', 'Mushoku Tensei',
                                [{'name': 'Mushoku Tensei: Jobless Reincarnation', 'sequence': '20'}]) is True


def test_number_only_in_label():
    assert A.number_only_in_label('Zone War: Zone War Series, Book 1', 'Zone War', [{'name': 'Zone War', 'sequence': '1'}])
    assert not A.number_only_in_label('Mushoku Tensei: Jobless Reincarnation, Vol. 5', 'Mushoku Tensei',
                                      [{'name': 'Mushoku Tensei: Jobless Reincarnation', 'sequence': '5'}])
    assert not A.number_only_in_label('Hell Mode - Volume 1', 'Hell Mode', [{'name': 'Hell Mode', 'sequence': '1'}])
