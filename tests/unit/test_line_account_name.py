"""Line create without account_name must not 500 (2026-12-17)."""
from budget_calc import default_account_name


def test_sibling_name_wins():
    assert default_account_name(1100, "Development Labor (Doc)") == "Development Labor (Doc)"


def test_exact_coa_code():
    assert default_account_name(1100) == "Development Labor"
    assert default_account_name("2600") == "Camera Equipment"


def test_sub_account_falls_to_section():
    assert default_account_name(2615) == "Camera Equipment"


def test_blank_sibling_ignored():
    assert default_account_name(1100, "   ") == "Development Labor"


def test_bad_or_low_code():
    assert default_account_name(None) == "Uncategorized"
    assert default_account_name(50) == "50"
