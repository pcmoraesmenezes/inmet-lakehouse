from core.incremental import pending_years

MANIFEST = {2023: {"sha256": "a"}, 2024: {"sha256": "b"}}


def test_year_with_the_same_zip_is_not_reloaded():
    assert pending_years(MANIFEST, {2023: "a", 2024: "b"}) == []


def test_republished_or_never_approved_zip_is_reloaded():
    assert pending_years(MANIFEST, {2023: "outro"}) == [2023, 2024]


def test_forced_year_is_reloaded_without_change():
    assert pending_years(MANIFEST, {2023: "a", 2024: "b"}, forced=(2024,)) == [2024]
