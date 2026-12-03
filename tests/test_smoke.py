"""Smoke test: the gdis package can be imported."""


def test_import_gdis() -> None:
    import gdis

    assert gdis.__name__ == "gdis"
