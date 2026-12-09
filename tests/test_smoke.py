from importlib.metadata import version

import lakelog


def test_module_version_matches_installed_distribution() -> None:
    assert lakelog.__version__ == version("lakelog")
