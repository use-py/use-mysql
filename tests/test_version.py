import importlib.metadata

import use_mysql


def test_version_matches_installed_metadata():
    assert use_mysql.__version__ == importlib.metadata.version("use-mysql")
