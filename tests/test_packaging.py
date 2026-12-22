from importlib.metadata import metadata

import pytest
from packaging.version import InvalidVersion, Version


def test_no_extra_is_named_like_a_version():
    # pip 24.2 to 25.3 reads such a name ("v2") as a version when it evaluates the
    # `extra == '...'` markers, then fails on the next extra that is not one (issue 35)
    extras = metadata("dbt-hodor").get_all("Provides-Extra")
    assert extras
    for extra in extras:
        with pytest.raises(InvalidVersion):
            Version(extra)
