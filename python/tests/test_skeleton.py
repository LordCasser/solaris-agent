"""Skeleton smoke test: the package root must be importable."""


def test_package_importable() -> None:
    import solaris_agent

    assert solaris_agent is not None
