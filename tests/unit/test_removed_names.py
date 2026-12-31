"""_removed: old names fail with a message naming the replacement, without changing live names."""
import pytest

import blockx
from blockx._removed import DOCS, REMOVED_NAMES, RemovedAttributeError, RemovedNameError

OLD_NAMES = sorted(REMOVED_NAMES["blockx"])


@pytest.mark.parametrize("name", OLD_NAMES)
def test_from_import_names_the_replacement(name):
    with pytest.raises(RemovedNameError) as exc:
        exec(f"from blockx import {name}", {})
    assert isinstance(exc.value, ImportError)
    assert f"blockx.{name} was removed; use {REMOVED_NAMES['blockx'][name]}" in str(exc.value)
    assert DOCS in str(exc.value)


def test_from_import_inside_a_function_and_with_other_names():
    def old_code():
        from blockx import Pipeline, SOURCE_ROW  # noqa: F401

    with pytest.raises(RemovedNameError, match="use ROW"):
        old_code()


def test_attribute_access_names_the_replacement():
    with pytest.raises(RemovedAttributeError, match=r"blockx\.Function was removed; use the saved Function's ID"):
        blockx.Function


@pytest.mark.parametrize("name", OLD_NAMES)
def test_probing_an_old_name_still_answers(name):
    # Compatibility shims call hasattr/getattr with a default; those must not start raising.
    assert not hasattr(blockx, name)
    assert getattr(blockx, name, None) is None


def test_unknown_names_fail_as_before():
    with pytest.raises(ImportError, match="cannot import name 'NoSuchThing'") as exc:
        exec("from blockx import NoSuchThing", {})
    assert not isinstance(exc.value, RemovedNameError)
    with pytest.raises(AttributeError) as exc:
        blockx.NoSuchThing
    assert not isinstance(exc.value, RemovedAttributeError)


@pytest.mark.parametrize("name", OLD_NAMES)
def test_old_names_are_really_gone(name):
    assert name not in vars(blockx)
    assert name not in blockx.__all__


def test_handler_hints_move_the_block_and_bundle():
    # BlockTableWriteHandler's second positional argument is debug: a rename-only migration of
    # BlockBundleWriteResultHandler("t", 123) would turn on preview and write nothing.
    for name, config in (("BlockWriteHandler", "BlockCallConfig(block_id=...)"),
                         ("BlockBundleWriteResultHandler", "BundleCallConfig(bundle_id=...)")):
        with pytest.raises(RemovedAttributeError) as exc:
            getattr(blockx, name)
        message = str(exc.value)
        assert "BlockTableWriteHandler(target=...)" in message and config in message
        assert "second argument is now debug" in message


def test_live_names_are_untouched():
    from blockx import ROW, Pipeline, Router  # noqa: F401

    assert blockx.ROW is ROW
