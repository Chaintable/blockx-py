"""Point removed names at their replacements.

Code and examples written for older blockx-py releases still circulate, and a bare "cannot
import name" leaves the reader -- or the AI assistant writing the code -- guessing. This table
turns that failure into one that names the current API. Nothing here brings an old name back: it
still fails, only with a better message. blockdb-py has the same mechanism in blockdb/_removed.py.
"""

import dis
import sys

DOCS = "https://docs.chaintable.com/reference/sdk/blockx-py"

_IMPORT_FROM = dis.opmap["IMPORT_FROM"]


class RemovedNameError(ImportError):
    """`from blockx import <removed name>`; the message names the replacement."""


class RemovedAttributeError(AttributeError):
    """`blockx.<removed name>`; the message names the replacement."""


REMOVED_NAMES = {
    "blockx": {
        "Function": "the saved Function's ID string, such as func_id='space.name'; inline code is no longer accepted",
        "SOURCE_ROW": "ROW",
        "Trigger": "a source dict in Pipeline(sources=[...])",
        "BlockTableCallConfig": "BlockCallConfig",
        "BlockBundleCallConfig": "BundleCallConfig",
        "BlockBundleCallConfigTemplate": "BundleCallConfigTemplate",
        "CallListCallConfig": "DirectCallConfig(func_id, args_list)",
        "InputsCallConfig": "DirectCallConfig(func_id, args_list)",
        # The old handlers took the block / bundle as their second argument; the new one's second
        # argument is debug, so renaming the class alone gives a task that previews and writes nothing.
        "BlockWriteHandler": "BlockTableWriteHandler(target=...) and pass the block to "
                             "BlockCallConfig(block_id=...); its second argument is now debug, so "
                             "BlockTableWriteHandler(table, block) would only preview",
        "BlockBundleWriteResultHandler": "BlockTableWriteHandler(target=...) and pass the bundle number to "
                                         "BundleCallConfig(bundle_id=...); its second argument is now debug, so "
                                         "BlockTableWriteHandler(table, number) would only preview",
        "BlockBundleWriteResultHandlerTemplate": "BlockTableWriteHandler(target=...)",
        "ReturnValueResultHandler": "ReturnValueHandler",
        "TableUpsertsResultHandler": "NormalTableWriteHandler",
    },
}


def _importing(frame):
    """Whether the frame is executing `from <module> import <name>`.

    `from m import x` only reports the AttributeError of a module __getattr__ as a generic
    "cannot import name", so the hint has to be an ImportError there. Everywhere else it must stay
    an AttributeError, or hasattr() and getattr(m, x, default) would raise instead of answering.
    """
    try:
        return frame.f_code.co_code[frame.f_lasti] == _IMPORT_FROM
    except Exception:  # any interpreter that does not expose this falls back to AttributeError
        return False


def module_getattr(module):
    """A PEP 562 module __getattr__ that explains the module's removed names."""
    names = REMOVED_NAMES[module]

    def __getattr__(name):
        hint = names.get(name)
        if hint is None:
            raise AttributeError(f"module {module!r} has no attribute {name!r}")
        message = f"{module}.{name} was removed; use {hint}. See {DOCS}"
        if _importing(sys._getframe(1)):
            raise RemovedNameError(message, name=name)
        raise RemovedAttributeError(message)

    return __getattr__
