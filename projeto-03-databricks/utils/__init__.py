"""
utils/__init__.py
~~~~~~~~~~~~~~~~~
Expõe as funções principais dos submódulos para imports diretos.
"""

from utils.quality import (
    assert_no_nulls,
    assert_unique,
    assert_range,
    assert_allowed_values,
    deduplicate,
    quality_report,
)

from utils.taxonomy import (
    apply_rename,
    apply_casts,
    apply_taxonomy,
    RENAME_MAP,
    CAST_MAP,
)

from utils.catalog import (
    register_table_metadata,
    register_all_silver,
    register_gold,
)

__all__ = [
    "assert_no_nulls", "assert_unique", "assert_range",
    "assert_allowed_values", "deduplicate", "quality_report",
    "apply_rename", "apply_casts", "apply_taxonomy",
    "RENAME_MAP", "CAST_MAP",
    "register_table_metadata", "register_all_silver", "register_gold",
]
