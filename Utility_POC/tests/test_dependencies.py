import sys
from pathlib import Path

import pytest

NOTEBOOK_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "Raw_Files"
)

sys.path.insert(0, str(NOTEBOOK_DIR))

from NB_Import_ETLControl import (
    ConfigValidationError,
    resolve_dependency_ids,
    validate_and_expand,
)

# Reuse the fixture from our metadata tests
from test_metadata import sample_metadata


# ============================================================
# Test 1: Task without dependencies
# ============================================================

def test_no_dependencies():

    records = [
        {
            "ConfigKey": "BRONZE|GIS|REGION",
            "DependencyConfigKeys": ""
        }
    ]

    assigned_ids = {
        "BRONZE|GIS|REGION": 1
    }

    result = resolve_dependency_ids(
        records, assigned_ids
    )

    assert result["BRONZE|GIS|REGION"] == ""


# ============================================================
# Test 2: Single dependency
# ============================================================

def test_single_dependency():

    records = [
        {
            "ConfigKey": "SILVER|GIS|REGION",
            "DependencyConfigKeys": "BRONZE|GIS|REGION"
        }
    ]

    assigned_ids = {
        "BRONZE|GIS|REGION": 1,
        "SILVER|GIS|REGION": 27
    }

    result = resolve_dependency_ids(
        records, assigned_ids
    )

    assert result["SILVER|GIS|REGION"] == "1"


# ============================================================
# Test 3: Multiple dependencies
# ============================================================

def test_multiple_dependencies():

    records = [
        {
            "ConfigKey": "SILVER|GIS|SUBSTATION",
            "DependencyConfigKeys": (
                "BRONZE|GIS|SUBSTATION,"
                "SILVER|GIS|REGION"
            )
        }
    ]

    assigned_ids = {
        "BRONZE|GIS|SUBSTATION": 9,
        "SILVER|GIS|REGION": 27
    }

    result = resolve_dependency_ids(
        records, assigned_ids
    )

    assert result["SILVER|GIS|SUBSTATION"] == "9,27"


# ============================================================
# Test 4: Missing dependency identity
# ============================================================

def test_missing_dependency_identity():

    records = [
        {
            "ConfigKey": "SILVER|GIS|REGION",
            "DependencyConfigKeys": "BRONZE|GIS|REGION"
        }
    ]

    assigned_ids = {}

    with pytest.raises(ConfigValidationError):

        resolve_dependency_ids(
            records, assigned_ids
        )


# ============================================================
# Test 5: Duplicate dependencies
# ============================================================

def test_duplicate_dependencies():

    records = [
        {
            "ConfigKey": "SILVER|GIS|REGION",
            "DependencyConfigKeys": (
                "BRONZE|GIS|REGION,"
                "BRONZE|GIS|REGION"
            )
        }
    ]

    assigned_ids = {
        "BRONZE|GIS|REGION": 1
    }

    result = resolve_dependency_ids(
        records, assigned_ids
    )

    assert result["SILVER|GIS|REGION"] == "1"


# ============================================================
# Test 6: Inactive upstream dependency
# ============================================================

def test_inactive_upstream(sample_metadata):

    region = sample_metadata["File"][0]

    region["IsActive"] = "N"

    substation = region.copy()

    substation.update({
        "__line": 7,
        "DatasetName": "Substation",
        "BronzeTargetTable": (
            "workspace.dev_bronze.Substation"
        ),
        "SilverTargetTable": (
            "workspace.dev_silver.Substation"
        ),
        "BusinessKeyColumns": "SubstationCode",
        "LoadSequence": 2,
        "IsActive": "Y",
        "LookupSourceObjects": (
            "workspace.dev_silver.Region"
        )
    })

    sample_metadata["File"].append(substation)

    with pytest.raises(
        ConfigValidationError,
        match="active task depends on inactive task"
    ):

        validate_and_expand(sample_metadata)


# ============================================================
# Test 7: Circular dependency
# ============================================================

def test_circular_dependency(sample_metadata):

    sample_metadata["File"][0]["LookupSourceObjects"] = (
        "workspace.dev_silver.Region"
    )

    with pytest.raises(
        ConfigValidationError,
        match="Circular dependency"
    ):

        validate_and_expand(sample_metadata)


# ============================================================
# Test 8: Unknown lookup table
# ============================================================

def test_unknown_lookup_table(sample_metadata):

    sample_metadata["File"][0]["LookupSourceObjects"] = (
        "workspace.dev_silver.UnknownTable"
    )

    with pytest.raises(
        ConfigValidationError,
        match="no matching configured target"
    ):

        validate_and_expand(sample_metadata)