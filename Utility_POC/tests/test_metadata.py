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
    config_key,
    validate_and_expand,
)


# ============================================================
# Synthetic Test Configuration
# ============================================================

@pytest.fixture
def sample_metadata():

    return {
        "File": [
            {
                "__line": 6,
                "Domain": "GIS",
                "SourceSystemName": "GIS",
                "DatasetName": "Region",
                "BronzeTargetTable": "workspace.dev_bronze.Region",
                "SilverTargetTable": "workspace.dev_silver.Region",
                "BronzeNotebookRef": "NB_Bronze",
                "SilverNotebookRef": "NB_Silver",
                "LoadType": "FULL",
                "BusinessKeyColumns": "RegionCode",
                "LoadSequence": 1,
                "IsActive": "Y",
                "FileFormat": "CSV",
                "LandingPath": (
                    "/Volumes/workspace/poc_source/landing/gis"
                ),
                "FilePattern": "Region.csv",
                "HasHeader": "Y",
                "SchemaMode": "INFER",
                "CurrentPOCTable": "workspace.poc_source.Region"
            }
        ],
        "SQL": [],
        "API": [],
        "EDW": []
    }


# ============================================================
# Test 1: Stable ConfigKey Generation
# ============================================================

@pytest.mark.parametrize(
    "layer,system,dataset,expected",
    [
        ("BRONZE", "GIS", "Region", "BRONZE|GIS|REGION"),
        ("SILVER", "GIS", "Region", "SILVER|GIS|REGION"),
        ("GOLD", "EDW", "DimRegion", "GOLD|EDW|DIMREGION")
    ]
)
def test_config_key(layer, system, dataset, expected):

    assert config_key(layer, system, dataset) == expected


# ============================================================
# Test 2: Bronze and Silver Metadata Generation
# ============================================================

def test_metadata_expansion(sample_metadata):

    records = validate_and_expand(sample_metadata)

    assert len(records) == 2

    bronze = next(
        r for r in records
        if r["TargetLayer"] == "BRONZE"
    )

    silver = next(
        r for r in records
        if r["TargetLayer"] == "SILVER"
    )

    assert bronze["TargetObject"] == (
        "workspace.dev_bronze.Region"
    )

    assert silver["TargetObject"] == (
        "workspace.dev_silver.Region"
    )

    assert silver["SourceObject"] == bronze["TargetObject"]

    assert bronze["IsActive"] is True
    assert silver["IsActive"] is True


# ============================================================
# Test 3: MetadataHash Consistency
# ============================================================

def test_metadata_hash_consistency(sample_metadata):

    first = validate_and_expand(sample_metadata)

    second = validate_and_expand(sample_metadata)

    assert [r["MetadataHash"] for r in first] == [
        r["MetadataHash"] for r in second
    ]


# ============================================================
# Test 4: MetadataHash Changes When Metadata Changes
# ============================================================

def test_metadata_hash_change(sample_metadata):

    first = validate_and_expand(sample_metadata)

    sample_metadata["File"][0]["LoadSequence"] = 2

    second = validate_and_expand(sample_metadata)

    assert first[0]["MetadataHash"] != (
        second[0]["MetadataHash"]
    )

    assert first[0]["ConfigKey"] == (
        second[0]["ConfigKey"]
    )


# ============================================================
# Test 5: Reject Invalid LoadType
# ============================================================

def test_invalid_load_type(sample_metadata):

    sample_metadata["File"][0]["LoadType"] = "INVALID"

    with pytest.raises(ConfigValidationError):

        validate_and_expand(sample_metadata)


# ============================================================
# Test 6: Reject Invalid Target Table
# ============================================================

def test_invalid_target_table(sample_metadata):

    sample_metadata["File"][0]["BronzeTargetTable"] = (
        "InvalidTableName"
    )

    with pytest.raises(ConfigValidationError):

        validate_and_expand(sample_metadata)