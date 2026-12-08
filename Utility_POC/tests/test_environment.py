import sys
from pathlib import Path

import pytest

# Make our notebook module available for local testing
NOTEBOOK_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "Raw_Files"
)

sys.path.insert(0, str(NOTEBOOK_DIR))

from NB_Import_ETLControl import (
    ConfigValidationError,
    environment_settings,
    resolve_table_reference,
    validate_environment_destination,
)


# Test 1: Environment-specific schema resolution
@pytest.mark.parametrize("prefix", ["dev", "test", "prod"])
def test_environment_settings(prefix):

    env = environment_settings(
        "workspace", prefix, "poc_source"
    )

    assert env["control_table"] == (
        f"workspace.{prefix}_control.ETLControl"
    )

    assert env["schemas"]["BRONZE"] == f"{prefix}_bronze"
    assert env["schemas"]["SILVER"] == f"{prefix}_silver"
    assert env["schemas"]["GOLD"] == f"{prefix}_gold"
    assert env["schemas"]["SOURCE"] == "poc_source"


# Test 2: Bronze target mapping
def test_bronze_target_mapping():

    env = environment_settings(
        "workspace", "dev", "poc_source"
    )

    result = resolve_table_reference(
        "workspace.poc_bronze.Region",
        env,
        allowed_layers={"BRONZE"},
        context="Unit test"
    )

    assert result == "workspace.dev_bronze.Region"


# Test 3: Preserve shared source schema
def test_shared_source_preserved():

    env = environment_settings(
        "workspace", "dev", "poc_source"
    )

    result = resolve_table_reference(
        "workspace.poc_source.Region",
        env,
        allowed_layers={"SOURCE"},
        context="Unit test"
    )

    assert result == "workspace.poc_source.Region"


# Test 4: Reject missing environment parameters
def test_missing_environment_rejected():

    with pytest.raises(ConfigValidationError):

        environment_settings(
            "workspace", "", "poc_source"
        )


# Test 5: Reject cross-environment targets
def test_cross_environment_target_rejected():

    env = environment_settings(
        "workspace", "dev", "poc_source"
    )

    with pytest.raises(ConfigValidationError):

        resolve_table_reference(
            "workspace.prod_bronze.Region",
            env,
            allowed_layers={"BRONZE"},
            context="Unit test"
        )


# Test 6: Reject incorrect control table
def test_wrong_control_table_rejected():

    env = environment_settings(
        "workspace", "dev", "poc_source"
    )

    with pytest.raises(ConfigValidationError):

        validate_environment_destination(
            env,
            control_table="workspace.poc_control.ETLControl"
        )