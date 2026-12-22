"""Column policy for DimCustomer. This module performs no Spark reads or writes."""

BUSINESS_KEY = "CustomerNumber"
SURROGATE_KEY = "CustomerKey"

# Corrections apply across versions, including when a Type 2 change arrives too.
TYPE1_COLUMNS = (
    "CustomerName", "FirstName", "LastName", "EmailAddress", "PhoneNumber",
    "PreferredContactMethod", "PreferredLanguage", "CustomerSinceDate",
)

# Only these values participate in the history comparison.
TYPE2_COLUMNS = (
    "CustomerType", "CustomerStatus", "IsActive",
    "BillingAddressLine1", "BillingAddressLine2", "BillingCity", "BillingCounty",
    "BillingState", "BillingZipCode", "BillingCountry",
    "IsPaperlessBilling", "IsAutoPayEnabled",
)

# POC assumption: extend initial snapshot attributes back to enrollment.
# Corrections to CustomerSinceDate do not silently rewrite version boundaries.
INITIAL_EFFECTIVE_DATE = "CustomerSinceDate"
CHANGE_TIMESTAMP = "ModifiedDate"
REQUIRED_SOURCE_COLUMNS = (BUSINESS_KEY, *TYPE1_COLUMNS, *TYPE2_COLUMNS, CHANGE_TIMESTAMP)


def validate_source_columns(columns):
    """Validate a Silver column list before loading. Allow extra ETL metadata."""
    missing = sorted(set(REQUIRED_SOURCE_COLUMNS).difference(columns))
    if missing:
        raise ValueError(f"DimCustomer missing Silver fields: {', '.join(missing)}")
