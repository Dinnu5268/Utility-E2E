# ADR-001 — Dimensional Modelling Strategy

**Status:** Accepted  
**Date:** 2026-12-10  
**Project:** Utilities Domain POC

## Context

The Utilities data platform integrates GIS, CIS, OMS and Vegetation Management datasets. The GIS domain contains a hierarchical relationship between Region, Substation, Feeder and NetworkDevice.

## Decision

- Maintain normalized GIS dimension relationships within the core Gold layer.
- Generate durable surrogate keys for dimensions.
- Maintain referential integrity between parent and child dimensions.
- Create denormalized reporting views to expose business-friendly dimensions.
- Implement a Star Schema within the Power BI semantic model.
- Resolve fact table relationships according to their respective business grains.

## Rationale

- Centralized maintenance of GIS hierarchy attributes.
- Reusability across multiple utility domains.
- Reduced duplication within core GIS dimensions.
- Simplified Power BI relationships and reporting hierarchies.
- Separation of data integration logic from analytical presentation.

## Consequences

- Additional joins are required within the Gold reporting views.
- Reporting views require independent validation and maintenance.
- Shared filtering across facts at different grains must be carefully designed.
- Historical hierarchy requirements must be evaluated before implementing effective-dated relationships.