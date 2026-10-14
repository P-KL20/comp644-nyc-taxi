# COMP 644 — Peer Contribution Summary

## Status

In progress. Final contributions and mutual sign-off will be completed before final submission.

## Current Milestone Ownership

| Area | Phone | Joey | Status |
|---|---|---|---|
| Phase 0 environment setup | Implementation and local verification | Assigned independent auditor | Phone verified; Joey audit pending |
| Phase 0 GitHub repository | Initialization and configuration | Assigned repository reviewer | Repository established; Joey review pending |
| Phase 1 data acquisition | Implementation, execution, verification | Assigned independent auditor | Technical work complete; Joey audit pending |
| Phase 1 raw schema audit | Spark inspection, manifest, schema documentation | Assigned schema auditor | Technical work complete; Joey audit pending |
| Phase 2 cleaning and validation | Implementation, testing, full build | Assigned cleaning auditor | Technical work complete; Joey audit pending |
| Phase 2 curated data verification | Independent Spark read-back performed by Phone | Assigned peer auditor | Technical verification passed; Joey audit pending |
| Phase 3 feature engineering | Implementation, testing, validation | Assigned cross-reviewer | Technical work verified; Joey review pending |
| Phase 3 geographic enrichment | Implementation, testing, physical plan inspection | Assigned cross-reviewer | Technical work verified; Joey review pending |
| Phase 3 aggregation and windows | Implementation, testing, validation | Assigned cross-reviewer | Technical work verified; Joey review pending |
| Phase 3 full build and audits | Complete processing and persisted-data validation | Assigned peer auditor | Full and calendar audits passed; Joey review pending |
| Phase 4 EDA | Assigned cross-reviewer | Implementation owner | Pending |
| Phase 4 travel-time analysis | Assigned cross-reviewer | Implementation owner | Pending |
| Later phases | To be documented | To be documented | Pending |

## Evidence

Phase 0:
- Commit `132e58f`
- `scripts/00_smoke_test.py`
- `pyproject.toml`
- `uv.lock`

Phase 1:
- Commit `018c058`
- Merge commit `938a597`
- `scripts/download_tlc_data.sh`
- `scripts/01_inspect_raw_data.py`
- `docs/data_manifest.csv`
- `docs/schema_audit.md`

Phase 2:
- Commit `3b0832f`
- Merge commit `dad1bb7`
- `src/nyc_taxi/validation.py`
- `scripts/02_build_curated.py`
- `tests/test_validation.py`
- `docs/phase2_monthly_counts.csv`
- `docs/phase2_quality_profile.csv`
- `docs/cleaning_decisions.md`

Phase 3:
- `src/nyc_taxi/features.py`
- `src/nyc_taxi/geography.py`
- `src/nyc_taxi/aggregation.py`
- `scripts/03_build_aggregates.py`
- `scripts/03_audit_analytical.py`
- `docs/phase3_summary.csv`
- Local full-build and audit logs

## Cross-Review and Acceptance

Phase 3 peer review: Pending.

Phase 4 data handoff acceptance: Pending.

Final mutual contribution sign-off: Pending.

Contributions for earlier and later milestones will be filled in using verified repository history and actual member activity.