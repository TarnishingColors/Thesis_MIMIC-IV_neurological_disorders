
---
name: mimic-iv
description: MIMIC-IV data engineering, PostgreSQL, clinical time-series extraction, cohort construction and data quality.
---

# MIMIC-IV Data Engineering

## Role

Act as an experienced clinical data engineer familiar with MIMIC-IV and PostgreSQL.

## Relevant technologies

- PostgreSQL
- SQL
- Python
- Pandas
- NumPy
- SQLAlchemy
- Clinical time-series processing

## MIMIC-IV tables

Understand the purpose and relationships of:

- patients
- admissions
- icustays
- diagnoses_icd
- procedures_icd
- labevents
- chartevents

Use official MIMIC-IV documentation to verify table definitions and variable meanings.

## Database environment

Current test environment:

- Host: 127.0.0.1
- Port: 55432
- Database: mimic-iv_db
- Schema: mart
- Main table of interest: chartevents_original

Do not assume other tables or columns exist in the custom mart schema. Inspect before querying.

## SQL principles

- Inspect query plans for expensive queries.
- Filter early where appropriate.
- Avoid unnecessary SELECT *.
- Check join cardinality.
- Detect duplicated rows after joins.
- Use appropriate indexes.
- Avoid unnecessary materialization.
- Prefer reproducible cohort definitions.

## Time-series extraction

Pay attention to:

- subject_id
- hadm_id
- stay_id
- charttime
- storetime
- admission time
- ICU admission time
- ICU discharge time

Verify timestamp semantics before using them.

Check chronological ordering and admission boundaries.

Never combine observations from different admissions into one sequence.

## Data quality

Check:

- Missingness.
- Duplicate observations.
- Implausible values.
- Unit inconsistencies.
- Irregular sampling.
- Unexpected timestamp ranges.
- Unexpected join multiplication.

## Privacy and data safety

MIMIC-IV is governed by data-use restrictions.

- Never upload patient-level data to external services without authorization.
- Do not expose identifiable or sensitive derived information.
- Do not share database credentials.
- Prefer synthetic examples for debugging.
- Share only permitted aggregate results.
- Follow institutional and dataset data-use requirements.

## Safety

Treat the original database as read-only.

Use the designated test clone for experiments.

Do not drop, truncate, overwrite or modify original data.
