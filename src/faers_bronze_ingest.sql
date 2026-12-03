-- SQL Lakeflow pipeline source for structured FAERS Bronze streaming tables.
-- Source schemas match schemas.txt. The seven ASCII files have headers;
-- DELETE26Q3.txt is headerless and contains one case ID per line.

-- DEMO: demographic and report records.
CREATE OR REFRESH STREAMING TABLE faers_demo_raw 
(
  CONSTRAINT too_many_null_COLUMNS 
  EXPECT ( event_dt IS NULL AND mfr_num IS NULL  AND age IS NULL AND sex IS NULL AND wt IS NULL AND to_mfr IS NULL)
  -- no ON VIOLATION .... defaults to WARNNING
)
AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/DEMO*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'caseversion STRING',
      'i_f_code STRING',
      'event_dt STRING',
      'mfr_dt STRING',
      'init_fda_dt STRING',
      'fda_dt STRING',
      'rept_cod STRING',
      'auth_num STRING',
      'mfr_num STRING',
      'mfr_sndr STRING',
      'lit_ref STRING',
      'age STRING',
      'age_cod STRING',
      'age_grp STRING',
      'sex STRING',
      'e_sub STRING',
      'wt STRING',
      'wt_cod STRING',
      'rept_dt STRING',
      'to_mfr STRING',
      'occp_cod STRING',
      'reporter_country STRING',
      'occr_country STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, caseversion, i_f_code, event_dt, mfr_dt, init_fda_dt,
  fda_dt, rept_cod, auth_num, mfr_num, mfr_sndr, lit_ref, age, age_cod,
  age_grp, sex, e_sub, wt, wt_cod, rept_dt, to_mfr, occp_cod,
  reporter_country, occr_country, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- DRUG: drug and biologic records.
CREATE OR REFRESH STREAMING TABLE faers_drug_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/DRUG*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'drug_seq STRING',
      'role_cod STRING',
      'drugname STRING',
      'prod_ai STRING',
      'val_vbm STRING',
      'route STRING',
      'dose_vbm STRING',
      'cum_dose_chr STRING',
      'cum_dose_unit STRING',
      'dechal STRING',
      'rechal STRING',
      'lot_num STRING',
      'exp_dt STRING',
      'nda_num STRING',
      'dose_amt STRING',
      'dose_unit STRING',
      'dose_form STRING',
      'dose_freq STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, drug_seq, role_cod, drugname, prod_ai, val_vbm, route,
  dose_vbm, cum_dose_chr, cum_dose_unit, dechal, rechal, lot_num, exp_dt,
  nda_num, dose_amt, dose_unit, dose_form, dose_freq, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- INDI: drug indication records.
CREATE OR REFRESH STREAMING TABLE faers_indi_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/INDI*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'indi_drug_seq STRING',
      'indi_pt STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, indi_drug_seq, indi_pt, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- OUTC: patient outcome records.
CREATE OR REFRESH STREAMING TABLE faers_outc_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/OUTC*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'outc_cod STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, outc_cod, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- REAC: adverse reaction records.
CREATE OR REFRESH STREAMING TABLE faers_reac_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/REAC*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'pt STRING',
      'drug_rec_act STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, pt, drug_rec_act, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- RPSR: report source records.
CREATE OR REFRESH STREAMING TABLE faers_rpsr_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/RPSR*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'rpsr_cod STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, rpsr_cod, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- THER: drug therapy date and duration records.
CREATE OR REFRESH STREAMING TABLE faers_ther_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/ASCII/THER*.txt',
    format => 'csv',
    header => true,
    sep => '$',
    schema => concat_ws(
      ', ',
      'primaryid STRING',
      'caseid STRING',
      'dsg_drug_seq STRING',
      'start_dt STRING',
      'end_dt STRING',
      'dur STRING',
      'dur_cod STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  primaryid, caseid, dsg_drug_seq, start_dt, end_dt, dur, dur_cod, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input;

-- DELETE: deleted case IDs; this file has no header.
CREATE OR REFRESH STREAMING TABLE faers_delete_raw AS
WITH input AS (
  SELECT
    *,
    _metadata.file_path AS source_file,
    regexp_extract(_metadata.file_name, '([0-9]{2}Q[1-4])[.]txt$', 1) AS quarter_code
  FROM STREAM read_files(
    '/Volumes/fda_dev/landing/faers_files/*/Deleted/DELETE*.txt',
    format => 'csv',
    header => false,
    sep => '$',
    schema => concat_ws(
      ', ',
      'caseid STRING'
    ),
    includeExistingFiles => true
  )
)
SELECT
  caseid, source_file,
  CASE WHEN quarter_code <> '' THEN concat('20', quarter_code)
       ELSE CAST(NULL AS STRING)
  END AS source_quarter,
  current_timestamp() AS ingested_at
FROM input
WHERE trim(caseid) <> '';
