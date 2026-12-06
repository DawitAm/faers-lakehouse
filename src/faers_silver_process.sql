-- SQL Lakeflow pipeline source for FAERS Silver-quality tables.
-- The cleaned tables are published in the silver schema.
-- Raw tables are expected to be exposed by the bronze pipeline as
-- fda_dev.bronze.faers_*_raw.

-- DEMO: clean demographic values and validate required case identifiers.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_demo_silver
(
  CONSTRAINT demo_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT demo_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT demo_age_non_negative
    EXPECT (age_years IS NULL OR age_years >= 0), -- this defaults to WARNNING if violated
  CONSTRAINT demo_weight_non_negative
    EXPECT (weight IS NULL OR weight >= 0),
  CONSTRAINT demo_sex_allowed
    EXPECT (sex IS NULL OR upper(sex) IN ('F', 'M', 'UNKNOWN')),
  CONSTRAINT demo_source_quarter_valid
    EXPECT (source_quarter IS NULL OR regexp_like(source_quarter, '^20[0-9]{2}Q[1-4]$'))
)
AS
WITH cleaned AS (
  SELECT
    trim(primaryid) AS primaryid,
    trim(caseid) AS caseid,
    nullif(trim(caseversion), '') AS caseversion,
    nullif(trim(i_f_code), '') AS i_f_code,
    try_to_timestamp(nullif(trim(event_dt), ''), 'yyyyMMdd') AS event_dt,
    try_to_timestamp(nullif(trim(mfr_dt), ''), 'yyyyMMdd') AS mfr_dt,
    try_to_timestamp(nullif(trim(init_fda_dt), ''), 'yyyyMMdd') AS init_fda_dt,
    try_to_timestamp(nullif(trim(fda_dt), ''), 'yyyyMMdd') AS fda_dt,
    nullif(trim(rept_cod), '') AS rept_cod,
    nullif(trim(auth_num), '') AS auth_num,
    nullif(trim(mfr_num), '') AS mfr_num,
    nullif(trim(mfr_sndr), '') AS mfr_sndr,
    nullif(trim(lit_ref), '') AS lit_ref,
    try_cast(nullif(trim(age), '') AS DECIMAL(10,2)) AS age_years,
    nullif(trim(age_cod), '') AS age_cod,
    nullif(trim(age_grp), '') AS age_grp,
    CASE WHEN upper(trim(sex)) = 'F' THEN 'F'
         WHEN upper(trim(sex)) = 'M' THEN 'M'
         WHEN upper(trim(sex)) IN ('UNK', 'UNKNOWN', '') THEN 'UNKNOWN'
         ELSE nullif(trim(sex), '')
    END AS sex,
    nullif(trim(e_sub), '') AS e_sub,
    try_cast(nullif(trim(wt), '') AS DECIMAL(10,2)) AS weight,
    nullif(trim(wt_cod), '') AS wt_cod,
    try_to_timestamp(nullif(trim(rept_dt), ''), 'yyyyMMdd') AS rept_dt,
    nullif(trim(to_mfr), '') AS to_mfr,
    nullif(trim(occp_cod), '') AS occp_cod,
    nullif(trim(reporter_country), '') AS reporter_country,
    nullif(trim(occr_country), '') AS occr_country,
    nullif(trim(source_file), '') AS source_file,
    nullif(trim(source_quarter), '') AS source_quarter,
    ingested_at
  FROM STREAM fda_dev.bronze.faers_demo_raw
)
SELECT
  *, current_timestamp() AS processed_at
FROM cleaned;



-- DRUG: standardize drug information and validate the drug sequence.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_drug_silver
(
  CONSTRAINT drug_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT drug_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT drug_seq_required
    EXPECT (drug_seq IS NOT NULL AND trim(drug_seq) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT drug_name_required
    EXPECT (drugname IS NOT NULL AND trim(drugname) <> ''),
  CONSTRAINT dose_amount_non_negative
    EXPECT (dose_amt IS NULL OR dose_amt >= 0)
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(drug_seq) AS drug_seq,
  nullif(trim(role_cod), '') AS role_cod,
  nullif(trim(drugname), '') AS drugname,
  nullif(trim(prod_ai), '') AS prod_ai,
  nullif(trim(val_vbm), '') AS val_vbm,
  nullif(trim(route), '') AS route,
  nullif(trim(dose_vbm), '') AS dose_vbm,
  try_cast(nullif(trim(cum_dose_chr), '') AS DECIMAL(18,4)) AS cum_dose_chr,
  nullif(trim(cum_dose_unit), '') AS cum_dose_unit,
  nullif(trim(dechal), '') AS dechal,
  nullif(trim(rechal), '') AS rechal,
  nullif(trim(lot_num), '') AS lot_num,
  try_to_timestamp(nullif(trim(exp_dt), ''), 'yyyyMMdd') AS exp_dt,
  nullif(trim(nda_num), '') AS nda_num,
  try_cast(nullif(trim(dose_amt), '') AS DECIMAL(18,4)) AS dose_amt,
  nullif(trim(dose_unit), '') AS dose_unit,
  nullif(trim(dose_form), '') AS dose_form,
  nullif(trim(dose_freq), '') AS dose_freq,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_drug_raw;

-- INDI: retain drug indications only when their keys and term are valid.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_indi_silver
(
  CONSTRAINT indi_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT indi_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT indi_drug_seq_required
    EXPECT (indi_drug_seq IS NOT NULL AND trim(indi_drug_seq) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT indi_term_required
    EXPECT (indi_pt IS NOT NULL AND trim(indi_pt) <> '')
    ON VIOLATION DROP ROW
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(indi_drug_seq) AS indi_drug_seq,
  trim(indi_pt) AS indi_pt,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_indi_raw;

-- OUTC: validate patient outcome records.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_outc_silver
(
  CONSTRAINT outc_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT outc_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT outc_code_required
    EXPECT (outc_cod IS NOT NULL AND trim(outc_cod) <> '')
    ON VIOLATION DROP ROW
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(outc_cod) AS outc_cod,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_outc_raw;

-- REAC: clean reaction terms and report-record identifiers.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_reac_silver
(
  CONSTRAINT reac_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT reac_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT reaction_term_required
    EXPECT (pt IS NOT NULL AND trim(pt) <> '')
    ON VIOLATION DROP ROW
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(pt) AS pt,
  nullif(trim(drug_rec_act), '') AS drug_rec_act,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_reac_raw;

-- RPSR: clean report-source codes.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_rpsr_silver
(
  CONSTRAINT rpsr_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT rpsr_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT rpsr_code_required
    EXPECT (rpsr_cod IS NOT NULL AND trim(rpsr_cod) <> '')
    ON VIOLATION DROP ROW
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(rpsr_cod) AS rpsr_cod,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_rpsr_raw;

-- THER: parse therapy dates and validate start/end sequencing.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_ther_silver
(
  CONSTRAINT ther_primaryid_required
    EXPECT (primaryid IS NOT NULL AND trim(primaryid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT ther_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT ther_drug_seq_required
    EXPECT (dsg_drug_seq IS NOT NULL AND trim(dsg_drug_seq) <> '')
    ON VIOLATION DROP ROW,
  CONSTRAINT ther_end_after_start
    EXPECT (start_dt IS NULL OR end_dt IS NULL OR end_dt >= start_dt),
  CONSTRAINT therapy_duration_non_negative
    EXPECT (dur IS NULL OR dur >= 0)
)
AS
SELECT
  trim(primaryid) AS primaryid,
  trim(caseid) AS caseid,
  trim(dsg_drug_seq) AS dsg_drug_seq,
  try_to_timestamp(nullif(trim(start_dt), ''), 'yyyyMMdd') AS start_dt,
  try_to_timestamp(nullif(trim(end_dt), ''), 'yyyyMMdd') AS end_dt,
  try_cast(nullif(trim(dur), '') AS DECIMAL(18,4)) AS dur,
  nullif(trim(dur_cod), '') AS dur_cod,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_ther_raw;

-- DELETE: clean deleted case IDs and remove malformed records.
CREATE OR REFRESH STREAMING TABLE fda_dev.silver.faers_delete_silver
(
  CONSTRAINT delete_caseid_required
    EXPECT (caseid IS NOT NULL AND trim(caseid) <> '')
    ON VIOLATION DROP ROW
)
AS
SELECT
  trim(caseid) AS caseid,
  nullif(trim(source_file), '') AS source_file,
  nullif(trim(source_quarter), '') AS source_quarter,
  ingested_at,
  current_timestamp() AS processed_at
FROM STREAM fda_dev.bronze.faers_delete_raw
WHERE trim(caseid) <> '';
