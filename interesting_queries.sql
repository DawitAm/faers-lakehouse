-- Exploratory questions for the parsed SQL Bronze tables.
-- These queries require the SQL ingestion option (parsed columns), not the
-- Python raw_line option. Run after the Lakeflow pipeline has populated tables.
-- Select and run one numbered query at a time in the Databricks SQL editor.
--
-- FAERS contains reports of suspected adverse events. Report counts are not
-- patient counts, proof that a drug caused an event, or measures of risk.

-- 1. What ages and sexes appear in the reports?
-- Converts reported age units to approximate years; age is not independently
-- verified, and missing or unrecognized values are labeled as not reported.
WITH age_values AS (
  SELECT
    primaryid,
    CASE upper(trim(sex))
      WHEN 'M' THEN 'Male'
      WHEN 'F' THEN 'Female'
      WHEN 'UNK' THEN 'Unknown'
      ELSE 'Not reported / other'
    END AS sex_label,
    CASE upper(trim(age_cod))
      WHEN 'YR' THEN try_cast(age AS DOUBLE)
      WHEN 'DEC' THEN try_cast(age AS DOUBLE) * 10
      WHEN 'MON' THEN try_cast(age AS DOUBLE) / 12
      WHEN 'WK' THEN try_cast(age AS DOUBLE) / 52.1775
      WHEN 'DY' THEN try_cast(age AS DOUBLE) / 365.25
      ELSE NULL
    END AS age_years
  FROM fda_dev.bronze.faers_demo_raw
),
age_bands AS (
  SELECT
    primaryid,
    sex_label,
    CASE
      WHEN age_years < 0 OR age_years > 120 THEN 'Age not reported / invalid'
      WHEN age_years IS NULL THEN 'Age not reported'
      WHEN age_years < 18 THEN 'Under 18'
      WHEN age_years < 35 THEN '18-34'
      WHEN age_years < 50 THEN '35-49'
      WHEN age_years < 65 THEN '50-64'
      ELSE '65+'
    END AS age_band
  FROM age_values
)
SELECT
  age_band,
  sex_label,
  count(DISTINCT primaryid) AS report_count
FROM age_bands
GROUP BY age_band, sex_label
ORDER BY age_band, sex_label;

-- 2. How many reports were received for each quarter in the source files?
SELECT
  source_quarter,
  count(DISTINCT primaryid) AS report_count
FROM fda_dev.bronze.faers_demo_raw
GROUP BY source_quarter
ORDER BY source_quarter;

-- 3. Which drugs are most often named, their reported role, and top 20 complaints?
-- "Complaints" are REAC reaction terms; counts are distinct reports mentioning
-- both the drug and reaction. The list includes each term's report count.
WITH drug_reports AS (
  SELECT DISTINCT
    primaryid,
    trim(drugname) AS drug_name,
    CASE upper(trim(role_cod))
      WHEN 'PS' THEN 'Primary suspect'
      WHEN 'SS' THEN 'Secondary suspect'
      WHEN 'C' THEN 'Concomitant'
      WHEN 'I' THEN 'Interacting'
      ELSE coalesce(nullif(trim(role_cod), ''), 'Not reported')
    END AS drug_role
  FROM fda_dev.bronze.faers_drug_raw
  WHERE nullif(trim(drugname), '') IS NOT NULL
),
reaction_reports AS (
  SELECT DISTINCT
    primaryid,
    trim(pt) AS complaint
  FROM fda_dev.bronze.faers_reac_raw
  WHERE nullif(trim(pt), '') IS NOT NULL
),
drug_counts AS (
  SELECT
    drug_name,
    drug_role,
    count(DISTINCT primaryid) AS report_count
  FROM drug_reports
  GROUP BY drug_name, drug_role
),
complaint_counts AS (
  SELECT
    d.drug_name,
    d.drug_role,
    r.complaint,
    count(DISTINCT d.primaryid) AS complaint_report_count
  FROM drug_reports d
  INNER JOIN reaction_reports r
    ON d.primaryid = r.primaryid
  GROUP BY d.drug_name, d.drug_role, r.complaint
),
ranked_complaints AS (
  SELECT
    drug_name,
    drug_role,
    complaint,
    complaint_report_count,
    row_number() OVER (
      PARTITION BY drug_name, drug_role
      ORDER BY complaint_report_count DESC, complaint
    ) AS complaint_rank
  FROM complaint_counts
),
top_complaints AS (
  SELECT
    drug_name,
    drug_role,
    concat_ws(
      '; ',
      transform(
        array_sort(
          collect_list(
            named_struct(
              'complaint_rank', complaint_rank,
              'display', concat(
                complaint,
                ' (',
                cast(complaint_report_count AS STRING),
                ' reports)'
              )
            )
          )
        ),
        item -> item.display
      )
    ) AS top_20_complaints
  FROM ranked_complaints
  WHERE complaint_rank <= 20
  GROUP BY drug_name, drug_role
)
SELECT
  d.drug_name AS reported_drug_name,
  d.drug_role AS reported_drug_role,
  d.report_count AS drug_report_count,
  coalesce(c.top_20_complaints, 'No reaction terms reported') AS top_20_complaints
FROM drug_counts d
LEFT JOIN top_complaints c
  ON d.drug_name = c.drug_name
 AND d.drug_role = c.drug_role
ORDER BY d.report_count DESC
LIMIT 25;

-- 4. Which reaction terms are most frequently included in reports?
SELECT
  trim(pt) AS reaction_term,
  count(DISTINCT primaryid) AS report_count
FROM fda_dev.bronze.faers_reac_raw
WHERE nullif(trim(pt), '') IS NOT NULL
GROUP BY trim(pt)
ORDER BY report_count DESC
LIMIT 25;

-- 5. Which countries appear as the reporter's country or the event's country?
-- Values are FDA source country codes; this does not convert them to names.
SELECT
  country_type,
  country_code,
  count(DISTINCT primaryid) AS report_count
FROM (
  SELECT primaryid, 'Reporter country' AS country_type,
         upper(trim(reporter_country)) AS country_code
  FROM fda_dev.bronze.faers_demo_raw
  UNION ALL
  SELECT primaryid, 'Event country' AS country_type,
         upper(trim(occr_country)) AS country_code
  FROM fda_dev.bronze.faers_demo_raw
) countries
WHERE nullif(country_code, '') IS NOT NULL
GROUP BY country_type, country_code
ORDER BY country_type, report_count DESC
LIMIT 50;

-- 6. What outcomes are listed in reports?
SELECT
  CASE upper(trim(outc_cod))
    WHEN 'DE' THEN 'Death'
    WHEN 'LT' THEN 'Life-threatening'
    WHEN 'HO' THEN 'Hospitalization'
    WHEN 'DS' THEN 'Disability'
    WHEN 'CA' THEN 'Congenital anomaly'
    WHEN 'RI' THEN 'Required intervention'
    WHEN 'OT' THEN 'Other serious outcome'
    ELSE coalesce(nullif(trim(outc_cod), ''), 'Not reported')
  END AS reported_outcome,
  count(DISTINCT primaryid) AS report_count
FROM fda_dev.bronze.faers_outc_raw
GROUP BY reported_outcome
ORDER BY report_count DESC;

-- 7. Which drug and reaction pairs occur together in the most reports?
-- Co-occurrence is descriptive only and does not establish causation.
WITH report_drug_reaction AS (
  SELECT DISTINCT
    d.primaryid,
    trim(d.drugname) AS drug_name,
    trim(r.pt) AS reaction_term
  FROM fda_dev.bronze.faers_drug_raw d
  INNER JOIN fda_dev.bronze.faers_reac_raw r
    ON d.primaryid = r.primaryid
  WHERE nullif(trim(d.drugname), '') IS NOT NULL
    AND nullif(trim(r.pt), '') IS NOT NULL
)
SELECT
  drug_name,
  reaction_term,
  count(DISTINCT primaryid) AS report_count
FROM report_drug_reaction
GROUP BY drug_name, reaction_term
ORDER BY report_count DESC
LIMIT 50;

-- 8. What routes, dosage forms, and frequencies are reported for common drugs?
-- Dose details are shown as supplied; values may be missing or inconsistent.
SELECT
  trim(drugname) AS reported_drug_name,
  coalesce(nullif(trim(route), ''), 'Not reported') AS route,
  coalesce(nullif(trim(dose_form), ''), 'Not reported') AS dose_form,
  coalesce(nullif(trim(dose_freq), ''), 'Not reported') AS dose_frequency,
  coalesce(nullif(trim(dose_amt), ''), 'Not reported') AS dose_amount,
  coalesce(nullif(trim(dose_unit), ''), 'Not reported') AS dose_unit,
  count(DISTINCT primaryid) AS report_count
FROM fda_dev.bronze.faers_drug_raw
WHERE nullif(trim(drugname), '') IS NOT NULL
GROUP BY drugname, route, dose_form, dose_freq, dose_amt, dose_unit
ORDER BY report_count DESC
LIMIT 50;

-- 9. What reasons for taking a drug are recorded?
-- Links each indication to its drug using the report ID and drug sequence.
SELECT
  trim(d.drugname) AS reported_drug_name,
  trim(i.indi_pt) AS reported_reason_for_use,
  count(DISTINCT d.primaryid) AS report_count
FROM fda_dev.bronze.faers_drug_raw d
INNER JOIN fda_dev.bronze.faers_indi_raw i
  ON d.primaryid = i.primaryid
 AND d.drug_seq = i.indi_drug_seq
WHERE nullif(trim(d.drugname), '') IS NOT NULL
  AND nullif(trim(i.indi_pt), '') IS NOT NULL
GROUP BY trim(d.drugname), trim(i.indi_pt)
ORDER BY report_count DESC
LIMIT 50;

-- 10. Show a small, readable sample of reports with their listed drugs and reactions.
WITH drugs AS (
  SELECT
    primaryid,
    concat_ws(', ', sort_array(collect_set(trim(drugname)))) AS drug_names
  FROM fda_dev.bronze.faers_drug_raw
  WHERE nullif(trim(drugname), '') IS NOT NULL
  GROUP BY primaryid
),
reactions AS (
  SELECT
    primaryid,
    concat_ws(', ', sort_array(collect_set(trim(pt)))) AS reaction_terms
  FROM fda_dev.bronze.faers_reac_raw
  WHERE nullif(trim(pt), '') IS NOT NULL
  GROUP BY primaryid
)
SELECT
  demo.primaryid AS report_id,
  demo.caseid AS case_id,
  demo.age AS reported_age,
  demo.age_cod AS reported_age_unit,
  demo.sex AS reported_sex_code,
  demo.reporter_country AS reporter_country_code,
  demo.occr_country AS event_country_code,
  drugs.drug_names,
  reactions.reaction_terms
FROM fda_dev.bronze.faers_demo_raw demo
LEFT JOIN drugs ON demo.primaryid = drugs.primaryid
LEFT JOIN reactions ON demo.primaryid = reactions.primaryid
ORDER BY demo.source_quarter DESC, demo.primaryid
LIMIT 50;
