-- Demographic-independent drug-reaction queries using parsed SQL Bronze tables.
-- These queries do not use demographic fields. DRUG and REAC records are joined
-- by report ID; the source data does not link an individual reaction to a
-- specific drug. Each drug listed in a report is paired with each reaction
-- listed in that report, so reports with multiple drugs and reactions
-- contribute multiple pairs. This does not show that a drug caused a reaction.
-- Counts are reports, not patients or rates of occurrence.

-- 1. Which drug-and-reaction combinations appear together in the most reports?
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
ORDER BY report_count DESC, drug_name, reaction_term
LIMIT 50;


-- 2. Which 10 reactions most often appear in reports that list each drug?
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
),
reaction_counts AS (
  SELECT
    drug_name,
    reaction_term,
    count(DISTINCT primaryid) AS report_count
  FROM report_drug_reaction
  GROUP BY drug_name, reaction_term
),
ranked_reactions AS (
  SELECT
    drug_name,
    reaction_term,
    report_count,
    row_number() OVER (
      PARTITION BY drug_name
      ORDER BY report_count DESC, reaction_term
    ) AS reaction_rank
  FROM reaction_counts
)
SELECT
  drug_name,
  reaction_rank,
  reaction_term,
  report_count
FROM ranked_reactions
WHERE reaction_rank <= 10
ORDER BY drug_name, reaction_rank;


-- 3. How do report counts vary by drug, reaction, and the drug's reported role?
-- The role belongs to the drug record; it does not link that drug to a specific
-- reaction within the report.
WITH report_drug_reaction_role AS (
  SELECT DISTINCT
    d.primaryid,
    trim(d.drugname) AS drug_name,
    trim(r.pt) AS reaction_term,
    CASE upper(trim(d.role_cod))
      WHEN 'PS' THEN 'Primary suspect'
      WHEN 'SS' THEN 'Secondary suspect'
      WHEN 'C' THEN 'Concomitant'
      WHEN 'I' THEN 'Interacting'
      ELSE coalesce(nullif(trim(d.role_cod), ''), 'Not reported')
    END AS drug_role
  FROM fda_dev.bronze.faers_drug_raw d
  INNER JOIN fda_dev.bronze.faers_reac_raw r
    ON d.primaryid = r.primaryid
  WHERE nullif(trim(d.drugname), '') IS NOT NULL
    AND nullif(trim(r.pt), '') IS NOT NULL
)
SELECT
  drug_name,
  drug_role,
  reaction_term,
  count(DISTINCT primaryid) AS report_count
FROM report_drug_reaction_role
GROUP BY drug_name, drug_role, reaction_term
ORDER BY drug_name, drug_role, report_count DESC, reaction_term;


-- 4. How do drug-and-reaction combinations listed in the same report change by quarter?
WITH report_drug_reaction_quarter AS (
  SELECT DISTINCT
    d.primaryid,
    d.source_quarter,
    trim(d.drugname) AS drug_name,
    trim(r.pt) AS reaction_term
  FROM fda_dev.bronze.faers_drug_raw d
  INNER JOIN fda_dev.bronze.faers_reac_raw r
    ON d.primaryid = r.primaryid
  WHERE nullif(trim(d.drugname), '') IS NOT NULL
    AND nullif(trim(r.pt), '') IS NOT NULL
    AND d.source_quarter IS NOT NULL
)
SELECT
  source_quarter,
  drug_name,
  reaction_term,
  count(DISTINCT primaryid) AS report_count
FROM report_drug_reaction_quarter
GROUP BY source_quarter, drug_name, reaction_term
ORDER BY source_quarter, report_count DESC, drug_name, reaction_term;


-- 5. For each drug-and-reaction combination, what share of reports also list a serious outcome?
-- Serious outcomes are the FAERS OUTC codes DE, LT, HO, DS, CA, RI, and OT.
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
),
report_outcomes AS (
  SELECT
    primaryid,
    max(CASE
      WHEN upper(trim(outc_cod)) IN ('DE', 'LT', 'HO', 'DS', 'CA', 'RI', 'OT')
        THEN 1
      ELSE 0
    END) AS has_serious_outcome
  FROM fda_dev.bronze.faers_outc_raw
  GROUP BY primaryid
)
SELECT
  pairs.drug_name,
  pairs.reaction_term,
  count(DISTINCT pairs.primaryid) AS report_count,
  count(DISTINCT CASE
    WHEN outcomes.has_serious_outcome = 1 THEN pairs.primaryid
  END) AS serious_outcome_report_count,
  round(
    100.0 * count(DISTINCT CASE
      WHEN outcomes.has_serious_outcome = 1 THEN pairs.primaryid
    END) / count(DISTINCT pairs.primaryid),
    1
  ) AS serious_outcome_share_pct
FROM report_drug_reaction pairs
LEFT JOIN report_outcomes outcomes
  ON pairs.primaryid = outcomes.primaryid
GROUP BY pairs.drug_name, pairs.reaction_term
ORDER BY report_count DESC, pairs.drug_name, pairs.reaction_term
LIMIT 100;
