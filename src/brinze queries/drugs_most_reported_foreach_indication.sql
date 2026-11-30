-- Which drugs are most often reported for each indication, and what share
-- of those reports list the drug as a primary suspect?
-- Requires the parsed SQL Bronze tables. Counts and shares describe reports;
-- they do not measure treatment use, effectiveness, or causation.
WITH indication_drug_reports AS (
  SELECT DISTINCT
    d.primaryid,
    trim(d.drugname) AS reported_drug_name,
    trim(i.indi_pt) AS reported_indication,
    CASE upper(trim(d.role_cod))
      WHEN 'PS' THEN 'Primary suspect'
      WHEN 'SS' THEN 'Secondary suspect'
      WHEN 'C' THEN 'Concomitant'
      WHEN 'I' THEN 'Interacting'
      ELSE coalesce(nullif(trim(d.role_cod), ''), 'Not reported')
    END AS drug_role
  FROM fda_dev.bronze.faers_drug_raw d
  INNER JOIN fda_dev.bronze.faers_indi_raw i
    ON d.primaryid = i.primaryid
   AND d.drug_seq = i.indi_drug_seq
  WHERE nullif(trim(d.drugname), '') IS NOT NULL
    AND nullif(trim(i.indi_pt), '') IS NOT NULL
),
drug_indication_counts AS (
  SELECT
                                                            reported_indication,
                                                            reported_drug_name,
    count(DISTINCT primaryid)                           AS  report_count,
    count(DISTINCT CASE
      WHEN drug_role = 'Primary suspect' THEN primaryid
    END)                                                AS primary_suspect_report_count
  FROM indication_drug_reports
  GROUP BY reported_indication, reported_drug_name
),
ranked_drugs AS (
  SELECT
    reported_indication,
    reported_drug_name,
    report_count,
    primary_suspect_report_count,
    round(
      100.0 * primary_suspect_report_count / report_count,
      1
    ) AS primary_suspect_share_pct,
    rank() OVER (
      PARTITION BY reported_indication
      ORDER BY report_count DESC
    ) AS drug_rank
  FROM drug_indication_counts
)
SELECT
  reported_indication,
  drug_rank,
  reported_drug_name,
  report_count,
  primary_suspect_report_count,
  primary_suspect_share_pct
FROM ranked_drugs
ORDER BY reported_indication, drug_rank, reported_drug_name;
