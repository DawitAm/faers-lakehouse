-- Which drug-indication mappings are most common?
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
)

  SELECT
                                                            reported_indication,
                                                            reported_drug_name,
    count(DISTINCT primaryid)                           AS  report_count,
    count(DISTINCT CASE
      WHEN drug_role = 'Primary suspect' THEN primaryid
    END)                                                AS primary_suspect_report_count
  FROM indication_drug_reports
  GROUP BY reported_indication, reported_drug_name
  ORDER BY count(DISTINCT primaryid) DESC