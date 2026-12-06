CREATE OR REFRESH MATERIALIZED VIEW fda_dev.gold.drug_reactions_stats
AS
	WITH reac AS
	( 
		SELECT 
			r.pt, 
			d.drugname,
			r.source_quarter,
			CASE 
				WHEN d.role_cod =='PS' THEN 'Primary Suspect'
				WHEN d.role_cod =='SS' THEN 'Secondary Suspect'
				WHEN d.role_cod =='C' THEN 'Concomitant'
				WHEN d.role_cod =='I' THEN 'Interacting'
				WHEN d.role_cod =='DN' THEN 'Drug Not Administered'
				ELSE 'Unknown'
			END AS role_description	
		FROM fda_dev.silver.faers_reac_silver AS r INNER JOIN fda_dev.silver.faers_drug_silver AS d
		ON r.primaryid == d.primaryid
	)
	SELECT 
										   drugname, 
										   pt, 
										   role_description, 
		COUNT(*) 						AS occur_count,
		collect_set(source_quarter) 	AS quarters,
		COUNT(DISTINCT source_quarter) 	AS quarters_count
		--unique list ['Qx', 'Qy', ....]. collect_list() generates duplicates
	FROM reac
	GROUP BY drugname, pt, role_description;