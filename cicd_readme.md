# Databricks Free Edition: FAERS upload, Bronze ingestion, and Git workflow

This guide covers the local FAERS 2026 Q3 text files in this project, from manual upload through a Git-based development and release workflow.

> **Scope note:** Free Edition is useful for learning production practices, but it is a quota-limited, serverless-only environment without a service-level agreement. A single Free Edition workspace cannot provide true production isolation, independent approvals, or all enterprise deployment controls. Check the current [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) before relying on a feature.

## 1. Keep data separate from code

Use the Databricks volume for raw data and GitHub for code, tests, and documentation. Do not commit the downloaded FAERS data or credentials to Git.

The local text files for this quarter are:

| Local folder | Text files |
| --- | --- |
| `ASCII` | `DEMO26Q3.txt`, `DRUG26Q3.txt`, `INDI26Q3.txt`, `OUTC26Q3.txt`, `REAC26Q3.txt`, `RPSR26Q3.txt`, `THER26Q3.txt` |
| `Deleted` | `DELETE26Q3.txt` |

The PDFs alongside the data describe the source files; refer to them when validating the schemas and building downstream transformations. The Python Bronze option preserves source records as raw lines; the SQL option parses the documented `$`-delimited columns as strings.

## 2. Create a landing volume and upload the files

1. Sign in to your Databricks Free Edition workspace. Open **Catalog Explorer**.
2. Use an existing catalog you can write to, or create one named `fda_dev` if your permissions allow it.
3. In that catalog, create schemas named `landing` and `bronze`.
4. In `fda_dev.landing`, create a **managed volume** named `faers_files`. A managed volume is a straightforward Databricks-managed place for this learning workload.
5. In the volume, create folders for the first quarter:

   ```text
   2026q3/ASCII/
   2026q3/Deleted/
   ```

6. Use the volume's **Upload** action to upload the seven `ASCII` text files into `2026q3/ASCII/`, and `DELETE26Q3.txt` into `2026q3/Deleted/`. Keep the names and folder structure unchanged.
7. Confirm that all eight files appear in the volume. If upload or compute fails, check the file-size/workspace limits and your volume permissions; do not work around the limits by placing the data in Git.

For each later quarter, create a **new, immutable quarter folder** using the same structure (for example, `2026q4/ASCII/` and `2026q4/Deleted/`) and upload the new quarter's corresponding files there. Do not replace or edit a file at a path already ingested by the pipeline.

The pipeline reads from the volume root, not just the current quarter folder:

```text
/Volumes/fda_dev/landing/faers_files/
```

If you chose a different catalog or volume name, change the paths in the code accordingly. See Databricks' [volume file-management guide](https://docs.databricks.com/aws/en/volumes/volume-files) for current UI instructions.

## 3. Set up GitHub and a Databricks Git folder

1. Create a GitHub repository for this project. A private repository is suitable; do not commit the FAERS text files or credentials.
2. In Databricks, open your user menu and go to **Settings → Linked accounts → Add Git credential**. Connect GitHub using the available OAuth flow or a suitably scoped token. Never put the token in a notebook or repository file.
3. In the workspace, select **Workspace**, browse to the folder where you want the project, then choose **Create → Git folder**. Enter `https://github.com/DawitAm/faers-lakehouse` and select GitHub as the provider. The Git folder name is a separate workspace display name; accept the default `faers-lakehouse` or choose another name if needed, then create it. Databricks clones the repository into the workspace.
4. Open the Git folder and confirm the project files are present. Keep the ingestion code, tests, and `cicd_readme.md` here. Add local data folders and credentials to `.gitignore`; keep only small synthetic test data in Git.
5. If the repository is new, create a `src/` folder for the pipeline source and a `tests/` folder for tests. You will add either the Python source or the SQL source in the ingestion section below.

Databricks calls this feature **Git folders** (formerly Repos). See [configure Git integration](https://docs.databricks.com/aws/en/repos/repos-setup) and [clone and manage a Git folder](https://docs.databricks.com/aws/en/repos/git-operations-with-repos).

## 4. Ingest new quarters into append-only Bronze tables

Use a **Lakeflow Spark Declarative Pipeline** (formerly DLT) with Auto Loader rather than running a batch overwrite notebook. The pipeline tracks discovered files in its managed streaming state and appends records to stable, non-quarter-specific streaming tables. The Python option below preserves each source line in `raw_line`; the SQL option reads the `$`-delimited files into the documented string columns.

Add a Python source file such as `src/bronze_pipeline.py` to your Git folder and use this code:

```python
from pyspark.sql import functions as F
from pyspark import pipelines as dp

SOURCE_ROOT = "/Volumes/fda_dev/landing/faers_files"

def _read_entity_files(filename_glob):
    quarter_code = F.regexp_extract(
        F.col("_metadata.file_name"),
        r"([0-9]{2}Q[1-4])\.txt$",
        1,
    )
    source_quarter = F.when(
        quarter_code != "",
        F.concat(F.lit("20"), quarter_code),
    ).otherwise(F.lit(None).cast("string"))

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", filename_glob)
        .load(SOURCE_ROOT)
        .select(
            F.col("value").alias("raw_line"),
            F.col("_metadata.file_path").alias("source_file"),
            source_quarter.alias("source_quarter"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.table(name="faers_demo_raw")
def faers_demo_raw():
    return _read_entity_files("DEMO*.txt")


@dp.table(name="faers_drug_raw")
def faers_drug_raw():
    return _read_entity_files("DRUG*.txt")


@dp.table(name="faers_indi_raw")
def faers_indi_raw():
    return _read_entity_files("INDI*.txt")


@dp.table(name="faers_outc_raw")
def faers_outc_raw():
    return _read_entity_files("OUTC*.txt")


@dp.table(name="faers_reac_raw")
def faers_reac_raw():
    return _read_entity_files("REAC*.txt")


@dp.table(name="faers_rpsr_raw")
def faers_rpsr_raw():
    return _read_entity_files("RPSR*.txt")


@dp.table(name="faers_ther_raw")
def faers_ther_raw():
    return _read_entity_files("THER*.txt")


@dp.table(name="faers_delete_raw")
def faers_delete_raw():
    return _read_entity_files("DELETE*.txt")
```

Create a pipeline in the Databricks workspace and add `src/bronze_pipeline.py` as its source. Set its target catalog to `fda_dev` and target schema to `bronze`, and choose serverless pipeline compute if available. The file defines eight streaming tables: `fda_dev.bronze.faers_demo_raw`, `faers_drug_raw`, `faers_indi_raw`, `faers_outc_raw`, `faers_reac_raw`, `faers_rpsr_raw`, `faers_ther_raw`, and `faers_delete_raw`. Grant the pipeline identity permission to read the landing volume and create or update tables in the target schema. Start the pipeline with a **Triggered** update to ingest existing files; run it again after uploading each new quarter. Continuous processing is unnecessary for quarterly manual uploads.

### SQL alternative

If you prefer SQL, use the separate SQL file **instead of** the Python source above. Do not configure both implementations to define the same table names in one pipeline. To add the SQL source:

1. Use [`src/faers_bronze_ingest.sql`](./src/faers_bronze_ingest.sql) in your cloned Git folder. It contains the streaming table definitions, the schemas copied from `schemas.txt`, and the `$` CSV separator.
2. Commit and push the file through your normal branch/PR workflow.
3. In the Lakeflow Pipelines Editor, create or open the pipeline. Choose **Add existing source code** and select `faers_bronze_ingest.sql` from the Git folder (or open the file from the workspace to add it to the pipeline).
4. Set the pipeline target catalog to `fda_dev` and target schema to `bronze`. Remove or deselect the Python source so that only one implementation defines these tables.

See the [Lakeflow Pipelines Editor instructions](https://docs.databricks.com/aws/en/ldp/multi-file-editor) for creating and associating source files.

The SQL source uses Auto Loader through `STREAM read_files`, parses the `$`-delimited file columns with the inline string schemas, and includes file path, quarter, and ingestion timestamp metadata. Seven files have headers; the deleted-case file is read without a header and blank case IDs are filtered out.

The SQL version creates the same eight table names as the Python option, but stores the source fields as columns instead of a single `raw_line`. It uses the same file-level idempotency behavior and correction cautions described below. Keep the quarter folder names and file suffixes consistent with the path globs (for example, `2026q4/ASCII/DEMO26Q4.txt`). If you change a source header or schema, update the corresponding schema in both `schemas.txt` and the SQL file.

### Idempotency and corrections

- Auto Loader records file discovery and progress in the pipeline-managed checkpoint/state. With the same pipeline state and immutable file paths, restarting or triggering the pipeline again does not append an already-processed file a second time. New quarter folders and filenames are discovered and appended to the same entity tables.
- This is **file-level exactly-once ingestion**, not arbitrary record-level deduplication. Bronze preserves every source record, including identical records; dropping duplicates here could discard valid source data. Define and test each entity's record key before applying any downstream deduplication.
- Treat uploaded files as immutable. If a file needs correction, upload it under a new, clearly identified path and explicitly design how that correction is reconciled downstream. Do not assume overwriting the same path will be detected and safely merged.
- Keep the same pipeline and its managed state when resuming normal ingestion. A full refresh or a newly created pipeline can reprocess old files; use the pipeline's supported refresh behavior deliberately, and do not point a fresh pipeline at existing append tables without first planning a rebuild/reconciliation.
- `source_quarter` is derived from the source filename suffix (for example, `DEMO26Q3.txt` becomes `2026Q3`). A filename that does not match the `YYQn.txt` suffix pattern gets a null quarter; check this during validation.

### Verify the load

After a successful pipeline update, use a notebook or SQL editor attached to the same catalog to check the stable table names:

```sql
SELECT
  source_quarter,
  COUNT(*) AS row_count,
  COUNT_IF(primaryid IS NULL) AS null_primaryid_count,
  COUNT(DISTINCT source_file) AS source_file_count
FROM fda_dev.bronze.faers_demo_raw
GROUP BY source_quarter
ORDER BY source_quarter;
```

For the SQL option, repeat for each of the other ASCII tables, checking the corresponding primary key and source-file coverage; for `faers_delete_raw`, check `caseid` instead. For the Python raw-line option, use `COUNT_IF(raw_line IS NULL)` in place of `primaryid`. Inspect sample rows and compare them with the source PDFs. The SQL option keeps parsed fields as strings; validate and cast them in downstream transformations.

For official guidance, see [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/), [Lakeflow pipelines SQL development](https://docs.databricks.com/aws/en/ldp/developer/sql-dev), and the [`read_files` reference](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files).

## 5. Make code changes through Git

Here is a typical repository layout for this project. The Python and SQL Bronze files are alternatives: configure the pipeline with only one of them as its source.

```text
faers-lakehouse/
├── README.md
├── cicd_readme.md
├── .gitignore
├── databricks.yml                 # optional: Declarative Automation Bundle
├── schemas.txt                    # reference copy of the source schemas
├── src/
│   ├── bronze_pipeline.py         # use this for the Python implementation
│   ├── faers_bronze_ingest.sql    # or use this for the SQL implementation
│   └── silver/                    # later: parsing and transformation code
├── tests/
│   ├── unit/
│   └── fixtures/                  # synthetic data only
├── resources/                     # optional: job/pipeline resource definitions
└── .github/
    └── workflows/
        └── ci.yml                 # tests and checks on pull requests
```

Keep the uploaded `ASCII/` and `Deleted/` source-data folders, credentials, and local configuration out of Git. Do not configure the entire `src/` directory as pipeline source if it includes both Bronze alternatives; select only the Python file or the SQL file.

For each change:

1. Update/sync the Git folder, then create a short-lived branch such as `feature/bronze-ingestion`.
2. Edit the pipeline source or transformation files in the Git folder. Keep reusable logic in source files; use notebooks for exploration and querying, not as a second writer to the Bronze tables.
3. Test locally where practical, then run a pipeline update in Databricks against the intended input. Check row counts, nulls, duplicate behavior, and source-file coverage.
4. Commit with a clear message and push the branch.
5. Open a pull request (PR) in GitHub against `main`. Review the diff, test results, and data-handling implications before merging.
6. After merge, pull/sync `main` in the Databricks Git folder before starting the next change.

### Solo-reviewer practice

As the sole developer/reviewer, use a PR as a deliberate self-review: read the complete diff, run the checks, and record any limitations in the PR description. Do not represent a self-review as an independent approval. Configure required CI status checks and, if desired, require changes to `main` to go through a PR. An approval requirement that only you can satisfy is not a meaningful independent control; add a second reviewer before treating approvals as an enterprise control.

## 6. Add CI first, then deployment automation

**Start with CI on pull requests.** Add a GitHub Actions workflow once the repository has tests. Have it install the project/test dependencies and run the same deterministic unit tests and static checks you run locally. Useful tests include parsing representative synthetic rows, required-field/schema checks, and tests for malformed or duplicate input. Keep CI independent of live production data.

**Deploy only after merge and successful checks.** For a production-shaped project, version the Databricks job/pipeline configuration alongside the code using [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) (formerly Databricks Asset Bundles). Validate and deploy a development target first; run smoke/data-quality checks; promote the same reviewed commit to later targets rather than editing deployed code by hand.

For learning in Free Edition, you can keep GitHub Actions limited to code tests and manually run the reviewed code in the workspace. Free Edition has quotas and feature limits, and deployment authentication or particular Bundle features may not be available in your account. Do not put a personal access token in GitHub Actions as a shortcut. Recheck current Free Edition support before attempting automated workspace deployment.

## 7. A practical maturity path

| Stage | Practice |
| --- | --- |
| Now | Manual volume upload; Auto Loader in a Lakeflow pipeline with file-level idempotency and stable append-only Bronze tables; Git branches and PRs; self-review; CI for unit tests. |
| Next | Add Silver parsing with tested business keys and duplicate handling; add pipeline data-quality checks; manage pipeline configuration as code with a Declarative Automation Bundle. |
| Production-like | Use separate development/test/production workspaces and governed catalogs, least-privilege groups, service identities, approval gates, monitored jobs, alerting, and a documented rollback/replay process. Promote immutable, tested commits with automated deployment. |

Separate schemas or catalogs in one Free Edition workspace are useful for practicing naming and promotion, but they are **not** equivalent to isolated workspaces, separate identities, or independent production access controls.

## References

- [Databricks Free Edition overview](https://docs.databricks.com/aws/en/getting-started/free-edition)
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/)
- [Databricks Git folders](https://docs.databricks.com/aws/en/repos/)
- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
