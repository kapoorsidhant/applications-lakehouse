# Applications Lakehouse
 
A bronze, silver and gold data pipeline built in Databricks with PySpark and Delta Lake. It takes messy university application data, cleans it, checks its quality, sets bad records aside with a reason, and produces a reporting table.
 
The data is synthetic. No real applicants are included.
 
![Pipeline run](docs/job.png)
 
## How it works
 
The three notebooks run in order as a Databricks Job. If one fails, the next doesn't run.
 
| Step | Notebook | What it does | Tables |
|---|---|---|---|
| Bronze | `01_bronze` | Loads the raw CSV files unchanged, adding load time, source file and run ID | `bronze_applications`, `ref_programmes` |
| Silver | `02_silver` | Removes duplicates, standardises values, checks quality, quarantines bad rows and reconciles the counts | `silver_applications`, `quarantine_applications` |
| Gold | `03_gold` | Summarises applications by programme for reporting | `gold_applications_by_programme` |
 
## Results
 
| Check | Rows |
|---|---|
| Rows in the source file | 515 |
| Exact duplicates removed | 15 |
| Valid rows loaded to silver | 443 |
| Rows quarantined | 57 |
 
15 + 443 + 57 = 515, so every source row is accounted for. The pipeline stops if these numbers don't add up.
 
![Reconciliation output](docs/reconciliation.png)
 
## Data-quality rules
 
| Rule | Rows failed |
|---|---|
| Email is present and valid | 40 |
| Programme code exists in the reference table | 12 |
| Application ID is present | 5 |
| Application date is a real date | 0 |
| Status is one of the five allowed values | 0 |
 
Dates in UK format (21/03/2026) and statuses with stray spaces or mixed case are repaired before the checks, so good records aren't rejected over formatting.
 
## Design decisions
 
- **Bronze keeps every column as text.** Nothing is lost or silently converted, and silver can always be rebuilt from it.
- **Bad rows are quarantined, not deleted.** Each one records which rules it failed, so the data owner can fix it at source.
- **Silver is loaded with a Delta `MERGE`.** Re-running the pipeline updates existing rows instead of duplicating them.
- **Every row carries a run ID,** so any record can be traced back to the load that brought it in.
- **Delta history** allows a table to be restored to an earlier version after a bad load.
 
## Assumptions and limitations
 
- Dates with slashes are read as UK format (day first). This would need confirming with the data owner.
- `offers` counts applications whose current status is Offer. Applicants who have accepted are counted under `accepted`, so `offer_rate` is lower than the true rate of offers made.
- Records removed from the source file are not removed from silver.
- The whole file is reloaded on each run, which suits this small dataset.
 
## Run it yourself
 
1. In Databricks, create a volume called `raw` in `workspace.default`.
2. Upload `data/applications.csv` and `data/programmes.csv` to it.
3. Import the three notebooks.
4. Create a Job with three notebook tasks: `bronze`, then `silver`, then `gold`.
5. Run the Job.
 
If your volume has a different path, set the `raw_path` parameter on the bronze task.
 
## Next steps
 
- Load only new or changed files
- Keep only the latest record when an application ID appears more than once
- Add a Power BI report on the gold table
 
## Built with
 
Databricks Free Edition, PySpark, Delta Lake, Databricks Jobs and SQL. Developed with AI assistance (Claude).
 