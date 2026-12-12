# Health Insurance Data Platform

A small, local Apache Spark project that demonstrates a daily-style batch ETL
flow for fictional health insurance data.

## What it does

- Reads JSON Lines, CSV, or Parquet sources with explicit schemas.
- Saves raw input to a Parquet Bronze layer.
- Cleans and deduplicates members, providers, claims, pharmacy claims,
  eligibility, authorizations, and premium billing into Silver.
- Checks claim amounts and member/provider references before accepting claims.
- Creates Member 360, Provider 360, monthly Claims Analytics, Fraud Analytics,
  and monthly Financial Analytics in Gold.
- Logs start, finish, row counts, and failures to `logs/application.log`.
- Uses a seven-day rolling claim count and a high-amount rule for fraud flags.

The generated records are fictional and intended only for local development.
The portable starter writes Parquet files; Delta Lake, cloud streaming, and
dashboard connections can be added when those services are available.

## Run it

From the project directory:

```powershell
python -m pip install -r requirements.txt
python -m src.data.generate_sample_data
python main.py
```

On Windows, local Spark output also requires a Hadoop-compatible
`winutils.exe`. Set `HADOOP_HOME` to the Hadoop folder containing
`bin\winutils.exe` before running the pipeline.

The generator creates at least 200 rows in every input file under `data/raw`.
Pipeline output is written to `data/processed/{bronze,silver,gold}`.
Edit `configs/app_config.json` to change source paths or the output folder.

Run the focused tests with:

```powershell
pytest -q
```
