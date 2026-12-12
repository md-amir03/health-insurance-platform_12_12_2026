"""Run the health insurance data pipeline."""

from src.pipeline.health_insurance_etl import run_pipeline


if __name__ == "__main__":
    row_counts = run_pipeline()
    print("Pipeline finished successfully.")
    for table_name, row_count in sorted(row_counts.items()):
        print(f"{table_name}: {row_count}")