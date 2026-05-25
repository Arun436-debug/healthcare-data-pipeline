from airflow import DAG                                         # type:ignore
from airflow.operators.python import PythonOperator            # type:ignore
from airflow.providers.postgres.hooks.postgres import PostgresHook  # type:ignore
import pandas as pd
from datetime import timedelta
import pendulum
import logging
import boto3
from io import StringIO

s3 = boto3.client('s3')

raw_bucket = 'arun-airflow-bucket-123'
clean_bucket = 'arun-airflow-bucket-123'

raw_prefixes = {
    "patients"   : "raw_data_folder/patients/patients.csv",
    "claims"     : "raw_data_folder/claims/claims.csv",
    "encounters" : "raw_data_folder/encounters/encounters.csv"
}

clean_prefixes = {
    "patients"   : "cleaned_data/patients/patients.csv",
    "claims"     : "cleaned_data/claims/claims.csv",
    "encounters" : "cleaned_data/encounters/encounters.csv"
}

primary_keys = {
    "patients"   : "patient_id",
    "claims"     : "claim_id",
    "encounters" : "encounter_id"
}

REDSHIFT_CONN_ID = 'redshift_default'

default_args = {
    "owner"      : "airflow",
    "start_date" : pendulum.datetime(2024, 1, 1, tz="UTC"),
    "retries"    : 2,
    "retry_delay": timedelta(seconds=20)
}


# ===================================
# TASK 1 — CLEAN AND UPLOAD TO S3
# ===================================

def process_data(**context):

    counts = {}
    ti = context['ti']

    # ------------------- patients clean ---------------------------
    patient_obj = s3.get_object(
        Bucket=raw_bucket,
        Key=raw_prefixes["patients"]
    )
    patients_clean = pd.read_csv(patient_obj["Body"])
    patients_clean = patients_clean.drop_duplicates(subset=["patient_id"])
    patients_clean["first_name"] = patients_clean["first_name"].fillna("unknown")
    patients_clean["last_name"] = patients_clean["last_name"].fillna("unknown")
    patients_clean["city"] = patients_clean["city"].fillna("unknown")
    patients_clean = patients_clean.drop_duplicates()

    csv_data = StringIO()
    patients_clean.to_csv(csv_data, index=False)
    csv_data.seek(0)
    counts["patients"] = len(patients_clean)
    s3.put_object(
        Bucket=clean_bucket,
        Key=clean_prefixes["patients"],
        Body=csv_data.getvalue()
    )
    logging.info(f"patients cleaned : {counts['patients']} records")

    # ------------------- claims clean ---------------------------
    claim_obj = s3.get_object(
        Bucket=raw_bucket,
        Key=raw_prefixes["claims"]
    )
    claims_clean = pd.read_csv(claim_obj["Body"])
    claims_clean = claims_clean.drop_duplicates(subset="claim_id")
    claims_clean['claim_amount'] = claims_clean['claim_amount'].fillna(0.0)
    claims_clean["insurance_provider"] = claims_clean["insurance_provider"].fillna("unknown")
    claims_clean = claims_clean.drop_duplicates()

    claims_csv = StringIO()
    claims_clean.to_csv(claims_csv, index=False)
    claims_csv.seek(0)
    counts["claims"] = len(claims_clean)
    s3.put_object(
        Bucket=clean_bucket,
        Key=clean_prefixes["claims"],
        Body=claims_csv.getvalue()
    )
    logging.info(f"claims cleaned : {counts['claims']} records")

    # ------------------- encounters clean ---------------------------
    encounters_obj = s3.get_object(
        Bucket=raw_bucket,
        Key=raw_prefixes["encounters"]
    )
    encounters_clean = pd.read_csv(encounters_obj["Body"])
    encounters_clean = encounters_clean.drop_duplicates(subset=["encounter_id"])
    encounters_clean['diagnosis'] = encounters_clean['diagnosis'].fillna("unknown")
    encounters_clean = encounters_clean.drop_duplicates()

    encounters_csv = StringIO()
    encounters_clean.to_csv(encounters_csv, index=False)
    encounters_csv.seek(0)
    counts["encounters"] = len(encounters_clean)
    s3.put_object(
        Bucket=clean_bucket,
        Key=clean_prefixes["encounters"],
        Body=encounters_csv.getvalue()
    )
    logging.info(f"encounters cleaned : {counts['encounters']} records")

    ti.xcom_push(key="record_counts", value=counts)
    logging.info(f"✅ All files cleaned: {counts}")


# ===================================
# TASK 2 — INCREMENTAL LOAD
# ===================================

def load_to_redshift(**context):

    ti = context["ti"]

    counts = ti.xcom_pull(
        task_ids='process_data',
        key='record_counts'
    )
    logging.info(f'records to process: {counts}')

    hook = PostgresHook(postgres_conn_id=REDSHIFT_CONN_ID)
    conn = hook.get_conn()
    engine = hook.get_sqlalchemy_engine() 

    tables = ["patients", "claims", "encounters"]

    for table in tables:
        pk = primary_keys[table]

        logging.info(f"processing: {table}")

        # ✅ Step 1 — Read cleaned file from S3
        cleaned_obj = s3.get_object(
            Bucket=clean_bucket,
            Key=clean_prefixes[table]
        )
        cleaned_df = pd.read_csv(cleaned_obj["Body"])
        logging.info(f"Total records in new file: {len(cleaned_df)}")

        # ✅ Step 2 — Read existing data from Redshift
        try:
            main_df = pd.read_sql(
                f"SELECT * FROM public.{table}",
                conn
            )
            main_count = len(main_df)
            logging.info(f"Total records already in Redshift: {main_count}")

        except:
            main_count = 0
            main_df = pd.DataFrame()  # empty dataframe

        # ✅ Step 3 — First time load (Redshift table is empty)
        if main_count == 0:
            cleaned_df.to_sql(
                table,
                engine,
                schema="public",
                if_exists="append",
                index=False
            )
            logging.info(f"✅ First load: {len(cleaned_df)} records inserted into {table}")

        else:
            # ✅ Step 4 — Find NEW records
            # New = ID exists in new file but NOT in Redshift
            new_records = cleaned_df[
                ~cleaned_df[pk].isin(main_df[pk])
            ]
            logging.info(f"New records found: {len(new_records)}")

            if len(new_records) > 0:
                new_records.to_sql(
                    table,
                    engine,
                    schema="public",
                    if_exists="append",
                    index=False
                )
                logging.info(f"✅ Inserted {len(new_records)} new records into {table}")

            # ✅ Step 5 — Find UPDATED records
            # Updated = ID exists in BOTH but data is different
            existing_in_new = cleaned_df[
                cleaned_df[pk].isin(main_df[pk])
            ]

            # Compare new file vs redshift data
            merged = existing_in_new.merge(
                main_df,
                on=pk,
                suffixes=('_new', '_old')
            )

            # Find IDs where any column changed
            updated_ids = []
            for _, row in merged.iterrows():
                for col in cleaned_df.columns:
                    if col != pk:
                        new_val = row[f"{col}_new"]
                        old_val = row[f"{col}_old"]
                        if str(new_val) != str(old_val):  # compare as string to avoid type issues
                            updated_ids.append(row[pk])
                            break

            logging.info(f"Updated records found: {len(updated_ids)}")

            if len(updated_ids) > 0:
                cursor = conn.cursor()

                # Delete old versions of updated records
                ids_str = ", ".join([f"'{i}'" for i in updated_ids])
                cursor.execute(f"""
                    DELETE FROM public.{table}
                    WHERE {pk} IN ({ids_str});
                """)
                conn.commit()
                cursor.close()

                # Insert new versions of updated records
                updated_df = cleaned_df[
                    cleaned_df[pk].isin(updated_ids)
                ]
                updated_df.to_sql(
                    table,
                    engine,
                    schema="public",
                    if_exists="append",
                    index=False
                )
                logging.info(f"✅ Updated {len(updated_ids)} records in {table}")

            # ✅ Skip identical records (do nothing)
            skipped = len(cleaned_df) - len(new_records) - len(updated_ids)
            logging.info(f"⏭️ Skipped {skipped} identical records in {table}")

        # ✅ Final count in Redshift
        cursor = conn.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM public.{table};")
        final_count = cursor.fetchone()[0]
        cursor.close()

        ti.xcom_push(key=f'{table}_final_count', value=final_count)
        logging.info(f"✅ {table} done! Total in Redshift: {final_count}")

    conn.close()
    logging.info("✅ All tables loaded!")


# ===================================
# DAG DEFINITION
# ===================================

with DAG(
    dag_id='arun_redshift_code',
    default_args=default_args,
    schedule="*/2 * * * *" , 
    catchup=False
) as dag:

    process_task = PythonOperator(
        task_id='process_data',
        python_callable=process_data,
        provide_context=True
    )

    load_task = PythonOperator(
        task_id='load_to_redshift',
        python_callable=load_to_redshift,
        provide_context=True
    )

    process_task >> load_task