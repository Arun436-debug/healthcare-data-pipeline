from airflow import DAG   #type:ignore
from airflow.operators.python import PythonOperator     #type:ignore
from airflow.providers.postgres.hooks.postgres import PostgresHook      #type:ignore
from pyspark.sql import SparkSession
from pyspark.sql.functions import col 
from datetime import datetime , timedelta
import pendulum
import boto3
import logging
import os

s3 = boto3.client('s3')

raw_bucket = 'arun-airflow-bucket-123'

raw_prefixes = {
    "patients" : "raw_data_folder/patients/patients.csv" , 
    "claims" : "raw_data_folder/claims/claims.csv" , 
    "encounters" : "raw_data_folder/encounters/encounters.csv"
}

clean_bucket = 'arun-airflow-bucket-123'

clean_prefixes = {
    "patients" : "cleaned_data/patients/patients.csv" ,
    "claims" : "cleaned_data/claims/claims.csv" , 
    "encounters" : "cleaned_data/encounters/encounters.csv"
}

def read_data_from_s3(bucket , key):
    data = s3.get_object(Bucket=bucket , Key=key)
    logging.info(f"data fetched from {bucket} {key}")
    return data["Body"]


def cleaning_patients_data(df, spark, tmp_path):
    #patient_id,first_name,last_name,gender,dob,city,state
    content = df.read().decode("utf-8")
    with open(tmp_path, 'w') as f:
        f.write(content)

    clean_patients = spark.read.csv(tmp_path, header=True, inferSchema=True)
    clean_patients = clean_patients.dropDuplicates(["patient_id"])
    clean_patients = clean_patients.fillna({
        "first_name" : "unknown" , 
        "last_name" : "unknown" , 
        "gender" : "unknown" , 
        "city" : "unknown" , 
        "state" : "unknown"  
    })
    clean_patients = clean_patients.dropDuplicates()
    logging.info("patients data cleaned succesfully")
    return clean_patients

def cleaning_claims_data(df, spark, tmp_path):
    #claim_id,encounter_id,claim_amount,insurance_provider,claim_status
    content = df.read().decode("utf-8")
    with open(tmp_path, 'w') as f:
        f.write(content)

    clean_claims = spark.read.csv(tmp_path, header=True, inferSchema=True)
    clean_claims = clean_claims.dropDuplicates(["claim_id"])
    clean_claims = clean_claims.fillna({
        "claim_amount" : 0.0 , 
        "insurance_provider" : "unknown" , 
        "claim_status" : "unknown"
    })
    clean_claims = clean_claims.dropDuplicates()
    logging.info("claims data cleaned succesfully")
    return clean_claims

def cleaning_encounters_data(df, spark, tmp_path):
    #encounter_id,patient_id,admission_date,discharge_date,doctor_id,diagnosis
    content = df.read().decode("utf-8")
    with open(tmp_path, 'w') as f:
        f.write(content)

    clean_encounters = spark.read.csv(tmp_path, header=True, inferSchema=True)
    clean_encounters = clean_encounters.dropDuplicates(["encounter_id"])
    clean_encounters = clean_encounters.fillna({
        "diagnosis" : "unknown"
    })
    clean_encounters = clean_encounters.dropDuplicates()
    logging.info("encounters data cleaned succesfully")
    return clean_encounters

def uploading_to_s3(bucket , key , df):
    rows = df.collect()
    columns = df.columns
    csv_lines = [",".join(columns)]
    
    for row in rows:
        lines = ",".join([str(val) if val is not None else "" for val in row])
        csv_lines.append(lines)
    
    csv_string = "\n".join(csv_lines)
    
    s3.put_object(Bucket=bucket , Key=key , Body=csv_string)
    logging.info("data uploaded into s3 bucket")


def load_to_redshift():

    # Step 1 — Create Spark and Redshift connection
    spark = SparkSession.builder \
        .appName('arun-pyspark-redshift') \
        .getOrCreate()

    hook       = PostgresHook(postgres_conn_id='redshift_default')
    conn       = hook.get_conn()
    connection = hook.get_connection('redshift_default')

    jdbc_url = (
        f"jdbc:postgresql://"
        f"{connection.host}:"
        f"{connection.port}/"
        f"{connection.schema}"
    )
    jdbc_props = {
        "user"    : connection.login,
        "password": connection.password,
        "driver"  : "org.postgresql.Driver"
    }

    tables = ["patients", "claims", "encounters"]
    primary_keys = {
        "patients"   : "patient_id",
        "claims"     : "claim_id",
        "encounters" : "encounter_id"
    }

    for table in tables:
        pk = primary_keys[table]

        # Step 2 — Read cleaned file from S3
        data = read_data_from_s3(clean_bucket, clean_prefixes[table])
        content = data.read().decode("utf-8")

        tmp_path = f"/tmp/{table}_clean.csv"
        with open(tmp_path, 'w') as f:
            f.write(content)

        cleaned_df = spark.read.csv(tmp_path, header=True, inferSchema=True)

        # Step 3 — Read existing data from Redshift
        try:
            main_df    = spark.read.jdbc(jdbc_url, f"public.{table}", properties=jdbc_props)
            main_count = main_df.count()
        except Exception as e:
            logging.info(f"Table {table} not found or empty, doing first load. Reason: {e}")
            main_count = 0
            main_df    = cleaned_df.limit(0)  # empty df with same schema — no pickle error

        # Step 4 — First time load
        if main_count == 0:
            cleaned_df.write.jdbc(jdbc_url, f"public.{table}", mode="append", properties=jdbc_props)
            logging.info(f"✅ First load done: {table}")

        else:
            # Step 5 — Insert NEW records
            new_records = cleaned_df.join(main_df.select(pk), on=pk, how="left_anti")
            if new_records.count() > 0:
                new_records.write.jdbc(jdbc_url, f"public.{table}", mode="append", properties=jdbc_props)
                logging.info(f"✅ Inserted {new_records.count()} new records")

            # Step 6 — Update CHANGED records
            existing   = cleaned_df.join(main_df.select(pk), on=pk, how="inner")
            main_old   = main_df
            for c in main_df.columns:
                if c != pk:
                    main_old = main_old.withColumnRenamed(c, f"{c}_old")

            merged    = existing.join(main_old, on=pk, how="inner")
            condition = None
            for c in cleaned_df.columns:
                if c != pk:
                    cond = col(c).cast("string") != col(f"{c}_old").cast("string")
                    condition = cond if condition is None else condition | cond

            updated_ids = [row[pk] for row in merged.filter(condition).select(pk).collect()]

            if len(updated_ids) > 0:
                cursor  = conn.cursor()
                ids_str = ", ".join([f"'{i}'" for i in updated_ids])
                cursor.execute(f"DELETE FROM public.{table} WHERE {pk} IN ({ids_str});")
                conn.commit()
                cursor.close()
                cleaned_df.filter(col(pk).isin(updated_ids)).write.jdbc(
                    jdbc_url, f"public.{table}", mode="append", properties=jdbc_props)
                logging.info(f"✅ Updated {len(updated_ids)} records")

        logging.info(f"✅ {table} done!")
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)

    conn.close()
    spark.stop()


def read_and_cleaning_data():
    spark = SparkSession.builder \
        .appName('arun-pyspark-redshift') \
        .getOrCreate()

    patients_tmp   = "/tmp/patients_raw.csv"
    claims_tmp     = "/tmp/claims_raw.csv"
    encounters_tmp = "/tmp/encounters_raw.csv"

    patients_data   = read_data_from_s3(raw_bucket, raw_prefixes["patients"])
    claims_data     = read_data_from_s3(raw_bucket, raw_prefixes["claims"])
    encounters_data = read_data_from_s3(raw_bucket, raw_prefixes["encounters"])

    patients_clean   = cleaning_patients_data(patients_data,    spark, patients_tmp)
    claims_clean     = cleaning_claims_data(claims_data,        spark, claims_tmp)
    encounters_clean = cleaning_encounters_data(encounters_data, spark, encounters_tmp)

    uploading_to_s3(clean_bucket, clean_prefixes["patients"],   patients_clean)
    uploading_to_s3(clean_bucket, clean_prefixes["claims"],     claims_clean)
    uploading_to_s3(clean_bucket, clean_prefixes["encounters"], encounters_clean)

    # delete temp files only after all uploads are done
    for tmp in [patients_tmp, claims_tmp, encounters_tmp]:
        if os.path.exists(tmp):
            os.unlink(tmp)

    spark.stop()
    logging.info("✅ All data cleaned and uploaded!")


# ===========================
# DAG DEFINITION
# ===========================

default_args = {
    "owner"      : "airflow",
    "start_date" : pendulum.datetime(2024, 1, 1, tz="UTC"),
    "retries"    : 2,
    "retry_delay": timedelta(seconds=20)
}

with DAG(
    dag_id='arun_pyspark_redshift',
    default_args=default_args,
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
) as dag:

    task1 = PythonOperator(
        task_id='read_and_cleaning_data',
        python_callable=read_and_cleaning_data
    )

    task2 = PythonOperator(
        task_id='load_to_redshift',
        python_callable=load_to_redshift
    )

    task1 >> task2